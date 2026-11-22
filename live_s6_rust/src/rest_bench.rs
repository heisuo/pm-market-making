use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{ensure, Result};
use clap::Args as ClapArgs;
use reqwest::{header, Method, RequestBuilder};
use serde::Serialize;
use serde_json::{json, Value};

use crate::{
    gamma, http_client,
    stats::{self, Distribution},
    write_json, CLOB, GEOBLOCK,
};

#[derive(ClapArgs)]
pub struct Args {
    #[arg(long, default_value_t = 200)]
    requests: usize,
    #[arg(long, default_value_t = 150)]
    interval_ms: u64,
    #[arg(long)]
    out: Option<PathBuf>,
}

#[derive(Serialize)]
struct Reply {
    rtt_us: i64,
    status: u16,
    http_version: String,
    cf_ray: Option<String>,
    body: String,
}

async fn measure(builder: RequestBuilder) -> Result<Reply> {
    let start = Instant::now();
    let r = builder.send().await?;
    let status = r.status().as_u16();
    let http_version = format!("{:?}", r.version());
    let cf_ray = r
        .headers()
        .get("cf-ray")
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned);
    let body = r.bytes().await?;
    let rtt_us = start.elapsed().as_micros() as i64;
    Ok(Reply {
        rtt_us,
        status,
        http_version,
        cf_ray,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

#[derive(Default, Serialize)]
struct Endpoint {
    attempted: usize,
    responses: usize,
    transport_errors: usize,
    last_transport_error: Option<String>,
    status_counts: BTreeMap<u16, usize>,
    status_groups: BTreeMap<&'static str, usize>,
    cf_pop_counts: BTreeMap<String, usize>,
    http_versions: BTreeMap<String, usize>,
    sample_body: Option<String>,
    latency_ms: Option<Distribution>,
    http_200_latency_ms: Option<Distribution>,
}

fn response_evidence(reply: &Reply) -> Value {
    json!({
        "status": reply.status, "latency_us": reply.rtt_us, "cf_ray": reply.cf_ray,
        "http_version": reply.http_version,
        "body": serde_json::from_str::<Value>(&reply.body).unwrap_or_else(|_| json!(reply.body.chars().take(512).collect::<String>()))
    })
}

pub async fn run(args: Args) -> Result<()> {
    ensure!(args.requests > 0, "--requests must be positive");
    let interval = Duration::from_millis(args.interval_ms);
    let compliance = http_client(Duration::from_secs(10))?;
    let geoblock = match measure(compliance.get(GEOBLOCK)).await {
        Ok(r) => response_evidence(&r),
        Err(e) => json!({"error": e.to_string()}),
    };
    let unauth_order = match measure(
        compliance
            .post(format!("{CLOB}/order"))
            .header(header::CONTENT_TYPE, "application/json")
            .body("{}"),
    )
    .await
    {
        Ok(r) => json!({"status": r.status, "cf_ray": r.cf_ray, "latency_us": r.rtt_us,
            "body_snippet": r.body.chars().take(512).collect::<String>()}),
        Err(e) => json!({"error": e.to_string()}),
    };
    println!("Geoblock: {geoblock}");
    println!("Empty unauthenticated POST /order: {unauth_order}");
    let discovered = gamma::btc_15m(&compliance).await;
    let (market, discovery_error) = match discovered {
        Ok(market) => (Some(market), None),
        Err(e) => (None, Some(format!("{e:#}"))),
    };
    // Compliance uses a separate pool so the first timed GET is genuinely cold.
    let client = http_client(Duration::from_secs(10))?;
    let mut warmup = Vec::new();
    for i in 0..5 {
        if i > 0 {
            tokio::time::sleep(interval).await;
        }
        warmup.push(match measure(client.get(format!("{CLOB}/time"))).await {
            Ok(r) => response_evidence(&r),
            Err(e) => json!({"error": e.to_string()}),
        });
    }
    println!("Cold GET /time: {}", warmup[0]);
    println!(
        "{:<12} {:>5} {:>5} {:>5} {:>5} {:>5} | {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "endpoint",
        "200",
        "403",
        "429",
        "other",
        "err",
        "min ms",
        "p10",
        "p50",
        "p90",
        "p95",
        "p99",
        "max"
    );
    let mut endpoints = BTreeMap::new();
    for name in ["/time", "/book", "/tick-size", "/fee-rate"] {
        if name != "/time" && market.is_none() {
            continue;
        }
        let mut row = Endpoint {
            attempted: args.requests,
            status_groups: ["200", "403", "429", "other"]
                .into_iter()
                .map(|s| (s, 0))
                .collect(),
            ..Default::default()
        };
        let mut samples = Vec::with_capacity(args.requests);
        let mut success = Vec::with_capacity(args.requests);
        for _ in 0..args.requests {
            tokio::time::sleep(interval).await;
            let mut req = client.request(Method::GET, format!("{CLOB}{name}"));
            if let Some(market) = market.as_ref().filter(|_| name != "/time") {
                req = req.query(&[("token_id", &market.up_token)]);
            }
            match measure(req).await {
                Ok(r) => {
                    samples.push(r.rtt_us);
                    row.responses += 1;
                    *row.status_counts.entry(r.status).or_default() += 1;
                    let group = match r.status {
                        200 => "200",
                        403 => "403",
                        429 => "429",
                        _ => "other",
                    };
                    *row.status_groups.entry(group).or_default() += 1;
                    if let Some((_, pop)) = r.cf_ray.as_deref().and_then(|ray| ray.rsplit_once('-'))
                    {
                        *row.cf_pop_counts.entry(pop.into()).or_default() += 1;
                    }
                    *row.http_versions.entry(r.http_version).or_default() += 1;
                    if r.status == 200 {
                        success.push(r.rtt_us);
                        if name == "/fee-rate" {
                            row.sample_body = Some(r.body);
                        }
                    } else if name == "/fee-rate" && row.sample_body.is_none() {
                        row.sample_body = Some(r.body);
                    }
                }
                Err(e) => {
                    row.transport_errors += 1;
                    row.last_transport_error = Some(format!("{e:#}"));
                }
            }
        }
        row.latency_ms = stats::summarize(&mut samples, 1_000.0);
        row.http_200_latency_ms = stats::summarize(&mut success, 1_000.0);
        print!(
            "{name:<12} {:>5} {:>5} {:>5} {:>5} {:>5} |",
            row.status_groups["200"],
            row.status_groups["403"],
            row.status_groups["429"],
            row.status_groups["other"],
            row.transport_errors
        );
        if let Some(d) = row.latency_ms {
            for n in [d.min, d.p10, d.p50, d.p90, d.p95, d.p99, d.max] {
                print!(" {n:>8.3}");
            }
        } else {
            print!(" no HTTP responses");
        }
        println!("  {:?} POP {:?}", row.http_versions, row.cf_pop_counts);
        if let Some(body) = &row.sample_body {
            println!("{name} response: {body}");
        }
        endpoints.insert(name, row);
    }

    if let Some(path) = args.out {
        write_json(
            &path,
            &json!({
                "geoblock": geoblock, "unauthenticated_post_order": unauth_order,
                "market": market, "market_discovery_error": discovery_error,
                "requests_per_endpoint": args.requests, "interval_ms": args.interval_ms,
                "cold_request": warmup.first(), "warmup_requests": warmup, "endpoints": endpoints
            }),
        )?;
    }
    ensure!(
        market.is_some(),
        "Gamma discovery failed; only /time was benchmarked: {}",
        discovery_error.unwrap_or_default()
    );
    ensure!(
        endpoints.values().all(|r| r.status_groups["200"] > 0),
        "one or more endpoints returned no HTTP 200 samples"
    );
    Ok(())
}
