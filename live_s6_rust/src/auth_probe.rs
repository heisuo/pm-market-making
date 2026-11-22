use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{ensure, Context, Result};
use clap::{ArgAction, Args as ClapArgs};
use reqwest::{Client, Method};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    clob_auth::{Credentials, OrderType, Side, WireOrder},
    gamma::{self, Market},
    http_client,
    oms::{Clob, Failure, State},
    unix_us, CLOB, GEOBLOCK,
};

const ORDER_PATH: &str = "/order";
const SHARES_MICRO: u64 = 5_000_000;
const ONE_CENT_MICRO: u64 = 10_000;
const ORDER_OBSERVATION_LIMIT: Duration = Duration::from_secs(5);
const ORDER_POLL_INTERVAL: Duration = Duration::from_millis(100);
#[derive(ClapArgs)]
pub struct Args {
    /// Construct and validate the signature and HMAC, without writing to the CLOB.
    #[arg(long, action = ArgAction::Set, default_value_t = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    dry_run: bool,
    /// Live mode: place one post-only 0.01 BUY GTC at a time and immediately cancel it.
    #[arg(long, conflicts_with = "ioc_5share")]
    submit_safe_cancel: bool,
    /// Live mode: try one five-share BUY FOK, capped at the observed best ask.
    #[arg(long)]
    ioc_5share: bool,
    #[arg(long, default_value_t = 5)]
    count: usize,
    /// Use CLOB compliance checks directly; never retry a CLOB restriction.
    #[arg(long)]
    skip_website_geoblock: bool,
}

#[derive(Deserialize)]
struct Book {
    asks: Vec<Ask>,
    tick_size: Value,
    min_order_size: Value,
    neg_risk: bool,
}

#[derive(Deserialize)]
struct Ask {
    price: Value,
}

fn num(v: &Value) -> Option<f64> {
    let n = v.as_f64().or_else(|| v.as_str()?.parse::<f64>().ok())?;
    n.is_finite().then_some(n)
}

fn to_micros(n: f64) -> Result<u64> {
    let units = n * 1_000_000.0;
    ensure!(
        n.is_finite() && n > 0.0 && n < 1.0 && (units - units.round()).abs() < 1e-6,
        "price or tick size is not a positive six-decimal fraction"
    );
    Ok(units.round() as u64)
}

fn check_price(price: u64, tick: u64) -> Result<()> {
    ensure!(
        tick > 0 && price >= tick && price <= 1_000_000 - tick && price % tick == 0,
        "probe price is outside the market bounds or does not align with the current tick size"
    );
    Ok(())
}

struct Plan {
    price: u64,
    fok: bool,
    neg_risk: bool,
}

async fn plan(client: &Client, market: &Market, fok: bool, live: bool) -> Result<Plan> {
    let (tick, min_size, neg_risk, best_ask) = if fok || live {
        let r = client
            .get(format!("{CLOB}/book"))
            .query(&[("token_id", &market.up_token)])
            .send()
            .await?
            .error_for_status()?
            .json::<Book>()
            .await
            .context("reading active CLOB book")?;
        let ask = r
            .asks
            .iter()
            .filter_map(|a| num(&a.price))
            .filter(|p| *p > 0.0 && *p < 1.0)
            .min_by(f64::total_cmp);
        let tick = num(&r.tick_size).context("CLOB book is missing a valid tick size")?;
        let min =
            num(&r.min_order_size).context("CLOB book is missing a valid minimum order size")?;
        ensure!(
            r.neg_risk == market.neg_risk,
            "Gamma and CLOB disagree on the exchange type"
        );
        (tick, min, r.neg_risk, ask)
    } else {
        (market.tick_size, market.min_size, market.neg_risk, None)
    };
    ensure!(
        min_size > 0.0 && min_size <= 5.0,
        "market minimum size {min_size} exceeds five shares or is invalid"
    );
    let price = if fok {
        to_micros(best_ask.context("no valid offer for the five-share FOK probe")?)?
    } else {
        ONE_CENT_MICRO
    };
    check_price(price, to_micros(tick)?)?;
    if live && !fok {
        ensure!(
            best_ask.is_none_or(|p| p > 0.01),
            "0.01 BUY would cross the current offer"
        );
    }
    Ok(Plan {
        price,
        fok,
        neg_risk,
    })
}

pub async fn run(args: Args) -> Result<()> {
    ensure!(
        args.dry_run || args.ioc_5share || args.submit_safe_cancel,
        "live mode requires --submit-safe-cancel or --ioc-5share"
    );
    ensure!(
        !args.submit_safe_cancel || args.count > 0,
        "--count must be positive"
    );
    let creds = Arc::new(Credentials::from_env()?);
    let client = http_client(Duration::from_secs(5))?;
    if !args.dry_run && !args.skip_website_geoblock {
        let response = client.get(GEOBLOCK).send().await?;
        let status = response.status();
        ensure!(
            status.is_success(),
            "website geoblock HTTP {status}; no order sent (body redacted)"
        );
        let v: Value = response
            .json()
            .await
            .context("decoding website geoblock preflight")?;
        ensure!(
            v["blocked"].as_bool() == Some(false),
            "website geoblock did not permit submission (body redacted)"
        );
        println!("Website geoblock preflight allowed");
    }
    let clob = Clob::new(client.clone(), Some(creds.clone()), None);
    let market = gamma::btc_15m(&client).await?;
    if !args.dry_run {
        clob.closed_only().await?;
    }
    let n = if !args.dry_run && args.submit_safe_cancel {
        args.count
    } else {
        1
    };
    for i in 1..=n {
        let plan = plan(&client, &market, args.ioc_5share, !args.dry_run).await?;
        let now = unix_us();
        if !args.dry_run {
            ensure!(
                now / 1_000_000 + 10 < market.end_ts_s,
                "market expires in ten seconds or less; no order sent"
            );
        }
        let kind = if plan.fok {
            OrderType::Fok
        } else {
            OrderType::Gtx
        };
        let signed = creds.sign_order(
            WireOrder {
                token_id: &market.up_token,
                side: Side::Buy,
                order_type: kind,
                neg_risk: plan.neg_risk,
                maker_amount: plan.price * 5,
                taker_amount: SHARES_MICRO,
            },
            now / 1_000,
        )?;
        if args.dry_run {
            let submit = creds.headers(&Method::POST, ORDER_PATH, &signed.body, now / 1_000_000)?;
            let cancel_body = json!({"orderID": signed.order_id}).to_string();
            let cancel =
                creds.headers(&Method::DELETE, ORDER_PATH, &cancel_body, now / 1_000_000)?;
            ensure!(
                submit["poly_signature"] != cancel["poly_signature"],
                "submit/cancel HMAC self-check failed"
            );
            println!("Dry run: signed CLOB V2 {} for {} and built POST and DELETE HMAC headers. No order sent.", kind.wire(), market.slug);
            return Ok(());
        }

        println!(
            "{i}/{n}: {} BUY 5 Up shares at limit {:.6} ({})",
            kind.wire(),
            plan.price as f64 / 1e6,
            market.slug
        );
        let started = Instant::now();
        let r = clob.submit(&signed, Side::Buy).await.with_context(|| {
            format!(
                "submit not confirmed; reconcile order {} before submitting again",
                signed.order_id
            )
        })?;
        let order = r.value;
        let id = &order.id;
        println!(
            "POST /order: {id}, status={}, RTT {:.3} ms",
            order.state.name(),
            r.rtt_ms
        );
        if plan.fok {
            if order.state == State::Matched && (order.shares - 5.0).abs() < 1e-9 {
                println!(
                    "CLOB reports 5 matched shares for {id} in {:.3} ms (includes network RTT)",
                    r.rtt_ms
                );
                return Ok(());
            }
            return tokio::time::timeout(ORDER_OBSERVATION_LIMIT, async {
                loop {
                    if let Some(row) = clob.lookup(id).await? {
                        if (row.matched - 5.0).abs() < 1e-9 {
                            println!("CLOB reports 5 matched shares for {id} after {:.3} ms (read-only polling)",
                                started.elapsed().as_secs_f64() * 1000.0);
                            return Ok(());
                        }
                        ensure!(!row.state.terminal() && row.matched <= 5.0,
                            "FOK ended with {} matched shares for {id}", row.matched);
                    }
                    tokio::time::sleep(ORDER_POLL_INTERVAL).await;
                }
            }).await.with_context(|| format!("FOK outcome unknown: reconcile {id} via GET /data/order/{{id}}"))?;
        }

        let c = clob.cancel(id).await.with_context(|| {
            format!("cancel outcome unknown for {id}; reconcile before another order")
        })?;
        println!("DELETE /order: {id}, RTT {:.3} ms", c.rtt_ms);
        ensure!(
            c.value.canceled.iter().any(|x| x.eq_ignore_ascii_case(id)),
            "cancel not confirmed for {id}; reconcile before continuing"
        );
        ensure!(
            order.state == State::Live && order.shares == 0.0,
            "unexpected post-only outcome; check {id} for fills before continuing"
        );
        let lookup = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(row) = clob.lookup(id).await? {
                    if row.state == State::Canceled || row.matched > 0.0 {
                        return Ok::<_, Failure>(row);
                    }
                }
                tokio::time::sleep(ORDER_POLL_INTERVAL).await;
            }
        })
        .await
        .map_err(|_| Failure::Unconfirmed)??;
        ensure!(
            lookup.state == State::Canceled && lookup.matched == 0.0,
            "cancellation or zero fill could not be verified for {id}"
        );
        println!("Cancellation confirmed for {id}; lookup reports zero matched shares");
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::clob_auth::{decode_secret, mac};

    #[test]
    fn hmac_accepts_both_base64_alphabets_with_or_without_padding() {
        for repr in ["-____w==", "-____w", "+////w==", "+////w"] {
            let secret = decode_secret(repr).unwrap();
            assert_eq!(&secret, &[251, 255, 255, 255]);
            assert_eq!(
                mac(
                    &secret,
                    1_700_000_000,
                    &Method::POST,
                    "/order",
                    r#"{"orderID":"test"}"#
                ),
                "fg8xovCu5ZP5h_lhUW16SiLIvCZ3VdqKiuVzUEUXsew="
            );
        }
        assert!(decode_secret("invalid!").is_err());
    }

    #[test]
    fn enforces_price_bounds_and_tick_without_float_rounding() {
        assert_eq!(to_micros(0.01).unwrap(), 10_000);
        assert!(check_price(10_000, 10_000).is_ok());
        assert!(check_price(10_000, 100_000).is_err());
        assert!(check_price(995_000, 10_000).is_err());
    }
}
