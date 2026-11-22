mod auth_probe;
mod clob_auth;
mod gamma;
mod live_audit;
mod live_feeds;
mod live_ledger;
mod live_runner;
mod notify;
mod oms;
mod rest_bench;
mod shadow_v41;
mod sign_bench;
mod stats;
mod strategy_v41;
mod ws_probe;

use std::{
    fs::File,
    io::{BufWriter, Write},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde::Serialize;

const CLOB: &str = "https://clob.polymarket.com";
const GEOBLOCK: &str = "https://polymarket.com/api/geoblock";

#[derive(Parser)]
#[command(version, about = "Polymarket S6 latency and live shadow probe")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Benchmark HTTP keep-alive and record the unauthenticated access checks.
    BenchRest(rest_bench::Args),
    /// Benchmark the legacy CTF Exchange EIP-712 signing path locally.
    BenchSign(sign_bench::Args),
    /// Record public market data and evaluate virtual V4.1 signals.
    ProbeWs(ws_probe::Args),
    /// Sign locally by default; live orders require explicit opt-in.
    AuthProbe(auth_probe::Args),
    /// Run the BTC 15m V4.1 engine in paper mode or explicitly enabled live mode.
    LiveTrade(live_runner::Args),
    /// Send a one-off PushPlus notification without touching the trading account.
    NotifyTest {
        #[arg(long, default_value = "🔔【V4.1通知测试】")]
        title: String,
        #[arg(
            long,
            default_value = "**PushPlus 通知测试**\n\n如能看到此消息，App 推送已接通。"
        )]
        message: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::BenchRest(args) => rest_bench::run(args).await,
        Command::BenchSign(args) => sign_bench::run(args),
        Command::ProbeWs(args) => ws_probe::run(args).await,
        Command::AuthProbe(args) => auth_probe::run(args).await,
        Command::LiveTrade(args) => live_runner::run(args).await,
        Command::NotifyTest { title, message } => {
            notify::send_once(&title, &message).await?;
            println!("PushPlus accepted the notification.");
            Ok(())
        }
    }
}

fn http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .use_rustls_tls()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(15)))
        .http2_adaptive_window(true)
        .http2_keep_alive_interval(Some(Duration::from_secs(10)))
        .http2_keep_alive_timeout(Duration::from_secs(5))
        .http2_keep_alive_while_idle(true)
        .pool_max_idle_per_host(4)
        .pool_idle_timeout(Duration::from_secs(90))
        .connect_timeout(Duration::from_secs(5).min(timeout))
        .timeout(timeout)
        .user_agent(concat!("poly_s6_probe/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("building rustls HTTP client")
}

fn unix_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut out =
        BufWriter::new(File::create(path).with_context(|| format!("creating {}", path.display()))?);
    serde_json::to_writer_pretty(&mut out, value)?;
    writeln!(out)?;
    out.flush()
        .with_context(|| format!("flushing {}", path.display()))
}
