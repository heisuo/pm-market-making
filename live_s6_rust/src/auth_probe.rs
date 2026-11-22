use std::{
    env,
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, ensure, Context, Result};
use base64::{
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
    Engine,
};
use clap::{ArgAction, Args as ClapArgs};
use hmac::{Hmac, Mac};
use k256::{
    ecdsa::SigningKey,
    elliptic_curve::rand_core::{OsRng, RngCore},
};
use reqwest::{
    header::{self, HeaderMap, HeaderValue},
    Client, Method, StatusCode,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::{
    gamma::{self, Market},
    http_client,
    sign_bench::{self as signer, CoreOrder, OrderHasher, OrderV2},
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
}

struct Credentials {
    key: SigningKey,
    api_key: Zeroizing<String>,
    api_secret_raw: Zeroizing<String>,
    api_secret: Zeroizing<Vec<u8>>,
    passphrase: Zeroizing<String>,
    signer: signer::Address,
    maker: signer::Address,
    signature_type: u8,
}

fn decode_secret(s: &str) -> Result<Vec<u8>> {
    for engine in [URL_SAFE, URL_SAFE_NO_PAD, STANDARD, STANDARD_NO_PAD] {
        if let Ok(bytes) = engine.decode(s) {
            ensure!(!bytes.is_empty(), "POLY_API_SECRET is empty");
            return Ok(bytes);
        }
    }
    bail!("POLY_API_SECRET must be base64")
}

fn mac(secret: &[u8], timestamp: i64, method: &Method, path: &str, body: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts arbitrary key sizes");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(method.as_str().as_bytes());
    mac.update(path.as_bytes());
    mac.update(body.as_bytes());
    URL_SAFE.encode(mac.finalize().into_bytes())
}

impl Credentials {
    fn from_env() -> Result<Self> {
        fn required(name: &str) -> Result<Zeroizing<String>> {
            let s = Zeroizing::new(env::var(name).with_context(|| format!("set {name}"))?);
            ensure!(!s.is_empty(), "set {name}");
            Ok(s)
        }
        let private = required("POLY_PRIVATE_KEY")?;
        let mut raw = Zeroizing::new([0u8; 32]);
        hex::decode_to_slice(private.strip_prefix("0x").unwrap_or(&private), &mut *raw)
            .map_err(|_| anyhow!("POLY_PRIVATE_KEY must be a 32-byte hex scalar"))?;
        let key = SigningKey::from_slice(&*raw)
            .map_err(|_| anyhow!("invalid POLY_PRIVATE_KEY scalar"))?;
        let signer = signer::eth_address(key.verifying_key());
        let signature_type =
            match env::var("POLY_SIGNATURE_TYPE") {
                Ok(value) => value.parse::<u8>().ok().filter(|v| *v <= 2).context(
                    "POLY_SIGNATURE_TYPE must be 0 (EOA), 1 (PolyProxy) or 2 (GnosisSafe)",
                )?,
                Err(env::VarError::NotPresent) => 0,
                Err(err) => return Err(err).context("reading POLY_SIGNATURE_TYPE"),
            };
        let maker = match env::var("POLY_FUNDER") {
            Ok(value) => signer::address(&value).context("invalid POLY_FUNDER")?,
            Err(env::VarError::NotPresent) if signature_type == 0 => signer,
            Err(env::VarError::NotPresent) => {
                bail!("POLY_FUNDER is required for signature types 1 and 2")
            }
            Err(err) => return Err(err).context("reading POLY_FUNDER"),
        };
        ensure!(
            (signature_type == 0) == (maker == signer) && maker != [0; 20],
            "EOA funder must equal signer; Proxy/Safe funder must be the distinct funding wallet"
        );
        let api_secret_raw = required("POLY_API_SECRET")?;
        let api_secret = Zeroizing::new(decode_secret(&api_secret_raw)?);
        Ok(Self {
            key,
            api_key: required("POLY_API_KEY")?,
            api_secret_raw,
            api_secret,
            passphrase: required("POLY_API_PASSPHRASE")?,
            signer,
            maker,
            signature_type,
        })
    }

    fn headers(&self, method: &Method, path: &str, body: &str, now_s: i64) -> Result<HeaderMap> {
        let sig = mac(&self.api_secret, now_s, method, path, body);
        let addr = signer::checksum_address(self.signer);
        let stamp = now_s.to_string();
        let mut h = HeaderMap::new();
        for (key, value, sensitive) in [
            ("poly_address", addr.as_str(), false),
            ("poly_signature", sig.as_str(), true),
            ("poly_timestamp", stamp.as_str(), false),
            ("poly_api_key", self.api_key.as_str(), true),
            ("poly_passphrase", self.passphrase.as_str(), true),
        ] {
            let mut value =
                HeaderValue::from_str(value).with_context(|| format!("invalid {key} header"))?;
            value.set_sensitive(sensitive);
            h.insert(key, value);
        }
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        Ok(h)
    }

    fn redact(&self, raw: &str, extra: &[&str]) -> String {
        let mut safe = raw.to_owned();
        for secret in [
            self.api_key.as_str(),
            self.passphrase.as_str(),
            self.api_secret_raw.as_str(),
        ]
        .into_iter()
        .chain(extra.iter().copied())
        .filter(|s| !s.is_empty())
        {
            safe = safe.replace(secret, "[redacted]");
            let escaped = serde_json::to_string(secret).expect("serializing a string");
            safe = safe.replace(&escaped[1..escaped.len() - 1], "[redacted]");
        }
        safe
    }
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

struct Signed {
    body: String,
    order_id: String,
    signature: String,
}

fn signed_buy(
    creds: &Credentials,
    market: &Market,
    plan: &Plan,
    salt: u64,
    timestamp_ms: i64,
) -> Result<Signed> {
    let maker_amount = plan.price * 5;
    let order = OrderV2 {
        core: CoreOrder {
            salt: signer::uint(salt),
            maker: creds.maker,
            signer: creds.signer,
            token_id: signer::decimal_word(&market.up_token)?,
            maker_amount: signer::uint(maker_amount),
            taker_amount: signer::uint(SHARES_MICRO),
            side: 0,
            signature_type: creds.signature_type,
        },
        timestamp: signer::uint(timestamp_ms.try_into().context("invalid order timestamp")?),
        metadata: [0; 32],
        builder: [0; 32],
    };
    let digest = OrderHasher::v2(plan.neg_risk).digest_v2(&order);
    let signature = signer::sign(&creds.key, &digest)?;
    ensure!(
        signer::recover(&signature, &digest)? == creds.signer,
        "signed order recovery mismatch"
    );
    let signature = format!("0x{}", hex::encode(signature));
    let zeros = format!("0x{}", hex::encode([0u8; 32]));
    let body = serde_json::to_string(&json!({
        "order": {
            "salt": salt, "maker": signer::checksum_address(creds.maker), "signer": signer::checksum_address(creds.signer),
            "tokenId": market.up_token, "makerAmount": maker_amount.to_string(), "takerAmount": SHARES_MICRO.to_string(),
            "side": "BUY", "expiration": "0", "signatureType": creds.signature_type,
            "timestamp": timestamp_ms.to_string(), "metadata": zeros, "builder": zeros, "signature": signature,
        },
        "owner": creds.api_key.as_str(), "orderType": if plan.fok { "FOK" } else { "GTC" },
        "deferExec": false, "postOnly": !plan.fok,
    }))?;
    Ok(Signed {
        body,
        order_id: format!("0x{}", hex::encode(digest)),
        signature,
    })
}

struct Reply {
    status: StatusCode,
    rtt_ms: f64,
    body: String,
}

async fn request(
    client: &Client,
    creds: &Credentials,
    method: Method,
    body: &str,
    order_signature: &str,
) -> Result<Reply> {
    let headers = creds.headers(&method, ORDER_PATH, body, unix_us() / 1_000_000)?;
    let hmac = headers["poly_signature"].to_str()?;
    let started = Instant::now();
    let out = client
        .request(method.clone(), format!("{CLOB}{ORDER_PATH}"))
        .headers(headers.clone())
        .body(body.to_owned())
        .send()
        .await?;
    let status = out.status();
    let raw = out.text().await?;
    let rtt_ms = started.elapsed().as_secs_f64() * 1_000.0;
    if !status.is_success() {
        let message = creds.redact(&raw, &[hmac, order_signature]);
        if status == StatusCode::FORBIDDEN {
            eprintln!("{method} /order HTTP 403 (forbidden) in {rtt_ms:.3} ms: {message}");
        } else {
            eprintln!("{method} /order HTTP {status} in {rtt_ms:.3} ms: {message}");
        }
    }
    Ok(Reply {
        status,
        rtt_ms,
        body: raw,
    })
}

#[derive(Deserialize)]
struct Submit {
    success: bool,
    #[serde(rename = "orderID")]
    order_id: Option<String>,
    status: Option<String>,
}

#[derive(Deserialize)]
struct Cancel {
    canceled: Vec<String>,
}

#[derive(Deserialize)]
struct OrderState {
    id: String,
    status: String,
    size_matched: Value,
}

impl OrderState {
    fn matched_size(&self, id: &str) -> Result<f64> {
        ensure!(
            self.id.eq_ignore_ascii_case(id),
            "lookup returned a different order ID"
        );
        num(&self.size_matched)
            .filter(|size| *size >= 0.0)
            .context("lookup did not return a valid matched share count")
    }

    fn ended_without_a_match(&self) -> bool {
        ["canceled", "cancelled", "unmatched", "expired"]
            .iter()
            .any(|s| self.status.eq_ignore_ascii_case(s))
    }
}

async fn lookup_order(
    client: &Client,
    creds: &Credentials,
    id: &str,
) -> Result<Option<OrderState>> {
    let path = format!("/data/order/{id}");
    let response = client
        .get(format!("{CLOB}{path}"))
        .headers(creds.headers(&Method::GET, &path, "", unix_us() / 1_000_000)?)
        .send()
        .await?;
    if response.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let row: Option<OrderState> = response
        .error_for_status()?
        .json()
        .await
        .context("decoding order lookup")?;
    Ok(row)
}

async fn verify_fok(
    client: &Client,
    creds: &Credentials,
    id: &str,
    submitted_at: Instant,
    match_in_post_ms: Option<f64>,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + ORDER_OBSERVATION_LIMIT;
    let result = tokio::time::timeout_at(deadline, async {
        loop {
            if let Some(state) = lookup_order(client, creds, id).await? {
                let shares = state.matched_size(id)?;
                if shares == 5.0 {
                    let observed_ms = match_in_post_ms.unwrap_or_else(|| submitted_at.elapsed().as_secs_f64() * 1_000.0);
                    println!("CLOB reports 5 matched shares for {id}; first match evidence at {observed_ms:.3} ms ({}, includes network RTT)",
                        if match_in_post_ms.is_some() { "POST acknowledgement" } else { "read-only order polling" });
                    return Ok(());
                }
                ensure!(!state.ended_without_a_match(), "FOK ended with {shares} matched shares for {id}");
                ensure!(shares <= 5.0, "FOK unexpectedly matched {shares} shares for {id}");
            }
            tokio::time::sleep(ORDER_POLL_INTERVAL).await;
        }
    }).await.with_context(|| format!("five-share match not confirmed within five seconds; reconcile {id} via GET /data/order/{{id}}"))?;
    result.with_context(|| format!("verifying the FOK outcome for {id}"))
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
    let creds = Credentials::from_env()?;
    let client = http_client(Duration::from_secs(10))?;
    if !args.dry_run {
        let response = client.get(GEOBLOCK).send().await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(
            status.is_success(),
            "geoblock preflight HTTP {status}; no order sent: {}",
            creds.redact(&body, &[])
        );
        let response: Value = serde_json::from_str(&body)
            .context("decoding geoblock preflight response before any authenticated write")?;
        ensure!(
            response["blocked"].as_bool() == Some(false),
            "geoblock preflight did not permit submitting orders: {}",
            creds.redact(&body, &[])
        );
        println!(
            "Geoblock preflight: allowed; country={}",
            response["country"]
        );
    }
    let market = gamma::btc_15m(&client).await?;
    let n = if !args.dry_run && args.submit_safe_cancel {
        args.count
    } else {
        1
    };
    for i in 1..=n {
        let plan = plan(&client, &market, args.ioc_5share, !args.dry_run).await?;
        let mut random = [0; 8];
        OsRng
            .try_fill_bytes(&mut random)
            .map_err(|_| anyhow!("OS randomness unavailable"))?;
        let salt = u64::from_le_bytes(random) & ((1u64 << 53) - 1);
        let now = unix_us();
        if !args.dry_run {
            ensure!(
                now / 1_000_000 + 10 < market.end_ts_s,
                "market expires in ten seconds or less; no order sent"
            );
        }
        let signed = signed_buy(&creds, &market, &plan, salt, now / 1_000)?;
        if args.dry_run {
            let submit = creds.headers(&Method::POST, ORDER_PATH, &signed.body, now / 1_000_000)?;
            let cancel_body = json!({"orderID": signed.order_id}).to_string();
            let cancel =
                creds.headers(&Method::DELETE, ORDER_PATH, &cancel_body, now / 1_000_000)?;
            ensure!(
                submit["poly_signature"] != cancel["poly_signature"],
                "submit/cancel HMAC self-check failed"
            );
            println!("Dry run: signed CLOB V2 {} for {} and built POST and DELETE HMAC headers. No order sent.",
                if plan.fok { "FOK" } else { "post-only GTC" }, market.slug);
            return Ok(());
        }

        println!(
            "{i}/{n}: {} BUY 5 Up shares at limit {:.6} ({})",
            if plan.fok { "FOK" } else { "post-only GTC" },
            plan.price as f64 / 1e6,
            market.slug
        );
        let recovery = || {
            format!("submit outcome may be unknown; reconcile order {} via GET /data/order/{{id}} before submitting again", signed.order_id)
        };
        let submitted_at = Instant::now();
        let r = request(
            &client,
            &creds,
            Method::POST,
            &signed.body,
            &signed.signature,
        )
        .await
        .with_context(recovery)?;
        if !r.status.is_success() {
            if r.status.is_server_error() || r.status.as_u16() == 408 {
                bail!("{}", recovery());
            }
            bail!(
                "CLOB did not accept the order (HTTP {}); no further orders sent",
                r.status
            );
        }
        let accepted = serde_json::from_str::<Submit>(&r.body)
            .map_err(|_| anyhow!("unexpected submit response; {}", recovery()))?;
        if !accepted.success {
            eprintln!(
                "POST /order HTTP {} in {:.3} ms: {}",
                r.status,
                r.rtt_ms,
                creds.redact(&r.body, &[&signed.signature])
            );
            bail!(
                "CLOB reported success=false; verify order {} before retrying",
                signed.order_id
            );
        }
        // Use the actual CLOB ID, with the local EIP-712 order hash as the recovery reference.
        let order_id = accepted
            .order_id
            .filter(|s| {
                s.starts_with("0x")
                    && s.len() == 66
                    && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
            })
            .with_context(recovery)?;
        let state = accepted.status.as_deref().unwrap_or("unspecified");
        if plan.fok {
            println!(
                "POST /order HTTP {}: {order_id}, status={}, RTT {:.3} ms",
                r.status,
                creds.redact(state, &[&signed.signature]),
                r.rtt_ms
            );
            return verify_fok(
                &client,
                &creds,
                &order_id,
                submitted_at,
                state.eq_ignore_ascii_case("matched").then_some(r.rtt_ms),
            )
            .await;
        }

        let cancel_body = json!({"orderID": order_id}).to_string();
        let c = request(
            &client,
            &creds,
            Method::DELETE,
            &cancel_body,
            &signed.signature,
        )
        .await
        .with_context(|| {
            format!("cancel outcome unknown for {order_id}; reconcile before placing another order")
        })?;
        println!("POST /order HTTP {}: {order_id}, status={}, RTT {:.3} ms; DELETE /order HTTP {}, RTT {:.3} ms",
            r.status, creds.redact(state, &[&signed.signature]), r.rtt_ms, c.status, c.rtt_ms);
        let confirmed = c.status.is_success()
            && serde_json::from_str::<Cancel>(&c.body).is_ok_and(|body| {
                body.canceled
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case(&order_id))
            });
        if !confirmed {
            if c.status.is_success() {
                eprintln!(
                    "Cancellation acknowledgement: {}",
                    creds.redact(&c.body, &[&signed.signature])
                );
            }
            bail!("cancel not confirmed for {order_id}; reconcile the order before continuing");
        }
        ensure!(
            state.eq_ignore_ascii_case("live"),
            "unexpected post-only submit status; check {order_id} for fills before continuing"
        );
        let lookup = lookup_order(&client, &creds, &order_id)
            .await
            .with_context(|| format!("canceled {order_id}, but could not verify its matched size"))?
            .with_context(|| format!("canceled {order_id}, but order lookup has no record yet"))?;
        let shares = lookup.matched_size(&order_id)?;
        ensure!(
            shares == 0.0,
            "order {order_id} matched {shares} shares before cancellation; stopping the probe"
        );
        println!("Cancellation confirmed for {order_id}; lookup reports zero matched shares");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
