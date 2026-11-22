//! CLOB V2 REST boundary. Diagnostics carry typed outcomes, never response bodies or headers.
use std::{
    collections::HashSet,
    fmt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use futures_util::future::try_join_all;
use reqwest::{Client, Method};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::{
    clob_auth::{Credentials, Side, Signed},
    gamma::Market,
    unix_us, CLOB,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Restricted,
    Transport,
    Http(u16),
    OrderReject(&'static str),
    Schema,
    Local,
    Rejected,
    Unconfirmed,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(status) => write!(f, "HTTP {status} (body redacted)"),
            Self::OrderReject(reason) => write!(f, "order_reject:{reason}"),
            e => write!(f, "{e:?} (body redacted)"),
        }
    }
}
impl std::error::Error for Failure {}

pub type Result<T> = std::result::Result<T, Failure>;

#[derive(Clone, Copy, Debug)]
pub struct HttpSample {
    pub rtt_ms: f64,
    pub failed: bool,
    pub restricted: bool,
}

#[derive(Clone)]
pub struct Clob {
    write_client: Client,
    read_client: Client,
    creds: Option<Arc<Credentials>>,
    restricted: Arc<AtomicBool>,
    health: Option<mpsc::UnboundedSender<HttpSample>>,
    origin: String,
}

#[derive(Debug)]
pub struct Timed<T> {
    pub value: T,
    pub rtt_ms: f64,
}

fn denied_text(msg: &str) -> bool {
    let s = msg.to_ascii_lowercase();
    [
        "restricted",
        "close-only",
        "closed-only",
        "close only",
        "closed only",
        "closed_only",
        "close_only",
        "geoblocked",
        "geo-blocked",
        "not available in your region",
        "not allowed in your jurisdiction",
    ]
    .iter()
    .any(|x| s.contains(x))
}

pub fn restricted_message(v: &Value) -> bool {
    denied_text(&v.to_string())
}

fn classify_order_reject(raw: &str) -> &'static str {
    let s = raw.to_ascii_lowercase();
    if s.contains("no orders found to match") || s.contains("couldn't be fully filled") || s.contains("fak") {
        "fak_no_match"
    } else if s.contains("crosses book") || s.contains("post-only") || s.contains("post_only") || s.contains("postonly") {
        "post_only_cross"
    } else if s.contains("not enough balance") || s.contains("insufficient") || s.contains("allowance") {
        "insufficient_balance"
    } else if s.contains("lower than the minimum") || s.contains("min size") || s.contains("minimum") {
        "min_size"
    } else if s.contains("self-trade") || s.contains("self trade") {
        "self_trade"
    } else if s.contains("invalid signature") {
        "invalid_signature"
    } else if s.contains("expired") || s.contains("market closed") || s.contains("not accepting") {
        "market_closed"
    } else {
        "http_400"
    }
}

fn denied_body(v: &Value) -> bool {
    for k in [
        "error",
        "errorMsg",
        "error_msg",
        "message",
        "reason",
        "code",
    ] {
        if let Some(v) = v.get(k).filter(|x| !x.is_null()) {
            if denied_text(&v.to_string()) {
                return true;
            }
        }
    }
    v["closed_only"] == true
        || v.as_str().is_some_and(denied_text)
        || v["not_canceled"]
            .as_object()
            .is_some_and(|rows| rows.values().any(|entry| denied_text(&entry.to_string())))
}

pub fn order_id(id: &str) -> Option<String> {
    (id.len() == 66 && id.starts_with("0x") && id.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit))
        .then(|| id.to_ascii_lowercase())
}

pub fn number(v: &Value) -> Option<f64> {
    let x = v.as_f64().or_else(|| v.as_str()?.parse().ok())?;
    (x.is_finite() && x >= 0.0).then_some(x)
}

fn decimal(s: &str) -> Result<f64> {
    if s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit() || c == b'.') {
        return Err(Failure::Schema);
    }
    s.parse::<f64>()
        .ok()
        .filter(|x| x.is_finite() && *x >= 0.0)
        .ok_or(Failure::Schema)
}

fn micros(s: &str) -> Result<f64> {
    s.parse::<u128>()
        .map(|x| x as f64 / 1_000_000.0)
        .map_err(|_| Failure::Schema)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Live,
    Matched,
    Delayed,
    Unmatched,
    Canceled,
}

impl State {
    fn parse(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "live" => Ok(Self::Live),
            "matched" => Ok(Self::Matched),
            "delayed" => Ok(Self::Delayed),
            "unmatched" => Ok(Self::Unmatched),
            "canceled"
            | "cancelled"
            | "expired"
            | "canceled_market_resolved"
            | "cancelled_market_resolved" => Ok(Self::Canceled),
            _ => Err(Failure::Schema),
        }
    }

    pub fn terminal(self) -> bool {
        matches!(self, Self::Matched | Self::Unmatched | Self::Canceled)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Matched => "matched",
            Self::Delayed => "delayed",
            Self::Unmatched => "unmatched",
            Self::Canceled => "canceled",
        }
    }

    pub fn from_user(v: &Value) -> Option<Self> {
        if v["type"] == "CANCELLATION" {
            return Some(Self::Canceled);
        }
        Self::parse(v["status"].as_str()?).ok()
    }
}

#[derive(Deserialize)]
struct Post {
    success: bool,
    #[serde(rename = "orderID", default)]
    id: String,
    #[serde(default)]
    status: String,
    #[serde(rename = "makingAmount", default)]
    making: String,
    #[serde(rename = "takingAmount", default)]
    taking: String,
    #[serde(rename = "errorMsg", default)]
    error_msg: String,
}

#[derive(Debug)]
pub struct Submitted {
    pub id: String,
    pub state: State,
    pub shares: f64,
    pub quote: f64,
}

fn submit_response(v: Value, side: Side) -> Result<Submitted> {
    let p: Post = serde_json::from_value(v).map_err(|_| Failure::Schema)?;
    if !p.success {
        return Err(if p.error_msg.is_empty() {
            Failure::Rejected
        } else {
            Failure::OrderReject(classify_order_reject(&p.error_msg))
        });
    }
    let state = State::parse(&p.status)?;
    let amt = |s: &str| {
        if s.is_empty() && state != State::Matched {
            Ok(0.0)
        } else {
            decimal(s)
        }
    };
    let (making, taking) = (amt(&p.making)?, amt(&p.taking)?);
    let (shares, quote) = match side {
        Side::Buy => (taking, making),
        Side::Sell => (making, taking),
    };
    if (shares == 0.0) != (quote == 0.0) || (state == State::Matched && shares == 0.0) {
        return Err(Failure::Schema);
    }
    Ok(Submitted {
        id: order_id(&p.id).ok_or(Failure::Schema)?,
        state,
        shares,
        quote,
    })
}

#[derive(Deserialize)]
struct RawOrder {
    id: String,
    market: String,
    asset_id: String,
    side: Side,
    original_size: String,
    size_matched: String,
    price: String,
    status: String,
}

#[derive(Debug)]
pub struct OpenOrder {
    pub id: String,
    pub market: String,
    pub token_id: String,
    pub side: Side,
    pub original_size: f64,
    pub matched: f64,
    pub price: f64,
    pub state: State,
}

impl TryFrom<RawOrder> for OpenOrder {
    type Error = Failure;
    fn try_from(r: RawOrder) -> Result<Self> {
        let (original_size, matched, price) = (
            decimal(&r.original_size)?,
            decimal(&r.size_matched)?,
            decimal(&r.price)?,
        );
        if original_size <= 0.0 || !(0.0 < price && price < 1.0) {
            return Err(Failure::Schema);
        }
        Ok(Self {
            id: order_id(&r.id).ok_or(Failure::Schema)?,
            market: r.market,
            token_id: r.asset_id,
            side: r.side,
            original_size,
            matched,
            price,
            state: State::parse(&r.status)?,
        })
    }
}

#[derive(Deserialize)]
struct Page {
    data: Vec<RawOrder>,
    next_cursor: String,
}

#[derive(Deserialize)]
pub struct Cancelled {
    pub canceled: Vec<String>,
    pub not_canceled: serde_json::Map<String, Value>,
}

pub struct Reconciliation {
    pub pusd: f64,
    pub balances: [f64; 2],
    pub open: Vec<OpenOrder>,
    pub looked_up: Vec<OpenOrder>,
}

impl Clob {
    pub fn new(
        client: Client,
        creds: Option<Arc<Credentials>>,
        health: Option<mpsc::UnboundedSender<HttpSample>>,
    ) -> Self {
        Self::with_clients(client.clone(), client, creds, health)
    }

    pub fn with_clients(
        write_client: Client,
        read_client: Client,
        creds: Option<Arc<Credentials>>,
        health: Option<mpsc::UnboundedSender<HttpSample>>,
    ) -> Self {
        Self {
            write_client,
            read_client,
            creds,
            restricted: Arc::new(AtomicBool::new(false)),
            health,
            origin: CLOB.into(),
        }
    }

    pub fn restricted(&self) -> bool {
        self.restricted.load(Ordering::Acquire)
    }

    fn report<T>(&self, result: Result<T>, start: Instant) -> Result<Timed<T>> {
        let rtt_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let restricted = matches!(result, Err(Failure::Restricted));
        if restricted {
            self.restricted.store(true, Ordering::Release);
        }
        // Normal CLOB 400 microstructure rejects (FAK no-match, postOnly cross) are
        // fast healthy responses, not infrastructure failures under R5.
        let failed = result.is_err() && !matches!(result, Err(Failure::OrderReject(_)));
        if let Some(tx) = &self.health {
            let _ = tx.send(HttpSample {
                rtt_ms,
                failed,
                restricted,
            });
        }
        result.map(|value| Timed { value, rtt_ms })
    }

    async fn call<T>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: &str,
        public: bool,
        parse: impl FnOnce(Option<Value>) -> Result<T>,
    ) -> Result<Timed<T>> {
        let start = Instant::now();
        // The one exception to the R8 latch is an explicit shutdown cancel-all.
        if self.restricted() && !(method == Method::DELETE && path == "/cancel-all") {
            return Err(Failure::Restricted);
        }
        let result = async {
            let client = match method {
                Method::GET => &self.read_client,
                _ => &self.write_client,
            };
            let mut req = client
                .request(method.clone(), format!("{}{path}", self.origin))
                .query(query);
            if !public {
                let creds = self.creds.as_ref().ok_or(Failure::Local)?;
                req = req.headers(
                    creds
                        .headers(&method, path, body, unix_us() / 1_000_000)
                        .map_err(|_| Failure::Local)?,
                );
            }
            if !body.is_empty() {
                req = req.body(body.to_owned());
            }
            let response = req.send().await.map_err(|_| Failure::Transport)?;
            let status = response.status();
            if status.as_u16() == 403 {
                return Err(Failure::Restricted);
            }
            let bytes = response.bytes().await.map_err(|_| Failure::Transport)?;
            let v = serde_json::from_slice::<Value>(&bytes);
            if v.as_ref().is_ok_and(denied_body)
                || ((!status.is_success() || v.is_err())
                    && denied_text(&String::from_utf8_lossy(&bytes)))
            {
                return Err(Failure::Restricted);
            }
            if status.as_u16() == 404 && path.starts_with("/data/order/") {
                return parse(None);
            }
            if !status.is_success() {
                if status.as_u16() == 400 && method == Method::POST && path == "/order" {
                    return Err(Failure::OrderReject(classify_order_reject(
                        &String::from_utf8_lossy(&bytes),
                    )));
                }
                return Err(Failure::Http(status.as_u16()));
            }
            parse(Some(v.map_err(|_| Failure::Schema)?))
        }
        .await;
        self.report(result, start)
    }

    pub async fn book(&self, id: &str) -> Result<Value> {
        self.call(Method::GET, "/book", &[("token_id", id)], "", true, value)
            .await
            .map(|t| t.value)
    }

    pub async fn closed_only(&self) -> Result<()> {
        self.call(
            Method::GET,
            "/auth/ban-status/closed-only",
            &[],
            "",
            false,
            |v| match value(v)?["closed_only"].as_bool() {
                Some(false) => Ok(()),
                Some(true) => Err(Failure::Restricted),
                None => Err(Failure::Schema),
            },
        )
        .await
        .map(|t| t.value)
    }

    pub async fn submit(&self, signed: &Signed, side: Side) -> Result<Timed<Submitted>> {
        self.call(Method::POST, "/order", &[], &signed.body, false, |v| {
            submit_response(value(v)?, side)
        })
        .await
    }

    pub async fn cancel(&self, id: &str) -> Result<Timed<Cancelled>> {
        let id = order_id(id).ok_or(Failure::Local)?;
        let body = json!({"orderID":id}).to_string();
        self.call(Method::DELETE, "/order", &[], &body, false, decode)
            .await
    }

    pub async fn cancel_all(&self) -> Result<Timed<Cancelled>> {
        self.call(Method::DELETE, "/cancel-all", &[], "", false, decode)
            .await
    }

    pub async fn lookup(&self, id: &str) -> Result<Option<OpenOrder>> {
        let id = order_id(id).ok_or(Failure::Local)?;
        self.call(
            Method::GET,
            &format!("/data/order/{id}"),
            &[],
            "",
            false,
            |v| {
                let Some(v) = v.filter(|v| !v.is_null()) else {
                    return Ok(None);
                };
                let o = OpenOrder::try_from(decode::<RawOrder>(Some(v))?)?;
                if o.id != id {
                    return Err(Failure::Schema);
                }
                Ok(Some(o))
            },
        )
        .await
        .map(|t| t.value)
    }

    async fn balance(&self, token_id: Option<&str>) -> Result<f64> {
        let st = self
            .creds
            .as_ref()
            .ok_or(Failure::Local)?
            .signature_type
            .to_string();
        let mut query = vec![
            ("signature_type", st.as_str()),
            (
                "asset_type",
                if token_id.is_some() {
                    "CONDITIONAL"
                } else {
                    "COLLATERAL"
                },
            ),
        ];
        if let Some(id) = token_id {
            query.push(("token_id", id));
        }
        self.call(Method::GET, "/balance-allowance", &query, "", false, |v| {
            micros(value(v)?["balance"].as_str().ok_or(Failure::Schema)?)
        })
        .await
        .map(|t| t.value)
    }

    async fn open_orders(&self, market: &str) -> Result<Vec<OpenOrder>> {
        let mut cursor = "MA==".to_owned();
        let mut visited = HashSet::new();
        let mut seen = HashSet::new();
        let mut rows = vec![];
        while !cursor.is_empty() && cursor != "LTE=" {
            if visited.len() >= 128 || !visited.insert(cursor.clone()) {
                return Err(Failure::Schema);
            }
            let page: Page = self
                .call(
                    Method::GET,
                    "/data/orders",
                    &[("next_cursor", &cursor), ("market", market)],
                    "",
                    false,
                    decode,
                )
                .await?
                .value;
            for r in page.data {
                let row = OpenOrder::try_from(r)?;
                if row.market != market || !seen.insert(row.id.clone()) {
                    return Err(Failure::Schema);
                }
                rows.push(row);
            }
            cursor = page.next_cursor;
        }
        Ok(rows)
    }

    pub async fn reconcile(
        &self,
        market: &Market,
        outstanding: &[String],
    ) -> Result<Reconciliation> {
        let open = self.open_orders(&market.condition_id).await?;
        let looked_up = try_join_all(
            outstanding
                .iter()
                .filter(|id| !open.iter().any(|o| &o.id == *id))
                .map(|id| self.lookup(id)),
        )
        .await?
        .into_iter()
        .flatten()
        .collect();
        // Read balances after order evidence. Never return a mixed partial result.
        let (pusd, up, down) = tokio::try_join!(
            self.balance(None),
            self.balance(Some(&market.up_token)),
            self.balance(Some(&market.down_token))
        )?;
        Ok(Reconciliation {
            pusd,
            balances: [up, down],
            open,
            looked_up,
        })
    }
}

fn value(v: Option<Value>) -> Result<Value> {
    v.ok_or(Failure::Schema)
}
fn decode<T: serde::de::DeserializeOwned>(v: Option<Value>) -> Result<T> {
    serde_json::from_value(value(v)?).map_err(|_| Failure::Schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn post_amounts_are_human_decimals_but_balance_is_micro_u128() {
        let id = format!("0x{}", "12".repeat(32));
        let v = json!({"success":true,"orderID":id,"status":"matched",
            "makingAmount":"2.5800","takingAmount":"5.16","errorMsg":""});
        let b = submit_response(v.clone(), Side::Buy).unwrap();
        let s = submit_response(v, Side::Sell).unwrap();
        assert_eq!((b.shares, b.quote), (5.16, 2.58));
        assert_eq!((s.shares, s.quote), (2.58, 5.16));
        assert_eq!(micros("298797259"), Ok(298.797259));
        assert!(micros("18446744073709551616").is_ok());
        assert!(micros("2.58").is_err());
        let delayed = json!({"success":true,"orderID":id,"status":"delayed","makingAmount":"","takingAmount":"","errorMsg":""});
        assert_eq!(
            submit_response(delayed, Side::Buy).unwrap().state,
            State::Delayed
        );
    }

    #[test]
    fn detects_authoritative_restrictions_and_redacts() {
        for body in [
            json!({"closed_only":true}),
            json!({"success":false,"errorMsg":"account restricted"}),
            json!({"error":{"reason":"Close-Only"}}),
            json!({"not_canceled":{"id":"closed only"}}),
        ] {
            assert!(denied_body(&body));
        }
        assert!(!denied_body(&json!({"closed_only":false,"errorMsg":""})));
        assert_eq!(Failure::Http(400).to_string(), "HTTP 400 (body redacted)");
        assert_eq!(
            Failure::OrderReject(classify_order_reject(
                "no orders found to match with FAK order"
            ))
            .to_string(),
            "order_reject:fak_no_match"
        );
        assert_eq!(
            Failure::OrderReject(classify_order_reject(
                "invalid post-only order: order crosses book"
            ))
            .to_string(),
            "order_reject:post_only_cross"
        );
    }
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use crate::{clob_auth::mac, gamma::Kind};
    use std::future::{ready, Future};
    use std::str::FromStr;
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn loopback(
        n: usize,
        reply: impl Fn(&str, &str, &str) -> (u16, Value) + Send + Sync + 'static,
    ) -> (Clob, tokio::task::JoinHandle<Vec<String>>) {
        let (origin, runner) = wire_peer(n, move |method, url, body, _| {
            ready(reply(&method, &url, &body))
        })
        .await;
        let mut clob = Clob::new(
            wire_client("shared"),
            Some(Arc::new(Credentials::fixture(3))),
            None,
        );
        clob.origin = origin;
        (clob, runner)
    }

    fn wire_client(lane: &'static str) -> Client {
        Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(3))
            .user_agent(lane)
            .build()
            .unwrap()
    }

    async fn wire_peer<F, Fut>(n: usize, reply: F) -> (String, tokio::task::JoinHandle<Vec<String>>)
    where
        F: Fn(String, String, String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = (u16, Value)> + Send + 'static,
    {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let reply = Arc::new(reply);
        let runner = tokio::spawn(async move {
            let mut workers = Vec::new();
            for _ in 0..n {
                let (mut io, _) = tokio::time::timeout(Duration::from_secs(4), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
                let reply = reply.clone();
                workers.push(tokio::spawn(async move {
                let mut bytes = vec![];
                let mut buf = [0; 4096];
                let (header_end, len);
                loop {
                    let n = io.read(&mut buf).await.unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&buf[..n]);
                    if let Some(end) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
                        let h = std::str::from_utf8(&bytes[..end]).unwrap();
                        header_end = end + 4;
                        len = h
                            .lines()
                            .filter_map(|l| l.split_once(':'))
                            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                            .map_or(0, |(_, v)| v.trim().parse::<usize>().unwrap());
                        break;
                    }
                }
                while bytes.len() < header_end + len {
                    let n = io.read(&mut buf).await.unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&buf[..n]);
                }
                let h = std::str::from_utf8(&bytes[..header_end]).unwrap();
                let mut request = h.lines().next().unwrap().split_whitespace();
                let method = request.next().unwrap();
                let url = request.next().unwrap();
                let body = std::str::from_utf8(&bytes[header_end..header_end + len]).unwrap();
                let get = |key: &str| {
                    h.lines()
                        .filter_map(|l| l.split_once(':'))
                        .find(|(k, _)| k.eq_ignore_ascii_case(key))
                        .map(|(_, value)| value.trim())
                };
                let path = url.split_once('?').map_or(url, |(p, _)| p);
                if path == "/book" {
                    assert_eq!(get("POLY_SIGNATURE"), None);
                } else {
                    let stamp = get("POLY_TIMESTAMP").unwrap().parse::<i64>().unwrap();
                    assert_eq!(
                        get("POLY_SIGNATURE").unwrap(),
                        mac(&[1], stamp, &Method::from_str(method).unwrap(), path, body)
                    );
                    assert_eq!(
                        get("POLY_ADDRESS"),
                        Some("0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf")
                    );
                }
                let seen = format!("{method} {path}");
                let (status, json) = reply(method.into(), url.into(), body.into(), get("user-agent").unwrap().into()).await;
                let s = json.to_string();
                io.write_all(format!("HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{s}",s.len()).as_bytes()).await.unwrap();
                seen
                }));
            }
            let mut seen = Vec::new();
            for worker in workers {
                seen.push(worker.await.unwrap());
            }
            seen
        });
        (format!("http://{address}"), runner)
    }

    fn order(id: &str, status: &str) -> Value {
        json!({"id":id,"market":"market","asset_id":"11","side":"BUY",
            "original_size":"5.0","size_matched":"1.2","price":"0.52","status":status})
    }

    #[tokio::test]
    async fn authenticated_reconciliation_paginates_and_signs_only_paths() {
        let a = format!("0x{}", "11".repeat(32));
        let b = format!("0x{}", "22".repeat(32));
        let id2 = b.clone();
        let missing = format!("0x{}", "33".repeat(32));
        let id3 = missing.clone();
        let (clob, peer) = loopback(7, move |method, url, body| {
            assert_eq!((method, body), ("GET", ""));
            let u = reqwest::Url::parse(&format!("http://localhost{url}")).unwrap();
            let q: std::collections::HashMap<_, _> = u.query_pairs().into_owned().collect();
            match u.path() {
                "/auth/ban-status/closed-only" => (200, json!({"closed_only":false})),
                "/data/orders" => {
                    assert_eq!(q["market"], "market");
                    match &*q["next_cursor"] {
                        "MA==" => (
                            200,
                            json!({"data":[order(&a,"LIVE")],"next_cursor":"next/page="}),
                        ),
                        "next/page=" => (
                            200,
                            json!({"data":[order(&id2,"LIVE")],"next_cursor":"LTE="}),
                        ),
                        _ => panic!("unexpected pagination cursor"),
                    }
                }
                "/balance-allowance" => {
                    assert_eq!(q["signature_type"], "3");
                    let balance = if q["asset_type"] == "COLLATERAL" {
                        "298797259"
                    } else if q["token_id"] == "11" {
                        "1200000"
                    } else {
                        "2500001"
                    };
                    (200, json!({"balance":balance,"allowances":{}}))
                }
                request if request == format!("/data/order/{id3}") => {
                    (200, order(&id3, "CANCELED"))
                }
                _ => panic!("unexpected path"),
            }
        })
        .await;
        let m = Market {
            kind: Kind::Btc15m,
            slot_s: 0,
            slug: "slot".into(),
            condition_id: "market".into(),
            up_token: "11".into(),
            down_token: "22".into(),
            neg_risk: false,
            tick_size: 0.01,
            min_size: 5.0,
            end_ts_s: 900,
        };
        clob.closed_only().await.unwrap();
        let snapshot = clob.reconcile(&m, &[b, missing]).await.unwrap();
        assert_eq!(snapshot.pusd, 298.797259);
        assert_eq!(snapshot.balances, [1.2, 2.500001]);
        assert_eq!(snapshot.open.len(), 2);
        assert_eq!(snapshot.looked_up[0].state, State::Canceled);
        assert_eq!(peer.await.unwrap().len(), 7);
    }

    #[tokio::test]
    async fn dedicated_clients_route_all_methods_and_writes_finish_during_parallel_lookups() {
        let ids = ["11", "22", "33", "44"].map(|hex| format!("0x{}", hex.repeat(32)));
        let server_ids = ids.clone();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Barrier::new(4));
        let (origin, peer) = wire_peer(12, {
            let (started, release) = (started.clone(), release.clone());
            move |method, url, body, lane| {
                let (started, release, ids) =
                    (started.clone(), release.clone(), server_ids.clone());
                async move {
                    assert_eq!(lane, if method == "GET" { "reader" } else { "writer" });
                    let path = url.split_once('?').map_or(url.as_str(), |(p, _)| p);
                    match (method.as_str(), path) {
                        ("GET", "/book") => (200, json!({"asset_id": "11"})),
                        ("GET", "/auth/ban-status/closed-only") => {
                            (200, json!({"closed_only":false}))
                        }
                        ("GET", "/data/orders") => (
                            200,
                            json!({"data":[order(&ids[0], "LIVE")],"next_cursor":"LTE="}),
                        ),
                        ("GET", "/balance-allowance") => (200, json!({"balance":"5000000"})),
                        ("GET", path) if path.starts_with("/data/order/") => {
                            let id = path.trim_start_matches("/data/order/");
                            assert!(ids[1..].iter().any(|expected| expected == id));
                            started.notify_one();
                            // No lookup may complete until all three reach the server and the writes finish.
                            release.wait().await;
                            if id == ids[2] {
                                (404, json!({}))
                            } else {
                                (200, order(id, "CANCELED"))
                            }
                        }
                        ("POST", "/order") => {
                            assert_eq!(
                                serde_json::from_str::<Value>(&body).unwrap()["orderType"],
                                "GTC"
                            );
                            (
                                200,
                                json!({"success":true,"orderID":ids[0],"status":"live"}),
                            )
                        }
                        ("DELETE", "/order") => {
                            assert_eq!(
                                serde_json::from_str::<Value>(&body).unwrap()["orderID"],
                                ids[0]
                            );
                            (200, json!({"canceled":[ids[0]],"not_canceled":{}}))
                        }
                        ("DELETE", "/cancel-all") => {
                            (200, json!({"canceled":[],"not_canceled":{}}))
                        }
                        _ => panic!("unexpected request {method} {url}"),
                    }
                }
            }
        })
        .await;
        let creds = Arc::new(Credentials::fixture(3));
        let mut clob = Clob::with_clients(
            wire_client("writer"),
            wire_client("reader"),
            Some(creds.clone()),
            None,
        );
        clob.origin = origin;
        let market = Market {
            kind: Kind::Btc15m,
            slot_s: 0,
            slug: "slot".into(),
            condition_id: "market".into(),
            up_token: "11".into(),
            down_token: "22".into(),
            neg_risk: false,
            tick_size: 0.01,
            min_size: 5.0,
            end_ts_s: 900,
        };
        let signed = creds
            .sign_order(
                crate::clob_auth::WireOrder {
                    token_id: "11",
                    side: Side::Buy,
                    order_type: crate::clob_auth::OrderType::Gtx,
                    maker_amount: 2_500_000,
                    taker_amount: 5_000_000,
                    neg_risk: false,
                },
                1795342000000,
            )
            .unwrap();
        assert_eq!(clob.book("11").await.unwrap()["asset_id"], "11");
        clob.closed_only().await.unwrap();
        let r = tokio::time::timeout(Duration::from_secs(5), async {
            let (snapshot, ()) = tokio::join!(clob.reconcile(&market, &ids), async {
                started.notified().await;
                let posted = clob.submit(&signed, Side::Buy).await.unwrap().value;
                assert_eq!(posted.id, ids[0]);
                assert_eq!(
                    clob.cancel(&posted.id).await.unwrap().value.canceled,
                    [ids[0].clone()]
                );
                clob.cancel_all().await.unwrap();
                release.wait().await;
            });
            snapshot.unwrap()
        })
        .await
        .unwrap();
        assert_eq!(r.open[0].id, ids[0]);
        assert_eq!(
            r.looked_up
                .iter()
                .map(|x| x.id.as_str())
                .collect::<Vec<_>>(),
            [&ids[1], &ids[3]]
        );
        assert_eq!((r.pusd, r.balances), (5.0, [5.0; 2]));
        assert_eq!(peer.await.unwrap().len(), 12);
    }

    #[tokio::test]
    async fn forbidden_post_is_not_retried_and_only_cancel_all_is_permitted() {
        let (clob, peer) = loopback(2, |method, path, body| {
            if method == "POST" {
                assert_eq!(path, "/order");
                let v: Value = serde_json::from_str(body).unwrap();
                assert_eq!(v["orderType"], "FAK");
                (403, json!({"error":"private payload must be redacted"}))
            } else {
                assert_eq!((method, path, body), ("DELETE", "/cancel-all", ""));
                (200, json!({"canceled":[],"not_canceled":{}}))
            }
        })
        .await;
        let signed = Credentials::fixture(3)
            .sign_order(
                crate::clob_auth::WireOrder {
                    token_id: "1",
                    side: Side::Buy,
                    order_type: crate::clob_auth::OrderType::Fak,
                    maker_amount: 2_500_000,
                    taker_amount: 5_000_000,
                    neg_risk: false,
                },
                1795342000000,
            )
            .unwrap();
        assert_eq!(
            clob.submit(&signed, Side::Buy).await.unwrap_err(),
            Failure::Restricted
        );
        assert!(clob.restricted());
        assert_eq!(
            clob.submit(&signed, Side::Buy).await.unwrap_err(),
            Failure::Restricted
        );
        assert_eq!(clob.closed_only().await, Err(Failure::Restricted));
        assert!(clob
            .cancel_all()
            .await
            .unwrap()
            .value
            .not_canceled
            .is_empty());
        assert_eq!(peer.await.unwrap(), ["POST /order", "DELETE /cancel-all"]);
    }

    #[tokio::test]
    async fn closed_only_startup_allows_cleanup_but_no_authenticated_trading_path() {
        let (clob, peer) = loopback(2, |method, path, body| match (method, path, body) {
            ("GET", "/auth/ban-status/closed-only", "") => (200, json!({"closed_only":true})),
            ("DELETE", "/cancel-all", "") => (200, json!({"canceled":[],"not_canceled":{}})),
            _ => panic!("unexpected closed-only request"),
        })
        .await;
        assert_eq!(clob.closed_only().await, Err(Failure::Restricted));
        assert_eq!(
            clob.cancel("0x0000000000000000000000000000000000000000000000000000000000000000")
                .await
                .err(),
            Some(Failure::Restricted)
        );
        clob.cancel_all().await.unwrap();
        assert_eq!(
            peer.await.unwrap(),
            ["GET /auth/ban-status/closed-only", "DELETE /cancel-all"]
        );
    }

    #[tokio::test]
    async fn order_reject_400_classifies_reason_and_does_not_trip_r5_health() {
        let (mut clob, peer) = loopback(1, |method, path, _| {
            assert_eq!((method, path), ("POST", "/order"));
            (400, json!({"error":"no orders found to match with FAK order"}))
        })
        .await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        clob.health = Some(tx);
        let signed = Credentials::fixture(3)
            .sign_order(
                crate::clob_auth::WireOrder {
                    token_id: "1",
                    side: Side::Buy,
                    order_type: crate::clob_auth::OrderType::Fak,
                    maker_amount: 2_500_000,
                    taker_amount: 5_000_000,
                    neg_risk: false,
                },
                1795342000000,
            )
            .unwrap();
        assert_eq!(
            clob.submit(&signed, Side::Buy).await.unwrap_err(),
            Failure::OrderReject("fak_no_match")
        );
        let sample = rx.try_recv().unwrap();
        assert!(!sample.failed);
        assert!(!sample.restricted);
        assert_eq!(peer.await.unwrap(), ["POST /order"]);
    }
}
