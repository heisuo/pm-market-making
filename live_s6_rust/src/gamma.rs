use anyhow::{bail, ensure, Context, Result};
use chrono::DateTime;
use reqwest::Client;
use serde::{Deserialize, Serialize};

const GAMMA: &str = "https://gamma-api.polymarket.com";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum Kind {
    #[serde(rename = "btc-15m")]
    Btc15m,
    #[serde(rename = "eth-15m")]
    Eth15m,
    #[serde(rename = "sol-15m")]
    Sol15m,
    #[serde(rename = "xrp-15m")]
    Xrp15m,
    #[serde(rename = "btc-5m")]
    Btc5m,
}

impl Kind {
    pub const STRESS: [Self; 5] = [
        Self::Btc15m,
        Self::Eth15m,
        Self::Sol15m,
        Self::Xrp15m,
        Self::Btc5m,
    ];

    pub fn period(self) -> i64 {
        if self == Self::Btc5m {
            300
        } else {
            900
        }
    }

    pub fn slot(self, unix_s: i64) -> i64 {
        unix_s.div_euclid(self.period()) * self.period()
    }

    fn slug(self, slot: i64) -> String {
        let prefix = match self {
            Self::Btc15m => "btc-updown-15m",
            Self::Eth15m => "eth-updown-15m",
            Self::Sol15m => "sol-updown-15m",
            Self::Xrp15m => "xrp-updown-15m",
            Self::Btc5m => "btc-updown-5m",
        };
        format!("{prefix}-{slot}")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Market {
    pub kind: Kind,
    pub slot_s: i64,
    pub slug: String,
    pub condition_id: String,
    pub up_token: String,
    pub down_token: String,
    pub neg_risk: bool,
    pub tick_size: f64,
    pub min_size: f64,
    pub end_ts_s: i64,
}

#[derive(Deserialize)]
struct Event {
    slug: String,
    markets: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    slug: Option<String>,
    condition_id: String,
    clob_token_ids: StringArray,
    outcomes: StringArray,
    neg_risk: bool,
    order_price_min_tick_size: Number,
    order_min_size: Number,
    end_date: String,
    closed: Option<bool>,
    active: Option<bool>,
    accepting_orders: Option<bool>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StringArray {
    Native(Vec<String>),
    Encoded(String),
}

impl StringArray {
    fn decode(self) -> Result<Vec<String>> {
        match self {
            Self::Native(values) => Ok(values),
            Self::Encoded(raw) => Ok(serde_json::from_str(&raw)?),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Number {
    Raw(f64),
    Text(String),
}

impl Number {
    fn positive(self) -> Result<f64> {
        let n = match self {
            Self::Raw(n) => n,
            Self::Text(n) => n.parse()?,
        };
        ensure!(n.is_finite() && n > 0.0, "invalid Gamma order increment");
        Ok(n)
    }
}

fn parse(kind: Kind, slot_s: i64, event: Event) -> Result<Market> {
    let slug = kind.slug(slot_s);
    ensure!(event.slug == slug, "Gamma event slug mismatch for {slug}");
    let mut reason = None;
    for entry in event.markets {
        if entry.slug.as_ref().is_some_and(|s| s != &slug)
            || entry.closed == Some(true)
            || entry.active == Some(false)
            || entry.accepting_orders == Some(false)
        {
            continue;
        }
        let parsed = (|| {
            let outcomes = entry.outcomes.decode()?;
            let tokens = entry.clob_token_ids.decode()?;
            ensure!(
                outcomes.len() == 2 && tokens.len() == 2 && tokens[0] != tokens[1],
                "expected distinct Up/Down token IDs"
            );
            ensure!(
                tokens
                    .iter()
                    .all(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit())),
                "invalid decimal token ID"
            );
            let token = |name: &str| {
                outcomes
                    .iter()
                    .position(|o| o.eq_ignore_ascii_case(name))
                    .map(|i| tokens[i].clone())
                    .with_context(|| format!("Gamma market lacks {name} outcome"))
            };
            let end_ts_s = DateTime::parse_from_rfc3339(&entry.end_date)?.timestamp();
            ensure!(
                end_ts_s == slot_s + kind.period(),
                "Gamma market end does not match slot"
            );
            ensure!(
                !entry.condition_id.is_empty(),
                "Gamma condition ID is empty"
            );
            Ok(Market {
                kind,
                slot_s,
                slug: slug.clone(),
                condition_id: entry.condition_id,
                up_token: token("Up")?,
                down_token: token("Down")?,
                neg_risk: entry.neg_risk,
                tick_size: entry.order_price_min_tick_size.positive()?,
                min_size: entry.order_min_size.positive()?,
                end_ts_s,
            })
        })();
        match parsed {
            Ok(market) => return Ok(market),
            Err(err) => reason = Some(err),
        }
    }
    if let Some(err) = reason {
        Err(err).with_context(|| format!("invalid Up/Down market in {slug}"))
    } else {
        bail!("Gamma did not return a tradable Up/Down market for {slug}")
    }
}

pub async fn discover(client: &Client, kind: Kind, slot_s: i64) -> Result<Market> {
    let slug = kind.slug(slot_s);
    let event = client
        .get(format!("{GAMMA}/events/slug/{slug}"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
        .with_context(|| format!("reading Gamma event {slug}"))?;
    parse(kind, slot_s, event)
}

pub async fn btc_15m(client: &Client) -> Result<Market> {
    let kind = Kind::Btc15m;
    discover(client, kind, kind.slot(crate::unix_us() / 1_000_000)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn maps_both_gamma_encodings_by_outcome_not_index() {
        for encoded in [true, false] {
            let mut payload = json!({
                "slug": "btc-updown-15m-0",
                "markets": [{
                    "conditionId": "0x123", "clobTokenIds": ["123", "456"],
                    "outcomes": ["Down", "Up"], "negRisk": false,
                    "orderPriceMinTickSize": 0.01, "orderMinSize": "5",
                    "endDate": "1970-01-01T00:15:00Z"
                }]
            });
            if encoded {
                for key in ["clobTokenIds", "outcomes"] {
                    payload["markets"][0][key] = json!(payload["markets"][0][key].to_string());
                }
            }
            let parsed = parse(Kind::Btc15m, 0, serde_json::from_value(payload).unwrap()).unwrap();
            assert_eq!(
                (parsed.up_token.as_str(), parsed.down_token.as_str()),
                ("456", "123")
            );
            assert_eq!(parsed.end_ts_s, 900);
        }
    }

    #[test]
    fn aligns_both_intervals_independently() {
        assert_eq!(Kind::Btc15m.slot(899), 0);
        assert_eq!(Kind::Btc5m.slot(899), 600);
        assert_eq!(
            Kind::Eth15m.slug(Kind::Eth15m.slot(900)),
            "eth-updown-15m-900"
        );
    }
}
