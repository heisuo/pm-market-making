//! Shared V2 identity, compact order serialization and L2 authentication.
use std::env;

use anyhow::{anyhow, bail, ensure, Context, Result};
use base64::{
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
    Engine,
};
use hmac::{Hmac, Mac};
use k256::{
    ecdsa::SigningKey,
    elliptic_curve::rand_core::{OsRng, RngCore},
};
use reqwest::{
    header::{self, HeaderMap, HeaderValue},
    Method,
};
use serde_json::json;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::sign_bench::{self as signer, CoreOrder, OrderHasher, OrderV2};

pub struct Credentials {
    key: SigningKey,
    api_key: Zeroizing<String>,
    api_secret_raw: Zeroizing<String>,
    api_secret: Zeroizing<Vec<u8>>,
    passphrase: Zeroizing<String>,
    eoa: signer::Address,
    maker: signer::Address,
    pub signature_type: u8,
}

pub fn decode_secret(s: &str) -> Result<Vec<u8>> {
    for engine in [URL_SAFE, URL_SAFE_NO_PAD, STANDARD, STANDARD_NO_PAD] {
        if let Ok(bytes) = engine.decode(s) {
            ensure!(!bytes.is_empty(), "POLY_API_SECRET is empty");
            return Ok(bytes);
        }
    }
    bail!("POLY_API_SECRET must be base64")
}

pub fn mac(secret: &[u8], timestamp: i64, method: &Method, path: &str, body: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("any HMAC key length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(method.as_str().as_bytes());
    mac.update(path.split('?').next().unwrap_or_default().as_bytes());
    mac.update(body.as_bytes());
    URL_SAFE.encode(mac.finalize().into_bytes())
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn name(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OrderType {
    Gtx,
    Fak,
    Fok,
}

impl OrderType {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Gtx => "GTC",
            Self::Fak => "FAK",
            Self::Fok => "FOK",
        }
    }
}

pub struct Signed {
    pub body: Zeroizing<String>,
    pub order_id: String,
}

pub struct WireOrder<'a> {
    pub token_id: &'a str,
    pub side: Side,
    pub order_type: OrderType,
    pub maker_amount: u64,
    pub taker_amount: u64,
    pub neg_risk: bool,
}

impl Credentials {
    pub fn from_env() -> Result<Self> {
        fn required(name: &str) -> Result<Zeroizing<String>> {
            let val = Zeroizing::new(env::var(name).map_err(|_| anyhow!("set {name}"))?);
            ensure!(!val.is_empty(), "set {name}");
            Ok(val)
        }
        let private = required("POLY_PRIVATE_KEY")?;
        let mut raw = Zeroizing::new([0u8; 32]);
        hex::decode_to_slice(private.strip_prefix("0x").unwrap_or(&private), &mut *raw)
            .map_err(|_| anyhow!("POLY_PRIVATE_KEY must be a 32-byte hex scalar"))?;
        let key = SigningKey::from_slice(&*raw)
            .map_err(|_| anyhow!("invalid POLY_PRIVATE_KEY scalar"))?;
        let eoa = signer::eth_address(key.verifying_key());
        let signature_type = match env::var("POLY_SIGNATURE_TYPE") {
            Ok(value) => value
                .parse::<u8>()
                .ok()
                .filter(|v| *v <= 3)
                .context("POLY_SIGNATURE_TYPE must be 0..=3")?,
            Err(env::VarError::NotPresent) => 0,
            Err(_) => bail!("invalid POLY_SIGNATURE_TYPE"),
        };
        let maker = match env::var("POLY_FUNDER") {
            Ok(value) => signer::address(&value).context("invalid POLY_FUNDER")?,
            Err(env::VarError::NotPresent) if signature_type == 0 => eoa,
            Err(_) => bail!("POLY_FUNDER is required for signature types 1, 2 and 3"),
        };
        ensure!(
            (signature_type == 0) == (maker == eoa) && maker != [0; 20],
            "EOA funder must equal signer; types 1..=3 need the distinct funding wallet"
        );
        let api_secret_raw = required("POLY_API_SECRET")?;
        let api_secret = Zeroizing::new(decode_secret(&api_secret_raw)?);
        Ok(Self {
            key,
            api_key: required("POLY_API_KEY")?,
            api_secret_raw,
            api_secret,
            passphrase: required("POLY_API_PASSPHRASE")?,
            eoa,
            maker,
            signature_type,
        })
    }

    pub fn headers(
        &self,
        method: &Method,
        path: &str,
        body: &str,
        now_s: i64,
    ) -> Result<HeaderMap> {
        let sig = Zeroizing::new(mac(&self.api_secret, now_s, method, path, body));
        let addr = signer::checksum_address(self.eoa);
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
                HeaderValue::from_str(value).map_err(|_| anyhow!("invalid {key} header"))?;
            value.set_sensitive(sensitive);
            h.insert(key, value);
        }
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        Ok(h)
    }

    pub fn user_subscription(&self, condition_id: &str) -> Zeroizing<String> {
        Zeroizing::new(
            json!({"auth": {"apiKey": self.api_key.as_str(),
            "secret": self.api_secret_raw.as_str(), "passphrase": self.passphrase.as_str()},
            "markets":[condition_id], "type":"USER"})
            .to_string(),
        )
    }

    pub fn sign_order(&self, spec: WireOrder<'_>, timestamp_ms: i64) -> Result<Signed> {
        let mut random = [0; 8];
        OsRng
            .try_fill_bytes(&mut random)
            .map_err(|_| anyhow!("OS randomness unavailable"))?;
        self.sign_order_at(
            spec,
            u64::from_le_bytes(random) & ((1u64 << 53) - 1),
            timestamp_ms,
        )
    }

    fn sign_order_at(&self, spec: WireOrder<'_>, salt: u64, timestamp_ms: i64) -> Result<Signed> {
        let order_signer = if self.signature_type == 3 {
            self.maker
        } else {
            self.eoa
        };
        let order = OrderV2 {
            core: CoreOrder {
                salt: signer::uint(salt),
                maker: self.maker,
                signer: order_signer,
                token_id: signer::decimal_word(spec.token_id)?,
                maker_amount: signer::uint(spec.maker_amount),
                taker_amount: signer::uint(spec.taker_amount),
                side: u8::from(spec.side == Side::Sell),
                signature_type: self.signature_type,
            },
            timestamp: signer::uint(timestamp_ms.try_into().context("invalid order timestamp")?),
            metadata: [0; 32],
            builder: [0; 32],
        };
        let hasher = OrderHasher::v2(spec.neg_risk);
        let signature = hasher.signature_v2(&self.key, &order)?;
        let zeros = "0x0000000000000000000000000000000000000000000000000000000000000000";
        let body = Zeroizing::new(json!({
            "order": {
                "salt": salt, "maker": signer::checksum_address(self.maker),
                "signer": signer::checksum_address(order_signer), "tokenId": spec.token_id,
                "makerAmount": spec.maker_amount.to_string(), "takerAmount": spec.taker_amount.to_string(),
                "side": spec.side.name(), "expiration": "0", "signatureType": self.signature_type,
                "timestamp": timestamp_ms.to_string(), "metadata": zeros, "builder": zeros,
                "signature": signature,
            },
            "owner": self.api_key.as_str(), "orderType": spec.order_type.wire(),
            "deferExec": false, "postOnly": spec.order_type == OrderType::Gtx,
        }).to_string());
        Ok(Signed {
            body,
            order_id: format!("0x{}", hex::encode(hasher.digest_v2(&order))),
        })
    }

    #[cfg(test)]
    pub(crate) fn fixture(signature_type: u8) -> Self {
        let key = SigningKey::from_slice(&signer::uint(1)).unwrap();
        let eoa = signer::eth_address(key.verifying_key());
        Self {
            key,
            eoa,
            maker: if signature_type == 0 { eoa } else { [0x11; 20] },
            api_key: Zeroizing::new("dummy-key".into()),
            api_secret_raw: Zeroizing::new("AQ==".into()),
            api_secret: Zeroizing::new(vec![1]),
            passphrase: Zeroizing::new("dummy-phrase".into()),
            signature_type,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_four_wallet_identities_keep_l2_eoa() {
        for st in 0..=3 {
            let creds = Credentials::fixture(st);
            let signed = creds
                .sign_order_at(
                    WireOrder {
                        token_id: "123",
                        side: Side::Buy,
                        order_type: OrderType::Gtx,
                        maker_amount: 50000,
                        taker_amount: 5000000,
                        neg_risk: false,
                    },
                    1,
                    123,
                )
                .unwrap();
            let v: serde_json::Value = serde_json::from_str(&signed.body).unwrap();
            let h = creds
                .headers(&Method::POST, "/order", &signed.body, 1)
                .unwrap();
            let eoa = "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf";
            assert_eq!(h["poly_address"], eoa);
            assert!(h["poly_signature"].is_sensitive());
            let wallet = "0x1111111111111111111111111111111111111111";
            assert_eq!(v["order"]["maker"], if st == 0 { eoa } else { wallet });
            assert_eq!(v["order"]["signer"], if st == 3 { wallet } else { eoa });
            assert_eq!(
                v["order"]["signature"].as_str().unwrap().len(),
                if st == 3 { 636 } else { 132 }
            );
        }
    }
}
