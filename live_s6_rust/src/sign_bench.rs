use std::{hint::black_box, path::PathBuf, time::Instant};

use anyhow::{anyhow, ensure, Result};
use clap::Args as ClapArgs;
use k256::ecdsa::{RecoveryId, Signature, SigningKey, VerifyingKey};
use serde::Serialize;
use tiny_keccak::{Hasher, Keccak};

use crate::{
    stats::{self, Distribution},
    write_json,
};

pub type Word = [u8; 32];
pub type Address = [u8; 20];

const DOMAIN: &[u8] =
    b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
const ORDER_V1: &[u8] = b"Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";
const ORDER_V2: &[u8] = b"Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";

#[derive(ClapArgs)]
pub struct Args {
    #[arg(long, default_value_t = 10_000)]
    iterations: usize,
    /// Use the legacy Neg Risk Exchange domain for the benchmark.
    #[arg(long)]
    neg_risk: bool,
    #[arg(long)]
    out: Option<PathBuf>,
}

#[derive(Clone, Copy)]
pub struct CoreOrder {
    pub salt: Word,
    pub maker: Address,
    pub signer: Address,
    pub token_id: Word,
    pub maker_amount: Word,
    pub taker_amount: Word,
    pub side: u8,
    pub signature_type: u8,
}

struct OrderV1 {
    core: CoreOrder,
    taker: Address,
    expiration: Word,
    nonce: Word,
    fee_rate_bps: Word,
}

pub struct OrderV2 {
    pub core: CoreOrder,
    pub timestamp: Word,
    pub metadata: Word,
    pub builder: Word,
}

pub struct OrderHasher {
    domain_separator: Word,
    order_typehash: Word,
}

pub fn keccak(bytes: &[u8]) -> Word {
    let mut hasher = Keccak::v256();
    let mut digest = [0; 32];
    hasher.update(bytes);
    hasher.finalize(&mut digest);
    digest
}

fn keccak_words(words: &[Word]) -> Word {
    let mut hasher = Keccak::v256();
    for word in words {
        hasher.update(word);
    }
    let mut digest = [0; 32];
    hasher.finalize(&mut digest);
    digest
}

pub fn uint(n: u64) -> Word {
    let mut word = [0; 32];
    word[24..].copy_from_slice(&n.to_be_bytes());
    word
}

pub fn decimal_word(s: &str) -> Result<Word> {
    ensure!(!s.is_empty(), "missing unsigned decimal integer");
    let mut out = [0u8; 32];
    for c in s.bytes() {
        ensure!(c.is_ascii_digit(), "invalid unsigned decimal integer");
        let mut carry = u16::from(c - b'0');
        for byte in out.iter_mut().rev() {
            carry += u16::from(*byte) * 10;
            *byte = (carry & 255) as u8;
            carry >>= 8;
        }
        ensure!(carry == 0, "unsigned integer exceeds 256 bits");
    }
    Ok(out)
}

pub fn address(s: &str) -> Result<Address> {
    let mut out = [0; 20];
    hex::decode_to_slice(s.strip_prefix("0x").unwrap_or(s), &mut out)
        .map_err(|_| anyhow!("expected a 20-byte Ethereum address"))?;
    Ok(out)
}

fn address_word(addr: Address) -> Word {
    let mut word = [0; 32];
    word[12..].copy_from_slice(&addr);
    word
}

pub fn eth_address(key: &VerifyingKey) -> Address {
    let point = key.to_encoded_point(false);
    let hash = keccak(&point.as_bytes()[1..]);
    let mut out = [0; 20];
    out.copy_from_slice(&hash[12..]);
    out
}

pub fn checksum_address(addr: Address) -> String {
    let lower = hex::encode(addr);
    let hash = keccak(lower.as_bytes());
    let mut result = String::with_capacity(42);
    result.push_str("0x");
    for (i, c) in lower.bytes().enumerate() {
        let nibble = if i % 2 == 0 {
            hash[i / 2] >> 4
        } else {
            hash[i / 2] & 15
        };
        result.push(char::from(if nibble >= 8 {
            c.to_ascii_uppercase()
        } else {
            c
        }));
    }
    result
}

impl OrderHasher {
    fn new(version: &[u8], contract: &str, order_type: &[u8]) -> Self {
        let domain_separator = keccak_words(&[
            keccak(DOMAIN),
            keccak(b"Polymarket CTF Exchange"),
            keccak(version),
            uint(137),
            address_word(address(contract).expect("valid exchange address")),
        ]);
        Self {
            domain_separator,
            order_typehash: keccak(order_type),
        }
    }

    fn v1(neg_risk: bool) -> Self {
        Self::new(
            b"1",
            if neg_risk {
                "0xC5d563A36AE78145C45a50134d48A1215220f80a"
            } else {
                "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E"
            },
            ORDER_V1,
        )
    }

    pub fn v2(neg_risk: bool) -> Self {
        Self::new(
            b"2",
            if neg_risk {
                "0xe2222d279d744050d28e00520010520000310F59"
            } else {
                "0xE111180000d2663C0091e4f400237545B87B996B"
            },
            ORDER_V2,
        )
    }

    fn struct_v1(&self, o: &OrderV1) -> Word {
        let c = o.core;
        keccak_words(&[
            self.order_typehash,
            c.salt,
            address_word(c.maker),
            address_word(c.signer),
            address_word(o.taker),
            c.token_id,
            c.maker_amount,
            c.taker_amount,
            o.expiration,
            o.nonce,
            o.fee_rate_bps,
            uint(c.side.into()),
            uint(c.signature_type.into()),
        ])
    }

    fn struct_v2(&self, o: &OrderV2) -> Word {
        let c = o.core;
        keccak_words(&[
            self.order_typehash,
            c.salt,
            address_word(c.maker),
            address_word(c.signer),
            c.token_id,
            c.maker_amount,
            c.taker_amount,
            uint(c.side.into()),
            uint(c.signature_type.into()),
            o.timestamp,
            o.metadata,
            o.builder,
        ])
    }

    fn digest(&self, struct_hash: Word) -> Word {
        let mut encoded = [0; 66];
        encoded[..2].copy_from_slice(b"\x19\x01");
        encoded[2..34].copy_from_slice(&self.domain_separator);
        encoded[34..].copy_from_slice(&struct_hash);
        keccak(&encoded)
    }

    /// Returns the V2 exchange order hash separately from the EOA signing digest.
    pub fn signature_v2(&self, key: &SigningKey, order: &OrderV2) -> Result<String> {
        if order.core.signature_type != 3 {
            return Ok(format!(
                "0x{}",
                hex::encode(sign(key, &self.digest_v2(order))?)
            ));
        }
        ensure!(
            order.core.maker == order.core.signer,
            "1271 maker/signer mismatch"
        );
        let contents = self.struct_v2(order);
        let mut type_string = b"TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt)".to_vec();
        type_string.extend_from_slice(ORDER_V2);
        let wrapper = keccak_words(&[
            keccak(&type_string),
            contents,
            keccak(b"DepositWallet"),
            keccak(b"1"),
            uint(137),
            address_word(order.core.signer),
            [0; 32],
        ]);
        let mut signature = Vec::with_capacity(317);
        signature.extend_from_slice(&sign(key, &self.digest(wrapper))?);
        signature.extend_from_slice(&self.domain_separator);
        signature.extend_from_slice(&contents);
        signature.extend_from_slice(ORDER_V2);
        signature.extend_from_slice(&(ORDER_V2.len() as u16).to_be_bytes());
        Ok(format!("0x{}", hex::encode(signature)))
    }
    pub fn digest_v2(&self, order: &OrderV2) -> Word {
        self.digest(self.struct_v2(order))
    }
}

pub fn sign(key: &SigningKey, digest: &Word) -> Result<[u8; 65]> {
    let (sig, recovery_id) = key
        .sign_prehash_recoverable(digest)
        .map_err(|_| anyhow!("secp256k1 prehash signing failed"))?;
    ensure!(
        recovery_id.to_byte() <= 1,
        "unsupported Ethereum recovery ID"
    );
    let mut bytes = [0; 65];
    bytes[..64].copy_from_slice(&sig.to_bytes());
    bytes[64] = 27 + recovery_id.to_byte();
    Ok(bytes)
}

pub fn recover(bytes: &[u8; 65], digest: &Word) -> Result<Address> {
    let sig = Signature::from_slice(&bytes[..64]).map_err(|_| anyhow!("invalid signature"))?;
    let id = bytes[64]
        .checked_sub(27)
        .and_then(RecoveryId::from_byte)
        .ok_or_else(|| anyhow!("invalid recovery ID"))?;
    let ver = VerifyingKey::recover_from_prehash(digest, &sig, id)
        .map_err(|_| anyhow!("public key recovery failed"))?;
    Ok(eth_address(&ver))
}

fn fixture() -> Result<(SigningKey, OrderV1)> {
    // Public test vector only. Scalar 1 is never loaded or used by auth-probe.
    let key = SigningKey::from_slice(&uint(1)).map_err(|_| anyhow!("invalid test key"))?;
    let signer = eth_address(key.verifying_key());
    let order = OrderV1 {
        core: CoreOrder {
            salt: uint(42),
            maker: signer,
            signer,
            token_id: decimal_word(
                "57896044618658097711785492504343953926634992332820282019728792003956564820091",
            )?,
            maker_amount: uint(50_000),
            taker_amount: uint(5_000_000),
            side: 0,
            signature_type: 0,
        },
        taker: [0; 20],
        expiration: uint(0),
        nonce: uint(0),
        fee_rate_bps: uint(25),
    };
    Ok((key, order))
}

#[derive(Serialize)]
struct Report {
    iterations: usize,
    warmup_iterations: usize,
    neg_risk: bool,
    signer: String,
    elapsed_ms: f64,
    signatures_per_second: f64,
    latency_us: Distribution,
    latency_ms: Distribution,
}

pub fn run(args: Args) -> Result<()> {
    ensure!(args.iterations > 0, "--iterations must be positive");
    let (key, mut order) = fixture()?;
    let hasher = OrderHasher::v1(args.neg_risk);
    let do_sign = |o: &OrderV1| {
        let digest = hasher.digest(hasher.struct_v1(o));
        sign(&key, &digest)
    };
    let digest = hasher.digest(hasher.struct_v1(&order));
    let recovered = recover(&do_sign(&order)?, &digest)?;
    ensure!(
        recovered == order.core.signer,
        "EIP-712 signature did not recover to test signer"
    );

    for i in 0..500u64 {
        order.core.salt = uint(i);
        order.core.maker_amount = uint(50_000 + i);
        black_box(do_sign(black_box(&order))?);
    }
    let mut timings_ns = Vec::with_capacity(args.iterations);
    let all = Instant::now();
    for i in 0..args.iterations {
        let i = i as u64;
        order.core.salt = uint(500 + i);
        order.core.maker_amount = uint(50_500 + i);
        let started = Instant::now();
        black_box(do_sign(black_box(&order))?);
        timings_ns.push(started.elapsed().as_nanos() as i64);
    }
    let elapsed = all.elapsed().as_secs_f64();
    let latency_us = stats::summarize(&mut timings_ns, 1_000.0).expect("nonempty benchmark");
    let latency_ms = Distribution {
        min: latency_us.min / 1_000.0,
        p10: latency_us.p10 / 1_000.0,
        p50: latency_us.p50 / 1_000.0,
        p90: latency_us.p90 / 1_000.0,
        p95: latency_us.p95 / 1_000.0,
        p99: latency_us.p99 / 1_000.0,
        max: latency_us.max / 1_000.0,
    };
    let report = Report {
        iterations: args.iterations,
        warmup_iterations: 500,
        neg_risk: args.neg_risk,
        signer: checksum_address(recovered),
        elapsed_ms: elapsed * 1_000.0,
        signatures_per_second: args.iterations as f64 / elapsed,
        latency_us,
        latency_ms,
    };
    println!(
        "CTF Exchange V1: {} signatures, {:.1} sigs/sec (500 warm-ups excluded)",
        report.iterations, report.signatures_per_second
    );
    println!(
        "{:>8} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
        "unit", "min", "p50", "p90", "p95", "p99", "max"
    );
    for (unit, d) in [("us", &report.latency_us), ("ms", &report.latency_ms)] {
        println!(
            "{unit:>8} {:>10.4} {:>10.4} {:>10.4} {:>10.4} {:>10.4} {:>10.4}",
            d.min, d.p50, d.p90, d.p95, d.p99, d.max
        );
    }
    if let Some(path) = args.out {
        write_json(&path, &report)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v1_order_vectors_from_independent_eth_account_encoder() {
        let (key, order) = fixture().unwrap();
        assert_eq!(
            checksum_address(order.core.signer),
            "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf"
        );
        for (neg, domain, digest, signature) in [
            (false, "1a573e3617c78403b5b4b892827992f027b03d4eaf570048b8ee8cdd84d151be",
                "083bb7f0130484e23e0481af82dea4efedb10d36843495cec8e4d44b41843a06",
                "b958050bdd93965c6b08ccde63fc4cfc6c753128adf71fbc9013aea147cf1a71137d7fb57f594b79084ebe560dbf64aaeab1f867b15af6087a364d5aa8ed40d91c"),
            (true, "82cb6aa85babb812f4b521a12b10f0cbc68d2b44be7bc02c047004f544adb49f",
                "f755ef1b3ba1e47bd1d4f0b7377a580bd8473150d62ab3aead375b4e5910b1c9",
                "58ed88fe4eac6ab7619e4ac9810e8192e111ed21405f4f0eb7bd610cb4b7c4770d2cfbb328c8bc0556a68a6a212de3aa096039a2a05a150bcdcef5d5ada04e411c"),
        ] {
            let hash = OrderHasher::v1(neg);
            assert_eq!(hex::encode(hash.domain_separator), domain);
            let struct_hash = hash.struct_v1(&order);
            assert_eq!(hex::encode(struct_hash), "5360accd32650cb15a5ccca0c8d94d91eb10d5fcb61c5f10cc0e31db0fbcb1fa");
            let bytes = hash.digest(struct_hash);
            assert_eq!(hex::encode(bytes), digest);
            let sig = sign(&key, &bytes).unwrap();
            assert_eq!(hex::encode(sig), signature);
            assert_eq!(recover(&sig, &bytes).unwrap(), order.core.signer);
        }
    }

    #[test]
    fn v2_order_vectors_from_independent_eth_account_encoder() {
        let (key, order) = fixture().unwrap();
        let order = OrderV2 {
            core: order.core,
            timestamp: uint(1_795_311_000_123),
            metadata: [0; 32],
            builder: [0; 32],
        };
        for (neg, domain, digest) in [
            (
                false,
                "3264e159346253e26a64e00b69032db0e7d32f94628de3e6eecb50304d7af3d2",
                "12a193501db9be2bb48f50d14222784e53d1f7839c9a8eea5efc95b057ae6292",
            ),
            (
                true,
                "9b858f53327b0bd13af8ec14cfb35234fb9eb7b0504d1a4e61f433840d30e81a",
                "45a90614b5991656b77de323b75db81023135852ab1fc4a64c8a84ba5041c6ba",
            ),
        ] {
            let hash = OrderHasher::v2(neg);
            assert_eq!(hex::encode(hash.domain_separator), domain);
            assert_eq!(
                hex::encode(hash.struct_v2(&order)),
                "18b9a350d72a981250a97e51913c3922097ab7eac891197068220177dfb4f074"
            );
            let d = hash.digest_v2(&order);
            assert_eq!(hex::encode(d), digest);
            assert_eq!(
                recover(&sign(&key, &d).unwrap(), &d).unwrap(),
                order.core.signer
            );
        }
    }

    #[test]
    fn poly_1271_matches_both_official_golden_vectors() {
        let (key, v1) = fixture().unwrap();
        let signer = [0x11; 20];
        let order = OrderV2 {
            core: CoreOrder {
                salt: uint(123456789),
                maker: signer,
                signer,
                signature_type: 3,
                ..v1.core
            },
            timestamp: uint(1795342000000),
            metadata: [0; 32],
            builder: [0; 32],
        };
        for (neg, expected) in [(false, "0x9b90be46ce957d87c671aa3cf23bb7bfb2b253e02273e68e5ad3179fd1f9920b2a50b27cb84d0bdeb8fe3708da16325d25a5d0cf8d479d2282af742f920279c31c3264e159346253e26a64e00b69032db0e7d32f94628de3e6eecb50304d7af3d21858f45666d35139dfda3dbd3675f7d28ccd71eeb40d53193135fa1b69d780a44f726465722875696e743235362073616c742c61646472657373206d616b65722c61646472657373207369676e65722c75696e7432353620746f6b656e49642c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b6572416d6f756e742c75696e743820736964652c75696e7438207369676e6174757265547970652c75696e743235362074696d657374616d702c62797465733332206d657461646174612c62797465733332206275696c6465722900ba"), (true, "0xf59ff9dd911271eb05c43c99aa56839494aefe7960cbd7b9df87b84a4c23048958a81e7a6209df8f7433f01d45340edb8734c286c999d77875f77b1242e9bf831c9b858f53327b0bd13af8ec14cfb35234fb9eb7b0504d1a4e61f433840d30e81a1858f45666d35139dfda3dbd3675f7d28ccd71eeb40d53193135fa1b69d780a44f726465722875696e743235362073616c742c61646472657373206d616b65722c61646472657373207369676e65722c75696e7432353620746f6b656e49642c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b6572416d6f756e742c75696e743820736964652c75696e7438207369676e6174757265547970652c75696e743235362074696d657374616d702c62797465733332206d657461646174612c62797465733332206275696c6465722900ba")] {
            let got = OrderHasher::v2(neg).signature_v2(&key, &order).unwrap();
            assert_eq!(got.len(), 636);
            assert_eq!(got, expected);
        }
    }
    #[test]
    fn decimal_word_checks_full_width_and_overflow() {
        assert_eq!(
            decimal_word(
                "115792089237316195423570985008687907853269984665640564039457584007913129639935"
            )
            .unwrap(),
            [255; 32]
        );
        assert!(decimal_word(
            "115792089237316195423570985008687907853269984665640564039457584007913129639936"
        )
        .is_err());
        assert!(decimal_word("-1").is_err());
    }
}
