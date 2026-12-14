//! Polymarket 签名纯内核：EIP-712（订单 typed data / ClobAuth L1）+ HMAC-SHA256（L2 头）。
//!
//! 口径逐条来自官方文档（docs.polymarket.com，2026-12-13）：
//! * **订单 EIP-712**：domain `Polymarket CTF Exchange`（version 由 book 给出：
//!   CTF=`2`、Protocol V2=`3`；chainId=137；verifyingContract=对应交易所地址），
//!   struct `Order(uint256 salt,address maker,address signer,uint256 tokenId,
//!   uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,
//!   uint256 timestamp,bytes32 metadata,bytes32 builder)`；输出 `0x`+r+s+v
//!   （v=27+recoveryId）。
//! * **L1 ClobAuth**（派生 API 凭据）：domain `ClobAuthDomain`/`1`/137（无
//!   verifyingContract），struct `ClobAuth(address address,string timestamp,
//!   uint256 nonce,string message)`，message 固定
//!   "This message attests that I control the given wallet"。
//! * **L2 头签名**：`urlsafeBase64WithPadding(HMAC-SHA256(base64Decode(secret),
//!   timestamp + METHOD + path + body))`，GET 无 body 时即前三段拼接。
//!
//! secp256k1/Keccak 复用 Hyperliquid 同款既有依赖（k256/sha3），零新增。
//! EOA 之外（Proxy/Safe/Deposit 的 ERC-7739 包裹）本期不做，见 §9 调研偏差。

use anyhow::Result;
use hmac::{Hmac, Mac};
use k256::ecdsa::{RecoveryId, Signature as EcdsaSignature, SigningKey};
use rust_decimal::Decimal;
use sha2::Sha256;
use sha3::{Digest, Keccak256};

use super::codec;

/// CTF / V2 交易所订单 EIP-712 struct 类型串（typed data 的 Order 字段序）。
const ORDER_TYPE: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";
/// 带 verifyingContract 的标准域类型串（订单域用）。
const DOMAIN_TYPE_4: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
/// 无 verifyingContract 的域类型串（ClobAuth 域用）。
const DOMAIN_TYPE_3: &str = "EIP712Domain(string name,string version,uint256 chainId)";
/// ClobAuth struct 类型串。
const CLOB_AUTH_TYPE: &str =
    "ClobAuth(address address,string timestamp,uint256 nonce,string message)";
/// L1 固定文案（官方文档原文）。
pub(crate) const CLOB_AUTH_MESSAGE: &str = "This message attests that I control the given wallet";
/// Polygon 主网 chainId（订单与 L1 同网）。
const CHAIN_ID: u64 = 137;

fn keccak(data: &[u8]) -> [u8; 32] {
    let out = Keccak256::digest(data);
    let mut buf = [0u8; 32];
    buf.copy_from_slice(&out);
    buf
}

/// 金额（USDC/份额，≤2 位小数口径）→ 6 位小数整数字符串（wire 与签名共用）。
///
/// 非整（>6 位小数）直接报错：步长预检应已保证精度，出现即调用方 bug。
pub(crate) fn amount_to_micro(value: Decimal) -> Result<String> {
    let scaled = value * Decimal::from(1_000_000u64);
    if scaled != scaled.round_dp(0) {
        anyhow::bail!("金额超出 6 位小数可编码范围：{value}");
    }
    Ok(scaled.round_dp(0).to_string())
}

/// 订单金额整数（6 位小数标度）→ uint256 编码的 32 字节大端。
fn micro_to_be32(value: Decimal) -> Result<[u8; 32]> {
    codec::decimal_to_be32(&amount_to_micro(value)?)
}

fn u64_be32(v: u64) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[24..].copy_from_slice(&v.to_be_bytes());
    out
}

fn u8_be32(v: u8) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[31] = v;
    out
}

fn addr_be32(a: &[u8; 20]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[12..].copy_from_slice(a);
    out
}

/// EIP-712 域分隔符（4 字段域）。
fn domain_separator_4(name: &str, version: &str, contract: &[u8; 20]) -> [u8; 32] {
    let mut enc = Vec::with_capacity(32 * 5);
    enc.extend(keccak(DOMAIN_TYPE_4.as_bytes()));
    enc.extend(keccak(name.as_bytes()));
    enc.extend(keccak(version.as_bytes()));
    enc.extend(u64_be32(CHAIN_ID));
    enc.extend(addr_be32(contract));
    keccak(&enc)
}

/// EIP-712 域分隔符（3 字段域，ClobAuth 用）。
fn domain_separator_3(name: &str, version: &str) -> [u8; 32] {
    let mut enc = Vec::with_capacity(32 * 4);
    enc.extend(keccak(DOMAIN_TYPE_3.as_bytes()));
    enc.extend(keccak(name.as_bytes()));
    enc.extend(keccak(version.as_bytes()));
    enc.extend(u64_be32(CHAIN_ID));
    keccak(&enc)
}

/// digest = keccak(0x1901 ‖ domainSeparator ‖ structHash)。
fn eip712_digest(domain: [u8; 32], struct_hash: [u8; 32]) -> [u8; 32] {
    let mut input = Vec::with_capacity(66);
    input.extend([0x19, 0x01]);
    input.extend(domain);
    input.extend(struct_hash);
    keccak(&input)
}

/// 一笔待签订单的全部 EIP-712 字段（数值口径与 wire 体一致）。
#[derive(Debug, Clone)]
pub(crate) struct OrderFields<'a> {
    pub salt: u64,
    pub maker: &'a str,
    pub signer: &'a str,
    /// 十进制大整数字符串（tokenId/positionId）。
    pub token_id: &'a str,
    /// USDC 侧金额（已含 6 位小数标度前的 Decimal）。
    pub maker_amount: Decimal,
    pub taker_amount: Decimal,
    /// 0=BUY、1=SELL。
    pub side: u8,
    /// 0=EOA（本期）；proxy/safe/deposit 见模块头偏差说明。
    pub signature_type: u8,
    /// 毫秒时间戳（uint256）。
    pub timestamp_ms: u64,
    /// 域版本："2"=CTF、"3"=Protocol V2。
    pub domain_version: &'a str,
    /// verifyingContract（交易所地址）。
    pub exchange_address: &'a str,
}

/// 签订单：返回 `0x`+r+s+v（65 字节）。
pub(crate) fn sign_order(key: &SigningKey, f: &OrderFields) -> Result<String> {
    let maker = codec::evm_address(f.maker)?;
    let signer = codec::evm_address(f.signer)?;
    let contract = codec::evm_address(f.exchange_address)?;
    let token = codec::decimal_to_be32(f.token_id)?;
    let maker_amt = micro_to_be32(f.maker_amount)?;
    let taker_amt = micro_to_be32(f.taker_amount)?;
    let metadata = [0u8; 32];
    let builder = [0u8; 32];

    let mut enc = Vec::with_capacity(32 * 12);
    enc.extend(keccak(ORDER_TYPE.as_bytes()));
    enc.extend(u64_be32(f.salt));
    enc.extend(addr_be32(&maker));
    enc.extend(addr_be32(&signer));
    enc.extend(token);
    enc.extend(maker_amt);
    enc.extend(taker_amt);
    enc.extend(u8_be32(f.side));
    enc.extend(u8_be32(f.signature_type));
    enc.extend(u64_be32(f.timestamp_ms));
    enc.extend(metadata);
    enc.extend(builder);
    let struct_hash = keccak(&enc);

    let domain = domain_separator_4("Polymarket CTF Exchange", f.domain_version, &contract);
    let digest = eip712_digest(domain, struct_hash);
    Ok(sign_prehash(key, &digest)?)
}

/// 签 L1 ClobAuth：返回 `0x`+r+s+v。`timestamp_secs` 为 Unix 秒（string 类型字段）。
pub(crate) fn sign_clob_auth(
    key: &SigningKey,
    address: &str,
    timestamp_secs: u64,
    nonce: u64,
) -> Result<String> {
    let addr = codec::evm_address(address)?;
    let mut enc = Vec::with_capacity(32 * 5);
    enc.extend(keccak(CLOB_AUTH_TYPE.as_bytes()));
    enc.extend(addr_be32(&addr));
    enc.extend(keccak(timestamp_secs.to_string().as_bytes()));
    enc.extend(u64_be32(nonce));
    enc.extend(keccak(CLOB_AUTH_MESSAGE.as_bytes()));
    let struct_hash = keccak(&enc);
    let domain = domain_separator_3("ClobAuthDomain", "1");
    let digest = eip712_digest(domain, struct_hash);
    sign_prehash(key, &digest)
}

/// secp256k1 对摘要签名 → `0x`+r+s+(27+recid)。
fn sign_prehash(key: &SigningKey, digest: &[u8; 32]) -> Result<String> {
    let (sig, recid): (EcdsaSignature, RecoveryId) = key
        .sign_prehash_recoverable(digest)
        .map_err(|e| anyhow::anyhow!("secp256k1 签名失败: {e}"))?;
    let (r, s) = sig.split_bytes();
    Ok(format!(
        "0x{}{}{:02x}",
        hex::encode(r),
        hex::encode(s),
        27 + recid.to_byte()
    ))
}

/// L2 头签名：`urlsafeBase64WithPadding(HMAC_SHA256(secret_bytes, message))`。
pub(crate) fn l2_signature(secret_b64: &str, message: &str) -> Result<String> {
    let key = codec::b64_decode(secret_b64)?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key)
        .map_err(|e| anyhow::anyhow!("L2 secret 长度非法: {e}"))?;
    mac.update(message.as_bytes());
    Ok(codec::b64_url_encode(&mac.finalize().into_bytes()))
}

/// L2 签名消息串：`timestamp + METHOD + path [+ body]`（纯函数供单测）。
pub(crate) fn l2_message(
    timestamp_secs: u64,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> String {
    let mut msg = format!("{timestamp_secs}{method}{path}");
    if let Some(b) = body {
        msg.push_str(b);
    }
    msg
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    /// 与 Hyperliquid 同款官方 SDK 公共测试私钥（无资产，仅 fixture）。
    const TEST_SECRET: &str = "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e";

    fn key() -> SigningKey {
        SigningKey::from_slice(&hex::decode(TEST_SECRET).unwrap()).unwrap()
    }

    #[test]
    fn keccak_wrapper_matches_public_constants() {
        // 钉死用的是 Keccak-256（非 NIST SHA3-256）：空串摘要为公开常量。
        assert_eq!(
            hex::encode(keccak(b"")),
            "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
        );
        assert_eq!(
            hex::encode(keccak(b"abc")),
            "4e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45"
        );
    }

    #[test]
    fn sign_order_is_deterministic_and_recoverable() {
        // EOA 场景 maker=signer=私钥推导地址（signatureType=0 的语义前提）。
        let k = key();
        let point = k.verifying_key().to_encoded_point(false);
        let derived = {
            let h = keccak(&point.as_bytes()[1..]);
            format!("0x{}", hex::encode(&h[12..]))
        };
        let f = OrderFields {
            salt: 479249096354,
            maker: &derived,
            signer: &derived,
            token_id:
                "107505882767731489358349912513945399560393482969656700824895970500493757150417",
            maker_amount: Decimal::from_str("5.20").unwrap(),
            taker_amount: Decimal::from_str("10").unwrap(),
            side: 0,
            signature_type: 0,
            timestamp_ms: 1_782_753_357_257,
            domain_version: "2",
            exchange_address: "0xE111180000d2663C0091e4f400237545B87B996B",
        };
        let sig = sign_order(&k, &f).expect("sign");
        assert_eq!(sig.len(), 132, "0x + 65 字节");
        // 同输入两次签名逐字节一致（EIP-712 digest 确定性 + RFC6979）。
        assert_eq!(sig, sign_order(&k, &f).unwrap());
        // 恢复地址 == 签名者地址（自洽校验整条哈希链没接错字段序）。
        let maker = codec::evm_address(f.maker).unwrap();
        let digest = {
            let contract = codec::evm_address(f.exchange_address).unwrap();
            let mut enc = Vec::new();
            enc.extend(keccak(ORDER_TYPE.as_bytes()));
            enc.extend(u64_be32(f.salt));
            enc.extend(addr_be32(&maker));
            enc.extend(addr_be32(&maker));
            enc.extend(codec::decimal_to_be32(f.token_id).unwrap());
            enc.extend(micro_to_be32(f.maker_amount).unwrap());
            enc.extend(micro_to_be32(f.taker_amount).unwrap());
            enc.extend(u8_be32(f.side));
            enc.extend(u8_be32(f.signature_type));
            enc.extend(u64_be32(f.timestamp_ms));
            enc.extend([0u8; 32]);
            enc.extend([0u8; 32]);
            let sh = keccak(&enc);
            eip712_digest(
                domain_separator_4("Polymarket CTF Exchange", "2", &contract),
                sh,
            )
        };
        let raw = hex::decode(&sig[2..]).unwrap();
        let esig = EcdsaSignature::from_slice(&raw[..64]).unwrap();
        let rec = RecoveryId::try_from(raw[64] - 27).unwrap();
        let vk = k256::ecdsa::VerifyingKey::recover_from_prehash(&digest, &esig, rec).unwrap();
        let point = vk.to_encoded_point(false);
        let addr = keccak(&point.as_bytes()[1..]);
        assert_eq!(&addr[12..], &maker[..]);
    }

    #[test]
    fn clob_auth_signature_deterministic_65_bytes() {
        let sig = sign_clob_auth(
            &key(),
            "0x8ba1f109551bD432803012645Ac136ddd64DBA72",
            1_782_753_357,
            0,
        )
        .expect("l1");
        assert_eq!(sig.len(), 132);
        assert_eq!(
            sig,
            sign_clob_auth(
                &key(),
                "0x8ba1f109551bD432803012645Ac136ddd64DBA72",
                1_782_753_357,
                0
            )
            .unwrap()
        );
    }

    #[test]
    fn l2_message_concatenates_per_docs() {
        assert_eq!(
            l2_message(1_700_000_000, "GET", "/data/orders", None),
            "1700000000GET/data/orders"
        );
        assert_eq!(
            l2_message(
                1_700_000_000,
                "DELETE",
                "/order",
                Some("{\"order_id\":\"X\"}")
            ),
            "1700000000DELETE/order{\"order_id\":\"X\"}"
        );
    }

    #[test]
    fn l2_signature_matches_rfc4231_style_vector() {
        // HMAC-SHA256 自洽 + urlsafe base64 编码形态断言（无填充差异）。
        let sig = l2_signature("c2VjcmV0LWtleQ==", "1700000000GET/data/orders").unwrap();
        // 32 字节 HMAC → urlsafe b64 定长 44（含一个 '='）。
        assert_eq!(sig.len(), 44);
        assert!(sig.ends_with('='));
        assert!(!sig.contains('+') && !sig.contains('/'));
        // 同输入确定。
        assert_eq!(
            sig,
            l2_signature("c2VjcmV0LWtleQ==", "1700000000GET/data/orders").unwrap()
        );
    }

    #[test]
    fn amount_to_micro_rejects_over_precision() {
        assert_eq!(
            amount_to_micro(Decimal::from_str("5.20").unwrap()).unwrap(),
            "5200000"
        );
        assert_eq!(
            amount_to_micro(Decimal::from_str("10").unwrap()).unwrap(),
            "10000000"
        );
        assert!(amount_to_micro(Decimal::from_str("0.0000001").unwrap()).is_err());
    }
}
