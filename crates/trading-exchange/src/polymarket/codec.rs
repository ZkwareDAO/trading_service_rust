//! Polymarket 编解码纯函数：base64（L2 签名用）、EVM 地址、十进制大整数 tokenId。
//!
//! 零网络零 IO。base64 沿用仓内先例（`trading-models::base64_lite`、
//! `ws::base64_compat`）自带最小实现，不新增第三方依赖；L2 头签名要求
//! urlsafe 字母表且**保留 `=` 填充**（官方文档 `urlsafeBase64WithPadding`）。

use anyhow::{bail, Result};

const URL_TBL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// urlsafe 字母表 base64 编码（带 `=` 填充）：L2 POLY_SIGNATURE 头口径。
pub(crate) fn b64_url_encode(input: &[u8]) -> String {
    encode_with(input, URL_TBL)
}

fn encode_with(input: &[u8], tbl: &[u8; 64]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(tbl[((triple >> 18) & 63) as usize] as char);
        out.push(tbl[((triple >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(tbl[((triple >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(tbl[(triple & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// 标准/urlsafe 双字母表 base64 解码（L2 api secret 为 base64 标准形态）。
///
/// 只有解码需求（secret 由服务端签发）；编码侧仅 urlsafe 形态用于签名头。
pub(crate) fn b64_decode(input: &str) -> Result<Vec<u8>> {
    let mut buf: u32 = 0;
    let mut bits = 0u32;
    let mut out = Vec::with_capacity(input.len() / 4 * 3 + 3);
    for c in input.chars() {
        if c == '=' {
            break;
        }
        let v = match c {
            'A'..='Z' => c as u32 - 'A' as u32,
            'a'..='z' => c as u32 - 'a' as u32 + 26,
            '0'..='9' => c as u32 - '0' as u32 + 52,
            '+' | '-' => 62,
            '/' | '_' => 63,
            _ => bail!("非法 base64 字符: {c}"),
        };
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    Ok(out)
}

/// `0x`+20 字节十六进制 EVM 地址 → 20 字节数组（大小写不敏感，长度强校验）。
pub(crate) fn evm_address(raw: &str) -> Result<[u8; 20]> {
    let s = raw
        .trim()
        .strip_prefix("0x")
        .or_else(|| raw.trim().strip_prefix("0X"))
        .unwrap_or(raw.trim());
    if s.len() != 40 {
        bail!("EVM 地址须为 0x+40 位十六进制，收到 {} 字符", s.len());
    }
    let bytes = hex::decode(s).map_err(|e| anyhow::anyhow!("EVM 地址十六进制非法: {e}"))?;
    let mut out = [0u8; 20];
    out.copy_from_slice(&bytes);
    Ok(out)
}

/// 地址小写规范形（EIP-55 大写校验和超出接入层需要，签名域用 20 字节本身）。
pub(crate) fn address_lower(addr: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(addr))
}

/// 十进制大整数字符串（tokenId 可达 78 位，超 u128）→ 32 字节大端。
///
/// 手工短除：逐位 `acc = acc*10 + digit`（128 位大端字节序上的移位+乘10+加），
/// 溢出 32 字节即报错（保证 EIP-712 uint256 编码不静默截断）。
pub(crate) fn decimal_to_be32(raw: &str) -> Result<[u8; 32]> {
    let s = raw.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        bail!("tokenId 须为十进制非负整数字符串：`{raw}`");
    }
    let mut acc = [0u8; 32];
    for digit in s.bytes().map(|b| b - b'0') {
        // acc = acc*10 + digit（大端）。
        let mut carry = digit as u16;
        for word in acc.iter_mut().rev() {
            let v = (*word as u16) * 10 + carry;
            *word = (v & 0xff) as u8;
            carry = v >> 8;
        }
        if carry != 0 {
            bail!("tokenId 超出 uint256 编码范围：`{raw}`");
        }
    }
    Ok(acc)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn b64_decode_matches_rfc4648_vectors() {
        assert_eq!(b64_decode("").unwrap(), Vec::<u8>::new());
        assert_eq!(b64_decode("Zg==").unwrap(), b"f");
        assert_eq!(b64_decode("Zm8=").unwrap(), b"fo");
        assert_eq!(b64_decode("Zm9v").unwrap(), b"foo");
        assert_eq!(b64_decode("Zm9vYg==").unwrap(), b"foob");
        assert_eq!(b64_decode("Zm9vYmFy").unwrap(), b"foobar");
        assert_eq!(b64_decode("dXNlcjpwYXNz").unwrap(), b"user:pass");
    }

    #[test]
    fn b64_urlsafe_swaps_alphabet_keeps_padding() {
        // 0xfb 0xff 0xbf：urlsafe 输出 "-_-" 对（+ / 被替换为 - _，填充保留）。
        let raw = [0xfb, 0xff, 0xbf];
        assert_eq!(b64_url_encode(&raw), "-_-_");
        // 解码双字母表兼容（L2 secret 理论只会出现标准形，urlsafe 也接受）。
        assert_eq!(b64_decode("-_-_").unwrap(), raw.to_vec());
        assert_eq!(b64_decode("+/+/").unwrap(), raw.to_vec());
    }

    #[test]
    fn b64_decode_rejects_garbage() {
        assert!(b64_decode("Zm9v*").is_err());
    }

    #[test]
    fn evm_address_parses_and_normalizes() {
        let a = evm_address("0x8ba1f109551bD432803012645Ac136ddd64DBA72").unwrap();
        assert_eq!(
            address_lower(&a),
            "0x8ba1f109551bd432803012645ac136ddd64dba72"
        );
        assert!(evm_address("0x123").is_err());
        assert!(evm_address("xyz").is_err());
    }

    #[test]
    fn decimal_token_id_to_be32() {
        assert_eq!(decimal_to_be32("0").unwrap()[..], [0u8; 32]);
        let one = decimal_to_be32("1").unwrap();
        assert_eq!(one[31], 1);
        let big = decimal_to_be32("256").unwrap();
        assert_eq!(&big[30..], &[1, 0]);
        // 官方文档示例 asset id（78 位十进制，接近 uint256 上界）。
        let id = decimal_to_be32(
            "107505882767731489358349912513945399560393482969656700824895970500493757150417",
        )
        .unwrap();
        assert_eq!(
            format!("0x{}", hex::encode(&id)),
            "0xedae2c5ff8b48e0855e82793b494cab468f87b2974b1432930d549f0665874d1"
        );
        // 超 uint256（78 个 9）必须报错而非截断。
        assert!(decimal_to_be32(&"9".repeat(78)).is_err());
        assert!(decimal_to_be32("1e5").is_err());
        assert!(decimal_to_be32("").is_err());
    }
}
