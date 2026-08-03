use super::{Broker, Fill};
use anyhow::{anyhow, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use base64::Engine;

pub struct LiveBroker {
    api_key: String,
    api_secret: String,
    passphrase: String,
    signer: String,
    proxy: String,
}

type HmacSha256 = Hmac<Sha256>;

impl LiveBroker {
    pub fn new(api_key: String, api_secret: String, passphrase: String,
               signer: String, proxy: String) -> Self {
        Self { api_key, api_secret, passphrase, signer, proxy }
    }

    /// L2 认证签名:urlsafe_base64(HMAC-SHA256(base64_decode(secret), ts+METHOD+path+body))
    /// `api_secret` 不是合法 base64 时返回 Err(不再静默吞掉解码错误导致空签名密钥)。
    /// 注意:编码器仍用 STANDARD 解码 / URL_SAFE 编码的组合,是否应统一 URL_SAFE
    /// 属于实盘启用前的对照验证项(见 final-review-report 的 deferred 列表)。
    pub fn l2_signature(&self, ts: u64, method: &str, path: &str, body: &str) -> Result<String> {
        let secret = base64::engine::general_purpose::STANDARD
            .decode(&self.api_secret)
            .map_err(|e| anyhow!("api_secret is not valid base64: {e}"))?;
        let mut mac = HmacSha256::new_from_slice(&secret).expect("hmac init");
        mac.update(format!("{}{}{}{}", ts, method, path, body).as_bytes());
        let out = mac.finalize().into_bytes();
        Ok(base64::engine::general_purpose::URL_SAFE.encode(out))
    }
}

impl Broker for LiveBroker {
    fn place_buy(&mut self, _asset: &str, _size: f64, _price: f64, _available_size: f64) -> Result<Fill> {
        // 本期实现签名与请求构造逻辑,但不真正发送;mode=paper 时由上层不调用
        Err(anyhow!("live broker disabled (mode=paper)"))
    }
    fn cash(&self) -> f64 { 0.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn l2_sig_format() {
        let b = LiveBroker::new("k".into(), "c2VjcmV0".into(), "p".into(), "0x1".into(), "0x2".into());
        let sig = b.l2_signature(1700000000, "POST", "/order", "{}").unwrap();
        assert!(!sig.is_empty() && !sig.contains('+') && !sig.contains('/'));
    }

    #[test]
    fn l2_sig_rejects_invalid_base64_secret() {
        // secret 非合法 base64(`!` 不在 STANDARD 字符集):签名必须报错,而非静默空密钥。
        let b = LiveBroker::new("k".into(), "not base64!".into(), "p".into(), "0x1".into(), "0x2".into());
        assert!(b.l2_signature(1700000000, "POST", "/order", "{}").is_err());
    }
}
