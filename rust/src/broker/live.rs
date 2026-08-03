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
    pub fn l2_signature(&self, ts: u64, method: &str, path: &str, body: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(
            &base64::engine::general_purpose::STANDARD.decode(&self.api_secret).unwrap_or_default())
            .expect("hmac init");
        mac.update(format!("{}{}{}{}", ts, method, path, body).as_bytes());
        let out = mac.finalize().into_bytes();
        base64::engine::general_purpose::URL_SAFE.encode(out)
    }
}

impl Broker for LiveBroker {
    fn place_buy(&mut self, _asset: &str, _size: f64, _price: f64) -> Result<Fill> {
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
        let sig = b.l2_signature(1700000000, "POST", "/order", "{}");
        assert!(!sig.is_empty() && !sig.contains('+') && !sig.contains('/'));
    }
}
