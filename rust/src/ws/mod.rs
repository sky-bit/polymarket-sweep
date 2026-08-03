// Task 16: 稳健的 WSS 连接助手(替代 tokio-tungstenite 的 connect_async)。
//
// 本机为 proxy-only 网络:直连外部 TCP(IPv4/IPv6)均被黑洞,一切出网流量必须走
// 本机代理(127.0.0.1:7897,HTTP + SOCKS5 多路复用)。而 tokio-tungstenite 的
// `connect_async` 是直连,且对首个地址的 TcpStream::connect 无超时、不回落,
// 因此 wss 连接会无限期挂起。
//
// 方案:
//  1. 读取 http(s)_proxy 环境变量,有则先连代理(本机,直连可达)再发 HTTP CONNECT
//     隧道到目标 host:port;无代理则直连(IPv4 优先 + 每地址 5s 超时)。
//  2. 用 `client_async_tls` 在隧道上完成 TLS + WS 握手(需要 Cargo.toml 给
//     tokio-tungstenite 开 `rustls-tls-webpki-roots`)。

pub mod market;
pub mod rtds;

use anyhow::{anyhow, Result};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::{client_async_tls, MaybeTlsStream, WebSocketStream};

/// 连接 wss:// 地址,自动走代理隧道(环境配置)或直连(IPv4 优先)。
pub async fn connect_wss(url: &str) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    let uri: Uri = url.parse()?;
    let host = uri
        .host()
        .ok_or_else(|| anyhow!("no host in {url}"))?
        .to_string();
    let port = uri.port_u16().unwrap_or(443);

    let stream = match proxy_from_env() {
        Some(proxy) => {
            tracing::info!("wss via proxy {proxy} for {url}");
            let (phost, pport) = parse_proxy_url(&proxy)?;
            // 代理在本机,直连可达。
            let s = TcpStream::connect((phost.as_str(), pport)).await?;
            http_connect_tunnel(s, &host, port).await?
        }
        None => {
            tracing::info!("no proxy configured, direct wss connect for {url}");
            connect_direct(&host, port).await?
        }
    };

    let (ws, _resp) = client_async_tls(url, stream).await?;
    Ok(ws)
}

/// 依次取 HTTPS_PROXY/https_proxy/HTTP_PROXY/http_proxy。
fn proxy_from_env() -> Option<String> {
    for k in ["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"] {
        if let Ok(v) = std::env::var(k) {
            let v = v.trim().to_string();
            if !v.is_empty() {
                return Some(v);
            }
        }
    }
    None
}

/// 解析代理 URL(http://host:port / https://host:port / socks5://host:port)。
fn parse_proxy_url(proxy: &str) -> Result<(String, u16)> {
    let mut s = proxy.trim().trim_end_matches('/');
    for p in ["http://", "https://", "socks5://", "socks5h://"] {
        if let Some(rest) = s.strip_prefix(p) {
            s = rest;
            break;
        }
    }
    match s.rsplit_once(':') {
        Some((h, p)) => {
            let port = p
                .parse::<u16>()
                .map_err(|_| anyhow!("bad proxy port in {proxy}"))?;
            Ok((h.to_string(), port))
        }
        None => Ok((s.to_string(), 7890)),
    }
}

/// 通过本机 HTTP 代理建立 CONNECT 隧道到 host:port,返回隧道后的 TcpStream。
async fn http_connect_tunnel(mut stream: TcpStream, host: &str, port: u16) -> Result<TcpStream> {
    let req = format!(
        "CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\nProxy-Connection: Keep-Alive\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await?;
    let mut buf = [0u8; 4096];
    let mut n = 0usize;
    while n < buf.len() {
        let read = stream.read(&mut buf[n..]).await?;
        if read == 0 {
            break;
        }
        n += read;
        if buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8_lossy(&buf[..n]);
    let status = head.split(' ').nth(1).unwrap_or("").to_string();
    if status != "200" {
        return Err(anyhow!("proxy CONNECT failed (status {status}): {head}"));
    }
    Ok(stream)
}

/// 无代理时直连:IPv4 优先 + 每地址 5s 超时,避免 IPv6 黑洞挂死。
async fn connect_direct(host: &str, port: u16) -> Result<TcpStream> {
    let mut addrs: Vec<std::net::SocketAddr> =
        tokio::net::lookup_host((host, port)).await?.collect();
    addrs.sort_by_key(|a| !a.is_ipv4());
    let mut last_err: Option<anyhow::Error> = None;
    for addr in addrs {
        match tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(&addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(e)) => last_err = Some(anyhow!("tcp {addr}: {e}")),
            Err(_) => last_err = Some(anyhow!("tcp {addr}: connect timed out")),
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow!("no addresses resolved for {host}:{port}")))
}
