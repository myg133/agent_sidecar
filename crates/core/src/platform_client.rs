//! 平台回调客户端：**sidecar → 平台** 的 HTTP 客户端。
//!
//! 只实现契约需要的最小面：`POST <url>` 带 JSON 体，读回执。
//!
//! **重送语义**：5xx 或网络错误时，**用同一条消息**（同一 `callbackId`、同一请求体）
//! 有界重试——这是回调幂等的前提（重送沿用原 id 与原请求体，平台重放已提交的决定）。
//!
//! 目前只支持 `http://`。接 HTTPS 需要换成带 TLS 的客户端（reqwest 等），
//! 但**接口不变**：换实现不影响协议。

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// 解析后的 URL。
#[derive(Debug, Clone, PartialEq)]
pub struct Url {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub path: String,
}

pub fn parse_url(raw: &str) -> Result<Url, String> {
    let (scheme_raw, rest) = raw
        .split_once("://")
        .ok_or_else(|| format!("URL 缺少 scheme: {raw}"))?;
    let scheme = scheme_raw.to_ascii_lowercase();
    match scheme.as_str() {
        "http" => {}
        // 未开启 tls feature 时保持旧的严格行为：只接受 http://
        "https" if cfg!(feature = "tls") => {}
        "https" => {
            return Err(format!(
            "仅支持 http://；HTTPS 需启用 `tls` feature（cargo build --features tls），收到: {raw}"
        ))
        }
        other => return Err(format!("仅支持 http/https，收到 scheme={other}: {raw}")),
    }
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let default_port = if scheme == "https" { 443 } else { 80 };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            p.parse::<u16>().map_err(|_| format!("端口非法: {p}"))?,
        ),
        None => (authority.to_string(), default_port),
    };
    if host.is_empty() {
        return Err("URL 缺少 host".to_string());
    }
    Ok(Url {
        scheme,
        host,
        port,
        path: path.to_string(),
    })
}

/// HTTP 响应。
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
    /// 响应头（key 已小写）。
    pub headers: Vec<(String, String)>,
}

impl HttpResponse {
    /// 解析为 JSON（失败返回 None）。
    pub fn json(&self) -> Option<serde_json::Value> {
        serde_json::from_str(&self.body).ok()
    }

    /// 取一个响应头（大小写不敏感）。
    pub fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == lower)
            .map(|(_, v)| v.as_str())
    }
}

/// 回调客户端。
#[derive(Debug, Clone)]
pub struct PlatformClient {
    pub url: Url,
    pub timeout: Duration,
    pub attempts: u32,
    /// 出站回调凭据（可选）：配置后每个回调带 `Authorization: Bearer <token>`。
    pub bearer_token: Option<String>,
    /// 出站 HTTPS 回调的自定义根证书（PEM，可选；仅 `tls` feature 下生效）。
    pub ca_cert_pem: Option<Vec<u8>>,
}

impl PlatformClient {
    pub fn new(url: &str) -> Result<Self, String> {
        Ok(Self {
            url: parse_url(url)?,
            timeout: Duration::from_secs(10),
            attempts: 4,
            bearer_token: None,
            ca_cert_pem: None,
        })
    }

    /// 设置出站回调的 Bearer token（`None` = 不携带）。
    pub fn with_bearer_token(mut self, token: Option<String>) -> Self {
        self.bearer_token = token;
        self
    }

    /// 设置出站 HTTPS 回调的自定义根证书（PEM）。
    pub fn with_ca_cert(mut self, pem: Option<Vec<u8>>) -> Self {
        self.ca_cert_pem = pem;
        self
    }

    /// POST 一条消息；失败时用**同一请求体**有界重试。
    ///
    /// 返回 `None` 表示最终没能拿到回执：对端不可达、持续 5xx / 429，
    /// 或返回了不可重试的 4xx（协议错误，重试无意义，但**绝不能当成投递成功**）。
    pub async fn post(&self, body: &str) -> Option<HttpResponse> {
        let mut attempt: u32 = 0;
        loop {
            let retry_after_ms: Option<u64> = match self.post_once(body).await {
                Ok(resp) if resp.status < 400 => return Some(resp),
                // 429（限流）与 5xx（上游）→ 契约要求在截止时间内有界退避重试；
                // 重试沿用同一请求体 → 同一 callbackId、同一 body。
                Ok(resp) if resp.status == 429 || resp.status >= 500 => {
                    attempt += 1;
                    if attempt >= self.attempts {
                        return None;
                    }
                    // 平台明确给了 Retry-After 就听它的（封顶 5s，避免长时间卡住执行）；
                    // 数字秒是契约里唯一承诺的形态。
                    resp.header("retry-after")
                        .and_then(|v| v.trim().parse::<u64>().ok())
                        .map(|secs| secs.saturating_mul(1000).min(5_000))
                }
                // 其余 4xx 是协议错误（401/403/409/422 等）：重试没有意义，
                // 且必须返回 None 让调用方知道「没投递成功」，而不是拿错误体当回执。
                Ok(_) => return None,
                // 网络错误 → 有界重试
                Err(_) => {
                    attempt += 1;
                    if attempt >= self.attempts {
                        return None;
                    }
                    None
                }
            };
            let delay_ms = retry_after_ms.unwrap_or(100 * attempt as u64);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }

    async fn post_once(&self, body: &str) -> Result<HttpResponse, String> {
        if self.url.scheme == "https" {
            #[cfg(feature = "tls")]
            {
                let url = format!(
                    "https://{}:{}{}",
                    self.url.host, self.url.port, self.url.path
                );
                let timeout = self.timeout;
                let bearer_token = self.bearer_token.clone();
                let ca_cert_pem = self.ca_cert_pem.clone();
                let body = body.to_string();
                return tokio::task::spawn_blocking(move || {
                    let mut cfg = ureq::Agent::config_builder()
                        .http_status_as_error(false)
                        .timeout_global(Some(timeout));
                    if let Some(pem) = ca_cert_pem.as_deref() {
                        let cert = ureq::tls::Certificate::from_pem(pem)
                            .map_err(|e| format!("解析 callback_ca_cert 失败: {e}"))?;
                        let tls = ureq::tls::TlsConfig::builder()
                            .root_certs(ureq::tls::RootCerts::new_with_certs(&[cert]))
                            .build();
                        cfg = cfg.tls_config(tls);
                    }
                    let agent = cfg.build().new_agent();
                    let mut req = agent.post(&url).header("Content-Type", "application/json");
                    if let Some(token) = bearer_token.as_deref() {
                        req = req.header("Authorization", &format!("Bearer {token}"));
                    }
                    let mut resp = req
                        .send(body.as_str())
                        .map_err(|e| format!("HTTPS 回调失败: {e}"))?;
                    let status = resp.status().as_u16();
                    let headers: Vec<(String, String)> = resp
                        .headers()
                        .iter()
                        .filter_map(|(k, v)| {
                            v.to_str()
                                .ok()
                                .map(|s| (k.as_str().to_ascii_lowercase(), s.to_string()))
                        })
                        .collect();
                    let body = resp
                        .body_mut()
                        .read_to_string()
                        .map_err(|e| format!("读取 HTTPS 响应失败: {e}"))?;
                    Ok(HttpResponse {
                        status,
                        body,
                        headers,
                    })
                })
                .await
                .map_err(|e| format!("HTTPS 回调任务失败: {e}"))?;
            }
            #[cfg(not(feature = "tls"))]
            {
                return Err(
                    "HTTPS 回调需要启用 `tls` feature（cargo build --features tls）".to_string(),
                );
            }
        }
        let stream = tokio::time::timeout(
            self.timeout,
            TcpStream::connect((self.url.host.as_str(), self.url.port)),
        )
        .await
        .map_err(|_| "连接超时".to_string())?
        .map_err(|e| e.to_string())?;

        let request = build_http_request(
            &self.url.path,
            &self.url.host,
            self.url.port,
            body,
            self.bearer_token.as_deref(),
        );

        let mut stream = stream;
        tokio::time::timeout(self.timeout, stream.write_all(request.as_bytes()))
            .await
            .map_err(|_| "写入超时".to_string())?
            .map_err(|e| e.to_string())?;
        let _ = stream.flush().await;

        let mut raw = Vec::new();
        tokio::time::timeout(self.timeout, stream.read_to_end(&mut raw))
            .await
            .map_err(|_| "读取超时".to_string())?
            .map_err(|e| e.to_string())?;

        parse_response(&raw)
    }
}

/// 解析 HTTP/1.1 响应（只处理 `Content-Length` 与「读到 EOF」两种）。
pub fn parse_response(raw: &[u8]) -> Result<HttpResponse, String> {
    let text = String::from_utf8_lossy(raw);
    let split = text.find("\r\n\r\n").ok_or("响应缺少头部分隔")?;
    let head = &text[..split];
    let body = text[split + 4..].to_string();

    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or("响应缺少状态行")?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or("状态行无法解析")?;

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        let val = value.trim().to_string();
        if key == "content-length" {
            content_length = val.parse::<usize>().ok();
        } else if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        }
        headers.push((key, val));
    }

    let body = if chunked {
        decode_chunked(&body)
    } else {
        match content_length {
            // Content-Length 是**字节数**——必须按字节截断，不能按字符（中文会算错）
            Some(n) => {
                let bytes = body.as_bytes();
                let cut = n.min(bytes.len());
                String::from_utf8_lossy(&bytes[..cut]).into_owned()
            }
            None => body,
        }
    };

    Ok(HttpResponse {
        status,
        body,
        headers,
    })
}

/// 构造最小 HTTP/1.1 POST 请求（可选 Bearer 头）。
fn build_http_request(
    path: &str,
    host: &str,
    port: u16,
    body: &str,
    bearer_token: Option<&str>,
) -> String {
    let auth = match bearer_token {
        Some(token) => format!("Authorization: Bearer {token}\r\n"),
        None => String::new(),
    };
    format!(
        "POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: application/json\r\n{auth}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// 解 chunked 传输编码。
fn decode_chunked(raw: &str) -> String {
    let mut out = String::new();
    let mut rest = raw;
    while let Some((size_line, tail)) = rest.split_once("\r\n") {
        let size = usize::from_str_radix(size_line.trim().split(';').next().unwrap_or("0"), 16)
            .unwrap_or(0);
        if size == 0 {
            break;
        }
        if tail.len() < size {
            out.push_str(tail);
            break;
        }
        out.push_str(&tail[..size]);
        rest = tail[size..].trim_start_matches("\r\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_urls() {
        let u = parse_url("http://127.0.0.1:8123/internal/callbacks").unwrap();
        assert_eq!(u.host, "127.0.0.1");
        assert_eq!(u.port, 8123);
        assert_eq!(u.path, "/internal/callbacks");
    }

    #[test]
    fn https_follows_tls_feature() {
        #[cfg(feature = "tls")]
        {
            let url = parse_url("https://x/y").unwrap();
            assert_eq!(url.scheme, "https");
            assert_eq!(url.port, 443);
        }
        #[cfg(not(feature = "tls"))]
        {
            assert!(parse_url("https://x/y").is_err());
        }
        assert!(parse_url("ftp://x/y").is_err());
    }

    #[test]
    fn parses_response_with_content_length() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\n\r\n{\"result\":1}\r\n";
        let r = parse_response(raw).unwrap();
        assert_eq!(r.status, 200);
        assert_eq!(r.body, "{\"result\":1}");
    }

    #[test]
    fn exposes_retry_after_header_case_insensitively() {
        let raw = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 2\r\nContent-Length: 0\r\n\r\n";
        let r = parse_response(raw).unwrap();
        assert_eq!(r.status, 429);
        assert_eq!(r.header("Retry-After"), Some("2"));
        assert_eq!(r.header("retry-after"), Some("2"));
    }

    #[test]
    fn request_carries_optional_bearer_token() {
        let with = build_http_request("/cb", "127.0.0.1", 80, "{}", Some("secret"));
        assert!(with.contains("Authorization: Bearer secret\r\n"));
        let without = build_http_request("/cb", "127.0.0.1", 80, "{}", None);
        assert!(!without.contains("Authorization"));
    }

    #[test]
    fn parses_response_without_content_length() {
        let raw = b"HTTP/1.1 500 Oops\r\nConnection: close\r\n\r\n{\"error\":1}";
        let r = parse_response(raw).unwrap();
        assert_eq!(r.status, 500);
        assert_eq!(r.body, "{\"error\":1}");
    }

    #[test]
    fn decodes_chunked_body() {
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n5\r\nworld\r\n0\r\n\r\n";
        let r = parse_response(raw).unwrap();
        assert_eq!(r.body, "helloworld");
    }
}
