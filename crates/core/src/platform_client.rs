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
}

impl HttpResponse {
    /// 解析为 JSON（失败返回 None）。
    pub fn json(&self) -> Option<serde_json::Value> {
        serde_json::from_str(&self.body).ok()
    }
}

/// 回调客户端。
#[derive(Debug, Clone)]
pub struct PlatformClient {
    pub url: Url,
    pub timeout: Duration,
    pub attempts: u32,
}

impl PlatformClient {
    pub fn new(url: &str) -> Result<Self, String> {
        Ok(Self {
            url: parse_url(url)?,
            timeout: Duration::from_secs(10),
            attempts: 3,
        })
    }

    /// POST 一条消息；失败时用**同一请求体**有界重试。
    ///
    /// 返回 `None` 表示最终没能拿到回执（对端不可达或持续 5xx）。
    pub async fn post(&self, body: &str) -> Option<HttpResponse> {
        let mut attempt: u32 = 0;
        loop {
            match self.post_once(body).await {
                Ok(resp) if resp.status < 500 => return Some(resp),
                // 5xx 或网络错误 → 有界重试；请求体保持不变 → 同一 callbackId、同一 body
                Ok(_) | Err(_) => {
                    attempt += 1;
                    if attempt >= self.attempts {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_millis(50 * attempt as u64)).await;
                }
            }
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
                let body = body.to_string();
                return tokio::task::spawn_blocking(move || {
                    let agent = ureq::Agent::config_builder()
                        .http_status_as_error(false)
                        .timeout_global(Some(timeout))
                        .build()
                        .new_agent();
                    let mut resp = agent
                        .post(&url)
                        .header("Content-Type", "application/json")
                        .send(body.as_str())
                        .map_err(|e| format!("HTTPS 回调失败: {e}"))?;
                    let status = resp.status().as_u16();
                    let body = resp
                        .body_mut()
                        .read_to_string()
                        .map_err(|e| format!("读取 HTTPS 响应失败: {e}"))?;
                    Ok(HttpResponse { status, body })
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

        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.url.path,
            self.url.host,
            self.url.port,
            body.len(),
            body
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
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            content_length = v.trim().parse::<usize>().ok();
        } else if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            chunked = true;
        }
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

    Ok(HttpResponse { status, body })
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
