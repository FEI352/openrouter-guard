//! openrouter-guard: OpenRouter 识别重试反向代理。
//!
//! 背景：OpenCode 的自定义 `openrouter-free` provider 是 `@ai-sdk/openai-compatible`
//! 直连透传，没有响应体错误分类。一个上游限流的 429（`Provider returned error`）
//! 会直接变成 Provider error 硬停摆。Hermes harness 的做法是先分类再分流恢复
//! （`agent/error_classifier.py` 的 `_status_429` / `_is_openrouter_upstream_error`，
//! `agent/agent_runtime_helpers.py` 的 `recover_with_credential_pool`），本代理把
//! 同一套识别/等待逻辑移植到转发层（同构于舰队既有的 `muse_proxy.py:_should_retry`）：
//!
//! - 上游限流（`error.message == "Provider returned error"`，不区分大小写）：
//!   密钥健康，只是聚合商背后的上游在限流 → 退避重试同一请求，并记录上游
//!   `metadata.provider_name`。
//! - 服务端给出等待（`Retry-After` 头，或响应体 `retry_after` 字段）：按服务端
//!   等待执行，单次封顶 `GUARD_RETRY_AFTER_CAP_SECS`（默认 600s，同 harness）。
//! - 普通 429：短重试（次数封顶）+ 抖动指数退避。
//! - 408/5xx：退避重试。
//! - 永久错误不重试：401/403/400/404 直接透传；响应体含 `invalid api key` 等
//!   永久标记也立即透传，避免无意义反复失败。
//!
//! 重试只发生在「首字节之前」：成功响应（2xx, 含 SSE 流）一旦开始回写即原样透传，
//! 不截断、不缓冲。429/5xx 的错误体很小，可以完整读取后再决定重试。
//!
//! v1 已知取舍：HTTP-date 形式的 `Retry-After` 只识别数字形式（harness 的
//! `parse_retry_after_seconds` 两种都支持）；自由文本重置语义（"resets in …"）
//! 未移植。等待超过 60 秒时在日志中单独标注（对应 harness 的
//! `LIVE_RETRY_WAIT_CAP_S` 播报语义）。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use serde_json::Value;

#[derive(Clone)]
struct Config {
    port: u16,
    upstream_base: String,
    max_retries: u32,
    base_delay_secs: f64,
    max_delay_secs: f64,
    retry_after_cap_secs: f64,
}

impl Config {
    fn from_env() -> Self {
        let env_f64 = |k: &str, d: f64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        Self {
            port: std::env::var("GUARD_PORT").ok().and_then(|v| v.parse().ok()).unwrap_or(18080),
            upstream_base: std::env::var("GUARD_UPSTREAM_BASE")
                .unwrap_or_else(|_| "https://openrouter.ai/api".to_string())
                .trim_end_matches('/')
                .to_string(),
            max_retries: std::env::var("GUARD_MAX_ATTEMPTS").ok().and_then(|v| v.parse().ok()).unwrap_or(6),
            base_delay_secs: env_f64("GUARD_BASE_DELAY_SECS", 2.0),
            max_delay_secs: env_f64("GUARD_MAX_DELAY_SECS", 60.0),
            retry_after_cap_secs: env_f64("GUARD_RETRY_AFTER_CAP_SECS", 600.0),
        }
    }
}

/// 透传给上游的请求头白名单（同 muse_proxy：不转发 hop-by-hop 与 accept-encoding，
/// 解压交给 reqwest；绝不记录 Authorization 值）。
const FORWARD_REQ_HEADERS: &[&str] = &[
    "authorization",
    "content-type",
    "accept",
    "http-referer",
    "x-title",
    "x-openrouter-title",
];

fn log(msg: &str) {
    eprintln!("[openrouter-guard] {msg}");
}

static JITTER_COUNTER: AtomicU64 = AtomicU64::new(0);

/// 抖动伪随机数 [0,1)：时间纳秒与原子计数器异或后 xorshift。
fn jitter_unit() -> f64 {
    let tick = JITTER_COUNTER.fetch_add(1, Ordering::Relaxed);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = now ^ tick.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    if x == 0 {
        x = 0x2545_F491_4F6C_DD1D;
    }
    // xorshift64*
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    let v = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
    (v >> 11) as f64 / (1u64 << 53) as f64
}

/// min(base * 2^(attempt-1), max) + [0, 0.5*delay] 抖动。attempt 为 1-based。
/// 同 harness `jittered_backoff`。
fn jittered_backoff(attempt: u32, base_delay: f64, max_delay: f64) -> f64 {
    let exp = attempt.saturating_sub(1).min(62);
    let delay = if base_delay <= 0.0 {
        max_delay
    } else {
        (base_delay * 2f64.powi(exp as i32)).min(max_delay)
    };
    delay + jitter_unit() * 0.5 * delay
}

/// 状态码层面是否可重试（永久的状态码永不进重试判定）。
fn is_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504) || status >= 500
}

fn body_has_permanent_marker(body: &[u8]) -> bool {
    let low = String::from_utf8_lossy(body).to_lowercase();
    low.contains("invalid api key")
        || low.contains("autherror")
        || low.contains("incorrect api key")
        || low.contains("no auth credentials found")
}

/// 取响应体的 error 对象（OpenRouter 错误体形状：{"error": {...}}）。
fn error_obj(body: &[u8]) -> Option<Value> {
    let v: Value = serde_json::from_slice(body).ok()?;
    match v.get("error") {
        Some(e) => Some(e.clone()),
        None => Some(v),
    }
}

/// OpenRouter 包裹的上游错误识别：message == "Provider returned error"。
/// 返回 (是否为上游错误, 上游 provider_name)。
/// 同 harness `_is_openrouter_upstream_error` + `_extract_upstream_provider_name`，
/// 本代理专用上游即 OpenRouter，故不再要求 slug/metadata 二次确认。
fn classify_openrouter_upstream(body: &[u8]) -> (bool, Option<String>) {
    let Some(err) = error_obj(body) else {
        return (false, None);
    };
    let msg = err.get("message").and_then(|m| m.as_str()).unwrap_or("").trim();
    if !msg.eq_ignore_ascii_case("provider returned error") {
        return (false, None);
    }
    let name = err
        .get("metadata")
        .and_then(|m| m.get("provider_name"))
        .and_then(|n| n.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    (true, name)
}

fn parse_secs_value(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

/// 服务端声明的等待：Retry-After 头（数字形式）优先，其次响应体
/// `error.retry_after`，再其次顶层 `retry_after`。零或不可解析 → None（防热循环）。
/// 同 harness `provider_retry_after_seconds`。
fn retry_after_secs(headers: &HeaderMap, body: &[u8]) -> Option<f64> {
    if let Some(h) = headers.get("retry-after") {
        if let Ok(s) = h.to_str() {
            if let Ok(secs) = s.trim().parse::<f64>() {
                if secs > 0.0 {
                    return Some(secs);
                }
            }
        }
    }
    let v: Value = serde_json::from_slice(body).ok()?;
    let nested = v.get("error").and_then(|e| e.get("retry_after"));
    if let Some(x) = nested.and_then(parse_secs_value) {
        if x > 0.0 {
            return Some(x);
        }
    }
    if let Some(x) = v.get("retry_after").and_then(parse_secs_value) {
        if x > 0.0 {
            return Some(x);
        }
    }
    None
}

async fn sleep_secs(secs: f64, why: &str) {
    let ann = if secs > 60.0 { " (超过60s, 长等待播报位)" } else { "" };
    log(&format!("RETRY wait {secs:.1}s [{why}]{ann}"));
    tokio::time::sleep(Duration::from_secs_f64(secs.max(0.0))).await;
}

async fn handle(
    State(app): State<(std::sync::Arc<Config>, reqwest::Client)>,
    req: Request<Body>,
) -> Response {
    let (cfg, client) = &app;
    let (parts, body) = req.into_parts();
    let method: Method = parts.method.clone();
    let uri = parts.uri.clone();
    let path_and_query = uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| uri.path().to_string());
    let url = format!("{}{}", cfg.upstream_base, path_and_query);

    let req_body: Vec<u8> = match axum::body::to_bytes(body, 64 * 1024 * 1024).await {
        Ok(b) => b.to_vec(),
        Err(e) => {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from(format!("failed to read request body: {e}")))
                .unwrap();
        }
    };

    let forward_headers: Vec<(String, HeaderValue)> = FORWARD_REQ_HEADERS
        .iter()
        .filter_map(|name| parts.headers.get(*name).map(|v| (name.to_string(), v.clone())))
        .collect();

    let attempt_total = cfg.max_retries + 1;
    for attempt in 1..=attempt_total {
        let mut rb = client.request(method.clone(), &url).body(req_body.clone());
        for (k, v) in &forward_headers {
            rb = rb.header(k.as_str(), v.clone());
        }
        let resp = match rb.send().await {
            Ok(r) => r,
            Err(e) => {
                if attempt < attempt_total {
                    let wait = jittered_backoff(attempt, cfg.base_delay_secs, cfg.max_delay_secs);
                    log(&format!("OUT {method} {path_and_query} attempt={attempt} NETERR {e}"));
                    sleep_secs(wait, "network error").await;
                    continue;
                }
                log(&format!("OUT {method} {path_and_query} attempt={attempt} NETERR-FINAL {e}"));
                return Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body(Body::from(format!("openrouter-guard: upstream error: {e}")))
                    .unwrap();
            }
        };

        let status = resp.status();
        let status_u16 = status.as_u16();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/json")
            .to_string();
        let resp_headers = resp.headers().clone();

        // 成功或状态码层面不可重试：透传（流式）。已开始回写即不再重试。
        if status.is_success() || !is_retryable_status(status_u16) {
            log(&format!("OUT {method} {path_and_query} status={status_u16}"));
            let mut builder = Response::builder().status(status);
            builder = builder.header("content-type", content_type);
            return builder
                .body(Body::from_stream(resp.bytes_stream()))
                .unwrap_or_else(|_| Response::new(Body::empty()));
        }

        // 可重试状态：错误体小，完整读取后分类，再决定重发或透传。
        let err_body: Vec<u8> = resp.bytes().await.map(|b| b.to_vec()).unwrap_or_default();
        let (is_upstream, upstream_name) = classify_openrouter_upstream(&err_body);
        let permanent = body_has_permanent_marker(&err_body);
        let label = if permanent {
            "PERMANENT"
        } else if is_upstream {
            "UPSTREAM_429"
        } else if status_u16 == 429 {
            "RATE_LIMIT_429"
        } else {
            "RETRYABLE_5XX"
        };
        let upstream_note = match (label, &upstream_name) {
            ("UPSTREAM_429", Some(n)) => format!(" upstream={n}"),
            ("UPSTREAM_429", None) => " upstream=?".to_string(),
            _ => String::new(),
        };
        log(&format!("OUT {method} {path_and_query} status={status_u16} attempt={attempt} {label}{upstream_note}"));

        if permanent || attempt >= attempt_total {
            let mut builder = Response::builder().status(status);
            builder = builder.header("content-type", content_type);
            return builder.body(Body::from(err_body)).unwrap();
        }

        let wait = match retry_after_secs(&resp_headers, &err_body) {
            Some(secs) => secs.min(cfg.retry_after_cap_secs),
            None => jittered_backoff(attempt, cfg.base_delay_secs, cfg.max_delay_secs),
        };
        sleep_secs(wait, label).await;
    }

    // 理论不可达：循环内所有路径都有 return/continue。
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(Body::from("openrouter-guard: exhausted attempts"))
        .unwrap()
}

#[tokio::main]
async fn main() {
    let cfg = std::sync::Arc::new(Config::from_env());
    let addr = format!("127.0.0.1:{}", cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind guard listener");
    log(&format!(
        "listening on http://{addr} -> {} (max_attempts={}, base_delay={}s, max_delay={}s, retry_after_cap={}s)",
        cfg.upstream_base, cfg.max_retries + 1, cfg.base_delay_secs, cfg.max_delay_secs, cfg.retry_after_cap_secs
    ));
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .expect("build http client");
    let app = Router::new().fallback(handle).with_state((cfg, client));
    axum::serve(listener, app).await.expect("guard server");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers_with_retry_after(v: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("retry-after", HeaderValue::from_str(v).unwrap());
        h
    }

    #[test]
    fn upstream_detection_and_name() {
        let body = br#"{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"x","provider_name":"DeepSeek"}}}"#;
        let (is_up, name) = classify_openrouter_upstream(body);
        assert!(is_up);
        assert_eq!(name.as_deref(), Some("DeepSeek"));
    }

    #[test]
    fn upstream_detection_case_and_no_metadata() {
        let body = br#"{"error":{"message":"provider returned ERROR"}}"#;
        let (is_up, name) = classify_openrouter_upstream(body);
        assert!(is_up);
        assert_eq!(name, None);
    }

    #[test]
    fn not_upstream_for_plain_429() {
        let body = br#"{"error":{"message":"Rate limit exceeded"}}"#;
        assert!(!classify_openrouter_upstream(body).0);
        assert!(!classify_openrouter_upstream(b"not json").0);
    }

    #[test]
    fn retry_after_header_then_body() {
        let h = headers_with_retry_after("30");
        let body = br#"{"error":{"message":"x","retry_after":5}}"#;
        assert_eq!(retry_after_secs(&h, body), Some(30.0));
        assert_eq!(retry_after_secs(&HeaderMap::new(), body), Some(5.0));
        let top = br#"{"retry_after":"7"}"#;
        assert_eq!(retry_after_secs(&HeaderMap::new(), top), Some(7.0));
    }

    #[test]
    fn retry_after_zero_is_none() {
        let h = headers_with_retry_after("0");
        assert_eq!(retry_after_secs(&h, b"{}"), None);
        let h2 = headers_with_retry_after("garbage");
        assert_eq!(retry_after_secs(&h2, b"{}"), None);
    }

    #[test]
    fn retryable_status_table() {
        for s in [408u16, 429, 500, 502, 503, 504, 520] {
            assert!(is_retryable_status(s), "{s}");
        }
        for s in [200u16, 400, 401, 403, 404, 422] {
            assert!(!is_retryable_status(s), "{s}");
        }
    }

    #[test]
    fn permanent_marker_detected() {
        assert!(body_has_permanent_marker(br#"{"error":{"message":"Invalid API key"}}"#));
        assert!(!body_has_permanent_marker(br#"{"error":{"message":"Rate limit exceeded"}}"#));
    }

    #[test]
    fn backoff_bounds_and_growth() {
        for attempt in 1..=6 {
            let w = jittered_backoff(attempt, 2.0, 60.0);
            let base = (2.0 * 2f64.powi((attempt - 1) as i32)).min(60.0);
            assert!(w >= base && w <= base * 1.5, "attempt={attempt} wait={w} base={base}");
        }
        let w_last = jittered_backoff(20, 2.0, 60.0);
        assert!(w_last >= 60.0 && w_last <= 90.0, "capped wait={w_last}");
    }
}
