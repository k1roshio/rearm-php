use crate::admission::{Admission, AdmissionReject};
use crate::compress::{apply_encoding_headers, maybe_compress};
use crate::config::{CompressMode, Config};
use crate::multipart::{self, is_multipart};
use crate::pool::PoolSet;
use crate::static_files;
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use rearm_protocol::RequestFrame;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::error;
use uuid::Uuid;

/// Shared application state for HTTP/1.1 and HTTP/3.
#[derive(Clone)]
pub struct AppState {
    pub pools: PoolSet,
    pub config: Arc<Config>,
    pub admission: Arc<Admission>,
}

/// Transport metadata owned by the server (never taken from client headers).
#[derive(Debug, Clone, Copy)]
pub struct TransportInfo {
    pub scheme: &'static str,
    pub protocol: &'static str,
}

impl Default for TransportInfo {
    fn default() -> Self {
        Self {
            scheme: "http",
            protocol: "HTTP/1.1",
        }
    }
}

pub async fn handle_request(
    state: AppState,
    remote_addr: String,
    req: Request<Body>,
) -> Response {
    handle_request_with_transport(state, remote_addr, req, TransportInfo::default()).await
}

pub async fn handle_request_with_transport(
    state: AppState,
    remote_addr: String,
    req: Request<Body>,
    transport: TransportInfo,
) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if method == Method::GET && path == "/__rearm/health" {
        return health_response();
    }

    if method == Method::GET && path == "/__rearm/metrics" {
        if !metrics_authorized(&state.config.metrics_token, req.headers(), req.uri().query()) {
            return (
                StatusCode::UNAUTHORIZED,
                [("content-type", "text/plain; charset=utf-8")],
                "Unauthorized",
            )
                .into_response();
        }
        return metrics_response(state, req.uri().query()).await;
    }

    if let Some(static_res) =
        static_files::maybe_static_response(&state.config.public_dir(), &method, &path).await
    {
        return static_res;
    }

    let _conn = match state.admission.try_acquire_connection() {
        Ok(g) => g,
        Err(reject) => return admission_reject_response(reject),
    };

    match dispatch_php(state, remote_addr, req, transport).await {
        Ok(res) => res,
        Err(err) => {
            let request_id = Uuid::new_v4().to_string();
            error!(request_id = %request_id, error = %err, "request failed");
            public_error_response(classify_dispatch_error(&err), request_id)
        }
    }
}

fn admission_reject_response(reject: AdmissionReject) -> Response {
    let request_id = Uuid::new_v4().to_string();
    let kind = match reject {
        AdmissionReject::ShuttingDown
        | AdmissionReject::TooManyInflight
        | AdmissionReject::TooManyBytes
        | AdmissionReject::TooManyConnections => PublicErrorKind::ServiceUnavailable,
    };
    public_error_response(kind, request_id)
}

#[derive(Debug, Clone, Copy)]
enum PublicErrorKind {
    BadGateway,
    PayloadTooLarge,
    ServiceUnavailable,
    GatewayTimeout,
}

fn classify_dispatch_error(err: &anyhow::Error) -> PublicErrorKind {
    let msg = err.to_string().to_ascii_lowercase();
    if msg.contains("payload too large")
        || msg.contains("body too large")
        || msg.contains("length limit")
        || msg.contains("multipart payload too large")
        || msg.contains("multipart too many parts")
    {
        return PublicErrorKind::PayloadTooLarge;
    }
    if msg.contains("queue full") || msg.contains("too many pending") {
        return PublicErrorKind::ServiceUnavailable;
    }
    if msg.contains("timed out waiting") {
        return PublicErrorKind::GatewayTimeout;
    }
    PublicErrorKind::BadGateway
}

fn public_error_response(kind: PublicErrorKind, request_id: String) -> Response {
    let (status, body) = match kind {
        PublicErrorKind::BadGateway => (StatusCode::BAD_GATEWAY, "Bad Gateway"),
        PublicErrorKind::PayloadTooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "Payload Too Large"),
        PublicErrorKind::ServiceUnavailable => (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable"),
        PublicErrorKind::GatewayTimeout => (StatusCode::GATEWAY_TIMEOUT, "Gateway Timeout"),
    };
    let mut res = (
        status,
        [("content-type", "text/plain; charset=utf-8")],
        body,
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        res.headers_mut()
            .insert(HeaderName::from_static("x-request-id"), value);
    }
    if matches!(kind, PublicErrorKind::ServiceUnavailable) {
        res.headers_mut().insert(
            header::RETRY_AFTER,
            HeaderValue::from_static("1"),
        );
    }
    res
}

fn health_response() -> Response {
    let body = serde_json::json!({
        "status": "ok",
        "service": "rearm-server",
    });
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

async fn metrics_response(state: AppState, query: Option<&str>) -> Response {
    let q = query.unwrap_or("");
    let include_workers = !query_flag(q, "workers", "0");
    let as_text = query_flag(q, "format", "text");

    let value = state.pools.metrics_json(include_workers).await;
    if as_text {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            PoolSet::metrics_text(&value),
        )
            .into_response();
    }

    let body = serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// When `expected` is empty, metrics stay open (local smoke). Otherwise require
/// `Authorization: Bearer <token>` or `?token=<token>`.
fn metrics_authorized(expected: &str, headers: &HeaderMap, query: Option<&str>) -> bool {
    if expected.is_empty() {
        return true;
    }
    if let Some(auth) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        let prefix = "Bearer ";
        if let Some(token) = auth.strip_prefix(prefix) {
            if token == expected {
                return true;
            }
        }
    }
    let q = query.unwrap_or("");
    query_value(q, "token").is_some_and(|token| token == expected)
}

/// True when query string contains `key=value` (exact pair).
fn query_flag(query: &str, key: &str, value: &str) -> bool {
    let needle = format!("{key}={value}");
    query.split('&').any(|part| part == needle)
}

fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key}=");
    query.split('&').find_map(|part| part.strip_prefix(&prefix))
}

async fn dispatch_php(
    state: AppState,
    remote_addr: String,
    req: Request<Body>,
    transport: TransportInfo,
) -> anyhow::Result<Response> {
    // Reject before buffering a large body when the PHP queue is already full.
    if state.pools.is_admission_saturated() {
        return Err(anyhow::anyhow!("too many pending requests (queue full)"));
    }

    let (parts, body) = req.into_parts();
    let method = parts.method.as_str().to_string();
    let route_path = parts.uri.path().to_string();
    let uri = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| route_path.clone());

    let content_length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());
    // Without Content-Length reserve nothing (settle after read). Do not assume max_body
    // or a burst of GETs will exhaust the global byte budget and 413.
    let reserve = content_length
        .unwrap_or(0)
        .min(state.config.max_body_bytes.max(1));
    let mut req_guard = state
        .admission
        .try_begin_request(reserve)
        .map_err(|_| anyhow::anyhow!("too many pending requests (queue full)"))?;

    let mut headers_map = header_map_to_string_map(&parts.headers);
    let request_headers = parts.headers.clone();
    // Never trust client-supplied X-Rearm-* — strip then set from transport.
    headers_map.retain(|name, _| !name.to_ascii_lowercase().starts_with("x-rearm-"));
    headers_map.insert("x-rearm-scheme".into(), transport.scheme.to_string());
    headers_map.insert("x-rearm-protocol".into(), transport.protocol.to_string());

    let (frame, upload_cleanup) = if is_multipart(&parts.headers) {
        let reconstructed = Request::from_parts(parts, body);
        let parsed = multipart::parse_multipart(
            reconstructed,
            &state.config.upload_dir,
            state.config.multipart_limits(),
        )
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("too large") || msg.contains("too many parts") {
                anyhow::anyhow!("multipart payload too large: {msg}")
            } else {
                err
            }
        })?;
        let cleanup = parsed.temp_paths;
        (
            RequestFrame {
                method,
                uri,
                headers: headers_map,
                remote_addr,
                body: parsed.body,
                form: Some(parsed.form).filter(|m| !m.is_empty()),
                files: Some(parsed.files).filter(|f| !f.is_empty()),
                control: None,
            },
            cleanup,
        )
    } else {
        let limit = state.config.max_body_bytes.max(1);
        let bytes = axum::body::to_bytes(body, limit).await.map_err(|err| {
            let msg = err.to_string().to_ascii_lowercase();
            if msg.contains("length limit") || msg.contains("too large") {
                anyhow::anyhow!("body too large")
            } else {
                anyhow::anyhow!(err)
            }
        })?;
        (
            RequestFrame {
                method,
                uri,
                headers: headers_map,
                remote_addr,
                body: bytes.to_vec(),
                form: None,
                files: None,
                control: None,
            },
            Vec::new(),
        )
    };

    let actual_bytes = frame.body.len().saturating_add(
        frame
            .files
            .as_ref()
            .map(|f| f.iter().map(|e| e.size as usize).sum())
            .unwrap_or(0),
    );
    req_guard
        .settle_bytes(actual_bytes)
        .map_err(|_| anyhow::anyhow!("too many pending requests (queue full)"))?;

    let mut php_response = state
        .pools
        .forward(&route_path, frame, upload_cleanup)
        .await?;

    // Worker is already released. Park the HTTP client in chunked sleeps so a
    // long wait is "sleep again" without dropping the connection.
    if let Some(total) = take_defer_ms(&mut php_response.headers, state.config.defer_max_ms) {
        park_client(total, state.config.defer_chunk_ms_effective()).await;
    }
    drop(req_guard);
    Ok(php_response_to_http(
        state.config.compress,
        &request_headers,
        php_response,
    ))
}

/// Hold the client connection for `total_ms`, sleeping in `chunk_ms` slices.
async fn park_client(total_ms: u64, chunk_ms: u64) {
    let chunk = chunk_ms.max(1);
    let mut left = total_ms;
    while left > 0 {
        let step = left.min(chunk);
        tokio::time::sleep(std::time::Duration::from_millis(step)).await;
        left -= step;
    }
}

/// Pull `X-Rearm-Defer-Ms` (internal) out of the PHP response headers.
/// Caps at `defer_max_ms`. Returns `None` when absent / invalid.
fn take_defer_ms(headers: &mut HashMap<String, String>, defer_max_ms: u64) -> Option<u64> {
    const NAME: &str = "x-rearm-defer-ms";
    let key = headers.keys().find(|k| k.eq_ignore_ascii_case(NAME))?.clone();
    let raw = headers.remove(&key)?;
    let ms: u64 = raw.trim().parse().ok()?;
    if ms == 0 {
        return None;
    }
    Some(ms.min(defer_max_ms.max(1)))
}

fn header_map_to_string_map(headers: &HeaderMap) -> HashMap<String, String> {
    let mut map: HashMap<String, String> = HashMap::new();
    for (name, value) in headers.iter() {
        let Ok(v) = value.to_str() else {
            continue;
        };
        let key = name.as_str();
        if let Some(existing) = map.get_mut(key) {
            // Cookie is the only common request header that may repeat; join
            // with "; " so PHP still sees one Cookie header.
            if key.eq_ignore_ascii_case("cookie") {
                existing.push_str("; ");
                existing.push_str(v);
            } else {
                *existing = v.to_string();
            }
        } else {
            map.insert(key.to_string(), v.to_string());
        }
    }
    map
}

fn php_response_to_http(
    compress: CompressMode,
    request_headers: &HeaderMap,
    php: rearm_protocol::ResponseFrame,
) -> Response {
    let mut headers = HeaderMap::new();
    for (k, v) in &php.headers {
        let Ok(name) = HeaderName::from_bytes(k.as_bytes()) else {
            continue;
        };
        let lower = k.to_ascii_lowercase();
        if lower == "transfer-encoding" || lower == "connection" {
            continue;
        }
        // PHP packs multiple Set-Cookie lines with LF (comma is illegal because
        // of Expires= dates). Emit one HTTP header per cookie.
        if lower == "set-cookie" {
            for line in v.split('\n').filter(|s| !s.is_empty()) {
                if let Ok(value) = HeaderValue::from_str(line) {
                    headers.append(header::SET_COOKIE, value);
                }
            }
            continue;
        }
        if let Ok(value) = HeaderValue::from_str(v) {
            headers.append(name, value);
        }
    }

    let (body, encoding) = maybe_compress(compress, request_headers, &headers, php.body);
    apply_encoding_headers(&mut headers, encoding);
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).unwrap_or(HeaderValue::from_static("0")),
    );
    // Explicit keep-alive helps wrk/HTTP clients reuse connections cleanly.
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    headers.insert(
        HeaderName::from_static("keep-alive"),
        HeaderValue::from_static("timeout=60"),
    );

    let status = StatusCode::from_u16(php.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut res = Response::new(Body::from(body));
    *res.status_mut() = status;
    *res.headers_mut() = headers;
    res
}

/// Axum adapter; peer address comes from connect-info extensions when present.
pub async fn axum_entry(State(state): State<AppState>, req: Request<Body>) -> Response {
    let remote = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(addr)| addr.to_string())
        .unwrap_or_else(|| "0.0.0.0:0".into());
    handle_request(state, remote, req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rearm_protocol::ResponseFrame;

    #[test]
    fn set_cookie_lines_become_separate_headers() {
        let mut php_headers = HashMap::new();
        php_headers.insert(
            "Set-Cookie".into(),
            "XSRF-TOKEN=abc; path=/; expires=Wed, 21 Oct 2026 07:28:00 GMT\n\
             laravel_session=xyz; path=/; httponly; samesite=lax"
                .into(),
        );
        php_headers.insert("Content-Type".into(), "text/html".into());

        let res = php_response_to_http(
            CompressMode::Off,
            &HeaderMap::new(),
            ResponseFrame {
                status: 200,
                headers: php_headers,
                body: b"ok".to_vec(),
            },
        );

        let cookies: Vec<_> = res
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(cookies.len(), 2);
        assert!(cookies[0].starts_with("XSRF-TOKEN=abc"));
        assert!(cookies[0].contains("Wed, 21 Oct 2026"));
        assert!(cookies[1].starts_with("laravel_session=xyz"));
        assert_eq!(
            res.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/html"
        );
    }

    #[test]
    fn repeated_cookie_headers_are_joined() {
        let mut headers = HeaderMap::new();
        headers.append(header::COOKIE, HeaderValue::from_static("a=1"));
        headers.append(header::COOKIE, HeaderValue::from_static("b=2"));
        let map = header_map_to_string_map(&headers);
        assert_eq!(map.get("cookie").unwrap(), "a=1; b=2");
    }

    #[test]
    fn gateway_error_hides_internal_details() {
        let res = public_error_response(PublicErrorKind::BadGateway, "req-123".into());
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(
            res.headers().get("x-request-id").unwrap(),
            "req-123"
        );
    }

    #[test]
    fn metrics_auth_allows_empty_token() {
        assert!(metrics_authorized("", &HeaderMap::new(), None));
    }

    #[test]
    fn metrics_auth_requires_bearer_or_query() {
        assert!(!metrics_authorized("secret", &HeaderMap::new(), None));

        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer secret"),
        );
        assert!(metrics_authorized("secret", &headers, None));
        assert!(metrics_authorized(
            "secret",
            &HeaderMap::new(),
            Some("token=secret")
        ));
    }

    #[test]
    fn strips_client_x_rearm_headers_before_transport_insert() {
        let mut map: HashMap<String, String> = HashMap::new();
        map.insert("x-rearm-scheme".into(), "https".into());
        map.insert("host".into(), "example.test".into());
        map.retain(|name, _| !name.to_ascii_lowercase().starts_with("x-rearm-"));
        map.insert("x-rearm-scheme".into(), "http".into());
        map.insert("x-rearm-protocol".into(), "HTTP/1.1".into());
        assert_eq!(map.get("x-rearm-scheme").unwrap(), "http");
        assert_eq!(map.get("x-rearm-protocol").unwrap(), "HTTP/1.1");
        assert_eq!(map.get("host").unwrap(), "example.test");
    }
}
