use crate::admission::{Admission, AdmissionReject, EgressGuard, RequestGuard};
use crate::compress::{apply_encoding_headers, maybe_compress, MIN_COMPRESS_BYTES};
use crate::config::{CompressMode, Config};
use crate::ipc_timing::{self, Stage};
use crate::multipart::{self, is_multipart, UploadCleanup};
use crate::pool::PoolSet;
use crate::static_files;
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures::StreamExt;
use rearm_protocol::RequestFrame;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tracing::error;
use uuid::Uuid;

/// Response plus optional owner-backed payload (permit lives inside `Bytes` owner).
pub struct HandledRequest {
    pub response: Response,
    /// `Some` for PHP responses: H3 must send from this (not a re-collected Body).
    /// Clones share the egress owner until the last drop.
    pub payload: Option<Bytes>,
}

/// Vec + egress permit glued so clones/slices of `Bytes` keep the charge alive.
struct OwnedEgressBody {
    data: Vec<u8>,
    _guard: EgressGuard,
}

impl AsRef<[u8]> for OwnedEgressBody {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

fn owned_egress_bytes(data: Vec<u8>, guard: EgressGuard) -> Bytes {
    Bytes::from_owner(OwnedEgressBody {
        data,
        _guard: guard,
    })
}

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

pub async fn handle_request(state: AppState, remote_addr: String, req: Request<Body>) -> Response {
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
    let query = req.uri().query().map(str::to_string);
    let headers = req.headers().clone();

    if let Some(early) =
        early_admin_or_static(&state, &method, &path, &headers, query.as_deref()).await
    {
        return early;
    }

    match dispatch_php(state, remote_addr, req, transport).await {
        Ok(handled) => finalize_http1(handled),
        Err(err) => map_dispatch_err(err),
    }
}

/// HTTP/1: body is already owner-backed `Bytes` (egress drops with last clone).
fn finalize_http1(handled: HandledRequest) -> Response {
    let HandledRequest { response, payload } = handled;
    let Some(payload) = payload else {
        return response;
    };
    let (parts, _old_body) = response.into_parts();
    Response::from_parts(parts, Body::from(payload))
}

/// HTTP/3 path: body already read under admission; egress returned for send ownership.
pub async fn handle_request_with_admitted_body(
    state: AppState,
    remote_addr: String,
    parts: axum::http::request::Parts,
    body: Vec<u8>,
    req_guard: RequestGuard,
    transport: TransportInfo,
) -> HandledRequest {
    let method = parts.method.clone();
    let path = parts.uri.path().to_string();

    if method == Method::GET && path == "/__rearm/health" {
        return HandledRequest {
            response: health_response(),
            payload: None,
        };
    }
    if method == Method::GET && path == "/__rearm/metrics" {
        if !metrics_authorized(
            &state.config.metrics_token,
            &parts.headers,
            parts.uri.query(),
        ) {
            return HandledRequest {
                response: (
                    StatusCode::UNAUTHORIZED,
                    [("content-type", "text/plain; charset=utf-8")],
                    "Unauthorized",
                )
                    .into_response(),
                payload: None,
            };
        }
        return HandledRequest {
            response: metrics_response(state, parts.uri.query()).await,
            payload: None,
        };
    }
    if let Some(static_res) =
        static_files::maybe_static_response(&state.config.public_dir(), &method, &path).await
    {
        return HandledRequest {
            response: static_res,
            payload: None,
        };
    }

    match dispatch_php_prepared(state, remote_addr, parts, body, req_guard, transport).await {
        Ok(handled) => handled,
        Err(err) => HandledRequest {
            response: map_dispatch_err(err),
            payload: None,
        },
    }
}

async fn early_admin_or_static(
    state: &AppState,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Option<Response> {
    if *method == Method::GET && path == "/__rearm/health" {
        return Some(health_response());
    }

    if *method == Method::GET && path == "/__rearm/metrics" {
        if !metrics_authorized(&state.config.metrics_token, headers, query) {
            return Some(
                (
                    StatusCode::UNAUTHORIZED,
                    [("content-type", "text/plain; charset=utf-8")],
                    "Unauthorized",
                )
                    .into_response(),
            );
        }
        return Some(metrics_response(state.clone(), query).await);
    }

    static_files::maybe_static_response(&state.config.public_dir(), method, path).await
}

fn map_dispatch_err(err: anyhow::Error) -> Response {
    let request_id = Uuid::new_v4().to_string();
    error!(request_id = %request_id, error = %err, "request failed");
    public_error_response(classify_dispatch_error(&err), request_id)
}

#[allow(dead_code)]
fn admission_reject_response(reject: AdmissionReject) -> Response {
    let request_id = Uuid::new_v4().to_string();
    // Global budgets / capacity → 503; per-request size limits use 413 elsewhere.
    let kind = match reject {
        AdmissionReject::TooManyBytes
        | AdmissionReject::TooManyDisk
        | AdmissionReject::TooManyEgress
        | AdmissionReject::ShuttingDown
        | AdmissionReject::TooManyInflight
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
        || msg.contains("content-length exceeds")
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
        PublicErrorKind::ServiceUnavailable => {
            (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable")
        }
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
        res.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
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
    let reset_timing = query_flag(q, "reset_timing", "1");

    let value = state.pools.metrics_json(include_workers).await;
    // Snapshot first, then clear — used for per-path stage benches.
    if reset_timing {
        ipc_timing::reset();
    }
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

fn metrics_authorized(expected: &str, headers: &HeaderMap, query: Option<&str>) -> bool {
    if expected.is_empty() {
        return true;
    }
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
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

fn query_flag(query: &str, key: &str, value: &str) -> bool {
    let needle = format!("{key}={value}");
    query.split('&').any(|part| part == needle)
}

fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key}=");
    query.split('&').find_map(|part| part.strip_prefix(&prefix))
}

fn map_admission_err(reject: AdmissionReject) -> anyhow::Error {
    // Global admission exhaustion is temporary overload (503), not payload-too-large.
    match reject {
        AdmissionReject::TooManyBytes
        | AdmissionReject::TooManyDisk
        | AdmissionReject::TooManyEgress
        | AdmissionReject::TooManyInflight
        | AdmissionReject::TooManyConnections
        | AdmissionReject::ShuttingDown => {
            anyhow::anyhow!("too many pending requests (queue full)")
        }
    }
}

async fn dispatch_php(
    state: AppState,
    remote_addr: String,
    req: Request<Body>,
    transport: TransportInfo,
) -> anyhow::Result<HandledRequest> {
    let ingress_t0 = Instant::now();
    let (parts, body) = req.into_parts();
    let route_path = parts.uri.path().to_string();

    if state.pools.is_path_admission_saturated(&route_path) {
        return Err(anyhow::anyhow!("too many pending requests (queue full)"));
    }

    let content_length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());
    let max_body = state.config.max_body_bytes.max(1);
    let multipart = is_multipart(&parts.headers);

    if let Some(cl) = content_length {
        if cl > max_body {
            return Err(anyhow::anyhow!("content-length exceeds max body"));
        }
    }

    // Multipart charges during parse; non-multipart pre-charges known CL.
    let reserve = if multipart {
        0
    } else {
        content_length.unwrap_or(0)
    };
    let mut req_guard = state
        .admission
        .try_begin_request(reserve)
        .map_err(map_admission_err)?;

    let request_headers = parts.headers.clone();
    let method = parts.method.as_str().to_string();
    let uri = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| route_path.clone());
    let headers_map = transport_headers(&parts.headers, transport);

    let (frame, uploads) = if multipart {
        let reconstructed = Request::from_parts(parts, body);
        let parsed = multipart::parse_multipart(
            reconstructed,
            &state.config.upload_dir,
            state.config.multipart_limits(),
            &mut req_guard,
            true, // charge form text as ingress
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
            parsed.cleanup,
        )
    } else {
        let bytes =
            read_body_admitted(body, max_body, content_length.is_some(), &mut req_guard).await?;
        req_guard.release_ingress_to(bytes.len());
        (
            RequestFrame {
                method,
                uri,
                headers: headers_map,
                remote_addr,
                body: bytes,
                form: None,
                files: None,
                control: None,
            },
            UploadCleanup::new(),
        )
    };

    ipc_timing::record(
        Stage::HttpIngress,
        ingress_t0.elapsed().as_nanos() as u64,
    );

    forward_and_respond(
        state,
        route_path,
        frame,
        uploads,
        req_guard,
        request_headers,
    )
    .await
}

async fn dispatch_php_prepared(
    state: AppState,
    remote_addr: String,
    parts: axum::http::request::Parts,
    body: Vec<u8>,
    mut req_guard: RequestGuard,
    transport: TransportInfo,
) -> anyhow::Result<HandledRequest> {
    let ingress_t0 = Instant::now();
    let route_path = parts.uri.path().to_string();

    if state.pools.is_path_admission_saturated(&route_path) {
        return Err(anyhow::anyhow!("too many pending requests (queue full)"));
    }

    let request_headers = parts.headers.clone();
    let method = parts.method.as_str().to_string();
    let uri = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| route_path.clone());
    let headers_map = transport_headers(&parts.headers, transport);
    let max_body = state.config.max_body_bytes.max(1);

    let (frame, uploads) = if is_multipart(&parts.headers) {
        // Keep raw-buffer ingress charged until Body is consumed by the parser.
        // Form text is already covered by that charge; only disk is charged for files.
        let form_budget_hint = body.len();
        let reconstructed = Request::from_parts(parts, Body::from(body));
        let parsed = multipart::parse_multipart(
            reconstructed,
            &state.config.upload_dir,
            state.config.multipart_limits(),
            &mut req_guard,
            false, // raw body already reserved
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
        // Raw buffer is gone; keep ingress for remaining form strings only.
        let form_bytes: usize = parsed.form.values().map(|v| v.len()).sum();
        let _ = form_budget_hint;
        req_guard.release_ingress_to(form_bytes);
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
            parsed.cleanup,
        )
    } else {
        if body.len() > max_body {
            return Err(anyhow::anyhow!("body too large"));
        }
        req_guard.release_ingress_to(body.len());
        (
            RequestFrame {
                method,
                uri,
                headers: headers_map,
                remote_addr,
                body,
                form: None,
                files: None,
                control: None,
            },
            UploadCleanup::new(),
        )
    };

    ipc_timing::record(
        Stage::HttpIngress,
        ingress_t0.elapsed().as_nanos() as u64,
    );

    forward_and_respond(
        state,
        route_path,
        frame,
        uploads,
        req_guard,
        request_headers,
    )
    .await
}

async fn forward_and_respond(
    state: AppState,
    route_path: String,
    frame: RequestFrame,
    uploads: UploadCleanup,
    req_guard: RequestGuard,
    request_headers: HeaderMap,
) -> anyhow::Result<HandledRequest> {
    // Uploads stay in the PHP task; guard returns for egress ownership.
    let (mut php_response, mut req_guard) = state
        .pools
        .forward(&route_path, frame, uploads, req_guard)
        .await?;

    let egress_t0 = Instant::now();

    // Charge the raw PHP body before defer/compress so parked responses hold budget.
    let raw_len = php_response.body.len();
    req_guard
        .try_charge_egress(raw_len)
        .map_err(map_admission_err)?;

    // Staging reservation when compression may allocate a second buffer.
    let mut staging = 0usize;
    if state.config.compress != CompressMode::Off
        && raw_len >= MIN_COMPRESS_BYTES
        && req_guard.try_charge_egress(raw_len).is_ok()
    {
        staging = raw_len;
    }

    if let Some(total) = take_defer_ms(&mut php_response.headers, state.config.defer_max_ms) {
        park_client(total, state.config.defer_chunk_ms_effective()).await;
    }

    // Ingest PHP path spans then strip so clients never see instrumentation.
    if let Some((_, v)) = php_response
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("x-rearm-path-us"))
    {
        ipc_timing::ingest_php_path_header(v);
    }
    php_response
        .headers
        .retain(|k, _| !k.to_ascii_lowercase().starts_with("x-rearm-"));

    let mut headers = HeaderMap::new();
    for (k, v) in &php_response.headers {
        let Ok(name) = HeaderName::from_bytes(k.as_bytes()) else {
            continue;
        };
        let lower = k.to_ascii_lowercase();
        if lower == "transfer-encoding" || lower == "connection" {
            continue;
        }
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

    let (body, encoding) = if staging > 0 {
        maybe_compress(
            state.config.compress,
            &request_headers,
            &headers,
            php_response.body,
        )
    } else {
        maybe_compress(
            CompressMode::Off,
            &request_headers,
            &headers,
            php_response.body,
        )
    };
    apply_encoding_headers(&mut headers, encoding);

    if body.len() > raw_len {
        req_guard
            .try_charge_egress(body.len() - raw_len)
            .map_err(map_admission_err)?;
    }

    let egress = req_guard.take_egress();
    drop(req_guard); // release ingress/disk/inflight; egress lives in Bytes owne

    let bytes = owned_egress_bytes(body, egress);
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&bytes.len().to_string()).unwrap_or(HeaderValue::from_static("0")),
    );
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    headers.insert(
        HeaderName::from_static("keep-alive"),
        HeaderValue::from_static("timeout=60"),
    );

    let status =
        StatusCode::from_u16(php_response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut res = Response::new(Body::from(bytes.clone()));
    *res.status_mut() = status;
    *res.headers_mut() = headers;

    ipc_timing::record(Stage::HttpEgress, egress_t0.elapsed().as_nanos() as u64);

    Ok(HandledRequest {
        response: res,
        payload: Some(bytes),
    })
}

fn transport_headers(headers: &HeaderMap, transport: TransportInfo) -> HashMap<String, String> {
    let mut headers_map = header_map_to_string_map(headers);
    headers_map.retain(|name, _| !name.to_ascii_lowercase().starts_with("x-rearm-"));
    headers_map.insert("x-rearm-scheme".into(), transport.scheme.to_string());
    headers_map.insert("x-rearm-protocol".into(), transport.protocol.to_string());
    headers_map
}

/// Read body charging ingress before each chunk is copied.
async fn read_body_admitted(
    body: Body,
    limit: usize,
    _precharged: bool,
    req_guard: &mut RequestGuard,
) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| {
            let msg = err.to_string().to_ascii_lowercase();
            if msg.contains("length limit") || msg.contains("too large") {
                anyhow::anyhow!("body too large")
            } else {
                anyhow::anyhow!(err)
            }
        })?;
        let next_len = out.len().saturating_add(chunk.len());
        if next_len > limit {
            return Err(anyhow::anyhow!("body too large"));
        }
        // Charge any deficit before appending (covers CL lie / unknown length).
        if next_len > req_guard.ingress_reserved() {
            let extra = next_len - req_guard.ingress_reserved();
            req_guard
                .try_charge_ingress(extra)
                .map_err(map_admission_err)?;
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn park_client(total_ms: u64, chunk_ms: u64) {
    let chunk = chunk_ms.max(1);
    let mut left = total_ms;
    while left > 0 {
        let step = left.min(chunk);
        tokio::time::sleep(std::time::Duration::from_millis(step)).await;
        left -= step;
    }
}

fn take_defer_ms(headers: &mut HashMap<String, String>, defer_max_ms: u64) -> Option<u64> {
    const NAME: &str = "x-rearm-defer-ms";
    let key = headers
        .keys()
        .find(|k| k.eq_ignore_ascii_case(NAME))?
        .clone();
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

#[cfg(test)]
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
        .get::<ConnectInfo<crate::admission::ClientAddr>>()
        .map(|ConnectInfo(crate::admission::ClientAddr(addr))| addr.to_string())
        .unwrap_or_else(|| "0.0.0.0:0".into());
    handle_request(state, remote, req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use rearm_protocol::ResponseFrame;

    #[tokio::test]
    async fn owner_backed_egress_survives_body_drop() {
        let admission = Admission::new(4, 1024 * 1024, 1024 * 1024, 1024, 4);
        let mut req_guard = admission.try_begin_request(0).unwrap();
        req_guard.try_charge_egress(5).unwrap();
        let egress = req_guard.take_egress();
        drop(req_guard);
        assert_eq!(admission.egress_bytes(), 5);

        let payload = owned_egress_bytes(b"hello".to_vec(), egress);
        let response = Response::new(Body::from(payload.clone()));
        let handled = HandledRequest {
            response,
            payload: Some(payload),
        };
        let response = finalize_http1(handled);
        let (_parts, body) = response.into_parts();
        // Collect yields the same owner-backed Bytes; drop Body first.
        let frame = BodyExt::collect(body).await.unwrap().to_bytes();
        // Egress must stay charged while retained Bytes (frame) lives.
        assert_eq!(admission.egress_bytes(), 5);
        assert_eq!(&frame[..], b"hello");
        drop(frame);
        assert_eq!(admission.egress_bytes(), 0);
    }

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
        assert_eq!(res.headers().get("x-request-id").unwrap(), "req-123");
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

    #[test]
    fn admission_reject_maps_disk_to_503() {
        let res = admission_reject_response(AdmissionReject::TooManyDisk);
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
