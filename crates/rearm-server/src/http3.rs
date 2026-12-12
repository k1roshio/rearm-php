use crate::admission::RequestGuard;
use crate::handler::{handle_request_with_admitted_body, AppState, HandledRequest, TransportInfo};
use anyhow::{Context, Result};
use axum::body::Body;
use axum::http::{header, HeaderName, HeaderValue, Request, Response};
use bytes::{Buf, Bytes};
use http_body_util::BodyExt;
use quinn::crypto::rustls::QuicServerConfig;
use quinn::{Endpoint, ServerConfig};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

/// Running HTTP/3 listener. Shutdown carries the absolute drain deadline from SIGTERM.
pub struct Http3Handle {
    pub handle: tokio::task::JoinHandle<()>,
    /// `None` = running; `Some(deadline)` = stop-accept and drain until deadline.
    shutdown_tx: watch::Sender<Option<Instant>>,
    /// Endpoint for force-close if the listener task is aborted.
    endpoint: Endpoint,
}

impl Http3Handle {
    pub fn shutdown_at(&self, deadline: Instant) {
        let _ = self.shutdown_tx.send(Some(deadline));
    }

    pub fn force_close(&self) {
        self.endpoint.close(0u32.into(), b"force-shutdown");
    }
}

/// Start an HTTP/3 listener when explicitly enabled and cert+key are present.
pub async fn maybe_serve(
    enabled: bool,
    listen: SocketAddr,
    cert: Option<&Path>,
    key: Option<&Path>,
    state: AppState,
) -> Result<Option<Http3Handle>> {
    if !enabled {
        info!("HTTP/3 disabled (REARM_HTTP3=false / --http3 not set)");
        return Ok(None);
    }

    let (Some(cert_path), Some(key_path)) = (cert, key) else {
        warn!("HTTP/3 enabled but inactive: --cert and --key not both provided");
        return Ok(None);
    };

    if !cert_path.exists() || !key_path.exists() {
        warn!(
            cert = %cert_path.display(),
            key = %key_path.display(),
            "HTTP/3 disabled: certificate or key file missing"
        );
        return Ok(None);
    }

    let server_config =
        build_server_config(cert_path, key_path).context("build HTTP/3 TLS config")?;
    let endpoint = Endpoint::server(server_config, listen).context("bind HTTP/3 endpoint")?;
    info!(%listen, "HTTP/3 listening");

    let (shutdown_tx, shutdown_rx) = watch::channel(None);
    let endpoint_for_task = endpoint.clone();
    let handle = tokio::spawn(async move {
        serve_until_shutdown(endpoint_for_task, state, shutdown_rx).await;
    });

    Ok(Some(Http3Handle {
        handle,
        shutdown_tx,
        endpoint,
    }))
}

struct ActiveConnGuard {
    active: Arc<AtomicUsize>,
}

impl ActiveConnGuard {
    fn new(active: &Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::AcqRel);
        Self {
            active: Arc::clone(active),
        }
    }
}

impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn serve_until_shutdown(
    endpoint: Endpoint,
    state: AppState,
    mut shutdown_rx: watch::Receiver<Option<Instant>>,
) {
    let active = Arc::new(AtomicUsize::new(0));
    let mut conn_tasks = JoinSet::new();
    let mut drain_deadline: Option<Instant> = None;

    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if let Some(deadline) = *shutdown_rx.borrow() {
                    info!(?deadline, "HTTP/3 stop-accept; draining in-flight connections");
                    drain_deadline = Some(deadline);
                    break;
                }
            }
            joined = conn_tasks.join_next(), if !conn_tasks.is_empty() => {
                let _ = joined;
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    break;
                };
                if state.admission.is_shutting_down() {
                    continue;
                }
                let conn_guard = match state.admission.try_acquire_connection() {
                    Ok(g) => g,
                    Err(_) => continue,
                };
                let state = state.clone();
                let mut drain_rx = shutdown_rx.clone();
                // Count before spawn so a pre-poll shutdown still waits for this conn.
                let active_guard = ActiveConnGuard::new(&active);
                conn_tasks.spawn(async move {
                    let _active = active_guard;
                    let _conn_guard = conn_guard;
                    if let Err(err) = handle_connection(incoming, state, &mut drain_rx).await {
                        error!(error = %err, "HTTP/3 connection error");
                    }
                });
            }
        }
    }

    let deadline = drain_deadline.unwrap_or_else(Instant::now);

    // Wait for accepted connections / JoinSet to finish or deadline.
    while active.load(Ordering::Acquire) > 0 || !conn_tasks.is_empty() {
        if Instant::now() >= deadline {
            warn!(
                remaining = active.load(Ordering::Relaxed),
                tasks = conn_tasks.len(),
                "HTTP/3 drain deadline reached; closing endpoint"
            );
            break;
        }
        tokio::select! {
            joined = conn_tasks.join_next(), if !conn_tasks.is_empty() => {
                let _ = joined;
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
        }
    }

    endpoint.close(0u32.into(), b"shutdown");
    conn_tasks.abort_all();
    while conn_tasks.join_next().await.is_some() {}

    let idle_wait = deadline.saturating_duration_since(Instant::now());
    if !idle_wait.is_zero() {
        let _ = tokio::time::timeout(idle_wait, endpoint.wait_idle()).await;
    }
    info!("HTTP/3 endpoint closed");
}

fn build_server_config(cert_path: &Path, key_path: &Path) -> Result<ServerConfig> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("rustls single cert")?;
    tls.alpn_protocols = vec![b"h3".to_vec()];
    tls.max_early_data_size = u32::MAX;

    let quic_tls = QuicServerConfig::try_from(tls).context("quic server config")?;
    let mut server = ServerConfig::with_crypto(Arc::new(quic_tls));
    server.transport = Arc::new(quinn::TransportConfig::default());
    Ok(server)
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path).with_context(|| format!("open cert {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let certs: Vec<_> = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("parse certs")?;
    if certs.is_empty() {
        anyhow::bail!("no certificates in {}", path.display());
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path).with_context(|| format!("open key {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let keys: Vec<_> = rustls_pemfile::pkcs8_private_keys(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("parse pkcs8 keys")?;
    if let Some(key) = keys.into_iter().next() {
        return Ok(PrivateKeyDer::Pkcs8(key));
    }

    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let keys: Vec<_> = rustls_pemfile::rsa_private_keys(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("parse rsa keys")?;
    if let Some(key) = keys.into_iter().next() {
        return Ok(PrivateKeyDer::Pkcs1(key));
    }

    anyhow::bail!("no private key found in {}", path.display())
}

async fn handle_connection(
    incoming: quinn::Incoming,
    state: AppState,
    drain_rx: &mut watch::Receiver<Option<Instant>>,
) -> Result<()> {
    let conn = incoming.await.context("accept quic connection")?;
    let remote = conn.remote_address().to_string();

    let mut h3_conn = h3::server::Connection::new(h3_quinn::Connection::new(conn))
        .await
        .context("h3 handshake")?;

    let mut goaway_sent = false;
    let mut tasks = JoinSet::new();

    loop {
        if !goaway_sent && drain_rx.borrow().is_some() {
            if let Err(err) = h3_conn.shutdown(0).await {
                warn!(error = %err, "HTTP/3 GOAWAY failed");
            } else {
                info!(remote = %remote, "HTTP/3 GOAWAY sent");
            }
            goaway_sent = true;
        }

        tokio::select! {
            biased;
            _ = drain_rx.changed(), if !goaway_sent => {
                continue;
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                let _ = joined;
            }
            accepted = h3_conn.accept() => {
                match accepted {
                    Ok(Some(resolver)) => {
                        let (req, stream) = resolver
                            .resolve_request()
                            .await
                            .context("resolve h3 request")?;
                        let state = state.clone();
                        let remote = remote.clone();
                        tasks.spawn(async move {
                            if let Err(err) = handle_h3_request(state, remote, req, stream).await {
                                error!(error = %err, "HTTP/3 request error");
                            }
                        });
                    }
                    Ok(None) => break,
                    Err(err) => {
                        if goaway_sent {
                            break;
                        }
                        warn!(error = %err, "HTTP/3 accept ended");
                        break;
                    }
                }
            }
        }
    }

    while tasks.join_next().await.is_some() {}
    Ok(())
}

async fn handle_h3_request<T>(
    state: AppState,
    remote: String,
    req: Request<()>,
    mut stream: h3::server::RequestStream<T, Bytes>,
) -> Result<()>
where
    T: h3::quic::RecvStream + h3::quic::SendStream<Bytes>,
{
    let (parts, _) = req.into_parts();
    let max_body = state.config.max_body_bytes.max(1);

    let content_length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());

    if let Some(cl) = content_length {
        if cl > max_body {
            let response = Response::builder()
                .status(axum::http::StatusCode::PAYLOAD_TOO_LARGE)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(Body::from("Payload Too Large"))
                .context("build 413 response")?;
            return send_h3_response(&mut stream, response, None).await;
        }
    }

    let reserve = content_length.unwrap_or(0);
    let mut req_guard = match state.admission.try_begin_request(reserve) {
        Ok(g) => g,
        Err(_) => {
            let response = Response::builder()
                .status(axum::http::StatusCode::SERVICE_UNAVAILABLE)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .header(header::RETRY_AFTER, "1")
                .body(Body::from("Service Unavailable"))
                .context("build 503 response")?;
            return send_h3_response(&mut stream, response, None).await;
        }
    };

    let body_bytes = match read_h3_body_admitted(
        &mut stream,
        max_body,
        content_length.is_some(),
        &mut req_guard,
    )
    .await
    {
        Ok(bytes) => bytes,
        Err(BodyReadError::TooLarge) => {
            let response = Response::builder()
                .status(axum::http::StatusCode::PAYLOAD_TOO_LARGE)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(Body::from("Payload Too Large"))
                .context("build 413 response")?;
            return send_h3_response(&mut stream, response, None).await;
        }
        Err(BodyReadError::Overloaded) => {
            let response = Response::builder()
                .status(axum::http::StatusCode::SERVICE_UNAVAILABLE)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .header(header::RETRY_AFTER, "1")
                .body(Body::from("Service Unavailable"))
                .context("build 503 response")?;
            return send_h3_response(&mut stream, response, None).await;
        }
        Err(BodyReadError::Other(err)) => return Err(err),
    };
    req_guard.release_ingress_to(body_bytes.len());

    let HandledRequest { response, payload } = handle_request_with_admitted_body(
        state,
        remote,
        parts,
        body_bytes,
        req_guard,
        TransportInfo {
            scheme: "https",
            protocol: "HTTP/3",
        },
    )
    .await;
    // Owner-backed payload keeps egress charged through send/finish/drop.
    send_h3_response(&mut stream, response, payload).await
}

enum BodyReadError {
    TooLarge,
    Overloaded,
    Other(anyhow::Error),
}

async fn read_h3_body_admitted<T>(
    stream: &mut h3::server::RequestStream<T, Bytes>,
    max_body: usize,
    _precharged: bool,
    req_guard: &mut RequestGuard,
) -> Result<Vec<u8>, BodyReadError>
where
    T: h3::quic::RecvStream + h3::quic::SendStream<Bytes>,
{
    let mut body_bytes = Vec::new();
    loop {
        let chunk = stream
            .recv_data()
            .await
            .map_err(|err| BodyReadError::Other(err.into()))?;
        let Some(mut chunk) = chunk else {
            break;
        };
        let remaining = chunk.remaining();
        let next_len = body_bytes.len().saturating_add(remaining);
        if next_len > max_body {
            return Err(BodyReadError::TooLarge);
        }
        if next_len > req_guard.ingress_reserved() {
            let extra = next_len - req_guard.ingress_reserved();
            if req_guard.try_charge_ingress(extra).is_err() {
                return Err(BodyReadError::Overloaded);
            }
        }
        let bytes = chunk.copy_to_bytes(remaining);
        body_bytes.extend_from_slice(&bytes);
    }
    Ok(body_bytes)
}

async fn send_h3_response<T>(
    stream: &mut h3::server::RequestStream<T, Bytes>,
    response: Response<Body>,
    payload: Option<Bytes>,
) -> Result<()>
where
    T: h3::quic::RecvStream + h3::quic::SendStream<Bytes>,
{
    let (parts, body) = response.into_parts();
    // Prefer owner-backed payload so collect cannot detach egress from Bytes.
    let collected = match payload {
        Some(bytes) => {
            drop(body);
            bytes
        }
        None => body
            .collect()
            .await
            .context("collect response body")?
            .to_bytes(),
    };

    let mut h3_res = Response::from_parts(parts, ());
    h3_res.headers_mut().remove(header::CONNECTION);
    h3_res
        .headers_mut()
        .remove(HeaderName::from_static("keep-alive"));
    h3_res.headers_mut().remove(header::TRANSFER_ENCODING);
    h3_res.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&collected.len().to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );

    stream
        .send_response(h3_res)
        .await
        .context("send h3 response headers")?;
    if !collected.is_empty() {
        // Bounded chunks; slices share the owner so egress stays charged.
        const CHUNK: usize = 64 * 1024;
        let mut offset = 0;
        while offset < collected.len() {
            let end = (offset + CHUNK).min(collected.len());
            stream
                .send_data(collected.slice(offset..end))
                .await
                .context("send h3 response body")?;
            offset = end;
        }
    }
    stream.finish().await.context("finish h3 response")?;
    drop(collected);
    Ok(())
}
