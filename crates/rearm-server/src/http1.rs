use crate::admission::{Admission, ClientAddr, ConnectionGuard};
use crate::handler::{axum_entry, AppState};
use anyhow::Result;
use axum::extract::connect_info::Connected;
use axum::routing::any;
use axum::serve::{IncomingStream, Listener};
use axum::Router;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tracing::{info, warn};

/// Build the shared Axum router used by HTTP/1.1 (and mirrored by HTTP/3 logic).
pub fn router(state: AppState) -> Router {
    Router::new().fallback(any(axum_entry)).with_state(state)
}

/// Bind the HTTP/1.1 listener (fail-fast if the port is unavailable).
pub async fn bind(listen: SocketAddr) -> Result<TcpListener> {
    let listener = TcpListener::bind(listen).await?;
    info!(%listen, "HTTP/1.1 listening");
    Ok(listener)
}

/// TCP stream that holds a connection admission permit until the socket drops.
pub struct AdmittedTcpStream {
    inner: TcpStream,
    _guard: ConnectionGuard,
}

impl AsyncRead for AdmittedTcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for AdmittedTcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Accept-level connection limiter: acquires a ConnectionGuard before serving.
pub struct AdmittedTcpListener {
    listener: TcpListener,
    admission: Arc<Admission>,
}

impl AdmittedTcpListener {
    pub fn new(listener: TcpListener, admission: Arc<Admission>) -> Self {
        Self {
            listener,
            admission,
        }
    }
}

impl Listener for AdmittedTcpListener {
    type Io = AdmittedTcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, addr) = match self.listener.accept().await {
                Ok(tup) => tup,
                Err(err) => {
                    warn!(error = %err, "TCP accept error");
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    continue;
                }
            };
            match self.admission.try_acquire_connection() {
                Ok(guard) => {
                    return (
                        AdmittedTcpStream {
                            inner: stream,
                            _guard: guard,
                        },
                        addr,
                    );
                }
                Err(_) => {
                    // Refuse over-limit / shutting-down connections immediately.
                    drop(stream);
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

impl Connected<IncomingStream<'_, AdmittedTcpListener>> for ClientAddr {
    fn connect_info(stream: IncomingStream<'_, AdmittedTcpListener>) -> Self {
        ClientAddr(*stream.remote_addr())
    }
}

/// Serve HTTP/1.1 until `shutdown` fires, then drain in-flight requests.
pub async fn serve_listener_graceful(
    listener: TcpListener,
    state: AppState,
    shutdown: oneshot::Receiver<()>,
) -> Result<()> {
    let admission = state.admission.clone();
    let app = router(state);
    let limited = AdmittedTcpListener::new(listener, admission);
    axum::serve(
        limited,
        app.into_make_service_with_connect_info::<ClientAddr>(),
    )
    .with_graceful_shutdown(async {
        let _ = shutdown.await;
        info!("HTTP/1.1 graceful shutdown started");
    })
    .await?;
    Ok(())
}

/// Bind then serve HTTP/1.1 on `listen`.
#[allow(dead_code)]
pub async fn serve(listen: SocketAddr, state: AppState) -> Result<()> {
    let listener = bind(listen).await?;
    let (tx, rx) = oneshot::channel();
    let _ = tx; // never shuts down in this helper
    serve_listener_graceful(listener, state, rx).await
}
