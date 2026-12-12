use crate::handler::{axum_entry, AppState};
use anyhow::Result;
use axum::routing::any;
use axum::Router;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tracing::info;

/// Build the shared Axum router used by HTTP/1.1 (and mirrored by HTTP/3 logic).
pub fn router(state: AppState) -> Router {
    Router::new()
        .fallback(any(axum_entry))
        .with_state(state)
}

/// Bind the HTTP/1.1 listener (fail-fast if the port is unavailable).
pub async fn bind(listen: SocketAddr) -> Result<TcpListener> {
    let listener = TcpListener::bind(listen).await?;
    info!(%listen, "HTTP/1.1 listening");
    Ok(listener)
}

/// Serve HTTP/1.1 on an already-bound listener.
pub async fn serve_listener(listener: TcpListener, state: AppState) -> Result<()> {
    let app = router(state);
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}

/// Serve HTTP/1.1 until `shutdown` fires, then drain in-flight requests.
pub async fn serve_listener_graceful(
    listener: TcpListener,
    state: AppState,
    shutdown: oneshot::Receiver<()>,
) -> Result<()> {
    let app = router(state);
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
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
    serve_listener(listener, state).await
}
