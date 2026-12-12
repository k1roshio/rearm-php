mod admission;
mod compress;
mod config;
mod donor;
mod handler;
mod http1;
mod http3;
mod multipart;
mod pool;
mod protocol_io;
mod static_files;
mod worker;

use crate::admission::Admission;
use crate::config::Config;
use crate::handler::AppState;
use crate::pool::PoolSet;
use anyhow::Result;
use clap::Parser;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::parse();
    info!(
        listen = %config.listen,
        http3 = config.http3,
        http3_listen = %config.http3_listen,
        workers_min = config.workers_min(),
        workers_max = config.workers_max_effective(),
        long_pool = config.long_pool_enabled(),
        fork_scale = config.fork_scale,
        "starting rearm-server"
    );

    let admission = Admission::new(
        config.max_inflight,
        config.max_inflight_bytes,
        config.max_connections,
    );

    // Fail-fast HTTP bind before PHP workers so a dead port does not leave orphans.
    let http1_listener = http1::bind(config.listen).await?;

    let pools = PoolSet::start(&config).await?;
    let state = AppState {
        pools: pools.clone(),
        config: Arc::new(config.clone()),
        admission: admission.clone(),
    };

    let http3 = http3::maybe_serve(
        config.http3,
        config.http3_listen,
        config.cert.as_deref(),
        config.key.as_deref(),
        state.clone(),
    )
    .await?;

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve_state = state.clone();
    let mut http1_handle = tokio::spawn(async move {
        if let Err(err) = http1::serve_listener_graceful(http1_listener, serve_state, shutdown_rx)
            .await
        {
            error!(error = %err, "HTTP/1.1 server exited");
        }
    });

    shutdown_signal().await;
    info!("received shutdown signal");

    // stop accept / admission → drain listeners → workers → force.
    admission.begin_shutdown();
    let _ = shutdown_tx.send(());
    if let Some(ref h3) = http3 {
        h3.shutdown();
    }

    let drain = Duration::from_secs(config.shutdown_drain_secs.max(1));
    match tokio::time::timeout(drain, &mut http1_handle).await {
        Ok(Ok(())) => info!("HTTP/1.1 drained"),
        Ok(Err(err)) => warn!(error = %err, "HTTP/1.1 task join failed"),
        Err(_) => {
            warn!("HTTP/1.1 drain timed out after {drain:?}; aborting");
            http1_handle.abort();
        }
    }

    if let Some(mut h3) = http3 {
        match tokio::time::timeout(drain, &mut h3.handle).await {
            Ok(Ok(())) => info!("HTTP/3 drained"),
            Ok(Err(err)) => warn!(error = %err, "HTTP/3 task join failed"),
            Err(_) => {
                warn!("HTTP/3 drain timed out after {drain:?}; aborting");
                h3.handle.abort();
            }
        }
    }

    pools.shutdown().await;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            error!(error = %err, "failed to install Ctrl+C handler");
            // Fall through to pending so we do not exit the process.
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(err) => {
                error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
