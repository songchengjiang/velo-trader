// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use clap::Parser;
use std::{io, net::SocketAddr, path::PathBuf};
use velo_cloud_gateway::{config::GatewayConfig, server::GatewayServer};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    listen: Option<SocketAddr>,
    #[arg(long)]
    metrics_bind: Option<SocketAddr>,
    /// Check the schema and policies without opening listeners or reading TLS keys.
    #[arg(long)]
    validate_config: bool,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let mut config: GatewayConfig =
        serde_json::from_slice(&std::fs::read(args.config)?).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid gateway config at line {}, column {}",
                    e.line(),
                    e.column()
                ),
            )
        })?;
    if let Some(addr) = args.listen {
        config.listen_addr = addr;
    }
    if let Some(addr) = args.metrics_bind {
        config.metrics_addr = Some(addr);
    }
    config.validate()?;
    if args.validate_config {
        return Ok(());
    }
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let server = GatewayServer::bind(config).await?;
    server
        .serve_until(async {
            #[cfg(unix)]
            tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}
