//! `mrc-router`: the client-facing router. See the library docs for how it
//! routes and retries.

use std::io;
use std::sync::Arc;

use clap::Parser;
use mrc_router::Router;
use tokio::net::TcpListener;

/// A Micro-Redis Cluster router.
#[derive(Parser)]
#[command(name = "mrc-router", version)]
struct Args {
    /// Port to listen on for clients.
    #[arg(short, long, default_value_t = 6379)]
    port: u16,

    /// Address to bind to. Use 0.0.0.0 to accept connections from other machines.
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: String,

    /// The coordinator, to learn the ring from.
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    // Bind first so a busy port is reported at once. Clients that connect
    // before the ring arrives wait in the accept backlog.
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    let router = Router::connect(&args.coordinator).await;
    let view = router.view();
    eprintln!(
        "mrc-router listening on {} (coordinator {}, epoch {}, {} node(s))",
        listener.local_addr()?,
        args.coordinator,
        view.epoch,
        view.ring.len()
    );
    mrc_router::run(listener, Arc::new(router)).await
}
