//! `mrc-coordinator`: holds the ring and runs membership changes. See the
//! library docs for the protocol.

use std::io;
use std::process::ExitCode;

use clap::Parser;
use mrc_coordinator::Coordinator;
use tokio::net::TcpListener;

/// The Micro-Redis Cluster coordinator.
#[derive(Parser)]
#[command(name = "mrc-coordinator", version)]
struct Args {
    /// Port to listen on.
    #[arg(short, long, default_value_t = 7000)]
    port: u16,

    /// Address to bind to. Use 0.0.0.0 to accept connections from other machines.
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: String,

    /// A storage node that is in the cluster from the start. Repeat for each
    /// one. Each must be running and empty.
    #[arg(long = "node", value_name = "HOST:PORT")]
    nodes: Vec<String>,

    /// Virtual nodes per storage node.
    #[arg(long, default_value_t = 100)]
    vnodes: usize,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mrc-coordinator: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> io::Result<()> {
    // Bind first so a busy port is reported at once. Routers and cluster-ctl
    // that connect during the bootstrap wait in the accept backlog, so none
    // of them ever sees epoch 0.
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    let coordinator = Coordinator::new(args.vnodes);
    let joined = coordinator
        .bootstrap(args.nodes)
        .await
        .map_err(|e| io::Error::other(format!("can't bring in the initial nodes: {e}")))?;
    let (epoch, ring) = coordinator.ring();
    eprintln!(
        "mrc-coordinator listening on {} at epoch {epoch} with {} node(s), {} vnodes each ({joined})",
        listener.local_addr()?,
        ring.len(),
        ring.vnodes()
    );
    mrc_coordinator::run(listener, coordinator).await
}
