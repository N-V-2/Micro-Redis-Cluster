//! `mrc-node`: a storage node. See the library docs for what it does.

use std::io;
use std::sync::Arc;

use clap::Parser;
use mrc_node::Node;
use tokio::net::TcpListener;

/// A Micro-Redis Cluster storage node.
#[derive(Parser)]
#[command(name = "mrc-node", version)]
struct Args {
    /// Port to listen on.
    #[arg(short, long, default_value_t = 7001)]
    port: u16,

    /// Address to bind to. Use 0.0.0.0 to accept connections from other machines.
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: String,

    /// This node's address exactly as the coordinator knows it (the address
    /// given to `--node` or `cluster-ctl add-node`). The node decides which
    /// keys it owns by finding this address on the ring. Defaults to
    /// BIND:PORT, which is wrong if BIND is 0.0.0.0.
    #[arg(long, value_name = "HOST:PORT")]
    advertise: Option<String>,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    let me = args
        .advertise
        .unwrap_or_else(|| format!("{}:{}", args.bind, args.port));
    eprintln!("mrc-node listening on {} as {me}", listener.local_addr()?);
    mrc_node::run(listener, Arc::new(Node::new(me))).await
}
