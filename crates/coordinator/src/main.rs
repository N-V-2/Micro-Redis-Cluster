//! Coordinator: keeps the authoritative ring and runs membership changes,
//! one at a time.
//!
//! It speaks RESP2. These are the commands so far (what `cluster-ctl`,
//! routers and nodes send it):
//!
//! | Command                     | Reply                                         |
//! |-----------------------------|-----------------------------------------------|
//! | `PING`                      | `PONG`                                        |
//! | `CLUSTER.RING`              | `[epoch, vnodes, node, node, ...]`            |
//! | `CLUSTER.STATUS`            | a human-readable report, as a bulk string     |
//! | `CLUSTER.ADDNODE <addr>`    | `OK` once the change has finished (TODO)      |
//! | `CLUSTER.REMOVENODE <addr>` | `OK` once the change has finished (TODO)      |

use std::fmt::Write as _;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use clap::Parser;
use micro_redis::connection::Connection;
use micro_redis::{Client, Frame};
use mrc_common::{net, Ring};
use tokio::net::{TcpListener, TcpStream};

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

    /// A storage node that is in the cluster from the start. Repeat for each one.
    #[arg(long = "node", value_name = "HOST:PORT")]
    nodes: Vec<String>,

    /// Virtual nodes per storage node.
    #[arg(long, default_value_t = 100)]
    vnodes: usize,
}

/// Everything the coordinator knows.
struct State {
    /// Bumped every time the ring changes.
    epoch: u64,
    ring: Ring,
    // TODO(migration): the change in progress, if any, and how far along it is.
}

type Shared = Arc<Mutex<State>>;

fn lock(state: &Shared) -> MutexGuard<'_, State> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let ring = Ring::with_nodes(args.vnodes, args.nodes);
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    eprintln!(
        "mrc-coordinator listening on {} with {} node(s), {} vnodes each",
        listener.local_addr()?,
        ring.len(),
        ring.vnodes()
    );
    let state: Shared = Arc::new(Mutex::new(State { epoch: 1, ring }));
    net::accept_loop(listener, move |socket| serve(socket, state.clone())).await
}

/// Answer one connection's requests, in order, until it hangs up.
async fn serve(socket: TcpStream, state: Shared) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    while let Some(request) = conn.read_request().await? {
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = handle(request, &state).await;
        conn.write_frame(&reply).await?;
    }
    Ok(())
}

async fn handle(request: Frame, state: &Shared) -> Frame {
    let Some(args) = net::request_args(&request) else {
        return Frame::error("ERR Protocol error: expected an array of bulk strings");
    };
    let name = net::command_name(&request).unwrap_or_default();
    match (name.as_str(), args.len()) {
        ("PING", 1) => Frame::Simple("PONG".into()),
        ("CLUSTER.RING", 1) => ring_reply(state),
        ("CLUSTER.STATUS", 1) => Frame::bulk(status(state).await),
        // TODO(migration): run the change, one at a time, and reply only once
        // every key is where it now belongs.
        ("CLUSTER.ADDNODE" | "CLUSTER.REMOVENODE", 2) => {
            Frame::error("ERR membership changes are not implemented yet")
        }
        _ => Frame::error(format!(
            "ERR unknown command or wrong number of arguments for '{name}'"
        )),
    }
}

/// `[epoch, vnodes, node, node, ...]`. That's enough to rebuild the ring,
/// since the ring depends only on the vnode count and the set of nodes.
fn ring_reply(state: &Shared) -> Frame {
    let st = lock(state);
    let mut items = vec![
        Frame::Integer(st.epoch as i64),
        Frame::Integer(st.ring.vnodes() as i64),
    ];
    items.extend(st.ring.nodes().map(|node| Frame::bulk(node.to_string())));
    Frame::Array(items)
}

/// The report `cluster-ctl status` prints.
async fn status(state: &Shared) -> String {
    // Copy what we need and let go of the lock before talking to the nodes.
    let (epoch, vnodes, nodes) = {
        let st = lock(state);
        let nodes: Vec<String> = st.ring.nodes().map(String::from).collect();
        (st.epoch, st.ring.vnodes(), nodes)
    };
    let mut out = String::new();
    let _ = writeln!(out, "epoch: {epoch}");
    let _ = writeln!(out, "vnodes per node: {vnodes}");
    let _ = writeln!(out, "storage nodes: {}", nodes.len());
    let mut total = 0;
    for node in &nodes {
        match key_count(node).await {
            Ok(n) => {
                total += n;
                let _ = writeln!(out, "  {node}  {n} keys");
            }
            Err(e) => {
                let _ = writeln!(out, "  {node}  unreachable: {e}");
            }
        }
    }
    let _ = writeln!(out, "total keys: {total}");
    let _ = writeln!(out, "change in progress: none");
    out
}

/// Ask a storage node how many keys it holds.
async fn key_count(node: &str) -> io::Result<i64> {
    let ask = async {
        let mut client = Client::connect(node).await?;
        client.command(["NODE.KEYCOUNT"]).await
    };
    match tokio::time::timeout(Duration::from_secs(2), ask).await {
        Ok(Ok(Frame::Integer(n))) => Ok(n),
        Ok(Ok(other)) => Err(io::Error::other(format!("unexpected reply {other:?}"))),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "no reply within 2s",
        )),
    }
}
