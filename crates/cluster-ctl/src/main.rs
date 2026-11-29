//! `cluster-ctl`: the operator's CLI.
//!
//! Each subcommand is one request to the coordinator. `add-node` and
//! `remove-node` return (with exit status 0) only once the change has
//! finished, which is what `mrc-check --ctl` relies on.
//!
//! Connecting is bounded by a timeout, so a wrong address (or another program
//! that accepts the connection and never answers, like macOS AirPlay on port
//! 7000) fails fast instead of hanging. `status` also bounds its wait for the
//! reply. `add-node` and `remove-node` don't: they wait as long as the change
//! takes.

use std::process::ExitCode;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use micro_redis::{Client, Frame};
use tokio::time::timeout;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// The coordinator asks every node for its key count, giving each a few
/// seconds, so leave room for a slow node or two.
const STATUS_TIMEOUT: Duration = Duration::from_secs(30);

/// Control a Micro-Redis Cluster.
#[derive(Parser)]
#[command(name = "cluster-ctl", version)]
struct Cli {
    /// The coordinator's address.
    #[arg(long, value_name = "HOST:PORT", default_value = "127.0.0.1:7000")]
    coordinator: String,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Add a running, empty storage node. Returns once its keys have moved onto it.
    AddNode {
        #[arg(value_name = "HOST:PORT")]
        addr: String,
    },
    /// Drain a storage node and remove it. Returns once it can be shut down safely.
    RemoveNode {
        #[arg(value_name = "HOST:PORT")]
        addr: String,
    },
    /// Show the epoch, the storage nodes and their key counts, and any change underway.
    Status,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cluster-ctl: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    let (request, reply_timeout): (Vec<String>, Option<Duration>) = match cli.cmd {
        Cmd::AddNode { addr } => (vec!["CLUSTER.ADDNODE".into(), addr], None),
        Cmd::RemoveNode { addr } => (vec!["CLUSTER.REMOVENODE".into(), addr], None),
        Cmd::Status => (vec!["CLUSTER.STATUS".into()], Some(STATUS_TIMEOUT)),
    };
    let coordinator = cli.coordinator.as_str();
    let mut client = timeout(CONNECT_TIMEOUT, Client::connect(coordinator))
        .await
        .map_err(|_| anyhow::anyhow!("timed out connecting to the coordinator at {coordinator}"))?
        .with_context(|| format!("can't reach the coordinator at {coordinator}"))?;
    let sent = client.command(request);
    let reply = match reply_timeout {
        Some(limit) => timeout(limit, sent).await.map_err(|_| {
            anyhow::anyhow!(
                "no reply from {coordinator} within {}s. Is a coordinator listening there?",
                limit.as_secs()
            )
        })?,
        None => sent.await,
    }
    .context("lost the connection to the coordinator")?;
    match reply {
        Frame::Error(msg) => bail!("{msg}"),
        Frame::Bulk(text) => print!("{}", String::from_utf8_lossy(&text)),
        Frame::Simple(s) => println!("{s}"),
        Frame::Integer(n) => println!("{n}"),
        other => println!("{other:?}"),
    }
    Ok(())
}
