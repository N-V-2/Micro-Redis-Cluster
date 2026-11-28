//! `cluster-ctl`: the operator's CLI.
//!
//! Each subcommand is one request to the coordinator. `add-node` and
//! `remove-node` return (with exit status 0) only once the change has
//! finished, which is what `mrc-check --ctl` relies on.

use std::process::ExitCode;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use micro_redis::{Client, Frame};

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
    let request: Vec<String> = match cli.cmd {
        Cmd::AddNode { addr } => vec!["CLUSTER.ADDNODE".into(), addr],
        Cmd::RemoveNode { addr } => vec!["CLUSTER.REMOVENODE".into(), addr],
        Cmd::Status => vec!["CLUSTER.STATUS".into()],
    };
    let mut client = Client::connect(cli.coordinator.as_str())
        .await
        .with_context(|| format!("can't reach the coordinator at {}", cli.coordinator))?;
    let reply = client
        .command(request)
        .await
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
