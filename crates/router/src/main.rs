//! Router: speaks RESP2 to clients and forwards each command to the storage
//! node that owns its key.
//!
//! So far it answers PING and SELECT itself and turns everything else away.
//!
//! TODO(static cluster): get the ring from the coordinator (`CLUSTER.RING`),
//! forward GET, SET, RPUSH, LPUSH, LRANGE and LLEN to the key's owner, and
//! send each key of a multi-key EXISTS to its owner and add up the answers.
//!
//! TODO(migration): when a node refuses a command because this router's ring
//! is out of date, fetch the new ring and retry. Clients must never see the
//! refusal.

use std::io;

use clap::Parser;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::Frame;
use mrc_common::net;
use tokio::net::{TcpListener, TcpStream};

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
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    eprintln!(
        "mrc-router listening on {} (coordinator {})",
        listener.local_addr()?,
        args.coordinator
    );
    net::accept_loop(listener, serve).await
}

/// Answer one client's requests, in order, until it hangs up.
async fn serve(socket: TcpStream) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    loop {
        let request = match conn.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                conn.write_frame(&Frame::error(format!("ERR Protocol error: {e}")))
                    .await?;
                conn.flush().await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = handle(request);
        conn.write_frame(&reply).await?;
    }
}

/// Run one client request and return its reply.
fn handle(request: Frame) -> Frame {
    match Command::parse(request) {
        // Answered by the router itself.
        Ok(Command::Ping(None)) => Frame::Simple("PONG".into()),
        Ok(Command::Ping(Some(msg))) => Frame::Bulk(msg),
        Ok(Command::Select(0)) => Frame::ok(),
        Ok(Command::Select(_)) => Frame::error("ERR DB index is out of range"),
        // Everything else belongs to the node that owns the key.
        Ok(_) => Frame::error("ERR routing is not implemented yet"),
        Err(err) => err,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(args: &[&str]) -> Frame {
        Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect())
    }

    #[test]
    fn answers_ping_and_select_itself() {
        assert_eq!(handle(req(&["PING"])), Frame::Simple("PONG".into()));
        assert_eq!(handle(req(&["ping", "hi"])), Frame::bulk("hi"));
        assert_eq!(handle(req(&["SELECT", "0"])), Frame::ok());
        assert!(matches!(handle(req(&["SELECT", "1"])), Frame::Error(_)));
    }
}
