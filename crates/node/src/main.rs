//! Storage node: the reference Micro-Redis, plus internal commands.
//!
//! Every request goes through [`handle`]. Internal commands (named `NODE.*`)
//! are answered here. Everything else is parsed and run by micro-redis, after
//! an ownership check.

use std::io;

use bytes::Bytes;
use clap::Parser;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::{Db, Frame};
use mrc_common::net;
use tokio::net::{TcpListener, TcpStream};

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
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    eprintln!("mrc-node listening on {}", listener.local_addr()?);
    let db = Db::new();
    net::accept_loop(listener, move |socket| serve(socket, db.clone())).await
}

/// Answer one connection's requests, in order, until it hangs up.
async fn serve(socket: TcpStream, db: Db) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    loop {
        let request = match conn.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                // Like Redis: report the protocol error, then hang up.
                conn.write_frame(&Frame::error(format!("ERR Protocol error: {e}")))
                    .await?;
                conn.flush().await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        // An empty inline line is ignored, as in Redis.
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = handle(request, &db);
        conn.write_frame(&reply).await?;
    }
}

/// Run one request and return its reply.
fn handle(request: Frame, db: &Db) -> Frame {
    if let Some(reply) = internal(&request, db) {
        return reply;
    }
    match Command::parse(request) {
        Ok(cmd) => match refuse_if_not_owner(&cmd) {
            Some(refusal) => refusal,
            None => cmd.execute(db),
        },
        Err(err) => err,
    }
}

/// Internal commands, for the coordinator, routers and other nodes.
/// Returns `None` if `request` isn't one.
fn internal(request: &Frame, db: &Db) -> Option<Frame> {
    let name = net::command_name(request)?;
    match name.as_str() {
        // How many keys this node holds, for `cluster-ctl status`.
        "NODE.KEYCOUNT" => Some(Frame::Integer(db.with_data(|data| data.len() as i64))),
        // TODO(migration): the commands your protocol needs, for example
        //   NODE.RING <epoch> <vnodes> <node>...   learn a new ring
        //   NODE.EXPORT <node> ...                 hand over keys that now belong elsewhere
        //   NODE.IMPORT <key> <value> ...          receive a moved key
        _ => None,
    }
}

/// TODO(ownership): refuse commands for keys this node doesn't own under its
/// current epoch, so a router with an old view of the ring has to catch up
/// and retry instead of reading or writing in the wrong place. Return the
/// refusal (for example `Frame::error("MOVED <epoch>")`), or `None` to run
/// the command.
fn refuse_if_not_owner(cmd: &Command) -> Option<Frame> {
    let _keys = keys_of(cmd);
    None
}

/// The keys a command touches.
fn keys_of(cmd: &Command) -> &[Bytes] {
    match cmd {
        Command::Get(key) | Command::Set(key, _) | Command::LLen(key) => std::slice::from_ref(key),
        Command::Push { key, .. } | Command::LRange { key, .. } => std::slice::from_ref(key),
        Command::Exists(keys) => keys,
        Command::Ping(_) | Command::Select(_) => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(args: &[&str]) -> Frame {
        Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect())
    }

    #[test]
    fn plain_commands_still_work() {
        let db = Db::new();
        assert_eq!(handle(req(&["SET", "k", "v"]), &db), Frame::ok());
        assert_eq!(handle(req(&["GET", "k"]), &db), Frame::bulk("v"));
        assert_eq!(
            handle(req(&["RPUSH", "l", "a", "b"]), &db),
            Frame::Integer(2)
        );
        assert_eq!(handle(req(&["LLEN", "l"]), &db), Frame::Integer(2));
    }

    #[test]
    fn keycount_counts_every_kind_of_key() {
        let db = Db::new();
        assert_eq!(handle(req(&["node.keycount"]), &db), Frame::Integer(0));
        handle(req(&["SET", "a", "1"]), &db);
        handle(req(&["RPUSH", "b", "x"]), &db);
        assert_eq!(handle(req(&["NODE.KEYCOUNT"]), &db), Frame::Integer(2));
    }

    #[test]
    fn keys_of_commands() {
        let parse = |args: &[&str]| Command::parse(req(args)).unwrap();
        assert_eq!(keys_of(&parse(&["GET", "k"])), [Bytes::from("k")]);
        assert_eq!(keys_of(&parse(&["EXISTS", "a", "b"])).len(), 2);
        assert!(keys_of(&parse(&["PING"])).is_empty());
    }
}
