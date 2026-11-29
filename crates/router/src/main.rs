//! Router: speaks RESP2 to clients and forwards each command to the storage
//! node that owns its key.
//!
//! At startup the router fetches the ring from the coordinator
//! (`CLUSTER.RING`). PING and SELECT are answered here. Single-key commands
//! (GET, SET, RPUSH, LPUSH, LRANGE, LLEN) are sent unchanged to the key's
//! owner and its reply is passed back as is, errors included. A multi-key
//! EXISTS is split by owner: each owner counts its share of the keys and the
//! router adds the counts up. Repeated keys are counted every time, as in
//! Redis, because each copy goes to the same owner.
//!
//! Every client connection has its own connections to the nodes, opened when
//! first needed. A client's commands therefore reach each node in the order
//! the client sent them, and one slow client never holds up another.
//!
//! TODO(migration): when a node refuses a command because this router's ring
//! is out of date, fetch the new ring and retry. Clients must never see the
//! refusal.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::{Client, Frame};
use mrc_common::{net, Ring};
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

/// The router's view of the cluster: a ring and the epoch it belongs to.
#[derive(Debug)]
struct View {
    epoch: u64,
    ring: Ring,
}

/// State shared by every client connection.
struct Router {
    /// Replaced as a whole when the ring changes, so a command always routes
    /// against one consistent ring, never half of an old one and half of a
    /// new one.
    view: RwLock<Arc<View>>,
}

impl Router {
    fn new(view: View) -> Router {
        Router {
            view: RwLock::new(Arc::new(view)),
        }
    }

    fn view(&self) -> Arc<View> {
        self.view
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    // Bind first so a busy port is reported at once. Clients that connect
    // before the ring arrives wait in the accept backlog.
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    let view = fetch_view_until_ok(&args.coordinator).await;
    eprintln!(
        "mrc-router listening on {} (coordinator {}, epoch {}, {} node(s))",
        listener.local_addr()?,
        args.coordinator,
        view.epoch,
        view.ring.len()
    );
    let router = Arc::new(Router::new(view));
    net::accept_loop(listener, move |socket| serve(socket, router.clone())).await
}

/// Ask the coordinator for the ring.
async fn fetch_view(coordinator: &str) -> io::Result<View> {
    let ask = async {
        let mut client = Client::connect(coordinator).await?;
        client.command(["CLUSTER.RING"]).await
    };
    let reply = tokio::time::timeout(Duration::from_secs(2), ask)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no reply within 2s"))??;
    let (epoch, ring) = Ring::from_frame(&reply).map_err(io::Error::other)?;
    Ok(View { epoch, ring })
}

/// [`fetch_view`], retrying until the coordinator answers.
async fn fetch_view_until_ok(coordinator: &str) -> View {
    let mut attempt = 0u32;
    loop {
        match fetch_view(coordinator).await {
            Ok(view) => return view,
            Err(e) => {
                // Say so on the first failure, then every few seconds.
                if attempt.is_multiple_of(25) {
                    eprintln!("can't get the ring from {coordinator} yet: {e}");
                }
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// Answer one client's requests, in order, until it hangs up.
async fn serve(socket: TcpStream, router: Arc<Router>) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    let mut nodes = Nodes::default();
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
        let reply = handle(request, &router, &mut nodes).await;
        conn.write_frame(&reply).await?;
    }
}

/// One client connection's connections to the storage nodes.
#[derive(Default)]
struct Nodes {
    clients: HashMap<String, Client>,
}

impl Nodes {
    /// Send `args` to `node` and return its reply.
    ///
    /// A failed connection is dropped, so the next command to that node opens
    /// a fresh one. The failed command is not retried: the node may already
    /// have run it, and running an RPUSH twice would duplicate its values.
    async fn send(&mut self, node: &str, args: Vec<Bytes>) -> io::Result<Frame> {
        let client = match self.clients.get_mut(node) {
            Some(client) => client,
            None => {
                let client = Client::connect(node).await?;
                self.clients.entry(node.to_string()).or_insert(client)
            }
        };
        let reply = client.command(args).await;
        if reply.is_err() {
            self.clients.remove(node);
        }
        reply
    }
}

/// Run one client request and return its reply.
async fn handle(request: Frame, router: &Router, nodes: &mut Nodes) -> Frame {
    // Keep the raw arguments: commands are forwarded exactly as the client
    // sent them, and `Command::parse` consumes the frame.
    let args = net::request_args(&request);
    let cmd = match Command::parse(request) {
        Ok(cmd) => cmd,
        Err(err) => return err,
    };
    let key = match &cmd {
        // Answered by the router itself.
        Command::Ping(None) => return Frame::Simple("PONG".into()),
        Command::Ping(Some(msg)) => return Frame::Bulk(msg.clone()),
        Command::Select(0) => return Frame::ok(),
        Command::Select(_) => return Frame::error("ERR DB index is out of range"),
        Command::Exists(keys) => return exists(keys, &router.view(), nodes).await,
        Command::Get(key) | Command::Set(key, _) | Command::LLen(key) => key,
        Command::Push { key, .. } | Command::LRange { key, .. } => key,
    };
    let Some(args) = args else {
        return Frame::error("ERR Protocol error: expected an array of bulk strings");
    };
    let view = router.view();
    let Some(owner) = view.ring.owner(key) else {
        return no_nodes();
    };
    match nodes.send(owner, args).await {
        Ok(reply) => reply,
        Err(e) => unreachable_node(owner, &e),
    }
}

/// EXISTS over several keys: each owner counts its own keys, and the counts
/// add up to the answer.
async fn exists(keys: &[Bytes], view: &View, nodes: &mut Nodes) -> Frame {
    let mut by_owner: BTreeMap<&str, Vec<Bytes>> = BTreeMap::new();
    for key in keys {
        let Some(owner) = view.ring.owner(key) else {
            return no_nodes();
        };
        by_owner.entry(owner).or_default().push(key.clone());
    }
    let mut total = 0;
    for (owner, keys) in by_owner {
        let mut args = Vec::with_capacity(keys.len() + 1);
        args.push(Bytes::from_static(b"EXISTS"));
        args.extend(keys);
        match nodes.send(owner, args).await {
            Ok(Frame::Integer(n)) => total += n,
            Ok(Frame::Error(msg)) => return Frame::Error(msg),
            Ok(other) => {
                return Frame::error(format!(
                    "ERR unexpected reply to EXISTS from {owner}: {other:?}"
                ))
            }
            Err(e) => return unreachable_node(owner, &e),
        }
    }
    Frame::Integer(total)
}

fn no_nodes() -> Frame {
    Frame::error("CLUSTERDOWN the cluster has no storage nodes")
}

fn unreachable_node(node: &str, e: &io::Error) -> Frame {
    Frame::error(format!("ERR storage node {node} is unreachable: {e}"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// A router with a fixed ring, as one client connection sees it.
    struct Session {
        router: Router,
        nodes: Nodes,
    }

    impl Session {
        fn new(nodes: &[String]) -> Session {
            Session {
                router: Router::new(View {
                    epoch: 1,
                    ring: Ring::with_nodes(50, nodes.iter().cloned()),
                }),
                nodes: Nodes::default(),
            }
        }

        fn ring(&self) -> Ring {
            self.router.view().ring.clone()
        }

        async fn run(&mut self, args: &[&str]) -> Frame {
            let request = Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect());
            handle(request, &self.router, &mut self.nodes).await
        }
    }

    /// Start `n` reference micro-redis servers on free ports.
    async fn start_nodes(n: usize) -> Vec<String> {
        let mut addrs = Vec::new();
        for _ in 0..n {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap().to_string());
            tokio::spawn(micro_redis::server::run(listener, micro_redis::Db::new()));
        }
        addrs
    }

    /// Ask one node directly, bypassing the router.
    async fn ask(node: &str, args: &[&str]) -> Frame {
        let mut client = Client::connect(node).await.unwrap();
        client
            .command(args.iter().map(|a| Bytes::from(a.to_string())))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn answers_ping_and_select_itself() {
        // No nodes at all: these must not need one.
        let mut s = Session::new(&[]);
        assert_eq!(s.run(&["PING"]).await, Frame::Simple("PONG".into()));
        assert_eq!(s.run(&["ping", "hi"]).await, Frame::bulk("hi"));
        assert_eq!(s.run(&["SELECT", "0"]).await, Frame::ok());
        assert!(matches!(s.run(&["SELECT", "1"]).await, Frame::Error(_)));
        assert!(matches!(s.run(&["GET", "k"]).await, Frame::Error(_)));
    }

    #[tokio::test]
    async fn each_key_lives_only_on_its_owner() {
        let addrs = start_nodes(3).await;
        let mut s = Session::new(&addrs);
        let ring = s.ring();

        let keys: Vec<String> = (0..60).map(|i| format!("key:{i}")).collect();
        for key in &keys {
            assert_eq!(s.run(&["SET", key, "v"]).await, Frame::ok());
        }
        let mut used = HashSet::new();
        for key in &keys {
            let owner = ring.owner(key.as_bytes()).unwrap();
            used.insert(owner.to_string());
            for node in &addrs {
                let expected = Frame::Integer((node == owner) as i64);
                assert_eq!(
                    ask(node, &["EXISTS", key]).await,
                    expected,
                    "{key} on {node}"
                );
            }
            assert_eq!(s.run(&["GET", key]).await, Frame::bulk("v"));
        }
        assert_eq!(used.len(), 3, "60 keys should land on all three nodes");
    }

    #[tokio::test]
    async fn lists_and_errors_pass_through() {
        let addrs = start_nodes(2).await;
        let mut s = Session::new(&addrs);
        assert_eq!(s.run(&["RPUSH", "l", "b", "c"]).await, Frame::Integer(2));
        assert_eq!(s.run(&["LPUSH", "l", "a"]).await, Frame::Integer(3));
        assert_eq!(s.run(&["LLEN", "l"]).await, Frame::Integer(3));
        assert_eq!(
            s.run(&["LRANGE", "l", "0", "-1"]).await,
            Frame::Array(vec![Frame::bulk("a"), Frame::bulk("b"), Frame::bulk("c")])
        );
        // The node's WRONGTYPE comes back unchanged.
        let reply = s.run(&["GET", "l"]).await;
        assert!(
            matches!(&reply, Frame::Error(m) if m.starts_with("WRONGTYPE")),
            "{reply:?}"
        );
        // Arity errors are caught before anything is forwarded.
        assert!(matches!(s.run(&["GET"]).await, Frame::Error(_)));
    }

    #[tokio::test]
    async fn exists_adds_up_across_owners() {
        let addrs = start_nodes(3).await;
        let mut s = Session::new(&addrs);
        let ring = s.ring();

        let keys: Vec<String> = (0..30).map(|i| format!("e:{i}")).collect();
        let owners: HashSet<_> = keys
            .iter()
            .map(|k| ring.owner(k.as_bytes()).unwrap())
            .collect();
        assert!(owners.len() >= 2, "the keys should span several owners");

        for key in keys.iter().step_by(2) {
            s.run(&["SET", key, "1"]).await;
        }
        let mut args = vec!["EXISTS"];
        args.extend(keys.iter().map(String::as_str));
        assert_eq!(s.run(&args).await, Frame::Integer(15));

        // A repeated key counts every time.
        assert_eq!(
            s.run(&["EXISTS", "e:0", "e:0", "e:1"]).await,
            Frame::Integer(2)
        );
    }

    #[tokio::test]
    async fn an_unreachable_node_is_an_error_not_a_hang() {
        // Bind and drop, so nothing listens on the port.
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let mut s = Session::new(&[addr.to_string()]);
        let reply = s.run(&["GET", "k"]).await;
        assert!(
            matches!(&reply, Frame::Error(m) if m.contains("unreachable")),
            "{reply:?}"
        );
    }
}
