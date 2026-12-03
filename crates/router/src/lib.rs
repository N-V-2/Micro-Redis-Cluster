//! Router: speaks RESP2 to clients and forwards each command to the storage
//! node that owns its key.
//!
//! The router fetches the ring from the coordinator (`CLUSTER.RING`) when it
//! starts. PING and SELECT are answered here. Single-key commands (GET, SET,
//! RPUSH, LPUSH, LRANGE, LLEN) are sent unchanged to the key's owner and its
//! reply is passed back as is, errors included. A multi-key EXISTS is split
//! by owner: each owner counts its share of the keys and the router adds the
//! counts up. Repeated keys are counted every time, as in Redis, because
//! each copy goes to the same owner.
//!
//! # Refusals and retries
//!
//! The router's ring may be out of date, and only the storage node decides
//! whether it serves a key. A node that doesn't answers `MOVED <epoch>` or
//! `TRYAGAIN <epoch>` and does not execute the command, so the router can
//! always retry a refused command safely. It refreshes its ring if the
//! refusal names a newer epoch than its own, waits a little (1 ms, doubling
//! up to 20 ms) and tries again, with no limit on attempts. Every change
//! finishes, so the retries end. Clients never see a refusal.
//!
//! If the connection to a node fails before the command was sent, the
//! command is retried the same way. If it fails after sending, a read is
//! retried too, since running it twice is harmless. A write is retried only if
//! a ring fetched after the failure no longer contains the node. A node is
//! stopped only once it has been removed, and its removal finishes only once
//! every write it executed has been answered, so a write that got no answer
//! never ran. If the node is still on the ring, the write may have run, and
//! re-running an RPUSH could duplicate its values, so the client gets an error.
//!
//! Every client connection has its own connections to the nodes, opened when
//! first needed. A client's commands are handled one at a time, so they
//! reach each node in the order the client sent them, retries included, and
//! one slow client never holds up another.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::{Client, Frame};
use mrc_common::proto::Refusal;
use mrc_common::{net, Ring};
use tokio::net::{TcpListener, TcpStream};

const FETCH_TIMEOUT: Duration = Duration::from_secs(2);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const FIRST_BACKOFF: Duration = Duration::from_millis(1);
const MAX_BACKOFF: Duration = Duration::from_millis(20);
/// How often to ask the coordinator whether a node was removed before giving
/// up on a write whose connection failed.
const REMOVAL_CHECKS: usize = 10;

/// The router's view of the cluster: a ring and the epoch it belongs to.
#[derive(Debug)]
pub struct View {
    pub epoch: u64,
    pub ring: Ring,
}

/// State shared by every client connection.
pub struct Router {
    coordinator: String,
    /// Replaced as a whole when the ring changes, so a command always routes
    /// against one consistent ring, never half of an old one and half of a
    /// new one.
    view: RwLock<Arc<View>>,
    /// The connection to the coordinator. Holding this lock is what makes a
    /// refresh single-flight.
    fetcher: tokio::sync::Mutex<Option<Client>>,
    /// How many refreshes have finished (successfully or not).
    refreshes: AtomicU64,
    /// For rate-limiting log lines about unreachable nodes and coordinator.
    complaints: AtomicU64,
}

impl Router {
    pub fn new(coordinator: impl Into<String>, view: View) -> Router {
        Router {
            coordinator: coordinator.into(),
            view: RwLock::new(Arc::new(view)),
            fetcher: tokio::sync::Mutex::new(None),
            refreshes: AtomicU64::new(0),
            complaints: AtomicU64::new(0),
        }
    }

    /// A router for the cluster `coordinator` runs, once the coordinator has
    /// answered with its ring. Retries until it does.
    pub async fn connect(coordinator: &str) -> Router {
        let mut client = None;
        let mut attempt = 0u32;
        loop {
            match fetch(&mut client, coordinator).await {
                Ok(view) => {
                    let mut router = Router::new(coordinator, view);
                    *router.fetcher.get_mut() = client;
                    return router;
                }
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

    pub fn view(&self) -> Arc<View> {
        self.view
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn epoch(&self) -> u64 {
        self.view().epoch
    }

    /// Fetch the ring from the coordinator and adopt it if it is newer.
    ///
    /// At most one fetch runs at a time. A caller that has to wait for
    /// another caller's fetch takes that result instead of fetching again,
    /// so many connections refused at once cost one round trip.
    pub async fn refresh(&self) {
        let seen = self.refreshes.load(Ordering::Acquire);
        let mut client = self.fetcher.lock().await;
        if self.refreshes.load(Ordering::Acquire) != seen {
            return;
        }
        match fetch(&mut client, &self.coordinator).await {
            Ok(view) => self.adopt(view),
            Err(e) => self.complain(format_args!(
                "can't refresh the ring from {}: {e}",
                self.coordinator
            )),
        }
        self.refreshes.fetch_add(1, Ordering::Release);
    }

    /// Is `node` off the ring, according to a fetch that starts now?
    ///
    /// Unlike [`Router::refresh`], this never takes another caller's result:
    /// that fetch may have been answered before the node's removal was
    /// published. `false` also if the coordinator doesn't answer.
    async fn was_removed(&self, node: &str) -> bool {
        let mut backoff = Backoff::new();
        for _ in 0..REMOVAL_CHECKS {
            let mut client = self.fetcher.lock().await;
            let fetched = fetch(&mut client, &self.coordinator).await;
            self.refreshes.fetch_add(1, Ordering::Release);
            match fetched {
                Ok(view) => {
                    self.adopt(view);
                    return !self.view().ring.contains(node);
                }
                Err(e) => self.complain(format_args!(
                    "can't refresh the ring from {}: {e}",
                    self.coordinator
                )),
            }
            drop(client);
            backoff.wait().await;
        }
        false
    }

    /// Replace the view, unless `view` is no newer than the current one.
    fn adopt(&self, view: View) {
        let mut current = self
            .view
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if view.epoch > current.epoch {
            eprintln!(
                "ring refreshed: epoch {} -> {} ({} node(s))",
                current.epoch,
                view.epoch,
                view.ring.len()
            );
            *current = Arc::new(view);
        }
    }

    /// Log the first problem, then one in every 1000.
    fn complain(&self, msg: std::fmt::Arguments<'_>) {
        if self
            .complaints
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(1000)
        {
            eprintln!("{msg}");
        }
    }
}

/// Ask the coordinator for the ring over `client`, connecting first if
/// needed. A failed connection is dropped so the next call opens a new one.
async fn fetch(client: &mut Option<Client>, coordinator: &str) -> io::Result<View> {
    let ask = async {
        if client.is_none() {
            *client = Some(Client::connect(coordinator).await?);
        }
        client
            .as_mut()
            .expect("just connected")
            .command(["CLUSTER.RING"])
            .await
    };
    let result = match tokio::time::timeout(FETCH_TIMEOUT, ask).await {
        Ok(Ok(reply)) => Ring::from_frame(&reply)
            .map(|(epoch, ring)| View { epoch, ring })
            .map_err(io::Error::other),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("no reply within {FETCH_TIMEOUT:?}"),
        )),
    };
    if result.is_err() {
        *client = None;
    }
    result
}

/// Serve clients on `listener` forever.
pub async fn run(listener: TcpListener, router: Arc<Router>) -> io::Result<()> {
    net::accept_loop(listener, move |socket| serve(socket, router.clone())).await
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

/// Why a node gave no reply.
#[derive(Debug)]
enum SendError {
    /// Couldn't connect, so nothing was sent.
    Connect(io::Error),
    /// The connection failed after the command was sent: it may have run.
    Lost(io::Error),
}

/// One client connection's connections to the storage nodes.
#[derive(Default)]
struct Nodes {
    clients: HashMap<String, Client>,
}

impl Nodes {
    /// Send `args` to `node` and return its reply. A failed connection is
    /// dropped, so the next command to that node opens a fresh one.
    async fn send(&mut self, node: &str, args: Vec<Bytes>) -> Result<Frame, SendError> {
        let client = match self.clients.get_mut(node) {
            Some(client) => client,
            None => {
                let client = tokio::time::timeout(CONNECT_TIMEOUT, Client::connect(node))
                    .await
                    .map_err(|_| {
                        SendError::Connect(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "connect timed out",
                        ))
                    })?
                    .map_err(SendError::Connect)?;
                self.clients.entry(node.to_string()).or_insert(client)
            }
        };
        let reply = client.command(args).await;
        if reply.is_err() {
            self.clients.remove(node);
        }
        reply.map_err(SendError::Lost)
    }
}

/// Waits between attempts: 1 ms, doubling up to 20 ms.
struct Backoff(Duration);

impl Backoff {
    fn new() -> Backoff {
        Backoff(FIRST_BACKOFF)
    }

    async fn wait(&mut self) {
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(MAX_BACKOFF);
    }
}

/// What to do after an attempt that didn't produce the client's answer.
enum Retry {
    /// Refresh the ring first: it is (or may be) out of date.
    Refresh,
    /// Just wait and try again: the node is mid-change.
    Wait,
}

/// Classify a node's reply: `Ok` is the client's answer, `Err` means retry.
fn classify(reply: Frame, router: &Router) -> Result<Frame, Retry> {
    match Refusal::parse(&reply) {
        None => Ok(reply),
        // Compare against the router's current view, not the one this
        // attempt used: another connection may have refreshed meanwhile.
        Some(r) if r.epoch() > router.epoch() => Err(Retry::Refresh),
        Some(_) => Err(Retry::Wait),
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
    let (key, read_only) = match &cmd {
        // Answered by the router itself.
        Command::Ping(None) => return Frame::Simple("PONG".into()),
        Command::Ping(Some(msg)) => return Frame::Bulk(msg.clone()),
        Command::Select(0) => return Frame::ok(),
        Command::Select(_) => return Frame::error("ERR DB index is out of range"),
        Command::Exists(keys) => return exists(keys, router, nodes).await,
        Command::Get(key) | Command::LLen(key) | Command::LRange { key, .. } => (key, true),
        Command::Set(key, _) | Command::Push { key, .. } => (key, false),
    };
    let Some(args) = args else {
        return Frame::error("ERR Protocol error: expected an array of bulk strings");
    };
    let mut backoff = Backoff::new();
    loop {
        let view = router.view();
        let Some(owner) = view.ring.owner(key) else {
            return no_nodes();
        };
        let retry = match nodes.send(owner, args.clone()).await {
            Ok(reply) => match classify(reply, router) {
                Ok(answer) => return answer,
                Err(retry) => retry,
            },
            Err(SendError::Connect(e)) => {
                router.complain(format_args!("can't connect to {owner}: {e}; retrying"));
                Retry::Refresh
            }
            Err(SendError::Lost(e)) if read_only => {
                router.complain(format_args!("lost {owner} during a read: {e}; retrying"));
                Retry::Refresh
            }
            // `was_removed` has already refreshed the ring.
            Err(SendError::Lost(_)) if router.was_removed(owner).await => Retry::Wait,
            Err(SendError::Lost(e)) => return unreachable_node(owner, &e),
        };
        if let Retry::Refresh = retry {
            router.refresh().await;
        }
        backoff.wait().await;
    }
}

/// EXISTS over several keys: each owner counts its own keys, and the counts
/// add up to the answer. If any owner refuses, the whole EXISTS is redone
/// against the (possibly refreshed) ring. It is read-only, so repeating a
/// part that already succeeded is harmless.
async fn exists(keys: &[Bytes], router: &Router, nodes: &mut Nodes) -> Frame {
    let mut backoff = Backoff::new();
    'attempt: loop {
        let view = router.view();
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
            let retry = match nodes.send(owner, args).await {
                Ok(reply) => match classify(reply, router) {
                    Ok(Frame::Integer(n)) => {
                        total += n;
                        continue;
                    }
                    Ok(Frame::Error(msg)) => return Frame::Error(msg),
                    Ok(other) => {
                        return Frame::error(format!(
                            "ERR unexpected reply to EXISTS from {owner}: {other:?}"
                        ))
                    }
                    Err(retry) => retry,
                },
                Err(SendError::Connect(e) | SendError::Lost(e)) => {
                    router.complain(format_args!("lost {owner} during EXISTS: {e}; retrying"));
                    Retry::Refresh
                }
            };
            if let Retry::Refresh = retry {
                router.refresh().await;
            }
            backoff.wait().await;
            continue 'attempt;
        }
        return Frame::Integer(total);
    }
}

fn no_nodes() -> Frame {
    Frame::error("CLUSTERDOWN the cluster has no storage nodes")
}

fn unreachable_node(node: &str, e: &io::Error) -> Frame {
    Frame::error(format!("ERR storage node {node} is unreachable: {e}"))
}

#[cfg(test)]
mod tests;
