//! Helpers for running whole clusters inside one test process: storage
//! nodes, a coordinator and routers, each on an ephemeral port.
//!
//! [`ManualCoordinator`] stands in for the real coordinator when a test needs
//! to stop between the steps of a change (after `PREPARE`, before `COMMIT`,
//! ...) and look at what clients see.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use micro_redis::connection::Connection;
use micro_redis::db::Value;
use micro_redis::{Client, Frame};
use mrc_common::proto::{self, Entry};
use mrc_common::Ring;
use mrc_coordinator::Coordinator;
use mrc_node::Node;
use mrc_router::Router;
use tokio::net::{TcpListener, TcpStream};

pub const VNODES: usize = 32;

/// Start a fresh storage node on a free port.
pub async fn start_node() -> Arc<Node> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node::new(listener.local_addr().unwrap().to_string()));
    tokio::spawn(mrc_node::run(listener, node.clone()));
    node
}

/// A storage node on its own runtime, so a test can shut it down the way
/// killing the process does: every socket closes at once.
pub struct StoppableNode {
    pub node: Arc<Node>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl StoppableNode {
    pub async fn start() -> StoppableNode {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let node = runtime.spawn(start_node()).await.unwrap();
        StoppableNode {
            node,
            runtime: Some(runtime),
        }
    }

    /// Stop the node and wait until its port refuses connections.
    pub async fn stop(&mut self) {
        // Dropping a runtime blocks, which isn't allowed in async code.
        self.runtime.take().unwrap().shutdown_background();
        while TcpStream::connect(self.node.addr()).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

impl Drop for StoppableNode {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A coordinator and its nodes.
pub struct Cluster {
    pub coordinator: Arc<Coordinator>,
    pub addr: String,
    pub nodes: Vec<Arc<Node>>,
}

impl Cluster {
    /// `n` nodes, brought in at epoch 1.
    pub async fn start(n: usize) -> Cluster {
        let mut nodes = vec![];
        for _ in 0..n {
            nodes.push(start_node().await);
        }
        let coordinator = Coordinator::new(VNODES);
        coordinator
            .bootstrap(nodes.iter().map(|n| n.addr().to_string()).collect())
            .await
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(mrc_coordinator::run(listener, coordinator.clone()));
        Cluster {
            coordinator,
            addr,
            nodes,
        }
    }

    pub fn ring(&self) -> Ring {
        self.coordinator.ring().1
    }

    pub fn node(&self, addr: &str) -> &Arc<Node> {
        self.nodes.iter().find(|n| n.addr() == addr).unwrap()
    }

    /// Start a node and add it. Returns its address.
    pub async fn add(&mut self) -> String {
        let node = start_node().await;
        let addr = node.addr().to_string();
        self.nodes.push(node);
        self.coordinator.add_node(&addr).await.unwrap();
        addr
    }
}

/// A router on a free port. Returns its address and the router, so tests
/// can look at its epoch.
pub async fn start_router(coordinator: &str) -> (String, Arc<Router>) {
    let router = Arc::new(Router::connect(coordinator).await);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(mrc_router::run(listener, router.clone()));
    (addr, router)
}

/// A test client connection.
///
/// It closes with a reset (zero linger) rather than a normal close, so it
/// leaves no socket in TIME_WAIT: on macOS, TIME_WAIT sockets from a few
/// suite runs in a row otherwise use up the ephemeral ports
/// (`EADDRNOTAVAIL`). Every reply has been read by the time it closes, so the
/// reset can't lose anything.
pub struct Conn(Connection);

impl Conn {
    pub async fn open(addr: &str) -> Conn {
        let socket = TcpStream::connect(addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        socket.set_zero_linger().unwrap();
        Conn(Connection::new(socket))
    }

    pub async fn ask(&mut self, args: &[&str]) -> Frame {
        let request = Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect());
        self.0.write_frame(&request).await.unwrap();
        self.0.read_frame().await.unwrap().expect("no reply")
    }
}

/// One request on a fresh connection. Loops should open a [`Conn`] instead:
/// a router opens its node connections per client connection.
pub async fn ask(addr: &str, args: &[&str]) -> Frame {
    Conn::open(addr).await.ask(args).await
}

/// `args` as owned strings, for moving into a task.
pub fn owned(args: &[&str]) -> Vec<String> {
    args.iter().map(|a| a.to_string()).collect()
}

/// Send `args` through `router` in a background task, so the test can check
/// that it is still waiting (a stalled moving key) before letting it finish.
pub fn spawn_ask(router: &str, args: Vec<String>) -> tokio::task::JoinHandle<Frame> {
    let router = router.to_string();
    tokio::spawn(async move {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        ask(&router, &args).await
    })
}

/// Assert that `task` is still running after a short wait.
pub async fn assert_stalled(task: &tokio::task::JoinHandle<Frame>, what: &str) {
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!task.is_finished(), "{what} should be waiting");
}

/// Wait for `task`, failing the test if it takes more than a few seconds.
pub async fn finish(task: tokio::task::JoinHandle<Frame>) -> Frame {
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("request never finished")
        .unwrap()
}

/// The `skip`th key (in `key:<i>` order) that `before` maps to `src` and
/// `after` maps to `dst`.
pub fn key_from_to(before: &Ring, after: &Ring, src: &str, dst: &str, skip: usize) -> String {
    (0..)
        .map(|i| format!("key:{i}"))
        .filter(|k| {
            before.owner(k.as_bytes()) == Some(src) && after.owner(k.as_bytes()) == Some(dst)
        })
        .nth(skip)
        .unwrap()
}

pub fn list(items: &[&str]) -> Option<Value> {
    Some(Value::List(
        items.iter().map(|i| Bytes::from(i.to_string())).collect(),
    ))
}

/// A coordinator whose steps the test takes one at a time. It answers
/// `CLUSTER.RING` with whatever was last published, so routers can be
/// pointed at it.
pub struct ManualCoordinator {
    pub addr: String,
    published: Arc<Mutex<(u64, Ring)>>,
    /// Snapshots taken by `prepare` since the last `commit`, with the ring
    /// they move to.
    snapshots: Mutex<Vec<(Entry, Ring)>>,
}

impl ManualCoordinator {
    /// Bring `nodes` in at epoch 1 and publish that.
    pub async fn start(nodes: &[&Arc<Node>]) -> ManualCoordinator {
        let ring = Ring::with_nodes(VNODES, nodes.iter().map(|n| n.addr().to_string()));
        let published = Arc::new(Mutex::new((1, ring.clone())));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let serving = published.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let published = serving.clone();
                tokio::spawn(async move {
                    let mut conn = Connection::new(socket);
                    while let Ok(Some(_)) = conn.read_request().await {
                        let reply = {
                            let p = published.lock().unwrap();
                            p.1.to_frame(p.0)
                        };
                        if conn.write_frame(&reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let c = ManualCoordinator {
            addr,
            published,
            snapshots: Mutex::new(vec![]),
        };
        for n in nodes {
            c.prepare(n, 0, 1, &ring).await;
        }
        for n in nodes {
            c.commit(n, 1).await;
        }
        c
    }

    async fn send(node: &Node, args: Vec<Bytes>) -> Frame {
        let mut client = Client::connect(node.addr()).await.unwrap();
        client.command(args).await.unwrap()
    }

    /// Step 1 at one node. Keeps its snapshot for [`ManualCoordinator::import`].
    pub async fn prepare(&self, node: &Node, from: u64, to: u64, next: &Ring) {
        let reply = Self::send(node, proto::prepare_args(from, to, next)).await;
        let entries = proto::parse_snapshot(&reply).unwrap();
        self.snapshots
            .lock()
            .unwrap()
            .extend(entries.into_iter().map(|e| (e, next.clone())));
    }

    /// Step 2: the keys from every snapshot taken so far that `node` owns
    /// next.
    pub async fn import(&self, node: &Node, to: u64) {
        let entries: Vec<Entry> = self
            .snapshots
            .lock()
            .unwrap()
            .iter()
            .filter(|(e, next)| next.owner(&e.0) == Some(node.addr()))
            .map(|(e, _)| e.clone())
            .collect();
        let reply = Self::send(node, proto::import_args(to, &entries)).await;
        assert_eq!(reply, Frame::ok());
    }

    /// Step 3.
    pub fn publish(&self, epoch: u64, ring: &Ring) {
        *self.published.lock().unwrap() = (epoch, ring.clone());
    }

    /// Step 4 at one node.
    pub async fn commit(&self, node: &Node, to: u64) {
        let reply = Self::send(node, proto::commit_args(to)).await;
        assert_eq!(reply, Frame::ok());
        self.snapshots.lock().unwrap().clear();
    }

    pub fn ring(&self) -> Ring {
        self.published.lock().unwrap().1.clone()
    }
}
