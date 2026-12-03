use std::collections::HashSet;
use std::sync::atomic::AtomicUsize;

use super::*;

/// A router with a fixed ring, as one client connection sees it.
struct Session {
    router: Router,
    nodes: Nodes,
}

impl Session {
    fn new(nodes: &[String]) -> Session {
        Session {
            // No coordinator: these nodes never refuse, so the router never
            // refreshes.
            router: Router::new(
                "127.0.0.1:1",
                View {
                    epoch: 1,
                    ring: Ring::with_nodes(50, nodes.iter().cloned()),
                },
            ),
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

/// A node that hangs up on its first connection right after reading a
/// command, without running it, and behaves normally after that.
async fn start_flaky_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let db = micro_redis::Db::new();
        let mut first = true;
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut conn = Connection::new(socket);
            if std::mem::take(&mut first) {
                let _ = conn.read_request().await;
                continue;
            }
            let db = db.clone();
            tokio::spawn(async move {
                while let Ok(Some(request)) = conn.read_request().await {
                    let reply = match Command::parse(request) {
                        Ok(cmd) => cmd.execute(&db),
                        Err(e) => e,
                    };
                    if conn.write_frame(&reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test]
async fn a_write_whose_connection_drops_is_an_error_not_a_retry() {
    let node = start_flaky_node().await;
    let mut s = Session::new(&[node]);
    // The node may have run it, so the router must not run it again.
    let reply = s.run(&["RPUSH", "l", "x"]).await;
    assert!(
        matches!(&reply, Frame::Error(m) if m.contains("unreachable")),
        "{reply:?}"
    );
    // The next command opens a fresh connection.
    assert_eq!(s.run(&["RPUSH", "l", "y"]).await, Frame::Integer(1));
}

#[tokio::test]
async fn a_read_whose_connection_drops_is_retried() {
    let node = start_flaky_node().await;
    let mut s = Session::new(&[node]);
    assert_eq!(s.run(&["GET", "k"]).await, Frame::Null);
}

/// A coordinator that answers CLUSTER.RING slowly with whatever `epoch`
/// holds, counting requests.
async fn start_fake_coordinator(epoch: Arc<AtomicU64>, asked: Arc<AtomicUsize>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (epoch, asked) = (epoch.clone(), asked.clone());
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                while let Ok(Some(_)) = conn.read_request().await {
                    asked.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let e = epoch.load(Ordering::SeqCst);
                    let ring = Ring::with_nodes(10, ["n:1"]);
                    if conn.write_frame(&ring.to_frame(e)).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test]
async fn concurrent_refreshes_share_one_fetch() {
    let epoch = Arc::new(AtomicU64::new(5));
    let asked = Arc::new(AtomicUsize::new(0));
    let coordinator = start_fake_coordinator(epoch.clone(), asked.clone()).await;
    let router = Arc::new(Router::connect(&coordinator).await);
    assert_eq!(router.epoch(), 5);
    asked.store(0, Ordering::SeqCst);

    epoch.store(6, Ordering::SeqCst);
    let mut refreshing = tokio::task::JoinSet::new();
    for _ in 0..50 {
        let router = router.clone();
        refreshing.spawn(async move { router.refresh().await });
    }
    while refreshing.join_next().await.is_some() {}
    assert_eq!(router.epoch(), 6);
    let n = asked.load(Ordering::SeqCst);
    assert!(n <= 2, "50 concurrent refreshes made {n} fetches");
}

#[tokio::test]
async fn a_refresh_never_goes_back_to_an_older_ring() {
    let epoch = Arc::new(AtomicU64::new(3));
    let coordinator = start_fake_coordinator(epoch.clone(), Default::default()).await;
    let router = Router::connect(&coordinator).await;
    epoch.store(2, Ordering::SeqCst);
    router.refresh().await;
    assert_eq!(router.epoch(), 3);
}

/// A coordinator that answers the first CLUSTER.RING with `first`, then
/// `later`. The first answer is fixed when the request arrives but takes
/// 100 ms to come back, like a fetch that was in flight during a change.
async fn start_changing_coordinator(first: (u64, Ring), later: (u64, Ring)) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let asked = Arc::new(AtomicUsize::new(0));
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (asked, first, later) = (asked.clone(), first.clone(), later.clone());
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                while let Ok(Some(_)) = conn.read_request().await {
                    let (epoch, ring) = if asked.fetch_add(1, Ordering::SeqCst) == 0 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        &first
                    } else {
                        &later
                    };
                    if conn.write_frame(&ring.to_frame(*epoch)).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

fn one_node_ring(node: &str) -> Ring {
    Ring::with_nodes(50, [node.to_string()])
}

fn rpush(value: &str) -> Frame {
    Frame::Array(
        ["RPUSH", "l", value]
            .map(|a| Frame::bulk(a.to_string()))
            .into(),
    )
}

#[tokio::test]
async fn a_lost_write_is_not_retried_while_the_node_is_on_the_ring() {
    let node = start_flaky_node().await;
    let ring = one_node_ring(&node);
    // A newer epoch alone isn't enough: the node has to be gone.
    let coordinator = start_changing_coordinator((2, ring.clone()), (2, ring.clone())).await;
    let router = Router::new(coordinator, View { epoch: 1, ring });
    let mut nodes = Nodes::default();
    let reply = handle(rpush("x"), &router, &mut nodes).await;
    assert!(
        matches!(&reply, Frame::Error(m) if m.contains("unreachable")),
        "{reply:?}"
    );
    assert_eq!(ask(&node, &["LLEN", "l"]).await, Frame::Integer(0));
}

#[tokio::test]
async fn a_lost_write_does_not_trust_a_ring_fetch_from_before_the_loss() {
    let gone = start_flaky_node().await;
    let new = start_nodes(1).await.remove(0);
    let old_ring = one_node_ring(&gone);
    let coordinator =
        start_changing_coordinator((1, old_ring.clone()), (2, one_node_ring(&new))).await;
    let router = Arc::new(Router::new(
        coordinator,
        View {
            epoch: 1,
            ring: old_ring,
        },
    ));

    // This fetch will return the old ring, after the write below is lost.
    let in_flight = tokio::spawn({
        let router = router.clone();
        async move { router.refresh().await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    let mut nodes = Nodes::default();
    let reply = handle(rpush("x"), &router, &mut nodes).await;
    assert_eq!(reply, Frame::Integer(1));
    assert_eq!(ask(&new, &["LLEN", "l"]).await, Frame::Integer(1));
    in_flight.await.unwrap();
}
