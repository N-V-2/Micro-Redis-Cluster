//! Membership changes through the real coordinator, with clients running.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use micro_redis::db::Value;
use micro_redis::{Client, Frame};
use mrc_coordinator::Coordinator;
use mrc_node::Node;
use mrc_tests::*;
use tokio::net::TcpListener;

const KEYS: usize = 40;

/// Clients pushing unique values onto `KEYS` lists through `routers` until
/// told to stop. Returns, per key, every value whose push was acknowledged.
/// Any reply other than a length fails the test: clients never see errors.
fn spawn_pushers(
    routers: &[String],
    per_router: usize,
    stop: Arc<AtomicBool>,
) -> Vec<tokio::task::JoinHandle<Vec<(String, String)>>> {
    let mut tasks = vec![];
    for (r, router) in routers.iter().enumerate() {
        for c in 0..per_router {
            let (router, stop) = (router.clone(), stop.clone());
            tasks.push(tokio::spawn(async move {
                let mut client = Client::connect(&router).await.unwrap();
                let mut acked = vec![];
                let mut i = 0;
                while !stop.load(Ordering::Relaxed) {
                    let key = format!("list:{}", (i * 7 + c) % KEYS);
                    let value = format!("r{r}c{c}-{i}");
                    match client
                        .command(["RPUSH".to_string(), key.clone(), value.clone()])
                        .await
                        .unwrap()
                    {
                        Frame::Integer(_) => acked.push((key, value)),
                        other => panic!("RPUSH {key} via {router}: {other:?}"),
                    }
                    i += 1;
                }
                acked
            }));
        }
    }
    tasks
}

/// Every acknowledged push is in its list exactly once, nothing else is,
/// and each list lives only on the node that owns it now.
async fn check_lists(cluster: &Cluster, router: &str, acked: Vec<(String, String)>) {
    let mut expected: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (key, value) in acked {
        expected.entry(key).or_default().insert(value);
    }
    let ring = cluster.ring();
    let mut c = Conn::open(router).await;
    for (key, values) in expected {
        let Frame::Array(items) = c.ask(&["LRANGE", &key, "0", "-1"]).await else {
            panic!("LRANGE {key} isn't an array")
        };
        assert_eq!(
            items.len(),
            values.len(),
            "{key}: duplicated or extra items"
        );
        let got: BTreeSet<String> = items
            .iter()
            .map(|f| match f {
                Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(got, values, "{key}: lost or invented items");
        let owner = ring.owner(key.as_bytes()).unwrap();
        for node in &cluster.nodes {
            let holds = node.peek(key.as_bytes()).is_some();
            assert_eq!(holds, node.addr() == owner, "{key} on {}", node.addr());
        }
    }
}

/// Run `changes` while clients push through `routers`. Returns every
/// acknowledged push.
async fn run_with_load(
    routers: &[String],
    changes: impl std::future::Future<Output = ()>,
) -> Vec<(String, String)> {
    let stop = Arc::new(AtomicBool::new(false));
    let pushers = spawn_pushers(routers, 4, stop.clone());
    tokio::time::sleep(Duration::from_millis(100)).await;
    changes.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.store(true, Ordering::Relaxed);
    let mut acked = vec![];
    for p in pushers {
        acked.extend(p.await.unwrap());
    }
    assert!(acked.len() > 100, "the load should have done something");
    acked
}

/// Race 4 under real load: two routers push to moving keys while a node is
/// added and another removed. No acknowledged push is lost or duplicated,
/// and the removed node ends up empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_and_remove_under_load_from_two_routers() {
    let mut cluster = Cluster::start(2).await;
    let (r1, _) = start_router(&cluster.addr).await;
    let (r2, _) = start_router(&cluster.addr).await;
    let routers = [r1.clone(), r2];
    let first = cluster.nodes[0].addr().to_string();

    let joined = start_node().await;
    let joined_addr = joined.addr().to_string();
    cluster.nodes.push(joined);
    let coordinator = cluster.coordinator.clone();
    let acked = run_with_load(&routers, async {
        coordinator.add_node(&joined_addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        coordinator.remove_node(&first).await.unwrap();
    })
    .await;

    assert_eq!(cluster.coordinator.ring().0, 3);
    check_lists(&cluster, &r1, acked).await;
    let removed = cluster.node(&first);
    assert_eq!(
        ask(removed.addr(), &["NODE.KEYCOUNT"]).await,
        Frame::Integer(0)
    );
    assert!(cluster.ring().contains(&joined_addr));
}

/// Race 7: two membership changes requested at once. The second waits for
/// the first, and both succeed.
#[tokio::test]
async fn two_changes_at_once_run_one_after_the_other() {
    let cluster = Cluster::start(1).await;
    let (router, _) = start_router(&cluster.addr).await;
    let mut c = Conn::open(&router).await;
    for i in 0..50 {
        c.ask(&["SET", &format!("s:{i}"), &i.to_string()]).await;
    }
    let (x, y) = (start_node().await, start_node().await);
    let add = |n: &Arc<Node>| {
        let (c, a) = (cluster.addr.clone(), n.addr().to_string());
        tokio::spawn(async move { ask(&c, &["CLUSTER.ADDNODE", &a]).await })
    };
    let (ax, ay) = (add(&x), add(&y));
    for reply in [ax.await.unwrap(), ay.await.unwrap()] {
        assert!(matches!(reply, Frame::Bulk(_)), "{reply:?}");
    }
    let (epoch, ring) = cluster.coordinator.ring();
    assert_eq!((epoch, ring.len()), (3, 3));
    for i in 0..50 {
        assert_eq!(
            c.ask(&["GET", &format!("s:{i}")]).await,
            Frame::bulk(i.to_string())
        );
    }
}

/// A change that can't be made is refused before anything changes.
#[tokio::test]
async fn bad_changes_are_refused_without_effect() {
    let mut cluster = Cluster::start(2).await;
    let c = cluster.coordinator.clone();
    let member = cluster.nodes[0].addr().to_string();
    let refused = |r: Result<String, String>| r.expect_err("should be refused");

    refused(c.add_node(&member).await);
    refused(c.remove_node("127.0.0.1:1").await);
    // Nothing listens there.
    let free = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    refused(c.add_node(&free.to_string()).await);
    // A node that calls itself by another name would never find itself on
    // the ring.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(mrc_node::run(
        listener,
        Arc::new(Node::new(format!("localhost:{port}"))),
    ));
    let msg = refused(c.add_node(&format!("127.0.0.1:{port}")).await);
    assert!(msg.contains("--advertise"), "{msg}");
    // A plain Redis-compatible server isn't a storage node.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain = listener.local_addr().unwrap().to_string();
    tokio::spawn(micro_redis::server::run(listener, micro_redis::Db::new()));
    refused(c.add_node(&plain).await);
    assert_eq!(c.ring().0, 1);

    // A node removed at epoch 2 and left running can't rejoin at epoch 3.
    c.remove_node(&member).await.unwrap();
    cluster.add().await;
    let msg = refused(c.add_node(&member).await);
    assert!(msg.contains("epoch 2"), "{msg}");
    // The last node can't be removed.
    let remaining: Vec<String> = cluster.ring().nodes().map(String::from).collect();
    c.remove_node(&remaining[0]).await.unwrap();
    refused(c.remove_node(&remaining[1]).await);
    assert_eq!(c.ring().0, 4);
}

/// A node removed and still running is at the current epoch with no keys,
/// so it can be added straight back.
#[tokio::test]
async fn a_removed_node_can_rejoin_straight_away() {
    let cluster = Cluster::start(2).await;
    let (router, _) = start_router(&cluster.addr).await;
    let mut c = Conn::open(&router).await;
    for i in 0..30 {
        c.ask(&["RPUSH", &format!("l:{i}"), "a", "b"]).await;
    }
    let x = cluster.nodes[1].addr().to_string();
    cluster.coordinator.remove_node(&x).await.unwrap();
    assert_eq!(cluster.node(&x).peek(b"anything"), None);
    cluster.coordinator.add_node(&x).await.unwrap();
    let mut on_x = 0;
    for i in 0..30 {
        let key = format!("l:{i}");
        assert_eq!(c.ask(&["LLEN", &key]).await, Frame::Integer(2));
        if cluster.node(&x).peek(key.as_bytes()).is_some() {
            on_x += 1;
        }
    }
    assert!(on_x > 0, "some keys should have moved back");
}

/// Strings and lists of every size keep their exact values through a move.
#[tokio::test]
async fn values_survive_a_move_exactly() {
    let mut cluster = Cluster::start(1).await;
    let (router, _) = start_router(&cluster.addr).await;
    let mut c = Conn::open(&router).await;
    let long: Vec<String> = (0..25_000).map(|i| i.to_string()).collect();
    let mut push = vec!["RPUSH", "big"];
    push.extend(long.iter().map(String::as_str));
    assert_eq!(c.ask(&push).await, Frame::Integer(25_000));
    for i in 0..200 {
        c.ask(&["SET", &format!("s:{i}"), &format!("v\r\n{i}")])
            .await;
    }
    cluster.add().await;
    cluster.add().await;
    let first = cluster.nodes[0].addr().to_string();
    cluster.coordinator.remove_node(&first).await.unwrap();

    assert_eq!(c.ask(&["LLEN", "big"]).await, Frame::Integer(25_000));
    let owner = cluster.ring().owner(b"big").unwrap().to_string();
    let expected: Vec<Bytes> = long.iter().map(|s| Bytes::from(s.clone())).collect();
    assert_eq!(
        cluster.node(&owner).peek(b"big"),
        Some(Value::List(expected.into()))
    );
    for i in 0..200 {
        assert_eq!(
            c.ask(&["GET", &format!("s:{i}")]).await,
            Frame::bulk(format!("v\r\n{i}"))
        );
    }
}

#[tokio::test]
async fn status_reports_epoch_nodes_and_keys() {
    let mut cluster = Cluster::start(2).await;
    let (router, _) = start_router(&cluster.addr).await;
    let mut c = Conn::open(&router).await;
    for i in 0..20 {
        c.ask(&["SET", &format!("k:{i}"), "v"]).await;
    }
    let added = cluster.add().await;
    let Frame::Bulk(text) = ask(&cluster.addr, &["CLUSTER.STATUS"]).await else {
        panic!("status should be text")
    };
    let text = String::from_utf8(text.to_vec()).unwrap();
    assert!(text.contains("epoch: 2\n"), "{text}");
    assert!(text.contains("storage nodes: 3\n"), "{text}");
    assert!(text.contains(&format!("  {added}  ")), "{text}");
    assert!(text.contains("total keys: 20\n"), "{text}");
    assert!(text.contains("change in progress: none\n"), "{text}");
}

/// A coordinator started on nodes that already belong to a cluster (say it
/// was restarted while they kept running) fails at once with a clear error,
/// instead of waiting or taking them over.
#[tokio::test]
async fn a_coordinator_refuses_to_start_on_nodes_already_in_a_cluster() {
    let cluster = Cluster::start(2).await;
    let (router, _) = start_router(&cluster.addr).await;
    ask(&router, &["SET", "k", "v"]).await;
    let mut nodes: Vec<String> = cluster.nodes.iter().map(|n| n.addr().to_string()).collect();

    let restarted = Coordinator::new(VNODES);
    let started = tokio::time::timeout(Duration::from_secs(2), restarted.bootstrap(nodes.clone()))
        .await
        .expect("should fail at once, not wait");
    let msg = started.expect_err("the nodes aren't fresh");
    assert!(msg.contains("already at epoch 1"), "{msg}");
    assert!(msg.contains("restart the nodes"), "{msg}");
    assert_eq!(restarted.ring().0, 0, "nothing was taken over");

    // A fresh node next to one in the middle of a change: refused as well,
    // before anything is sent to the fresh one.
    let fresh = start_node().await;
    let moving = start_node().await;
    let ring = mrc_common::Ring::with_nodes(VNODES, [moving.addr()]);
    let prepare = mrc_common::proto::prepare_args(0, 1, &ring);
    Client::connect(moving.addr())
        .await
        .unwrap()
        .command(prepare)
        .await
        .unwrap();
    nodes = vec![fresh.addr().to_string(), moving.addr().to_string()];
    let msg = Coordinator::new(VNODES).bootstrap(nodes).await.unwrap_err();
    assert!(msg.contains("in the middle of a change"), "{msg}");
    let Frame::Array(state) = ask(fresh.addr(), &["NODE.STATE"]).await else {
        panic!("NODE.STATE should be an array")
    };
    assert_eq!(
        state[..2],
        [Frame::Integer(0), Frame::Integer(-1)],
        "the fresh node is untouched"
    );
}
