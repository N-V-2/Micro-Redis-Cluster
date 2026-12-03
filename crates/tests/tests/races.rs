//! The races from the migration protocol, each played out step by step with
//! a [`ManualCoordinator`], real nodes and real routers over TCP.
//!
//! Throughout: A is the old owner of key `k`, B the node being added, and
//! the change goes from epoch 1 (ring {A}) to epoch 2 (ring {A, B}).

use std::sync::Arc;

use bytes::Bytes;
use micro_redis::connection::Connection;
use micro_redis::db::Value;
use micro_redis::Frame;
use mrc_common::proto::Refusal;
use mrc_common::Ring;
use mrc_node::Node;
use mrc_tests::*;
use tokio::net::TcpStream;

struct Setup {
    a: Arc<Node>,
    b: Arc<Node>,
    coord: ManualCoordinator,
    r1: Ring,
    r2: Ring,
    /// Moves from A to B.
    k: String,
    /// Stays on A.
    still: String,
}

async fn setup() -> Setup {
    let a = start_node().await;
    let b = start_node().await;
    let coord = ManualCoordinator::start(&[&a]).await;
    let r1 = coord.ring();
    let r2 = Ring::with_nodes(VNODES, [a.addr(), b.addr()]);
    let k = key_from_to(&r1, &r2, a.addr(), b.addr(), 0);
    let still = key_from_to(&r1, &r2, a.addr(), a.addr(), 0);
    Setup {
        a,
        b,
        coord,
        r1,
        r2,
        k,
        still,
    }
}

impl Setup {
    async fn prepare_both(&self) {
        self.coord.prepare(&self.a, 1, 2, &self.r2).await;
        self.coord.prepare(&self.b, 1, 2, &self.r2).await;
    }

    /// Everything after PREPARE, in order.
    async fn finish_change(&self) {
        self.coord.import(&self.b, 2).await;
        self.coord.publish(2, &self.r2);
        self.coord.commit(&self.a, 2).await;
        self.coord.commit(&self.b, 2).await;
    }
}

/// Race 1: a write reaches the old owner during the copy. It is refused, not
/// executed, so the snapshot is final. The router keeps retrying and the
/// write lands at B exactly once, after the flip.
#[tokio::test]
async fn a_write_during_the_copy_waits_and_lands_once_at_the_new_owner() {
    let s = setup().await;
    let (router, _) = start_router(&s.coord.addr).await;
    assert_eq!(
        ask(&router, &["RPUSH", &s.k, "before"]).await,
        Frame::Integer(1)
    );

    s.prepare_both().await;
    let push = spawn_ask(&router, owned(&["RPUSH", &s.k, "during"]));
    assert_stalled(&push, "a push to a frozen key").await;
    assert_eq!(s.a.peek(s.k.as_bytes()), list(&["before"]));

    // Keys that aren't moving are unaffected.
    assert_eq!(ask(&router, &["SET", &s.still, "x"]).await, Frame::ok());

    s.finish_change().await;
    assert_eq!(finish(push).await, Frame::Integer(2));
    assert_eq!(s.b.peek(s.k.as_bytes()), list(&["before", "during"]));
    assert_eq!(s.a.peek(s.k.as_bytes()), None);
}

/// Race 2: a write through a stale router after the flip. A answers MOVED 2,
/// the router refreshes, and the write lands at B once.
#[tokio::test]
async fn a_stale_router_is_refused_after_the_flip_and_catches_up() {
    let s = setup().await;
    let (router, r) = start_router(&s.coord.addr).await;
    assert_eq!(r.epoch(), 1);
    s.prepare_both().await;
    s.finish_change().await;
    assert_eq!(r.epoch(), 1, "nothing has told the router yet");

    assert_eq!(ask(&router, &["RPUSH", &s.k, "x"]).await, Frame::Integer(1));
    assert_eq!(r.epoch(), 2);
    assert_eq!(s.b.peek(s.k.as_bytes()), list(&["x"]));
    assert_eq!(s.a.peek(s.k.as_bytes()), None);
}

/// Race 2, the other half: the router is refused with TRYAGAIN, refreshes
/// before the coordinator has published, still gets epoch 1, and keeps
/// retrying A until A commits.
#[tokio::test]
async fn a_router_that_refreshes_too_early_keeps_retrying() {
    let s = setup().await;
    let (router, r) = start_router(&s.coord.addr).await;
    s.prepare_both().await;
    let push = spawn_ask(&router, owned(&["RPUSH", &s.k, "x"]));
    assert_stalled(&push, "a push to a frozen key").await;
    assert_eq!(r.epoch(), 1, "nothing newer has been published");
    s.finish_change().await;
    assert_eq!(finish(push).await, Frame::Integer(1));
    assert_eq!(r.epoch(), 2);
}

/// Race 3: a router paused (SIGSTOP) after sending a command and before
/// reading the reply. What matters is when the node *processed* it.
#[tokio::test]
async fn a_reply_read_late_by_a_paused_router_is_still_true() {
    let s = setup().await;
    let mut paused = Connection::new(TcpStream::connect(s.a.addr()).await.unwrap());

    // Sent and processed before PREPARE: executed, and in the snapshot.
    paused
        .write_frame(&request(&["SET", &s.k, "early"]))
        .await
        .unwrap();
    paused.flush().await.unwrap();
    wait_until(|| s.a.peek(s.k.as_bytes()) == Some(Value::Str("early".into()))).await;
    s.prepare_both().await;

    // Sent after PREPARE: refused, so it never ran.
    paused
        .write_frame(&request(&["SET", &s.k, "late"]))
        .await
        .unwrap();
    paused.flush().await.unwrap();
    s.finish_change().await;

    // The router wakes up and reads both replies.
    assert_eq!(paused.read_frame().await.unwrap(), Some(Frame::ok()));
    assert_eq!(
        paused.read_frame().await.unwrap(),
        Some(Refusal::TryAgain(2).to_frame())
    );
    assert_eq!(
        s.b.peek(s.k.as_bytes()),
        Some(Value::Str("early".into())),
        "the acknowledged write moved; the refused one never ran"
    );
}

/// Race 4: two routers on different epochs. R1 refreshed after the
/// coordinator published epoch 2 and sends `k` to B; R2 is still at epoch 1
/// and sends `k` to A. Neither is served until the flip, and then both land
/// at B, once each.
#[tokio::test]
async fn two_routers_on_different_epochs_never_both_get_served() {
    let s = setup().await;
    let (r1, router1) = start_router(&s.coord.addr).await;
    let (r2, router2) = start_router(&s.coord.addr).await;
    assert_eq!(ask(&r1, &["RPUSH", &s.k, "0"]).await, Frame::Integer(1));

    s.prepare_both().await;
    s.coord.import(&s.b, 2).await;
    s.coord.publish(2, &s.r2);
    router1.refresh().await;
    assert_eq!((router1.epoch(), router2.epoch()), (2, 1));

    let via_new = spawn_ask(&r1, owned(&["RPUSH", &s.k, "new"]));
    let via_old = spawn_ask(&r2, owned(&["RPUSH", &s.k, "old"]));
    assert_stalled(&via_new, "R1's push (B hasn't committed)").await;
    assert_stalled(&via_old, "R2's push (A is frozen)").await;

    // A commits first: R2 is now told MOVED 2 and goes to B, which still
    // refuses until its own commit.
    s.coord.commit(&s.a, 2).await;
    assert_stalled(&via_old, "R2's push (B hasn't committed)").await;
    s.coord.commit(&s.b, 2).await;

    let mut lens = [finish(via_new).await, finish(via_old).await];
    lens.sort_by_key(|f| format!("{f:?}"));
    assert_eq!(lens, [Frame::Integer(2), Frame::Integer(3)]);
    let Some(Value::List(items)) = s.b.peek(s.k.as_bytes()) else {
        panic!("k should be a list on B")
    };
    let mut items: Vec<Bytes> = items.into();
    items.sort();
    assert_eq!(items, ["0", "new", "old"].map(Bytes::from));
    assert_eq!(router2.epoch(), 2);
    assert_eq!(s.a.peek(s.k.as_bytes()), None);
}

/// Race 5: a router several changes behind. One refresh catches it up,
/// because the coordinator publishes before any node commits.
#[tokio::test]
async fn a_router_several_epochs_behind_catches_up_in_one_refresh() {
    let s = setup().await;
    let (router, r) = start_router(&s.coord.addr).await;
    ask(&router, &["SET", &s.k, "v"]).await;
    s.prepare_both().await;
    s.finish_change().await;

    // Two more changes the router doesn't hear about: add C, then remove A.
    let c = start_node().await;
    let r3 = Ring::with_nodes(VNODES, [s.a.addr(), s.b.addr(), c.addr()]);
    for n in [&s.a, &s.b, &c] {
        s.coord.prepare(n, 2, 3, &r3).await;
    }
    for n in [&s.b, &c] {
        s.coord.import(n, 3).await;
    }
    s.coord.publish(3, &r3);
    for n in [&s.a, &s.b, &c] {
        s.coord.commit(n, 3).await;
    }
    let r4 = Ring::with_nodes(VNODES, [s.b.addr(), c.addr()]);
    for n in [&s.a, &s.b, &c] {
        s.coord.prepare(n, 3, 4, &r4).await;
    }
    for n in [&s.b, &c] {
        s.coord.import(n, 4).await;
    }
    s.coord.publish(4, &r4);
    for n in [&s.a, &s.b, &c] {
        s.coord.commit(n, 4).await;
    }

    assert_eq!(r.epoch(), 1);
    assert_eq!(ask(&router, &["GET", &s.k]).await, Frame::bulk("v"));
    assert_eq!(r.epoch(), 4);
    // A key that A held throughout, until it was removed.
    assert_eq!(ask(&router, &["SET", &s.still, "w"]).await, Frame::ok());
    assert_eq!(s.a.peek(s.still.as_bytes()), None);
}

/// Race 6: a destination gets traffic for an incoming key before it
/// commits. It answers MOVED with its old epoch, which is no newer than the
/// router's, so the router waits instead of refreshing.
#[tokio::test]
async fn a_router_ahead_of_the_destination_waits_for_its_commit() {
    let s = setup().await;
    let (router, r) = start_router(&s.coord.addr).await;
    ask(&router, &["SET", &s.k, "v"]).await;
    s.prepare_both().await;
    s.coord.import(&s.b, 2).await;
    s.coord.publish(2, &s.r2);
    s.coord.commit(&s.a, 2).await;
    r.refresh().await;
    assert_eq!(r.epoch(), 2);

    let get = spawn_ask(&router, owned(&["GET", &s.k]));
    assert_stalled(&get, "a read at B before B commits").await;
    s.coord.commit(&s.b, 2).await;
    assert_eq!(finish(get).await, Frame::bulk("v"));
}

/// Race 8: a node is removed and shut down, and a router that hasn't heard
/// sends a write on its open connection to it. The router can tell from the
/// new ring that the write never ran, and sends it to the new owner, once.
#[tokio::test]
async fn a_write_to_a_node_removed_and_stopped_goes_to_the_new_owner() {
    let mut x = StoppableNode::start().await;
    let b = start_node().await;
    let coord = ManualCoordinator::start(&[&x.node, &b]).await;
    let r1 = coord.ring();
    let r2 = Ring::with_nodes(VNODES, [b.addr()]);
    let k = key_from_to(&r1, &r2, x.node.addr(), b.addr(), 0);

    let (router, r) = start_router(&coord.addr).await;
    let mut client = Conn::open(&router).await;
    assert_eq!(client.ask(&["RPUSH", &k, "1"]).await, Frame::Integer(1));

    coord.prepare(&x.node, 1, 2, &r2).await;
    coord.prepare(&b, 1, 2, &r2).await;
    coord.import(&b, 2).await;
    coord.publish(2, &r2);
    coord.commit(&x.node, 2).await;
    coord.commit(&b, 2).await;
    x.stop().await;

    assert_eq!(r.epoch(), 1, "nothing has told the router yet");
    assert_eq!(client.ask(&["RPUSH", &k, "2"]).await, Frame::Integer(2));
    assert_eq!(b.peek(k.as_bytes()), list(&["1", "2"]));
    assert_eq!(r.epoch(), 2);
}

/// A multi-key EXISTS that touches a moving key waits for the change as a
/// whole; one that touches only keys that stay is answered at once.
#[tokio::test]
async fn exists_across_a_moving_range() {
    let s = setup().await;
    let (router, _) = start_router(&s.coord.addr).await;
    let still2 = key_from_to(&s.r1, &s.r2, s.a.addr(), s.a.addr(), 1);
    ask(&router, &["SET", &s.k, "1"]).await;
    ask(&router, &["SET", &s.still, "1"]).await;

    s.prepare_both().await;
    let across = spawn_ask(&router, owned(&["EXISTS", &s.still, &s.k, &still2, &s.k]));
    assert_stalled(&across, "EXISTS over a moving key").await;
    assert_eq!(
        ask(&router, &["EXISTS", &s.still, &still2, &s.still]).await,
        Frame::Integer(2)
    );
    s.finish_change().await;
    assert_eq!(finish(across).await, Frame::Integer(3));
}

fn request(args: &[&str]) -> Frame {
    Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect())
}

async fn wait_until(cond: impl Fn() -> bool) {
    for _ in 0..500 {
        if cond() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    panic!("condition never held");
}
