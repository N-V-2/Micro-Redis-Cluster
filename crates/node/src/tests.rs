use super::*;

const A: &str = "10.0.0.1:7001";
const B: &str = "10.0.0.2:7002";
const C: &str = "10.0.0.3:7003";

fn ring(nodes: &[&str]) -> Ring {
    Ring::with_nodes(16, nodes.iter().copied())
}

fn frame(args: Vec<Bytes>) -> Frame {
    Frame::Array(args.into_iter().map(Frame::Bulk).collect())
}

fn run(node: &Node, args: &[&str]) -> Frame {
    node.handle(frame(
        args.iter().map(|a| Bytes::from(a.to_string())).collect(),
    ))
}

fn prepare(node: &Node, from: u64, to: u64, next: &Ring) -> Frame {
    node.handle(frame(proto::prepare_args(from, to, next)))
}

fn import(node: &Node, to: u64, entries: &[Entry]) -> Frame {
    node.handle(frame(proto::import_args(to, entries)))
}

fn commit(node: &Node, to: u64) -> Frame {
    node.handle(frame(proto::commit_args(to)))
}

/// Bring fresh nodes into a cluster at epoch 1, as the coordinator does at
/// startup.
fn bootstrap(nodes: &[&Node], ring: &Ring) {
    for node in nodes {
        assert_eq!(prepare(node, 0, 1, ring), Frame::Array(vec![]));
    }
    for node in nodes {
        assert_eq!(commit(node, 1), Frame::ok());
    }
}

/// A key that `before` maps to `src` and `after` maps to `dst`.
fn key_from_to(before: &Ring, after: &Ring, src: &str, dst: &str, skip: usize) -> String {
    (0..)
        .map(|i| format!("key:{i}"))
        .filter(|k| {
            before.owner(k.as_bytes()) == Some(src) && after.owner(k.as_bytes()) == Some(dst)
        })
        .nth(skip)
        .unwrap()
}

fn moved(e: u64) -> Frame {
    Refusal::Moved(e).to_frame()
}

fn try_again(e: u64) -> Frame {
    Refusal::TryAgain(e).to_frame()
}

fn snapshot(reply: &Frame) -> Vec<Entry> {
    proto::parse_snapshot(reply).unwrap()
}

#[test]
fn a_fresh_node_refuses_every_key() {
    let n = Node::new(A);
    assert_eq!(run(&n, &["GET", "k"]), moved(0));
    assert_eq!(run(&n, &["SET", "k", "v"]), moved(0));
    assert_eq!(run(&n, &["RPUSH", "l", "x"]), moved(0));
    assert_eq!(run(&n, &["EXISTS", "a", "b"]), moved(0));
    // Commands without keys don't need ownership.
    assert_eq!(run(&n, &["PING"]), Frame::Simple("PONG".into()));
    assert_eq!(run(&n, &["NODE.KEYCOUNT"]), Frame::Integer(0));
    assert_eq!(
        run(&n, &["NODE.STATE"]),
        Frame::Array(vec![
            Frame::Integer(0),
            Frame::Integer(-1),
            Frame::Integer(0),
            Frame::bulk(A)
        ])
    );
}

#[test]
fn ownership_table() {
    let (a, b) = (Node::new(A), Node::new(B));
    let r1 = ring(&[A, B]);
    bootstrap(&[&a, &b], &r1);
    let r2 = ring(&[A, B, C]);
    let stays = key_from_to(&r1, &r2, A, A, 0);
    let leaves = key_from_to(&r1, &r2, A, C, 0);
    let elsewhere = key_from_to(&r1, &r2, B, B, 0);

    // Stable: serve own keys, MOVED for others.
    assert_eq!(run(&a, &["SET", &stays, "1"]), Frame::ok());
    assert_eq!(run(&a, &["SET", &leaves, "1"]), Frame::ok());
    assert_eq!(run(&a, &["GET", &elsewhere]), moved(1));

    // Moving to epoch 2, which adds C.
    snapshot(&prepare(&a, 1, 2, &r2));
    // Owned now and next: still served.
    assert_eq!(run(&a, &["GET", &stays]), Frame::bulk("1"));
    // Owned now, not next: frozen.
    assert_eq!(run(&a, &["GET", &leaves]), try_again(2));
    // A SET that would create a key in a moving range is refused too.
    let new_leaving = key_from_to(&r1, &r2, A, C, 1);
    assert_eq!(run(&a, &["SET", &new_leaving, "x"]), try_again(2));
    assert_eq!(a.peek(new_leaving.as_bytes()), None);
    // Not owned now: MOVED at the committed epoch, whatever the next ring says.
    assert_eq!(run(&a, &["GET", &elsewhere]), moved(1));
    let incoming_to_c = key_from_to(&r1, &r2, B, C, 0);
    assert_eq!(run(&a, &["GET", &incoming_to_c]), moved(1));
}

#[test]
fn exists_is_refused_if_any_key_is() {
    let (a, b) = (Node::new(A), Node::new(B));
    let r1 = ring(&[A, B]);
    bootstrap(&[&a, &b], &r1);
    let r2 = ring(&[A, B, C]);
    let stays = key_from_to(&r1, &r2, A, A, 0);
    let leaves = key_from_to(&r1, &r2, A, C, 0);
    let other = key_from_to(&r1, &r2, B, B, 0);
    run(&a, &["SET", &stays, "1"]);
    assert_eq!(run(&a, &["EXISTS", &stays, &stays]), Frame::Integer(2));
    assert_eq!(run(&a, &["EXISTS", &stays, &other]), moved(1));
    snapshot(&prepare(&a, 1, 2, &r2));
    // Mixed refusals: the one with the newest epoch wins.
    assert_eq!(run(&a, &["EXISTS", &other, &leaves, &stays]), try_again(2));
}

/// Race 1: a write reaches the old owner during the copy.
#[test]
fn a_write_before_prepare_is_in_the_snapshot_and_one_after_is_refused() {
    let a = Node::new(A);
    let r1 = ring(&[A]);
    bootstrap(&[&a], &r1);
    let r2 = ring(&[A, B]);
    let k = key_from_to(&r1, &r2, A, B, 0);

    assert_eq!(run(&a, &["RPUSH", &k, "before"]), Frame::Integer(1));
    let snap = snapshot(&prepare(&a, 1, 2, &r2));
    assert_eq!(
        snap,
        vec![(
            Bytes::from(k.clone()),
            Value::List([Bytes::from("before")].into())
        )]
    );
    // After PREPARE the write is refused and not executed...
    assert_eq!(run(&a, &["RPUSH", &k, "after"]), try_again(2));
    // ...so the snapshot, taken again, hasn't changed.
    assert_eq!(snapshot(&prepare(&a, 1, 2, &r2)), snap);
}

/// Race 6: a destination gets traffic for an incoming key before COMMIT.
#[test]
fn a_destination_refuses_incoming_keys_until_commit() {
    let (a, b) = (Node::new(A), Node::new(B));
    let r1 = ring(&[A]);
    bootstrap(&[&a], &r1);
    let r2 = ring(&[A, B]);
    let k = key_from_to(&r1, &r2, A, B, 0);
    run(&a, &["SET", &k, "v"]);

    let snap = snapshot(&prepare(&a, 1, 2, &r2));
    // B is fresh, so it joins from epoch 0 whatever the cluster's epoch is.
    assert_eq!(snapshot(&prepare(&b, 1, 2, &r2)), vec![]);
    assert_eq!(run(&b, &["GET", &k]), moved(0));
    assert_eq!(import(&b, 2, &snap), Frame::ok());
    // Imported, but still not served.
    assert_eq!(run(&b, &["GET", &k]), moved(0));
    assert_eq!(run(&b, &["SET", &k, "early"]), moved(0));
    assert_eq!(commit(&b, 2), Frame::ok());
    assert_eq!(run(&b, &["GET", &k]), Frame::bulk("v"));
}

#[test]
fn commit_drops_keys_given_away_and_a_removed_node_serves_nothing() {
    let (a, b) = (Node::new(A), Node::new(B));
    let r1 = ring(&[A, B]);
    bootstrap(&[&a, &b], &r1);
    let r2 = ring(&[A]);
    let ka = key_from_to(&r1, &r2, A, A, 0);
    let kb = key_from_to(&r1, &r2, B, A, 0);
    run(&a, &["SET", &ka, "a"]);
    run(&b, &["SET", &kb, "b"]);

    assert_eq!(snapshot(&prepare(&a, 1, 2, &r2)), vec![]);
    let snap = snapshot(&prepare(&b, 1, 2, &r2));
    assert_eq!(snap.len(), 1);
    assert_eq!(import(&a, 2, &snap), Frame::ok());
    assert_eq!(commit(&b, 2), Frame::ok());
    assert_eq!(commit(&a, 2), Frame::ok());

    assert_eq!(run(&b, &["NODE.KEYCOUNT"]), Frame::Integer(0));
    assert_eq!(run(&b, &["GET", &kb]), moved(2));
    assert_eq!(run(&b, &["GET", &ka]), moved(2));
    assert_eq!(run(&a, &["GET", &kb]), Frame::bulk("b"));
    assert_eq!(run(&a, &["GET", &ka]), Frame::bulk("a"));
}

#[test]
fn every_message_is_idempotent() {
    let (a, b) = (Node::new(A), Node::new(B));
    let r1 = ring(&[A]);
    bootstrap(&[&a], &r1);
    let r2 = ring(&[A, B]);
    let k = key_from_to(&r1, &r2, A, B, 0);
    run(&a, &["RPUSH", &k, "x", "y"]);

    let first = prepare(&a, 1, 2, &r2);
    assert_eq!(prepare(&a, 1, 2, &r2), first);
    snapshot(&prepare(&b, 1, 2, &r2));
    snapshot(&prepare(&b, 1, 2, &r2));
    let snap = snapshot(&first);
    assert_eq!(import(&b, 2, &snap), Frame::ok());
    assert_eq!(import(&b, 2, &snap), Frame::ok());
    // A resent IMPORT replaces the value; it doesn't append to it.
    assert_eq!(run(&b, &["NODE.KEYCOUNT"]), Frame::Integer(1));
    for node in [&a, &b] {
        assert_eq!(commit(node, 2), Frame::ok());
        assert_eq!(commit(node, 2), Frame::ok());
    }
    assert_eq!(run(&b, &["LLEN", &k]), Frame::Integer(2));
}

#[test]
fn messages_for_the_wrong_epoch_are_errors_without_effect() {
    let (a, b) = (Node::new(A), Node::new(B));
    let r1 = ring(&[A]);
    bootstrap(&[&a], &r1);
    let r2 = ring(&[A, B]);
    let k = key_from_to(&r1, &r2, A, B, 0);
    run(&a, &["SET", &k, "v"]);
    let is_err = |f: &Frame| matches!(f, Frame::Error(m) if m.starts_with("ERR"));

    assert!(is_err(&prepare(&a, 5, 6, &r2)));
    assert!(is_err(&commit(&a, 2)));
    assert!(is_err(&import(&a, 2, &[])));
    // A ring that doesn't mention this node at all is a configuration error.
    assert!(is_err(&prepare(&Node::new(C), 1, 2, &r2)));
    assert_eq!(run(&a, &["GET", &k]), Frame::bulk("v"));

    snapshot(&prepare(&a, 1, 2, &r2));
    // A different change while one is pending.
    assert!(is_err(&prepare(&a, 1, 3, &r2)));
    assert!(is_err(&prepare(&a, 1, 2, &ring(&[A, C]))));
    assert!(is_err(&commit(&a, 3)));

    snapshot(&prepare(&b, 1, 2, &r2));
    assert!(is_err(&import(&b, 3, &[])));
    // A key that isn't incoming at B: nothing in the batch is stored.
    let staying = key_from_to(&r1, &r2, A, A, 0);
    let batch = vec![
        (Bytes::from(k.clone()), Value::Str("v".into())),
        (Bytes::from(staying), Value::Str("w".into())),
    ];
    assert!(is_err(&import(&b, 2, &batch)));
    assert_eq!(run(&b, &["NODE.KEYCOUNT"]), Frame::Integer(0));

    // A PREPARE that arrives late, after its change committed, does nothing.
    commit(&a, 2);
    assert!(is_err(&prepare(&a, 1, 2, &r2)));
    assert!(is_err(&import(&b, 1, &[])));
}

#[test]
fn state_reports_epochs_and_keys() {
    let a = Node::new(A);
    bootstrap(&[&a], &ring(&[A]));
    run(&a, &["SET", "k", "v"]);
    let state = |n: &Node| run(n, &["NODE.STATE"]);
    assert_eq!(
        state(&a),
        Frame::Array(vec![
            Frame::Integer(1),
            Frame::Integer(-1),
            Frame::Integer(1),
            Frame::bulk(A)
        ])
    );
    prepare(&a, 1, 2, &ring(&[A, B]));
    assert_eq!(
        state(&a),
        Frame::Array(vec![
            Frame::Integer(1),
            Frame::Integer(2),
            Frame::Integer(1),
            Frame::bulk(A)
        ])
    );
}

/// Every order the coordinator's messages can reach the two nodes in, for
/// one key moving from A to B. At every point at most one node serves the
/// key, a key that isn't moving is never refused, and at the end the new
/// owner holds every acknowledged push exactly once, in order.
#[test]
fn every_delivery_order_keeps_one_server_and_every_acknowledged_write() {
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Step {
        PrepareA,
        PrepareB,
        ImportB,
        CommitA,
        CommitB,
    }
    use Step::*;
    let all = [PrepareA, PrepareB, ImportB, CommitA, CommitB];
    // IMPORT needs A's snapshot and B to be moving; COMMITs are sent only
    // once IMPORT has been acknowledged.
    let allowed = |order: &[Step]| {
        let at = |s| order.iter().position(|x| *x == s).unwrap();
        at(ImportB) > at(PrepareA)
            && at(ImportB) > at(PrepareB)
            && at(CommitA) > at(ImportB)
            && at(CommitB) > at(ImportB)
    };
    let mut orders = vec![];
    permutations(&all, &mut vec![], &mut orders);
    let orders: Vec<_> = orders.into_iter().filter(|o| allowed(o)).collect();
    assert_eq!(orders.len(), 4);

    let r1 = ring(&[A]);
    let r2 = ring(&[A, B]);
    let k = key_from_to(&r1, &r2, A, B, 0);
    let still = key_from_to(&r1, &r2, A, A, 0);
    for order in orders {
        let (a, b) = (Node::new(A), Node::new(B));
        bootstrap(&[&a], &r1);
        let mut acked = vec![];
        let mut seq = 0;
        let mut snap = None;
        let mut attempt = |a: &Node, b: &Node, acked: &mut Vec<String>| {
            let mut servers = 0;
            for node in [a, b] {
                seq += 1;
                let v = format!("v{seq}");
                match run(node, &["RPUSH", &k, &v]) {
                    Frame::Integer(_) => {
                        servers += 1;
                        acked.push(v);
                    }
                    reply => assert!(Refusal::parse(&reply).is_some(), "{reply:?}"),
                }
            }
            assert!(servers <= 1, "{order:?}: two nodes served {k}");
            assert!(matches!(run(a, &["RPUSH", &still, "x"]), Frame::Integer(_)));
        };
        attempt(&a, &b, &mut acked);
        for step in &order {
            match step {
                PrepareA => snap = Some(snapshot(&prepare(&a, 1, 2, &r2))),
                PrepareB => assert_eq!(snapshot(&prepare(&b, 1, 2, &r2)), vec![]),
                ImportB => assert_eq!(import(&b, 2, snap.as_ref().unwrap()), Frame::ok()),
                CommitA => assert_eq!(commit(&a, 2), Frame::ok()),
                CommitB => assert_eq!(commit(&b, 2), Frame::ok()),
            }
            attempt(&a, &b, &mut acked);
        }
        let expected = Frame::Array(acked.iter().map(|v| Frame::bulk(v.clone())).collect());
        assert_eq!(run(&b, &["LRANGE", &k, "0", "-1"]), expected, "{order:?}");
        assert_eq!(a.peek(k.as_bytes()), None, "{order:?}");
    }
}

fn permutations<T: Copy>(rest: &[T], prefix: &mut Vec<T>, out: &mut Vec<Vec<T>>) {
    if rest.is_empty() {
        out.push(prefix.clone());
        return;
    }
    for i in 0..rest.len() {
        let mut others = rest.to_vec();
        let x = others.remove(i);
        prefix.push(x);
        permutations(&others, prefix, out);
        prefix.pop();
    }
}

/// Serve `node` on a free port and return its address.
async fn listen(node: &Arc<Node>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(super::run(listener, node.clone()));
    addr
}

/// Send `COMMIT 2` to `addr` in a background task.
fn spawn_commit(addr: std::net::SocketAddr) -> tokio::task::JoinHandle<Frame> {
    tokio::spawn(async move {
        let mut client = micro_redis::Client::connect(addr).await.unwrap();
        client.command(proto::commit_args(2)).await.unwrap()
    })
}

/// Executes a write on A, whose reply the caller decides when to send, then
/// takes A through the steps up to COMMIT of the change to `next`.
fn unanswered_write(a: &Node, next: &Ring) -> Unsent {
    let r1 = ring(&[A, B]);
    let b = Node::new(B);
    bootstrap(&[a, &b], &r1);
    let k = key_from_to(&r1, &r1, A, A, 0);
    let (reply, unsent) = a.execute(frame(
        ["RPUSH", &k, "x"]
            .map(|s| Bytes::from(s.to_string()))
            .into(),
    ));
    assert_eq!(reply, Frame::Integer(1));
    prepare(a, 1, 2, next);
    unsent.expect("an executed write is counted")
}

#[tokio::test]
async fn a_leaving_node_acknowledges_commit_only_after_answering_its_writes() {
    let a = Arc::new(Node::new(A));
    let unsent = unanswered_write(&a, &ring(&[B]));
    let addr = listen(&a).await;

    // A resent COMMIT makes the same promise, so it has to wait too.
    for _ in 0..2 {
        let commit = spawn_commit(addr);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!commit.is_finished(), "a write is still unanswered");
        commit.abort();
    }
    let commit = spawn_commit(addr);
    drop(unsent);
    let reply = tokio::time::timeout(std::time::Duration::from_secs(5), commit).await;
    assert_eq!(reply.expect("COMMIT never finished").unwrap(), Frame::ok());
}

#[tokio::test]
async fn a_staying_node_acknowledges_commit_at_once() {
    let a = Arc::new(Node::new(A));
    let _unsent = unanswered_write(&a, &ring(&[A, B, C]));
    let addr = listen(&a).await;
    let reply = tokio::time::timeout(std::time::Duration::from_secs(5), spawn_commit(addr)).await;
    assert_eq!(reply.expect("COMMIT is waiting").unwrap(), Frame::ok());
}

#[test]
fn only_writes_that_executed_are_counted() {
    let n = Node::new(A);
    let args = |a: &[&str]| frame(a.iter().map(|s| Bytes::from(s.to_string())).collect());
    // Refused: this node owns nothing yet.
    assert!(n.execute(args(&["SET", "k", "v"])).1.is_none());
    bootstrap(&[&n], &ring(&[A]));
    assert!(n.execute(args(&["SET", "k", "v"])).1.is_some());
    assert!(n.execute(args(&["GET", "k"])).1.is_none());
    assert_eq!(*n.unsent.borrow(), 0, "dropped with the reply");
}
