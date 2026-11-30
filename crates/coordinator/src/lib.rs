//! Coordinator: keeps the authoritative ring and runs membership changes,
//! one at a time.
//!
//! | Command                     | Reply                                          |
//! |-----------------------------|------------------------------------------------|
//! | `PING`                      | `PONG`                                         |
//! | `CLUSTER.RING`              | `[epoch, vnodes, node, node, ...]`             |
//! | `CLUSTER.STATUS`            | a human-readable report, as a bulk string      |
//! | `CLUSTER.ADDNODE <addr>`    | a one-line summary once the change has finished |
//! | `CLUSTER.REMOVENODE <addr>` | a one-line summary once the change has finished |
//!
//! # A change, from epoch `e` to `e' = e + 1`
//!
//! 0. Check every node involved: it answers, it is stable at `e` (a joining
//!    node must be empty), and it knows itself by the address on the ring.
//!    Nothing has changed yet, so a failed check just refuses the change.
//! 1. `NODE.PREPARE e e' ring'` to every node in the old and new rings. Each
//!    freezes the keys it gives away and replies with their snapshot.
//! 2. `NODE.IMPORT e' ...` to each key's new owner.
//! 3. Publish `(e', ring')`: `CLUSTER.RING` starts returning it.
//! 4. `NODE.COMMIT e'` to every node in the old and new rings.
//!
//! Publishing before any `COMMIT` keeps the published epoch at least every
//! node's committed epoch, so a router that refreshes after a node refused it
//! with `MOVED n` always gets a ring at least as new as `n`.
//!
//! Every message is idempotent, so a connection error is handled by sending
//! it again until it is answered. An error *reply* means the nodes disagree
//! with the coordinator about the state of the cluster, which only a bug can
//! cause; the change stops there and is reported as failed.
//!
//! At startup the coordinator brings its initial nodes in with the same
//! steps, as a change from epoch 0 and an empty ring to epoch 1.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use micro_redis::connection::Connection;
use micro_redis::{Client, Frame};
use mrc_common::proto::{self, Entry};
use mrc_common::{net, Ring};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

/// How long one message to a node may take before it is sent again.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the bootstrap waits, in all, for initial nodes to answer.
const BOOTSTRAP_WAIT: Duration = Duration::from_secs(10);
/// Roughly how many RESP arguments go in one `NODE.IMPORT`.
const IMPORT_BATCH_ARGS: usize = 10_000;

/// Which step a change is at, for `cluster-ctl status`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Checking,
    Preparing,
    Copying,
    Committing,
}

impl Phase {
    fn describe(self) -> &'static str {
        match self {
            Phase::Checking => "checking the nodes",
            Phase::Preparing => "freezing the keys that move",
            Phase::Copying => "copying keys",
            Phase::Committing => "switching to the new ring",
        }
    }
}

/// The change in progress.
#[derive(Clone, Debug)]
struct Progress {
    /// `add-node <addr>`, `remove-node <addr>` or `bootstrap`.
    what: String,
    from: u64,
    to: u64,
    joining: Option<String>,
    leaving: Option<String>,
    phase: Phase,
    keys_moving: usize,
    keys_copied: usize,
}

/// What `CLUSTER.STATUS` and `CLUSTER.RING` read.
struct State {
    /// The published epoch and ring. Bumped once per change, at step 3.
    epoch: u64,
    ring: Ring,
    change: Option<Progress>,
    last_failure: Option<String>,
}

pub struct Coordinator {
    state: Mutex<State>,
    /// Held for the whole of a change, so changes never overlap. A second
    /// request waits here for its turn.
    changes: tokio::sync::Mutex<()>,
}

impl Coordinator {
    /// A coordinator at epoch 0 with an empty ring. [`Coordinator::bootstrap`]
    /// brings in the initial nodes.
    pub fn new(vnodes: usize) -> Arc<Coordinator> {
        Arc::new(Coordinator {
            state: Mutex::new(State {
                epoch: 0,
                ring: Ring::new(vnodes),
                change: None,
                last_failure: None,
            }),
            changes: tokio::sync::Mutex::new(()),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The published epoch and ring.
    pub fn ring(&self) -> (u64, Ring) {
        let st = self.lock();
        (st.epoch, st.ring.clone())
    }

    /// Take fresh nodes into the cluster at epoch 1.
    ///
    /// Nodes that don't answer yet may still be starting, so they get
    /// [`BOOTSTRAP_WAIT`] in all. A node that answers but isn't fresh (it
    /// already belongs to a cluster, typically because the coordinator was
    /// restarted while its nodes kept running) fails the bootstrap at once.
    pub async fn bootstrap(&self, nodes: Vec<String>) -> Result<String, String> {
        let _turn = self.changes.lock().await;
        let (epoch, ring) = self.ring();
        if epoch != 0 {
            return Err("already bootstrapped".into());
        }
        let next = Ring::with_nodes(ring.vnodes(), nodes.iter().cloned());
        let deadline = tokio::time::Instant::now() + BOOTSTRAP_WAIT;
        for node in next.nodes() {
            let mut attempt = 0u32;
            loop {
                match check_node(node, 0, true).await {
                    Ok(()) => break,
                    Err(e) if e.unreachable && tokio::time::Instant::now() < deadline => {
                        if attempt.is_multiple_of(10) {
                            eprintln!("waiting for {node}: {}", e.msg);
                        }
                        attempt += 1;
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(e) if e.unreachable => {
                        return Err(format!("{} (gave up after {BOOTSTRAP_WAIT:?})", e.msg))
                    }
                    Err(e) => return Err(e.msg),
                }
            }
        }
        self.run_change("bootstrap".into(), 1, next, None, None)
            .await
    }

    /// Add `addr`, a running, empty node. Returns once every key it now owns
    /// is on it and every other node has dropped those keys.
    pub async fn add_node(&self, addr: &str) -> Result<String, String> {
        let _turn = self.changes.lock().await;
        let (epoch, ring) = self.ring();
        if ring.contains(addr) {
            return Err(format!("{addr} is already in the cluster"));
        }
        let mut next = ring.clone();
        next.add_node(addr);
        self.checked_change(
            format!("add-node {addr}"),
            epoch,
            next,
            Some(addr.to_string()),
            None,
        )
        .await
    }

    /// Drain `addr` and take it out of the ring. Returns once it holds no
    /// keys and refuses every command, so it can be shut down.
    pub async fn remove_node(&self, addr: &str) -> Result<String, String> {
        let _turn = self.changes.lock().await;
        let (epoch, ring) = self.ring();
        if !ring.contains(addr) {
            return Err(format!("{addr} is not in the cluster"));
        }
        if ring.len() == 1 {
            return Err(format!("{addr} is the last node; it can't be removed"));
        }
        let mut next = ring.clone();
        next.remove_node(addr);
        self.checked_change(
            format!("remove-node {addr}"),
            epoch,
            next,
            None,
            Some(addr.to_string()),
        )
        .await
    }

    /// Step 0, then the change. The caller holds `changes`.
    async fn checked_change(
        &self,
        what: String,
        from: u64,
        next: Ring,
        joining: Option<String>,
        leaving: Option<String>,
    ) -> Result<String, String> {
        self.set_progress(Progress {
            what: what.clone(),
            from,
            to: from + 1,
            joining: joining.clone(),
            leaving: leaving.clone(),
            phase: Phase::Checking,
            keys_moving: 0,
            keys_copied: 0,
        });
        let (_, ring) = self.ring();
        let involved: BTreeSet<String> =
            ring.nodes().chain(next.nodes()).map(String::from).collect();
        let mut checks = JoinSet::new();
        for node in involved {
            let joins = joining.as_deref() == Some(node.as_str());
            checks.spawn(async move { check_node(&node, from, joins).await });
        }
        while let Some(result) = checks.join_next().await {
            if let Err(e) = result.expect("check panicked") {
                self.lock().change = None;
                return Err(format!("{what} refused, nothing changed: {}", e.msg));
            }
        }
        self.run_change(what, from + 1, next, joining, leaving)
            .await
    }

    fn set_progress(&self, progress: Progress) {
        self.lock().change = Some(progress);
    }

    fn update_progress(&self, f: impl FnOnce(&mut Progress)) {
        if let Some(p) = self.lock().change.as_mut() {
            f(p);
        }
    }

    /// Steps 1 to 4. The caller holds `changes` and has checked the nodes.
    async fn run_change(
        &self,
        what: String,
        to: u64,
        next: Ring,
        joining: Option<String>,
        leaving: Option<String>,
    ) -> Result<String, String> {
        let (from, ring) = self.ring();
        self.set_progress(Progress {
            what: what.clone(),
            from,
            to,
            joining,
            leaving,
            phase: Phase::Preparing,
            keys_moving: 0,
            keys_copied: 0,
        });
        eprintln!("{what}: epoch {from} -> {to}");
        let result = self.steps(from, to, &ring, &next).await;
        let mut st = self.lock();
        st.change = None;
        match result {
            Ok(moved) => {
                st.last_failure = None;
                let msg = format!("{what}: done, epoch {to}, {moved} key(s) moved");
                eprintln!("{msg}");
                Ok(msg)
            }
            Err(e) => {
                let msg = format!("{what} (epoch {from} -> {to}) failed: {e}");
                eprintln!("{msg}");
                st.last_failure = Some(msg.clone());
                Err(msg)
            }
        }
    }

    async fn steps(&self, from: u64, to: u64, ring: &Ring, next: &Ring) -> Result<usize, String> {
        let involved: Vec<String> = ring
            .nodes()
            .chain(next.nodes())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(String::from)
            .collect();

        // 1. Freeze and snapshot. Each node's PREPARE is independent, so they
        //    go out in parallel.
        let mut moving: BTreeMap<String, Vec<Entry>> = BTreeMap::new();
        let mut total = 0;
        for (node, reply) in call_all(&involved, proto::prepare_args(from, to, next)).await {
            let entries =
                proto::parse_snapshot(&reply).map_err(|e| format!("PREPARE at {node}: {e}"))?;
            for entry in entries {
                let owner = next
                    .owner(&entry.0)
                    .ok_or("the new ring is empty but keys need a home")?;
                moving.entry(owner.to_string()).or_default().push(entry);
                total += 1;
            }
        }
        self.update_progress(|p| {
            p.phase = Phase::Copying;
            p.keys_moving = total;
        });

        // 2. Copy, in batches, to each destination in parallel.
        let mut copies = JoinSet::new();
        for (node, entries) in moving {
            let batches = batch(entries);
            copies.spawn(async move {
                let mut sent = vec![];
                for b in batches {
                    let reply = call_until_answered(&node, proto::import_args(to, &b)).await;
                    if reply != Frame::ok() {
                        return Err(format!("IMPORT at {node}: {reply:?}"));
                    }
                    sent.push(b.len());
                }
                Ok(sent)
            });
        }
        while let Some(done) = copies.join_next().await {
            let sent = done.expect("copy task panicked")?;
            self.update_progress(|p| p.keys_copied += sent.iter().sum::<usize>());
        }

        // 3. Publish. From here on, routers that refresh get the new ring.
        {
            let mut st = self.lock();
            st.epoch = to;
            st.ring = next.clone();
            if let Some(p) = st.change.as_mut() {
                p.phase = Phase::Committing;
            }
        }

        // 4. Commit everywhere.
        for (node, reply) in call_all(&involved, proto::commit_args(to)).await {
            if reply != Frame::ok() {
                return Err(format!("COMMIT at {node}: {reply:?}"));
            }
        }
        Ok(total)
    }

    /// The report `cluster-ctl status` prints.
    pub async fn status(&self) -> String {
        // Copy what we need and let go of the lock before talking to the nodes.
        let (epoch, ring, change, last_failure) = {
            let st = self.lock();
            (
                st.epoch,
                st.ring.clone(),
                st.change.clone(),
                st.last_failure.clone(),
            )
        };
        let mut listed: Vec<String> = ring.nodes().map(String::from).collect();
        if let Some(joining) = change.as_ref().and_then(|c| c.joining.clone()) {
            if !listed.contains(&joining) {
                listed.push(joining);
                listed.sort();
            }
        }
        let mut counts = Vec::new();
        for node in &listed {
            counts.push(key_count(node).await);
        }
        render_status(
            epoch,
            &ring,
            change.as_ref(),
            last_failure.as_deref(),
            &listed,
            &counts,
        )
    }
}

fn render_status(
    epoch: u64,
    ring: &Ring,
    change: Option<&Progress>,
    last_failure: Option<&str>,
    listed: &[String],
    counts: &[io::Result<i64>],
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "epoch: {epoch}");
    let _ = writeln!(out, "vnodes per node: {}", ring.vnodes());
    let _ = writeln!(out, "storage nodes: {}", ring.len());
    let mut total = 0;
    for (node, count) in listed.iter().zip(counts) {
        let tag = match change {
            Some(c) if c.joining.as_deref() == Some(node) => "  (joining)",
            Some(c) if c.leaving.as_deref() == Some(node) => "  (leaving)",
            _ => "",
        };
        match count {
            Ok(n) => {
                total += n;
                let _ = writeln!(out, "  {node}  {n} keys{tag}");
            }
            Err(e) => {
                let _ = writeln!(out, "  {node}  unreachable: {e}{tag}");
            }
        }
    }
    let _ = writeln!(out, "total keys: {total}");
    match change {
        None => {
            let _ = writeln!(out, "change in progress: none");
        }
        Some(c) => {
            let _ = write!(
                out,
                "change in progress: {} (epoch {} -> {}): {}",
                c.what,
                c.from,
                c.to,
                c.phase.describe()
            );
            match c.phase {
                Phase::Copying => {
                    let _ = write!(out, ", {} of {} keys copied", c.keys_copied, c.keys_moving);
                }
                Phase::Committing => {
                    let _ = write!(out, ", {} keys copied", c.keys_moving);
                }
                _ => {}
            }
            let _ = writeln!(out);
            if c.phase != Phase::Checking {
                let _ = writeln!(
                    out,
                    "  (until the switch, keys being moved are counted on both nodes)"
                );
            }
        }
    }
    if let Some(failure) = last_failure {
        let _ = writeln!(out, "last change failed: {failure}");
    }
    out
}

/// Split a destination's keys into `IMPORT`s of a manageable size. A key is
/// never split across two.
fn batch(entries: Vec<Entry>) -> Vec<Vec<Entry>> {
    let mut batches = vec![];
    let mut current = vec![];
    let mut size = 0;
    for entry in entries {
        let len = proto::import_len(&entry);
        if !current.is_empty() && size + len > IMPORT_BATCH_ARGS {
            batches.push(std::mem::take(&mut current));
            size = 0;
        }
        size += len;
        current.push(entry);
    }
    if !current.is_empty() {
        batches.push(current);
    }
    batches
}

struct CheckError {
    msg: String,
    /// The node didn't answer at all (as opposed to answering wrongly).
    unreachable: bool,
}

/// Step 0 for one node: it answers `NODE.STATE`, isn't in the middle of a
/// change, is at epoch `epoch` (a joining node may instead be fresh, at
/// epoch 0, and must hold no keys) and calls itself `addr`.
async fn check_node(addr: &str, epoch: u64, joining: bool) -> Result<(), CheckError> {
    // Epoch 0 means the coordinator is bootstrapping: every node must be fresh.
    let bootstrap = epoch == 0;
    let wrong = |msg: String| CheckError {
        msg: if bootstrap {
            format!(
                "{addr}: {msg}. A coordinator starts only on fresh, empty storage nodes; \
                 if it was restarted while its nodes kept running, restart the nodes too"
            )
        } else {
            format!("{addr}: {msg}")
        },
        unreachable: false,
    };
    let reply = call(
        addr,
        vec![Bytes::from_static(b"NODE.STATE")],
        Duration::from_secs(2),
    )
    .await
    .map_err(|e| CheckError {
        msg: format!("{addr} is unreachable: {e}"),
        unreachable: true,
    })?;
    let (node_epoch, next, keys, me) = match &reply {
        Frame::Array(items) => match items.as_slice() {
            [Frame::Integer(e), Frame::Integer(n), Frame::Integer(k), Frame::Bulk(me)] => {
                (*e as u64, *n, *k, String::from_utf8_lossy(me).into_owned())
            }
            _ => return Err(wrong(format!("unexpected NODE.STATE reply {reply:?}"))),
        },
        Frame::Error(e) => return Err(wrong(format!("{e} (is it an mrc-node?)"))),
        other => return Err(wrong(format!("unexpected NODE.STATE reply {other:?}"))),
    };
    if me != addr {
        return Err(wrong(format!(
            "the node calls itself {me}; start it with --advertise {addr}, or use {me}"
        )));
    }
    if next != -1 {
        return Err(wrong(format!(
            "the node is in the middle of a change to epoch {next}"
        )));
    }
    if joining {
        if bootstrap && node_epoch != 0 {
            return Err(wrong(format!(
                "the node is already at epoch {node_epoch}, so it belongs to a cluster already"
            )));
        }
        if keys != 0 {
            return Err(wrong(format!(
                "a joining node must be empty, it holds {keys} keys"
            )));
        }
        if node_epoch != 0 && node_epoch != epoch {
            return Err(wrong(format!(
                "the node was last part of the cluster at epoch {node_epoch}; restart it so it starts empty"
            )));
        }
    } else if node_epoch != epoch {
        return Err(wrong(format!(
            "the node is at epoch {node_epoch}, the cluster at {epoch}"
        )));
    }
    Ok(())
}

/// One request to `addr` on a fresh connection, with a time limit.
async fn call(addr: &str, args: Vec<Bytes>, limit: Duration) -> io::Result<Frame> {
    let ask = async {
        let mut client = Client::connect(addr).await?;
        client.command(args).await
    };
    tokio::time::timeout(limit, ask).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!("no reply within {limit:?}"),
        )
    })?
}

/// Send `args` to `addr` until it answers. Only for idempotent messages.
async fn call_until_answered(addr: &str, args: Vec<Bytes>) -> Frame {
    let mut backoff = Duration::from_millis(50);
    loop {
        match call(addr, args.clone(), CALL_TIMEOUT).await {
            Ok(reply) => return reply,
            Err(e) => {
                eprintln!("{addr}: {e}; sending again in {backoff:?}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(1));
            }
        }
    }
}

/// [`call_until_answered`] for every node in `nodes`, in parallel.
async fn call_all(nodes: &[String], args: Vec<Bytes>) -> Vec<(String, Frame)> {
    let mut calls = JoinSet::new();
    for node in nodes {
        let (node, args) = (node.clone(), args.clone());
        calls.spawn(async move {
            let reply = call_until_answered(&node, args).await;
            (node, reply)
        });
    }
    let mut replies = Vec::with_capacity(nodes.len());
    while let Some(done) = calls.join_next().await {
        replies.push(done.expect("call task panicked"));
    }
    replies.sort_by(|a, b| a.0.cmp(&b.0));
    replies
}

/// Ask a storage node how many keys it holds.
async fn key_count(node: &str) -> io::Result<i64> {
    match call(
        node,
        vec![Bytes::from_static(b"NODE.KEYCOUNT")],
        Duration::from_secs(2),
    )
    .await?
    {
        Frame::Integer(n) => Ok(n),
        other => Err(io::Error::other(format!("unexpected reply {other:?}"))),
    }
}

/// Serve `coordinator` on `listener` forever.
pub async fn run(listener: TcpListener, coordinator: Arc<Coordinator>) -> io::Result<()> {
    net::accept_loop(listener, move |socket| serve(socket, coordinator.clone())).await
}

/// Answer one connection's requests, in order, until it hangs up.
async fn serve(socket: TcpStream, coordinator: Arc<Coordinator>) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    while let Some(request) = conn.read_request().await? {
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = handle(request, &coordinator).await;
        conn.write_frame(&reply).await?;
    }
    Ok(())
}

async fn handle(request: Frame, coordinator: &Arc<Coordinator>) -> Frame {
    let Some(args) = net::request_args(&request) else {
        return Frame::error("ERR Protocol error: expected an array of bulk strings");
    };
    let name = net::command_name(&request).unwrap_or_default();
    match (name.as_str(), args.len()) {
        ("PING", 1) => Frame::Simple("PONG".into()),
        ("CLUSTER.RING", 1) => {
            let (epoch, ring) = coordinator.ring();
            ring.to_frame(epoch)
        }
        ("CLUSTER.STATUS", 1) => Frame::bulk(coordinator.status().await),
        ("CLUSTER.ADDNODE" | "CLUSTER.REMOVENODE", 2) => {
            let addr = String::from_utf8_lossy(&args[1]).into_owned();
            let add = name == "CLUSTER.ADDNODE";
            // In its own task, so a client that hangs up can't cancel a
            // change halfway through.
            let coordinator = coordinator.clone();
            let change = tokio::spawn(async move {
                if add {
                    coordinator.add_node(&addr).await
                } else {
                    coordinator.remove_node(&addr).await
                }
            });
            match change.await.expect("membership change panicked") {
                Ok(msg) => Frame::bulk(format!("{msg}\n")),
                Err(msg) => Frame::error(format!("ERR {msg}")),
            }
        }
        _ => Frame::error(format!(
            "ERR unknown command or wrong number of arguments for '{name}'"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(phase: Phase) -> Progress {
        Progress {
            what: "add-node n:4".into(),
            from: 1,
            to: 2,
            joining: Some("n:4".into()),
            leaving: None,
            phase,
            keys_moving: 52,
            keys_copied: 37,
        }
    }

    #[test]
    fn status_shows_the_change_in_progress() {
        let ring = Ring::with_nodes(10, ["n:1", "n:2"]);
        let listed: Vec<String> = ["n:1", "n:2", "n:4"].map(String::from).into();
        let counts = vec![Ok(10), Ok(20), Ok(37)];
        let p = progress(Phase::Copying);
        let out = render_status(1, &ring, Some(&p), None, &listed, &counts);
        assert!(out.contains("epoch: 1\n"), "{out}");
        assert!(out.contains("storage nodes: 2\n"), "{out}");
        assert!(out.contains("  n:4  37 keys  (joining)\n"), "{out}");
        assert!(out.contains(
            "change in progress: add-node n:4 (epoch 1 -> 2): copying keys, 37 of 52 keys copied\n"
        ), "{out}");

        let idle = render_status(2, &ring, None, Some("boom"), &listed[..2], &counts[..2]);
        assert!(idle.contains("total keys: 30\n"), "{idle}");
        assert!(idle.contains("change in progress: none\n"), "{idle}");
        assert!(idle.contains("last change failed: boom\n"), "{idle}");
    }

    #[test]
    fn batches_never_split_a_key() {
        let big = |i: usize, n: usize| {
            (
                Bytes::from(format!("k{i}")),
                micro_redis::db::Value::List((0..n).map(|j| Bytes::from(j.to_string())).collect()),
            )
        };
        let entries: Vec<Entry> = (0..5).map(|i| big(i, IMPORT_BATCH_ARGS / 2)).collect();
        let batches = batch(entries);
        assert_eq!(batches.iter().map(Vec::len).sum::<usize>(), 5);
        assert!(batches.iter().all(|b| !b.is_empty()));
        assert!(batches.len() >= 3);
        assert!(batch(vec![]).is_empty());
    }
}
