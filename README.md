# Micro-Redis Cluster

Micro-Redis Cluster is a sharded, in-memory key-value store written in Rust on
tokio. Clients speak RESP2 to any of several routers, so plain `redis-cli`
works. Storage nodes hold the data and decide for themselves which keys they
serve. A single coordinator owns the consistent-hash ring and runs membership
changes. Nodes can be added or removed while clients keep sending commands:
only the keys that change owner pause, and only for the length of the copy.

```
        redis-cli / any RESP2 client
             │              │
       ┌─────▼────┐    ┌────▼─────┐
       │  router  │    │  router  │     mrc-router: forwards each command
       │  :6379   │    │  :6380   │     to the node that owns its key
       └─┬──┬──┬──┘    └─┬──┬──┬──┘
         │  │  │         │  │  │
    ┌────▼┐┌▼───┐┌▼────┐                mrc-node: the data, plus the
    │7001 ││7002││7003 │                ownership check on every command
    └─────┘└────┘└─────┘
         ▲    CLUSTER.RING / NODE.*
    ┌────┴─────────────┐
    │ coordinator 7000 │◄── cluster-ctl
    └──────────────────┘
```

| Crate | Binary | Role |
|---|---|---|
| `crates/common` | (library) | Hash ring and networking helpers |
| `crates/node` | `mrc-node` | Storage node: Micro-Redis key space plus internal `NODE.*` commands |
| `crates/router` | `mrc-router` | Answers `PING`/`SELECT`, forwards the rest to the key's owner |
| `crates/coordinator` | `mrc-coordinator` | Holds the ring and its epoch, runs membership changes |
| `crates/cluster-ctl` | `cluster-ctl` | Operator CLI: `status`, `add-node`, `remove-node` |
| `crates/tests` | (tests only) | Whole clusters in one process, on ephemeral ports |
| `experiments` | `ring-stats`, `migration-load` | The measurements below |

## Prerequisites

- **Build:** a recent stable Rust toolchain (edition 2021) and git. The checker
  and the reference Micro-Redis come from the `tools/goms-2026-t1-tools`
  submodule; `build.sh` fetches it if it's missing.
- **Running a cluster:** macOS or Linux with bash, and `redis-cli` for the
  examples. Run every command from the repository root.
- **Experiments only:** `redis-benchmark` and Python 3 (the plot script makes
  its own virtualenv in `experiments/.venv`).

## Quick start

```sh
git clone --recursive https://github.com/N-V-2/Micro-Redis-Cluster.git
cd Micro-Redis-Cluster
./scripts/build.sh            # release build, also mrc-check and micro-redis
./scripts/start-cluster.sh    # coordinator 7000, nodes 7001-7003, routers 6379/6380
```

`start-cluster.sh` runs everything on 127.0.0.1 and finishes by printing
`cluster-ctl status`: epoch 1, three nodes with 100 vnodes each, no change in
progress. Logs and pid files go to `run/`. `./scripts/stop-cluster.sh` stops
everything, and since nothing is persisted, the data goes with it.

> **macOS:** AirPlay Receiver usually holds port 7000 and accepts connections
> without ever answering. Run `export MRC_COORD_PORT=7070` before starting, and
> pass `--coordinator 127.0.0.1:7070` to `cluster-ctl`.

Both routers see the same data, so write through one and read through the
other:

```console
$ redis-cli -p 6379 SET greeting hello
OK
$ redis-cli -p 6380 GET greeting
"hello"
$ redis-cli -p 6379 RPUSH jobs a b c
(integer) 3
$ redis-cli -p 6380 LRANGE jobs 0 -1
1) "a"
2) "b"
3) "c"
$ redis-cli -p 6379 EXISTS greeting jobs missing
(integer) 2
```

Supported commands are `GET`, `SET`, `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`,
`EXISTS` with any number of keys, `PING` and `SELECT 0`. There is only database
0. `EXISTS` is split by owner and the router adds up the answers. Keys and
values are binary-safe. There is no authentication or TLS, so keep the ports on
a trusted network.

Settings live in `scripts/env.sh` and can be overridden from the environment,
for example `MRC_VNODES=10`, `MRC_NODE_PORTS="7001 7002 7003 7004"` or
`MRC_ROUTER_PORTS="6379"`. Every binary takes `--help`.

## Change membership

```sh
ctl() { ./target/release/cluster-ctl --coordinator 127.0.0.1:7000 "$@"; }
addr=$(./scripts/start-node.sh)      # fresh, empty node on 7101 or the next free port
ctl add-node "$addr"                 # add-node 127.0.0.1:7101: done, epoch 2, 40 key(s) moved
ctl remove-node 127.0.0.1:7002       # remove-node 127.0.0.1:7002: done, epoch 3, ...
./scripts/stop-node.sh 127.0.0.1:7002
ctl status
```

`status` prints the epoch, the vnode count, every node with its key count, and
the change in progress, if any:

```
epoch: 2
vnodes per node: 100
storage nodes: 4
  127.0.0.1:7001  46 keys
  127.0.0.1:7002  40 keys
  127.0.0.1:7003  24 keys
  127.0.0.1:7101  40 keys
total keys: 150
change in progress: none
```

During a change it also names the joining or leaving node and the phase
(`checking the nodes`, `freezing the keys that move`, `copying keys`,
`switching to the new ring`) with a count of keys copied so far. Until the
switch, keys being moved are counted on both nodes.

A few rules:

- `add-node` and `remove-node` exit 0 only once the change has finished: every
  key is on its new owner and the old owners have dropped their copies.
  **Stop a node only after `remove-node` has returned.** The CLI doesn't stop
  it for you.
- A change that can't be made (already a member, not empty, not answering, the
  last node) is refused before anything changes, with exit status 1 and the
  reason.
- One change runs at a time. A second request waits for the first.
- A node joining must be empty. Start a fresh process for each join; a node
  removed earlier can only rejoin while the cluster is still at the epoch it
  left at.

To run the processes by hand instead of with the scripts, start the nodes
first, since the coordinator brings them in at startup and gives up after 10
seconds:

```sh
target/release/mrc-node --port 7001 &
target/release/mrc-node --port 7002 &
target/release/mrc-coordinator --port 7000 --vnodes 100 \
    --node 127.0.0.1:7001 --node 127.0.0.1:7002 &
target/release/mrc-router --port 6379 --coordinator 127.0.0.1:7000 &
```

A node finds its keys by looking for its own address on the ring. If it binds
`0.0.0.0` or the coordinator knows it by another name, pass that name with
`--advertise HOST:PORT`.

## Run the checker

`mrc-check` drives many concurrent clients through the routers, records every
request and reply, and checks the history for lost writes, impossible list
contents, and any error or timeout a client saw. `build.sh` builds it from the
submodule, and `scripts/check.sh` wraps the common runs:

```sh
./scripts/check.sh smoke        # the reference micro-redis alone, to check the checker
./scripts/check.sh static       # both routers, fixed membership
./scripts/check.sh one-router   # one router; add a node, then remove 7001
./scripts/check.sh full         # both routers; 6380 is paused across the add
./scripts/check.sh demo         # traffic only for 10 minutes; run cluster-ctl yourself
```

`static`, `one-router` and `full` restart the cluster first so every run starts
from the same membership. `full` sends `SIGSTOP` to the router on 6380 just
before the add and `SIGCONT` two seconds later. That router wakes up one epoch
behind with requests already in its sockets. They reach the old owner, are
refused, and are retried after a refresh. Its clients see two seconds of extra
latency and no errors.

Look for `PASS`. Histories are saved in `run/history/`, and you can check one
again with `./target/release/mrc-check check run/history/<file>.jsonl`. Extra
arguments go to `mrc-check run`:

```sh
./scripts/check.sh full --strict        # also fail on stale reads
MRC_COORD_PORT=7070 ./scripts/check.sh full
```

The cluster doesn't promise linearizability, but `full --strict` passes too:
a moving key is refused rather than served while it is copied, so reads don't
go back in time across a move.

A single scheduled removal rarely exercises how a node leaves. A loop of
changes under light traffic does, because an idle router is the one that
doesn't find out its ring is old:

```sh
./scripts/check.sh full --schedule "add,sleep:400ms,remove,sleep:400ms" \
    --repeat --duration 60s --clients 16 --rate 200
```

To point the checker at a cluster you already started:

```sh
./target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node ./scripts/start-node.sh --stop-node ./scripts/stop-node.sh \
  --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7000' \
  --router-pid @run/router-6380.pid
```

Replace the last four lines with `--schedule ""` to send traffic only while you
run `cluster-ctl` by hand in another terminal.

## How ownership moves

### The ring

A key's position is the 64-bit xxh3 hash of its raw bytes, seed 0. Each node
has `--vnodes` positions (100 by default) at `xxh3("<host:port>#<i>")`, and a
key belongs to the first position clockwise from it, wrapping past the top.
There are no fixed slots. The ring is a pure function of the vnode count and
the node addresses, so `CLUSTER.RING` only sends
`[epoch, vnodes, node, node, ...]`. The epoch versions the ring.

Adding a node moves only the keys that land on its new arcs. Removing one moves
only the keys it held.

### Nodes decide, routers guess

A router's ring is a hint about where to send a command, not permission to
serve it. Each node keeps its ownership state behind one mutex:

```
Stable { epoch, ring }
Moving { epoch, ring, next_epoch, next_ring }
```

Every client command takes that lock, checks ownership by the key's ring
position (so a `SET` that would create a key is checked too), executes, and
only then releases the lock. Execution is synchronous, so the lock is never
held across an `.await`, and "check and execute" is atomic with respect to
migration messages.

| State | owns `k` now | owns `k` next | Result |
|---|---|---|---|
| Stable | yes | | serve |
| Stable | no | | `-MOVED <epoch>` |
| Moving | yes | yes | serve (not moving) |
| Moving | yes | no | `-TRYAGAIN <next_epoch>` (frozen, outgoing) |
| Moving | no | either | `-MOVED <epoch>` (incoming keys wait for `COMMIT`) |

**A refused command never ran**, which is what makes it safe to retry a refused
`RPUSH`. Routers don't send their epoch with commands, so commands reach the
node exactly as the client sent them.

### Freeze, copy, flip

The coordinator moves exactly the keys whose owner changes, all together, from
epoch `e` to `e' = e + 1`:

1. **Check.** `NODE.STATE` to every node involved. Each must answer, not be in
   a change, and know itself by its ring address. Members must be at `e`, and a
   joining node must be empty. Anything wrong is refused here, before any
   state changes.
2. **Freeze.** `NODE.PREPARE e e' ring'` to every node, in parallel. In one
   critical section each source node switches to `Moving` and snapshots its
   outgoing keys. From then on it answers `TRYAGAIN` for them. A frozen key
   can't change, so the snapshot is final, with no catch-up phase.
3. **Copy.** The coordinator relays the snapshots to the destinations as
   `NODE.IMPORT e' ...` batches. Destinations store them without serving them.
4. **Publish.** Once every import is acknowledged, the coordinator publishes
   `e'`, and `CLUSTER.RING` starts returning it.
5. **Flip.** `NODE.COMMIT e'` to every node. Each becomes `Stable { e' }` and
   drops the keys it gave away. Destinations start serving. A node leaving the
   ring answers only once the replies to every write it executed are flushed to
   their sockets.
6. **Finish.** After every `COMMIT` is acknowledged, the change is cleared and
   `cluster-ctl` exits 0.

Every message is idempotent, so the coordinator resends after a connection
error, and a late duplicate finds the node in a state that refuses it. The
change runs in its own task, so an interrupted `cluster-ctl` can't stop it
halfway. At startup the coordinator brings its `--node`s in the same way, as a
change from an empty ring at epoch 0 to epoch 1.

### Why no acknowledged write is lost

Only a node that executed a write can acknowledge it, and it executes a write
to `k` only while it serves `k`, under its lock. When `k` moves from `A` to
`B`, every write `A` executed came before `A`'s `PREPARE`, because `A` refuses
`k` afterwards. The snapshot is taken in that same critical section, so it
holds all of them. `B` stores it before acknowledging the import, and serves
`k` only after `COMMIT`, which the coordinator sends only after every import is
acknowledged. `A` deletes its copy only at its own `COMMIT`. So every write `B`
runs builds on all the writes `A` acknowledged, including ones whose replies
were still on the wire.

No key is served by two nodes: `A` serves `k` only before its `PREPARE`, `B`
only after its `COMMIT`, and the first causes the second. Keys that don't move
have the same owner under both rings and are never frozen.

### How stale routers catch up

On `-MOVED n` or `-TRYAGAIN n`, a router refreshes its ring if `n` is newer
than its current epoch, backs off (1 ms doubling to 20 ms) and tries again,
with no attempt limit. The coordinator publishes `e'` before sending any
`COMMIT`, so a single refresh after a `MOVED` from a committed node always
brings a router fully up to date, however many epochs it missed. Each router
runs one refresh at a time and never replaces its ring with an older one.

- **A write reaches the old owner during the copy.** It gets `TRYAGAIN`, isn't
  executed, and lands on the new owner exactly once after the flip.
- **A router paused mid-request.** What matters is when the node reads the
  bytes. Before `PREPARE` the command runs and is in the snapshot; after, it is
  refused and retried.
- **Two routers on different epochs.** Before the flip only `A` serves; after
  it only `B` does. The one sending to the wrong node is refused and retries.
- **A connection lost after a write was sent.** Reads are simply retried. A
  write might have run, so it is retried only if a fresh ring shows the node
  has been removed: a leaving node flushes every write reply before its
  removal completes, so a write lost with it can't have run. Otherwise the
  client gets an error rather than a duplicated `RPUSH`.

Each of these races has a test. `crates/tests/tests/races.rs` plays them out
step by step against real routers and nodes over TCP, and
`crates/node/src/tests.rs` covers every row of the ownership table and every
order in which the migration messages can reach two nodes.

### Limits

These guarantees assume nodes don't crash and the network eventually delivers.
There is no replication, persistence, crash recovery or abort path: once
`PREPARE` is sent, the coordinator only moves forward. All moving keys freeze
together for the whole copy. `PREPARE` and `COMMIT` scan the source node's
whole key space under its lock, which briefly pauses every key on that node
(about 2 to 6 ms at 100,000 keys, 35 to 60 ms at 1,000,000). Indexing keys by
vnode arc would make both proportional to the moving keys. A node removed,
restarted and re-added at the same address before a stale router notices can
cause an error, never a wrong answer.

## Experiment results

All measured on one Apple M4 (10 cores) with the default cluster: three nodes,
100 vnodes each, unless noted. Raw numbers are in `experiments/results/`, plots
in `experiments/plots/`.

**Balance.** Keys on the fullest node relative to the mean, 200,000 keys, over
20 sets of node addresses:

| vnodes | 3 nodes, mean | 3 nodes, worst | 10 nodes, mean | 10 nodes, worst |
|---:|---:|---:|---:|---:|
| 1 | 1.75 | 2.64 | 2.92 | 4.15 |
| 10 | 1.26 | 1.63 | 1.55 | 1.97 |
| 100 | 1.08 | 1.18 | 1.14 | 1.21 |
| 1000 | 1.03 | 1.08 | 1.05 | 1.11 |

With one position per node, the fullest of ten nodes holds about three times
its share. The imbalance shrinks roughly as 1/√vnodes, and 100 vnodes keeps
every node within about 20% of the mean.

**Keys moved.** Fraction of keys that change owner, 100 vnodes:

| Change | Ring | Ideal (1/N) | `hash mod N` |
|---|---:|---:|---:|
| 3 → 4 | 0.255 | 0.250 | 0.747 |
| 4 → 3 | 0.254 | 0.250 | 0.747 |
| 9 → 10 | 0.096 | 0.100 | 0.900 |
| 10 → 9 | 0.103 | 0.100 | 0.900 |

The ring moves about 1/N of the keys; changing the modulus moves nearly all of
them. Live, adding a fourth node to a cluster holding 100,000 keys moved
29,662, exactly what `Ring` predicts.

**Latency while adding a node.** 16 closed-loop clients on keys that move and
16 on keys that don't (half GET, half SET, 64-byte values). Percentiles in ms,
over requests that started during `add-node`, corrected for coordinated
omission:

| Keys | Moved | Change took | Moving p50 / p99 | Not moving p50 / p99 |
|---:|---:|---:|---|---|
| 10,000 | 2,896 | 6 ms | 8.2 / 11.0 | 0.18 / 0.90 |
| 100,000 | 29,662 | 41 ms | 40 / 63 | 0.18 / 4.8 |
| 1,000,000 | 297,011 | 470 ms | 251 / 481 | 0.18 / 49 |

Outside the change, both groups sit at p50 0.28 ms and p99 about 0.44 ms.
Moving keys stall for the whole freeze, about 1.4 to 2.1 µs per moved key, and
recover at once. Unmoved keys are barely touched up to 100,000 keys. At a
million, the two whole-key-space scans in `PREPARE` and `COMMIT` show up in
their p99.

**Router overhead.** `redis-benchmark -t set,get -n 200000 -r 100000 -d 64`,
no pipelining, median of three runs:

| Target | SET req/s (50 clients) | GET req/s (50 clients) | p50, 1 client |
|---|---:|---:|---:|
| micro-redis | 240,400 | 238,900 | 15 µs |
| one `mrc-node`, direct | 237,000 | 236,400 | 15 µs |
| router → 1 node | 114,700 | 115,900 | 31 µs |
| router → 3 nodes | 117,400 | 117,000 | 31 µs |

The ownership check costs 1 to 2%, within run-to-run noise. The router halves
throughput and adds about 16 µs per request: one more loopback round trip plus
parsing to find the key. Benchmark, router and nodes share the same cores, and
3 nodes do no better than 1, so the router is the bottleneck here.

| | |
|---|---|
| ![Balance](experiments/plots/balance.png) | ![Movement](experiments/plots/movement.png) |
| ![Latency during a migration](experiments/plots/migration-latency.png) | ![Router overhead](experiments/plots/router-overhead.png) |

To reproduce, run `./experiments/run-all.sh` after `./scripts/build.sh`. It
takes about 4 minutes. The individual scripts are `ring.sh`,
`migration-latency.sh`, `router-overhead.sh` and `plot.sh`.

## Development checks

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./scripts/build.sh
./scripts/check.sh static && ./scripts/check.sh one-router && ./scripts/check.sh full
```

`crates/tests` starts whole clusters inside the test process, so
`cargo test` needs no running cluster and no free well-known ports.

## Where AI got it wrong

An AI assistant helped write this code. These were its mistakes that mattered.

**An error for a write to a node that had just been stopped.** It suggested
returning an error when a router's connection drops after a write was sent,
and listing removed-then-stopped nodes as a narrow known limitation. The window
actually stays open until the router hears about the removal: a client saw
`ERR storage node 127.0.0.1:7001 is unreachable` about 20 ms after
`remove-node` returned. `check.sh full` had passed three times in a row, then
failed in 2 of 5 runs, and a deterministic test that removes a node, stops it
and writes through a stale router failed every time. Simply retrying would
have risked a doubled `RPUSH`. The fix makes a leaving node flush every write
reply before its removal completes, so the router can prove a lost write never
ran.

**A stress test that avoided the bug.** It suggested 64 clients at 8,000
requests/s to hunt the race. At that rate a router is refused within
milliseconds and catches up before the node stops, so 65 removals passed on
code already known to be broken. At 200 requests/s the old code failed 3 of 3
runs and the fixed code passed 5 of 5.

**A latency figure that hid the stall.** It reported the plain p50 of moving
keys during `add-node`: 0.37 ms during a 503 ms freeze. A closed-loop client
that is waiting sends nothing, so each stall counted once. Counting the raw
data showed exactly 16 stalled requests, one per client. The first correction
was also wrong: it lowered the p50 *before* the change, where it should change
nothing. The tables above use the fixed correction.

**A test helper that ran out of ports.** It opened and cleanly closed a new
connection per request in loops of hundreds, leaving about 12,500 sockets in
`TIME_WAIT` against macOS's 16,384 ephemeral ports. Connects failed with
`EADDRNOTAVAIL`, which looked like a rare migration race. Running the suite 20
times (7 failures) and counting sockets with `netstat` found it. Tests now
reuse one connection and close with a reset, and 30 of 30 runs passed.
