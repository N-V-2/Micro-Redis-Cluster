# Micro-Redis Cluster

A sharded, Redis-compatible key-value store in Rust on tokio. Keys are spread
over storage nodes with a consistent-hash ring, clients talk plain RESP2 to
any of several routers (`redis-cli` works), and one coordinator owns the ring.

Supported commands: `GET`, `SET`, `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`,
`EXISTS` (any number of keys), `PING` and `SELECT 0`. There is one database.

## Architecture

```
            redis-cli / clients (RESP2)
                 │            │
           ┌─────▼────┐  ┌────▼─────┐
           │ router   │  │ router   │   mrc-router: routes each command
           │ :6379    │  │ :6380    │   to the node that owns its key
           └─┬──┬──┬──┘  └─┬──┬──┬──┘
             │  │  │       │  │  │
        ┌────▼┐┌▼───┐┌▼────┐            mrc-node: holds the data
        │7001 ││7002││7003 │            (Micro-Redis plus NODE.* commands)
        └─────┘└────┘└─────┘
             ▲      CLUSTER.RING
        ┌────┴─────────────┐
        │ coordinator 7000 │◄── cluster-ctl
        └──────────────────┘   mrc-coordinator: the authoritative ring
```

Four programs, all separate processes talking RESP2 over TCP. They work the
same whether they run on one machine or several.

- **Storage nodes** hold the data and decide for themselves which keys they
  serve. They refuse everything else.
- **Routers** speak RESP2 to clients and forward each command to the key's
  owner. They keep no data, only a copy of the ring that may be out of date, so
  any number of them can run at once.
- **The coordinator** owns the authoritative ring and runs membership changes,
  one at a time. It isn't on the path of client commands.
- **`cluster-ctl`** is the operator's tool: `add-node`, `remove-node` and
  `status`, all answered by the coordinator.

| Crate | Binary | Role |
|---|---|---|
| `crates/common` | (library) | The hash ring and small networking helpers |
| `crates/node` | `mrc-node` | Storage node: the reference Micro-Redis key space plus internal `NODE.*` commands |
| `crates/router` | `mrc-router` | Client-facing: answers `PING`/`SELECT`, forwards everything else to the key's owner |
| `crates/coordinator` | `mrc-coordinator` | Holds the ring and its epoch, and answers `CLUSTER.*` commands |
| `crates/cluster-ctl` | `cluster-ctl` | Operator CLI, talks to the coordinator |
| `crates/tests` | (tests only) | In-process integration tests: whole clusters on ephemeral ports |
| `experiments` | `ring-stats`, `migration-load` | Measurements; see [Experiments](#experiments) |

The node, router and coordinator are each a library with a thin `main.rs`, so
the integration tests can run them inside one process.

### The ring

A key's position is the 64-bit xxh3 hash of its raw bytes, seed 0. Each
storage node gets `--vnodes` positions (100 by default), at
`xxh3("<host:port>#<i>")` for `i` in `0..vnodes`. A key belongs to the node
holding the first position at or after the key's own, wrapping past the top.
There are no fixed hash slots.

The ring is a pure function of the vnode count and the set of node addresses,
so two processes that agree on those agree on the owner of every key. Between
processes only that is sent, together with an epoch number that versions the
ring: `CLUSTER.RING` replies `[epoch, vnodes, node, node, ...]`.

### Routing

A router fetches the ring from the coordinator when it starts, retrying until
the coordinator answers. Then, for each client request:

- `PING` and `SELECT` are answered by the router. `SELECT 0` succeeds and any
  other index is an error, since there is only one database.
- `GET`, `SET`, `RPUSH`, `LPUSH`, `LRANGE` and `LLEN` are forwarded byte for
  byte to the key's owner, and the owner's reply goes back unchanged
  (including errors such as `WRONGTYPE`).
- `EXISTS k1 k2 ...` is split by owner. Each owner receives one `EXISTS` with
  its own keys, and the router returns the sum. A repeated key goes to the
  same owner every time, so it is counted every time, as in Redis.
- Arity and syntax errors are caught by the router and never forwarded.

Each client connection has its own connection to each storage node, opened
when first needed. One client's commands therefore reach a node in the order
they were sent, and a slow client never blocks another. A node may refuse a
command because the router's ring is out of date; the router then catches up
and retries, as described in [Ownership checks and stale
routers](#ownership-checks-and-stale-routers). If a node connection fails
after a write was sent, the write is retried only if the node has been removed
from the ring, which proves it never ran (see [Writes to a node that was just
stopped](#writes-to-a-node-that-was-just-stopped)). Otherwise the client gets
an error, because the node may have applied the write and re-running an
`RPUSH` would duplicate its values. The next command opens a fresh connection.

### Internal commands

| Process | Command | Reply |
|---|---|---|
| coordinator | `CLUSTER.RING` | `[epoch, vnodes, node, ...]` |
| coordinator | `CLUSTER.STATUS` | the report `cluster-ctl status` prints |
| coordinator | `PING` | `PONG` |
| coordinator | `CLUSTER.ADDNODE <addr>` / `CLUSTER.REMOVENODE <addr>` | a one-line summary, once the change has finished |
| node | `NODE.KEYCOUNT` | number of keys the node holds |
| node | `NODE.STATE`, `NODE.PREPARE`, `NODE.IMPORT`, `NODE.COMMIT` | see [Messages](#messages) |

Live membership changes (`cluster-ctl add-node` / `remove-node`) follow the
protocol described in the next section.

## Migration protocol

Membership changes use **freeze, copy, flip**, where the frozen set is exactly
the keys whose owner changes. A frozen key can't change, so its snapshot is
final as soon as it is taken, and there is no catch-up phase to get wrong. At
every instant at most one node is willing to serve a given key. While a key is
being copied, no node serves it and commands on it stall. Keys that aren't
moving are never frozen and never refused.

### Node state and the ownership check

```
Stable { epoch, ring }
Moving { epoch, ring, next_epoch, next_ring }
```

A fresh node starts as `Stable { epoch: 0, ring: empty }` and owns nothing.

The ownership state sits behind one mutex. Every client command takes it, runs
the ownership check, executes against the key space, and only then releases
it. Command execution is synchronous, so the lock is never held across an
`.await`. This makes "check + execute" atomic with respect to `PREPARE` and
`COMMIT`, and the correctness argument below depends on it. It costs nothing
in throughput, because the key space already serialises every operation on a
single mutex.

The check uses the key's ring position, not whether the key exists, so a `SET`
that would create a key in a moving range is refused too:

| State  | `ring.owner(k) == self` | `next_ring.owner(k) == self` | Result |
|--------|------|------|--------|
| Stable | yes  | n/a  | serve |
| Stable | no   | n/a  | `-MOVED <epoch>` |
| Moving | yes  | yes  | serve (not moving) |
| Moving | yes  | no   | `-TRYAGAIN <next_epoch>` (frozen, outgoing) |
| Moving | no   | either | `-MOVED <epoch>` (incoming keys stay refused until `COMMIT`) |

A refusal is returned *instead of* executing, so **a refused command never
took effect**. That is what makes it safe for a router to retry a refused
`RPUSH`. A multi-key `EXISTS` is refused as a whole if any of its keys would
be.

### Coordinator state

The coordinator holds the published `epoch` and `ring`, plus the change in
progress (kind, address, epochs, phase, keys copied) for `cluster-ctl status`.
Membership changes are serialised by an async mutex: a second `add-node` or
`remove-node` waits its turn, and its `cluster-ctl` blocks until both changes
have finished.

Invariant **C**: the coordinator's published epoch is at least every node's
committed epoch. It holds because the coordinator publishes `e'` before it
sends any `COMMIT` for `e'`.

### Messages

All messages are RESP2 arrays of bulk strings.

| Message | From → to | Effect | Reply |
|---|---|---|---|
| `NODE.PREPARE <e> <e'> <vnodes> <node>...` | coordinator → every node in the old and new rings | Under the lock: require `Stable { epoch: e }` (or a fresh node at epoch 0), become `Moving { e, ring, e', ring' }`, and snapshot every held key with `ring.owner == self && ring'.owner != self`. Freezing and snapshotting happen in one critical section. | the snapshot: an array of `[key, "string", value]` / `[key, "list", [items...]]` |
| `NODE.IMPORT <e'> <key> S <value> <key> L <n> <item>... ...` | coordinator → each destination | Require `Moving { next_epoch: e' }` and that every key is incoming here (`ring.owner != self && ring'.owner == self`), then store each key, replacing any existing value. A batch with a key that isn't incoming is rejected whole. | `OK` |
| `NODE.COMMIT <e'>` | coordinator → every node in the old and new rings | Under the lock: become `Stable { e', ring' }`, then delete every held key with `ring'.owner != self`. A node that isn't in `ring'` then waits until the replies to all its writes are in their sockets. | `OK` |
| `NODE.STATE` | coordinator, before a change | none | `[epoch, next_epoch or -1, keycount, own address]` |

Every message is idempotent, so the coordinator can resend after a connection
error:

- A repeated `PREPARE` for the epoch a node is already moving to returns the
  same snapshot, because frozen keys can't have changed.
- `IMPORT` replaces whole values.
- `COMMIT` for the node's current epoch returns `OK`.

A `PREPARE` or `COMMIT` for any other epoch can only be a bug, so the node
returns an error and the coordinator logs it and stops the change.

A message that arrives *late* (the coordinator timed out on one connection,
resent on another, and the change went on to commit) finds the node at
`Stable { e' }`. `PREPARE` and `IMPORT` require a different state, so the
late copy is refused and has no effect.

The coordinator relays the data itself: the `PREPARE` reply becomes the
`IMPORT` request. Nodes stay purely request/response and all orchestration is
in one place, at the cost of one extra hop for the bytes.

### One change, step by step

`add-node N` takes the ring from `R_e` to `R_e' = R_e + N`, with `e' = e + 1`:

0. The coordinator takes the change mutex, checks that `N` is not in `R_e`,
   and sends `NODE.STATE` to every node in `R_e ∪ {N}`. Each must answer, not
   be in the middle of a change, and call itself by the address on the ring
   (otherwise it could never find itself there). Members must be at `e`. `N`
   must hold no keys and be either fresh (epoch 0) or at `e` (a node removed
   at `e` and still running). A failed check refuses the change before
   anything has changed, so step 1 can never be rejected.
1. `NODE.PREPARE e e' ring'` goes to every node in `R_e ∪ {N}`, in parallel.
   Each old node freezes and returns its keys that now belong to `N`. `N` goes
   from `Stable { 0 }` to `Moving { 0, empty, e', ring' }`, with an empty
   snapshot.
2. `NODE.IMPORT e' <every returned key>` goes to `N`, in batches.
3. Once every `IMPORT` is acknowledged, the coordinator publishes
   `(e', ring')`, and `CLUSTER.RING` starts returning `e'`.
4. `NODE.COMMIT e'` goes to every node in `R_e ∪ {N}`, in parallel. Each old
   node becomes `Stable { e' }` and deletes the keys it gave away. `N` becomes
   `Stable { e' }` and starts serving. A node that is leaving the ring answers
   only once the replies to all the writes it executed are in their sockets.
5. Once every `COMMIT` is acknowledged, the coordinator clears the change,
   releases the mutex and replies with a one-line summary, and `cluster-ctl`
   exits 0.

The change runs in its own task, so a `cluster-ctl` that is interrupted
can't stop it halfway through.

`remove-node X` works the same way, with `R_e' = R_e − X`. `X` is the only
source and the remaining nodes are the destinations. The coordinator refuses
to remove a node that isn't a member or is the last one. After step 4, `X`
holds no keys and refuses everything with `MOVED e'`, so it can be shut down
safely.

**Bootstrap.** Storage nodes start fresh and own nothing. When the
coordinator starts, it brings its `--node`s in with the same steps, as a
change from epoch 0 and an empty ring to epoch 1: every snapshot is empty, so
it is just `PREPARE 0 1` and `COMMIT 1`. The coordinator binds its port first
but only accepts connections after the bootstrap, so no router or
`cluster-ctl` ever sees epoch 0. If a node isn't fresh (for example, the
coordinator was restarted while its nodes kept running), the coordinator
exits at once with an error naming the node and its epoch, and takes over
nothing. A node that doesn't answer gets 10 seconds, after which the
coordinator exits too. `start-cluster.sh` waits until the coordinator
actually answers, and stops with the coordinator's log if it exited instead.

One key `k` moving from `A` to `N`:

```
            A (old owner)               N (new owner)            who serves k
 t0  Stable{e}  serves k           Stable{0}  MOVED 0            A
 t1  PREPARE: freeze + snapshot k                                nobody
     (A: TRYAGAIN e')
 t2                                PREPARE: Moving{0 → e'}       nobody
 t3                                IMPORT k = latest value       nobody (N: MOVED 0)
 t4  coordinator publishes e'
 t5  COMMIT: Stable{e'}, drop k                                  nobody (A: MOVED e')
 t6                                COMMIT: Stable{e'}            N
```

`t1` and `t2` can happen in either order, and so can `t5` and `t6`. Every
ordering is safe. The causal chain that matters is: **`A` freezes `k` → `A`'s
snapshot → `IMPORT` at `N` acknowledged → coordinator sends `COMMIT` → `N`
serves `k`**.

### Why no acknowledged write is lost

Only a node that executed a write can acknowledge it. A node executes a write
to `k` only if, at that moment and under its lock, it serves `k`.

The argument is by induction over changes. Suppose that before change `e → e'`
the state held by `A = owner_e(k)` reflects every acknowledged write to `k`.

- If `k` doesn't move, `A` keeps serving it throughout and nothing changes.
- If `k` moves to `B`, every write `A` executed on `k` ran before `A`'s
  `PREPARE` took the lock, because after `PREPARE` `A` never serves `k` again
  (first `TRYAGAIN`, then `MOVED`). The snapshot is taken in that same critical
  section, so it reflects all of those writes. `B` stores the snapshot before
  acknowledging `IMPORT`, and serves `k` only after `COMMIT`, which the
  coordinator sends only after every `IMPORT` is acknowledged. So every write
  `B` executes on `k` builds on a state that already includes the earlier
  ones. `A` deletes `k` only at its own `COMMIT`, by which time `B` already
  holds the copy.

The next change starts only after every node has acknowledged `COMMIT`, so the
hypothesis holds again at `e'`. Once the cluster is quiet, a read reaches the
current owner and sees the write, or a later one.

For lists, the snapshot carries the whole list, and pushes at `B` append to
it. No push is applied twice: each attempt a router makes is either refused,
and so not executed, or executed and answered. An attempt that ends in a
connection error is retried only if it can't have executed.

### Why no key is served by two nodes

A node serves `k` only if its committed ring maps `k` to it and `k` isn't
outgoing in a pending move.

Between changes, every node is `Stable` at the same epoch, because step 5
waits for every `COMMIT`. So exactly one node serves `k`. During a change:

- **`k` not moving:** its old and new owner are the same node, and no other
  node owns `k` under either ring.
- **`k` moving from `A` to `B`:** `A` serves `k` only before its `PREPARE` and
  `B` only after its `COMMIT`, and `A`'s `PREPARE` causally precedes `B`'s
  `COMMIT`. The two intervals don't overlap.
- **A fresh node** (empty ring) and **a removed node** (ring without itself)
  serve nothing.

### Ownership checks and stale routers

The node is the only authority on whether it serves a key. Routers don't send
their epoch with commands: if a node owns `k` under its own lock and hasn't
frozen it, it is the unique server of `k`. Serving the command is then correct
whatever the router believed, so commands stay byte-for-byte what the client
sent. A router's epoch decides only where it sends a command.

A router handles a refusal like this:

```
loop:
    view  = current view (one consistent snapshot)
    owner = view.ring.owner(k)
    match send(owner, cmd):
        normal reply                   -> return it
        -MOVED n / -TRYAGAIN n         -> if n > router's current epoch: refresh the ring
                                          sleep(backoff); continue
        connect failed (nothing sent)  -> refresh the ring; sleep(backoff); continue
        I/O error after sending        -> read:  refresh the ring; sleep(backoff); continue
                                          write: fetch the ring again; if the node is
                                                 gone from it: sleep(backoff); continue
                                                 else return an error (outcome unknown)
```

The refusal's epoch is compared with the router's *current* epoch rather than
the one the attempt used, so a connection that was refused just after another
connection refreshed doesn't fetch the ring again. A read (`GET`, `LRANGE`,
`LLEN`, `EXISTS`) that loses its connection is retried, since running it
twice is harmless.

- Backoff starts at 1 ms and doubles up to 20 ms, with no limit on attempts.
  Every change finishes, and a change takes far less than a client's timeout.
- Each router runs at most one ring refresh at a time, and other connections
  that hit a refusal wait for its result. A refresh never replaces the view
  with an older epoch.
- If any part of a split `EXISTS` is refused, the router refreshes and redoes
  the whole `EXISTS`. It is read-only, so repeating it is harmless.
- One client's commands are handled one at a time, so retries never reorder
  them.

How the races play out:

1. **A write reaches the old owner during the copy.** If it arrives after
   `PREPARE`, it gets `TRYAGAIN e'` and isn't executed. The router backs off
   and retries, and after the flip the write lands at `B` exactly once. If it
   arrived just before `PREPARE`, it was executed and is in the snapshot.
2. **A write through a stale router after the flip.** `A` has committed and
   answers `MOVED e'`. By invariant C, the router's refresh returns at least
   `e'`, so the retry goes to `B`. If `A` hasn't committed yet, the router gets
   `TRYAGAIN`, its refresh may still return `e` (publishing is step 3), and it
   keeps retrying `A` until `A` commits. That wait is bounded by the change
   itself.
3. **A router paused (SIGSTOP) mid-request.** When the router stopped doesn't
   matter. What matters is when the node *processes* the bytes, and the node
   decides under its own lock at that moment:
   - If the command was executed before the pause, it was executed before
     `A`'s `PREPARE`, so it is in the snapshot and the reply waiting in the
     socket is truthful.
   - If it hadn't been processed yet, `A` handles it whenever it reads it:
     before `PREPARE` it is served and copied, after `PREPARE` it is refused
     and retried.
4. **Two routers on different epochs.** `R1` (at `e'`) sends `k` to `B`, and
   `R2` (at `e`) sends `k` to `A`. Before the flip, `A` serves and `B` refuses
   with `MOVED e`, so `R1` backs off. After the flip, `B` serves and `A`
   refuses, so `R2` refreshes. Real-time order is preserved: everything `A`
   acknowledged came before the freeze, and everything `B` acknowledges comes
   after the commit.
5. **A router several epochs behind.** Every node it reaches refuses with its
   own epoch. By invariant C, one refresh catches the router up completely.
6. **A destination gets traffic before `COMMIT`** (from a router that
   refreshed after step 3). It answers `MOVED <old epoch>`. That epoch is no
   newer than the router's, so the router doesn't refresh. It backs off and
   retries until the destination commits.
7. **Two membership changes requested at once.** The second waits for the
   coordinator's change mutex, so changes never overlap.
8. **A write to a node that was removed and stopped**, through a router that
   hasn't heard of the removal. See the next section.

Each race has a test. Races 1 to 6 and 8 are played out step by step in
`crates/tests/tests/races.rs`: a test coordinator sends `PREPARE`, `IMPORT`
and `COMMIT` one at a time, and real routers and nodes talk over TCP in
between, so the test can check that a request on a moving key is still
waiting, and that a key that isn't moving is served at once. Race 7 is
`two_changes_at_once_run_one_after_the_other` in
`crates/tests/tests/membership.rs`, next to a test that pushes through two
routers while a node is added and another removed, then checks that every
acknowledged push is in its list exactly once. At the node level,
`crates/node/src/tests.rs` covers every row of the ownership table and runs
every order in which the coordinator's messages can reach two nodes,
checking after each step that at most one node serves the moving key.

### Writes to a node that was just stopped

`remove-node X` returns and the operator stops `X`. A router that still has the
old ring sends a write over its open connection to `X`, and the connection is
dead. The router can't tell "never ran" from "ran, but the reply was lost" by
looking at the socket, so `X` makes the second case impossible:

- `X` counts the writes it has executed whose replies aren't flushed to the
  socket yet. The count goes up under the ownership lock, together with the
  execution, and down after the flush. When `X` is leaving, it answers
  `COMMIT` only at zero. After `PREPARE` a leaving node executes nothing, so the
  count can only fall. A node that stays doesn't wait.
- A router whose write lost its connection fetches the ring with a request that
  starts after the loss. An answer already on its way could predate the
  removal, so it isn't reused. If `X` is gone from the ring, the write is
  retried. If it isn't, or the coordinator can't be reached, the client gets an
  error.

Suppose `X` executed the write. That was before `PREPARE`, and `X` was stopped
only after its `COMMIT` was acknowledged, so after the reply was in the socket.
A router has one request in flight per connection, so `X` had nothing unread
when it exited, and the reply reaches the router before the end of the stream.
The router would have seen a reply, not a lost connection. So a write that was
lost with a removed node never ran, and retrying it is safe.

`crates/node/src/tests.rs` covers the wait in `COMMIT`, `crates/router/src/tests.rs`
the retry decision and the stale fetch, and `crates/tests/tests/races.rs` the
whole sequence with a node that is really shut down.

### Known limitations

- **A node restarted at the same address.** If a node is removed, stopped,
  restarted and added again at the same address before a stale router notices,
  a write lost with the old process is answered with an error, because the
  address is on the ring again. It costs availability, never correctness.
- **A dropped connection during a removal.** If the network broke a router's
  connection to a leaving node between the new ring being published and the
  node's `COMMIT`, a write could be retried although it ran. The protocol
  assumes connections to live nodes don't break.
- **The stall lasts for the whole copy.** All moving keys freeze together from
  `PREPARE` to `COMMIT`. With small data sets that takes milliseconds. With
  much more data, moving one vnode arc at a time would bound the stall, at the
  cost of finer-grained epochs.
- **No abort path.** Once `PREPARE` is sent, the coordinator only moves
  forward, resending idempotent messages until they succeed. This relies on
  nodes not crashing and the network eventually delivering. All validation
  happens before the first `PREPARE`.
- **A node added to the cluster must be empty.** A fresh node at epoch 0
  accepts any `PREPARE`, so the coordinator checks with `NODE.STATE` that it
  holds no keys before starting. A node removed earlier can rejoin only while
  the cluster is still at the epoch it was removed at. Otherwise it has to be
  restarted, so that it starts empty at epoch 0.
- **`PREPARE` and `COMMIT` walk the whole key space under the node's lock.**
  To find the keys that move, a source node checks every key it holds, and at
  `COMMIT` it deletes the ones it gave away, both inside the critical section
  that every command takes. For that long, commands on *every* key of that
  node wait, not just the moving ones. Each pause is 2 to 6 ms at 100,000
  keys, but 35 to 60 ms at 1,000,000 keys (see
  [Latency during a migration](#latency-during-a-migration)). Indexing keys
  by vnode arc would make both steps proportional to the moving keys only.
- **One lock for check + execute** serialises each node's commands. The key
  space already does that, but sharding it later would mean revisiting the
  argument above.

## Running it

### Build

Requires a recent stable Rust toolchain.

```sh
git clone --recursive <this repo>   # or: git submodule update --init --recursive
./scripts/build.sh                  # release build, also builds mrc-check and micro-redis
cargo test --workspace
```

Binaries land in `target/release/`.

### Start a cluster

```sh
./scripts/start-cluster.sh
```

This starts a coordinator on 7000, storage nodes on 7001–7003 and routers on
6379 and 6380, all on 127.0.0.1, then prints `cluster-ctl status`. Logs and
pid files go to `run/`. Stop everything with `./scripts/stop-cluster.sh`.

Settings live in `scripts/env.sh` and can be overridden from the environment,
e.g. `MRC_VNODES=10`, `MRC_NODE_PORTS="7001 7002 7003 7004"`,
`MRC_ROUTER_PORTS="6379"`.

**macOS:** port 7000 is usually taken by AirPlay Receiver, which accepts
connections and never answers. Either turn it off (System Settings → General →
AirDrop & Handoff) or move the coordinator:

```sh
export MRC_COORD_PORT=7070
./scripts/start-cluster.sh
```

and pass `--coordinator 127.0.0.1:7070` to `cluster-ctl` below.

To run the processes by hand instead:

```sh
target/release/mrc-node --port 7001 &
target/release/mrc-node --port 7002 &
target/release/mrc-coordinator --port 7000 --vnodes 100 \
    --node 127.0.0.1:7001 --node 127.0.0.1:7002 &
target/release/mrc-router --port 6379 --coordinator 127.0.0.1:7000 &
```

Start the nodes before the coordinator: it brings them in at startup and
gives up if one hasn't answered within 10 seconds. The nodes must be fresh;
to restart the coordinator, restart its nodes too. A node finds its
keys by looking for its own address on the ring, which defaults to
`BIND:PORT`. If the coordinator knows it by another name, or it binds
`0.0.0.0`, pass that name with `--advertise HOST:PORT`. The coordinator
refuses to add a node that gives a different name.

Every binary takes `--help`.

### Use it with redis-cli

Any router will do, and they all see the same data:

```console
$ redis-cli -p 6379 set greeting hello
OK
$ redis-cli -p 6380 get greeting
"hello"
$ redis-cli -p 6379 rpush jobs a b c
(integer) 3
$ redis-cli -p 6380 lrange jobs 0 -1
1) "a"
2) "b"
3) "c"
$ redis-cli -p 6379 exists greeting jobs missing
(integer) 2
```

### cluster-ctl

```console
$ target/release/cluster-ctl status
epoch: 1
vnodes per node: 100
storage nodes: 3
  127.0.0.1:7001  57 keys
  127.0.0.1:7002  54 keys
  127.0.0.1:7003  39 keys
total keys: 150
change in progress: none
```

To add a node, start a fresh one and hand its address to `add-node`.
`start-node.sh` picks a free port from 7101 up and prints the address:

```console
$ addr=$(./scripts/start-node.sh)
$ target/release/cluster-ctl add-node "$addr"
add-node 127.0.0.1:7101: done, epoch 2, 40 key(s) moved
$ target/release/cluster-ctl status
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

To remove one, `remove-node` it and stop it only once that has returned:

```console
$ target/release/cluster-ctl remove-node 127.0.0.1:7002
remove-node 127.0.0.1:7002: done, epoch 3, 40 key(s) moved
$ ./scripts/stop-node.sh 127.0.0.1:7002
```

`add-node` and `remove-node` exit 0 only once the change has finished: every
key is on its new owner, and every other node has dropped its copy. They wait
as long as the change takes. A change that can't be made (an address that is
already a member, a node that doesn't answer or isn't empty, the last node)
is refused before anything changes, with exit status 1 and the reason. One
change runs at a time; a second one waits for the first.

While a change is running, `status` shows what it is doing and how far it
has got, and lists the joining or leaving node. Example output (part of it,
partway through copying; the numbers are illustrative):

```
  127.0.0.1:7101  12 keys  (joining)
total keys: 162
change in progress: add-node 127.0.0.1:7101 (epoch 1 -> 2): copying keys, 12 of 40 keys copied
  (until the switch, keys being moved are counted on both nodes)
```

The phases are `checking the nodes`, `freezing the keys that move`, `copying
keys` and `switching to the new ring`.

`--coordinator` defaults to `127.0.0.1:7000`. `status` gives up after 30
seconds if nothing answers, so a wrong address fails instead of hanging.

### mrc-check

`mrc-check` runs many concurrent clients against the routers, records every
request and reply, and checks the history for lost writes and lists that don't
add up. `scripts/check.sh` wraps it:

```sh
./scripts/check.sh smoke       # mrc-check against a single reference micro-redis
./scripts/check.sh static      # restarts the cluster; both routers, traffic only
./scripts/check.sh one-router  # restarts the cluster; one router, add a node, then remove one
./scripts/check.sh full        # restarts the cluster; both routers, one paused while a node is added
```

`one-router` runs for 60 seconds: after 5 seconds it starts a node and adds
it, 5 seconds later it removes `127.0.0.1:7001` and stops it, and the clients
keep going until the end. It fails on any lost write, and on any error or
timeout a client sees.

`full` runs the same schedule with clients on both routers, and also sends
`SIGSTOP` to the router on 6380 just before the add and `SIGCONT` 2 seconds
later. The paused router wakes up with a ring one epoch old and requests
already sitting in its sockets: they go to the old owner, get `MOVED`, and are
retried after a refresh (race 3 and race 2 above). Clients of that router see
the pause as about 2 seconds of extra latency, never as an error.

`--strict` additionally fails on stale reads and on list contents or lengths
that a linearizable store couldn't have returned. The cluster doesn't promise
linearizability, but `full --strict` passes as well: a moving key is refused,
not served, between `PREPARE` and `COMMIT`, so in practice reads don't go
back in time across a move.

Extra arguments go to `mrc-check run`, e.g. `./scripts/check.sh static
--duration 1m`. Histories are saved in `run/history/` and can be re-checked
with `target/release/mrc-check check run/history/<file>.jsonl`.

The scripts honour the same settings as `start-cluster.sh`. If port 7000 is
taken (macOS), move the coordinator for the checks too:

```sh
MRC_COORD_PORT=7070 ./scripts/check.sh full
```

`full` removes a single node, so it rarely catches a problem in how a node
leaves. Repeating the changes at a low request rate does. Low traffic is the
hard case, because a router that is idle doesn't find out that its ring is old:

```sh
./scripts/check.sh full --schedule "add,sleep:400ms,remove,sleep:400ms" \
    --repeat --duration 60s --clients 16 --rate 200
```

To run `mrc-check` directly against a running cluster, with the default
schedule (change the coordinator's port if you moved it):

```sh
target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node ./scripts/start-node.sh --stop-node ./scripts/stop-node.sh \
  --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7000' \
  --router-pid @run/router-6380.pid
```

With `--schedule ""` instead of the last four lines it only sends traffic, for
when you run `cluster-ctl` yourself.

### Tests

```sh
cargo test --workspace
```

| Where | What it covers |
|---|---|
| `crates/common` | ring placement and ownership, message encoding |
| `crates/node` | every row of the ownership table, every order of the coordinator's messages at two nodes, the wait in `COMMIT` |
| `crates/router` | routing, splitting `EXISTS`, refreshes, when a lost write may be retried |
| `crates/tests` | whole clusters (nodes, coordinator, routers) inside the test process on ephemeral ports: the races played out step by step, and live adds and removes under load |
| `experiments` | the percentile and coordinated-omission arithmetic |

See the end of [Ownership checks and stale routers](#ownership-checks-and-stale-routers)
for which test covers which race.

## Experiments

Everything here runs on one machine (Apple M4, 10 cores), with the cluster
from `start-cluster.sh`: three storage nodes, 100 vnodes each, unless noted.
Keys are `key:0`, `key:1`, .... To reproduce:

```sh
./scripts/build.sh
./experiments/run-all.sh     # about 4 minutes; or run the scripts one by one:
./experiments/ring.sh                # balance and movement, offline
./experiments/migration-latency.sh   # starts and stops its own clusters
./experiments/router-overhead.sh     # needs redis-benchmark
./experiments/plot.sh                # installs matplotlib into experiments/.venv
```

Summaries are in `experiments/results/`, plots in `experiments/plots/`.
Per-request latency data goes to `run/experiments/`. `ring-stats` computes
with the same `Ring` the cluster uses. Because vnode positions come from node
addresses, each configuration is measured over 20 address sets, the first
being 127.0.0.1:7001 and up.

### Balance

Keys on the fullest node relative to the average, 200,000 keys
(`results/balance.csv`):

| vnodes | 3 nodes, mean | 3 nodes, worst | 10 nodes, mean | 10 nodes, worst |
|---:|---:|---:|---:|---:|
| 1 | 1.75 | 2.64 | 2.92 | 4.15 |
| 10 | 1.26 | 1.63 | 1.55 | 1.97 |
| 100 | 1.08 | 1.18 | 1.14 | 1.21 |
| 1000 | 1.03 | 1.08 | 1.05 | 1.11 |

![Balance](experiments/plots/balance.png)

With one position per node, arc lengths are as uneven as random points
make them: the fullest of ten nodes holds about three times its share, and
in one address set the emptiest node got 0.24% of its fair share. The
imbalance shrinks roughly as 1/√vnodes. 100 vnodes (the default) keeps every
node within about 20% of the average, and 1000 within about 10%, at the cost
of a bigger ring: 1000 × N entries to search per lookup and to rebuild per
change, which is still small.

### Movement

Fraction of keys that change owner, 100 vnodes, mean over 20 address sets
(`results/movement.csv` also has 10 and 1000 vnodes):

| change | ring | ideal | `hash mod N` |
|---|---:|---:|---:|
| 3 → 4 | 0.255 | 0.250 | 0.747 |
| 4 → 3 | 0.254 | 0.250 | 0.747 |
| 9 → 10 | 0.096 | 0.100 | 0.900 |
| 10 → 9 | 0.103 | 0.100 | 0.900 |

![Movement](experiments/plots/movement.png)

The ring moves only the keys it must: those that land on the new node, or
were on the removed one, so on average 1/N of them. Which keys, and how many
in one particular change, depends on the arcs the joining or leaving node
holds. That spread shrinks with more vnodes: going from 3 to 4 nodes moves
between 0.14 and 0.37 of the keys with 10 vnodes, 0.21 and 0.29 with 100, and
0.24 and 0.27 with 1000. `hash mod N` reshuffles almost everything, (N−1)/N of the keys for N → N−1 and N/(N+1)
for N → N+1, because changing the modulus changes the owner of nearly every
hash. Live, the count matches exactly: adding 127.0.0.1:7101 to the default
cluster with 100,000 keys moved 29,662 keys, the number `Ring` predicts.

### Latency during a migration

`migration-load` loads N keys through a router, runs 16 closed-loop clients
on keys that will move and 16 on keys that won't (half GET, half SET, 64-byte
values), and adds a fourth node 3 seconds in. The two pools are separate
because a closed-loop client that hits a moving key waits for it. Within a
few requests, every client of a shared pool would be parked on some moving
key, and non-moving throughput would fall for reasons that have nothing to do
with the cluster.

Latency in ms during the change, from `results/migration-<keys>.csv`, over
requests that started while `add-node` was running:

| keys | moved | add-node took | moving p50 / p99 / max | not moving p50 / p99 / max |
|---:|---:|---:|---|---|
| 10,000 | 2,896 | 6 ms | 8.2 / 11.0 / 11.1 | 0.18 / 0.90 / 0.98 |
| 100,000 | 29,662 | 41 ms | 40 / 63 / 64 | 0.18 / 4.8 / 6.3 |
| 1,000,000 | 297,011 | 470 ms | 251 / 481 / 490 | 0.18 / 49 / 59 |

Before and after the change, both classes have a p50 of 0.28 ms and a p99 of
0.43 to 0.44 ms at every size.

The p50 and p99 are the `corrected` columns, which account for coordinated
omission. A closed-loop client stuck on a moving key sends nothing else until
it gets its answer, so a stall of any length counts as one slow request per
client. At 1,000,000 keys, only 16 of the 59 moving-key requests in the window
stalled (one per client), and the other 43 got in just before the freeze, so
the plain median is 0.35 ms during a change that blocks these keys for half a
second. The corrected columns add the requests each client would have sent
while it waited, one per median latency, as HdrHistogram does. They answer
"how long does a request sent at a random moment during the change wait?".
The CSVs have both versions.

![Latency during a migration](experiments/plots/migration-latency.png)

- **Moving keys stall for the whole change.** The stalled requests (the orange
  points at the top left of each panel) wait from `PREPARE` to `COMMIT`, plus
  up to 20 ms of router backoff, so a request sent at a random moment waits
  about half the change. The change takes longer the more data moves: 1.4 to
  2.1 µs per moved key here. Afterwards latency goes straight back to normal.
- **Keys that aren't moving are barely affected up to 100,000 keys, but pause
  twice at 1,000,000.** Their median *drops* during the change (0.18 ms
  against 0.28), because the moving-key clients are parked and the machine
  is less busy. The pauses are `PREPARE` at the start and `COMMIT` at the end,
  which walk every key on a source node under that node's lock: 2 to 6 ms each
  at 100,000 keys, and 51 to 59 ms, then 35 to 41 ms, at 1,000,000 (the blue
  clusters at the two ends of the grey band in the bottom panel). See
  [Known limitations](#known-limitations).

### Router overhead

`redis-benchmark -t set,get -n 200000 -r 100000 -d 64`, without pipelining,
median of 3 runs (`results/router-overhead.csv`). `node` is one `mrc-node`
addressed directly, which adds the ownership check but no extra hop:

| target | SET req/s, 50 clients | GET req/s, 50 clients | p50, 1 client |
|---|---:|---:|---:|
| micro-redis | 240,400 | 238,900 | 15 µs |
| node | 237,000 | 236,400 | 15 µs |
| router → 1 node | 114,700 | 115,900 | 31 µs |
| router → 3 nodes | 117,400 | 117,000 | 31 µs |

![Router overhead](experiments/plots/router-overhead.png)

The ownership check costs at most 1 to 2%, about as much as runs differ from
each other. The router halves throughput (−52% for SET, −51% for GET with one
node) and adds about 16 µs to each request: a second loopback round trip, plus
parsing each request to find its key. The benchmark, the router and the nodes
all share the same 10 cores, so the router's own CPU use counts against the
nodes. Spreading the keys over 3 nodes instead of 1 makes little difference,
which suggests that the router, not the node, is the bottleneck. Routers share
nothing but the coordinator's ring, so more of them, with clients spread
across them, should add throughput until the nodes or the cores run out. That
isn't measured here.

The migration numbers were measured with the node that waits for its unsent
replies before acknowledging `COMMIT`. The router numbers were measured just
before that change, which also makes the node flush after every write, so they
don't include its cost.

## Where AI got it wrong

An AI assistant helped write this code. These are its mistakes that mattered.

### An error for writes to a node that was just stopped

- **Suggested:** when a router's connection to a node fails after a write was
  sent, answer the client with an error. A node that had been removed and
  stopped was listed as a known limitation with a narrow window.
- **Why it was wrong:** the window is open for as long as a router hasn't heard
  of the removal. A client saw `ERR storage node 127.0.0.1:7001 is unreachable`
  about 20 ms after `remove-node` had returned. No write was lost, but a
  membership change must not be visible to clients.
- **How it was caught:** `check.sh full` had passed three times in a row, then
  failed in 2 of 5 runs. A test that removes a node, shuts it down and writes
  through a stale router failed every time. Always retrying would have fixed the
  error and could have applied an `RPUSH` twice. Instead, a leaving node
  finishes answering its writes before its removal completes, so a router can
  tell that the lost write never ran (see [Writes to a node that was just
  stopped](#writes-to-a-node-that-was-just-stopped)). One detail would have
  broken that: writing a reply only fills a buffer, so the node has to flush
  before it counts a write as answered. Reading the connection code showed it
  before the fix was written.

### A stress test that avoided the bug

- **Suggested:** stress that window with 64 clients at 8,000 requests per
  second, since more traffic should find more races.
- **Why it was wrong:** at that rate some request is refused within
  milliseconds, so the router catches up before the node stops. Low traffic is
  the hard case.
- **How it was caught:** 65 removals passed on code that the deterministic test
  had just shown to be broken. At 200 requests per second the old code failed 3
  of 3 one-minute runs, with 171 client errors over about 200 removals, and the
  fixed code passed 5 of 5 with none.

### A latency figure that hid the stall it measured

- **Suggested:** report the p50 and p99 of moving keys over the requests that
  closed-loop clients started during `add-node`, and put the low p50 down to "a
  few" requests that got in before the freeze.
- **Why it was wrong:** a client that is waiting sends nothing, so a stall of
  any length counts as one slow request. Moving keys showed a p50 of 0.37 ms
  during a 503 ms freeze, and the early requests were 60 of 76, not a few. It
  also hid the pauses on keys that aren't moving at 1,000,000 keys.
- **How it was caught:** rereading the number against the plot, then counting
  the stalled requests in the raw data: exactly 16, one per client, at every
  size. The first correction was wrong as well. It also added requests that
  waited less than one interval, which showed up as a *lower* p50 before the
  change, where the correction should do nothing.

### A test helper that ran out of ports

- **Suggested:** an integration test helper that opens a new connection for
  every request and closes it normally, in loops of hundreds of requests.
- **Why it was wrong:** every normal close leaves a socket in `TIME_WAIT`, and a
  router opens its own node connections for each client connection. About 12,500
  sockets piled up against macOS's 16,384 ephemeral ports, and connects started
  failing with `EADDRNOTAVAIL`. A single run passed, so it looked like a rare
  race in the migration code.
- **How it was caught:** running the suite 20 times back to back (7 runs
  failed), then counting sockets with `netstat`. Tests now close with a reset
  and reuse one connection per loop, and 30 of 30 runs passed.

One failure is still unexplained. While the 8,000 requests per second stress
run was going, 1 of 20 runs of the test suite failed and its output wasn't
kept. About 14,400 sockets were in `TIME_WAIT` shortly afterwards, so running
out of ports again is the likely cause, but that isn't proven. The next 30 runs
passed.
