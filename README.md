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

| Crate | Binary | Role |
|---|---|---|
| `crates/common` | (library) | The hash ring and small networking helpers |
| `crates/node` | `mrc-node` | Storage node: the reference Micro-Redis key space plus internal `NODE.*` commands |
| `crates/router` | `mrc-router` | Client-facing: answers `PING`/`SELECT`, forwards everything else to the key's owner |
| `crates/coordinator` | `mrc-coordinator` | Holds the ring and its epoch, and answers `CLUSTER.*` commands |
| `crates/cluster-ctl` | `cluster-ctl` | Operator CLI, talks to the coordinator |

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
they were sent, and a slow client never blocks another. If a node connection
fails, the command is answered with an error and not retried, because the node
may already have applied it (re-running an `RPUSH` would duplicate its values).
The next command opens a fresh connection.

### Internal commands

| Process | Command | Reply |
|---|---|---|
| coordinator | `CLUSTER.RING` | `[epoch, vnodes, node, ...]` |
| coordinator | `CLUSTER.STATUS` | the report `cluster-ctl status` prints |
| coordinator | `PING` | `PONG` |
| node | `NODE.KEYCOUNT` | number of keys the node holds |

Live membership changes (`cluster-ctl add-node` / `remove-node`) follow the
protocol described in the next section. Until it is wired in, the coordinator
rejects them with an error.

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
| `NODE.IMPORT <e'> <key> S <value> <key> L <n> <item>... ...` | coordinator → each destination | Require `Moving { next_epoch: e' }`, then store each key, replacing any existing value. | `OK` |
| `NODE.COMMIT <e'>` | coordinator → every node in the old and new rings | Under the lock: become `Stable { e', ring' }`, then delete every held key with `ring'.owner != self`. | `OK` |
| `NODE.STATE` | coordinator, debugging | none | `[epoch, next_epoch or -1, keycount]` |

Every message is idempotent, so the coordinator can resend after a connection
error:

- A repeated `PREPARE` for the epoch a node is already moving to returns the
  same snapshot, because frozen keys can't have changed.
- `IMPORT` replaces whole values.
- `COMMIT` for the node's current epoch returns `OK`.

A `PREPARE` or `COMMIT` for any other epoch can only be a bug, so the node
returns an error and the coordinator logs it and stops the change.

The coordinator relays the data itself: the `PREPARE` reply becomes the
`IMPORT` request. Nodes stay purely request/response and all orchestration is
in one place, at the cost of one extra hop for the bytes.

### One change, step by step

`add-node N` takes the ring from `R_e` to `R_e' = R_e + N`, with `e' = e + 1`:

0. The coordinator takes the change mutex and checks that `N` is not in
   `R_e`, answers `PING`, and reports `NODE.KEYCOUNT == 0`. A failed check
   refuses the change before anything has changed.
1. `NODE.PREPARE e e' ring'` goes to every node in `R_e ∪ {N}`, in parallel.
   Each old node freezes and returns its keys that now belong to `N`. `N` goes
   from `Stable { 0 }` to `Moving { 0, empty, e', ring' }`, with an empty
   snapshot.
2. `NODE.IMPORT e' <every returned key>` goes to `N`, in batches.
3. Once every `IMPORT` is acknowledged, the coordinator publishes
   `(e', ring')`, and `CLUSTER.RING` starts returning `e'`.
4. `NODE.COMMIT e'` goes to every node in `R_e ∪ {N}`, in parallel. Each old
   node becomes `Stable { e' }` and deletes the keys it gave away. `N` becomes
   `Stable { e' }` and starts serving.
5. Once every `COMMIT` is acknowledged, the coordinator clears the change,
   releases the mutex and replies `OK`.

`remove-node X` works the same way, with `R_e' = R_e − X`. `X` is the only
source and the remaining nodes are the destinations. The coordinator refuses
to remove a node that isn't a member or is the last one. After step 4, `X`
holds no keys and refuses everything with `MOVED e'`, so it can be shut down
safely.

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
and so not executed, or executed and answered. Attempts that end in a
connection error are not retried.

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
        -MOVED n / -TRYAGAIN n         -> if n > view.epoch: refresh the ring
                                          sleep(backoff); continue
        connect failed (nothing sent)  -> refresh the ring; sleep(backoff); continue
        I/O error after sending        -> return an error (the outcome is unknown)
```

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

### Known limitations

- **A removed node that has been shut down.** If a router's cached connection
  to such a node fails after a command was sent, the router can't prove the
  command didn't run, so it reports an error instead of retrying. In practice
  the command almost certainly didn't run: after its `COMMIT` the node refuses
  everything, and anything it executed earlier was answered long before it was
  stopped. This costs availability in a narrow window and never costs
  correctness.
- **The stall lasts for the whole copy.** All moving keys freeze together from
  `PREPARE` to `COMMIT`. With small data sets that takes milliseconds. With
  much more data, moving one vnode arc at a time would bound the stall, at the
  cost of finer-grained epochs.
- **No abort path.** Once `PREPARE` is sent, the coordinator only moves
  forward, resending idempotent messages until they succeed. This relies on
  nodes not crashing and the network eventually delivering. All validation
  happens before the first `PREPARE`.
- **A node added to the cluster must be empty.** A fresh node at epoch 0
  accepts any `PREPARE`, and the coordinator checks `NODE.KEYCOUNT == 0` before
  starting.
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
$ target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
epoch: 1
vnodes per node: 100
storage nodes: 3
  127.0.0.1:7001  39 keys
  127.0.0.1:7002  54 keys
  127.0.0.1:7003  57 keys
total keys: 150
change in progress: none
```

`--coordinator` defaults to `127.0.0.1:7000`. `status` gives up after 30
seconds if nothing answers, so a wrong address fails instead of hanging.

### mrc-check

`mrc-check` runs many concurrent clients against the routers, records every
request and reply, and checks the history for lost writes and lists that don't
add up. `scripts/check.sh` wraps it:

```sh
./scripts/check.sh smoke    # mrc-check against a single reference micro-redis
./scripts/check.sh static   # restarts the cluster; both routers, traffic only
```

Extra arguments go to `mrc-check run`, e.g. `./scripts/check.sh static
--duration 1m`. Histories are saved in `run/history/` and can be re-checked
with `target/release/mrc-check check run/history/<file>.jsonl`.

To run it directly against a running cluster:

```sh
target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --schedule ""
```
