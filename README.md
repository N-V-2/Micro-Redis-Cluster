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

Live membership changes (`cluster-ctl add-node` / `remove-node`) are not
implemented yet; the coordinator rejects them with an error.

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
