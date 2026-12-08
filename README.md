# Micro-Redis Cluster

Micro-Redis Cluster is a sharded, in-memory key-value store in Rust on tokio. Clients talk RESP2 to any of several routers, so `redis-cli` just works. Storage nodes hold the data and check ownership on every command. One coordinator owns the consistent-hash ring and runs membership changes while clients keep sending commands.

## Prerequisites

- **Build:** a recent stable Rust toolchain and git. `mrc-check` and the reference Micro-Redis come from the `tools/goms-2026-t1-tools` submodule, which `build.sh` fetches if needed.
- **Run:** macOS or Linux with bash, and `redis-cli` for the examples. Run everything from the repository root.
- **Experiments only:** `redis-benchmark` and Python 3.

## Quick start

```sh
git clone --recursive https://github.com/N-V-2/Micro-Redis-Cluster.git && cd Micro-Redis-Cluster
./scripts/build.sh
./scripts/start-cluster.sh
```

This starts a coordinator (7000), three storage nodes (7001–7003) and two routers (6379, 6380) on 127.0.0.1, then prints `cluster-ctl status`: epoch 1, 100 vnodes per node, no change in progress. Logs and pid files go to `run/`. On macOS, AirPlay Receiver often holds port 7000: `export MRC_COORD_PORT=7070` first and pass `--coordinator 127.0.0.1:7070` to `cluster-ctl`.

Both routers see the same data:

```sh
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting               # "hello"
redis-cli -p 6380 RPUSH jobs a b c
redis-cli -p 6379 LRANGE jobs 0 -1           # a, b, c
redis-cli -p 6379 EXISTS greeting jobs nope  # 2
```

Supported commands: `GET`, `SET`, `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, multi-key `EXISTS` (split by owner and summed), `PING` and `SELECT 0`. There is one database, no authentication and no persistence. `./scripts/stop-cluster.sh` stops everything and **drops all data**. Ports and vnode counts can be overridden through the variables in `scripts/env.sh`.

## Change membership

```sh
ctl() { ./target/release/cluster-ctl --coordinator 127.0.0.1:7000 "$@"; }
addr=$(./scripts/start-node.sh)      # a fresh, empty node on 7101 or the next free port
ctl add-node "$addr"                 # done, epoch 2, N key(s) moved
ctl remove-node 127.0.0.1:7002       # done, epoch 3
./scripts/stop-node.sh 127.0.0.1:7002
ctl status                           # epoch, nodes, keys per node, change in progress
```

`add-node` and `remove-node` exit 0 only once every moved key is on its new owner and the old copies are gone. **Stop a node only after `remove-node` returns.** One change runs at a time; a second waits. A change that can't be made (not empty, already a member, the last node) is refused with exit status 1 before anything changes. During a change, `status` shows its phase and how many keys have been copied.

## Run the checker

`mrc-check` runs concurrent clients through the routers and fails on any lost write, impossible list, error or timeout. `scripts/check.sh` restarts the cluster and runs it:

```sh
./scripts/check.sh static       # both routers, fixed membership
./scripts/check.sh one-router   # add a node, then remove one, under traffic
./scripts/check.sh full         # same, with the 6380 router SIGSTOPped across the add
./scripts/check.sh full --strict
```

Look for `PASS`. Histories are saved in `run/history/`; re-check one with `./target/release/mrc-check check run/history/<file>.jsonl`. `./scripts/check.sh demo` sends traffic for 10 minutes so you can run `cluster-ctl` yourself in another terminal.

## How ownership moves

A key's position is xxh3-64 of its raw bytes (seed 0). Each node has `--vnodes` positions at `xxh3("<host:port>#<i>")`, and a key belongs to the next position clockwise. Adding a node moves only the keys on its new arcs; removing one moves only its own keys. Each ring has an epoch.

A router's ring is **only a hint**. Every node checks ownership under one lock, together with executing the command, and refuses keys it doesn't serve with `-MOVED <epoch>` or, for keys being moved away, `-TRYAGAIN <epoch>`. A refused command never ran, so the router can safely refresh its ring and retry, with backoff and no attempt limit. Clients never see the refusal.

A change from epoch `e` to `e+1` is **freeze, copy, flip**:

1. **Check.** The coordinator asks every node for its state and refuses the change if anything is off.
2. **Freeze.** `NODE.PREPARE` makes each source node stop serving its outgoing keys and snapshot them in the same critical section. Nothing else is frozen.
3. **Copy.** The coordinator sends the snapshots to the new owners with `NODE.IMPORT`. They store them but don't serve them yet.
4. **Publish, then flip.** After every import is acknowledged, the coordinator publishes `e+1`, then sends `NODE.COMMIT`. New owners start serving and old owners delete their copies.

Every write the old owner acknowledged ran before its freeze, so it is in the snapshot, and the new owner serves only after it holds that snapshot. No acknowledged write is lost, and no key is ever served by two nodes. Because `e+1` is published before any commit, one refresh after a `MOVED` brings even a long-paused router fully up to date. If a connection drops after a write was sent, the router retries only when the node has been removed: a leaving node flushes every reply before its removal completes, so the write cannot have run. Otherwise the client gets an error rather than a doubled `RPUSH`.

This assumes nodes don't crash and messages eventually arrive. There is no replication, persistence or crash recovery, and linearizability isn't promised (though `full --strict` passes). Moving keys stall for the whole copy. Unmoved keys don't, apart from short pauses while the source node scans its key space.

## Experiment results

Measured on an Apple M4 (10 cores) with three nodes and 100 vnodes unless noted. Reproduce with `./experiments/run-all.sh` (about 4 minutes).

**Balance and movement.** The fullest node vs the mean over 200,000 keys, and the fraction of keys moved when going from 3 to 4 nodes:

| vnodes | Fullest / mean (3 nodes) | Fullest / mean (10 nodes) | Moved 3 → 4 |
|---:|---:|---:|---:|
| 1 | 1.75 | 2.92 | – |
| 10 | 1.26 | 1.55 | 0.14–0.37 |
| 100 | 1.08 | 1.14 | 0.255 |
| 1000 | 1.03 | 1.05 | 0.24–0.27 |

The ideal is 1/N = 0.25. `hash mod N` moved 0.747 of the keys for the same change.

**Latency while adding a node** (ms, p50 / p99, corrected for coordinated omission). Outside the change, both groups are at about 0.28 / 0.44.

| Keys | Change took | Moving keys | Other keys |
|---:|---:|---|---|
| 10,000 | 6 ms | 8.2 / 11.0 | 0.18 / 0.90 |
| 100,000 | 41 ms | 40 / 63 | 0.18 / 4.8 |
| 1,000,000 | 470 ms | 251 / 481 | 0.18 / 49 |

![p99 latency while a node is added: keys being moved vs all other keys](experiments/plots/migration-summary.png)

**Router overhead.** With `redis-benchmark` and 50 clients, micro-redis did 240k SET/s. One router in front of one node did 115k SET/s and added about 16 µs at p50, which is one extra loopback hop plus parsing. The ownership check alone costs 1–2%.

More plots are in `experiments/plots/`, and the raw data is in `experiments/results/`.

## Development checks

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./scripts/build.sh && ./scripts/check.sh full
```

## Where AI got it wrong

The first router answered with an error whenever its connection dropped after sending a write. The node that had just been removed and stopped was written off as a rare edge case. In fact a stale router kept writing to that node until it heard about the removal: a client saw `ERR storage node 127.0.0.1:7001 is unreachable` about 20 ms after `remove-node` returned. `check.sh full` had passed three times in a row before failing 2 of 5 runs. Load tests at 8,000 requests/s also missed the bug, because routers caught up too quickly; at 200 requests/s it failed every run. Retrying blindly could have applied an `RPUSH` twice. The fix makes a leaving node flush all its write replies before the removal completes, so the router can prove a lost write never ran. A test now stops a removed node and writes to it through a stale router.
