//! `ring-stats`: offline measurements of the hash ring, using the same
//! [`Ring`] the cluster runs on. Prints CSV to stdout.
//!
//! - `balance`: how evenly keys spread over nodes, per vnode count.
//! - `movement`: what fraction of keys changes owner when a node is added or
//!   removed, compared with the ideal and with `hash mod N`.
//!
//! Results depend on the node addresses (they place the virtual nodes), so
//! each configuration is measured over several address sets ("trials"). Trial
//! 0 uses the addresses `start-cluster.sh` uses, 127.0.0.1:7001 and up.

use clap::{Parser, Subcommand};
use mrc_common::ring::key_position;
use mrc_common::Ring;
use mrc_experiments::{key, SplitMix64};

#[derive(Parser)]
#[command(name = "ring-stats")]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Keys per node relative to the average, per node count and vnode count.
    Balance {
        #[arg(long, default_value_t = 200_000)]
        keys: u64,
        #[arg(long, default_value_t = 20)]
        trials: usize,
        #[arg(long, value_delimiter = ',', default_value = "3,10")]
        nodes: Vec<usize>,
        #[arg(long, value_delimiter = ',', default_value = "1,10,100,1000")]
        vnodes: Vec<usize>,
    },
    /// Fraction of keys that change owner when going from N to N+1 nodes and
    /// from N to N-1.
    Movement {
        #[arg(long, default_value_t = 200_000)]
        keys: u64,
        #[arg(long, default_value_t = 20)]
        trials: usize,
        #[arg(long, default_value_t = 10)]
        max_nodes: usize,
        #[arg(long, value_delimiter = ',', default_value = "100")]
        vnodes: Vec<usize>,
    },
}

/// The `n` node addresses of trial `t`.
fn addresses(t: usize, n: usize) -> Vec<String> {
    (0..n)
        .map(|j| format!("127.0.0.1:{}", 7001 + 100 * t + j))
        .collect()
}

/// Index of each key's owner in `nodes`.
fn owners(ring: &Ring, nodes: &[String], positions: &[u64]) -> Vec<usize> {
    positions
        .iter()
        .map(|&p| {
            let owner = ring.owner_at(p).expect("ring is not empty");
            nodes
                .iter()
                .position(|n| n == owner)
                .expect("owner is a node")
        })
        .collect()
}

fn mean(v: &[f64]) -> f64 {
    v.iter().sum::<f64>() / v.len() as f64
}

fn max(v: &[f64]) -> f64 {
    v.iter().copied().fold(f64::MIN, f64::max)
}

fn min(v: &[f64]) -> f64 {
    v.iter().copied().fold(f64::MAX, f64::min)
}

fn balance(positions: &[u64], trials: usize, node_counts: &[usize], vnode_counts: &[usize]) {
    println!(
        "nodes,vnodes,trials,max_over_avg_mean,max_over_avg_worst,min_over_avg_mean,min_over_avg_worst,cv_mean"
    );
    for &n in node_counts {
        for &v in vnode_counts {
            let (mut maxes, mut mins, mut cvs) = (vec![], vec![], vec![]);
            for t in 0..trials {
                let nodes = addresses(t, n);
                let ring = Ring::with_nodes(v, nodes.iter().cloned());
                let mut counts = vec![0u64; n];
                for o in owners(&ring, &nodes, positions) {
                    counts[o] += 1;
                }
                let avg = positions.len() as f64 / n as f64;
                let rel: Vec<f64> = counts.iter().map(|&c| c as f64 / avg).collect();
                let var = rel.iter().map(|r| (r - 1.0).powi(2)).sum::<f64>() / n as f64;
                maxes.push(max(&rel));
                mins.push(min(&rel));
                cvs.push(var.sqrt());
            }
            println!(
                "{n},{v},{trials},{:.4},{:.4},{:.4},{:.4},{:.4}",
                mean(&maxes),
                max(&maxes),
                mean(&mins),
                min(&mins),
                mean(&cvs)
            );
        }
    }
}

fn movement(positions: &[u64], trials: usize, max_nodes: usize, vnode_counts: &[usize]) {
    println!(
        "change,nodes_before,nodes_after,vnodes,trials,ring_mean,ring_min,ring_max,ideal,mod_n"
    );
    let mut rng = SplitMix64::new(42);
    for &v in vnode_counts {
        for n in 1..=max_nodes {
            // add: n -> n+1. The ideal is that only the new node's share moves.
            // remove: n -> n-1 (n >= 2). Only the removed node's keys must move.
            for change in ["add", "remove"] {
                let after = if change == "add" { n + 1 } else { n - 1 };
                if after == 0 {
                    continue;
                }
                let mut fracs = vec![];
                for t in 0..trials {
                    let before_nodes = addresses(t, n.max(after));
                    let (old_nodes, new_nodes) = if change == "add" {
                        // The last address joins.
                        (before_nodes[..n].to_vec(), before_nodes.clone())
                    } else {
                        // A random member leaves.
                        let gone = rng.below(n as u64) as usize;
                        let mut rest = before_nodes.clone();
                        rest.remove(gone);
                        (before_nodes, rest)
                    };
                    let old = Ring::with_nodes(v, old_nodes.iter().cloned());
                    let new = Ring::with_nodes(v, new_nodes.iter().cloned());
                    let moved = positions
                        .iter()
                        .filter(|&&p| old.owner_at(p) != new.owner_at(p))
                        .count();
                    fracs.push(moved as f64 / positions.len() as f64);
                }
                let ideal = if change == "add" {
                    1.0 / after as f64
                } else {
                    1.0 / n as f64
                };
                let mod_n = positions
                    .iter()
                    .filter(|&&p| p % n as u64 != p % after as u64)
                    .count() as f64
                    / positions.len() as f64;
                println!(
                    "{change},{n},{after},{v},{trials},{:.4},{:.4},{:.4},{ideal:.4},{mod_n:.4}",
                    mean(&fracs),
                    min(&fracs),
                    max(&fracs)
                );
            }
        }
    }
}

fn positions(keys: u64) -> Vec<u64> {
    (0..keys).map(|i| key_position(key(i).as_bytes())).collect()
}

fn main() {
    match Args::parse().cmd {
        Cmd::Balance {
            keys,
            trials,
            nodes,
            vnodes,
        } => balance(&positions(keys), trials.max(1), &nodes, &vnodes),
        Cmd::Movement {
            keys,
            trials,
            max_nodes,
            vnodes,
        } => movement(&positions(keys), trials.max(1), max_nodes, &vnodes),
    }
}
