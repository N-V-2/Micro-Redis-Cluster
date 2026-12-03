//! `migration-load`: latency of moving and non-moving keys while a node is
//! added to a running cluster.
//!
//! 1. Read the ring from the coordinator and work out which of the keys
//!    `key:0 .. key:<keys-1>` will change owner once `--new-node` joins.
//! 2. Load every key through the router.
//! 3. Run two pools of closed-loop clients through the router: one touches
//!    only keys that will move, the other only keys that won't. Each does
//!    GET or SET (half and half) on a random key of its set, as fast as it
//!    gets answers.
//! 4. At `--change-at`, send `CLUSTER.ADDNODE` to the coordinator, which
//!    returns once the change has finished.
//!
//! The pools are separate on purpose. A closed-loop client that hits a
//! moving key waits until the key is available again; with one shared pool,
//! every client would soon be parked on some moving key, and the throughput
//! of non-moving keys would drop for a reason that has nothing to do with the
//! cluster.
//!
//! Every request is recorded in `--out` (CSV: start time and latency in
//! microseconds, whether the key moves, the operation). A summary per time
//! window (before, during and after the change) and key class goes to
//! stdout as CSV. Any error reply makes the run exit with status 1.
//!
//! The summary gives p50 and p99 twice. The plain columns are over the
//! requests actually sent. The `corrected` ones also count the requests a
//! stalled client would have sent while it waited (see
//! [`mrc_experiments::corrected`]), so they answer "how long does a request
//! sent at a random moment in this window wait?".

use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use micro_redis::{Client, Frame};
use mrc_common::Ring;
use mrc_experiments::{corrected, key, quantile, SplitMix64};

#[derive(Parser)]
#[command(name = "migration-load")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:6379")]
    router: String,
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
    /// A fresh, running storage node to add during the run.
    #[arg(long)]
    new_node: String,
    /// Number of keys to load and use.
    #[arg(long, default_value_t = 100_000)]
    keys: u64,
    /// Size of each value in bytes.
    #[arg(long, default_value_t = 64)]
    value_size: usize,
    /// Clients in each pool (moving keys, non-moving keys).
    #[arg(long, default_value_t = 16)]
    clients: usize,
    /// Total run time, in seconds.
    #[arg(long, default_value_t = 10.0)]
    duration: f64,
    /// When to start the add, in seconds from the start of the run.
    #[arg(long, default_value_t = 3.0)]
    change_at: f64,
    /// Where to write every request as CSV.
    #[arg(long)]
    out: String,
}

/// One request: start (µs since the run began), latency (µs), whether its
/// key moves, and whether it was a SET.
struct Sample {
    start_us: u64,
    latency_us: u64,
    moving: bool,
    set: bool,
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn command(client: &mut Client, args: Vec<String>) -> Result<Frame> {
    match client.command(args.clone()).await? {
        Frame::Error(e) => Err(format!("{args:?} -> error reply: {e}").into()),
        reply => Ok(reply),
    }
}

async fn fetch_ring(coordinator: &str) -> Result<(u64, Ring)> {
    let mut c = Client::connect(coordinator).await?;
    let reply = c.command(["CLUSTER.RING"]).await?;
    Ok(Ring::from_frame(&reply)?)
}

fn value(i: u64, size: usize) -> String {
    let mut v = format!("v{i}:");
    while v.len() < size {
        v.push('x');
    }
    v
}

async fn load(router: &str, keys: u64, size: usize) -> Result<()> {
    const CONNS: u64 = 16;
    let mut tasks = vec![];
    for c in 0..CONNS {
        let router = router.to_string();
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(router.as_str()).await?;
            let mut i = c;
            while i < keys {
                command(&mut client, vec!["SET".into(), key(i), value(i, size)]).await?;
                i += CONNS;
            }
            Result::Ok(())
        }));
    }
    for t in tasks {
        t.await??;
    }
    Ok(())
}

/// A closed-loop client over `keys` until `end`.
async fn client(
    router: String,
    keys: Arc<Vec<u64>>,
    moving: bool,
    seed: u64,
    size: usize,
    t0: Instant,
    end: Instant,
) -> Result<Vec<Sample>> {
    let mut rng = SplitMix64::new(seed);
    let mut conn = Client::connect(router.as_str()).await?;
    let mut samples = vec![];
    while Instant::now() < end {
        let i = keys[rng.below(keys.len() as u64) as usize];
        let set = rng.below(2) == 0;
        let args = if set {
            vec!["SET".into(), key(i), value(i, size)]
        } else {
            vec!["GET".into(), key(i)]
        };
        let start = Instant::now();
        let reply = command(&mut conn, args).await?;
        let latency = start.elapsed();
        if !set && !matches!(reply, Frame::Bulk(_)) {
            return Err(format!("GET {} returned {reply:?}", key(i)).into());
        }
        samples.push(Sample {
            start_us: (start - t0).as_micros() as u64,
            latency_us: latency.as_micros() as u64,
            moving,
            set,
        });
    }
    Ok(samples)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let (epoch, ring) = fetch_ring(&args.coordinator).await?;
    if ring.contains(&args.new_node) {
        return Err(format!("{} is already on the ring", args.new_node).into());
    }
    let mut next = ring.clone();
    next.add_node(args.new_node.clone());
    let (moving, staying): (Vec<u64>, Vec<u64>) = (0..args.keys)
        .partition(|&i| ring.owner(key(i).as_bytes()) != next.owner(key(i).as_bytes()));
    eprintln!(
        "epoch {epoch}, {} node(s); {} of {} keys will move to {}",
        ring.len(),
        moving.len(),
        args.keys,
        args.new_node
    );

    let started = Instant::now();
    load(&args.router, args.keys, args.value_size).await?;
    eprintln!(
        "loaded {} keys in {:.1}s",
        args.keys,
        started.elapsed().as_secs_f64()
    );

    let t0 = Instant::now();
    let end = t0 + Duration::from_secs_f64(args.duration);
    let moving = Arc::new(moving);
    let staying = Arc::new(staying);
    let mut tasks = vec![];
    for c in 0..args.clients {
        for (set, is_moving) in [(&moving, true), (&staying, false)] {
            tasks.push(tokio::spawn(client(
                args.router.clone(),
                Arc::clone(set),
                is_moving,
                (c as u64) << 1 | is_moving as u64,
                args.value_size,
                t0,
                end,
            )));
        }
    }

    // The change, from a separate connection.
    tokio::time::sleep_until((t0 + Duration::from_secs_f64(args.change_at)).into()).await;
    let mut coord = Client::connect(args.coordinator.as_str()).await?;
    let change_start = t0.elapsed();
    let reply = command(
        &mut coord,
        vec!["CLUSTER.ADDNODE".into(), args.new_node.clone()],
    )
    .await?;
    let change_end = t0.elapsed();
    eprintln!(
        "add-node took {:.0} ms: {reply:?}",
        (change_end - change_start).as_secs_f64() * 1e3
    );

    let mut samples = vec![];
    for t in tasks {
        samples.extend(t.await??);
    }
    samples.sort_by_key(|s| s.start_us);

    let mut out = std::io::BufWriter::new(std::fs::File::create(&args.out)?);
    writeln!(out, "start_us,latency_us,moving,op")?;
    for s in &samples {
        writeln!(
            out,
            "{},{},{},{}",
            s.start_us,
            s.latency_us,
            s.moving as u8,
            if s.set { "set" } else { "get" }
        )?;
    }
    out.flush()?;

    let (cs, ce) = (
        change_start.as_micros() as u64,
        change_end.as_micros() as u64,
    );
    // A request belongs to the window its start falls in.
    let window = |s: &Sample| {
        if s.start_us < cs {
            "before"
        } else if s.start_us < ce {
            "during"
        } else {
            "after"
        }
    };
    println!(
        "# change_start_ms={},change_end_ms={}",
        cs / 1000,
        ce / 1000
    );
    println!("window,keys,requests,throughput_per_s,p50_ms,p99_ms,p999_ms,max_ms,p50_corrected_ms,p99_corrected_ms");
    // How often an undisturbed client sends: its median latency before the
    // change. Indexed by key class.
    let mut intervals = [f64::NAN; 2];
    for w in ["before", "during", "after"] {
        let (from_ms, to_ms) = match w {
            "before" => (0.0, cs as f64 / 1e3),
            "during" => (cs as f64 / 1e3, ce as f64 / 1e3),
            _ => (ce as f64 / 1e3, args.duration * 1e3),
        };
        let secs = (to_ms - from_ms) / 1e3;
        for m in [true, false] {
            let requests: Vec<(f64, f64)> = samples
                .iter()
                .filter(|s| s.moving == m && window(s) == w)
                .map(|s| (s.start_us as f64 / 1e3, s.latency_us as f64 / 1e3))
                .collect();
            let mut lat: Vec<f64> = requests.iter().map(|&(_, l)| l).collect();
            lat.sort_by(f64::total_cmp);
            if w == "before" {
                intervals[m as usize] = quantile(&lat, 0.5);
            }
            let mut full = corrected(&requests, intervals[m as usize], to_ms);
            full.sort_by(f64::total_cmp);
            println!(
                "{w},{},{},{:.0},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3}",
                if m { "moving" } else { "not_moving" },
                lat.len(),
                lat.len() as f64 / secs.max(1e-9),
                quantile(&lat, 0.5),
                quantile(&lat, 0.99),
                quantile(&lat, 0.999),
                lat.last().copied().unwrap_or(f64::NAN),
                quantile(&full, 0.5),
                quantile(&full, 0.99)
            );
        }
    }
    Ok(())
}
