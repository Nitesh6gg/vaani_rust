//! tickbench: does tokio's timer, not the CPU, cap how many 20 ms calls one runtime can drive? (A4 stage 0)
//!
//! `tickbench --mode default|alt|shards --calls N --secs S --spin-us U --shards K`
//!
//! - `default`: every fake call runs two tasks (as the media reader and writer do), each looping on
//!   `call::new_ticker()` and busy-spinning `U/2` µs per tick.
//! - `alt`: the same on a runtime built with tokio's per-worker timer (`enable_alt_timer`; needs the
//!   `tokio_unstable` build flag from `.cargo/config.toml`).
//! - `shards`: K tasks, each with one ticker, spinning `U` µs for each of its calls per tick.
//!
//! Workers come from `TOKIO_WORKER_THREADS`, as tokio reads it. After a 2 s warm-up it measures for S seconds: a tick is
//! late when it comes more than 13 ms after its 20 ms slot (spacing from the same task's previous tick > 33 ms). A shard
//! tick counts once per call it carries, so `late_pct` compares across modes. CPU (utime + stime) and context switches
//! come from `/proc` (Linux; zero elsewhere), summed over all threads. One line per run:
//! `mode=<m> workers=<w> calls=<n> ticks=<t> late=<l> late_pct=<p> cpu_cores=<c> ctx_switches_per_s=<x>`

use std::{
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use vaani_media::call;

const LATE_AFTER: Duration = Duration::from_millis(20 + 13);
const WARM_UP: Duration = Duration::from_secs(2);
/// USER_HZ: the unit of utime/stime in /proc/<pid>/stat, 100 on every Linux build we run on.
const CLOCK_TICKS: f64 = 100.0;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    Default,
    Alt,
    Shards,
}

#[derive(Debug)]
struct Opts {
    mode: Mode,
    calls: usize,
    secs: u64,
    spin_us: u64,
    shards: usize,
}

fn parse(args: &[String]) -> Result<Opts, String> {
    let mut o = Opts { mode: Mode::Default, calls: 1000, secs: 30, spin_us: 60, shards: 32 };
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let val = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let num = |v: &str| v.parse::<u64>().map_err(|_| format!("{flag}: not a number: {v}"));
        match flag.as_str() {
            "--mode" => {
                o.mode = match val.as_str() {
                    "default" => Mode::Default,
                    "alt" => Mode::Alt,
                    "shards" => Mode::Shards,
                    m => return Err(format!("--mode: expected default, alt or shards, got {m}")),
                }
            }
            "--calls" => o.calls = num(val)?.max(1) as usize,
            "--secs" => o.secs = num(val)?.max(1),
            "--spin-us" => o.spin_us = num(val)?,
            "--shards" => o.shards = num(val)?.max(1) as usize,
            f => return Err(format!("unknown flag {f}")),
        }
    }
    Ok(o)
}

#[derive(Default)]
struct Counts {
    measuring: AtomicBool,
    ticks: AtomicU64,
    late: AtomicU64,
}

impl Counts {
    /// Records one tick of a task carrying `weight` calls, `gap` after that task's previous tick.
    fn tick(&self, gap: Option<Duration>, weight: u64) {
        if !self.measuring.load(Relaxed) {
            return;
        }
        self.ticks.fetch_add(weight, Relaxed);
        if gap.is_some_and(|g| g > LATE_AFTER) {
            self.late.fetch_add(weight, Relaxed);
        }
    }
}

fn spin(d: Duration) {
    let t = Instant::now();
    while t.elapsed() < d {
        std::hint::spin_loop();
    }
}

/// One ticking task: `weight` calls' worth of spinning per tick.
async fn ticking(counts: Arc<Counts>, weight: u64, spin_per_tick: Duration) {
    let mut ticker = call::new_ticker();
    let mut prev: Option<Instant> = None;
    loop {
        ticker.tick().await;
        let now = Instant::now();
        counts.tick(prev.map(|p| now - p), weight);
        prev = Some(now);
        spin(spin_per_tick);
    }
}

/// (utime + stime in seconds, voluntary + involuntary context switches over every thread).
fn proc_sample() -> (f64, u64) {
    let cpu = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let rest = s.rsplit_once(')')?.1.split_whitespace().collect::<Vec<_>>();
            // After "(comm)": state is field 3, so utime (14) and stime (15) are at 11 and 12.
            Some((rest.get(11)?.parse::<f64>().ok()? + rest.get(12)?.parse::<f64>().ok()?) / CLOCK_TICKS)
        })
        .unwrap_or(0.0);
    let mut switches = 0;
    if let Ok(tasks) = std::fs::read_dir("/proc/self/task") {
        for t in tasks.flatten() {
            if let Ok(st) = std::fs::read_to_string(t.path().join("status")) {
                for line in st.lines() {
                    if let Some(v) =
                        line.strip_prefix("voluntary_ctxt_switches:").or_else(|| line.strip_prefix("nonvoluntary_ctxt_switches:"))
                    {
                        switches += v.trim().parse::<u64>().unwrap_or(0);
                    }
                }
            }
        }
    }
    (cpu, switches)
}

fn runtime(mode: Mode) -> Result<tokio::runtime::Runtime, String> {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.enable_all();
    if mode == Mode::Alt {
        #[cfg(tokio_unstable)]
        b.enable_alt_timer();
        #[cfg(not(tokio_unstable))]
        return Err("--mode alt needs the tokio_unstable build flag (.cargo/config.toml)".into());
    }
    b.build().map_err(|e| format!("runtime: {e}"))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let o = match parse(&args) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("tickbench: {e}");
            return ExitCode::from(2);
        }
    };
    let rt = match runtime(o.mode) {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbench: {e}");
            return ExitCode::from(2);
        }
    };
    let workers = rt.metrics().num_workers();
    let counts = Arc::new(Counts::default());
    let spin_us = Duration::from_micros(o.spin_us);
    rt.block_on(async {
        match o.mode {
            Mode::Default | Mode::Alt => {
                for _ in 0..o.calls * 2 {
                    tokio::spawn(ticking(counts.clone(), 1, spin_us / 2));
                }
            }
            Mode::Shards => {
                let k = o.shards.min(o.calls);
                for i in 0..k {
                    // Calls split as evenly as possible: the first `calls % k` shards carry one more.
                    let n = (o.calls / k + usize::from(i < o.calls % k)) as u64;
                    tokio::spawn(ticking(counts.clone(), n, spin_us * n as u32));
                }
            }
        }
        tokio::time::sleep(WARM_UP).await;
        let (cpu0, sw0) = proc_sample();
        let t0 = Instant::now();
        counts.measuring.store(true, Relaxed);
        tokio::time::sleep(Duration::from_secs(o.secs)).await;
        counts.measuring.store(false, Relaxed);
        let secs = t0.elapsed().as_secs_f64();
        let (cpu1, sw1) = proc_sample();
        let (ticks, late) = (counts.ticks.load(Relaxed), counts.late.load(Relaxed));
        let mode = format!("{:?}", o.mode).to_lowercase();
        println!(
            "mode={mode} workers={workers} calls={} ticks={ticks} late={late} late_pct={:.3} cpu_cores={:.2} ctx_switches_per_s={:.0}",
            o.calls,
            if ticks == 0 { 0.0 } else { 100.0 * late as f64 / ticks as f64 },
            (cpu1 - cpu0) / secs,
            (sw1 - sw0) as f64 / secs,
        );
    });
    // The ticking tasks never end: leave without waiting for them.
    rt.shutdown_background();
    ExitCode::SUCCESS
}
