//! tickbench: does tokio's timer, not the CPU, cap how many 20 ms calls one runtime can drive? (A4 stage 0) And is a
//! shard reading its calls' sockets cheaper than a reader task per call? (shard receive, stage 0)
//!
//! `tickbench --mode default|alt|shards --calls N --secs S --spin-us U --shards K`
//!
//! - `default`: every fake call runs two tasks (as the media reader and writer do), each looping on
//!   `call::new_ticker()` and busy-spinning `U/2` µs per tick.
//! - `alt`: the same on a runtime built with tokio's per-worker timer (`enable_alt_timer`; needs the
//!   `tokio_unstable` build flag from `.cargo/config.toml`).
//! - `shards`: K tasks, each with one ticker, spinning `U` µs for each of its calls per tick.
//!
//! Receive modes, over real UDP sockets, one per call on ports `first_port .. first_port+N`:
//!
//! - `send --calls N --to <ip>:<first_port>`: one 172-byte packet (an RTP header and 20 ms of G.711) per call every
//!   20 ms, from one task on `call::new_ticker()`. Runs until killed; run it in another process (on .88, on .82), so its
//!   CPU is not in the receiver's measurement.
//! - `recv-tasks --calls N --listen <ip>:<first_port> --shards K`: a reader task per socket (`recv_from().await`) pushing
//!   each packet into a cap-50 channel, and K shard tasks draining their calls' channels on each tick: the engine's
//!   receive path with `MEDIA_SHARDS` on today.
//! - `recv-shards --calls N --listen <ip>:<first_port> --shards K`: K shard tasks, each holding its calls' non-blocking
//!   std sockets (out of tokio's epoll) and reading each until `WouldBlock` on every tick.
//!
//! Both receive modes only count packets, so they differ only in how a packet reaches the shard.
//!
//! Workers come from `TOKIO_WORKER_THREADS`, as tokio reads it. After a 2 s warm-up it measures for S seconds: a tick is
//! late when it comes more than 13 ms after its 20 ms slot (spacing from the same task's previous tick > 33 ms). A shard
//! tick counts once per call it carries, so `late_pct` compares across modes. CPU (utime + stime) and context switches
//! come from `/proc` (Linux; zero elsewhere), summed over all threads. One line per run:
//! `mode=<m> workers=<w> calls=<n> ticks=<t> late=<l> late_pct=<p> cpu_cores=<c> ctx_switches_per_s=<x>`, plus
//! `packets=<received by the shards in the window>` in the receive modes.

use std::{
    io::ErrorKind,
    net::{SocketAddr, UdpSocket},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use tokio::sync::mpsc;
use vaani_media::call;

const LATE_AFTER: Duration = Duration::from_millis(20 + 13);
const WARM_UP: Duration = Duration::from_secs(2);
/// USER_HZ: the unit of utime/stime in /proc/<pid>/stat, 100 on every Linux build we run on.
const CLOCK_TICKS: f64 = 100.0;
/// A 12-byte RTP header and 160 bytes of G.711 (20 ms at 8 kHz).
const PACKET: usize = 172;
/// The engine's inbound queue capacity (`call::INBOUND_QUEUE`).
const QUEUE: usize = 50;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    Default,
    Alt,
    Shards,
    Send,
    RecvTasks,
    RecvShards,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Default => "default",
            Mode::Alt => "alt",
            Mode::Shards => "shards",
            Mode::Send => "send",
            Mode::RecvTasks => "recv-tasks",
            Mode::RecvShards => "recv-shards",
        }
    }
}

#[derive(Debug)]
struct Opts {
    mode: Mode,
    calls: usize,
    secs: u64,
    spin_us: u64,
    shards: usize,
    to: Option<SocketAddr>,
    listen: Option<SocketAddr>,
}

fn parse(args: &[String]) -> Result<Opts, String> {
    let mut o = Opts { mode: Mode::Default, calls: 1000, secs: 30, spin_us: 60, shards: 32, to: None, listen: None };
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let val = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let num = |v: &str| v.parse::<u64>().map_err(|_| format!("{flag}: not a number: {v}"));
        let addr = |v: &str| v.parse::<SocketAddr>().map_err(|_| format!("{flag}: expected <ip>:<first_port>, got {v}"));
        match flag.as_str() {
            "--mode" => {
                o.mode = match val.as_str() {
                    "default" => Mode::Default,
                    "alt" => Mode::Alt,
                    "shards" => Mode::Shards,
                    "send" => Mode::Send,
                    "recv-tasks" => Mode::RecvTasks,
                    "recv-shards" => Mode::RecvShards,
                    m => return Err(format!("--mode: expected default, alt, shards, send, recv-tasks or recv-shards, got {m}")),
                }
            }
            "--calls" => o.calls = num(val)?.max(1) as usize,
            "--secs" => o.secs = num(val)?.max(1),
            "--spin-us" => o.spin_us = num(val)?,
            "--shards" => o.shards = num(val)?.max(1) as usize,
            "--to" => o.to = Some(addr(val)?),
            "--listen" => o.listen = Some(addr(val)?),
            f => return Err(format!("unknown flag {f}")),
        }
    }
    let ports_fit = |a: SocketAddr| usize::from(a.port()) + o.calls <= 65536;
    match o.mode {
        Mode::Send => match o.to {
            None => return Err("--mode send needs --to <ip>:<first_port>".into()),
            Some(a) if !ports_fit(a) => return Err("--to: first_port + calls passes 65535".into()),
            _ => {}
        },
        Mode::RecvTasks | Mode::RecvShards => match o.listen {
            None => return Err(format!("--mode {} needs --listen <ip>:<first_port>", o.mode.name())),
            Some(a) if !ports_fit(a) => return Err("--listen: first_port + calls passes 65535".into()),
            _ => {}
        },
        _ => {}
    }
    Ok(o)
}

#[derive(Default)]
struct Counts {
    measuring: AtomicBool,
    ticks: AtomicU64,
    late: AtomicU64,
    packets: AtomicU64,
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

    /// Adds the packets one shard received in one tick (once per tick, so both receive modes pay the same).
    fn packets(&self, n: u64) {
        if n > 0 && self.measuring.load(Relaxed) {
            self.packets.fetch_add(n, Relaxed);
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

/// `send`: one packet per call every 20 ms, from one task. Never returns.
async fn send(to: SocketAddr, calls: usize) -> Result<(), String> {
    let bind: SocketAddr = if to.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }.parse().expect("a literal address");
    let sock = tokio::net::UdpSocket::bind(bind).await.map_err(|e| format!("bind {bind}: {e}"))?;
    let mut packet = [0u8; PACKET];
    packet[0] = 0x80; // RTP version 2
    let (mut errors, mut ticker) = (0u64, call::new_ticker());
    eprintln!("tickbench: sending {calls} calls to {to} and the next {} ports, until killed", calls - 1);
    loop {
        ticker.tick().await;
        for i in 0..calls {
            let dest = SocketAddr::new(to.ip(), to.port() + i as u16);
            if sock.send_to(&packet, dest).await.is_err() {
                errors += 1;
                if errors.is_power_of_two() {
                    eprintln!("tickbench: {errors} send errors so far");
                }
            }
        }
    }
}

/// The receive modes' sockets, bound before anything is measured: `calls` sockets on consecutive ports, non-blocking.
fn bind_all(listen: SocketAddr, calls: usize) -> Result<Vec<UdpSocket>, String> {
    (0..calls)
        .map(|i| {
            let a = SocketAddr::new(listen.ip(), listen.port() + i as u16);
            let s = UdpSocket::bind(a).map_err(|e| format!("bind {a}: {e}"))?;
            s.set_nonblocking(true).map_err(|e| format!("{a}: {e}"))?;
            Ok(s)
        })
        .collect()
}

/// Splits `items` into `k` groups as evenly as possible (the first `len % k` get one more).
fn split<T>(items: Vec<T>, k: usize) -> Vec<Vec<T>> {
    let k = k.min(items.len()).max(1);
    let (base, extra) = (items.len() / k, items.len() % k);
    let mut it = items.into_iter();
    (0..k).map(|i| it.by_ref().take(base + usize::from(i < extra)).collect()).collect()
}

/// `recv-tasks`, one call's reader: every packet wakes it, and it pushes the packet's length to the shard's channel
/// (dropped when the channel is full, as the engine's reader drops).
async fn reader(sock: tokio::net::UdpSocket, tx: mpsc::Sender<u16>) {
    let mut buf = [0u8; 2048];
    while let Ok((n, _)) = sock.recv_from(&mut buf).await {
        let _ = tx.try_send(n as u16);
    }
}

/// `recv-tasks`, one shard: drains its calls' channels on each tick.
async fn drain_shard(counts: Arc<Counts>, mut rxs: Vec<mpsc::Receiver<u16>>) {
    let (mut ticker, mut prev) = (call::new_ticker(), None::<Instant>);
    loop {
        ticker.tick().await;
        let now = Instant::now();
        counts.tick(prev.map(|p| now - p), rxs.len() as u64);
        prev = Some(now);
        let mut n = 0;
        for rx in &mut rxs {
            while rx.try_recv().is_ok() {
                n += 1;
            }
        }
        counts.packets(n);
    }
}

/// `recv-shards`, one shard: reads each of its calls' sockets until `WouldBlock` on each tick.
async fn read_shard(counts: Arc<Counts>, socks: Vec<UdpSocket>) {
    let (mut ticker, mut prev) = (call::new_ticker(), None::<Instant>);
    let mut buf = [0u8; 2048];
    loop {
        ticker.tick().await;
        let now = Instant::now();
        counts.tick(prev.map(|p| now - p), socks.len() as u64);
        prev = Some(now);
        let mut n = 0;
        for s in &socks {
            loop {
                match s.recv_from(&mut buf) {
                    Ok(_) => n += 1,
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    // WouldBlock: nothing more waiting. Any other error (an ICMP report): try again next tick.
                    Err(_) => break,
                }
            }
        }
        counts.packets(n);
    }
}

/// Starts the receive mode's tasks over `socks`.
fn start_receive(mode: Mode, socks: Vec<UdpSocket>, shards: usize, counts: &Arc<Counts>) -> Result<(), String> {
    for group in split(socks, shards) {
        if mode == Mode::RecvShards {
            tokio::spawn(read_shard(counts.clone(), group));
            continue;
        }
        let mut rxs = Vec::with_capacity(group.len());
        for s in group {
            let (tx, rx) = mpsc::channel(QUEUE);
            let s = tokio::net::UdpSocket::from_std(s).map_err(|e| format!("register socket: {e}"))?;
            tokio::spawn(reader(s, tx));
            rxs.push(rx);
        }
        tokio::spawn(drain_shard(counts.clone(), rxs));
    }
    Ok(())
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

fn fail(e: &str) -> ExitCode {
    eprintln!("tickbench: {e}");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let o = match parse(&args) {
        Ok(o) => o,
        Err(e) => return fail(&e),
    };
    let rt = match runtime(o.mode) {
        Ok(rt) => rt,
        Err(e) => return fail(&e),
    };
    if o.mode == Mode::Send {
        let to = o.to.expect("parse checked --to");
        let res = rt.block_on(send(to, o.calls));
        return res.map_or_else(|e| fail(&e), |()| ExitCode::SUCCESS);
    }
    // The receive modes bind every socket before the runtime starts anything, so nothing is lost to a late bind.
    let socks = match o.mode {
        Mode::RecvTasks | Mode::RecvShards => match bind_all(o.listen.expect("parse checked --listen"), o.calls) {
            Ok(s) => s,
            Err(e) => return fail(&e),
        },
        _ => Vec::new(),
    };
    let workers = rt.metrics().num_workers();
    let counts = Arc::new(Counts::default());
    let spin_us = Duration::from_micros(o.spin_us);
    let code = rt.block_on(async {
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
            Mode::RecvTasks | Mode::RecvShards => {
                if let Err(e) = start_receive(o.mode, socks, o.shards, &counts) {
                    return fail(&e);
                }
            }
            Mode::Send => unreachable!("send returned above"),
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
        let packets = match o.mode {
            Mode::RecvTasks | Mode::RecvShards => format!(" packets={}", counts.packets.load(Relaxed)),
            _ => String::new(),
        };
        println!(
            "mode={} workers={workers} calls={} ticks={ticks} late={late} late_pct={:.3} cpu_cores={:.2} ctx_switches_per_s={:.0}{packets}",
            o.mode.name(),
            o.calls,
            if ticks == 0 { 0.0 } else { 100.0 * late as f64 / ticks as f64 },
            (cpu1 - cpu0) / secs,
            (sw1 - sw0) as f64 / secs,
        );
        ExitCode::SUCCESS
    });
    // The ticking tasks never end: leave without waiting for them.
    rt.shutdown_background();
    code
}
