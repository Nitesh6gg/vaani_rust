//! Media shards (A4): N tasks, each with one 20 ms interval, stepping every call placed on it. A call costs its shard one
//! `tick` per interval instead of two timers and two tasks of its own (the writer's ticker and the agent's).
//!
//! - A call goes to the shard with the fewest calls, and its `run_call` resolves with the call's summary once the shard
//!   sees it `done` (its token cancelled or its media closed), within a tick.
//! - Each tick is guarded: a call that panics is cancelled (hung up, port freed) and ends as `agent_error`; the shard's
//!   other calls carry on.
//! - Shard `i` of `n` ticks `i × 20/n` ms after shard 0, so the shards' work is spread over each 20 ms.
//! - A tick that overruns 20 ms makes the next one late; missed ticks are skipped, never replayed in a burst.

use crate::{
    calllog::{self, Summary},
    extract::Finisher,
    handler::{AgentConfig, AgentIo, Stepper, agent_panicked},
    media::{FRAME_INTERVAL, call::MediaMode},
    metrics,
};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{self, Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

/// How a call manager runs its calls' agents (`MEDIA_SHARDS`). Each manager owns one: no global, so tests pick their mode
/// through their own config.
pub enum Runner {
    /// `MEDIA_SHARDS=0`: each call's agent is a task with its own tick (`handler::run_guarded`), its media a reader and a
    /// writer task.
    Direct,
    /// Each call is stepped by a shard, its media written from the shard's tick (no writer task); with `receive`
    /// (`SHARD_RECEIVE=1`) also read on it (no media task at all).
    Shards(Arc<Shards>, bool),
}

impl Runner {
    /// 0 = `Direct`; otherwise that many shards (needs a tokio runtime: it starts them). `profile` (`SHARD_PROFILE=1`) times
    /// the parts of every call step, for the slow-tick counters. `receive` (`SHARD_RECEIVE=1`) has the shards read their
    /// calls' sockets too; it needs shards and is ignored without them.
    pub fn new(n: usize, profile: bool, receive: bool) -> Runner {
        if profile {
            profile::ON.store(true, Relaxed);
        }
        if n == 0 { Runner::Direct } else { Runner::Shards(Shards::new(n), receive) }
    }

    /// How calls' media should be spawned: two tasks (no shards), a shard writing it, or a shard reading and writing it.
    pub fn media_mode(&self) -> MediaMode {
        match self {
            Runner::Direct => MediaMode::Tasks,
            Runner::Shards(_, false) => MediaMode::Direct,
            Runner::Shards(_, true) => MediaMode::Receive,
        }
    }

    pub async fn run(&self, cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> (Summary, Finisher) {
        match self {
            Runner::Direct => crate::handler::run_guarded(cfg, io, cancel).await,
            Runner::Shards(s, _) => s.run(cfg, io, cancel).await,
        }
    }
}

/// Where a call step's time goes (`SHARD_PROFILE=1`, a diagnostic): `Stepper::tick` adds each step's parts here, and the
/// shard charges a slow tick's sum to `vaani_shard_slow_tick_part_us_total`. Per thread: a shard's tick never awaits, so
/// its calls' steps all land on the thread that runs it.
pub mod profile {
    use crate::metrics;
    use std::{
        cell::Cell,
        sync::atomic::{AtomicBool, Ordering::Relaxed},
    };

    pub static ON: AtomicBool = AtomicBool::new(false);
    /// A call step over this long is counted, by its slowest part.
    const SLOW_STEP_US: u64 = 5_000;

    thread_local! {
        static PARTS: Cell<[u64; 4]> = const { Cell::new([0; 4]) };
    }

    pub fn on() -> bool {
        ON.load(Relaxed)
    }

    /// One call step's parts (µs): frames, stt, events, play (`metrics::SHARD_PARTS`).
    pub fn add_step(parts: [u64; 4]) {
        PARTS.with(|p| {
            let mut sum = p.get();
            for (s, v) in sum.iter_mut().zip(parts) {
                *s += v;
            }
            p.set(sum);
        });
        if parts.iter().sum::<u64>() > SLOW_STEP_US {
            let slowest = (0..4).max_by_key(|&i| parts[i]).unwrap_or(0);
            metrics::SHARD_SLOW_STEPS[slowest].fetch_add(1, Relaxed);
        }
    }

    /// This thread's sum since the last `take`, reset to zero.
    pub fn take() -> [u64; 4] {
        PARTS.with(|p| p.replace([0; 4]))
    }
}

/// What a shard steps: `Stepper` is the real one; tests and the SIP bench supply others.
pub trait Steppable: Send + 'static {
    fn tick(&mut self);
    fn done(&self) -> bool;
    fn call_id(&self) -> &str;
    fn finish(self: Box<Self>) -> (Summary, Finisher);
    /// What to hand back if `tick` panicked: the error summary and a finisher with nothing pending.
    fn on_panic(&self) -> (Summary, Finisher);
}

impl Steppable for Stepper {
    fn tick(&mut self) {
        Stepper::tick(self);
    }
    fn done(&self) -> bool {
        Stepper::done(self)
    }
    fn call_id(&self) -> &str {
        Stepper::call_id(self)
    }
    fn finish(self: Box<Self>) -> (Summary, Finisher) {
        Stepper::finish(*self)
    }
    fn on_panic(&self) -> (Summary, Finisher) {
        (calllog::error_summary(), Finisher::none(self.call_id().to_string(), self.llm().clone()))
    }
}

/// A call on a shard: what to step, its token, and where its result goes.
struct Placed {
    call: Box<dyn Steppable>,
    cancel: CancellationToken,
    done: oneshot::Sender<(Summary, Finisher)>,
}

struct Shard {
    tx: mpsc::UnboundedSender<Placed>,
    /// Calls placed and not yet ended: raised by `run_call` as it places, lowered by the shard as a call leaves.
    calls: Arc<AtomicUsize>,
}

pub struct Shards {
    shards: Vec<Shard>,
}

impl Shards {
    /// Starts `n` shard tasks (at least one); shard `i`'s interval starts `i × 20/n` ms from now.
    pub fn new(n: usize) -> Arc<Shards> {
        let n = n.max(1);
        metrics::init_shards(n);
        let now = Instant::now();
        let shards = (0..n)
            .map(|i| {
                let (tx, rx) = mpsc::unbounded_channel();
                let calls = Arc::new(AtomicUsize::new(0));
                let offset = FRAME_INTERVAL * i as u32 / n as u32;
                tracing::info!(event = "shard.started", shard = i, offset_ms = offset.as_secs_f64() * 1000.0, "media shard started");
                tokio::spawn(shard_loop(i, rx, calls.clone(), now + offset));
                Shard { tx, calls }
            })
            .collect();
        Arc::new(Shards { shards })
    }

    /// Takes a place on the shard with the fewest calls. The count is raised only if no other placement changed it since
    /// it was read: two calls set up at once would otherwise both see the same empty shard.
    fn claim_emptiest(&self) -> &Shard {
        loop {
            let (shard, n) = self.shards.iter().map(|s| (s, s.calls.load(Relaxed))).min_by_key(|(_, n)| *n).expect("at least one shard");
            if shard.calls.compare_exchange(n, n + 1, Relaxed, Relaxed).is_ok() {
                return shard;
            }
        }
    }

    /// Calls on each shard.
    pub fn calls(&self) -> Vec<usize> {
        self.shards.iter().map(|s| s.calls.load(Relaxed)).collect()
    }

    /// Steps `call` on the emptiest shard until it is done; its summary and finisher. If the shard is gone (it can't
    /// panic, but if it did), the call is cancelled and ends as `agent_error`.
    pub async fn run_call(&self, call: Box<dyn Steppable>, cancel: CancellationToken) -> (Summary, Finisher) {
        let fallback = call.on_panic();
        let shard = self.claim_emptiest();
        let (done, result) = oneshot::channel();
        if shard.tx.send(Placed { call, cancel: cancel.clone(), done }).is_err() {
            shard.calls.fetch_sub(1, Relaxed);
        }
        match result.await {
            Ok(r) => r,
            Err(_) => {
                tracing::error!(call_id = %fallback.1.call_id, event = "shard.lost", "the call's media shard is gone; ending the call");
                cancel.cancel();
                fallback
            }
        }
    }

    /// The agent for one call, stepped by a shard: as `handler::run_guarded`, but without a task and timers of its own.
    pub async fn run(&self, cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> (Summary, Finisher) {
        let (call_id, llm) = (cfg.call_id.clone(), cfg.llm.clone());
        match catch_unwind(AssertUnwindSafe(|| Stepper::new(cfg, io, cancel.clone()))) {
            Ok(s) => self.run_call(Box::new(s), cancel).await,
            Err(_) => agent_panicked(call_id, llm, &cancel),
        }
    }
}

/// A shard tick over this long is counted as slow (half a frame: its later calls' sends are visibly late).
const SLOW_TICK: std::time::Duration = std::time::Duration::from_millis(10);

async fn shard_loop(i: usize, mut rx: mpsc::UnboundedReceiver<Placed>, count: Arc<AtomicUsize>, start: Instant) {
    let mut tick = time::interval_at(start, FRAME_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut calls: Vec<Placed> = Vec::new();
    loop {
        let at = tick.tick().await;
        metrics::SHARD_WAKE_LATE_MS.observe(Instant::now().saturating_duration_since(at).as_secs_f64() * 1000.0);
        let _ = profile::take(); // whatever another shard left on this thread is not this tick's
        loop {
            match rx.try_recv() {
                Ok(p) => calls.push(p),
                Err(mpsc::error::TryRecvError::Empty) => break,
                // Every `Shards` handle is gone: finish what's here, then stop.
                Err(mpsc::error::TryRecvError::Disconnected) if calls.is_empty() => return,
                Err(mpsc::error::TryRecvError::Disconnected) => break,
            }
        }
        let started = std::time::Instant::now();
        let mut k = 0;
        while k < calls.len() {
            let p = &mut calls[k];
            let stepped = if p.call.done() { Ok(()) } else { catch_unwind(AssertUnwindSafe(|| p.call.tick())) };
            let result = match stepped {
                Err(_) => {
                    let id = p.call.call_id().to_string();
                    tracing::error!(call_id = %id, event = "agent.panic", shard = i, "the call's agent panicked; ending the call");
                    metrics::agent_error("panic");
                    p.cancel.cancel();
                    Some(p.call.on_panic())
                }
                Ok(()) if p.call.done() => None,
                Ok(()) => {
                    k += 1;
                    continue;
                }
            };
            let p = calls.swap_remove(k);
            count.fetch_sub(1, Relaxed);
            let result = result.unwrap_or_else(|| {
                let fallback = p.call.on_panic();
                let call = p.call;
                catch_unwind(AssertUnwindSafe(move || call.finish())).unwrap_or_else(|_| {
                    tracing::error!(call_id = %fallback.1.call_id, event = "agent.panic", shard = i, "the call's agent panicked while finishing");
                    metrics::agent_error("panic");
                    fallback
                })
            });
            let _ = p.done.send(result);
        }
        let took = started.elapsed();
        metrics::SHARD_TICK_MS.observe(took.as_secs_f64() * 1000.0);
        let parts = profile::take();
        if took > SLOW_TICK {
            metrics::SHARD_SLOW_TICKS.fetch_add(1, Relaxed);
            for (total, us) in metrics::SHARD_SLOW_TICK_PART_US.iter().zip(parts) {
                total.fetch_add(us, Relaxed);
            }
        }
        metrics::shard_calls(i, calls.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ai::llm::LlmClient, calllog};
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering::SeqCst},
        },
        time::{Duration, Instant},
    };
    use tokio_util::sync::CancellationToken;

    /// Counts its ticks; optionally panics on a given tick, or spins for a while on each one.
    struct FakeCall {
        id: String,
        ticks: Arc<AtomicUsize>,
        first_tick: Arc<Mutex<Option<Instant>>>,
        cancel: CancellationToken,
        panic_on: Option<usize>,
        spin: Duration,
    }

    impl Steppable for FakeCall {
        fn tick(&mut self) {
            let n = self.ticks.fetch_add(1, SeqCst) + 1;
            self.first_tick.lock().unwrap().get_or_insert_with(Instant::now);
            if self.panic_on == Some(n) {
                panic!("FakeCall {} panics on tick {n}", self.id);
            }
            let t = Instant::now();
            while t.elapsed() < self.spin {
                std::hint::spin_loop();
            }
            if profile::on() {
                profile::add_step([0, 0, t.elapsed().as_micros() as u64, 0]); // as if its events took the time
            }
        }
        fn done(&self) -> bool {
            self.cancel.is_cancelled()
        }
        fn call_id(&self) -> &str {
            &self.id
        }
        fn finish(self: Box<Self>) -> (Summary, Finisher) {
            (Summary::default(), Finisher::none(self.id.clone(), LlmClient::new("http://127.0.0.1:1", "k", "m")))
        }
        fn on_panic(&self) -> (Summary, Finisher) {
            (calllog::error_summary(), Finisher::none(self.id.clone(), LlmClient::new("http://127.0.0.1:1", "k", "m")))
        }
    }

    struct Handle {
        ticks: Arc<AtomicUsize>,
        first_tick: Arc<Mutex<Option<Instant>>>,
        cancel: CancellationToken,
        done: tokio::task::JoinHandle<(Summary, Finisher)>,
    }

    fn place(shards: &Arc<Shards>, id: &str, panic_on: Option<usize>, spin: Duration) -> Handle {
        let (ticks, first_tick, cancel) = (Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(None)), CancellationToken::new());
        let call = FakeCall { id: id.into(), ticks: ticks.clone(), first_tick: first_tick.clone(), cancel: cancel.clone(), panic_on, spin };
        let (s, c) = (shards.clone(), cancel.clone());
        let done = tokio::spawn(async move { s.run_call(Box::new(call), c).await });
        Handle { ticks, first_tick, cancel, done }
    }

    async fn poll_until(what: &str, max: Duration, mut f: impl FnMut() -> bool) {
        let t = Instant::now();
        while !f() {
            assert!(t.elapsed() < max, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn calls_go_to_the_least_loaded_shard_and_counts_return_to_zero() {
        // Review Focus 5.
        let shards = Shards::new(2);
        let calls: Vec<_> = (0..4).map(|i| place(&shards, &format!("c{i}"), None, Duration::ZERO)).collect();
        poll_until("4 placed", Duration::from_secs(1), || shards.calls().iter().sum::<usize>() == 4).await;
        assert_eq!(shards.calls(), vec![2, 2]);
        poll_until("every call ticked", Duration::from_secs(1), || calls.iter().all(|c| c.ticks.load(SeqCst) > 0)).await;
        for c in calls {
            c.cancel.cancel();
            c.done.await.unwrap();
        }
        assert_eq!(shards.calls(), vec![0, 0], "no leak once every call ended");
        let more: Vec<_> = (0..3).map(|i| place(&shards, &format!("d{i}"), None, Duration::ZERO)).collect();
        poll_until("3 placed", Duration::from_secs(1), || shards.calls().iter().sum::<usize>() == 3).await;
        let mut counts = shards.calls();
        counts.sort();
        assert_eq!(counts, vec![1, 2], "new calls still go to the emptiest shard");
        for c in more {
            c.cancel.cancel();
            c.done.await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_call_resolves_within_two_ticks() {
        // Review Focus 2: a run left pending would hang shutdown and the post-call record.
        let shards = Shards::new(1);
        let c = place(&shards, "c", None, Duration::ZERO);
        poll_until("ticking", Duration::from_secs(1), || c.ticks.load(SeqCst) > 0).await;
        let t = Instant::now();
        c.cancel.cancel();
        let (summary, _) = tokio::time::timeout(Duration::from_secs(1), c.done).await.unwrap().unwrap();
        assert!(t.elapsed() <= Duration::from_millis(60), "resolved {:?} after the cancel", t.elapsed());
        assert_eq!(summary.end_reason, None, "an ordinary ending, not an error");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_call_does_not_stop_its_neighbour() {
        let shards = Shards::new(1);
        let a = place(&shards, "a", Some(3), Duration::ZERO);
        let b = place(&shards, "b", None, Duration::ZERO);
        let (summary, _) = tokio::time::timeout(Duration::from_secs(1), a.done).await.unwrap().unwrap();
        assert_eq!(summary.end_reason, Some(calllog::AGENT_ERROR));
        assert!(a.cancel.is_cancelled(), "the panicking call's token is cancelled: it gets hung up");
        let at = b.ticks.load(SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(b.ticks.load(SeqCst) - at >= 8, "the neighbour kept ticking: {} in 200 ms", b.ticks.load(SeqCst) - at);
        assert_eq!(shards.calls(), vec![1]);
        b.cancel.cancel();
        b.done.await.unwrap();
    }

    /// `vaani_shard_tick_ms` samples over 20 ms and up to 50 ms, as rendered.
    fn ticks_between_20_and_50_ms() -> f64 {
        let m = crate::metrics::render();
        let bucket = |le: &str| {
            m.lines()
                .find_map(|l| l.strip_prefix(&format!("vaani_shard_tick_ms_bucket{{le=\"{le}\"}} "))?.trim().parse::<f64>().ok())
                .unwrap_or(0.0)
        };
        bucket("50") - bucket("20")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_slow_call_makes_late_ticks_but_no_burst() {
        // Review Focus 1: one call takes 30 ms a tick; its neighbour's ticks are late, and none are replayed after.
        let before = ticks_between_20_and_50_ms();
        let shards = Shards::new(1);
        let slow = place(&shards, "slow", None, Duration::from_millis(30));
        let b = place(&shards, "b", None, Duration::ZERO);
        poll_until("both ticking", Duration::from_secs(1), || slow.ticks.load(SeqCst) > 0 && b.ticks.load(SeqCst) > 0).await;
        let at = b.ticks.load(SeqCst);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let n = b.ticks.load(SeqCst) - at;
        assert!((3..=15).contains(&n), "{n} ticks in 300 ms: late ticks are skipped, not caught up in a burst");
        assert!(ticks_between_20_and_50_ms() > before, "the slow ticks are in vaani_shard_tick_ms");
        slow.cancel.cancel();
        b.cancel.cancel();
        slow.done.await.unwrap();
        b.done.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn how_late_a_shard_wakes_is_measured() {
        let before = crate::metrics::SHARD_WAKE_LATE_MS.count();
        let shards = Shards::new(1);
        let c = place(&shards, "c", None, Duration::ZERO);
        poll_until("5 ticks", Duration::from_secs(1), || c.ticks.load(SeqCst) >= 5).await;
        assert!(crate::metrics::SHARD_WAKE_LATE_MS.count() - before >= 5, "vaani_shard_wake_late_ms: every tick");
        c.cancel.cancel();
        c.done.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_ticks_are_counted_and_their_time_attributed_when_profiling() {
        use crate::metrics::{SHARD_SLOW_STEPS, SHARD_SLOW_TICK_PART_US, SHARD_SLOW_TICKS};
        const EVENTS: usize = 2;
        profile::ON.store(true, std::sync::atomic::Ordering::Relaxed);
        let (ticks0, us0, steps0) =
            (SHARD_SLOW_TICKS.load(SeqCst), SHARD_SLOW_TICK_PART_US[EVENTS].load(SeqCst), SHARD_SLOW_STEPS[EVENTS].load(SeqCst));
        let shards = Shards::new(1);
        let slow = place(&shards, "slow", None, Duration::from_millis(15));
        poll_until("3 slow ticks", Duration::from_secs(2), || slow.ticks.load(SeqCst) >= 3).await;
        slow.cancel.cancel();
        slow.done.await.unwrap();
        assert!(SHARD_SLOW_TICKS.load(SeqCst) - ticks0 >= 2, "vaani_shard_slow_ticks_total: ticks over 10 ms");
        assert!(SHARD_SLOW_TICK_PART_US[EVENTS].load(SeqCst) - us0 >= 2 * 15_000, "the slow ticks' time is charged to events");
        assert!(SHARD_SLOW_STEPS[EVENTS].load(SeqCst) - steps0 >= 2, "a call step over 5 ms, named by its slowest part");
    }

    #[test]
    fn a_step_is_slow_over_5_ms_and_named_by_its_slowest_part() {
        use crate::metrics::SHARD_SLOW_STEPS;
        let before: Vec<u64> = SHARD_SLOW_STEPS.iter().map(|c| c.load(SeqCst)).collect();
        profile::add_step([1_000, 0, 0, 2_000]); // 3 ms: not slow
        profile::add_step([100, 200, 300, 6_000]); // sending took the time
        let after: Vec<u64> = SHARD_SLOW_STEPS.iter().map(|c| c.load(SeqCst)).collect();
        assert!(after[3] > before[3], "play");
        let _ = profile::take(); // leave this thread's accumulator empty for the shard tests
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shards_start_staggered() {
        let shards = Shards::new(4);
        let calls: Vec<_> = (0..4).map(|i| place(&shards, &format!("c{i}"), None, Duration::ZERO)).collect();
        poll_until("every shard ticked", Duration::from_secs(1), || calls.iter().all(|c| c.first_tick.lock().unwrap().is_some())).await;
        assert_eq!(shards.calls(), vec![1, 1, 1, 1]);
        let mut firsts: Vec<Instant> = calls.iter().map(|c| c.first_tick.lock().unwrap().unwrap()).collect();
        firsts.sort();
        for w in firsts.windows(2) {
            let gap = w[1] - w[0];
            assert!(gap >= Duration::from_millis(2) && gap <= Duration::from_millis(8), "shards {gap:?} apart, not 5 ms");
        }
        for c in calls {
            c.cancel.cancel();
            c.done.await.unwrap();
        }
    }

    /// A call whose media is a real connection: each tick reads the caller's frames and sends one, as a `Stepper` does.
    struct MediaCall {
        id: String,
        io: crate::media::call::MediaIo,
        cancel: CancellationToken,
        heard: Arc<AtomicUsize>,
    }

    impl Steppable for MediaCall {
        fn tick(&mut self) {
            let heard = &self.heard;
            self.io.read_frames(&mut |_| {
                heard.fetch_add(1, SeqCst);
            });
            self.io.emit(None);
        }
        fn done(&self) -> bool {
            self.cancel.is_cancelled() || self.io.closed.is_cancelled()
        }
        fn call_id(&self) -> &str {
            &self.id
        }
        fn finish(self: Box<Self>) -> (Summary, Finisher) {
            (Summary::default(), Finisher::none(self.id.clone(), LlmClient::new("http://127.0.0.1:1", "k", "m")))
        }
        fn on_panic(&self) -> (Summary, Finisher) {
            (calllog::error_summary(), Finisher::none(self.id.clone(), LlmClient::new("http://127.0.0.1:1", "k", "m")))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_receive_mode_call_cancelled_mid_read_ends_and_closes_its_socket() {
        // Review Focus 3: no reader task watches the cancel any more; the shard's run must still end the call, and the
        // dropped media must close the connection (Asterisk sees the end).
        use crate::media::call::{MediaMode, spawn};
        use tokio::io::AsyncReadExt;
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut far = tokio::net::TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (ours, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        let io = spawn("r".into(), ours, Duration::ZERO, cancel.clone(), MediaMode::Receive, false);
        let shards = Shards::new(1);
        let call = MediaCall { id: "r".into(), io, cancel: cancel.clone(), heard: Arc::default() };
        let (s, c) = (shards.clone(), cancel.clone());
        let done = tokio::spawn(async move { s.run_call(Box::new(call), c).await });
        let mut buf = [0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(1), far.read(&mut buf)).await.unwrap().unwrap();
        assert!(n > 0, "the shard steps the call: its frames reach the far end");
        cancel.cancel();
        poll_until("the run returns", Duration::from_millis(60), || done.is_finished()).await;
        let eof = tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                match far.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "the far end sees the connection closed");
    }

    #[tokio::test]
    async fn media_mode_follows_shards_and_receive() {
        use crate::media::call::MediaMode;
        assert_eq!(Runner::new(0, false, false).media_mode(), MediaMode::Tasks);
        assert_eq!(Runner::new(0, false, true).media_mode(), MediaMode::Tasks, "receive needs shards: ignored without them");
        assert_eq!(Runner::new(2, false, false).media_mode(), MediaMode::Direct);
        assert_eq!(Runner::new(2, false, true).media_mode(), MediaMode::Receive);
    }

    /// A direct source that hands out one frame per read, or (`failing`) only counts its reads, as a socket that keeps
    /// erroring does.
    struct StubSource {
        reads: Arc<AtomicUsize>,
        failing: bool,
    }

    impl crate::media::call::FrameSource for StubSource {
        fn read(&mut self, out: &mut dyn FnMut(crate::media::Frame)) -> crate::media::call::SourceState {
            self.reads.fetch_add(1, SeqCst);
            if !self.failing {
                out(crate::media::SILENCE);
            }
            crate::media::call::SourceState::Open
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failing_socket_does_not_stall_its_neighbour() {
        use crate::media::call::{Input, MediaIo, MediaStats, Output};
        let shards = Shards::new(1);
        let mut calls = Vec::new();
        for (id, failing) in [("a", true), ("b", false)] {
            let reads = Arc::new(AtomicUsize::new(0));
            let source = StubSource { reads: reads.clone(), failing };
            let (out, _rx) = tokio::sync::mpsc::channel(1);
            let io = MediaIo::new(
                Input::Direct(Box::new(source)),
                Output::Queue(out),
                CancellationToken::new(),
                Arc::new(MediaStats::default()),
                Duration::ZERO,
            );
            let (cancel, heard) = (CancellationToken::new(), Arc::new(AtomicUsize::new(0)));
            let call = MediaCall { id: id.into(), io, cancel: cancel.clone(), heard: heard.clone() };
            let (s, c) = (shards.clone(), cancel.clone());
            let done = tokio::spawn(async move { s.run_call(Box::new(call), c).await });
            calls.push((reads, heard, cancel, done));
        }
        poll_until("both on the shard", Duration::from_secs(1), || calls.iter().all(|c| c.0.load(SeqCst) > 0)).await;
        let (a0, b0, heard0) = (calls[0].0.load(SeqCst), calls[1].0.load(SeqCst), calls[1].1.load(SeqCst));
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (a_reads, b_reads) = (calls[0].0.load(SeqCst) - a0, calls[1].0.load(SeqCst) - b0);
        let b_heard = calls[1].1.load(SeqCst) - heard0;
        assert!(a_reads >= 10, "the failing call is still read every tick ({a_reads} in 300 ms)");
        assert!(b_reads >= 10 && b_heard == b_reads, "the healthy call is heard every tick ({b_heard} of {b_reads} reads)");
        for (_, _, cancel, done) in calls {
            cancel.cancel();
            done.await.unwrap();
        }
    }
}
