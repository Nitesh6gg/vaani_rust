# A4: one clock per shard, not two per call ("media shards") — design

Status: **for approval** (Dec 24, 2026). Branch `sip-a4`, cut from `neon` `8af70f9`. Nothing here is built yet.
Background: `docs/performance/OPTIMIZATION_RND.md` (A4, §6), `docs/performance/BENCHMARK.md` ("Load ladder on .88, Dec 24").

## 1. Intent

One engine holds ~2,000 calls on 8 workers and ~3,000 on 16, then falls off a cliff (0.8% late 20 ms ticks at 3,210
calls, 10–15% at 3,500) **with CPU to spare** (.88 ~40% busy, no CPU saturated, no steal). The aim is to remove that
ceiling, so that one engine is limited by CPU, and to cut the per-call scheduling overhead (tokio wake-ups, timers and
the kernel's wake/park: ~33% of the engine's CPU at 2,000 calls).

Peak production load is ~350 talking calls, so this is capacity R&D, staged so that it stops at the cheapest step that
meets the goal.

### 1.1 The cause, as far as the code shows it

- tokio 1.54's default timer is **one hierarchical wheel behind one `Mutex`** for the whole runtime
  (`runtime/time/mod.rs`: `Inner::Traditional { state: Mutex<InnerState> }`; `reregister`, `clear_entry` and the
  driver's firing all take it).
- `tokio::time::Interval` **drops its timer and registers a new one on every tick** (`interval.rs`:
  `reset_without_timer`, so the next poll builds a new `TimerEntry`; the old one's drop calls `clear_entry`). One tick
  = fire + drop + register ≈ 3 acquisitions of that one lock.
- Each call has **two 20 ms intervals**: the agent's tick (`crates/agent/src/handler/mod.rs`, `run`) and the media
  writer's (`crates/media/src/call.rs` and `src/sip/media.rs`, `spawn`). So ~300 lock acquisitions per call per second:
  **~1 M a second at 3,500 calls**, from 16 threads, on one lock. (The Dec 24 report's "175,000 re-arms a second"
  counted one interval.) The profile's `TimerEntry` drop and `Handle::reregister` frames are these steps.
- A single contended lock matches what was measured: flat CPU, a sudden cliff, threads waiting rather than working.
  **Not proven**: stage 0 proves or disproves it before anything else is built.
- Also per call: the reader moves its dead-media deadline on every frame (`media/src/call.rs` `read_loop`,
  `deadline.reset`); this is mostly a lock-free compare-and-swap (`extend_expiration`), but it is a timer per call that a
  timestamp already kept (`MediaStats::last_in_ms`) makes unnecessary.

Per call per second today: ~200 task wake-ups (reader 50 on I/O, writer 50 and agent 50 on timers, the STT task up to
50 on its channel while the speech gate is open) and ~300 timer-lock acquisitions.

### 1.2 What the industry does

- **FreeSWITCH**: `mod_timerfd` keeps one timer per interval, shared by every user of that interval; all 20 ms
  sessions wake from the same clock.
- **rtpengine**: a fixed set of timer threads, each with its own lock and ordered queue; objects are spread
  round-robin.
- **mediasoup**: one single-threaded worker per core; a room stays on one worker.
- **Asterisk**: a thread and a timer per channel, the costly way (its 4-core box projects to ~700 calls).

None of them puts a timer per stream behind one shared lock. They either share one clock or shard the timers.

## 2. Goals, non-goals, anti-goals

Goals:
- **G1** 3,500+ calls on one engine (16 workers, .88) with 0 late ticks (`vaani_pacer_drift_ms` > 13 ms) and 0 dropped
  frames, on the Dec 24 ladder (loadgen on .82, mocks, `NO_CALLER_AUDIO_SECONDS=0`).
- **G2** Lower engine core per talking call at 2,000 calls than the Dec 24 baseline (2.91 thousandths on 8 workers),
  measured A/B on the same box.
- **G3** Every change is behind a setting whose default is today's behaviour, for at least one release.

Non-goals:
- Shared UDP sockets, `recvmmsg`/`sendmmsg`, one socket for many calls (OPTIMIZATION_RND C1/C2; invariant 9). Later,
  only above ~5,000 calls a box.
- Dedicated pinned OS threads per shard (thread-per-core, A3). Shards are ordinary tokio tasks in this design.
- Batching the STT task's wake-ups (E3), the VAD's cost (E5), 8 kHz STT (E2).
- Several engines sharing campaigns (TECH_DEBT #5).

Anti-goals (a failure even if the ladder improves):
- Any change in what a caller hears or what Dograh records: transcripts, barge-in behaviour, timings in the call log,
  recordings.
- One call's panic or stall taking down other calls.
- A frame sent as two writes over AudioSocket (invariant 11).
- Reply latency up by more than 20 ms at p95.

## 3. Constraints

- The CLAUDE.md invariants. This design **changes invariant 4** (§5.6) and keeps 1, 3, 7, 8, 9 and 11.
- `#[tokio::main]` today; the runtime must stay multi-threaded (LLM, HTTP, Postgres, ARI and the SIP stack share it).
- Production runs 8 workers (`TOKIO_WORKER_THREADS=8`).
- No new dependencies.
- Load testing exists for AudioSocket only (`loadgen`). SIP has `bench_sip_calls` (SIPp peers, the agent replaced by
  an echo) and real test calls on .230 and .225; there is no SIP load generator with the real agent.
- The .88 and .82 runs are done by whoever has access to those boxes. This session can build and run on its 4-core
  sandbox only.

## 4. Approaches

| | Approach | Effort | Invariants | What it buys |
|---|---|---|---|---|
| A | **Tune tokio**: per-worker timer wheels (`Builder::enable_alt_timer()`, behind `--cfg tokio_unstable`) and no reader deadline timer | days | none | Removes the global lock if that is the cause; no CPU saving beyond it |
| B | **Media shards**: N shard tasks, each with one 20 ms interval, stepping every call it owns | 3–5 weeks | 4 | 1 interval per shard instead of 2 per call; ~100 fewer wake-ups per call-second; the ceiling set by CPU |
| C | B plus shared sockets and batched I/O | +2–3 weeks | 4, 9 | Removes the reader's wake-ups too |
| D | Two engines | 1–2 weeks | none | Capacity and resilience, but each engine keeps today's ceiling |

**Chosen: A then B, staged with a measured gate between them** (approved Dec 24). A is the cheapest test of the cause
and may meet G1 alone. B is the structural fix the industry uses, and the only one of these that meets G2. C waits for
a target above ~5,000 calls. D is worth doing for resilience, independently of this work.

## 5. The design

### 5.1 Stage 0: prove the cause (no production code)

A standalone benchmark, `crates/media/examples/tickbench.rs`:
- N fake calls. Each has the same two 20 ms `Interval`s (`MissedTickBehavior::Skip`) as a real call, plus a calibrated
  spin per tick (default 60 µs per call-tick, about what one call's tick costs at 2,000 calls: 2.91 thousandths of a
  core ≈ 58 µs per 20 ms).
- Three modes:
  - `default`: two intervals per call;
  - `alt`: the same, with `enable_alt_timer()`;
  - `shards`: S tasks, each with one interval, running its calls' spins in a loop.
- Reports, per N: ticks late by more than 13 ms, the process CPU, and context switches (from `/proc/self/status`).
- Run on N = 1,000 … 8,000, with `TOKIO_WORKER_THREADS` 4 here and 8 and 16 on .88.

**Gate 0:** the cause is confirmed if `default` shows a cliff that `alt` and `shards` don't, at the same CPU. If no
mode shows a cliff, the timer lock is not the cause: stop, and look at the scheduler (A2) and the kernel before B.

### 5.2 Stage 1: tune tokio (settings, defaults unchanged)

- **1a.** `main.rs` builds its runtime explicitly (`runtime::Builder::new_multi_thread().enable_all()`, which still
  reads `TOKIO_WORKER_THREADS`) and adds `enable_alt_timer()` when `TOKIO_ALT_TIMER=1`.
  - `tokio_unstable` goes in `.cargo/config.toml` (`[build] rustflags = ["--cfg", "tokio_unstable"]`). A `RUSTFLAGS`
    environment variable **replaces** those flags, so the frame-pointer profiling build must append
    `--cfg tokio_unstable` itself (written into LOADTEST.md and the plan). CI builds the same way.
  - Pin `tokio` to `=1.54.1` while the alternative timer is in use, because unstable APIs can change in a minor release.
  - The setting is logged at startup.
- **1b.** The reader keeps no deadline timer. The media's dead check moves to the writer's tick (or, under shards, the
  shard's tick), comparing `MediaStats::last_in_ms` with `MEDIA_DEAD_TIMEOUT_SECONDS`. The same `media.dead` log and
  metric, the same timeout, at most 20 ms later.

**Gate 1:** run the ladder at 3,000 and 3,500 on 16 workers, and 2,000 on 8, with `TOKIO_ALT_TIMER` 0 and 1, two runs
each.
- If G1 is met: report it. Stage 2 is then optional (it would serve G2 only), and you decide whether to go on.
- If not: go on to stage 2.

### 5.3 Stage 2: media shards

**The stepped agent.** `handler::run` today is a constructor, `a.start()`, and a ~40-line `select!` loop around
synchronous methods (`process_frame`, `hear_late`, `on_stt`, `on_event`, the recorder). It splits into:

```rust
pub struct Stepper { /* the Agent, its MediaIo, stt_events, events, backlog */ }
impl Stepper {
    pub fn new(cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> Self; // builds the Agent, calls start()
    /// One 20 ms step: drain caller frames (late ones heard first, as now), drain STT events and agent events,
    /// process the newest frame, mix the recording, and return the frame to send (None = silence).
    pub fn tick(&mut self) -> Option<Frame>;
    pub fn done(&self) -> bool;                  // cancelled or media closed
    pub fn finish(self) -> (Summary, Finisher);  // today's post-loop code, unchanged
}
```

- `run` becomes `Stepper` driven by its own interval: today's path, kept as `MEDIA_SHARDS=0`.
- Ordering inside a step is fixed: caller frames → STT events → agent events → `process_frame`. Today a `biased`
  select gives the tick priority, and events between ticks run in arrival order. In shards, events wait for the next
  step (≤ 20 ms).
- The max-duration, idle and false-interruption timers stay one-shot tasks that send `Event`s, as now. They are rare.

**The shard.**
- `MEDIA_SHARDS=N` (0 = off).
- A shard is one tokio task with one `Interval` (Skip), a `Vec` of its calls, and a channel for new calls.
- Each tick, for each call: `tick()`, then send the returned frame (or silence) through the call's **sink** (below).
  When `done()`, it removes the call, runs `finish()`, and sends the result back on the call's oneshot.
- **Start offsets.** Shard i starts its interval at i × 20/N ms, so the shards' packet bursts are spread across the
  20 ms.
- **Placement.** A new call goes to the shard with the fewest calls and stays there.
- **The API for the call managers.** `Shards::run(cfg, io, cancel).await -> (Summary, Finisher)`, the same shape as
  `handler::run`. So `src/sip/call.rs` and `src/ari/manager/call.rs` change one line each (`handler::run` →
  `agent_runner.run`), with the runner chosen once from the setting.
- **Panic isolation.** Each call's `tick()` runs under `std::panic::catch_unwind(AssertUnwindSafe(..))`. On a panic:
  log `agent.panic` with the `call_id`, count `vaani_agent_errors_total{stage="panic"}`, cancel that call's token, and
  drop it, so its oneshot closes. The call manager treats a closed oneshot as an ended call with reason `error`: it
  hangs up (BYE, or ARI hangup) and skips the Dograh record, as a panic loses it today. Other calls on the shard carry
  on.
- **Tick budget.**
  - Each tick's duration goes into a histogram, `vaani_shard_tick_ms`, and each shard's calls into a gauge,
    `vaani_shard_calls`.
  - A tick over 20 ms is skipped by the interval, as today's ticks are. The shard's calls then show as late ticks in
    `vaani_pacer_drift_ms`, which the shard observes once per tick.
  - Calls within a shard are stepped in a fixed order, so each call's frames leave at a steady 20 ms, offset by its
    place in the order.
  - Default N = 4 × the worker count: at 3,500 calls on 16 workers that is ~55 calls a shard, ~3.3 ms a tick at 60 µs
    a call.

**The sink: sending without a writer task.** `MediaIo` gains a choice of output:
- `Queue(mpsc::Sender<Frame>)`: today, with a writer task.
- `Direct(Box<dyn FrameSink + Send>)`: `fn send(&mut self, frame: &Frame) -> SinkResult`, never awaiting.
  - **SIP** (`RtpSink`): the call's `Arc<UdpSocket>`, the latched remote (shared with the reader, as now), the
    `Packetizer`, and a 172-byte buffer. `try_send_to` sends one datagram or nothing; `WouldBlock` drops the frame and
    counts it in `vaani_media_queue_dropped_total`; other errors use the existing back-off.
  - **AudioSocket** (`SocketSink`): the call's `OwnedWriteHalf` and the 643-byte buffer. `try_write` usually writes all
    643 bytes. If it writes only part, the rest is kept, sent first on the next tick, and that tick's new frame is
    dropped (counted), so a frame never interleaves with another. If it can't finish within one more tick, the media is
    closed, as a failed write is today (the stream can no longer be trusted).
- With shards on, `media::spawn` starts the reader only. The writer task is not started.

Per call per second after stage 2: the reader 50 (I/O) and the STT task up to 50, and no per-call timer. Per shard: 50
ticks.

### 5.4 Settings, logs, metrics

- Settings:
  - `TOKIO_ALT_TIMER` (0/1, default 0);
  - `MEDIA_SHARDS` (0 = off, default 0; when on, the number of shards; `auto` = 4 × workers).
  - Both are logged at startup and listed in the README's settings table.
- Logs: `shard.started` (index, offset), `agent.panic`.
- Metrics:
  - `vaani_shard_tick_ms` (histogram);
  - `vaani_shard_calls` (gauge, label `shard`, 0..N, a bounded label set);
  - existing pacer-drift, queue-dropped and media metrics, unchanged in meaning.

### 5.5 Rollout

1. The ladder with AudioSocket (comparable with Dec 24): `MEDIA_SHARDS` 0 vs auto, at 2,000 on 8 workers and 3,000,
   3,500 and 4,000 on 16.
2. `bench_sip_calls` at 1,000 and 3,000 with shards on and off. It is media-only, so the SIP shard path gets a test
   harness mode that runs it through `Shards` with the echo step.
3. Real SIP calls on .230 and .225 with shards on: the existing SIP real-calls checklist.
4. One campaign at production load with shards on, compared with Dec 11 (CPU per call, latency, interruptions).
5. Then make it the default; one release later, delete the writer tasks and the `run` loop.

### 5.6 Docs

- CLAUDE.md:
  - Invariant 4 becomes "**one reader task per call, and its media stepped by a shard** (one 20 ms interval per
    shard; never a task per frame); with `MEDIA_SHARDS=0`, reader and writer tasks as before".
  - Invariant 1 stays (the shard's interval is the pacer).
- `OPTIMIZATION_RND.md`: A4's status and the results.
- `BENCHMARK.md`: the stage 0, 1 and 2 results.
- `LOADTEST.md`: the `tokio_unstable` note for profiling builds.
- `AUDIO_PATH.html`: the shard in figure 1 and the tick table.

## 6. Tests (each fails if its behaviour breaks)

- **The stepped agent equals the loop.** The whole-call tests (`crates/agent/src/e2e_tests.rs`, testkit mocks) run
  through `run` and through a one-call `Shards`; the summary, the call-log events and the recording are equal.
- **Event latency.** An STT final transcript sent between ticks is acted on by the next tick (not later): a test with
  tokio's paused clock.
- **Placement.** Calls go to the least-loaded shard; a call ending frees its slot.
- **Ending.** A cancelled call's oneshot resolves within two ticks; media closing does the same.
- **Panic isolation.** On a shard of two calls, one agent's step panics. The other keeps sending frames every tick,
  and the panicking call's runner returns the error ending.
- **SIP sink.** Frames flow both ways on loopback through `RtpSink`, sequence and timestamp step by 1 and 160 per
  frame, and latching holds (as `src/sip/media.rs`'s existing tests, in shard mode).
- **AudioSocket sink.** A partial write is completed before the next frame, never interleaved. A peer that stops
  reading closes the media within two ticks.
- **The dead-media check without a timer** fires within 20 ms of the timeout, and not before it.
- **The runtime builder.** `TOKIO_ALT_TIMER=1` starts the alternative timer (a runtime test that sleeps and wakes).
- Postgres and Redis gating as usual; fmt and clippy clean; all 321 existing tests pass in both modes where they touch
  media.

## 7. Left to the builder

- Calibrating `tickbench`'s spin, and its exact output format.
- The internal layout of `Stepper` (whether it owns `Agent` or wraps it) and of the shard's call list.
- How the test harness runs `bench_sip_calls` through shards.
- The exact `auto` multiplier, if stage 2's tick histogram shows 4 × workers is wrong.
- Where in `media::call` and `sip::media` the sink types live.
