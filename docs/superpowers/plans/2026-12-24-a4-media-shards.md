# A4 Media Shards Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the ~3,000-call cliff of one engine on 16 workers, and cut the per-call scheduling cost, in three gated
stages: prove the cause, tune tokio, then step every call of a shard from one 20 ms clock.

**Architecture:**
- Stage 0 is a standalone benchmark (`tickbench`).
- Stage 1 adds two settings that are off by default:
  - the runtime is built explicitly, with tokio's per-worker timer behind `TOKIO_ALT_TIMER`;
  - the AudioSocket reader drops its per-frame deadline timer.
- Stage 2 (only on the owner's word after Gate 1):
  - the agent's `run` loop splits into a `Stepper`;
  - `MediaIo` gains an `Output` that is either today's queue to a writer task or a non-blocking `FrameSink`;
  - `Shards` are N tokio tasks, each with one interval, stepping their calls under `catch_unwind`, selected by
    `MEDIA_SHARDS`.

**Tech Stack:** Rust 2024, tokio 1.54.1 (`rt-multi-thread`, `--cfg tokio_unstable`), tokio-util, the existing
`vaani-media`, `vaani-agent` and `vaani-metrics` crates.

**Spec:** `docs/superpowers/specs/2026-12-24-a4-media-shards-design.md`

## Global Constraints

- Branch `sip-a4`. Never push to `main`, `neon` or `sip`.
- Every new behaviour is behind a setting whose default is today's behaviour: `TOKIO_ALT_TIMER` (default 0) and
  `MEDIA_SHARDS` (default 0).
- No new dependencies. tokio is pinned to `=1.54.1` in `[workspace.dependencies]` while the alternative timer is used.
- CLAUDE.md invariants 1, 3, 5–9 and 11 hold. Invariant 4 changes only under `MEDIA_SHARDS>0` (Task 11 rewrites it).
- `cargo fmt` (140 cols) and `cargo clippy --all-targets -- -D warnings` clean at the root before every commit.
- Tests: Postgres and Redis tests are gated on `DOGRAH_TEST_DB_URL` / `REDIS_TEST_URL`. Run them as CI does:
  `source /tmp/claude-0/s/195334935457/scratchpad/env.sh` (or set the URLs and `REQUIRE_TEST_SERVICES=1`). Wait for
  results by polling, never a fixed sleep.
- Logs: `call_id` on every call line, an `event` field. Errors: `anyhow` with `.context()`, no panic in the request
  path.
- Commit messages end with the session's `Co-Authored-By` and `Claude-Session` lines. No model names in commits.
- Late send = `vaani_pacer_drift_ms` > 13 ms. Calls per shard: N = 4 × worker count when `MEDIA_SHARDS=auto`. A partial
  AudioSocket flush that hasn't finished within 20 ms closes the media.

## Review Focus

1. **One slow call in a shard** (a 30 ms step): the shard's other calls must keep sending. Their late sends are counted,
   with no catch-up burst afterwards (Skip). Test in Task 9.
2. **A call ended mid-tick, and process shutdown:** every `Shards::run` future must resolve when its call's token is
   cancelled, including during `teardown_all`. A run left pending would hang shutdown and the post-call record. Test in
   Task 9.
3. **The SIP peer re-latches mid-call** (the first packet comes from another address): `RtpSink` must send to the new
   address from the next frame. Test in Task 6.
4. **A TCP peer that is slow but alive** (a full send buffer for a few milliseconds): the frame completes whole and the
   call carries on; it is not closed. Test in Task 7.
5. **Placement after many calls end:** shard counts must return to 0 with no leak, and a new call goes to the emptiest
   shard. Test in Task 9.

---

## Stage 0: prove the cause

### Task 1: `tickbench`, and the `tokio_unstable` build flag

**Files:**
- Create: `.cargo/config.toml`, `crates/media/examples/tickbench.rs`
- Modify: `Cargo.toml` (pin `tokio = { version = "=1.54.1", features = ["full"] }`; add
  `[workspace.lints.rust] unexpected_cfgs = { level = "warn", check-cfg = ['cfg(tokio_unstable)'] }` and
  `[lints] workspace = true` in each crate's `Cargo.toml`)

**Interfaces:**
- Produces: the `tokio_unstable` cfg for every build (later tasks use `#[cfg(tokio_unstable)]`).
- The CLI: `tickbench --mode default|alt|shards --calls N --secs S --spin-us U --shards K`.
- One output line per run:
  `mode=<m> workers=<w> calls=<n> ticks=<t> late=<l> late_pct=<p> cpu_cores=<c> ctx_switches_per_s=<x>`.

- [ ] **Step 1: Add `.cargo/config.toml`**

```toml
[build]
rustflags = ["--cfg", "tokio_unstable"]
```

- [ ] **Step 2: Write `tickbench`**
  - `default`: each fake call spawns two tasks, each looping on `media::call::new_ticker()` and spinning `spin-us/2` µs
    per tick (busy loop on `Instant`).
  - `alt`: the same, on a runtime built with `enable_alt_timer()`. Under `#[cfg(not(tokio_unstable))]` it exits with
    an error.
  - `shards`: K tasks, each with one `new_ticker()`, spinning `spin-us` for each of its calls per tick (calls split
    evenly).
  - Workers: from `TOKIO_WORKER_THREADS`, as tokio reads it.
  - A tick is late when its spacing from the same task's previous tick, minus 20 ms, is more than 13 ms.
  - Measure over `secs` after a 2 s warm-up.
  - CPU and context switches come from `/proc/self/stat` (utime + stime) and `/proc/self/status`
    (`voluntary_ctxt_switches` + `nonvoluntary_ctxt_switches`), sampled at the start and end of the window.

- [ ] **Step 3: Smoke run here (4 cores, the spin scaled down so CPU stays under ~50%)**

Run:
`for m in default alt shards; do TOKIO_WORKER_THREADS=4 cargo run -q --release -p vaani-media --example tickbench -- --mode $m --calls 2000 --secs 10 --spin-us 10 --shards 16; done`

Expected: three lines in the format above, each with `cpu_cores` < 2.0. The numbers themselves are not a gate.

- [ ] **Step 4: Full check**

Run: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`

Expected: clean; 321 passed, 3 ignored (with the env file sourced).

- [ ] **Step 5: Commit** `tickbench: tokio timer contention benchmark (A4 stage 0); build with tokio_unstable`

### Gate 0: operator on .88 (not this session)

Commands, for whoever has access to .88. Run only while production has no live calls (`vaani_calls_active` 0), and
abort if the box passes 70% CPU:
- `git checkout sip-a4 && cargo build --release -p vaani-media --example tickbench`
- For W in 8 and 16, mode in default, alt, shards (with `--shards $((4*W))`), and N in 1000 2000 3000 3500 4000 5000
  6000 8000: `TOKIO_WORKER_THREADS=$W ./target/release/examples/tickbench --mode $mode --calls $N --secs 30 --spin-us 60`

Record the lines in `docs/performance/BENCHMARK.md` under a new "A4 stage 0, tickbench" section.

The cause is confirmed if `default` shows a cliff in `late_pct` that `alt` and `shards` don't, at a similar
`cpu_cores`. Stage 1 doesn't wait for this gate.

## Stage 1: tune tokio

### Task 2: build the runtime explicitly; `TOKIO_ALT_TIMER`

**Files:**
- Create: `src/runtime.rs`
- Modify:
  - `src/main.rs`: drop `#[tokio::main]`. `fn main() -> Result<()>` first calls `config::load_dotenv()` (moved out of
    the async body), then builds the runtime with `runtime::build(runtime::alt_timer_from_env())`, then `block_on`s
    the old body (now `async fn run() -> Result<()>`).
    - Why: today `load_dotenv` runs after `#[tokio::main]` has started the runtime. So `TOKIO_WORKER_THREADS` in `.env`
      is ignored (on Dec 22 it had to go in a systemd drop-in), `TOKIO_ALT_TIMER` would be too, and `load_dotenv`'s
      `unsafe { set_var }` "before any other thread exists" claim is false.
    - Moving it first makes both settings work from `.env`, and makes the safety claim true. Variables already in the
      environment still win, as `load_dotenv` keeps them.
  - `README.md` (settings table), `docs/performance/LOADTEST.md`

**Interfaces:**
- Produces:
  - `pub fn alt_timer_from_env() -> bool` (true when `TOKIO_ALT_TIMER == "1"`);
  - `pub fn build(alt_timer: bool) -> std::io::Result<tokio::runtime::Runtime>`.

- [ ] **Step 1: Write the failing tests in `src/runtime.rs`**

```rust
#[test]
fn the_runtime_sleeps_and_wakes_with_either_timer() {
    for alt in [false, true] {
        let rt = build(alt).unwrap();
        let took = rt.block_on(async {
            let t = std::time::Instant::now();
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            t.elapsed()
        });
        assert!(took >= std::time::Duration::from_millis(30), "alt={alt}: {took:?}");
    }
}
#[test]
fn alt_timer_is_off_unless_set_to_1() { /* "" -> false, "0" -> false, "1" -> true, via a pure parse(&str) helper */ }
```

- [ ] **Step 2: Run them**

Run: `cargo test --bin vaani runtime`

Expected: FAIL (`build` not defined).

- [ ] **Step 3: Implement**
  - `build`: `Builder::new_multi_thread().enable_all()`. It still reads `TOKIO_WORKER_THREADS`.
  - When `alt_timer`, add `.enable_alt_timer()` under `#[cfg(tokio_unstable)]`. Without the cfg, log a `warn` with
    `event = "runtime.alt_timer_unavailable"` and build the default.
  - `main` logs `event = "runtime.started"` with `alt_timer` and the worker count once logging is up.

- [ ] **Step 4: Run them**

Run: `cargo test --bin vaani runtime`

Expected: PASS.

- [ ] **Step 5: Docs**
  - README: a row for `TOKIO_ALT_TIMER` | `0` | per-worker timer wheels (tokio's unstable alternative timer; needs the
    `tokio_unstable` build flag in `.cargo/config.toml`).
  - README: the `TOKIO_WORKER_THREADS` row now ends "can be set in `.env` (read before the runtime starts); the
    environment wins over `.env`". Say the same for `TOKIO_ALT_TIMER`.
  - RUNBOOK: if a systemd drop-in sets `TOKIO_WORKER_THREADS`, it still wins (environment first).
  - LOADTEST.md, "Running it": a `RUSTFLAGS` environment variable replaces `.cargo/config.toml`'s flags, so the profiling
    build is `RUSTFLAGS="--cfg tokio_unstable -C force-frame-pointers=yes" cargo build --release`.

- [ ] **Step 6: Full check** (as Task 1, Step 4), then **commit** `runtime: built explicitly; TOKIO_ALT_TIMER for tokio's per-worker timer`

### Task 3: the AudioSocket dead-media check without a timer

**Files:**
- Modify: `crates/media/src/call.rs` (`read_loop` loses `deadline`; the writer's tick checks quiet time)

**Interfaces:**
- Produces:
  - `MediaStats::quiet_for(&self) -> Duration`: time since the latest caller frame, or since the connection was set
    up if none came.
  - `pub(crate) fn dead(stats: &MediaStats, dead_after: Duration) -> bool`: true when `dead_after > 0` and
    `quiet_for() >= dead_after`.
  - Task 5's `MediaIo::check_dead` reuses `dead`.

- [ ] **Step 1: Write the failing tests in `crates/media/src/call.rs` tests**

```rust
#[tokio::test]
async fn silent_peer_is_declared_dead_after_the_timeout_not_before() {
    // spawn with dead_after = 150 ms; the client connects and sends nothing
    // assert !io.closed.is_cancelled() at 120 ms; closed within 400 ms (poll every 10 ms)
    // assert metrics MEDIA_WATCHDOG_TIMEOUTS rose by 1
}
#[tokio::test]
async fn a_peer_sending_every_20ms_is_never_declared_dead() {
    // dead_after = 100 ms; the client writes an audio frame every 20 ms for 500 ms; assert !io.closed.is_cancelled()
}
```

- [ ] **Step 2: Run them**

Run: `cargo test -p vaani-media dead`

Expected: the first passes already (today's timer). Then add, in the same test file:
`fn read_loop_has_no_deadline_timer()`, a source-level check that `include_str!("call.rs")` has no `time::sleep(dead_after)`.
Expected: FAIL.

- [ ] **Step 3: Implement**
  - Remove the reader's deadline and its `select!` arm.
  - In the writer's loop, right after the tick: `if dead(&stats_w, dead_after) { warn media.dead (same fields as
    today); MEDIA_WATCHDOG_TIMEOUTS += 1; closed_w.cancel(); break }`.
  - `src/sip/media.rs` is not touched: SIP keeps its keep-alive.

- [ ] **Step 4: Run them**

Run: `cargo test -p vaani-media`

Expected: all PASS.

- [ ] **Step 5: Full check, then commit** `media: AudioSocket dead check from the caller's last frame, no per-frame timer`

### Gate 1: operator on .88; STOP here and report to the owner

The Dec 24 ladder. Method: `BENCHMARK.md` "Load ladder on .88, Dec 24" and `OPTIMIZATION_RND.md` §6; running
loadgen: `LOADTEST.md`; scripts: `tools/loadtest/` once committed:
- engine on .88, loadgen on .82, `NO_CALLER_AUDIO_SECONDS=0`;
- 3,000 and 3,500 calls on `TOKIO_WORKER_THREADS=16`, and 2,000 on 8;
- each with `TOKIO_ALT_TIMER=0` and `=1`, two runs each.

Record late sends, dropped frames, engine cores and loadgen's agent audio and gaps in `BENCHMARK.md` and
`OPTIMIZATION_RND.md` §6.
- If 3,500 is clean with `TOKIO_ALT_TIMER=1`, G1 is met.
- **Stage 2 starts only when the owner says so**, whatever Gate 1 shows.

## Stage 2: media shards

**Stage 2 review points.** Besides the whole-branch review at the end, a fresh independent review runs **after Task 7**
(the AudioSocket partial-write flush, invariant 11's 5 ms rule) and **after Task 9** (the shards). These are the two
places where a mistake shows only under load or across a network, not in unit tests. Fix what those reviews find before
the next task.

### Task 4: the stepped agent (`Stepper`), behaviour unchanged

**Files:**
- Modify: `crates/agent/src/handler/mod.rs` (`run` becomes a thin loop over `Stepper`)

**Interfaces:**
- Produces, in `handler`:

```rust
pub struct Stepper { /* Agent, MediaIo, stt_events, events, backlog, cancel */ }
impl Stepper {
    pub fn new(cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> Self; // spawns max-duration timer, start()
    pub fn take_frames(&mut self) -> Frame;   // late ones heard (hear_late + recorder.late), returns the newest or SILENCE
    pub fn drain_events(&mut self);           // try_recv loops: stt_events -> on_stt, then events -> on_event
    pub fn play(&mut self, newest: Frame);    // process_frame, recorder.frame, emit (Task 5) / today's try_send
    pub fn tick(&mut self);                   // take_frames, drain_events, play — the shard's step, in this order
    pub fn done(&self) -> bool;               // cancel or media.closed cancelled
    pub fn call_id(&self) -> &str;
    pub fn finish(self) -> (Summary, Finisher); // today's post-loop code, moved verbatim
}
```

- [ ] **Step 1: Baseline**

Run: `cargo test -p vaani-agent`

Expected: 60 passed (record the exact count).

- [ ] **Step 2: Refactor**
  - `run` builds a `Stepper`, then loops: `select! { biased; cancelled => break, media_closed => break,
    tick.tick() => { let f = s.take_frames(); s.play(f) }, Some(ev) = stt_events => on_stt, Some(ev) = events =>
    on_event }`, then `s.finish()`.
  - To keep the select arms, `Stepper` exposes `pub(crate) fn recv_parts(&mut self)` returning `&mut` to the two
    receivers, or `run` keeps them outside the `Stepper` and hands them in. Builder's choice, but the event order of
    today's path must not change.

- [ ] **Step 3: Run**

Run: `cargo test -p vaani-agent`

Expected: the same count as Step 1, all PASS. This is a pure move: no test changes.

- [ ] **Step 4: Full check, then commit** `agent: run loop over a Stepper (no behaviour change)`

### Task 5: `MediaIo` output: queue or direct sink

**Files:**
- Modify:
  - `crates/media/src/call.rs`: `MediaIo`, `Output`, `FrameSink`, `SinkResult`, `emit`, `check_dead`
  - `crates/agent/src/handler/mod.rs`: `play` uses `emit`
  - `crates/agent/src/e2e_tests.rs` (`rig_tuned`), `src/sip/media.rs`, `src/sip/bench.rs`, and every `MediaIo { ..
    outbound .. }` site
  - `crates/metrics/src/lib.rs`: nothing new here

**Interfaces:**
- Produces:

```rust
pub enum SinkResult { Sent, Dropped, Closed }
pub trait FrameSink: Send { fn send(&mut self, frame: &Frame) -> SinkResult; }
pub enum Output { Queue(mpsc::Sender<Frame>), Direct(Box<dyn FrameSink>) }
pub struct MediaIo { pub inbound, pub output: Output, pub closed, pub stats, pub dead_after: Duration, last_sent: Option<Instant> }
impl MediaIo {
    /// Queue: Some(f) -> try_send (full: MEDIA_QUEUE_DROPPED += 1, false); None -> nothing (the writer sends silence).
    /// Direct: sends f or SILENCE every call; counts packets_out / silence_out; observes PACER_DRIFT_MS as this call's
    /// spacing since its previous send minus 20 ms; Dropped -> MEDIA_QUEUE_DROPPED; Closed -> closed.cancel().
    /// Returns true when a real frame was accepted.
    pub fn emit(&mut self, frame: Option<Frame>) -> bool;
    /// AudioSocket with Direct output: Task 3's `dead` check; on true it logs media.dead and cancels `closed`.
    pub fn check_dead(&mut self, call_id: &str) -> bool;
}
```

- [ ] **Step 1: Write the failing tests (media crate)**

```rust
#[test]
fn direct_output_sends_silence_when_there_is_no_frame() { /* CountingSink; emit(None) x3 -> 3 sends, all SILENCE, silence_out == 3 */ }
#[test]
fn direct_output_observes_pacer_drift_once_per_send() { /* metrics::PACER_DRIFT_MS count rises by sends-1 (testing feature count()) */ }
#[test]
fn a_closed_sink_cancels_the_media() { /* sink returns Closed -> io.closed.is_cancelled() */ }
#[test]
fn queue_output_drops_when_full_and_counts_it() { /* cap 5; 6th emit(Some) -> false, MEDIA_QUEUE_DROPPED +1 */ }
```

- [ ] **Step 2: Run them**

Run: `cargo test -p vaani-media output`

Expected: FAIL (types missing).

- [ ] **Step 3: Implement**
  - The types and methods above.
  - Today's writer-task paths construct `Output::Queue`.
  - `play` calls `self.media.emit(out)` and calls `a.sent(&out)` when it returns true.
  - In Queue mode the agent's behaviour is unchanged.

- [ ] **Step 4: Run all**

Run: `cargo test`

Expected: 321 + the new tests PASS.

- [ ] **Step 5: Full check, then commit** `media: MediaIo output is a queue to the writer or a direct sink`

### Task 6: SIP direct sink (`RtpSink`)

**Files:**
- Modify: `src/sip/media.rs` (`RtpSink`; `spawn` gains `direct: bool`; when true, no writer task)
- Modify: `crates/metrics/src/lib.rs` (`RTP_SEND_ERRORS: AtomicU64`, rendered as `vaani_rtp_send_errors_total`)

**Interfaces:**
- Consumes: `FrameSink`, `SinkResult`, `Output::Direct` (Task 5).
- Produces:
  - `pub fn spawn(call_id, socket, remote, codec, cancel, direct: bool) -> MediaIo`;
  - `struct RtpSink { socket: Arc<UdpSocket>, remote: <the shared latched address the reader updates>, packetizer:
    Packetizer, buf: [u8; PACKET] }`.
  - `RtpSink::send`: `try_send_to`. `WouldBlock` gives `Dropped`; any other error gives `RTP_SEND_ERRORS += 1` and
    `Sent`, as the writer ignores errors today.

- [ ] **Step 1: Write the failing tests (port the loopback tests to direct mode)**

```rust
#[tokio::test]
async fn direct_frames_flow_both_ways_on_loopback() { /* spawn(.., direct=true); emit 10 frames; peer receives 10 packets, seq +1, ts +160 */ }
#[tokio::test]
async fn direct_sink_follows_the_latch() { /* Review Focus 3: first packet from `actual`; next emits arrive at `actual`, none at the SDP address */ }
#[tokio::test]
async fn sip_media_has_no_dead_check() { /* direct=true; no RTP for 300 ms; io.dead_after == ZERO and check_dead() == false; closed not cancelled */ }
```

- [ ] **Step 2: Run them**

Run: `cargo test --bin vaani sip::media::tests::direct`

Expected: FAIL.

- [ ] **Step 3: Implement.** Existing callers pass `direct: false` for now; Task 10 wires the setting.

- [ ] **Step 4: Run**

Run: `cargo test --bin vaani sip::media`

Expected: all PASS.

- [ ] **Step 5: Full check, then commit** `sip media: a direct RTP sink (no writer task)`

### Task 7: AudioSocket direct sink (`SocketSink`) with the partial-write flush

**Files:**
- Modify: `crates/media/src/call.rs` (`SocketSink`; `spawn` gains `direct: bool`)
- Modify: `crates/metrics/src/lib.rs` (`AUDIOSOCKET_PARTIAL_WRITES: AtomicU64`, rendered as
  `vaani_audiosocket_partial_writes_total`)

**Interfaces:**
- Produces:
  - `pub fn spawn(call_id, stream, dead_after, cancel, direct: bool) -> MediaIo`.
  - `SocketSink::send`:
    1. If a flush is pending: `Dropped`.
    2. Otherwise `try_write` the 643-byte frame (`audiosocket` header + payload, built as `write_frame` does).
    3. A full write gives `Sent`. `WouldBlock` with 0 bytes written gives `Dropped`.
    4. A partial write `n < 643`: `AUDIOSOCKET_PARTIAL_WRITES += 1`; spawn one flush task that `write_all`s the rest,
       under a 20 ms `tokio::time::timeout`; mark pending until it ends. On timeout or error the flush cancels `closed`.
       It returns `Sent`.
    5. A write error gives `Closed`.
  - The write half is shared by the sink and the flush: `Arc<tokio::sync::Mutex<OwnedWriteHalf>>`, where the sink
    uses `try_lock`, or the builder's equivalent. It must never block the shard.

- [ ] **Step 1: Write the failing tests**

```rust
#[tokio::test]
async fn a_partial_write_completes_whole_before_any_later_frame() {
    // Review Focus 4: TcpSocket with set_send_buffer_size(4096) on our side; the peer reads nothing for 5 ms, then reads all.
    // Emit 200 distinct frames (first 2 bytes = index) every 1 ms; then read the stream:
    // it parses into whole 643-byte frames, indices strictly increasing, and the media is NOT closed.
}
#[tokio::test]
async fn a_peer_that_never_reads_closes_the_media_after_the_flush_stalls() {
    // The peer never reads; emit until AUDIOSOCKET_PARTIAL_WRITES rises; io.closed cancelled within 20 ms + 100 ms slack (poll).
}
```

- [ ] **Step 2: Run them**

Run: `cargo test -p vaani-media partial`

Expected: FAIL.

- [ ] **Step 3: Implement.** Existing callers pass `direct: false`.

- [ ] **Step 4: Run**

Run: `cargo test -p vaani-media`

Expected: all PASS.

- [ ] **Step 5: Full check, then commit** `media: a direct AudioSocket sink; a partial write is flushed at once (invariant 11)`

### Task 8: the agent-error ending and the panic guard for today's path

**Files:**
- Modify:
  - `crates/agent/src/calllog.rs` (`pub const AGENT_ERROR: &str = "agent_error";`)
  - `crates/metrics/src/lib.rs` (`ERROR_STAGES` gains `"panic"`, `[&str; 9]`, `AGENT_ERRORS` of 9)
  - `crates/agent/src/handler/mod.rs` (`pub async fn run_guarded`)
  - `crates/agent/src/extract.rs` (`Finisher::none(call_id: String, llm: LlmClient) -> Finisher`)

**Interfaces:**
- Produces:
  - `pub fn error_summary() -> Summary` (end reason `AGENT_ERROR`, otherwise default).
  - `pub async fn run_guarded(cfg, io, cancel) -> (Summary, Finisher)`: wraps `run` in
    `futures_util::FutureExt::catch_unwind(AssertUnwindSafe(..))`. On a panic it logs `error` with `call_id`,
    `event = "agent.panic"`, calls `metrics::agent_error("panic")`, cancels `cancel`, and returns
    `(error_summary(), Finisher::none(..))`.
  - Test seam, `#[cfg(any(test, feature = "testing"))] pub static PANIC_CALL: Mutex<Option<String>>`. `Stepper::play`
    panics when it holds this call's `call_id`. It is keyed by call so tests running in parallel are unaffected; in
    release builds it doesn't exist.

- [ ] **Step 1: Write the failing test (agent e2e rig)**

```rust
#[tokio::test]
async fn a_panicking_agent_returns_the_agent_error_ending_and_cancels_the_call() {
    // rig with run_guarded; set PANIC_CALL to the rig's call_id; the rig's done handle yields summary.end_reason == Some("agent_error");
    // rig.cancel is cancelled; vaani_agent_errors_total{stage="panic"} rendered as 1 more
}
```

- [ ] **Step 2: Run it**

Run: `cargo test -p vaani-agent panicking`

Expected: FAIL.

- [ ] **Step 3: Implement**

- [ ] **Step 4: Run**

Run: `cargo test -p vaani-agent`

Expected: all PASS.

- [ ] **Step 5: Full check, then commit** `agent: a panicking call ends as agent_error instead of leaking`

### Task 9: `Shards`

**Files:**
- Create: `crates/agent/src/shards.rs` (and `pub mod shards;` in `lib.rs`)
- Modify: `crates/metrics/src/lib.rs`:
  - `SHARD_TICK_MS: Histogram<9>` with bounds `[1, 2, 5, 10, 15, 20, 30, 50, 100]`, rendered as `vaani_shard_tick_ms`;
  - `SHARD_CALLS: OnceLock<Vec<AtomicU64>>` set by `init_shards(n)`, rendered as `vaani_shard_calls{shard="i"}`.

**Interfaces:**
- Consumes: `Stepper` (Task 4), `error_summary`, `Finisher::none`, `AGENT_ERROR`, `PANIC_CALL` (Task 8),
  `MediaIo::emit` / `check_dead` (Task 5).
- Produces:

```rust
/// What a shard steps; `Stepper` is the real one, tests and the SIP bench supply others.
pub trait Steppable: Send + 'static {
    fn tick(&mut self);
    fn done(&self) -> bool;
    fn call_id(&self) -> &str;
    fn finish(self: Box<Self>) -> (Summary, Finisher);
    /// What to hand back if `tick` panicked: the error summary and a finisher with nothing pending.
    fn on_panic(&self) -> (Summary, Finisher);
}
pub struct Shards { /* per shard: an mpsc::UnboundedSender<Placed>, an AtomicUsize call count */ }
impl Shards {
    pub fn new(n: usize) -> Arc<Shards>;     // spawns n tasks; shard i's interval starts at now + i*20ms/n
    pub async fn run_call(&self, call: Box<dyn Steppable>, cancel: CancellationToken) -> (Summary, Finisher);
    pub async fn run(&self, cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> (Summary, Finisher); // Stepper::new + run_call
    pub fn calls(&self) -> Vec<usize>;
}
```

- Each shard tick:
  1. Take newly placed calls.
  2. For each call in order: `catch_unwind(AssertUnwindSafe(|| call.tick()))`. A panic: `agent.panic` log, metric,
     cancel the call's token, send `on_panic()` back, remove the call. Otherwise, if `done()`, send `finish()` back and
     remove it.
  3. Observe the tick's duration in `SHARD_TICK_MS`.
  4. Update `SHARD_CALLS[i]` and the shard's count.
- `run_call` places the call on the shard with the smallest count. It awaits a oneshot; a closed oneshot (the shard
  died) returns `on_panic()`, computed before placing.

- [ ] **Step 1: Write the failing tests (`crates/agent/src/shards.rs` tests, with a `FakeCall: Steppable` that counts ticks)**

```rust
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_go_to_the_least_loaded_shard_and_counts_return_to_zero() { /* Review Focus 5: 2 shards, place 4 -> [2,2]; end all -> [0,0]; place 1 -> lands on a 0 shard */ }
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_call_resolves_within_two_ticks() { /* Review Focus 2: cancel token -> run_call returns in <= 60 ms (poll) */ }
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_call_does_not_stop_its_neighbour() { /* one shard, FakeCall A panics on tick 3, B counts; after 200 ms B.ticks >= 8, A's run_call returned AGENT_ERROR */ }
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_call_makes_late_ticks_but_no_burst() { /* Review Focus 1: A spins 30 ms per tick; B's ticks over 300 ms <= 300/20; SHARD_TICK_MS has samples in le=50 */ }
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shards_start_staggered() { /* 4 shards: first-tick instants are about 5 ms apart (within 3 ms) */ }
```

- [ ] **Step 2: Run them**

Run: `cargo test -p vaani-agent shards`

Expected: FAIL.

- [ ] **Step 3: Implement `Shards` and `impl Steppable for Stepper`.** `Stepper::tick` also calls
  `media.check_dead(call_id)` first, for AudioSocket direct output only (`dead_after > 0`).

- [ ] **Step 4: Write the equality tests (`crates/agent/src/e2e_tests.rs`)**
  - `rig_tuned` gains a `via_shards: bool`: when true, the agent runs through `Shards::new(1).run(..)` with
    `Output::Queue` (the rig's `outbound` receiver still works).
  - Run three existing tests in both modes, via a macro or a loop:
    - `llm_opening_is_spoken_in_full_then_agent_listens`;
    - `confirmed_barge_in_pauses_then_cuts_all_five`;
    - `a_recorded_greeting_plays_without_tts_and_is_remembered_as_its_transcript`.
  - Add `shard_mode_summary_matches_run_mode`. It runs the same scripted call (opening, one caller turn, one reply,
    cancel) both ways and asserts the summary is equal in `end_reason`, `user_turns`, `agent_replies`, `barge_ins`,
    `nodes_visited`, and in event kinds in order. Each event's time must be within 20 ms of the other run's, measured
    from call start.
  - Add `a_transcript_between_ticks_is_acted_on_in_shard_mode`: in shard mode, send a final transcript through
    `stt_tx`. The LLM mock receives the request within 500 ms (poll `llm_reqs`), so events are drained each tick, not
    stuck.

- [ ] **Step 5: Run**

Run: `cargo test -p vaani-agent`

Expected: all PASS.

- [ ] **Step 6: Full check, then commit** `agent: media shards step their calls from one clock each`

### Task 10: `MEDIA_SHARDS` wiring

**Files:**
- Modify:
  - `src/config.rs`: `media_shards: usize`, parsed from `MEDIA_SHARDS`: `"0"` gives 0, `"auto"` gives 4 ×
    (`TOKIO_WORKER_THREADS` or `available_parallelism`), a number gives that number; anything else is an error.
  - `crates/agent/src/shards.rs`: `pub enum Runner { Direct, Shards(Arc<Shards>) }`, with
    `pub fn new(n: usize) -> Runner` (0 = `Direct`) and `pub async fn run(&self, cfg, io, cancel) -> (Summary, Finisher)`.
    `Direct` runs `handler::run_guarded`; `Shards` runs `Shards::run`. **No global**: each call manager owns its runner,
    so tests choose their mode through their own config.
  - `src/ari/manager/mod.rs` (`Manager::new` builds `runner: Runner::new(cfg.media_shards)`) and `call.rs`
    (`handler::run` → `self.runner.run`; `media_call::spawn(.., direct: self.cfg.media_shards > 0)`).
  - `src/sip/call.rs` (`Shared` gets the same `runner` field, built where `Shared` is built from the config; then
    `media::spawn(.., direct: cfg.media_shards > 0)`).
  - `Shards::new` logs `shard.started` per shard (index, offset ms).
  - `README.md` (settings table).

**Interfaces:**
- Consumes: `Shards` (Task 9), `run_guarded` (Task 8), `spawn(.., direct)` (Tasks 6, 7).
- Produces: `MEDIA_SHARDS`; `Runner::new(n)`; `Runner::run(cfg, io, cancel)`.

- [ ] **Step 1: Write the failing tests**

```rust
// src/config.rs
#[test] fn media_shards_parses_0_auto_and_numbers() { /* "0"->0, "8"->8, "auto" with TOKIO_WORKER_THREADS=4 -> 16, "x" -> Err */ }
// src/sip tests, with the scripted mock peer (testpeer.rs) and a test config with media_shards = 2
#[tokio::test] async fn a_sip_call_runs_through_shards_and_sends_rtp() { /* the peer receives RTP every ~20 ms; the call ends on BYE; the port is freed */ }
#[tokio::test] async fn a_panicking_sip_call_still_sends_bye_and_frees_its_port() { /* PANIC_CALL = this call's id; the peer gets BYE; MEDIA_PORTS_IN_USE back to 0; call.summary has end_reason agent_error */ }
```

- [ ] **Step 2: Run them**

Run: `cargo test --bin vaani media_shards sip::`

Expected: the new tests FAIL.

- [ ] **Step 3: Implement.** The README row: `MEDIA_SHARDS` | `0` | `0` = two media tasks per call, as before; `N` or
  `auto` (4 × workers) = each call's audio stepped by one of N shards from one 20 ms clock (A4).

- [ ] **Step 4: Run all**

Run: `cargo test`

Expected: all PASS, with Postgres and Redis.

- [ ] **Step 5: Smoke test against the real binary (here)**
  - Run the engine plus `loadgen --concurrent 20 --call-secs 20 --duration 40`, as in `LOADTEST.md`, with
    `MEDIA_SHARDS=auto LOAD_SHED_CPU_PERCENT=0`.
  - Expected: `RESULT: every call was set up and kept its audio.`, agent audio 1.00, 0 gaps.

- [ ] **Step 6: Full check, then commit** `MEDIA_SHARDS: the call managers run agents through shards`

### Task 11: SIP bench through shards; docs

**Files:**
- Modify:
  - `src/sip/bench.rs`: `BENCH_SHARDS=N` (0 = today's echo task). With it set, each call is an `EchoCall:
    Steppable`: each tick, the newest caller frame from `inbound` is sent back with `emit` on a direct `RtpSink`.
  - `CLAUDE.md`: invariant 4, the Layout line for `crates/agent/src/` (`shards.rs`), and the conventions line about
    settings.
  - `docs/performance/OPTIMIZATION_RND.md`: the A4 status line. `docs/architecture/AUDIO_PATH.html`: in figure 1's
    note and the tick table, "with MEDIA_SHARDS, a shard's one clock steps the call". Edit the HTML in place; the
    generator isn't in the repo.

- [ ] **Step 1: Run the bench both ways here**

Run: `BENCH_CALLS=200 cargo test --release bench_sip_calls -- --ignored --nocapture`, then the same with
`BENCH_SHARDS=8`.

Expected: both pass, with `late_ticks_over_5ms` printed.

- [ ] **Step 2: Invariant 4 text**

> **Two tasks per call** (reader, writer) joined to the agent by bounded channels — or, with `MEDIA_SHARDS>0`, **one
> reader task per call, and its media stepped by a shard** (one 20 ms interval per shard,
> `crates/agent/src/shards.rs`); never a task per frame.

Keep the cap-5 and cap-50 details.

- [ ] **Step 3: Full check, then commit** `A4: SIP bench through shards; docs`

### Gate 2 and rollout: operator and owner (not this session)

1. The ladder as in Gate 1:
   - `MEDIA_SHARDS=0` against `auto`, at 2,000 on 8 workers and at 3,000, 3,500 and 4,000 on 16;
   - each also with `TOKIO_ALT_TIMER` set as Gate 1 decided;
   - pass: G1 (3,500+ with 0 late sends, 0 dropped, agent audio 1.00) and G2 (core per call at 2,000 below 2.91
     thousandths).
2. `bench_sip_calls` at 1,000 and 3,000 calls on .88, `BENCH_SHARDS` 0 and 64.
3. Real SIP calls on .230 and .225 with `MEDIA_SHARDS=auto`: the SIP real-calls checklist.
4. One production campaign with shards on, compared with Dec 11.
5. Default on; one release later, delete the writer tasks and the old loop.
