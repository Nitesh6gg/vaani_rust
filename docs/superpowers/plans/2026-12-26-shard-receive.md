# Shard Receive Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** With `MEDIA_SHARDS>0` and `SHARD_RECEIVE=1`, each shard reads its calls' own sockets on its 20 ms tick, so a
call has no media task and its packets wake nothing.

**Architecture:**
- Stage 0 extends `tickbench` to measure reader tasks against shard reading over real UDP sockets. **Stop at Gate 0**
  unless shard reading is ≥ 5% cheaper.
- Stage 1:
  - gives `MediaIo` an `Input` (today's queue, or a direct `FrameSource` read by the shard), with one read method both
    the agent and the SIP bench use;
  - adds an AudioSocket source and an RTP source over sockets taken out of tokio's epoll (`into_std()`);
  - wires it behind `SHARD_RECEIVE` through a `MediaMode` that replaces `Runner::direct_media()`.

**Tech Stack:** Rust 2024, tokio `=1.54.1`, `libc` (already a workspace dependency), the `vaani-media`, `vaani-agent`
and root crates.

**Spec:** `docs/superpowers/specs/2026-12-26-shard-receive-design.md`

## Global Constraints

- Branch `sip-a4`, PR into `neon`. Never push to `main`.
- `SHARD_RECEIVE` defaults to `0`. With `0`, or with `MEDIA_SHARDS=0`, behaviour is exactly today's: the A4 shard path
  must not change (A4 is mid-rollout).
- `SHARD_RECEIVE=1` with `MEDIA_SHARDS=0` logs one warning, `event = "config.shard_receive_ignored"`, and runs as with 0.
- At most `INBOUND_QUEUE` (50) caller frames per call per tick; extra frames are dropped and counted in
  `MEDIA_INBOUND_DROPPED` and `stats.inbound_dropped`.
- No allocation per frame or per packet (invariant 3). Per-call buffers are bounded: AudioSocket ~4 KB; RTP 4 slots of
  512 bytes.
- A partly written AudioSocket frame is still finished at once by a flush task, within the existing 20 ms deadline
  (invariant 11).
- No new dependencies. `cargo fmt` (140 cols), `cargo clippy --all-targets -- -D warnings`, tests per CLAUDE.md
  (polling, never a fixed sleep to wait for a result).
- Commit messages end with the session's `Co-Authored-By` and `Claude-Session` lines.

## Review Focus

1. **A TCP read that fills the whole buffer:** more is waiting. The source must read again in the same tick and lose
   nothing. Test in Task 3.
2. **A hangup frame in the same read as audio frames:** the audio before it is heard, then the media closes. Test in
   Task 3.
3. **A call cancelled while its shard is reading** (caller hangs up, shutdown): the run returns within two ticks and the
   socket is closed (the far end sees EOF). Test in Task 3.
4. **An oversized datagram on the RTP port** (1,500 bytes, longer than a slot): dropped and counted, no panic, the call
   carries on. Test in Task 4.
5. **Receive errors interleaved with good packets** (ICMP unreachable after a send): a good packet resets the count, so
   scattered errors never end the call. Test in Task 4.

---

## Stage 0: prove it

### Task 1: `tickbench` receive modes

**Files:**
- Modify: `crates/media/examples/tickbench.rs`, `docs/performance/LOADTEST.md` (a "tickbench receive modes" paragraph)

**Interfaces:**
- New modes:
  - `--mode send --calls N --to <ip>:<first_port>`: one 172-byte UDP packet per call every 20 ms, to ports
    `first_port .. first_port+N`, from one task on `new_ticker()`. Runs until killed.
  - `--mode recv-tasks --calls N --listen <ip>:<first_port> --shards K`: a reader task per socket
    (`recv_from().await` into a cap-50 `mpsc` channel), K shard tasks on `new_ticker()` draining their calls' channels
    each tick.
  - `--mode recv-shards --calls N --listen <ip>:<first_port> --shards K`: K shard tasks, each with the std non-blocking
    sockets of its calls (`tokio::net::UdpSocket::into_std()` or a plain std socket with `set_nonblocking(true)`),
    reading each until `WouldBlock` on every tick.
- Output: the existing line format, plus `packets=<received in the window>`. CPU, context switches and `late` as today
  (`late` = a shard tick > 33 ms after the previous one).

- [ ] **Step 1: Implement the three modes.** The receive modes do no other work per packet than counting it, so the two
  modes differ only in how packets get to the shard.
- [ ] **Step 2: Smoke run here**

  Run:
  `cargo run -q --release -p vaani-media --example tickbench -- --mode send --calls 500 --to 127.0.0.1:40000 & sleep 1; for m in recv-tasks recv-shards; do TOKIO_WORKER_THREADS=4 cargo run -q --release -p vaani-media --example tickbench -- --mode $m --calls 500 --listen 127.0.0.1:40000 --shards 16 --secs 10; done; kill %1`

  Expected: two lines, each with `packets` ≈ 500 × 50 × 10 (within 2%). The numbers aren't a gate here.
- [ ] **Step 3: Full check:** `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`, all pass.
- [ ] **Step 4: Commit:** `tickbench: receive modes (reader tasks against shard reading), with a separate sender`

### Gate 0: operator on .88 + .82; STOP and report to the owner

- Build on both boxes; the sender runs on .82: `tickbench --mode send --calls N --to <.88>:40000`.
- On .88, for workers W = 8 and 16, with `TOKIO_ALT_TIMER` unset (tickbench builds its own runtime): run
  `recv-tasks` and `recv-shards` with `--shards $((4*W))`, at N = 2,000 and 3,500, 30 s each, interleaved, twice.
- Record in `BENCHMARK.md` under "Shard receive, stage 0".
- **Pass:** `recv-shards` uses ≥ 5% fewer `cpu_cores` than `recv-tasks` at both N, with `late_pct` no worse and
  `packets` equal.
- **Fail:** stop; the engine is not changed.
- **Task 2 starts only on the owner's word after Gate 0.**

## Stage 1: the engine, behind `SHARD_RECEIVE`

### Task 2: `MediaIo` input: queue or direct source

**Files:**
- Modify:
  - `crates/media/src/call.rs`: `Input`, `FrameSource`, `SourceState`, `MediaMode`, `MediaIo::read_frames`
  - `crates/agent/src/handler/mod.rs` (`Stepper::take_frames` uses `read_frames`)
  - `src/sip/bench.rs` (`echo_newest` uses `read_frames`)
  - `crates/agent/src/e2e_tests.rs` and every `MediaIo::new(` call (field rename)

**Interfaces:**
- Produces, in `media::call`:

```rust
pub enum SourceState { Open, Closed }
pub trait FrameSource: Send {
    /// Reads everything waiting without blocking; each caller frame to `out`, in order; updates the call's MediaStats.
    fn read(&mut self, out: &mut dyn FnMut(Frame)) -> SourceState;
}
pub enum Input { Queue(mpsc::Receiver<Frame>), Direct(Box<dyn FrameSource>) }
/// How a call's media runs: today's two tasks, a shard writing (A4), or a shard reading and writing (shard receive).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaMode { Tasks, Direct, Receive }
impl MediaIo {
    pub fn new(input: Input, output: Output, closed: CancellationToken, stats: Arc<MediaStats>, dead_after: Duration) -> Self;
    /// Every caller frame waiting, oldest first, at most INBOUND_QUEUE; returns how many it gave `out`.
    /// Direct: frames past INBOUND_QUEUE in one read are dropped and counted; on Closed it calls stats.media_ended()
    /// and cancels `closed`, once.
    pub fn read_frames(&mut self, out: &mut impl FnMut(Frame)) -> usize;
}
```

- `MediaIo.inbound` becomes `MediaIo.input`. Every existing `spawn` passes `Input::Queue(rx)`. `take_frames` keeps its
  behaviour: the newest frame is the tick's, earlier ones go to `hear_late` + `recorder.late`, `MEDIA_INBOUND_LATE` is
  counted, SILENCE when none came.

- [ ] **Step 1: Write the failing tests** (in `crates/media/src/call.rs` tests, with a `FakeSource` that hands out a
  scripted batch per `read`)

```rust
#[test] fn read_frames_from_a_queue_takes_every_waiting_frame_in_order() { /* 3 queued -> 3, in order; then 0 */ }
#[test] fn a_direct_burst_over_50_frames_keeps_50_and_counts_the_rest() {
    /* source gives 60 -> read_frames returns 50 (the first 50, in order); stats.inbound_dropped == 10;
       MEDIA_INBOUND_DROPPED rose by 10 */ }
#[test] fn a_closed_source_ends_the_media_once() {
    /* source returns Closed -> io.closed cancelled, stats end time set; a second read_frames doesn't call read again */ }
```

- [ ] **Step 2: Run:** `cargo test -p vaani-media read_frames direct_burst closed_source`. Expected: FAIL (types missing).
- [ ] **Step 3: Implement**, update `take_frames` and `echo_newest` to use `read_frames`, and rename the field at every
  construction site.
- [ ] **Step 4: Run:** `cargo test`. Expected: all pass, the existing count + 3. No behaviour change in queue mode.
- [ ] **Step 5: Full check, then commit:** `media: MediaIo input is a queue or a direct source the shard reads`

### Task 3: the AudioSocket source; the sink and flush on a deregistered socket

**Files:**
- Modify: `crates/media/src/audiosocket.rs` (`parse`), `crates/media/src/call.rs` (`SocketSource`, `spawn` takes a
  `MediaMode`, the sink and flush with receive on)
- Modify: callers of `media::call::spawn` (`src/ari/manager/call.rs`: pass the mode; until Task 5 it passes
  `MediaMode::Direct` when `runner.direct_media()`, else `Tasks`)

**Interfaces:**
- Consumes: `FrameSource`, `SourceState`, `Input::Direct`, `MediaMode` (Task 2).
- Produces:
  - `pub fn parse(buf: &[u8]) -> Option<(Inbound, usize)>` in `audiosocket`: the first whole frame and the bytes it
    used; `None` when `buf` holds no whole frame yet. Same header rules and `Inbound` kinds as `read_frame`.
  - `pub fn spawn(call_id: String, stream: TcpStream, dead_after: Duration, cancel: CancellationToken, mode: MediaMode) -> MediaIo`.
    - `Tasks`: today's two tasks. `Direct`: today's direct sink with a reader task.
    - `Receive`: no task. `check_first` (conntrack) runs first, then `stream.into_std()`; `SocketSource` and `SocketSink`
      share that std socket (a `try_clone`, or one struct, the builder's call).
  - `SocketSource::read`:
    - read into the per-call buffer until a read returns less than it asked, or `WouldBlock`/`Interrupted`;
    - parse whole frames. Audio → `out` plus the reader's counters (`packets_in`, `caller_frame()`,
      `AUDIOSOCKET_FRAMES_IN`, `AUDIOSOCKET_BYTES_IN`). Bad audio → `malformed` plus `AUDIOSOCKET_MALFORMED`. Control
      → debug log. Hangup → `Closed`, after the frames before it went to `out`;
    - a read of 0 → `Closed`. Any other error → warn `media read error` (not for EOF), then `Closed`;
    - a partial frame stays for the next tick.
  - Flush with `Receive`: on a partial write, the flush task does `try_clone()` of the std socket, then
    `tokio::net::TcpStream::from_std`, then `write_all` of the rest under the existing `FLUSH_WITHIN` (20 ms), then
    drops the handle. Same metrics, logs and close-on-failure as today.

- [ ] **Step 1: Write the failing tests** (`crates/media/src/call.rs` tests; real loopback TCP; a `receive_pair()`
  helper spawns with `MediaMode::Receive` and returns the client stream)

```rust
#[tokio::test] async fn receive_mode_starts_no_task() { /* Handle::current().metrics().num_alive_tasks() unchanged by spawn */ }
#[tokio::test] async fn a_frame_cut_across_two_reads_is_heard_once_whole() { /* client writes 300 bytes, read_frames -> 0; writes the other 343 -> 1 frame, equal to the sent payload */ }
#[tokio::test] async fn a_read_that_fills_the_buffer_reads_again_in_the_same_tick() { /* Review Focus 1: client writes 12 frames (> 4 KB) at once; one read_frames (after polling until bytes are waiting) returns 12 */ }
#[tokio::test] async fn audio_then_hangup_in_one_read_hears_the_audio_then_closes() { /* Review Focus 2: 2 audio frames + a hangup frame in one write -> read_frames gives 2, io.closed cancelled */ }
#[tokio::test] async fn eof_closes_and_a_wrong_size_frame_does_not() { /* a 100-byte audio frame -> malformed +1, open; client drop -> Closed within two read_frames calls 20 ms apart */ }
#[tokio::test] async fn the_flush_finishes_a_partial_frame_with_a_deregistered_socket() { /* the scripted ScriptedSocket/FlushWire tests from 1b4b531 rerun for Receive (generic sink unchanged), plus the real-socket slow-peer test in Receive mode: whole, ordered frames, media open */ }
```

  In `crates/agent/src/shards.rs` tests:

```rust
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receive_mode_call_cancelled_mid_read_ends_and_closes_its_socket() {
    /* Review Focus 3: a Stepper-like Steppable over a Receive MediaIo on a 1-shard Shards; cancel the token;
       run_call returns within 60 ms (poll) and the client side reads EOF within 200 ms (poll) */ }
```

- [ ] **Step 2: Run:** `cargo test -p vaani-media receive partial cut_across hangup eof flush` and
  `cargo test -p vaani-agent receive_mode`. Expected: FAIL.
- [ ] **Step 3: Implement** `parse`, `SocketSource`, `spawn(.., mode)` and the flush.
- [ ] **Step 4: Run:** `cargo test`. Expected: all pass.
- [ ] **Step 5: Full check, then commit:** `media: an AudioSocket source the shard reads (no reader task); the flush registers only while it runs`

### Task 4: the RTP source

**Files:**
- Modify: `src/sip/media.rs` (`RtpSource`; `spawn` takes a `MediaMode`; `ErrorBackoff` gains a non-sleeping use)
- Modify: `src/sip/call.rs` (pass the mode as Task 3 does for ARI)

**Interfaces:**
- Consumes: Task 2's types.
- Produces:
  - `pub fn spawn(call_id, socket: UdpSocket, remote: SocketAddr, codec: Codec, cancel: CancellationToken, mode: MediaMode) -> MediaIo`.
    `Receive`: no task; `socket.into_std()`, shared by `RtpSource` and `RtpSink`.
  - `RtpSource::read`:
    - `libc::recvmmsg` with `MSG_DONTWAIT` into 4 slots of 512 bytes; repeat while all 4 filled;
    - per datagram, exactly `read_loop`'s steps: the latch, foreign sources dropped and counted, `Depacketizer::push`;
    - a datagram flagged `MSG_TRUNC` (longer than its slot) is dropped and counted in `stats.malformed`;
    - errors: `EAGAIN` ends the read; other errors count through `ErrorBackoff` without sleeping, reset by a good
      datagram; past `RECV_ERRORS_MAX` in a row, warn `media.socket_failed` (as today) and `Closed`.

- [ ] **Step 1: Write the failing tests** (`src/sip/media.rs` tests)

```rust
#[tokio::test] async fn the_source_and_the_reader_give_the_same_frames_and_counters() {
    /* golden: one scripted datagram sequence (G.711 frames, a sequence gap, a telephone-event, a packet from a foreign
       address after the latch) sent to a Tasks-mode call and to a Receive-mode call; frames equal in order, and
       packets_in, rtp_gaps, rtp_dropped_pt, rtp_dropped_source equal */ }
#[tokio::test] async fn the_latch_follows_the_first_audio_packet_not_rtcp_or_dtmf() { /* port of the existing latch test to Receive */ }
#[tokio::test] async fn an_oversized_datagram_is_dropped_and_the_call_carries_on() { /* Review Focus 4: 1,500 bytes -> malformed +1, open; the next audio packet is heard */ }
#[test] fn scattered_errors_never_end_the_call_but_a_run_of_them_does() {
    /* Review Focus 5: drive the source's error path with a stub: (49 errors, 1 good) x 3 -> Open;
       RECV_ERRORS_MAX in a row -> Closed */ }
```

- [ ] **Step 2: Run:** `cargo test --bin vaani sip::media`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run:** `cargo test --bin vaani sip::media`. Expected: all pass.
- [ ] **Step 5: Full check, then commit:** `sip media: an RTP source the shard reads with one recvmmsg per tick`

### Task 5: `SHARD_RECEIVE`, end to end

**Files:**
- Modify:
  - `src/config.rs`: `shard_receive: bool` from `SHARD_RECEIVE` (`"1"` is true)
  - `crates/agent/src/shards.rs`: `Runner::new(n, profile, receive)`; `pub fn media_mode(&self) -> MediaMode`
    replaces `direct_media()`
  - `src/main.rs` or wherever `Runner::new` is called: the warning
  - `src/ari/manager/call.rs`, `src/sip/call.rs`: pass `runner.media_mode()`
  - `crates/agent/src/e2e_tests.rs` (`rig_tuned` gains a receive variant)
  - `src/sip/bench.rs` (`BENCH_RECEIVE=1`)
  - `README.md`

**Interfaces:**
- Consumes: Tasks 2–4.
- `media_mode()`: `Runner::Direct` → `Tasks`; shards without receive → `Direct`; shards with receive → `Receive`.
- Warning: `config.shard_receive_ignored` when `shard_receive && media_shards == 0`.
- `runtime.started` (or `shard.started`) logs `shard_receive`.

- [ ] **Step 1: Write the failing tests**

```rust
// crates/agent/src/shards.rs
#[test] fn media_mode_follows_shards_and_receive() { /* (0,false)->Tasks, (0,true)->Tasks, (2,false)->Direct, (2,true)->Receive */ }
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_socket_does_not_stall_its_neighbour() { /* two Receive calls on one shard; A's source returns errors every read; B is heard every tick for 300 ms */ }
// crates/agent/src/e2e_tests.rs
#[tokio::test] async fn receive_mode_summary_matches_run_mode() { /* the A4 equality test (shard_mode_summary_matches_run_mode) with the rig in Receive mode: same end_reason, turns, replies, barge_ins, nodes, event kinds in order, times within 20 ms */ }
#[tokio::test] async fn a_frame_written_between_ticks_is_heard_at_the_next_tick() { /* rig in Receive mode: write a loud frame; the STT mock receives it within 40 ms (poll) */ }
// src/sip/dial.rs
#[tokio::test] async fn a_sip_call_runs_with_shard_receive() { /* as a_sip_call_runs_through_shards_and_sends_rtp, with media_shards = 2 and shard_receive = true: RTP both ways, BYE ends it, port freed */ }
// src/config.rs
#[test] fn shard_receive_parses_and_defaults_off() { /* unset -> false, "1" -> true, "0" -> false */ }
```

- [ ] **Step 2: Run:** `cargo test media_mode a_failing_socket receive_mode a_frame_written a_sip_call_runs_with_shard_receive shard_receive`. Expected: FAIL.
- [ ] **Step 3: Implement.** README row: `SHARD_RECEIVE` | `0` | `1` = with `MEDIA_SHARDS`, each shard reads its
  calls' sockets on its tick: no media task per call (shard receive). Ignored, with a warning, when `MEDIA_SHARDS=0`.
- [ ] **Step 4: Run:** `cargo test` with Postgres and Redis (the env file). Expected: all pass.
- [ ] **Step 5: Smoke against the real binary (here):**
  - the engine plus `loadgen --concurrent 20 --call-secs 20 --duration 40`, with
    `MEDIA_SHARDS=auto SHARD_RECEIVE=1 LOAD_SHED_CPU_PERCENT=0 NO_CALLER_AUDIO_SECONDS=0`;
  - expected: `RESULT: every call was set up and kept its audio.`, agent audio 1.00, 0 gaps, 0 warnings;
  - then `BENCH_CALLS=200 BENCH_SHARDS=8 BENCH_RECEIVE=1 cargo test --release bench_sip_calls -- --ignored --nocapture`
    passes.
- [ ] **Step 6: Docs.**
  - CLAUDE.md: invariant 4 gains the third form (spec §5.6), and the `shards.rs` layout line mentions receive.
  - `OPTIMIZATION_RND.md`: a "shard receive" item under A, with its status.
  - `MediaStats` doc: caller-frame times are accurate to one tick in Receive mode.
- [ ] **Step 7: Full check, then commit:** `SHARD_RECEIVE: shards read their calls' sockets (off by default)`

### Gates 1 and 2: operator and owner

1. **Gate 1:** the A4 Gate 2 method.
   - `MEDIA_SHARDS=auto`, `TOKIO_ALT_TIMER=1`, `SHARD_RECEIVE` 0 against 1, interleaved, at night;
   - 2,000 calls on 8 workers and 3,500 on 16;
   - one `perf record` pair;
   - pass: spec G1 (lower cores) and G2 (late sends, drops and gaps no worse).
2. **Gate 2:**
   - `bench_sip_calls` at 1,000 and 3,000 calls with `BENCH_SHARDS=64 BENCH_RECEIVE=1`;
   - real SIP calls via 230 (and 225 once routed);
   - one campaign.
3. The default changes only after A4's own default does, on the owner's word.
