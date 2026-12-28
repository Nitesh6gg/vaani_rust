# Shard receive: the shard reads each call's socket (design)

Status: design, approved approach A by the owner on Dec 26. Follows A4 (`2026-12-24-a4-media-shards-design.md`).

## 1. Why

With `MEDIA_SHARDS` on, a call's audio *out* already leaves from its shard's 20 ms tick, but its audio *in* still goes
through a reader task per call. Every caller packet (50 a second) wakes that task, which pushes the frame into a queue
(cap 50) that the shard empties on its next tick:

```
caller packet ──► kernel ──wake──► reader task (1 per call) ──push──► queue ──► shard tick ──► agent
                                    100,000 wake-ups/s at 2,000 calls
```

The wake-up buys nothing: the agent hears audio only at its tick anyway. The Dec 26 profile (`BENCHMARK.md`, "A4: where
the CPU goes") still has ~20% of the engine's CPU in runtime overhead with shards on (tokio wake-ups and sync 11.7%,
kernel wake and park 5.5%, I/O driver 1.7%), and the per-packet reader wake-ups are the largest per-call source left.

The change: on each tick the shard reads whatever has arrived on each of its calls' own sockets, without waiting, and
the reader task goes away. The sockets leave tokio's watch list (epoll), so the kernel doesn't report them either.

```
caller packet ──► kernel (holds it) ·········· shard tick: read the call's socket ──► agent
                                                0 tasks, 0 wake-ups per call
```

**Why it helps the business:** CPU headroom toward 5,000 calls on one box, on both media paths. Unlike C1, C2 and E1
(`OPTIMIZATION_RND.md`), it applies to production's Asterisk (AudioSocket) path, and it keeps one socket per call
(invariant 9) and so the per-call isolation that rules out one caller's audio reaching another call.

**No added delay.** A frame that arrives at 7 ms into a 20 ms slot is heard by the agent at the 20 ms tick today (it waits
in the queue) and with this change (it waits in the kernel). The agent hears every frame at the same tick as before.

## 2. Goals, non-goals, anti-goals

**Goals**
- G1: lower engine CPU with `SHARD_RECEIVE=1` than with 0 (both with `MEDIA_SHARDS=auto`, `TOKIO_ALT_TIMER=1`), at 2,000
  calls on 8 workers and 3,500 on 16. Expected 5–10%; the gate (§6) decides.
- G2: no worse timing: late sends (`vaani_send_spacing_ms` over 33 ms), dropped frames and loadgen's gaps not worse than
  with 0.
- G3: behind `SHARD_RECEIVE` (default 0). With 0, or with `MEDIA_SHARDS=0`, the engine behaves exactly as today.

**Non-goals**
- Shared sockets (C2) or batching across calls (C1); 40 ms packets (E1).
- The provider connections (STT, TTS, LLM tasks): unchanged.
- The `MEDIA_SHARDS=0` path: keeps its reader and writer tasks.

**Anti-goals** (a failure even if CPU drops)
- The caller heard later: a frame waiting at a tick must be heard at that tick, as today.
- Audio crossing calls: each call reads only its own socket.
- A hang-up noticed more than two ticks late, or a call left running after its socket closed.
- Any allocation per frame or per packet (invariant 3).
- Invariant 11 broken: a partly written AudioSocket frame must still be finished at once (the 5 ms rule), not at the
  next tick.
- One call's socket error or burst stalling the rest of its shard.

## 3. Constraints

- CLAUDE.md invariants 1, 3, 5–9 and 11 hold. Invariant 4 gains a third form (§5.6).
- No new dependencies (`libc` is already in the workspace, used by `media` since `07a2244`).
- Tokio stays at the pinned `=1.54.1`.
- Tests as CLAUDE.md says; `cargo fmt`, `cargo clippy --all-targets -- -D warnings`.
- The already-validated A4 shard behaviour is untouched while `SHARD_RECEIVE=0`: A4 is mid-rollout (real calls on .225, a
  campaign) and its gates must stay valid.

## 4. Approaches considered

| | A. Shard reads; sockets leave tokio (**chosen**) | B. Shard reads; sockets stay registered | C. One shared port per shard (C2) |
|---|---|---|---|
| How | Each call's socket becomes a plain non-blocking std socket (tokio's `into_std()` deregisters it); the shard reads it on its tick | The shard calls tokio's `try_recv` / `try_read` on its tick; tokio's I/O driver keeps receiving the socket's epoll events | One socket per shard, packets sorted to calls by sender address |
| Wake-ups removed | All, and the epoll events | Task wake-ups only; the driver still handles ~100,000 events/s | All |
| Asterisk path | Yes | Yes | No (TCP per call) |
| Risk | Low | Lowest code | Cross-call audio; NAT callers break |

The owner picked **A**: B keeps part of the cost it is meant to remove (the I/O driver's share), and C was ruled out for
privacy (`OPTIMIZATION_RND.md` discussion, Dec 26).

## 5. Design

### 5.1 The setting

`SHARD_RECEIVE`: `0` (default) or `1`. It takes effect only with `MEDIA_SHARDS>0`. With `MEDIA_SHARDS=0` and
`SHARD_RECEIVE=1`, the engine logs one warning at start (`event = "config.shard_receive_ignored"`) and runs as with 0.
README row; logged in `runtime.started` or the shard start line.

### 5.2 `MediaIo` input: queue or direct source

As A4 gave `MediaIo` an `Output` (queue to a writer, or a direct `FrameSink`), this gives it an input:

```rust
pub enum Input { Queue(mpsc::Receiver<Frame>), Direct(Box<dyn FrameSource>) }

pub trait FrameSource: Send {
    /// Reads everything waiting on the socket without blocking; hands each caller frame to `out`, in order.
    /// Updates the call's `MediaStats` as the reader did. `Closed` once the connection has ended (far-end hangup,
    /// EOF, or an error past its limit); after that it is not called again.
    fn read(&mut self, out: &mut dyn FnMut(Frame)) -> SourceState;
}
pub enum SourceState { Open, Closed }
```

`MediaIo.inbound` becomes `MediaIo.input`. `Stepper::take_frames` reads from either: for `Direct`, it calls
`source.read` once per tick and treats the frames exactly as it treats the frames it drains from the queue today (the
newest is the tick's frame, earlier ones go through `hear_late` and `recorder.late`, `MEDIA_INBOUND_LATE` counted). On
`Closed` it runs what the reader did at its end: `stats.media_ended()` and `closed.cancel()`.

**At most `INBOUND_QUEUE` (50) frames per tick**, as the queue held today; frames beyond that in one read are dropped and
counted (`MEDIA_INBOUND_DROPPED`, `stats.inbound_dropped`), never buffered without bound. After a long stall this is the
same outcome as today's full queue.

### 5.3 AudioSocket (TCP) source

- Built in `media::call::spawn(.., direct, receive)` when `receive` is true: the accepted `TcpStream` is turned into a
  std stream with `into_std()` (non-blocking, out of epoll).
- Per tick: read into a per-call buffer (about 4 KB) until a read returns fewer bytes than asked or `WouldBlock`. One
  read normally drains it, so one system call per call per tick (today: about two per packet, the packet and the empty
  read, plus the epoll and wake path).
- Parse whole frames from the buffer with a new synchronous parser beside `audiosocket::read_frame`
  (`audiosocket::parse(&[u8]) -> Option<(Inbound, usize)>`, sharing the header rules). A frame cut across two reads
  stays in the buffer for the next tick.
- What the reader did, per frame kind: audio → `packets_in`, `caller_frame()`, the frame and byte counters; bad audio →
  `malformed`; control → debug log; **hangup frame → `Closed`**. EOF (read of 0) → `Closed`; an error other than
  `WouldBlock`/`Interrupted` → warn (as today) and `Closed`.
- **The sink shares the socket.** With receive on, `SocketSink` writes with `try_write` on the same std socket (no clone
  needed for the common path).
- **The partial-write flush keeps the 5 ms rule** without keeping the socket in epoll: only while a flush is pending, the
  flush task holds a temporary tokio handle on a duplicate of the socket (`try_clone` + `TcpStream::from_std`, which
  registers it), awaits writability and writes the rest, then drops the handle (deregistered). Partial writes are rare,
  so the registration cost is paid only then. The 20 ms flush deadline and its closing behaviour stay as they are.
- The dead-media check stays the shard's `check_dead` (§5.5).

### 5.4 SIP (UDP RTP) source

- Built in `sip::media::spawn(.., direct, receive)` when `receive` is true: the `UdpSocket` becomes a std socket with
  `into_std()`; `RtpSink` sends on the same socket (no clone).
- Per tick: `recvmmsg` with `MSG_DONTWAIT` into a few per-call slots (e.g. 4 × 512 bytes, enough for G.711 at 20–40 ms;
  a datagram longer than its slot is dropped and counted as malformed). If every slot filled, read again. One system
  call per call per tick in the common case.
- Per packet, exactly what `read_loop` does today: the latch (first packet of the call's payload type from a new address
  moves `remote`; after the latch, other sources are dropped and counted), `Depacketizer::push` (decode, resample,
  sequence-gap and payload-type counting, `caller_frame()`).
- Receive errors (an ICMP port-unreachable from an earlier send shows up here on Linux): counted per call as
  `ErrorBackoff` does, without sleeping (the tick is the pause); past `RECV_ERRORS_MAX` in a row, warn
  `media.socket_failed` and `Closed`. An error never ends the call early and never stalls the shard.
- `remote` is shared by the source and the sink of the same call on the same shard; it can stay an `Arc<Mutex<_>>`
  (uncontended) or become a plain field of one struct holding both. Builder's call.
- The SIP keep-alive (OPTIONS when RTP is quiet) reads `MediaStats` as today.

### 5.5 Unchanged around it

- The dead-media check: the shard's `MediaIo::check_dead` (AudioSocket only; since `0b9135a` the reader has none in
  direct mode either).
- Placement: a call's socket exists from setup; frames that arrive before its shard first steps it wait in the kernel
  (milliseconds; the default receive buffer holds hundreds of packets).
- Panic isolation: a panic inside `read` is inside the shard's `catch_unwind` like the rest of the step.
- `MediaStats` times: `caller_frame()` is stamped when the shard reads the frame, so first/last/max-gap times are
  accurate to one tick (20 ms) instead of to the arrival. The dead-media timeout (30 s) and the keep-alive are not
  affected; say so in `MediaStats`'s doc.

### 5.6 Invariant 4, the new form (CLAUDE.md)

> … or, with `MEDIA_SHARDS>0` and `SHARD_RECEIVE=1`, **no task per call for media**: the shard reads each call's own
> socket without blocking and writes its frame on the same tick (`crates/agent/src/shards.rs`); never a task per frame.

## 6. Stages and gates

**Stage 0: prove it in `tickbench`** (`crates/media/examples/tickbench.rs`).
- New modes `recv-tasks` (a reader task per call, `recv_from().await`, pushing into a cap-50 queue that a shard drains on
  its tick, as today with shards on) and `recv-shards` (the shard reads each call's non-blocking std socket on its
  tick), both over real loopback UDP sockets, one per call.
- The packets come from a separate sender process (`tickbench --mode send --calls N --to <host:port-range>`, one packet
  per call per 20 ms), so the sender's CPU is not in the measurement; on .88 the sender runs on .82.
- Output adds the receiver's CPU, context switches and packets read; the same `late` rule.
- A sandbox smoke run here; the numbers that count come from .88 (operator). **Gate 0:** `recv-shards` uses clearly
  less CPU than `recv-tasks` at 2,000 and 3,500 calls (≥ 5%) with `late_pct` no worse. If not, stop: the engine is not
  touched.

**Stage 1: the engine, behind `SHARD_RECEIVE`** (§5), only after Gate 0 passes.

**Gate 1 (operator, .88 + .82):** the A4 Gate 2 method (`BENCHMARK.md`), `MEDIA_SHARDS=auto`, `TOKIO_ALT_TIMER=1`,
`SHARD_RECEIVE` 0 against 1, interleaved, at night, at 2,000 calls on 8 workers and 3,500 on 16; `perf stat` cores and
context switches, timing and loadgen gaps; one `perf record` pair to show the wake-ups gone. Pass: G1 and G2.

**Gate 2:** `bench_sip_calls` with `BENCH_SHARDS` and receive on, 1,000 and 3,000 calls; real SIP calls via 230 (and 225
when routed); one campaign. Then the owner decides on the default, after A4 itself is on by default.

## 7. Tests (each fails if its behaviour breaks)

- **Same calls, same story:** the agent e2e rig in shard mode with receive on runs the existing scripted calls and the
  A4 equality test (summary fields and event order equal, times within 20 ms) against receive off.
- **Heard at the same tick:** a frame written to the socket between two ticks is in that next tick's `take_frames`.
- **AudioSocket parsing:** a frame cut across two reads is heard whole, once; a hangup frame and an EOF each end the
  media within two ticks; a wrong-size audio frame counts as malformed and doesn't end the call.
- **Burst after a stall:** 60 frames waiting → 50 heard, 10 dropped and counted.
- **No task per call:** spawning media with receive on starts no task (tokio's alive-task count is unchanged).
- **SIP:** the same packet sequence through `read_loop` and through the source gives the same frames and the same
  `MediaStats` counters (golden comparison: G.711, a gap, a telephone-event, a foreign source); the latch follows the
  first packet of the call's payload type and not an RTCP or a telephone-event; receive errors below the limit don't end
  the call, past it they do.
- **The flush with a deregistered socket:** the scripted partial-write tests from `1b4b531` pass with receive on, and a
  real-socket test shows a slow peer reading whole, ordered frames.
- **One bad call doesn't stall its shard:** a call whose socket keeps erroring, next to a healthy one on the same shard;
  the healthy one is heard every tick.
- **The setting:** `SHARD_RECEIVE=1` with `MEDIA_SHARDS=0` warns once and runs as before.

## 8. Docs

README row for `SHARD_RECEIVE`; CLAUDE.md invariant 4 (§5.6) and the `shards.rs` layout line; `OPTIMIZATION_RND.md`
(a new item under A, "shard receive", status); `BENCHMARK.md` for each gate's results; `LOADTEST.md` for the
`tickbench` receive modes.

## 9. Left to the builder

- Buffer sizes (§5.3, §5.4) within "bounded, per call, no per-frame allocation".
- Whether `remote` becomes a plain field (§5.4).
- How `Input::Direct` frames reach `take_frames` without allocating (e.g. a fixed array of 50 in the `Stepper`, or the
  existing `backlog` vector, which is reused).
- The exact `tickbench` flags and output field names, keeping today's line format.
