# Optimization R&D: much less CPU per call

Research only, written Dec 22, 2026: nothing here is built yet. The aim is the lowest CPU per talking call, for the whole
application (ARI and the direct SIP path on the `sip` branch). The starting points are our own measurements, all in
`docs/performance/BENCHMARK.md`: the production `perf` profile of Dec 11 (~300 talking, ARI path), the direct SIP echo bench on .88
(Dec 22, on `sip`), and the allocator and SIMD/JSON tests (Nov 14, Dec 10). Every saving below is an **estimate** until it
is measured.

## 1. Where the CPU goes today

Production, Dec 11, in thousandths of a core per talking call:

```
tokio waking/parking/timers   ████████████████        1.61   24%  ← overhead
kernel: sending packets       █████████████████       1.67   25%  ← overhead
STT (send + receive)          ████████▌               0.85   13%
agent logic                   ███████                 0.72   11%
earshot VAD                   ██████                  0.63    9%
AudioSocket frames            █████▊                  0.58    9%
campaign / ARI                ███▋                    0.37    5%
                                                     ─────
                              engine total            6.72
+ Asterisk, on its own box                            4.0    (0.0040 core per call)
```

**About half the engine's CPU is not real work.** It is threads being woken and put to sleep (`futex` 7.9%) and the kernel
moving tiny packets (`sendto` 15%, VMware's NIC driver `vmxnet3_xmit_frame` 8%). The VAD, speech and agent logic are the
smaller part.

The Dec 22 echo bench on .88 showed the same thing from the other side: the same 1,000 calls cost 6.90 cores on 32 tokio
workers, 3.04 on 8 and 2.06 on 4. The extra CPU was threads waking and stealing work, not audio work.

**Why:** every call does a tiny job every 20 ms, and each tiny job pays a full price (a thread wake-up, one system call per
packet, one WebSocket message per batch).

```
today, per call, per second:
  50 timer wake-ups + 50 packets in + 50 packets out + ~17 STT messages
  × 1,000 calls = ~170,000 separate small events per second
```

**The rule for low CPU: do the same work in fewer, bigger pieces.**

## 2. The ideas, layer by layer

### A. Runtime: threads and scheduling (the 24% block)

**A1. Fewer worker threads (config only).** `TOKIO_WORKER_THREADS=8` or `16` instead of the default one per core (32 on
.88); tokio reads it, no code. Like fewer waiters, each carrying more cups per trip. The echo bench used 3.3× less CPU
going from 32 workers to 4. With the real agent the gain is smaller (its workers are busier); estimate: the 1.61 block
roughly halves. Risk: too few workers means late ticks under bursts. Pick the smallest count with zero late ticks in
`loadgen`.

**A2. Tokio's event-check settings (config only).** `event_interval`, `global_queue_interval`: checking the network less
often means fewer system calls. Small gain (~2–5%). Risk: latency if set wrong. Only after A1.

**A3. Thread-per-core (big change).** Instead of 32 workers sharing all calls and stealing work, run N independent
single-threaded engines, one per core, each pinned. A new call goes to the least-busy one and stays there. Like separate
counters, each with its own queue, instead of one crowd. Calls are independent, which is the ideal case (ScyllaDB and
Seastar use this design). Gain: no work stealing, no cross-core wake-ups, warm caches; most of what is left of the
1.61 block goes. Risk: uneven load (place calls by load); a large refactor.

**A4. One clock per core, not per call: the "batched tick" (biggest single change).**

```
today (1 timer per call):          batched (1 timer per core):
call 1  •    •    •    •           core 1 ▓    ▓    ▓    ▓   (handles 250 calls per wake)
call 2   •    •    •    •          core 2  ▓    ▓    ▓    ▓
call 3 •    •    •    •            ...
...  ×1,000 = 50,000 wakes/s       = 50 wakes/s per core
```

Like a bus every 20 ms for everyone, instead of one taxi per person. Gain: timer and wake-up cost falls by about 1,000×,
and it makes C1 and C2 possible. Changes invariant 4 (two tasks per call): needs a decision. Invariant 1 survives (the
per-core ticker still uses `MissedTickBehavior::Skip`). Packets leave in one burst per 20 ms; fine on a LAN, and it can be
split into 4 groups 5 ms apart if a peer minds.

### B. Rust code and data structures

**B1. Shared counters fight over memory (hidden cost).** Some metrics counters and the pacer drift histogram are global
atomics updated ~50,000 times a second from all threads. When 32 cores write to one cache line, it bounces between them.
Fix: per-thread counters, added up when `/metrics` is read. Gain unknown until profiled (look for hot `lock xadd` in
`perf`); could be a few percent on 32 workers. Low risk.

**B2. Fewer channels and wake-ups inside a call.** Each frame crosses a bounded tokio channel between a call's tasks, and a
send can wake the other task. With A4 a call's media and agent work run in one loop as direct function calls: no queue, no
wake. Before A4, a cheaper option is lock-free SPSC ring buffers that wake the other side only when it sleeps.

**B3. Build optimizations (build config only).** PGO (the compiler learns from a recording of real load): typically 5–15%
less CPU for code like ours. BOLT: 0–5% more. `target-cpu` for .88's CPU (x86-64-v3/v4): small gain beyond the VAD's own
AVX-512 dispatch. Low risk; longer builds.

**B4. Already tested, no gain (don't redo):**

| Idea | Result |
|---|---|
| mimalloc / jemalloc instead of glibc | no CPU win; glibc stays (Nov 14, Dec 10) |
| base64-simd / simd-json | 2–3%, inside the 12% run-to-run noise (Nov 14) |
| hand-built STT JSON | already done (`format` + `encode_string`) |

Not tried, for the 4,800 page faults a second (1.8%): `MALLOC_ARENA_MAX`, transparent huge pages (~1–2%).

### C. Network and kernel (the 25% block)

**C1. Many packets per system call.** `sendmmsg`/`recvmmsg` send or receive up to ~1,000 packets in one system call. With
A4 each core sends all its calls' audio at once. Like posting 250 letters in one sack instead of 250 walks to the postbox.
Gain: packet system calls fall from ~100,000/s to a few hundred; most of the 1.67 block. Low risk.

**C2. One RTP port per core instead of one per call (SIP path).** Every call's SDP names the same port; we tell calls apart
by the peer's address and port (.225 uses 10018–49998, a different one per call). Gain: 1,000 sockets become N, fewer
epoll events, receives batch across calls. Changes invariant 9 (one socket per call); its reason still holds, because
the shared port is open before it is named. Needs a decision.

**C3. Firewall: skip connection tracking for audio (config, possible quick win).** If conntrack is loaded, every RTP packet
(~100,000/s at 1,000 calls) is looked up. One `NOTRACK` rule for the RTP port range removes it. Gain: 0 if not loaded,
~5–10% of kernel time if it is. Check: `lsmod | grep conntrack` on .88.

**C4. The VMware NIC (8% on Dec 11).** Interrupt coalescing (`ethtool -C`): one interrupt per group of packets, low risk.
Multiqueue/RSS: packet handling spread over cores. SR-IOV or a passthrough NIC: no virtual card in between, a big saving
at high packet rates (an infrastructure decision). Avoid VMware's "latency sensitivity = high": it reserves whole cores.

**C5. CPU vulnerability mitigations (discuss, don't do).** Spectre/Meltdown protections (KPTI etc.) make each system call
slower; `mitigations=off` can save 10–30% of kernel time. A security trade-off: only for an isolated box, and only if C1 is
not enough (after C1 there are few system calls left).

**C6. Sounds good, doesn't help us:**

| Idea | Why not |
|---|---|
| UDP GSO/GRO | merges packets to the same destination at the same moment; we send 1 packet per call per 20 ms, each to a different peer port |
| busy polling (`SO_BUSY_POLL`), DPDK-style spinning | lowers latency, burns CPU all the time: the opposite of the goal |
| io_uring with `SQPOLL` | a kernel thread spins on a core; plain io_uring is about C1 at best, and less mature in tokio |
| `isolcpus`, `nohz_full` | for latency, not for saving CPU |

### D. Kernel bypass (AF_XDP, DPDK): verdict

```
normal:  NIC → kernel network stack → system call → Vaani
bypass:  NIC ─────────────────────────────────────→ Vaani   (straight into our memory)
```

Worth it above about 1 million packets a second per box (~10,000 calls). At 1,000 calls we move ~100,000 packets a second;
after C1 the kernel needs a fraction of one core for that. DPDK keeps whole cores spinning at 100%. AF_XDP can sleep when
idle (`need_wakeup`), but needs XDP support in the VM's `vmxnet3` driver (newer kernels; .88's not checked), and we would
handle ARP/IP/UDP ourselves. **Revisit only if, after A3, A4 and C1, the kernel is still over 30% of the CPU at the target
call count.**

### E. Protocol and audio format (fewer, smaller messages)

**E1. 40 ms packets instead of 20 ms (`a=ptime:40`), SIP path.** Half the packets, system calls and wake-ups on the media
path. Cost: +20 ms delay. Asterisk and FreeSWITCH support it; the carrier leg can stay at 20 ms (the peer repacketizes).
Low–medium risk; try one peer first.

**E2. Don't upsample phone audio.** It arrives at 8 kHz; we convert to 16 kHz for STT and VAD, which adds no information and
doubles the bytes. If Sarvam STT accepts 8 kHz: half the base64, TLS and WebSocket bytes, no conversion. TTS: ask Bulbul for
8 kHz output, no downsampling, half the decode work. Check transcript quality with the 20-recording audio check. The VAD
(earshot) may still need 16 kHz.

**E3. Bigger STT messages.** Today 3 frames (60 ms) per message (`BATCH_FRAMES` in `crates/ai/src/stt.rs`). 5 frames (100 ms)
means ~40% fewer messages, at up to 40 ms later transcripts. Low risk: one constant.

**E4. Don't stream long silence to the STT.** While the agent talks the caller is mostly silent, yet we stream it. Send
speech with a 300 ms pre-roll and a short silence tail so Sarvam can finish the transcript. Maybe half of all STT traffic
(and possibly Sarvam cost). **High risk:** changes invariant 7 (STT always fed), which exists because gating once clipped
first syllables. Only with a careful A/B on real calls.

**E5. Cheaper VAD (9% now, already −68% from AVX-512).** A very cheap loudness check skips the network for near-silent
hops. Medium risk: the model keeps state between hops, so skipping hops shifts speech-onset detection (noted Dec 6). Needs a
test comparing onset times.

**E6. Silence suppression on our RTP (DTX).** Saves packets, but peers, NAT and firewalls can treat a quiet stream as dead.
Not recommended for our peers.

**E7. SIP signalling.** A handful of messages per call: CPU near zero, nothing to do.

### F. The whole system

**F1. The direct SIP path removes the second machine:** Asterisk's 0.0040 core per call (own box) and our AudioSocket
sending (0.58), replaced by our own RTP and G.711 work (about the AudioSocket cost).

**F2. Logging and tracing stay off the per-frame path** (under 3% today).

## 3. A possible end state (estimate, not measured)

```
engine CPU per talking call (thousandths of a core)

today (Dec 11, ARI)            ██████████████████████████  6.7   + Asterisk 4.0 = 10.7 total
after phase 1 (config only)    ██████████████████          ~4.5
after phase 2 (protocol)       █████████████               ~3.3
after phase 3 (architecture)   ████████                    ~2.0   no Asterisk → ~2.0 total
```

About 3× less engine CPU, and about 5× less for the whole system once Asterisk is gone. At 75% of .88's 32 cores: roughly
3,500 calls today, over 10,000 at the end. Every number here is to be measured.

## 4. Order of work

| Phase | What | Code? | Effort | Risk | Expected gain |
|---|---|---|---|---|---|
| **0** | Repeatable measurement on .88: `loadgen` with the real pipeline, `perf stat` (context switches, `futex`, system calls/s), late ticks | none | 1 day | none | the baseline |
| **1** | A1 worker count, C3 conntrack check, C4 NIC coalescing, B3 PGO build | none / build | 1–3 days | low | 25–35% |
| **2** | E3 STT 100 ms batches, E1 ptime 40 on one peer, E2 8 kHz STT/TTS (needs the audio check), B1 per-thread counters | small | 1–2 weeks | low–medium | 20–30% more |
| **3** | A3 + A4 + C1 + C2: thread-per-core, one clock per core, batched packets, shared port | large; changes invariants 4 and 9 | 3–6 weeks | medium | the biggest remaining share |
| **later** | E4 silence gating, E5 VAD gate (each needs a real-call A/B); AF_XDP only above ~10,000 calls a box | | | high | case by case |

**Measure each step on its own,** interleaved A/B on the same box. Main number: core per talking call. Also hold: zero late
ticks, zero dropped frames, unchanged transcript quality. Earlier tests showed a 2–3% "gain" can sit inside 12% run-to-run
noise, so small changes need several runs. Record every result in `docs/performance/BENCHMARK.md`.

## 5. Decisions needed before the later phases

1. **Invariants 4 and 9** (two tasks per call; one media socket per call) change in phase 3. Their reasons (no task per
   frame; never name an address before something listens on it) are still met by the new design.
2. **Invariant 7** (STT always fed) changes only if E4 is tried.
3. **Security vs speed:** CPU mitigations off (C5). Recommended: no, unless the box is isolated and it is still needed
   after C1.
4. **Infrastructure:** SR-IOV or a passthrough NIC for .88 from VMware.
