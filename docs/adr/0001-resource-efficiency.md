# ADR-0001: Resource efficiency — per-call budgets, measured, instead of a rewrite

**Status:** Proposed
**Date:** 2026-12-05
**Deciders:** Nitesh (owner)

## Context

The question: can this engine reach "extremely efficient" resource use, and what would it take?

What the production runs measured (`docs/BENCHMARK.md`, Dec 2, campaign 58, 306 talking / 957 in flight, box 192.168.26.88, 32 cores):

| Resource | Per talking call (production) | Same code, loadgen with mock providers | At 1,000 talking |
|---|---|---|---|
| CPU | **0.0142 core** | 0.0026 core | ~14 of 32 cores |
| Memory (RSS) | ~4.5 MB (1.37 GB peak, incl. ringing calls); **971 MB kept after the run** | – | ~4.5 GB |
| Open files | ~3 (AudioSocket, STT, TTS) | same | ~3,000 (limit now the hard max, `1c98df8`) |
| Network | 45 kB/s in, 108 kB/s out | – | ~1.2 Gbit/s total |
| Tasks / threads | ~3 tasks per call in flight; 44 threads | – | ~3,000 tasks |

Forces:
- The engine is **not the bottleneck**: 5.8% of the box at its peak. Dec 2 stopped on open files (fixed), ARI refusing bursts, and Asterisk's 4 cores (2 eaten by `sngrep`).
- Production costs **5.5x** the loadgen per call, and nobody knows where the difference goes. Every CPU idea so far is a guess.
- Two efficiency ideas were already measured and rejected: faster base64 (saves ~0.00001 core per call) and other allocators (no clear winner; `BENCHMARK.md`).
- Known waste we can see in the code:
  - the call recording grows in memory by doubling (`agent/recorder.rs`): a 30 s call uses 0.96 MB but can hold up to ~1.9 MB, and a 5 min call ~10-19 MB, until it is uploaded;
  - glibc keeps freed memory (971 MB RSS after the Dec 2 calls ended);
  - STT audio goes out 50 messages/s per call as base64 JSON (+33% bytes, one TLS record and syscall each);
  - the phone line is 8 kHz, but STT, recordings and uploads carry 16 kHz.
- Invariants that must hold: 20 ms pacer, one 640-byte frame shape, no allocation per frame, two tasks per call, one shared HTTP client (`CLAUDE.md`).

## Decision

Treat efficiency as **per-call budgets that are measured on every campaign**, and spend effort only where a measurement shows the cost. Concretely:

1. **Measure first:** one `perf` profile on the production box at ~300 talking calls, to explain the 5.5x gap; the profile decides the CPU work.
2. **Fix the visible waste** that needs no profile: recording memory, memory kept after a burst, burst control (ARI cap and dial ramp, items D and E).
3. **Set budgets** (below) and record them per run in `BENCHMARK.md`, so a regression shows up.
4. **Do not rewrite** the runtime (thread-per-core, io_uring) or chase micro-optimisations without a profile pointing at them.

Target budgets per talking call:

| Resource | Today | Target | How |
|---|---|---|---|
| CPU | 0.0142 core | **≤ 0.008** | profile-driven (likely: STT send batching, log/telemetry volume, TLS records) |
| Memory | ~4.5 MB peak, kept after | **≤ 2 MB peak, returned after** | recording pre-sized or streamed to disk; `malloc_trim` after bursts |
| Network out | 108 kB/s | **≤ 70 kB/s** | STT 40 ms batches; recordings compressed or 8 kHz; 8 kHz STT if Sarvam accepts it |
| Open files | ~3 | 3 | done |
| Bursts | 1,021 refused | **0 refused** | ARI request cap + dial ramp |

## Options considered

### Option A: Measured budgets + targeted fixes (recommended)

| Dimension | Assessment |
|---|---|
| Complexity | Low: each change is small and local |
| Cost | Days, spread over normal work; one profiling session |
| Scalability | Engine to ~2,000 calls on the same box (CPU); memory and network to 1,000+ |
| Team familiarity | High: same code and patterns |

**Pros:** every change has a number behind it; low risk to call quality; keeps the invariants.
**Cons:** no dramatic headline; needs discipline to record the numbers each run.

### Option B: Rewrite for maximum efficiency (thread-per-core runtime, io_uring, zero-copy, SIMD codecs)

| Dimension | Assessment |
|---|---|
| Complexity | High: new runtime, every I/O path rewritten, ecosystem (reqwest, tungstenite, tokio-postgres) is tokio-based |
| Cost | Weeks to months, plus re-validating call quality |
| Scalability | Maybe 2-3x less CPU per call |
| Team familiarity | Low |

**Pros:** the lowest possible CPU per call.
**Cons:** saves CPU on a box that is 94% idle; does nothing for the real limits (Asterisk, ARI, providers, network); high risk to the media timing that took months to get right.

### Option C: Move work out of the engine (Asterisk records the call, 8 kHz end to end)

| Dimension | Assessment |
|---|---|
| Complexity | Medium: touches Asterisk config, Dograh's recording upload path and invariant #8 (slin16) |
| Cost | A week or two, plus checking STT accuracy at 8 kHz |
| Scalability | Halves STT/recording bytes and recording memory |
| Team familiarity | Medium |

**Pros:** biggest memory and network saving per call.
**Cons:** moves load onto Asterisk, which is already the bottleneck (recording there costs its CPU and disk); 8 kHz may lower STT accuracy; changes a core invariant.

## Trade-off analysis

The engine already uses ~6% of its box at the highest load we have reached. Making it 2-3x leaner (B) buys capacity that the rest of the system cannot use: Asterisk saturates near 1,000 talking calls on 4 cores, and providers rate-limit earlier. Option C saves the most bytes, but it shifts work onto the component that is already the constraint and touches a core invariant, so it should wait for evidence that network or memory actually binds (check the NIC speed first: on 10 GbE network is not a constraint). Option A gives the measurable wins (memory kept after bursts, refused dials, unknown CPU gap) at the lowest risk, and its budgets tell us when B or C becomes worth it.

## Consequences

- **Easier:** sizing a box for N calls (budgets times N); spotting regressions per run; arguing for hardware with numbers.
- **Harder:** every campaign report must include the budget table (a few more lines in `BENCHMARK.md`).
- **Revisit:**
  - Option C if network out passes ~70% of the NIC, or memory per call stays over 2 MB after the recording fix;
  - Option B only if a profile shows the runtime itself (scheduler, syscalls) as the top cost and CPU becomes the binding limit;
  - multi-engine (`TECH_DEBT.md` #5) when one box is no longer enough.

## Action items

1. [ ] Run `perf record -F 99 -g -p $(pidof vaani) -- sleep 60` at ~300 talking calls; attach the flame graph to `BENCHMARK.md`.
2. [ ] D: cap concurrent ARI requests (`ARI_MAX_CONCURRENT`, default 50) with a `vaani_ari_waiting` gauge.
3. [ ] E: ramp the dial rate after a start or resume (`DIAL_RAMP_SECONDS`, default 60).
4. [ ] Recording memory: pre-size the buffer for the workflow's max duration in 1 MB steps (no doubling), or stream it to a temp file; report `vaani_recording_bytes` per run.
5. [ ] Return memory after bursts: call `malloc_trim(0)` when the call count drops, and measure RSS after a run.
6. [ ] After the profile: STT audio in 40 ms messages (pacer unchanged) if TLS/syscalls show up; trim per-turn INFO logs/spans if logging shows up.
7. [ ] Check the engine box's NIC speed (`ethtool`); decide on Option C only with that number.
8. [ ] Add the budget table to every campaign entry in `BENCHMARK.md`.
