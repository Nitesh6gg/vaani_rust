# Load-testing the engine without Asterisk, a trunk or providers

`loadgen` (`src/bin/loadgen.rs`) is a fake Asterisk and mock Sarvam STT/TTS and LLM in one process. It finds
the **engine's** ceiling: how many concurrent calls one Vaani process carries before audio is late or calls
fail. It says nothing about Asterisk, the SIP trunk or the real providers; those are tested with real campaigns
(`docs/performance/BENCHMARK.md`).

## What it simulates

- **Inbound calls only.** Each caller enters Stasis; the engine answers, asks for an externalMedia channel and
  bridges; the generator then connects the AudioSocket, sends a 20 ms frame of silence every 20 ms and reads
  the agent's audio back.
- The mock STT "hears" the caller every `--turn-secs` (START_SPEECH, END_SPEECH, a transcript), which makes the
  engine call the mock LLM (first token after `--llm-ms`) and the mock TTS (2 s of audio per sentence).
- `--concurrent` calls are kept up for `--duration` seconds: when a call ends (after `--call-secs`, +-20%), its
  slot starts the next one.

`--minio-ms M` makes the mock MinIO answer each upload in M ms (default 50), and `--metrics URL` (the engine's
`/metrics`) reports its Postgres pool every 5 s and its peak in the summary: with `--minio-ms 4000` and a small
`DOGRAH_DB_MAX_CONNS` it shows whether a slow MinIO starves Postgres (it printed the engine's recordings upload too:
the generator no longer needs `MINIO_ENDPOINT` left empty; the printed environment points the engine at the mock).

`--burst N` sends the caller's audio N frames at a time (every N x 20 ms), as an Asterisk that delivers in
clumps does; the engine must still hear every frame (`vaani_media_inbound_dropped_total` stays 0 and
`vaani_media_inbound_late_total` counts the frames that arrived behind another).

Not simulated: outbound dialing, transfers, barge-in (the caller's audio is silence), TLS to the providers,
Dograh's real workflow (one node, no tools, no recorded clips: the clip-loading path is covered by a unit test).

`NARROWBAND`: start the engine with `NARROWBAND=asterisk,tts` and the generator follows it, with no flag of its own: its
fake Asterisk speaks 8 kHz `slin` (320-byte frames) when the externalMedia request asks for `slin`, and its mock TTS
answers in 8 kHz μ-law when the config asks for `mulaw`. `agent audio` and `gaps` read the same either way.
Use a release build: in a debug build the resampling filter is unoptimised and a 20-call run showed 72 gaps that the
release build doesn't have (20 calls, sandbox, Dec 29: 0 gaps both ways).

## Running it

```sh
cargo build --release                       # builds vaani and loadgen
./target/release/loadgen --concurrent 300 --call-secs 60 --duration 600 \
    --host <generator address> --db postgres://user:pass@host:5432/dbname
```

It creates a throwaway schema `vaani_loadgen` (a minimal Dograh: one workflow, id 42, whose LLM is the mock) in
that Postgres, prints the environment to start the engine with, and waits for the engine to connect. Use any
Postgres you may create a schema in; **do not** point it at Dograh's production database.

On the engine side, besides what it prints:

- `MEDIA_IP` = the engine's address as the generator reaches it; `MEDIA_PORT_COUNT` >= the concurrency.
- Open files: about 3 per call. `ulimit -n 65536` (or `LimitNOFILE=65536` in the systemd unit) on **both** processes.
- Run the generator on **another machine** for real numbers: on the same box it competes for CPU, and the CPU
  guard (`LOAD_SHED_CPU_PERCENT`) counts the whole machine. On one box, set `LOAD_SHED_CPU_PERCENT=0`.
- `LOG_LEVEL=warn` unless you are debugging: INFO logs a few lines per turn.
- `NO_CALLER_AUDIO_SECONDS=0` (in the printed environment): the fake caller's line is digital silence between utterances, which the dead-air rule
  takes for a dead line and hangs up (~15 s in; a 20-call check had 70 of 81 calls show as `engine-hangups`, recorded
  as `no_caller_audio`). With it off, `engine-hangups` should be 0 or a few.
- Profiling build: a `RUSTFLAGS` environment variable **replaces** `.cargo/config.toml`'s flags, dropping
  `--cfg tokio_unstable` (so `TOKIO_ALT_TIMER` would do nothing). Keep it in:
  `RUSTFLAGS="--cfg tokio_unstable -C force-frame-pointers=yes" cargo build --release`.

## Reading the result

Every 5 s, and in the summary:

| Field | Healthy | Meaning when not |
|---|---|---|
| `setup-failed` | 0 | the engine refused the call (CPU guard) or never bridged it within 20 s |
| `media-lost` | 0 | the engine closed the audio before the caller hung up |
| `engine-hangups` | 0 or a few | the engine hung the caller up (idle timeout, max duration, errors) |
| `agent audio` | 1.00 | frames received per frame sent: below 1.00 the engine's 20 ms writer is falling behind |
| `gaps(>60ms)` | 0, or a handful | audible holes in the agent's audio, as the caller would hear them |
| call setup p95 | tens of ms | Stasis to first audio, without Dograh's real latency |

Read the engine's `/metrics` alongside: `process_cpu_seconds_total` (core per talking call =
increase / `vaani_call_duration_seconds_sum` increase), `process_resident_memory_bytes`, `vaani_recording_bytes`,
`vaani_pacer_drift_ms`, `vaani_media_queue_dropped_total`, `vaani_media_inbound_dropped_total`, `process_open_fds`.

Ramp in steps (100, 300, 600, 1,000) and stop at the first step where `agent audio` drops below 1.00, gaps grow
with every report, or the engine's CPU passes 70% of the box.

## First run (Nov 10, 2026, development sandbox: NOT the production box)

4 vCPUs shared by the engine, the generator and Postgres; loopback; mocks. It shows that nothing in the engine
breaks structurally at 1,000 calls; the per-call figures are optimistic for production (no TLS, no real audio,
no recording upload, a one-node workflow) and must be re-measured on 192.168.36.19.

| Concurrent | Calls | Talk time | Setup failed / media lost | Agent audio | Gaps > 60 ms | Engine CPU | Core per call | Peak RSS | Open files | Tasks |
|---|---|---|---|---|---|---|---|---|---|---|
| 100 (15 s calls, 40 s) | 301 | 4,524 s | 0 / 0 | 1.00 | 0 | 16.7 CPU-s | 0.0037 | 94 MB | not read | not read |
| 1,000 (30 s calls, 60 s) | 2,104 | 63,012 s | 0 / 0 | 1.00 | 6 | 142.6 CPU-s | 0.0023 | 1.6 GB | 2,947 at 958 calls | 7,230 at 958 calls |

At 1,000: 3.1 million pacer ticks, 99.7% within 0.5 ms of 20 ms; 49 agent frames and 4,442 caller frames dropped
(0.14% of caller frames: the box was saturated by the generator and engine together); 8,974 LLM requests
(8.5 per call-minute, about twice a real call's 4.4); call setup p95 30 ms. One call was hung up by the engine
(a media write failed as the caller left).

## Production-box run (Nov 11, 2026): engine on 192.168.36.19, generator + Postgres on 192.168.36.20

The engine alone on the production box (16 vCPU Xeon Gold 6330, 32 GB, VMware), the generator and a throwaway
Postgres (docker) on a second machine on the same network. Mock providers, inbound calls, silence from the caller,
no TLS, no recording upload, `LOG_LEVEL=warn`, OTLP off, `ulimit -n 65536` on both. Engine figures from SigNoz
(`service.name = 'vaani-engine-rust'`, 10 s scrape); generator figures from its summary.

| Concurrent (call length, hold) | Calls | Talk time | Setup failed / lost | Agent audio | Gaps > 60 ms | Peak CPU (1-min) | **Core per call** | Peak RSS | Open files | Tasks |
|---|---|---|---|---|---|---|---|---|---|---|
| 100 (30 s, 180 s) | 639 | 19,133 s | 0 / 0 | 1.00 | 0 | ~0.7 cores | 0.0082 | 266 MB | 333 | 788 |
| 300 (60 s, 300 s) | 1,603 connected | 92,271 s | 186 / 0 (see below) | 1.00 | 0 | 2.06 cores (2.0 steady) | ~0.0067 (from 1-min averages) | not read | not read | not read |
| 600 (60 s, 300 s) | 3,118 | 186,987 s | 0 / 0 | 1.00 | 0 | 3.28 cores (20% of the box) | **0.0055** | 1.83 GB | 1,857 | 4,567 |
| **1,000** (60 s, 420 s) | 7,101 | 425,860 s | 0 / 0 | 1.00 | 171 (0.02 per call-minute) | **4.78 cores (30% of the box)** | **0.0048** | **2.71 GB** | 3,078 | 7,576 |

- **Step 2's 186 setup failures were an operator error**: the engine was stopped by mistake before the generator
  finished, so calls still starting could not set up. Every call that connected kept its audio (1.00, no gaps).
  The step was not rerun.
- **Core per call falls as load rises** (0.0082 → 0.0055 → 0.0048), as with the Go engine.
- **At 1,000 calls**: pacer drift p99 in the lowest bucket (≤ 0.5 ms), 2 outbound and 0 inbound frames dropped,
  ARI event queue 0, CPU guard never fired (machine load ratio ≤ 0.36), call setup p50 4 ms / p95 6 ms.
- **171 audible gaps over 60 ms at 1,000** (none at 600): 0.02 per call-minute. The engine's pacer shows nothing wrong,
  so the generator (one 4-core-class machine feeding 1,000 audio streams) may be the cause; not isolated.
- **Memory**: RSS rose during each step and levelled off at constant load (1,000 calls: 2.47, 2.59, 2.69, 2.71,
  2.71, 2.71 GB), so it is retained pages, not a leak that grows with time; roughly 2.0 MB per call in flight above
  the engine's starting RSS (the engine was not restarted between steps 3 and 4, so it started step 4 at 711 MB).
  The recordings held in RAM peaked at 1.05 GB (about 1 MB per call at 30 s in).
- **Network** per talking call: 59 kB/s received, 36 kB/s sent (about 475 Mbps in and 290 Mbps out at 1,000 calls).
  A real call sends more (TLS to providers, recording upload).
- **What it shows**: one Rust engine carries 1,000 concurrent calls on this box with room to spare. **What it does
  not show**: real per-call CPU (a real run cost 0.0144 core per call, about 3× this), Asterisk, the trunk and the
  providers. Scaling this figure to the real cost: 0.0144 core per call gives about 780 calls at 70% CPU.

## Pool starvation by slow uploads (Nov 12, 2026, sandbox, before and after the fix)

The first production-box run left uploads out (`MINIO_ENDPOINT` empty), so it could not show that `finish_run` held a
Postgres connection through the MinIO uploads, nor that `workflow()` held one while loading clips. Reproduced with
`--concurrent 120 --call-secs 12 --duration 40 --minio-ms 4000` and an engine with `DOGRAH_DB_MAX_CONNS=6`
(about 10 calls end a second, each pinning a connection for its 4 s upload: 40 needed, 6 available):

| Engine | Calls started | Calls with an agent (STT connections) | Agent audio | Media lost | Engine errors | Uploads done |
|---|---|---|---|---|---|---|
| before (`4e0582c`) | 477 | **240** (half got no agent: "workflow load timed out") | **0.46** | 31 | **237** | 66 (at most 6 at once: the pool size) |
| after | 458 | **458** | **1.00** | 0 | **0** | 896 (up to 120 at once) |

The uploads no longer need a connection; the pool is touched for statements only. Two unit tests keep it that way
(`finish_run_does_not_hold_a_connection_while_the_recording_uploads`,
`loading_workflows_with_clips_never_needs_a_second_connection_while_holding_one`): both failed before the fix.
Uploads now overlap freely (120 in flight here): bound them (Phase 2) before running at production size.

### Uploads bounded (Phase 2, same scenario, `POST_CALL_WORKERS=8`)

With the post-call pool the 4 s MinIO is no longer hit by every ending call at once: the same run (120 concurrent,
12 s calls, 4 s uploads) had **at most 8 uploads in flight** (120 before), 457 calls all with an agent (1.00, 0 media
lost, 0 engine errors). The calls ending faster than 8 workers can upload (10 a second against 2) wait, recordings in
memory, and `vaani_post_call_waiting` shows the backlog; a SIGTERM waits `SHUTDOWN_WAIT_SECONDS` (60 s) for it, so a
backlog beyond that is lost at a restart (a persistent queue is not built). Size `POST_CALL_WORKERS` to MinIO and Postgres:
workers = end rate per second x seconds one record takes (30 s calls, 500 calls a node: 17 a second x about 1 s = 17).


## Burst runs (Nov 13, 2026)

See `docs/architecture/TECH_DEBT.md` ("Burst runs"): 300 at 150 calls/s and 800 at 20 calls/s kept audio at 1.00; 1,000 started at once on the shared 4-core sandbox did not (0.66), with the cause not isolated. Re-run with the generator on another machine.

## Worker threads (Dec 22, 2026, production box 192.168.26.88)

Does the engine need a Tokio worker per core? `#[tokio::main]` starts one per core: 32 on .88. The same engine ran with
`TOKIO_WORKER_THREADS` = 32, 8 and 4. Engine (ARI build `eef21dc`) and generator on the same box (32 cores, 62 GB), as
user `claude` beside the idle production engine; a throwaway Postgres in Docker on localhost; mock providers;
`--call-secs 60 --duration 180`, ramp 20/s, a caller turn every 8 s; `LOG_LEVEL=warn`, OTLP off,
`LOAD_SHED_CPU_PERCENT=0`. CPU per talking call = `process_cpu_seconds_total` / `vaani_call_duration_seconds_sum` over
the whole run (driver: `~/lt/run.sh` on .88). Production showed `vaani_calls_active 0` throughout.

| Concurrent | Workers | Calls | Setup failed / lost | Agent audio | Gaps > 60 ms | **Core per call** | Peak RSS | Setup p95 | Box CPU peak |
|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 300 | 32 | 984 | 0 / 0 | 1.00 | 0 | 0.0062 | 1.06 GB | 6 ms | 8% |
| 300 | 8 | 978 | 0 / 0 | 1.00 | 0 | 0.0059 | 0.92 GB | 7 ms | 9% |
| 300 | 4 | 990 | 0 / 0 (1 engine hangup) | 1.00 | 0 | 0.0049 | 0.87 GB | 7 ms | 8% |
| 1,000 | 32 | 3,089 | 0 / 0 | 1.00 | 0 | 0.0054 | 2.68 GB | 9 ms | 24% |
| 1,000 | **8** | 3,082 | 0 / 0 | 1.00 | 0 | **0.0040** | 2.36 GB | 8 ms | 21% |
| 1,000 | 4 | 3,074 | 0 / 0 (1 engine hangup) | 1.00 | 0 | 0.0034 | 2.34 GB | **17 ms** | 21% |

- **Fewer workers cost less CPU for the same calls:** −27% at 8 and −38% at 4 at 1,000 calls (−5% and −21% at 300).
  The difference is idle workers waking and stealing work, not call work. Audio stayed at 1.00 with no gaps in every run.
- **4 is too tight:** call setup p95 doubled (9 → 17 ms), so work starts to queue, and each 4-worker run had one call
  hung up by the engine (the cause wasn't logged at `warn`). Real calls cost about 3× these mocks (TLS, real providers;
  see "Production-box run"), so 4 would run out much sooner.
- **Recommendation: `TOKIO_WORKER_THREADS=8` on .88**, which at the real cost carries about 400 concurrent calls with
  room to spare; 16 for larger campaigns. It must go in the systemd unit (`systemctl edit vaani`,
  `Environment=TOKIO_WORKER_THREADS=8`), not in `.env`: the runtime was built before `main` read `.env` (since A4
  stage 1, `.env` is read first and works too; the environment still wins). Confirm with
  the next campaign's core per call in SigNoz.
- **The first 1,000-call runs were redone.** They used `MEDIA_PORT_BASE=40000`, inside Linux's ephemeral range
  (`ip_local_port_range` 32768–60999). On one box the generator's and engine's outgoing connections took some of those
  ports: 13 / 37 / 89 setups failed with "bind media port: Address already in use", plus 49 gaps at 4 workers. With
  `MEDIA_PORT_BASE=10000` every setup succeeded and the gaps were gone. Production's media ports (20000–23999) are below
  the ephemeral range. Keep any `MEDIA_PORT_BASE` range out of it.

## tickbench receive modes (shard receive, stage 0)

`crates/media/examples/tickbench.rs` also measures the receive side alone, over real UDP sockets (one per call, on
consecutive ports), without the engine: is a shard reading its calls' sockets on its tick cheaper than a reader task per
call?

- `--mode send --calls N --to <ip>:<first_port>`: the sender, one 172-byte packet per call every 20 ms from one task;
  runs until killed. Run it in another process, on another box for real numbers (on .88, from .82), so its CPU isn't
  in the receiver's.
- `--mode recv-tasks --calls N --listen <ip>:<first_port> --shards K --secs S`: a reader task per socket pushes each
  packet into a cap-50 channel; K shards drain them on their 20 ms tick (today's receive path with `MEDIA_SHARDS` on).
- `--mode recv-shards ...` (same flags): K shards read their calls' non-blocking std sockets (out of tokio's epoll)
  until `WouldBlock` on each tick.

Both only count packets. The line adds `packets=` (received by the shards in the window) to the usual `cpu_cores`,
`ctx_switches_per_s` and `late_pct`. Raise `ulimit -n` above N first (one socket per call), and keep the ports below
the ephemeral range (32768–60999) and clear of the engine's media ports. On .88 use 10000 up: its firewall passes
UDP from .82 there (the load-test range) and drops it on other ports, such as 26000.

```
tickbench --mode send --calls 2000 --to 192.168.26.88:10000                                   # on .82
TOKIO_WORKER_THREADS=8 tickbench --mode recv-shards --calls 2000 --listen 0.0.0.0:10000 --shards 32 --secs 30   # on .88
```
