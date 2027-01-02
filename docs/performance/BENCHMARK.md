# Benchmarking Vaani (Rust) against the Go server

This page is the method, so a Rust run is directly comparable to the Go server's `docs/BENCHMARK.md`
(in `nitesh6gg/vaani`), and the measured Rust results (at the end). **Never put an estimate in a table
of measured numbers**; add a row only from a real run. The Go-vs-Rust comparison is `GO_VS_RUST.md`.

## What `/metrics` exports

The same names, labels and histogram buckets the Go engine exports, so one set of queries and dashboards reads either:

| Metric | Meaning |
|---|---|
| `process_cpu_seconds_total`, `process_resident_memory_bytes` / `_peak_bytes`, `process_virtual_memory_bytes`, `process_threads`, `process_open_fds`, `process_max_fds` (the limit in force) | process CPU and memory |
| `process_network_receive_bytes_total` / `_transmit_bytes_total` | every interface of the process's network namespace, loopback included: read from `/proc/self/net/dev` as Go's collector does |
| `vaani_tokio_alive_tasks` | the Rust analogue of `go_goroutines` (there is no `go_memstats_*`: compare RSS) |
| `vaani_calls_active`, `vaani_calls_started_total{direction}`, `vaani_media_ports_in_use`, `vaani_calls_setting_up` | calls (started = bridged, as in Go) |
| `vaani_call_duration_seconds` (histogram) | bridged calls, staging to teardown: `_count` = answered calls, `_sum` = talk time |
| `vaani_llm_ttft_ms{provider,model}`, `vaani_stt_endpoint_ms{provider,model}`, `vaani_tts_ttfa_ms{source}`, `vaani_tts_synthesis_ms{provider,model}`, `vaani_caller_wait_ms` (histograms, 50 ms..25.6 s). `tts_ttfa` is the transcript to the reply's first audio, `source=tts` (synthesised) or `recording` (a Dograh recording: only the LLM's wait); `tts_synthesis` is the TTS provider alone, text handed over to its first audio; `caller_wait` is the caller's last speech to the first reply audio, flush wait included | latency |
| `vaani_recording_load_ms{cache}` (histogram; `memory`, `disk`, `download`), `vaani_recording_missing_total` | Dograh recordings: making one ready for a call, and the LLM naming one the organization doesn't have |
| `vaani_pacer_drift_ms` (histogram) | how far each 20 ms writer tick is from the nominal interval (a stall is one big miss) |
| `vaani_agent_turns_total`, `vaani_agent_errors_total{stage}`, `vaani_agent_bargein_total`, `vaani_agent_interruption_pauses_total`, `vaani_agent_false_interruptions_total` | agent |
| `vaani_llm_retries_total{result}`, `vaani_llm_fallback_total{kind}`, `vaani_tool_calls_total{tool,outcome}`, `vaani_tool_call_duration_ms{tool}` | LLM and tools |
| `vaani_stt_audio_seconds_total` | caller audio sent to the STT (what Sarvam bills), added when a call ends |
| `vaani_audiosocket_frames_in_total` / `_frames_out_total` / `_bytes_in_total` / `_silence_sent_total` / `_send_errors_total` / `_malformed_total` | media |
| `vaani_media_queue_dropped_total`, `vaani_media_inbound_dropped_total`, `vaani_media_watchdog_timeouts_total` | dropped frames, dead media |
| `vaani_media_inbound_late_total` | caller frames that arrived more than one to a tick (call start-up, a clump from Asterisk) and were still heard |
| `vaani_recording_truncated_total`, `vaani_ari_reconnects_total`, `vaani_ari_event_queue_length` | |
| `vaani_recording_bytes` | call recordings held in memory right now (about 1.9 MB per call-minute) |
| `vaani_post_call_running`, `vaani_post_call_waiting` | ended calls writing their Dograh record (`POST_CALL_WORKERS` at most), and waiting for a worker. Waiting that keeps growing means MinIO or Postgres is slower than calls end: recordings pile up in memory |
| `vaani_db_pool_in_use`, `vaani_db_pool_waiting`, `vaani_db_pool_max`, `vaani_db_pool_timeouts_total` | the Dograh Postgres pool: connections in use, callers waiting, its size, callers that gave up waiting. Waiting above 0 for more than a moment means the pool is too small or something holds connections |
| `vaani_cpu_load_ratio`, `vaani_overloaded`, `vaani_calls_rejected_total{reason,direction}`, `vaani_calls_setup_timeout_total`, `vaani_orphan_channels_hung_up_total` | CPU guard and call-setup safety nets |
| `vaani_campaign_*` | outbound campaigns (see `docs/architecture/OUTBOUND.md`) |

Differences to keep in mind when comparing:
- `vaani_media_watchdog_timeouts_total` counts the event of a call's media ending after `MEDIA_DEAD_TIMEOUT_SECONDS`
  with no inbound audio (its hangup); the Go server also warns at 5 s, so its count is higher for the same calls.
- Go-only series with no Rust twin: `go_*` runtime metrics, the ARI library's queue and handler time, RTP and jitter-buffer
  counters (Rust is AudioSocket only), `vaani_audio_rms`.
- `vaani_agent_errors_total` has the same stages in both; `tts_speak` and `tts_cancel` are never raised by the Rust agent.

## The figures (same definitions as the Go report)

| Column | Formula |
|---|---|
| Answered calls | `increase(vaani_call_duration_seconds_count)` over the window |
| Talk time | `increase(vaani_call_duration_seconds_sum)` over the window |
| Peak talking | max of `vaani_calls_active` |
| Peak in flight | max of `vaani_campaign_calls_in_flight` |
| Peak CPU | max 1-minute `rate(process_cpu_seconds_total)`, in cores |
| **Core per talking call** | `increase(process_cpu_seconds_total)` over the WHOLE window ÷ talk time in seconds (counts all Vaani CPU in the window, so it is the honest per-call figure) |
| Peak RSS / threads / tasks | max of `process_resident_memory_bytes` / `process_threads` / `vaani_tokio_alive_tasks` |
| Reply latency | `histogram_quantile` over `vaani_llm_ttft_ms` and `vaani_tts_ttfa_ms`, or the `call.summary` log |
| Pacer drift p99 | `histogram_quantile(0.99, vaani_pacer_drift_ms)` |
| Network per talking call | `increase(process_network_*_bytes_total)` ÷ talk time |

Do not divide a one-minute CPU peak by the instantaneous peak call count (it understates the cost),
and query one window total, not summed hourly buckets. Idle first: record the idle baseline
(RSS, threads, CPU/s) with no calls.

## Logs and traces

With `OTEL_EXPORTER_OTLP_ENDPOINT` set on both engines, one SigNoz holds both: filter on `service.name` (`vaani-engine` for
Go, `vaani-engine-rust` for Rust; `OTEL_SERVICE_NAME` overrides). A call's trace (`call` span, `llm.request` children) and
its log lines share a `trace_id`, so a slow reply in one engine can be followed to the LLM request that caused it.

## A fair comparison

1. Same box, one engine at a time (stop the other), same Asterisk, same providers and LLM, same workflow, a different
   `ARI_APP` for each (the orphan sweep of one would hang up the other's calls). Run Rust as `cargo build --release`
   (a debug build uses several times the CPU), both at the same `LOG_LEVEL`, and with the same `CAMPAIGN_DIAL_WORKERS`,
   `OUTBOUND_MAX_SETUP`, `LOAD_SHED_CPU_PERCENT` and dial rate (10, then 15, then 20: ask the trunk for its calls-per-second limit).
   To compare the engines alone, point both at the mock Sarvam/LLM servers (`SARVAM_STT_WS_URL`, `SARVAM_TTS_WS_URL`).
   Also record the whole machine's CPU (`top`, node_exporter): the process counter leaves out Asterisk.
2. Same load: the same campaign (or SIPp scenario) with the same dial rate and concurrency limit.
   Turn on `STT_SPEECH_ONLY=1` on both, or on neither.
3. Record, per run: idle baseline, then peak talking, peak RSS, peak CPU, core per talking call,
   reply latency p50/p95 (`call.summary`), errors and dropped frames, and the 20 ms pacer
   (`packets_out` vs call length; Go: `vaani_pacer_drift_ms` p99).
4. Quick manual check on the server while calls are up:
   ```sh
   PID=$(pgrep -x vaani)
   ps -o pid,rss,vsz,nlwp,pcpu,etime -p $PID
   grep -E 'VmRSS|VmHWM|Threads' /proc/$PID/status
   curl -s localhost:9091/metrics | grep -E '^process_|calls_active|tokio'
   ```

## Results

Box: 192.168.36.19 (16 vCPU Xeon Gold 6330, 32 GB, VMware), Vaani alone on it (the Go engine stopped),
Asterisk, Postgres, Redis and Dograh on other servers (from Nov 17: 192.168.26.88, 32 cores, on their network). Source: SigNoz, `service.name = 'vaani-engine-rust'`,
metrics scraped every 10 s. Release build.

| Engine | Test | Answered | Talk time | Peak talking | Peak in flight | Peak CPU (cores) | **Core / talking call** | Peak RSS | Threads | Tasks |
|---|---|---|---|---|---|---|---|---|---|---|
| Rust | idle (Nov 10, 11:25–11:38 UTC) | – | – | 0 | 0 | 0.0005 | – | 22.8 MB | 21 | 13 |
| Rust | Nov 10 17:09 IST, campaign 22 retries, 266 dials in < 5 s | 118 | 3,039 s (51 min) | 55 (10-s max) | 265 | 0.42 (1-min avg) | **0.0144** | 229 MB | 25 | 556 |
| Rust (load generator, mocks) | Nov 11, 1,000 concurrent calls, engine alone, generator on a second machine (`LOADTEST.md`) | 7,101 | 425,860 s | 1,000 | – | 4.78 (1-min avg, 30% of the box) | **0.0048** | 2.71 GB | 17 | 7,576 |
| Rust | **Nov 11 17:39 IST, campaign 25 (`test_R_4K`), 4,987 dials, org limit 400 / 35 per s** | 2,354 | 34,807 s (580 min) | **149** (1-min max) | **400** (= org limit) | **1.01** (1-min avg, 6.3% of the box) | **0.0101** | 554 MB | 40 | 1,359 |
| Rust | **Nov 15 15:44 IST, campaign 25 again, 2,697 dials resolved** (first run with the finer latency buckets and the Dograh `subscribeAll` fix) | 1,245 | 22,692 s (378 min) | **153** (1-min avg max) | – | 0.60 in the ramp minute (the peak minute was not pulled) | **0.0104** | 674 MB | – | – |
| Rust | **Nov 17 18:16 IST, campaign 26 resumed, 3,365 dials**, engine moved to **192.168.26.88** (32 cores, same network as Asterisk) | 1,435 | 36,921 s (615 min) | **185** (1-min max) | **500** | 1.95 (1-min avg, 6% of the box) | **0.0133** | 964 MB | – | – |
| Rust | **Dec 1 16:35 IST, campaign 26 resumed, 783 dials in 30 s**, first run routed by CLI over two trunks (`sip_trunks`) | 298 | 5,442 s (91 min) | **135** (1-min max) | **691** | 0.80 (1-min avg, 2.5% of the box) | **0.0142** | 418 MB | – | – |
| Rust | **Dec 2 19:03 IST, campaign 58 (10K contacts, org limit 1,200 / 80 per s), 2,874 dials accepted + 1,021 refused**; capped by the engine's 1,024 open files | 1,023 | 29,871 s (498 min) | **306** (1-min max) | **957** | 1.87 (1-min avg, 5.8% of the box) | **0.0142** | 1.37 GB | 44 | 2,975 |
| Rust | **Dec 6 12:30 IST, campaign 58 resumed, 4,691 dials in 3 min (~31/s)**, first run under systemd (65,535 files), Asterisk restarted with `sessionlimit=1000`; **perf-profiled** | 2,043 | 45,832 s (764 min) | **359** (1-min max) | **1,000** | 3.09 (1-min avg, 9.7% of the box) | **0.0096** (peak minute 0.0086) | 1.40 GB | – | 3,775 |
| Go (for comparison) | Nov 9 19:18 IST, campaign 22, 385 dials, after the event-loop fix | 173 | 4,792 s (80 min) | 72 | 227 | 1.78 (1-min avg) | **0.046** | 548 MB | ~23 | 1,107 goroutines |

### Per-run detail

**Nov 10, 2026 — campaign 22 retries (first Rust load test)**

- Window 11:38–11:46 UTC (17:08–17:16 IST). The dialer placed all 266 calls in one 5-second bucket
  (11:39:30–35 UTC, ~50 dials/s): they were the no-answer retries of campaign 22 (`retry_count` 1), so it was
  a burst that used the list up, **not a sustained test**.
- Outcomes: 118 answered and bridged (44%), 106 no-answer (cause 19), 41 rejected (cause 21), 1 failed (cause 1).
  **0** `outbound.timeout`, **0** `call.setup_failed`, **0** `media.dead`, **0** agent errors, **0** setup
  timeouts or orphans, **0** cause 34 (the Go engine's Nov 9 burst had 54 cause-34 rejects).
- Calls: average 25.5 s; talking peaked at 55 (10-s samples, so a shorter spike can be missed).
- CPU: 43.7 CPU-s over the window for 3,039 talk-s = **0.0144 core per talking call** (idle baseline
  included: 0.0005 core × 480 s = 0.24 s). Peak 0.42 cores in a 1-minute average (2.6% of the box).
- Memory: RSS 22.8 MB idle → 229 MB peak at 265 calls in flight (≈ 0.78 MB per call in flight), back to
  150 MB after the run (the allocator keeps freed pages; it stayed flat, so not a leak). 25 OS threads,
  556 tokio tasks at the peak, 208 open fds.
- Network (whole window, all interfaces): received 178.8 MB, sent 314.2 MB = 58.8 kB/s received and
  103 kB/s sent per talking call (audio to/from Asterisk, STT/TTS, recording upload, OTLP).
- Latency (from `turn.agent` logs, 221 agent turns): LLM first token p50 312 ms / p95 515 ms; TTS first
  audio p50 477 ms / p95 756 ms. Per-call reply latency (`call.summary`): median of the per-call p50 510 ms,
  p95 of the per-call p95 1,028 ms. Pacer drift p99 ≤ 0.5 ms (the histogram's lowest bucket).
- STT audio sent: 1,956 s for 3,008 s of calls (65%). Rust never logs `stt.gate_open`, so the logs do not say
  whether `STT_SPEECH_ONLY` was on; 65% points to **on**. Check the `.env`.
- Barge-in: 147 detected, 102 confirmed for 118 calls (0.86 confirmed per call; Go Nov 9 16:30 had 0.53).
  Earshot is more eager than the Go engine's TEN VAD here; worth checking that these are real interruptions.
- **What it does not show**: behaviour above 55 talking calls, a sustained dial rate, or a long run.

**Nov 11, 2026 — campaign 25 (`test_R_4K`, 4,000 contacts), first sustained real campaign on Rust**

- Org settings: `CONCURRENT_CALL_LIMIT` 400, `DIAL_RATE_LIMIT_PER_SECOND` 35. Dialed 12:09–12:15 UTC
  (17:39–17:45 IST), paused by hand from Dograh. 4,987 dials (4,000 first attempts + retries; plus 3 dials of a
  2-number test, campaign 24, at 12:07). The Go engine was stopped.
- **The dial rate was set by the concurrency cap, not by the 35/s limit**: 738–875 dials per minute (12–15/s),
  with calls in flight pinned at **400** for six minutes. Calls ring for up to 30 s, so 400 in flight allows
  about 13/s.
- Outcomes (logs): 2,354 answered and bridged (47%), 1,947 no-answer (cause 19), 659 rejected (cause 21), 14 failed
  cause 38, 6 failed cause 0, 1 cause 1, 8 busy. **0 cause 34** (the trunk's "no circuit"), **0** `outbound.timeout`,
  **0** `media.dead`, **0** agent errors, 0 media watchdog timeouts. Dispositions: 2,229 user hang-up (95%), 68
  qualified, 56 idle / max duration. Average call **14 s** (Dograh's dashboard: 12 s): most people hung up during
  the greeting; 1,206 caller turns in 2,353 calls.
- **CPU**: 353 CPU-s for 34,807 talk-s = **0.0101 core per talking call**; peak 1.01 cores (1-min) at 125–149
  talking. Short calls cost more per talk-second (the per-call setup is spread over 14 s, not 25–35 s).
- **Memory**: RSS 14 MB idle → 554 MB peak (400 in flight, 149 talking) → 435 MB after (kept, flat). 40 threads
  (17 in the load test: the extra are the blocking pool for Postgres/DNS/TLS), 1,359 tasks, 553 open files.
- **Network** per talking call: 48.6 kB/s received, 98.8 kB/s sent (1.69 GB in, 3.44 GB out).
- **Latency** (`turn.agent`, 1,405 turns with an LLM reply): LLM first token p50 284 ms / **p95 1,186 ms**; TTS first
  audio p50 416 ms / **p95 2,572 ms**. Per-call reply latency: median of the per-call p50 454 ms, p95 of the
  per-call p95 4.4 s. The p95s are 2–3× the 55-call run (515 ms / 756 ms): provider latency under load (Sarvam TTS
  above all), not engine CPU (6% of the box), but not proven.
- Pacer drift p99 ≤ 0.5 ms. 304 outbound frames dropped (agent audio queue full).
- **New: 16,155 caller frames dropped** (`vaani_media_inbound_dropped_total`; 0 in every load-test step): 323 s of
  caller audio, 0.9% of it, in **932 of 2,353 calls (40%)**, up to 192 frames (3.8 s) in one call. The counter
  means the call's agent task was behind reading the caller's audio. Likely while the call starts (Dograh workflow
  read, STT and TTS TLS handshakes), which the load test's local mocks make instant; not confirmed. Worth fixing:
  a dropped first word is a worse call.
- **New: Redis timeouts in the dialer**: 32 slot releases, 17 circuit-breaker writes and 17 rate/slot checks timed
  out (`campaign.release_failed`, `campaign.breaker_failed`, `campaign.limit_failed`). An unreleased slot holds one
  of the 400 until its stale timeout expires, so the effective cap was a little lower. Three bursts (17:41:10,
  17:44:15-20, 17:45:25-30 IST), each with a dip in the dial rate and in caller transcripts. The Go engine logged
  none, but go-redis waits 5 s and retries 3 times, which hides a short stall; see `docs/reports/CAMPAIGN_25_REPORT.md`.
- 4 setup failures: 3 `bind media port …: Address already in use` (a port handed out again while still in use) and
  1 externalMedia 500 from Asterisk.
- Asterisk (separate 4-core box, `htop` during the run): its process row at 74–86% of one core, the box at
  19–26%. **Corrected Nov 15:** this was first read as "the main thread, close to its limit". The row was the whole
  process summed over its threads (the first thread's own counter shows 0.8 CPU-seconds in 17 weeks), so no thread was
  saturated. See `docs/operations/ASTERISK.md`.
- STT audio sent: 20,672 s for 34,807 s of calls (59%).

**Nov 15, 2026 — campaign 25 again (`test_R_4K`), second sustained real campaign on Rust, ~150 talking**

- Build: the engine restarted at 15:21 IST with the finer TTFB buckets (`0fea6d4`). Window used for the figures:
  15:43 IST (10:13 UTC) onward; the campaign was started by hand, and an Asterisk monitor and SigNoz were read during
  it. Org limits were not re-checked in this run (they were 400 concurrent / 35 per second on Nov 11). This was not a
  clean end-to-end figure set: the run was read while it was still ramping, and the monitor script stopped at 15:40
  (before the campaign), so the Asterisk numbers are 10-second hand samples (`docs/operations/ASTERISK.md`).
- Outcomes (`vaani_campaign_outcomes_total`, 2,697 resolved): **1,245 connected (46%)**, 1,016 no-answer, 421
  rejected, 10 failed, 5 busy. `call.summary` count 1,245 = connected. Average call **18.2 s** (22,692 s / 1,245).
- **CPU: 235.7 CPU-s for 22,692 talk-s = 0.0104 core per talking call**, the same as Nov 11 (0.0101). Peak RSS 674 MB.
  The ramp minute was 0.60 cores for about 153 talking.
- **Latency**, from the new finer histograms (a percentile is interpolated inside its bucket, so treat the p99 as
  approximate): LLM first token p50 ≈ 322 ms / p95 ≈ 1,108 ms / p99 ≈ 2,457 ms (949 observations); TTS first audio
  p50 ≈ 317 / p95 ≈ 1,951 / p99 ≈ 4,032 ms (2,251); STT endpoint p50 ≈ 84 / p95 ≈ 157 / p99 ≈ 580 ms (864).
  Nov 11 was LLM 284 / 1,186 and TTS 416 / 2,572 ms (p50 / p95), from log lines not histograms.
- **Why the buckets changed:** with the old 400-800 ms bucket, one 449 ms reply showed a p99 of 776 ms on the dashboard
  (a 6-call test). Rust's latency histograms now have bounds 50, 100, 150, 200, 250, 300, 400, 500, 600, 800, 1000,
  1200, 1600, 3200, ... 25600 (the Go server still uses its doubling buckets).
- **After a confirmed barge-in the reply is slower by about 145 ms.** The cut closes the TTS WebSocket, and the next
  turn reconnects *before* it asks the LLM (`turn_task`). In three Nov 11 calls (18 cuts) a new `tts.connected` followed
  every cut 133-163 ms later, and replies after a cut took 462-733 ms to first audio (median ~570). A pause that turns out
  false (no cut) costs nothing: the test call's two false pauses were followed by normal replies. The test call's own
  200-300 ms replies were mostly pre-recorded clips (no synthesis); the only reply that needed TTS took 449 ms.
- Interruptions: 655 pauses, **293 confirmed (45%)**, 362 false (55%). 1,245 calls.
- **The LLM was rate-limited.** 71 turns (7% of 1,020 LLM turns) failed after retries and fell back to a canned line
  (`llm.error` = `llm.fallback` = 71); 679 failed request attempts (`llm.request`). Every one I read was HTTP **429**
  "Rate limit exceeded" from Sarvam through Bifrost, on the key named `sarvam_test_key` (`sarvam-105b-conversations`).
- **Redis still stalls in bursts**, with the pool of 4 and the 5 s timeout in place: 103 `campaign.redis_slow` logs, the
  slowest 1,813 ms (slot release), 1,285 ms (rate limiter), 1,240 ms (slot limiter), concentrated at 15:44-15:45 IST as
  the dial burst began. Redis runs in Docker on the shared `master` box; the cause is not found (`docs/architecture/TECH_DEBT.md` #15).
- Caller audio: **11,850 frames dropped** (1.0% of the ~1.13 M frames in 22,692 s) and **137,048 heard late** (12%: kept,
  not lost, thanks to the late-frame path). Nov 11 dropped 0.9% (that report had no late count). Which calls lost
  frames was not looked at yet (`docs/architecture/TECH_DEBT.md` #18).
- Database pool: at most 4.8 connections in use of 80. Post-call backlog: up to ~23 jobs waiting (1-min average).
  ARI event queue in the engine: at most 5.5.
- 36 `tts.clip_missing` (the recording `34bk399q` still missing), 17 `channel.orphan` warnings, 1 `tts.error`.
- **Asterisk at 652 channels** (10-s sample at 15:45:47): whole process 54% of one core, busiest thread 2.6%, box 67%
  idle, 0 UDP receive-buffer errors, ARI queue for `vaani` peaked at depth 158 of 500. After Dograh dropped
  `subscribeAll`, the five `org*` queues stayed at 1 event each (Nov 11 they had ~414,000 each and three went past 500).
  The comparison with Nov 11 (74-86% of a core at a similar talking count) is one sample, so it is not conclusive.
- **What it does not show:** the Asterisk limit (the run stayed at about 150 talking), a steady-state CPU figure (it
  was read mid-ramp), or why Redis stalls.

**Nov 17, 2026 — campaign 26 resumed, first run with the engine next to Asterisk** (full report: `docs/reports/CAMPAIGN_26_REPORT.md`)

- **Box changed:** 192.168.26.88 (32 cores, 62 GB, Docker), on Asterisk's and the data server's network (0.5 ms), instead of
  192.168.36.19 at the other site (18.5 ms through firewalls). Same media code as Nov 15 (only `e7a29a2`, barge-in, since).
  Dialed 18:16-18:23 IST (12:46-12:53 UTC); engine stopped by hand at 18:27:36, 16 s after the last call: nothing lost.
- Outcomes: 3,365 dials, **1,435 answered (43%)** (= `call.summary` = Asterisk's ANSWERED CDRs), 1,509 no-answer, 378
  rejected (cause 21), 37 failed (cause 38, which tripped the breaker twice at the start), 4 busy. Average call 25.7 s.
  Peak 350 dials in 10 s; in flight held at the 500 limit for three minutes.
- **CPU: 492.7 CPU-s for 36,921 talk-s = 0.0133 core per talking call** (Nov 15: 0.0104; dial rate and box differ).
  Peak 1.95 cores at 176-185 talking. RSS peak 964 MB.
- **Media:** caller frames dropped **1** (Nov 15: 11,850), late 162,668 (9.4%, heard), agent frames dropped 0, pacer
  p99 ≤ 0.5 ms, 2 `media.dead`. Asterisk: **0** AudioSocket poll timeouts (Nov 15: 241). Dialer: **0** `redis_slow` (Nov 15: 103).
- **Caller audio missing** in 121 calls (8.4%) under half, 35 (2.4%) under a tenth: trunk or Asterisk, not the engine
  (`docs/architecture/TECH_DEBT.md` #22).
- **Latency** (histograms): STT endpoint p50 86 / p95 171 ms; LLM first token 288 / 905 ms; TTS first audio 397 / 1,085 ms
  (Nov 15 TTS p95 1,951). Per-call reply p95 (p95 across calls) 2.1 s.
- LLM: 2,460 HTTP 429 attempts, 321 failed turns, 320 fallback lines (209 calls). 87 `tts.clip_missing`.
- Interruptions: 1,023 pauses, 677 confirmed (66%); 157 resumed on noise with p90 **10 s** of silence (`docs/architecture/TECH_DEBT.md` #23).
- Asterisk peak 1.03 of 4 cores busy; data server 0.85 of 8.

**Dec 1, 2026 — campaign 26 resumed, a 30-second burst over two trunks**

- Build `accd9cf` (CLI trunk routing, `dial_prefix`, labelled latency metrics, TTS open retry). Box 192.168.26.88.
  Dialed 11:05:10–11:05:40 UTC (16:35 IST), then paused by hand from Dograh: no dials after the pause. Org 7.
- **Routing:** 783 dials, about 37/s at the peak: 391 on G2M-IND-V7 (CLI 7313744524), 392 on SERVER-225 (CLI 7317185738).
- Outcomes: **298 answered (38%)**, 432 no-answer, 53 rejected, 2 failed. 43 qualified. Average call 18.6 s (`call.summary`).
- **In flight peaked at 691**: org 7's concurrency limit let almost the whole burst ring at once. With the talking calls'
  legs, Asterisk 249 carried more channels than the 652 measured on Nov 15; its load was not read in this run.
- **CPU: 77.4 CPU-s for 5,442 talk-s = 0.0142 core per talking call** (Nov 17: 0.0133, Nov 15: 0.0104). Peak 0.80 cores
  (1-min) at 135 talking. RSS 13 MB idle → **418 MB** peak → 260 MB after (kept, as before).
- **Network** per talking call: 42 kB/s received, 100 kB/s sent (229.8 MB in, 545.0 MB out; Nov 11: 48.6 / 98.8).
- **All zero:** caller frames dropped, agent frames dropped, setup timeouts, calls rejected by the CPU guard, Redis errors,
  DB pool timeouts and waits, ARI queue, post-call backlog. Caller frames heard late: 11,366.
- Caller wait (reply latency) median 1,143 ms, p95 2,070 ms. **No TTS or LLM errors** (no 429s, unlike Nov 15 and 17,
  which ran at 150–185 talking).
- Caller audio: 25 calls with `gaps`, 3 `late_start`, 1 `none`, 1 `stopped` (FreeSWITCH side; see Nov 17).
- Prompt issues, not the engine: 7 `tool.unknown` (the LLM invented tool names), 4 `tts.clip_missing` (recording `hm7qal6n`).
- **What it does not show:** a sustained rate (a 30-s burst), Asterisk's load at 691 in flight, or behaviour above 135 talking.
  Threads, tasks and ports were read only as window averages (≈39, ≈327, ≈32), so they are left out of the table.

**Dec 2, 2026 — campaign 58 (10K contacts, two trunks), stopped at ~300 talking by the engine's open-file limit**

- Build `4dcad7c`, box 192.168.26.88. Org 7 set to `CONCURRENT_CALL_LIMIT` 1,200, `DIAL_RATE_LIMIT_PER_SECOND` 80.
  Times UTC (IST +5:30):
  - 13:14 engine started; 13:26 33 dials, then the process died with **no shutdown log**: it ran in an SSH shell and the
    SSH drop sent SIGHUP (only SIGINT/SIGTERM are handled). 3 contacts recovered at the restart. 4 more restarts by hand
    13:27–13:32.
  - 13:33:00 582 dials; **13:33:12 the breaker paused the campaign: "3 of 5 calls failed"** (2 × cause 1, 1 × cause 38: bad
    numbers in the list). Five results are too few to judge a trunk on.
  - 13:35:00–10 **800 dials in 10 s** (the 80/s limit), 2,259 in that minute, then 23–45/s.
  - 13:35:50 the engine ran out of file descriptors; 13:36:00–30 1,021 ARI originates, 214 externalMedia requests and 432
    dial watchdogs failed. No dials after 13:35:59.
- **The ceiling: `process_open_fds` peaked at 1,021 of a 1,024 limit** (`ulimit -n` of the shell). A talking call holds ~3
  sockets (AudioSocket, STT, TTS), so ~300 talking calls fill it. Symptoms: `Too many open files (os error 24)` on STT
  connects (31 `workflow.load_failed`), 18 `media.no_connection`, 17 `tts.open_retry`. tokio-tungstenite also reads the
  CA certificates from disk on every TLS handshake, which failed the same way.
- **ARI refused under the burst:** `connection closed before message completed` on 1,015 originates, 185 externalMedia,
  10 channel sweeps. Asterisk's `http.conf` sets no `sessionlimit`, so its default of 100 concurrent HTTP sessions applies;
  likely the cause, not proven. The ARI WebSocket stayed up (0 reconnects, event queue 0).
- Peaks (1-min): in flight **957**, talking **306**, setting up 41, media ports 307, tokio tasks 2,975, threads 44, DB pool 9.
- Outcomes: 2,874 dials accepted (SERVER-225 1,457, G2M-IND-V7 1,417) + 1,021 refused. **1,023 connected** (`call.summary`):
  776 user hang-up, **197 qualified**, 50 idle / max duration; average 29.2 s. Not connected: 970 no-answer (19), 704 no
  cause (lost in the overload), 119 rejected (21), 8 cause 38, 4 busy, 2 cause 1. **About 223 answered calls never reached
  the agent** (1,306 `outbound.answered`, 1,083 `call.bridged`): the caller heard silence.
- **CPU: 425.6 CPU-s for 29,871 talk-s = 0.0142 core per talking call** (Dec 1: 0.0142). Peak 1.87 cores (5.8% of the box).
  RSS 13 MB → **1.37 GB** peak → 971 MB after.
- **Network** per talking call: 45 kB/s received, 108 kB/s sent (1.35 GB in, 3.22 GB out).
- **Media:** caller frames dropped **0**, agent frames dropped **0**, late 70,366 (heard). Caller audio: 839 ok, 95 `stopped`,
  65 `gaps`, 20 `late_start`, 4 `none`. 99 `media.dead` (84 in 13:37, the overload), 317 "failed to delete bridge".
- **Latency** (`turn.agent` logs): LLM first token p50 579 / p95 1,175 ms; TTS first audio 503 / 1,081 ms. Histograms (approx.):
  STT endpoint 95 / 177 ms, TTS synthesis 175 / 210 ms. Caller wait: median of per-call p50 1,057 ms, p95 of per-call p95 1,846 ms.
- Errors: LLM 0 failed turns (3 attempts recovered), 2 `tts.error`, 1 `tts_open` agent error. 0 Redis errors, 0 DB pool
  timeouts, 0 setup timeouts. Prompt: 42 `tool.unknown`, 10 `tts.clip_missing`.
- **Asterisk 192.168.26.249** (4 cores, 7.9 GB; SigNoz host metrics):
  - CPU busy 2.2 cores before → **3.13 of 4** at 13:35 → 2.1 after. Load average (1 min) **9.9** at the peak (2–3 before).
  - **2 of the 4 cores were never available:** two `sngrep 9389296042` processes (root, running since Nov 26) at 100% each.
  - Network 14.0 MB/s received / 8.6 MB/s sent at the peak (112 / 69 Mbit/s); 0 drops, 0 errors. TCP established 17 → 347.
  - Memory used 0.84 GB → 1.94 GB, **not released** after the calls (1.96 GB, 266 MB in swap). Asterisk process after the
    run: 327 MB RSS, **1,566 threads**, open-files limit 65,535.
- **What it does not show:** anything above 306 talking (the engine's fd limit, not CPU, stopped it), or Asterisk's own CPU
  headroom (half the box went to `sngrep`). Before the next run: `LimitNOFILE=65535` under systemd (also survives an SSH drop),
  kill the `sngrep` processes, `sessionlimit` in Asterisk's `http.conf`, and ramp the dial rate instead of starting at 80/s.

**Dec 6, 2026 — campaign 58 resumed, ~360 talking, first CPU profile in production**

- Build `05dcf0c` with frame pointers and line tables (`RUSTFLAGS="-C force-frame-pointers=yes"`,
  `CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`), run as the `vaani` systemd service (`LimitNOFILE=65535`). Box 192.168.26.88.
  Since Dec 2: the two `sngrep` processes were killed and Asterisk was restarted (Dec 4, a forced kill: it hung in shutdown) with
  `sessionlimit=1000` in `http.conf`.
- Dials (IST): 12:30 1,012, **12:31 1,883 (~31/s)**, 12:32 1,796, none from 12:33. The logs show no breaker pause, so it was
  stopped by hand or ran out of contacts (not checked). In flight peaked at **1,000**.
- Outcomes (4,691 dials): **2,043 answered (43.5%)**, 2,308 no-answer (19), 302 rejected (21), 26 failed (38), 2 cause 16, 2 cause 1,
  8 busy. `call.summary`: 1,531 user hang-up, **376 qualified**, 136 idle / max duration; average call 22.4 s.
- **The Dec 2 failures are gone:** 0 ARI request failures, 0 setup timeouts, 2 setup rejects, 1 `media.dead`. Open files peaked at
  1,238 of 65,535.
- **CPU: 441.8 CPU-s (12:29–12:38) for 45,832 talk-s = 0.0096 core per talking call**; the peak minute was 3.09 cores at 359
  talking = **0.0086**. Dec 1 and Dec 2 (0.0142) ran with ARI errors and an exhausted fd table; this is the first clean figure at
  this load.
- **Memory:** RSS 14 MB idle → **1.40 GB** peak (≈ 3.9 MB per talking call) → **997 MB after, with 0 calls** (not given back).
  From SigNoz, the engine's own metrics:

  | | Before | Peak | After (0 calls) |
  |---|---|---|---|
  | RSS | 13.5–14.2 MB | **1,396.9 MB** | **997 MB, flat for ~72 h** |
  | Recording buffers (`vaani_recording_bytes`) | 0 | 262.9 MB | 0 |
  | Tokio tasks | 18 | 3,811 | 94 |
  | Threads | 37 | 113 | 37 |
  | Open files | 30 | 1,238 | 106 |

  Tasks and threads came back, so this is freed memory glibc malloc keeps, not a leak (see "Allocator retest (Dec 10)" below).
  The +76 tasks and files after are most likely idle DB pool connections (pool max 80); not confirmed.
- **Network** per talking call: 42.1 kB/s received, 99.7 kB/s sent (1.93 GB in, 4.57 GB out).
- **Media:** caller frames dropped **0**, agent frames dropped 0, heard late 141,248. STT audio sent 26,524 s (58% of the talk time).
- **Latency** (histograms, approx.): STT endpoint p50 99 / p95 192 ms; **LLM first token 794 / 1,583 ms**; TTS first audio
  777 / 1,553 ms; caller wait 1,396 / 2,896 ms. The LLM is about 2× slower than Nov 17 (288 / 905) and slower than Dec 2's
  logs (579 / 1,175). The engine was at 9.7% CPU, so this is most likely the LLM provider under load; not proven.
- Interruptions: 873 pauses, 522 confirmed (60%). LLM fallbacks 0, agent errors 0, Redis errors 0, DB pool timeouts 0.
  Prompt: 62 `tool.unknown` (`move_to_main_agenda` / `move_to_next_question` called after the node had already moved),
  15 `tts.clip_missing`.
- **Asterisk 192.168.26.249:** CPU busy 0.2 cores idle → **1.77 of 4** at the peak (Dec 2: 3.13, with `sngrep` taking 2).
  ≈ 0.0044 core per talking call above idle. Memory used 0.77 → 1.11 GB → 0.94 GB after. Data server 26.130: 1.29 of 8 cores.
- **Capacity at 75% CPU** (from these per-call figures): Asterisk ≈ **680** talking calls, the engine ≈ 2,800. **Asterisk is the
  limit**, about 4× before the engine.
- **perf profile** (`perf record` 60 s at ~350 talking; 15,389 samples; `perf stat` 30 s: 3.05 CPUs, 15.6K context switches/s,
  10.4K page faults/s). Share of the engine's CPU:

  | Share | Where | Note |
  |---|---|---|
  | **25%** | earshot VAD (`VoteDetector::detect`), every 256-sample hop of caller audio, all calls, all states | Stateful (RNN, sample ring, context frames): skipping silent hops changes its onset |
  | **~14%** | STT send (`stt.rs` `run`): per 20 ms frame a `serde_json::Value`, base64, a WebSocket message, a TLS record and a `writev` | Two frames per message would halve it |
  | 8.6% | AudioSocket `send` to Asterisk, one per frame (~17.7K/s) | Invariant #11: one write per frame |
  | ~9% | tokio scheduling, parking, timers | |
  | 2.8% | SHA-256 of the recording for the MinIO upload signature (`Storage::request` from `finish_run`) | An unsigned payload would remove it |
  | 1.8% | page faults (memory churn) | |
  | < 3% | logging, OTLP export, `serde_json` elsewhere | |

  The raw files (`vaani.perf.data`, `.folded`, `.svg`) are kept outside the repo.
- **What it does not show:** a sustained run (3 minutes of dialing), behaviour above 359 talking, or Asterisk's limit measured
  rather than projected.

**Dec 10, 2026 — campaign 61, `neon` build, 174 talking at the peak, profile compared with Dec 6**

- Build `3523dfc` (`neon`: earshot 2.0, STT 60 ms batching, unsigned MinIO payload, pinned timers) with frame pointers and line
  tables as on Dec 6, restarted 18:24:29 IST, the `vaani` service on 192.168.26.88. A small, short run: dialing ~18:26–18:29 IST.
- **1,010 dials, 301 calls completed**, 7,230 talk-s (average 24.0 s). Talking calls peaked at **174** (1-minute average 89).
- **CPU: 62.1 CPU-s (12:56–13:01 UTC) for 7,230 talk-s = 0.0086 core per talking call** (Dec 6: 0.0096, −10%). At half Dec 6's
  load and with a different answer rate, so a rough comparison.
- **Memory:** RSS 14 MB after the restart → **493 MB** peak (≈ 2.8 MB per talking call; Dec 6 ≈ 3.9) → **276 MB after, with 0
  calls**, flat. glibc kept 56% of the peak, as on Dec 6. The first of two campaigns run without a restart, to see whether that
  memory is reused or keeps growing.
- **perf stat** (30 s from 18:27:25 IST, near the peak): 0.995 CPUs; per CPU-second 7.6K context switches (Dec 6: 5.1K) and 6.3K
  page faults (Dec 6: 3.4K). More faults are expected from a fresh process growing to 493 MB in a minute.
- **perf profile** (`perf record` 60 s from 18:27:56 IST, ~30 talking, the campaign's tail; 1,443 samples). Per talking call, using
  the samples' CPU and the talking calls in each window (Dec 6: ~350):

  | Where | Dec 6 (core per call) | Dec 10 | |
  |---|---|---|---|
  | earshot VAD | 0.00196 | 0.00075 | **−62%**: earshot 2.0 runs its AVX-512 predictor (Dec 6's top function was the scalar `DefaultPredictor::predict`, 11.7%) |
  | STT send and receive | 0.00101 | 0.00078 | −23%; at ~30 calls, connection set-up weighs more |
  | SHA-256 for the MinIO upload | 3.2% of CPU | 0.1% | **gone** (unsigned payload) |
  | AudioSocket to Asterisk | 0.00052 | 0.00058 | unchanged, as expected (one write per frame) |
  | tokio scheduling, parking, timers | 0.00130 | 0.00300 | higher at low load: workers park and wake more per unit of work |
  | All | 0.0074 | 0.0082 | |

  The raw files are kept outside the repo (`profile - 10 dec`).
- **What it does not show:** the per-call figures at 300+ talking (the profile ran at ~30), STT batching's full effect, or whether
  glibc's retained memory is reused by the next campaign.

**Dec 11, 2026 — campaign 58 resumed, `neon`, 347 talking, no restart since Dec 10, profile compared with Dec 6 and Dec 10**

- The same process as Dec 10 (PID 3354834, `3523dfc` with frame pointers), not restarted: the second campaign of the glibc
  memory check. Dialing 12:33–12:37 IST (07:03–07:07 UTC): 1,939 dials in the peak minute (~32/s), in flight capped at **1,000**.
  The breaker paused the campaign twice in its first minute (07:03:49, 07:04:14 UTC: "5 of 5 calls failed", the first calls
  rejected with cause 21), about a minute lost.
- Outcomes (4,171 dials): **1,699 answered (40.7%)**, no-answer (19) 2,153, rejected (21) 269, cause 34 25, failed (38) 14, busy
  (17) 8, cause 1 3. `call.summary`: 1,291 user hang-up, **277 qualified**, 131 idle / max duration; average call 23.2 s.
- **CPU: 301.5 CPU-s (06:55–07:14 UTC) for 39,342 talk-s = 0.0077 core per talking call** (Dec 6: 0.0096, −20%). Peak minute
  2.31 cores at ~320 talking (1-minute average; peak 347) = 0.0072 (Dec 6: 0.0086).
- **Memory, the glibc question answered:** RSS 276 MB (flat since Dec 10) → **1.38 GB** peak (Dec 6, a fresh process at 359
  talking: 1.40 GB) → **893 MB after** (Dec 6: 997 MB). The retained memory is reused, not added to: no leak, and no change
  needed on a 62 GB box. ≈ 3.9 MB per talking call, of which the recording buffers ≈ 0.7 MB (249 MB at the peak).
- Peak tokio tasks 3,640, threads **51** (Dec 6: 113), open files 1,136; all back to idle (tasks 32, threads 37, files 44).
- **Health:** agent audio dropped 0 (queue), AudioSocket send errors 0, setup timeouts 0, rejects 0, DB pool timeouts 0, LLM
  retries and fallbacks 0, `media.dead` 2. Caller frames dropped **151** (Dec 6: 0), heard late 197,100. **STT frames dropped
  261**, nearly all in 4 calls (117, 68, 65…): the send to Sarvam stalled > 2.5 s (the 128-frame queue filled) without the socket
  closing; nothing logs it, only `vaani_agent_errors_total{stage="stt"}` counts it.
- **STT audio sent 28,125 s = 71% of the talk time** (Dec 6: 58%); Sarvam bills by audio sent. Cause not proven. Both runs
  had `STT_SPEECH_ONLY=1` and **`VAD_THRESHOLD=0.65`** (`.env` unchanged since Nov 28, nothing set in systemd), so the
  threshold did not change; the VAD model did (earshot 1.2 → 2.0), and the gate opens on its speech verdict. Per talk-minute,
  pauses rose 24%, false interruptions 40%, confirmed 14%: consistent with 2.0 firing more at the same threshold, on different
  contacts of the same campaign. To be calibrated offline (`crates/agent/src/vadcal.rs`) before changing the threshold.
- **Latency** (histograms, approx., p50 / p95): LLM first token **957 / 1,903 ms** (Dec 6: 794 / 1,583); TTS first audio 546 /
  1,238 (777 / 1,553); caller wait 1,317 / 2,749 (1,396 / 2,896); STT endpoint 121 / 244 (99 / 192). Pacer drift p99 0.5 ms.
- **Interruptions:** 916 pauses, 505 confirmed (55%), **360 false**. A false one's pause: median 2.3 s (no transcript), 0.97 s
  (backchannel), **p95 10 s**: 96 pauses ≥ 3 s, i.e. dead air, as resuming needs 1.2 s of quiet and a noisy line only resumes
  at the 10 s cap (`FALSE_INTERRUPTION_MAX_PAUSE`). Held speech: 476 held, **159 delivered as the caller's turn**, 175 dropped.
  Prompt: 41 `tool.unknown`, 2 `tts.clip_missing`.
- **Asterisk 192.168.26.249:** CPU busy 0.18 cores idle → **1.45 of 4** at ~320 talking (Dec 6: 1.77) ≈ **0.0040 core per
  talking call** above idle; memory 0.96 → 1.16 → 1.0 GB; network 159 Mbit/s in, 118 Mbit/s out at the peak. Data server 26.130:
  0.15 → 1.17 of 8 cores.
- **Capacity at 75% CPU:** Asterisk ≈ **700** talking calls, the engine ≈ 3,100. **Asterisk is still the limit**, about 4×.
- **perf stat** (30 s from 12:35:40 IST, 07:05:40 UTC): 2.24 CPUs; per CPU-second 6.3K context switches (Dec 6: 5.1K), 4.8K
  page faults (Dec 6: 3.4K).
- **perf profile** (`perf record` 60 s from 07:06:07 UTC, ~300 talking; 11,969 samples). Per talking call, in thousandths of a
  core (Dec 6 at ~350 talking, Dec 10 at ~30):

  | Where | Dec 6 | Dec 10 | Dec 11 | |
  |---|---|---|---|---|
  | earshot VAD | 1.96 | 0.75 | **0.63** | **−68%** (AVX-512 predictor) |
  | STT send and receive | 1.01 | 0.78 | 0.85 | −16% |
  | SHA-256 for the MinIO upload | 0.24 | ~0 | ~0 | gone |
  | AudioSocket frames | 0.52 | 0.58 | 0.58 | unchanged |
  | agent handler (rest) | 0.58 | 0.67 | 0.72 | |
  | campaign / ARI | 0.34 | 0.29 | 0.37 | |
  | tokio parking, scheduling, timers | 1.30 | 3.00 | 1.61 | +24% |
  | kernel and libc not attributed (mostly socket sends) | 1.18 | 1.81 | 1.67 | +41% |
  | **All** | **7.40** | 8.20 | **6.72** | −9% |

  The kernel's share rose from 32% to 44%: `sendto` 15% (Dec 6: 8.9%), mostly the AudioSocket frames (50 per second per call)
  through the VM's NIC driver (`vmxnet3_xmit_frame` 8%), and `futex` 7.9% (Dec 6: 6.2%), tokio's 32 workers parking and waking.
  The raw files are kept outside the repo (`profile - 11 dec`).
- **Next, from this run:** shorten the noisy dead air, but not with a flat cap: 130 of 505 confirmed barge-ins (26%) were
  paused ≥ 3 s, because the transcript only comes once the caller stops (p50 1.5 s, p90 4.9 s, p95 6.5 s); log when Sarvam's
  START_SPEECH comes during a pause first. Calibrate the VAD threshold for earshot 2.0; the held-speech and cut-clip fixes;
  log STT stalls (`neon` is merged into `main`). Engine CPU no longer decides capacity; if wanted, try
  `TOKIO_WORKER_THREADS=16` against `perf stat` (8 would cap the async work near 1,000 talking calls).
- **What it does not show:** where the extra STT seconds come from, why the per-call `sendto` cost rose, or Asterisk's limit
  measured rather than projected.


## Direct SIP calls (`TELEPHONY=sip`), Dec 19, development sandbox, not production

What the SIP path costs per call: SIP dialog + RTP in, G.711 decode and 8→16 kHz, the 20 ms writer with 16→8 kHz and
encode, RTP out. `bench_sip_calls` (`src/sip/bench.rs`) places N calls through the placer's own pieces (endpoint,
INVITE, answer parse, `media::spawn`) against SIPp peers on loopback (`rnd/direct-sip/sipp/uas_pcmu.xml`: 183 + 200
with SDP, then real speech streamed until the BYE), 20 calls/s, with the agent replaced by an echo of the newest caller
frame each tick. Process CPU and RSS over a 30 s window after a 10 s settle. The box: 4 cores, 15 GB, and the SIPp peers
(one per 90 calls) on the same cores.

`BENCH_CALLS=1000 cargo test --release bench_sip_calls -- --ignored --nocapture`

| Calls | Cores | Core per call | RSS | Caller frames dropped | Ticks late > 5 ms | RTP dropped (pt / malformed) |
|---:|---:|---:|---:|---:|---:|---:|
| 200 | 0.18 | 0.00092 | 39 MB | 0 | 0 of 300k | 0 / 0 |
| 500 | 0.53 | 0.00105 | 78 MB | 0 | 0 of 751k | 0 / 0 |
| 1,000 | 0.90 | **0.00090** | 139 MB | 0 | 151 of 1.5M (0.01%) | 0 / 0 |

- Pass mark was ≤ 0.002 core per call at 1,000 with no dropped frames: met. The late ticks at 1,000 are the shared box
  (twelve SIPp processes streaming 1,000 calls beside the engine), as in the R&D's run (125 at 1,000 on the same box).
- For scale: the whole engine costs 0.0077 core per talking call over ARI (Dec 11) and Asterisk 0.0040 on its own box;
  the SIP path in-process is ~0.001, about a quarter of Asterisk's, with no second machine. Half the R&D spike's RSS
  (139 vs 248 MB at 1,000): fixed 640-byte frames and one UDP socket per call, no RustRTC.
- Own RTP module vs RustRTC (plan Task 12 step 2): not needed. RustRTC was never used: the media plane was written as
  our own small RTP module from the start (plan Task 6 ruling), so there is no per-frame `Bytes` to profile.
- Not yet measured: the audio check (20 Dec 11 recordings through the SIP path vs through Asterisk, real STT,
  transcripts side by side). It needs the recordings, Sarvam keys and the Asterisk box; it is on the real-calls checklist.

### Rerun on the production engine box, Dec 22

The same `bench_sip_calls` on 192.168.26.88 (32 cores, 62 GB, Debian 12), as user `claude` beside the production
engine (idle then: load average 0.2). SIPp is Debian's `sip-tester` 3.6.1, which has no `-min_rtp_port`/`-max_rtp_port`
(SIPp 3.7+). Unwrapped, every SIPp exits at start and every call fails while the bench still prints `ok`. A wrapper
script mapped `-min_rtp_port X` to `-mp X` and dropped `-max_rtp_port`. Built from `sip-test-call` (`eef21dc`).

| Calls | Worker threads | Up | Failed | Cores | Core per call | RSS | Caller frames dropped | RTP dropped (pt / malformed) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 32 (default) | 100 | 0 | 0.51 | 0.0051 | 26 MB | 0 | 0 / 0 |
| 500 | 32 (default) | 500 | 0 | 2.43 | 0.0049 | 84 MB | 0 | 0 / 0 |
| 1,000 | 32 (default) | 1,000 | 0 | 6.90 | 0.0069 | 142 MB | 0 | 0 / 0 |
| 1,000 | 8 | 1,000 | 0 | 3.04 | 0.0030 | 135 MB | 0 | 0 / 0 |
| 1,000 | **4** | 1,000 | 0 | **2.06** | **0.0021** | 134 MB | 0 | 0 / 0 |

- Every call came up and stayed up; no caller frame or RTP packet was dropped.
- **The CPU follows the runtime's worker count, not the work.** The same 1,000 calls cost 2.06 cores on 4 workers and
  6.90 on 32 (`TOKIO_WORKER_THREADS`; the test runtime defaults to one per core). The extra is threads waking and
  stealing work, not media. With 4 workers it is 0.0021, near the sandbox's 0.0009 on its 4 cores and at the pass mark.
- The production binary (`#[tokio::main]`) also starts one worker per core, 32 on .88, so it likely pays the same
  overhead. Measure with `loadgen` and `TOKIO_WORKER_THREADS` before changing it: the real agent needs far more CPU
  per call than this echo.
- **Late ticks can't be read from this bench:** it printed −64, −132, −140 and −298. It reads the `le="5"` bucket and
  the count from two separate `/metrics` renders, and about 50,000 ticks a second pass between them at 1,000 calls, so
  the difference is noise of a few hundred. Reading both from one render fixes it. The true count is within that noise
  of zero, out of 1.5 M ticks.
- SIPp's own CPU (up to 12 processes on the same box) is not in these numbers.
- Since fixed in the bench (`sip` branch): SIPp below 3.7 gets `-mp` (no wrapper needed), a SIPp that exits at start or
  any failed call fails the bench, and the late-tick count reads the bucket and the count from one render (100 calls in
  the sandbox: `late_ticks_over_5ms=0 of 150200`).
- **Worker threads, what to do:** `TOKIO_WORKER_THREADS` already works for the engine (tokio reads it; no code). Don't
  hard-cap it in `main`: the right number depends on the box and on the real agent's load (STT/TTS WebSockets, LLM
  streams, VAD), which this echo bench doesn't have. Run `loadgen` (`docs/performance/LOADTEST.md`) on .88 at the target call count
  with 32, 16 and 8 workers; if a smaller count holds the same calls with no late ticks and lower CPU, set it in the
  service's environment. Not measured yet.
- **First real test call** (org 7 / workflow 27, caller ID 7317185739 → server225, 17:55:12 IST, Call-ID
  `vaani-sip-34310930b5ea6`): server225 sent `100 Trying`, then `603 Declined` 0.2 s later. Our INVITE matched
  `src/sip/fixtures/`, so the decline is server225's own dialplan: check on .225 which context the call from
  192.168.26.88 lands in and what it does with that caller ID and number (`asterisk -rvvv`, `sip set debug ip
  192.168.26.88`, the `[from-...]` context for the peer).

### Bench rerun and first connected call, Dec 23

**Bench, latest `sip` (`8d6a088`), Debian's SIPp 3.6.1 with no wrapper** (the bench now passes `-mp` itself). Late
ticks now come from one render, so these are the first readable ones:

| Calls | Worker threads | Up | Failed | Cores | Core per call | RSS | Ticks late > 5 ms | Caller frames / RTP dropped |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 32 | 100 | 0 | 0.51 | 0.0051 | 25 MB | 0 of 150,200 | 0 / 0 |
| 500 | 32 | 500 | 0 | 2.59 | 0.0052 | 81 MB | 0 of 751,000 | 0 / 0 |
| 1,000 | 32 | 1,000 | 0 | 6.99 | 0.0070 | 141 MB | **0 of 1,501,888** | 0 / 0 |
| 1,000 | 8 | 1,000 | 0 | 3.08 | 0.0031 | 134 MB | **0 of 1,501,823** | 0 / 0 |

- Not one 20 ms tick was more than 5 ms late at 1,000 calls, on 32 or 8 workers. CPU repeats Dec 22 within 3%.

**First connected call over direct SIP** (16:46:47 IST, run 37915, Call-ID `vaani-sip-ce134331c5be8`): engine on .88,
`TELEPHONY=sip`, `CAMPAIGNS_ENABLED=0`, `OUTBOUND_TEST_CALL` to a tester's mobile as org 7 / workflow 27; the release
binary was built Dec 22 from `sip-test-call` (`eef21dc`). The peers file listed only voice_agent_230, so a wrong route
could not dial anything.

- **Caller ID first.** The engine keeps one caller ID per workflow (`workflow_cli` in `dograh/outbound.rs`); with
  several numbers mapped to one workflow the last one stored wins. Org 7 had all four of its numbers on workflow 27, so
  it always picked 7317185739 (server225, which declines .88 with 603). After 7317185738/39 were moved to workflow 56,
  workflow 27 dials as 7313744525, in voice_agent_230's range.
- **SIP:** `100 Trying` in 3 ms, `183` with SDP after 1.1 s (98 early-media frames discarded), answered after 8 s.
  The agent's BYE got `200 OK`. So .230 already accepts INVITEs from .88; no allow-list change was needed there.
- **Media:** PCMU, 2,956 RTP packets in, 0 gaps, 0 dropped (payload type, malformed or wrong source). The tester
  heard clear audio both ways and the recording (1.9 MB, in MinIO) is clear.
- **The agent:** 59 s, 5 caller turns and 5 replies, all four answers transcribed correctly and extracted
  (`name`, `voter_primary_issue`, `preferred_party`), ended by the workflow's End Call node. Barge-in: 1 confirmed
  (reply cut), 3 false interruptions resumed. Caller wait (end of speech to the agent's first audio) 0.67–1.59 s,
  1.15 s on average; LLM first token 1.49 s and 0.98 s in the two turns that logged it. No WARN or ERROR in the log.
- **Dograh:** run completed, `user_qualified`, 33 events, recording uploaded. `run.usage_cycle_missing` for org 7: the
  org has no current usage cycle in Dograh, so its usage wasn't updated (org setup, not the call).
- **Not measured:** the call's CPU and memory. The test engine's metrics (`:9093`) aren't scraped and SigNoz has no
  process metrics for `vaani-sip-test`; one call is also below what a process-wide counter can resolve. Per-call cost
  needs a load test through a peer (the bench above covers the SIP media path; `loadgen` covers the agent).

### More real calls, Dec 23: hangups, unanswered calls, the barge-in floor

Same setup (one call each, the tester's mobile, peers file with voice_agent_230 only); runs 37918–37921 add
`VAD_MIN_DBFS=-45`. Every call ended with the right SIP exchange and no stuck dialog or port.

| Run | IST | Case | What .230 sent | Engine | Dograh |
|---|---|---|---|---|---|
| 37916 | 18:04 | Rejected while ringing | 183, then 480 after 23 s | ACK | no-answer (cause 19) |
| 37917 | 18:13 | Answered; caller hung up mid-reply | 200 after 5.7 s, then BYE after 45 s | 200 to the BYE, reply cut | `user_hangup`, recording 1.5 MB |
| 37918 | 18:20 | Answered; barge-in floor test | 200, 58 s; agent's BYE got 200 | 2/2 interruptions, 0 false stops | `user_qualified` |
| 37919 | 21:59 | Busy (on another call) | 183 after 7.8 s, then nothing | CANCEL at 30 s; 200 + 487, ACK | no-answer (`ring_timeout`) |
| 37920 | 22:00 | Busy, again | 183 after 1.1 s, then nothing | CANCEL at 30 s; 200 + 487, ACK | no-answer (`ring_timeout`) |
| 37921 | 22:04 | Switched off (airplane mode) | 183 (`P-Early-Media: sendonly`), then 480 after 15 s | ACK | no-answer (cause 19) |

- **The network can't tell the unconnected cases apart.** Both 480s (rejected, switched off) carry
  `Reason: Q.850;cause=31;text="Normal, unspecified"`, and a busy phone (call waiting on) only rings. No 486, 603 or
  404 came back. So every unconnected call is no-answer, which campaigns retry. Telling them apart (Q.850 20
  unreachable, 21 rejected, 17 busy, 1 invalid number) needs .230's carrier cause passed through unchanged, or reading
  the network's announcement in the early media (discarded today). Left for later; the provider is another team.
- **Hangups:** the caller's BYE (37917) ended the call at once: summary logged within 1 ms, Dograh run with its
  recording 0.9 s later. The agent's BYE (37915, 37918) got 200.
- **Sparse RTP:** 37917 and 37918 got 86 and 631 packets in 45 and 58 s: the far end sent audio only while the caller
  spoke (37915 got a steady 50/s). The engine fills missing ticks with silence for the STT and VAD, so turns,
  barge-in and the recording were unaffected. The tester heard every word; Sarvam turned one "बीजेपी" into "हाँ।"
  (37918; it is in the recording, so an STT miss, not lost audio).
- **Barge-in floor:** run 37915 (no floor) had 3 false stops, two from sound at −52 dBFS. Run 37918 at −45 had none
  while the tester made background noise, and caught both real interruptions (−22.4, −25.8). Production has
  `VAD_MIN_DBFS=-45` since 18:29 IST Dec 23 (`tools/vadlab/RESULTS.md`, "Real calls · Dec 23").
- Not SIP: the workflow 27 LLM called the previous node's `move_to_main_agenda` after the transition (37917, 37918;
  ignored with a WARN), and a bare "हाँ" said as acknowledgement is taken as the answer.

### One call's CPU: direct SIP vs the Asterisk path, Dec 23

The SIP test engine's own CPU (`utime + stime` from `/proc/<pid>/stat`, sampled every second; 32 tokio workers, the
default, as production had on Dec 17), first idle for 59 s, then through one full call: run 37922, 23:28–23:30 IST, answered
at 23:28:35, agent's BYE at 23:30:02 (87.8 s), 10 caller turns, 5 barge-ins (1 false), `user_qualified`, recording 2.8 MB.
Compared with the single test calls on the production engine over ARI on Dec 17 (SigNoz `process_cpu_seconds_total`,
1-minute rate, also 32 workers, `vaani_calls_active` 1 and nothing else running).

| | Direct SIP, run 37922 | ARI, run 37828 | ARI, run 37829 |
|---|---:|---:|---:|
| Call length | 87.8 s | 56 s | 84 s |
| Engine CPU during the call | 1.82 CPU-s | 1.12 CPU-s (2 min) | 1.67 CPU-s (3 min) |
| Engine idle, subtracted | 0.0003 core | 0.0006 core | 0.0006 core |
| **Engine core per call** | **0.0204** | **0.0187** | **0.0186** |
| Asterisk (26.249) | not in the path | not measurable for one call | not measurable for one call |

- Ringing (23 s) cost 0.01 CPU-s; the engine's RSS went 14.3 → 25.0 MB during the call and 21.2 MB after the BYE.
- **The SIP engine spends about 0.002 core more per call**: the RTP, G.711 and 8↔16 kHz work Asterisk did, in line with
  the bench (0.0009–0.0031). Asterisk spends 0.0040 per talking call on its own box at scale (Dec 11), so direct SIP
  costs less in total, on one box instead of two.
- **One call is not the per-call cost at scale:** the 20 ms ticks, worker wake-ups and connection overheads are shared
  across calls, so 300 talking cost 0.0077 per call on Dec 11, not 0.019. Size capacity from campaign figures.
- Indicative only: one SIP call against two ARI calls of different length and content, and 1-minute buckets on the ARI
  side (their idle share is subtracted). The comparison at scale is still `loadgen` over SIP (not built) or a SIP campaign.

## Load ladder on .88, Dec 24: 300 → 3,500 calls, 8 and 16 workers (OPTIMIZATION_RND phase 0)

**Setup.** `neon` `a347e33`, release build with frame pointers and line tables (`RUSTFLAGS="-C force-frame-pointers=yes"`,
`CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`), as a second process on the production engine box 192.168.26.88 (32 vCPU
Xeon Gold 6240R, production idle throughout: `vaani_calls_active` 0, checked before each level). `loadgen` (same build)
on **192.168.26.82** (8 vCPU, same CPU model, 0.43 ms away on the same segment), so the generator no longer shares .88's
CPU: fake Asterisk over AudioSocket, mock Sarvam STT/TTS, mock LLM (200 ms to first token), mock MinIO (50 ms); calls
60 s ± 20%, the caller "speaks" every 8 s ± 30%. The engine's Postgres was the throwaway `vaani-loadtest-pg` on .88;
`loadgen` reached it through an SSH tunnel limited to that port. Engine settings: `LOG_LEVEL=warn`, OTLP off,
`LOAD_SHED_CPU_PERCENT=0`, and **`NO_CALLER_AUDIO_SECONDS=0`**: the new dead-air rule (`fc9c316`) otherwise ends every
loadgen call at ~15 s, because the fake caller's line is digital silence between utterances (a first 50-call check had
224 of 224 calls ended by the engine). **The STT speech gate was off** (`STT_SPEECH_ONLY` unset, the code's default;
production has it on): every caller frame went to the mock STT, so the STT client's share below is the worst case, about
a third above production's, where Sarvam was sent ~65% of call audio ("Per-run detail" under Results). The VM exposes no hardware counters (`cycles`, `instructions` "not supported"),
so profiles are `cpu-clock` samples at 299 Hz per thread with frame-pointer stacks; `perf_event_paranoid` was 1 for the
test.

**Measured at each level, in the held load:** engine CPU and context switches from `perf stat -p` (30 s on 8 workers, 20 s
on 16), late 20 ms ticks (`vaani_pacer_drift_ms` > 13 ms) and dropped frames (`vaani_media_queue_dropped_total`) from
the engine's metrics, a `perf record -g` profile (60 s / 30 s), RSS, threads and open files, and loadgen's own view
(setup time, agent audio per frame, gaps over 60 ms).

### 8 workers (production's setting), ramp 50/s

| Calls | Engine cores | Core per call | Context switches/s | Late ticks | Dropped frames | Setup p50 / p95 | Agent audio | RSS | .82 (loadgen) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 300 | 1.89 | 0.0063 | 8,188 | 0 | 0 | 6 / 9 ms | 1.00 | 0.6 GB | 1.2 cores |
| 500 | 2.45 | 0.0049 | 9,973 | 0 | 0 | 7 / 10 ms | 1.00 | 1.0 GB | 1.5 |
| 1,000 | 3.42 | 0.0034 | 14,090 | 0 | 0 | 7 / 10 ms | 1.00 | 1.8 GB | 1.9 |
| 1,500 | 4.58 | 0.0031 | 12,463 | 0 | 0 | 8 / 13 ms | 1.00 | 2.2 GB | 2.2 |
| **2,000** | **5.82** | **0.0029** | 13,797 | **0** | **0** | 9 / 18 ms | **1.00** | 3.0 GB | 2.6 |
| 2,500 | 6.78 | 0.0027 | 14,119 | 0.52% | 259 | 16 / 62 ms | 0.99 (1,151 gaps) | 4.2 GB | 2.9 |
| 3,000 | 7.02 | (0.0023) | 13,086 | **12.2%** | **42,171** | 31 / 84 ms | **0.74–0.80** while held | 5.2 GB | 2.9 |

- **2,000 calls is the highest clean level on 8 workers.** At 3,000 the 8 workers are flat out (7.02 cores), late ticks
  reach 12% and the agent's audio leaves at three-quarters of real time; the box is ~20% busy.
- **Core per call falls 2.2× from 300 to 2,000 calls**, and in every part of the profile alike, including the VAD, which
  does fixed work per frame (0.66 → 0.26 thousandths of a core per call). Dense calls keep workers awake and caches warm;
  not proven (no hardware counters). Context switches per call: 27/s at 300, 6.9/s at 2,000.
- RSS ≈ 1.5 MB per call to 2,000; the jump at 3,000 is audio queued behind the overloaded workers.
- Caveat for 2,500 and 3,000: loadgen stops starting calls ~150 s into a level, and the 60 s `perf record` window ran past
  it, so those two profiles mix held load and drain. Their CPU and late-tick figures come from the `perf stat` window,
  which sat inside the held load.

### 16 workers, ramp 100/s

| Calls | Engine cores | Core per call | Context switches/s | Late ticks | Dropped frames | Agent audio | RSS | Threads | .88 box | .82 (loadgen) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **3,000** | 10.46 | 0.0035 | **104,304** | 0.21% | 4 | **1.00** | 5.4 GB | 17 | 38% | 5.1 cores (71%) |
| 3,500 | 11.13 | (0.0032) | 85,045 | **14.7%** | **64,466** | **0.86–0.89** | 6.1 GB | 17 | 41% | 5.5 cores (76%) |

- **16 workers carry 3,000 calls cleanly**, which 8 could not, at ~20% more CPU per call than 8 workers at 2,000, and with
  **8× the context switches** (104,000/s).
- **3,500 fails with spare CPU:** 11.1 cores busy out of 16 workers, all 16 workers within 6.2–6.4% of the samples each
  (no hot thread), box 41%.

### Why 3,500 fails: diagnostic runs (16 workers, 3,500 calls, sampled every 5 s)

`/proc/<pid>/task/*/schedstat` (time the engine's threads were runnable but not running), per-CPU `/proc/stat`,
`/proc/softirqs`, and the engine's late ticks, from the ramp to the end:

| Calls | Late ticks | Engine cores | Waiting for a CPU | Busiest CPU | Its softirq | Steal | Calls ending/s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,211 | 0.02% | 4.85 | 0.16 core | 34% | 7.5% | 0 | 0 |
| 2,213 | 0.02% | 7.54 | 0.25 | 56% | 11.9% | 0 | 0 |
| 3,210 | 0.84% | 10.46 | 0.15 | 64% | 14.5% | 0 | 0 |
| 3,500, 1-minute calls | 10–16% | 10.7–11.5 | 0.11–0.16 | 65–76% | 15–21% | 0 | ~58 |
| 3,500, 3-minute calls, 40–145 s | **9–14%** | 10.7 | 0.12–0.16 | 66–73% | 12–17% | 0 | **0** |
| 3,500, 3-minute calls, 150–211 s | 8–14% (one 19%) | 10.8–11.3 | 0.11–0.15 | 67–73% | 15–24% | 0 | ~45–50 |

- **Not CPU, not the VM:** the threads wait for a CPU ~0.14 core's worth, the same at 700 calls as at 3,500; no CPU is
  saturated; steal 0.
- **Not call start or end:** with 3-minute calls, not one call started or ended for 100 s and 9–14% of ticks were still
  late. Recording, upload and setup are not the cause.
- **A cliff, not a slope:** 0.8% late at 3,210 calls, 10–15% at 3,500, with engine CPU almost flat (10.5 → 10.7 cores).
- **Timers:** 13–16% of the samples carry tokio timer frames (`Handle::reregister`, `TimerEntry` drop,
  `process_at_time`): re-arming each call's 20 ms sleep, 175,000 times a second at 3,500 calls. Firing them in the driver
  is only 2.1% (~0.25 core), so no single timer thread is full. With tokio wake-up and sync at ~15% and 85–104K context
  switches/s, the likeliest cause is contention in tokio's shared timer and wake-up structures as per-call ticks grow;
  not proven.

### Where the CPU goes (profile shares; each sample charged to the frame nearest the leaf that matches a part)

| Part | 8 w · 300 | 8 w · 1,000 | 8 w · 2,000 | 16 w · 3,000 | 16 w · 3,500 |
|---|---:|---:|---:|---:|---:|
| tokio wake-ups and sync | 12.6% | 13.6% | 13.9% | 15.7% | 14.9% |
| kernel: network (send/receive, `vmxnet3`, conntrack) | 12.6% | 13.7% | 13.6% | 12.7% | 13.6% |
| STT client (incl. base64; speech gate off) | 8.8% | 13.2% | 13.8% | 12.4% | 12.8% |
| earshot VAD | 10.5% | 9.1% | 8.9% | 7.9% | 8.1% |
| tokio timers | 4.5% | 6.4% | 7.2% | 7.8% | 7.3% |
| kernel: other | 8.9% | 7.5% | 7.1% | 6.8% | 6.8% |
| AudioSocket media | 4.3% | 5.8% | 6.3% | 5.5% | 5.7% |
| agent logic | 4.2% | 5.3% | 5.7% | 5.0% | 5.1% |
| kernel: wake and park | 10.0% | 6.7% | 5.5% | 10.5% | 8.9% |
| libc, allocation, other | 13.2% | 6.0% | 5.5% | 4.5% | 4.7% |
| kernel: memory | 3.7% | 4.6% | 4.2% | 3.1% | 3.3% |
| WebSocket / TLS / JSON | 3.0% | 3.2% | 3.2% | 3.0% | 3.0% |
| ARI, call setup, DB | 1.2% | 1.5% | 1.9% | 2.3% | 2.6% |
| tokio I/O driver | 1.4% | 1.9% | 1.9% | 1.7% | 1.9% |
| recording / upload, TTS, LLM | 1.1% | 1.4% | 1.3% | 1.2% | 1.3% |
| **Engine core per call** | 0.0063 | 0.0034 | 0.0029 | 0.0035 | (0.0032) |

- At 2,000 calls on 8 workers, in thousandths of a core per call (2.91 in all): kernel network 0.40, tokio wake-ups 0.40,
  STT 0.40, VAD 0.26, tokio timers 0.21, kernel other 0.21, AudioSocket 0.18, agent 0.17, kernel wake and park 0.16,
  other 0.16, kernel memory 0.12, WebSocket/JSON 0.09, the rest 0.15.
- **Runtime overhead** (tokio wake-ups, timers, I/O driver, kernel wake and park) is **28.5%** at 2,000 calls; the
  **kernel** another 24.9%. Over half the engine's CPU is still moving and scheduling small pieces, as in production's
  Dec 11 profile (6.72 thousandths at ~300 talking on 32 workers with real providers, against 6.29 here).
- A first pass that charged a sample to any frame in its stack put the agent's whole per-call loop under "ARI" (17%),
  because the call task is spawned from the ARI code; the table above charges the frame nearest the leaf.

**What these runs do not show:** real Sarvam and LLM traffic over TLS (mocks on the LAN), direct SIP at scale (loadgen
speaks AudioSocket only), and hardware-counter data. Raw files on .88: `~/lt2/` (perf data, metrics snapshots, `diag*.tsv`).

## A4 stage 0, tickbench (Dec 25, .88)

`crates/media/examples/tickbench.rs` (`sip-a4`, built with `--cfg tokio_unstable`): fake calls that only tick every 20 ms
and busy-spin 60 µs per call per tick, no I/O. `default` = two tasks per call on `call::new_ticker()` (today's timer);
`alt` = the same on tokio's per-worker timer (`enable_alt_timer`); `shards` = 4 × workers tasks, one ticker each, stepping
their calls. 30 s per run after a 2 s warm-up, 00:20–00:47 IST, production idle. Late = a tick more than 13 ms after its
slot; CPU and context switches from `/proc`, summed over all threads.

| 16 workers, calls | default: late / cores / ctx sw/s | alt | shards |
|---:|---|---|---|
| 1,000 | 0% / 4.02 / 17,961 | 0% / 3.35 / 1,514 | 0% / 3.07 / 827 |
| 2,000 | 0% / 7.01 / 33,527 | 0% / 6.41 / 2,068 | 0% / 6.05 / 819 |
| 3,000 | 0% / 10.41 / 50,030 | 0% / 9.50 / 976 | 0% / 9.04 / 819 |
| 3,500 | 0% / 12.13 / 60,982 | 0% / 11.01 / 1,470 | 0.001% / 10.54 / 820 |
| 4,000 | 0.006% / 13.86 / 73,382 | 0% / 12.58 / 942 | 0% / 12.04 / 819 |
| **5,000** | **13.6% / 13.90** / 78,694 | **0% / 15.70** / 481 | 6.3% / 15.02 / 800 |
| 6,000 | 42.1% / 13.88 / 76,134 | 16.1% / 15.99 / 206 | 14.3% / 16.00 / 21 |
| 8,000 | 74.5% / 13.78 / 79,347 | 18.8% / 16.00 / 111 | 33.0% / 15.99 / 259 |

- **The cause is confirmed** (the plan's test: a cliff in `default` that `alt` and `shards` don't show at similar CPU).
  With today's timer the runtime cannot use more than ~13.9 of its 16 workers' cores, and goes late once the load needs
  more; the per-worker timer runs clean to 15.7 cores and is late only when the CPU is full.
- Today's timer also costs CPU: 10–30% more cores for the same work than `alt` or `shards` (the most at low load), and
  12× (1,000 calls) to 50× (3,000) the context switches of `alt`.
- 8 workers: every mode is CPU-bound from 3,000 calls (the spin alone needs ~9 cores); clean to 2,000 in all three.
  Over the limit, `default` is much later than the others (70% of ticks against ~18–25% for `alt`), and its cores stop
  at 7.77 of 8.

## A4 Gate 1: the real engine with `TOKIO_ALT_TIMER` (Dec 25, .88 + .82)

The Dec 24 setup ("Load ladder on .88, Dec 24"): `sip-a4` at `d5d2b29` plus stage 1 (Tasks 1–3), loadgen on
192.168.26.82, `NO_CALLER_AUDIO_SECONDS=0`, `LOG_LEVEL=warn`, ramp 100/s on 16 workers and 50/s on 8, 60 s calls. Each
measurement is 60 s inside the held load (after the ramp + 20 s): late ticks and dropped frames from the engine's metrics,
cores from `process_cpu_seconds_total`, context switches summed over `/proc/<pid>/task/*`, loadgen's agent audio every 5 s.
A start check confirmed each setting reached the runtime (`runtime.started alt_timer=false` / `true`, `workers=16`). Runs
interleaved 0/1, 00:54–01:22 IST, production idle. The reader's slow dead-media check (one timer firing per call every
`MEDIA_DEAD_TIMEOUT_SECONDS`/4, for a writer blocked on a frozen peer) was added after these runs, from the branch review.

| Workers · calls | `TOKIO_ALT_TIMER` | Late ticks | Dropped frames | Agent audio | Engine cores | Context switches/s |
|---|---:|---:|---:|---|---:|---:|
| 16 · 3,000 | 0 | 0.46% · 0.41% | 319 · 150 | 0.99–1.00 | 10.49 · 10.51 | 126,878 · 126,181 |
| 16 · 3,000 | **1** | **0.003% · 0.004%** | **0 · 0** | **1.00** | **9.76 · 9.70** | **18,672 · 18,604** |
| 16 · 3,500 | 0 | **5.6% · 12.2%** | 32,884 · 70,231 | 0.88–0.96 | 11.15 · 11.07 | 101,027 · 97,514 |
| 16 · 3,500 | **1** | **0.004% · 0.006%** | **0 · 0** | **1.00** | 11.32 · 11.36 | **16,455 · 17,568** |
| 8 · 2,000 | 0 | 0.013% · 0.006% | 0 · 0 | 1.00 | 5.74 · 5.84 | 12,968 · 14,988 |
| 8 · 2,000 | 1 | 0.018% · 0.024% | 0 · 0 | 1.00 | 5.77 · 5.75 | 7,996 · 8,030 |

- **G1 is met: 3,500 calls run clean on 16 workers with `TOKIO_ALT_TIMER=1`**, in both runs, where the default timer is
  5–12% late, drops 33–70 thousand frames and loses calls (59 "media write failed: broken pipe" in one window: the far end
  gave up on calls the engine fell behind on).
- At 3,000 calls the per-worker timer uses ~7% fewer cores and ~85% fewer context switches.
- On 8 workers at 2,000 calls both timers are clean at the same CPU (the limit there is CPU, as expected); the per-worker
  timer still halves the context switches.
- Inside the windows the only other warnings were 2–6 `media.port_busy` per run (a port from the previous run still
  closing, so the next port was taken).
- Teardown is not measured: loadgen is killed after the window, so the end of each log is full of hung-up calls.

## A4 stage 2: media shards, first checks (Dec 25, .88 + .82)

`sip-a4` with stage 2 (Tasks 4–11), release build with Rust 1.97.0. These are the plan's checks before Gate 2, not Gate 2
itself (the ladder at 2,000–4,000 calls with `MEDIA_SHARDS=0` against `auto` is still to run). Production idle throughout.

**Smoke, the real engine** (`MEDIA_SHARDS=auto` = 32 shards on `TOKIO_WORKER_THREADS=8`, default timer, loadgen
`--concurrent 20 --call-secs 20 --duration 40`): `RESULT: every call was set up and kept its audio.` 47 calls, agent
audio 1.00, 0 gaps over 60 ms, 0 setup failures, 0 frames dropped, 0 warnings or errors, every send within 13 ms
(46,162 of 46,162 under `le="13"`), 0 panics. Shard ticks averaged 0.034 ms (88,295 ticks, 3.0 s in all).

**`bench_sip_calls`, 200 calls on loopback against SIPp** (the R&D's echo per call, `BENCH_CALLS=200`, default workers):

| `BENCH_SHARDS` | Calls failed | Engine cores | Core per call | RSS | Late ticks over 5 ms |
|---:|---:|---:|---:|---:|---:|
| 0 (writer task per call) | 0 | 0.982 | 0.00491 | 40 MB | 0 of 300,400 |
| 8 | 0 | **0.736** | **0.00368** | **30 MB** | 50 of 300,425 (0.017%) |

- Through shards the SIP echo costs **25% less CPU** and 10 MB less memory at 200 calls.
- With shards a "tick" is a call's spacing between two sends, so a shard that wakes over 5 ms late makes all of its calls
  late together: 50 such sends of 300,425. Gate 2's ladder decides whether that grows with load.

## A4 Gate 2: `MEDIA_SHARDS=0` against `auto` (Dec 25, .88 + .82)

`sip-a4` at `7bc5114`, release build with Rust 1.97.0, `TOKIO_ALT_TIMER=1` (Gate 1's choice) in every run. The Gate 1
method otherwise: loadgen on .82, 60 s calls, ramp 100/s on 16 workers and 50/s on 8, a 60 s window inside the held load,
`LOG_LEVEL=warn`, runs interleaved 0/auto, two each, 10:21–10:58 IST, production idle. The start check showed
`alt_timer=true workers=16` with 0 shards and with 64 (`auto` = 4 × 16). "Gaps" are loadgen's agent-audio gaps over 60 ms
in the window, as the caller would hear them.

| Workers · calls | `MEDIA_SHARDS` | Engine cores | Late sends (> 13 ms) | Dropped frames | Gaps | Context switches/s |
|---|---|---:|---:|---:|---:|---:|
| 8 · 2,000 | 0 | 6.25 · 6.19 | 0.004% · 0.027% | 0 · 0 | 0 · 9 | 9,461 · 7,732 |
| 8 · 2,000 | auto | **5.66 · 5.67** | 0.043% · 0.010% | 0 · 0 | 0 · 0 | 21,431 · 21,755 |
| 16 · 3,000 | 0 | 10.79 · 10.67 | 0.019% · 0.011% | 0 · 0 | 0 · 0 | 16,876 · 18,404 |
| 16 · 3,000 | auto | **8.92 · 8.86** | 0.063% · 0.062% | 0 · 0 | 0 · 0 | 22,214 · 22,560 |
| 16 · 3,500 | 0 | 12.51 · 12.41 | 0.061% · 0.034% | 0 · 0 | 297 · 187 | 14,111 · 14,082 |
| 16 · 3,500 | auto | **10.39 · 10.45** | 0.070% · 0.064% | 0 · 0 | **0 · 0** | 20,684 · 20,533 |
| 16 · 4,000 | 0 | 13.86 · 13.97 | 0.14% · 0.17% | 5 · 64 | 403 · 899 | 10,492 · 9,709 |
| 16 · 4,000 | auto | **12.11 · 12.14** | 0.22% · 0.26% | 0 · 0 | 34 · 473 | 18,450 · 17,652 |

Agent audio 1.00 in every run. Shard ticks averaged 1.2–1.7 ms; one tick in all eight shard runs went over 20 ms.

- **Shards use 9% fewer cores at 2,000 calls and 13–17% fewer at 3,000–4,000.**
- **G2 (core per call at 2,000 below 0.00291) is met:** 0.00283 with shards, 0.00311 without.
- **G1 as the plan wrote it (0 late sends at 3,500) is not met by either setting.** With shards, 3,500 calls had 0 dropped
  frames and 0 gaps (without: 187–297 gaps), but 0.064–0.070% of sends were over 13 ms late, against 0.034–0.061% without
  and 0.004–0.006% in Gate 1. A shard that wakes late makes its whole group of calls late together; here it didn't reach the
  caller as gaps.
- At 4,000 neither is clean; shards drop no frames and have fewer gaps.
- Shards switch context more (one wake per shard per tick, 64 shards), though CPU is lower.

**`bench_sip_calls`, 1,000 and 3,000 calls** (loopback against SIPp, default workers = 32, `ulimit -n 200000`: a first
attempt at the shell's 1,024 failed with "Too many open files"; direct output holds two descriptors per call, the socket and
its clone for sending, and production's `LimitNOFILE` is 65,535):

| Calls | `BENCH_SHARDS` | Calls failed | Engine cores | Core per call | RSS | Late ticks over 5 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 0 | 0 | 7.070 | 0.00707 | 147 MB | 0 of 1,501,816 |
| 1,000 | 64 | 0 | **3.688** | **0.00369** | 104 MB | 28 of 1,501,712 |
| 3,000 | 0 | 0 | 9.479 | 0.00316 | 373 MB | **1,278,585 of 3,112,903 (41%)** |
| 3,000 | 64 | 0 | **7.777** | **0.00259** | 254 MB | 288 of 4,505,076 (0.006%) |

- At 1,000 SIP calls shards **halve the CPU**. At 3,000 the writer-task path falls apart: 41% of its sends are late and
  it sends only 3.1 million of the window's 4.5 million frames, where the shards send them all on time.

**Why the `MEDIA_SHARDS=0` runs cost more than Gate 1's** (6.2 against 5.75 cores at 2,000 on 8 workers):

| Build | Engine cores, 2,000 calls on 8 workers, shards off (runs alternated) |
|---|---|
| this commit, Rust 1.100.1 | 6.13 · 6.16 |
| this commit, Rust 1.97.0 | 6.15 · 6.19 |
| Gate 1's code (`ac350c3`, stage 1 only), Rust 1.97.0 | 6.10 · 6.09 |
| this commit, Rust 1.97.0, the same session | 6.16 · 6.11 |

Neither the compiler nor stage 2's code: run back to back at the same hour, Gate 1's code costs the same as this commit
(within 1%). The 6.2 against 5.75 is the time of day: Gate 1 ran at 1 a.m., these between 10 a.m. and noon, when the VM
host is busier. So comparisons hold only within one session (shards 0 against auto above were interleaved).

## Why shards showed "0.07% late": the same ruler for both (Dec 25, 15:40–15:49 IST, .88 + .82)

`vaani_pacer_drift_ms` is not the same measurement in the two modes. A writer task (shards off) takes it from its
ticker's `tick()`, which in tokio 1.54.1 returns the tick's scheduled deadline, not when it fired: it shows only whole
missed ticks (the Gate 2 data has no shards-off sends between 5 and 13 ms off, only 20 ms jumps). The shard path reads
the clock at each send, early and late alike. So `vaani_send_spacing_ms` was added: the real time between two sends of
one call, read by the clock at every send in both modes. Diagnostics added with it: `vaani_shard_wake_late_ms`,
`vaani_shard_slow_ticks_total` (ticks over 10 ms) and, with `SHARD_PROFILE=1`, where slow ticks' time goes.

3,500 calls on 16 workers, `TOKIO_ALT_TIMER=1`, `SHARD_PROFILE=1`, 60 s windows, interleaved:

| `MEDIA_SHARDS` | Sends 15–25 ms apart | Late, over 33 ms | Very late, over 40 ms | Early, under 7 ms | Cores | Gaps |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 98.85% · 98.80% | 0.114% · 0.124% | 0.033% · 0.024% | 0.040% · 0.052% | 11.95 · 11.96 | 26 · 0 |
| auto | 98.65% · 98.89% | **0.078% · 0.040%** | **0.007% · 0.005%** | 0.051% · 0.028% | **10.23 · 10.24** | **0 · 0** |

- **On the same ruler shards are less late than the writer tasks**: about 2× fewer sends over 33 ms and 4× fewer over
  40 ms. The "0.07% against 0.005%" of Gate 1/2 compared a clock reading with a schedule reading.
- Where the shards' remaining lateness comes from:
  - **Late wakes** (the runtime busy with other tasks): of 192,000 shard ticks a minute, 436 and 268 began over 10 ms
    late and 104 and 46 over 15 ms. A late wake delays all ~55 calls of that shard; this is the larger share.
  - **Slow ticks**: 136 and 120 a minute took over 10 ms (none over 20). 86% and 94% of their time was in `play` (the
    agent's frame work, the recording and the send); single call steps over 5 ms were 261 and 208 in `play`, against
    4–23 in each of the other parts.
- Writer tasks wake late for the same reason (the same busy runtime), which is their 0.11–0.12%.

## 5,000 calls: 24 and 32 workers (Dec 25, 16:41–16:54 IST, .88 + .82)

`sip-a4` at `04ad2ad`, `TOKIO_ALT_TIMER=1`, ramp 100/s, 60 s calls, the Gate 2 method, plus the fake-caller box's CPU over
the same window. `MEDIA_SHARDS=auto` is 96 shards on 24 workers and 128 on 32.

| Workers | `MEDIA_SHARDS` | Calls up | Engine cores | Dropped frames | Sends late > 33 ms | Loadgen box CPU | Loadgen gaps · audio |
|---:|---|---:|---:|---:|---:|---:|---|
| 24 | auto | 4,990 · 4,994 | 14.62 · 14.50 | 0 · 0 | 0.24% · 0.26% | **91% · 92%** | 8,408 · 8,912 · 1.22–1.32 |
| 32 | auto | 4,994 · 4,994 | 14.67 · 14.68 | 0 · 0 | 0.21% · 0.23% | **91% · 92%** | 9,976 · 10,107 · 1.23–1.35 |
| 24 | 0 | 4,993 | 17.04 | 2,536 | 0.35% | **91%** | 10,532 · 1.19–1.28 |

- **This run is limited by the load generator, not the engine.** loadgen on .82 (8 vCPU) was at 91–92% CPU in every run:
  its own 20 ms clocks fell behind ("agent audio" 1.2–1.35, where 1.00 is on time), so its gap counts measure .82 as
  much as the engine. They are the same with shards on or off, on 24 or 32 workers, which points at .82.
- **What the engine side shows:** 5,000 calls take **14.6 cores with shards** (0.0029 core per call, 46% of .88's 32
  cores) against 17.0 without (−14%); **0 dropped frames with shards**, 2,536 without; late sends 0.21–0.26% against
  0.35%. 24 and 32 workers measure the same: workers are not the limit at 5,000.
- Shard wakes over 15 ms late rose to ~700 a minute (from ~100 at 3,500), and loadgen saw 5–6 setup failures and engine
  hangups per run. With the load box saturated, part of this may be audio arriving in clumps from .82; it can't be
  separated in this setup.
- **To confirm 5,000 for callers** the fake callers need more CPU: .82 at 16 vCPU, or a bigger load box. loadgen can't
  split its fake Asterisk across machines.

## 4,000 calls: 24 and 16 workers (Dec 25, 17:16–17:26 IST, .88 + .82)

As the 5,000-call runs above, at 4,000 calls, where the fake-caller box stays below saturation.

| Workers | `MEDIA_SHARDS` | Calls up | Engine cores | Dropped | Sends late > 33 ms (> 40 ms) | Gaps | Setup failures | Loadgen box CPU |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 24 | auto | 3,997 · 3,999 | **11.90 · 11.91** | 0 · 0 | **0.037% · 0.054%** (0.005% · 0.014%) | **0 · 217** | 0 · 0 | 75% · 79% |
| 24 | 0 | 3,998 | 14.40 | 1 | 0.121% (0.019%) | 364 | 0 | 82% |
| 16 | auto | 3,999 | 11.59 | 0 | 0.091% (0.018%) | 128 | 0 | 77% |

- **4,000 calls run well with shards on 24 workers**: every call set up, agent audio 1.00, no dropped frames, 0 and 217
  gaps over 60 ms (about 0.05 per call-minute at worst), 11.9 cores (37% of .88).
- Against shards off on the same 24 workers: **17% fewer cores**, 2–3× fewer late sends, fewer gaps.
- 24 workers beat 16 on late sends (0.04–0.05% against 0.09%) for 0.3 more cores.
- The load box was at 75–82%, under saturation this time, though its own load may still add some of the gaps.

## Real SIP calls with shards (Dec 25, 20:18–20:24 IST, via voice_agent_230)

The `sip-a4` build at `04ad2ad` as a test engine on .88 (production untouched), the settings of the Dec 23 calls
(`VAD_MIN_DBFS=-45`, org 7, workflow 27, `OUTBOUND_TEST_CALL` to the owner's mobile through voice_agent_230), plus
`TOKIO_WORKER_THREADS=8`, `TOKIO_ALT_TIMER=1`, `MEDIA_SHARDS=auto` (32 shards).

| Run | Call | Length | Turns (caller · agent) | Barge-ins | Ending | Agent sends 15–25 ms apart | Caller RTP |
|---:|---|---:|---|---|---|---|---|
| 37924 | quiet room, two deliberate interruptions | 49 s | 4 · 4 | 2 confirmed, 0 false | the agent finished the survey and hung up (`user_qualified`) | **2,470 of 2,470** | 2,478 packets, 0 gaps |
| 37925 | a TV on in the background | 40 s | 6 · 6 | 4 confirmed, 1 false (resumed) | the owner hung up (`user_hangup`) | **2,018 of 2,018** | 966 packets (silence suppression), 0 gaps |

- **Shards on a real call: every agent frame went out on time** (none early or late), no slow shard ticks, no dropped
  frames, no panics; recordings uploaded and runs completed in Dograh. The owner heard clear audio, and the deliberate
  interruptions worked.
- **The TV interrupted the agent four times**, a barge-in matter, not a shard one: the STT transcribed TV dialogue as the
  caller ("जब की शादी की रस्म शुरू होने से पहले…", "अगले दिन सुबह तक") and the agent answered it. The TV's speech measured
  −28 to −41 dBFS against the owner's −10 to −13 dBFS in call 37924: 15–30 dB quieter, but above the −45 dBFS floor.
  Next (owner's word): a loudness rule relative to the caller's own speech level, tried in the VAD lab first.
- On the second interruption of call 37924 the reply stayed paused 3.3 s before it was cut, waiting for the STT's
  transcript (unchanged logic, not shards).

## A4: where the CPU goes, shards off against on (Dec 26, 16:15–16:33 IST, .88 + .82)

The Dec 24 profile ("Where the CPU goes" above) taken again on `neon` at `bef09c6`, with `MEDIA_SHARDS=0` against
`auto`, to see which parts of the CPU the shards removed. Build: release with frame pointers and line tables,
`RUSTFLAGS="--cfg tokio_unstable -C force-frame-pointers=yes"`. Setup as Gate 2: engine as a second process on .88,
loadgen on .82, 60 s calls, ramp 50/s on 8 workers and 100/s on 16, `TOKIO_ALT_TIMER=1` in every run, `LOG_LEVEL=warn`,
OTLP off, `LOAD_SHED_CPU_PERCENT=0`, `NO_CALLER_AUDIO_SECONDS=0`, `STT_SPEECH_ONLY` and `SHARD_PROFILE` unset. Eight
runs, interleaved; production had no live calls before each. Start check: `runtime.started alt_timer=true` with the
right `workers=`, and 32 / 64 `shard.started` lines with `auto`.

**Run in the daytime (Saturday afternoon), not at night**: absolute cores read ~7% above a night run (Dec 25), and the
off and on runs share that, so the off-against-on difference stands. Measured after ramp + 20 s and inside the held
load: `perf stat` 30 s (8 w) / 20 s (16 w), then on runs 1, 2, 5, 6 `perf record -g -F 299 -e cpu-clock` 60 s / 30 s.

**Run check passed**: the `auto` profiles have `shard_loop` in 30% of their stacks; samples under a 20 ms
`tokio::time::Interval` fell from 5,708 to 1,251 at 2,000 calls. With shards off they came from the writer task (2,300),
the agent's per-call loop (2,206) and the read loop's dead-media check (1,202); with shards on, only the dead-media
check (1,183) and the shards' own 32 ticks (68) are left.

### Share of engine CPU (each sample charged to the frame nearest the leaf that matches a part, Dec 24's rules)

| Part | 8 w · 2,000 · off | 8 w · 2,000 · on | 16 w · 3,500 · off | 16 w · 3,500 · on |
|---|---:|---:|---:|---:|
| kernel: network | 14.2% | 15.4% | 15.0% | 16.6% |
| STT client | 13.9% | 15.7% | 13.2% | 15.6% |
| tokio wake-ups and sync | 13.7% | 11.7% | 14.6% | 11.6% |
| earshot VAD | 8.8% | 9.8% | 8.3% | 9.3% |
| kernel: other | 7.6% | 8.4% | 7.5% | 8.0% |
| AudioSocket media | 6.8% | 6.5% | 6.6% | 6.7% |
| libc, allocation, other | 6.5% | 6.1% | 6.2% | 5.8% |
| **tokio timers** | **6.1%** | **1.3%** | **6.1%** | **1.4%** |
| stepping (`Stepper`, `shard_loop`) | 5.2% | 6.2% | 4.9% | 6.1% |
| kernel: memory | 4.3% | 4.5% | 3.8% | 4.2% |
| kernel: wake and park | 3.8% | 5.5% | 4.2% | 5.1% |
| WebSocket / TLS / JSON | 3.2% | 3.6% | 3.2% | 3.5% |
| ARI, call setup, DB | 2.3% | 1.9% | 2.7% | 2.6% |
| tokio I/O driver | 1.9% | 1.7% | 1.9% | 1.7% |
| agent logic | 0.7% | 0.6% | 0.7% | 0.6% |
| recording / upload, TTS, LLM | 1.1% | 1.2% | 1.1% | 1.1% |
| **Runtime overhead** (tokio wake-ups, timers, I/O driver, kernel wake and park) | **25.5%** | **20.2%** | **26.8%** | **19.8%** |
| Engine cores (`perf stat`) | 6.46 | 5.84 | 12.77 | 10.72 |

"Stepping" is the agent's per-tick code (`Stepper`), which both modes run, plus `shard_loop`; Dec 24 counted
`Stepper` under "agent logic" (5.7% then; 0.7% + 5.2% here with shards off).

### Per call, in thousandths of a core

| Part | 2,000 off | 2,000 on | change | 3,500 off | 3,500 on | change |
|---|---:|---:|---:|---:|---:|---:|
| tokio timers | 0.197 | 0.038 | **−0.159** | 0.223 | 0.043 | **−0.180** |
| tokio wake-ups and sync | 0.443 | 0.341 | **−0.102** | 0.533 | 0.355 | **−0.178** |
| libc, allocation, other | 0.210 | 0.178 | −0.032 | 0.226 | 0.178 | −0.048 |
| AudioSocket media | 0.220 | 0.190 | −0.030 | 0.241 | 0.205 | −0.036 |
| ARI, call setup, DB | 0.074 | 0.055 | −0.019 | 0.098 | 0.080 | −0.018 |
| tokio I/O driver | 0.061 | 0.050 | −0.011 | 0.069 | 0.052 | −0.017 |
| kernel: network | 0.459 | 0.449 | −0.010 | 0.547 | 0.509 | −0.038 |
| kernel: other | 0.246 | 0.245 | −0.001 | 0.274 | 0.245 | −0.029 |
| earshot VAD | 0.284 | 0.286 | +0.002 | 0.303 | 0.285 | −0.018 |
| STT client | 0.449 | 0.458 | +0.009 | 0.482 | 0.478 | −0.004 |
| stepping | 0.168 | 0.181 | +0.013 | 0.179 | 0.187 | +0.008 |
| kernel: wake and park | 0.123 | 0.160 | **+0.037** | 0.153 | 0.156 | +0.003 |
| everything else | 0.298 | 0.287 | −0.011 | 0.320 | 0.290 | −0.030 |
| **Runtime overhead** | 0.824 | 0.589 | **−0.235** | 0.978 | 0.607 | **−0.371** |
| **All** | **3.232** | **2.918** | **−0.314 (−9.7%)** | **3.648** | **3.063** | **−0.585 (−16.0%)** |

### All eight runs

| Run | Load | `MEDIA_SHARDS` | Engine cores | Context switches/s | Dropped | Sends late > 33 ms (> 40 ms) | Gaps | RSS · threads | Loadgen box |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 8 w · 2,000 | 0 | 6.46 | 6,445 | 0 | 0.086% (0.024%) | 0 | 4.7 GB · 9 | 43% |
| 2 | 8 w · 2,000 | auto | 5.84 | 21,355 | 0 | 0.035% (0.006%) | 0 | 4.6 GB · 9 | 38% |
| 3 | 8 w · 2,000 | 0 | 6.51 | 7,598 | 0 | 0.236% (0.108%) | 45 | 3.1 GB · 9 | 40% |
| 4 | 8 w · 2,000 | auto | 5.84 | 20,900 | 0 | 0.024% (0.004%) | 0 | 3.0 GB · 9 | 49% |
| 5 | 16 w · 3,500 | 0 | 12.77 | 13,797 | 0 | 0.208% (0.053%) | 158 | 6.8 GB · 17 | 75% |
| 6 | 16 w · 3,500 | auto | 10.72 | 21,197 | 0 | 0.077% (0.016%) | 435 | 6.7 GB · 17 | 71% |
| 7 | 16 w · 3,500 | 0 | 12.74 | 13,744 | 177 | 0.075% (0.031%) | 0 | 5.7 GB · 17 | 76% |
| 8 | 16 w · 3,500 | auto | 10.82 | 21,558 | 0 | 0.082% (0.023%) | 0 | 5.6 GB · 17 | 72% |

- Cores and context switches from `perf stat`; late sends from `vaani_send_spacing_ms` over the whole measured window
  (runs 1, 2, 5, 6 include `perf record`); gaps over 60 ms from loadgen over the window's last ~55 s. Agent audio 1.00
  in every run.
- Shards: wakes more than 10 ms late about 90–100 a minute at 2,000 calls (0.09–0.10% of wakes) and 440–470 a minute at
  3,500 (0.22–0.24%), as on Dec 25; shard ticks 1.6 ms (2,000) and 1.5 ms (3,500) on average.
- Run 6's 435 gaps came with `perf record` running; its repeat without it (run 8) had 0.

### What moved

- **Tokio timers are gone** (6.1% → 1.3–1.4%): the per-call writer and agent ticks are replaced by one tick per shard.
  With the **wake-ups** they account for nearly all the saving: 0.26 of the 0.31 thousandths at 2,000 calls, 0.36 of
  0.59 at 3,500. Runtime overhead fell from 25.5% to 20.2% (Dec 24, before A4: 28.5%).
- **Real work stayed the same**: STT, VAD and kernel network per call within ±0.01 at 2,000 calls; their shares rose
  only because the total fell. At 3,500 they fell slightly, with less contention.
- **Context switches tripled** (6–8 k/s → 21 k/s at 2,000; one wake per shard every 20 ms) and **did show up** in
  kernel wake and park: +0.037 thousandths per call at 2,000 calls (+30% of that part), next to nothing at 3,500. That
  costs back about a seventh of what the timers and wake-ups saved at 2,000 calls.
- Shard stepping itself costs about 0.01 per call more than the per-call loops' stepping.
- Left over: the read loop's dead-media check still runs its own `Interval` per call with shards on (1.1% of samples),
  although the shard runs the same check (`MediaIo::check_dead`). **Dropped in shard mode since** (the reader starts with
  no dead check when the media is direct; old mode keeps it); not re-measured.

Raw files on .88: `~/lt2/*a4p*` (`perf_*.data`, `stk_*.txt` perf script, `cls_*.txt` parts, `pstat_*.txt`,
`m0_`/`m1_` metrics snapshots); scripts `~/classify_a4.py`, `~/a4table.py`; engine logs `~/lt3/en_a4p*.log`.

## Shard receive, stage 0 (Dec 26, 22:04–22:15 IST, .88 + .82)

Gate 0 of `2026-12-26-shard-receive.md`: `tickbench` at `89e69bf`, the receive side alone over real UDP sockets (one
per call, no engine). The sender (`--mode send`, one 172-byte packet per call every 20 ms) ran on .82; the receiver on
.88 with `TOKIO_WORKER_THREADS` 8 and 16, `--shards` 4 × workers, 30 s per run after a 2 s warm-up, each pair twice,
interleaved, production idle (`vaani_calls_active` 0 before every run; .88 at 0–4% while measuring). Ports 10000 up:
.88's firewall drops UDP from .82 on 26000 (a 5 s check got 0 of 25,000 packets) and passes the load-test range.

| Workers · calls | `recv-tasks` cores | `recv-shards` cores | Change | Context switches/s (tasks → shards) | `late_pct` | Packets (tasks · shards, of 50 × 30 × N) |
|---|---:|---:|---:|---:|---:|---|
| 8 · 2,000 | 0.90 · 0.88 | 0.32 · 0.31 | **−65%** | 11,087 · 11,041 → 422 · 421 | 0 · 0 | 3,000,000 · 3,000,442 / 3,001,063 · 3,001,003 |
| 8 · 3,500 | 1.41 · 1.43 | 0.50 · 0.50 | **−65%** | 13,354 · 12,564 → 422 · 428 | 0 · 0 | 5,249,313 · 5,249,187 / 5,251,153 · 5,248,744 |
| 16 · 2,000 | 0.93 · 0.91 | 0.33 · 0.34 | **−64%** | 10,444 · 10,095 → 593 · 606 | 0 · 0 | 3,000,000 · 3,000,049 / 3,000,251 · 3,000,188 |
| 16 · 3,500 | 1.44 · 1.39 | 0.57 · 0.55 | **−60%** | 12,576 · 13,716 → 735 · 715 | 0 · 0 | 5,249,079 · 5,248,135 / 5,249,499 · 5,250,558 |

**Gate 0 passes** (needed ≥ 5% fewer cores at both call counts, `late_pct` no worse, packets equal):

- Reading the sockets on the shard's tick costs **60–65% less CPU** than a reader task per call: about 0.58 core less
  at 2,000 calls and 0.86–0.92 at 3,500. Context switches fall from 10–14 thousand a second to 400–750.
- No tick was late in any run, and both modes received every packet (within 0.04% of 50 × 30 × N; the difference is
  the measurement window's edges).
- Against the engine with shards on (Dec 26 profile: 5.84 cores at 2,000 calls, 10.72 at 3,500), the same saving would
  be **about 10% and 8%** of the engine's CPU. That is an upper bound for the AudioSocket path: tickbench receives UDP
  and does no parsing, and production's Asterisk path is TCP. Gate 1 measures the real engine.

Raw: `~/lt2/srgate0.log` on .88 (the 16 run lines); the binary `~/vaani_a4/target/release/examples/tickbench` (.88)
and `~/tickbench` (.82).

## Shard receive, Gate 1: `SHARD_RECEIVE=0` against 1 on the real engine (Dec 27, 07:57–08:34 IST, .88 + .82)

`sip-a4` at `3f05ac3`, Rust 1.97.0, `MEDIA_SHARDS=auto` and `TOKIO_ALT_TIMER=1` in every run; the A4 Gate 2 method
otherwise (loadgen on .82, 60 s calls, ramp 50/s on 8 workers and 100/s on 16, `LOG_LEVEL=warn`, runs interleaved 0/1,
two each, production idle: `vaani_calls_active` 0 before every run, Sunday morning). The start check showed
`media.mode media_shards=32 shard_receive=false/true` for both builds. Measured runs: release build, a 60 s `perf stat`
window inside the held load. Profile runs: the same commit built with frame pointers (`-C force-frame-pointers=yes`,
`line-tables-only`), `perf stat` 30 s / 20 s then `perf record -g -F 299 -e cpu-clock` 60 s / 30 s.

| Workers · calls | `SHARD_RECEIVE` | Engine cores | Send spacing over 33 ms | over 40 ms | Dropped frames | Gaps | Context switches/s | RSS | Open files |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 · 2,000 | 0 | 5.56 · 5.53 | 0.015% · 0.020% | 0.001% · 0.004% | 0 · 0 | 0 · 0 | 21,898 · 22,330 | 4.3 · 4.4 GB | 8,120 |
| 8 · 2,000 | 1 | **5.09 · 5.11** | 0.022% · 0.020% | 0.002% · 0.002% | 0 · 0 | 0 · 0 | 31,291 · 31,134 | 4.2 · 4.2 GB | 6,116 |
| 16 · 3,500 | 0 | 10.36 · 10.35 | 0.072% · 0.050% | 0.008% · 0.007% | 0 · 1 | 0 · 0 | 20,139 · 20,567 | 7.8 · 7.8 GB | 14,176 |
| 16 · 3,500 | 1 | **9.37 · 9.34** | 0.036% · 0.100% | 0.002% · 0.011% | 0 · 0 | 0 · 0 | 22,766 · 23,154 | 7.6 · 7.0 GB | 10,677 |

Agent audio 1.00 in every run; no AudioSocket frame malformed. Shard ticks averaged 1.53 ms (0) and 1.70 ms (1) on 8
workers, 1.47 and 1.63 on 16: the shard now does the reading. Shard wakes over 10 ms late: 40 · 73 against 61 · 69 (8
workers), 364 · 236 against 239 · 428 (16). The whole box (`/proc/stat`, softirq included, which the engine's own CPU
time leaves out): 6.29 against 5.88 cores on average at 2,000 calls, 11.12 against 10.21 at 3,500. These are coarse: they
come from the kernel's tick counts, and softirq alone moved between 0.6 and 2.8 cores across runs of the same setting.

- **G1 passes: shard receive uses 8.0% fewer engine cores at 2,000 calls on 8 workers and 9.7% fewer at 3,500 on 16**
  (0.45 and 1.00 core; 2.77 → 2.55 and 2.96 → 2.67 thousandths of a core per call), in the spec's expected 5–10% and
  near stage 0's upper bound (10% and 8%).
- **G2: no worse on the release runs.** Every timing figure of receive 1 lies within the spread of receive 0's two runs,
  0 dropped frames and 0 gaps in all eight. The averages of late sends (over 33 ms) are 0.021% against 0.018% at 2,000
  and 0.068% against 0.061% at 3,500: smaller than the difference between two runs of one setting.
- One open item, from the profile runs (below): one engine stall in receive mode.
- **One file descriptor less per call** (the reader's tokio clone of the socket is gone): 2,000 and 3,500 fewer.
- **Context switches rise on 8 workers** (+40%) and barely on 16 (+13%), though CPU falls: with no reader task woken
  by each caller packet, workers run out of work between ticks and park more often.

### Where the CPU goes (profile runs, Dec 24's rules plus "shard stepping")

| Part, thousandths of a core per call | 8 · 2,000, 0 | 8 · 2,000, 1 | 16 · 3,500, 0 | 16 · 3,500, 1 |
|---|---:|---:|---:|---:|
| tokio wake & sync | 0.326 | **0.240** | 0.343 | **0.221** |
| AudioSocket media | 0.187 | **0.129** | 0.209 | **0.141** |
| kernel: network | 0.431 | **0.384** | 0.503 | **0.435** |
| tokio I/O driver | 0.045 | **0.028** | 0.052 | **0.027** |
| kernel: wake & park | 0.167 | 0.175 | 0.155 | 0.136 |
| shard stepping | 0.202 | 0.181 | 0.206 | 0.187 |
| STT client · VAD (unchanged) | 0.448 · 0.275 | 0.454 · 0.271 | 0.473 · 0.285 | 0.469 · 0.280 |
| runtime overhead (tokio wake & sync, timers, I/O driver, kernel wake & park) | 0.545 | **0.449** | 0.555 | **0.389** |
| all (`perf stat` cores ÷ calls) | 2.839 | **2.580** | 3.031 | **2.666** |

The 16-worker columns are the repeat pair (below). Run check: the reader task (`read_loop`) is in 12,611 of 100,785
samples with 0 and none with 1, where the shard's read (`SocketSource`) is in 2,196; the kernel's `tcp_recvmsg` stays
about the same (4,345 against 4,056). So the saving is the reader task's wake-ups (tokio's scheduler and the epoll
reactor) and its framing, not the read itself; epoll calls also leave "kernel: network".

### Gaps in the profile runs

The frame-pointer runs at 3,500 calls had gaps the release runs did not. Three repeats followed. "Engine sends over 60 ms
apart" is `vaani_send_spacing_ms` over 60 ms in the window, which shows whether the engine itself sent late:

| Run (16 · 3,500, frame-pointer build) | Engine sends over 60 ms apart | Loadgen gaps | Where |
|---|---:|---:|---|
| 0, `perf record` | 0 | 26 | after the engine |
| 1, `perf record` | **487** (325 over 100 ms) | 497 | the engine: 13 shard wakes over 30 ms late, as `perf record` attached |
| 1, `perf record`, repeat | 0 | 0 | none |
| 0, `perf record`, repeat | 0 | 0 | none |
| 1, no recording | 0 | 176 | after the engine (the loadgen box at 74%) |

One engine stall in 15 load runs, in receive mode, in the seconds `perf record` attached to the engine's 17 threads, and not on
the repeat. On Dec 26 (shards on, receive 0) a `perf record` run had 435 gaps and its repeat 0. The bursts outside the
engine hit both settings. Gate 2's real calls and campaign are where receive mode's timing gets its next check.

Raw: `./srgate1/` (scratchpad, all run lines in `srgate1.log`), on .88 `~/lt2/{m0,m1,pstat,perf,stk,cls}_sr1*`,
`~/lt3/en_sr1*.log`, `~/sr1.py`, `~/sr1table.py`; on .82 `~/lg_sr1*.log`.

## Shard receive, Gate 2: the SIP bench (Dec 27, 14:57–15:22 IST, .88)

`bench_sip_calls` at `3f05ac3` (release, Rust 1.97.0, SIPp on loopback, default workers = 32, `ulimit -n 200000`),
`BENCH_SHARDS=64` in every run, `BENCH_RECEIVE` 0 against 1, interleaved, two each, production idle (`vaani_calls_active`
0 before every run). Daytime, so compare within this table; the receive-0 runs repeat Dec 25's shard runs (3.688 and 7.777
cores) within 1%.

| Calls | `BENCH_RECEIVE` | Calls failed | Engine cores | Core per call | RSS | Late ticks over 5 ms | Dropped |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 0 | 0 · 0 | 3.732 · 3.741 | 0.00373 · 0.00374 | 106 · 106 MB | 0 · 30 of 1.50 million | 0 · 0 |
| 1,000 | 1 | 0 · 0 | **2.654 · 2.668** | **0.00265 · 0.00267** | 61 · 62 MB | 0 · 0 of 1.50 million | 0 · 0 |
| 3,000 | 0 | 0 · 0 | 7.754 · 7.715 | 0.00258 · 0.00257 | 256 · 256 MB | 472 · 12 of 4.51 million | 0 · 0 |
| 3,000 | 1 | 0 · 0 | **4.104 · 4.088** | **0.00137 · 0.00136** | 134 · 136 MB | 94 · 36 of 4.51 million | 0 · 0 |

No malformed RTP and no RTP of a wrong payload type in any run.

- **On the SIP path shard receive cuts the CPU by 29% at 1,000 calls and 47% at 3,000**, and roughly halves the memory
  (no reader task, its buffers and its socket clone per call). The share is larger than the engine's 8–10% (Gate 1)
  because the bench's call is an echo: no STT, VAD or LLM, so receiving RTP is a larger part of it.
- Timing no worse: late ticks 0–94 against 0–472, every frame of the window sent (4.51 million at 3,000).

Raw: on .88 `~/lt2/srgate2.log` and `~/lt2/srgate2_<calls>_<receive><rep>.log`, `~/srgate2.sh`.

### Real SIP calls with shard receive (Dec 27, 15:32–15:58 IST, via voice_agent_230)

The release build at `3f05ac3` as a test engine on .88 (production untouched), the settings of the Dec 25 shard calls
(`VAD_MIN_DBFS=-45`, org 7, workflow 27, `OUTBOUND_TEST_CALL` to the owner's mobile through voice_agent_230,
`TOKIO_WORKER_THREADS=8`, `TOKIO_ALT_TIMER=1`, `MEDIA_SHARDS=auto` = 32 shards) plus `SHARD_RECEIVE=1`; the start line read
`media.mode media_shards=32 shard_receive=true`. One more dial (run 37928) went unanswered and was cancelled after 30 s.

| Run | Call | Length | Turns (caller · agent) | Barge-ins | Ending | Agent sends 18–22 ms apart | Caller RTP |
|---:|---|---:|---|---|---|---|---|
| 37927 | quiet room, deliberate interruptions | 48 s | 5 · 5 | 3 confirmed, 3 false (resumed) | the owner hung up (`user_hangup`) | **2,407 of 2,407** | 2,416 packets, longest gap 41 ms |
| 37929 | background speech nearby | 35 s | 5 · 5 | 3 confirmed | the agent ended the survey (`user_qualified`) | **1,766 of 1,766** | 612 packets, **0 sequence gaps** (silence suppressed by the sender) |

- **Shard receive on real calls: every agent frame went out on time, and no caller packet was lost.** In both calls:
  0 dropped frames (queue, inbound, RTP), 0 slow shard ticks, 6 of 182,355 shard wakes over 10 ms late (none over 15),
  no warnings, recordings uploaded and runs completed in Dograh. Call 1 had 9 caller frames arrive two in one tick
  (heard one tick late, none lost).
- The owner heard the agent's voice clear throughout and the interruptions take effect quickly. (A reply pauses as soon
  as the caller speaks; the cut that follows waited 3.4 s for the transcript on call 1's first interruption, as on
  Dec 25: unchanged logic, not receive.)
- Call 2's `caller_audio="gaps"` (one 3.7 s gap) is the sender's silence suppression: `rtp.summary` counted 612 packets
  with 0 sequence gaps, so none went missing on the way; call 1 from the same phone sent steadily. Dec 25's TV call
  did the same.
- **The background speech, not the media, drove call 2:** of its five caller turns only "मेरा नाम नितेश है" was the
  owner (the owner's labels); the other four were the people nearby, transcribed as the caller and answered, and the last
  ("पहले जाओ बिना") ended the survey. The owner's interruption measured −18.2 dB and the background's −33.9 and −37.5:
  16–19 dB quieter, which the talker gate's 12 dB offset (branch `talker-gate`, not in this build) would have filtered.
- Call 1's barge-in side: five lines of the owner's ("ठीक है", "उसके बाद 10वीं क्लास खत्म", "अच्छा", "हाँ, ठीक है"…)
  were held as acknowledgements over the agent and none delivered: a barge-in matter, unchanged by receive.

Raw on .88: `~/sr-call{1,2,2b}.log` (mode 600), `.metrics`, `.samples`; the launcher `~/srcall.sh`.

## Narrowband (`NARROWBAND=asterisk,tts`), first numbers (Dec 29, development sandbox, not production)
- Resampler cost, release build: 16 → 8 kHz 0.99 µs and 8 → 16 kHz 1.64 µs per 20 ms frame (31-tap f32 half-band FIR,
  `crates/media/src/g711.rs`). A narrowband call does one of each per 20 ms on the AudioSocket, plus one up while the
  agent speaks (TTS): about 3.5 µs per 20 ms, ~1.75 cores at 10,000 calls before what it saves (Asterisk's resampling,
  a quarter of the TTS base64 and JSON). If Gate B shows it, the FIR does twice the work it needs: half its taps are zero,
  and a polyphase upsampler skips the zero-stuffed inputs.
- loadgen, 20 calls x 45 s, release, loopback: `NARROWBAND` empty and `asterisk,tts` both 0 gaps, 1.00 frames per frame
  sent, every call set up.

### Gate B (Dec 29, .82 → .88): bytes pass, CPU fails (+76–80%, the resampler)
Build `4696942` (neon with Stage 1), release; engine on .88 (`~/vaani_dl`), loadgen of the same build on .82. 8 workers ×
2,000 calls and 16 × 3,500, `MEDIA_SHARDS=auto`, `SHARD_RECEIVE=1`, `TOKIO_ALT_TIMER=1`, `STT_SPEECH_ONLY=1`, ramp 100/s,
60 s calls. Each step ran `NARROWBAND` empty / `asterisk,tts` / empty / `asterisk,tts`. CPU and timing over a 60 s steady
window (metrics); bytes over a 10 s window inside it, from `ss -tin` on .88 (each socket to the load box alive at both
ends: its TCP payload plus 66 bytes per segment, ACKs included), per call-second. No setup failures, engine hangups, lost
media or dropped frames in any run; production had no calls.

| Run | Engine cores | Sends > 33 ms | Pacer > 13 ms late | Shard tick mean | Gaps > 60 ms | AudioSocket wire B/s | TTS wire B/s | NIC B/s per call |
|---|---|---|---|---|---|---|---|---|
| 2,000 off | 3.51 | 0.062% | 0.098% | 1.78 ms | 0 | 71,003 | 14,262 | 159,411 |
| 2,000 on | **6.18** | 0.303% | 0.472% | 3.11 ms | 126 | 39,198 | 4,713 | 105,719 |
| 2,000 off | 3.52 | 0.070% | 0.115% | 1.78 ms | 0 | 71,141 | 12,600 | 174,001 |
| 2,000 on | **6.20** | 0.246% | 0.408% | 3.13 ms | 3 | 39,311 | 5,714 | 108,607 |
| 3,500 off | 6.53 | 0.050% | 0.093% | 1.66 ms | 0 | 71,033 | 20,603 | 147,021 |
| 3,500 on | **11.66** | 0.264% | 0.420% | 2.95 ms | 150 | 39,192 | 5,375 | 95,646 |
| 3,500 off | 6.39 | 0.112% | 0.197% | 1.62 ms | 0 | 70,997 | 18,100 | 146,480 |
| 3,500 on | **11.63** | 0.356% | 0.507% | 2.94 ms | 318 | 39,134 | 4,659 | 95,161 |

Against the design's gates:
- AudioSocket bytes on the wire: **55%** of today in every run (pass, ≤ 60%). Payload 16.1 against 32.1 KB/s each way;
  the segments are the same (~102–105 per second), so headers and ACKs don't halve.
- TTS bytes: **31%** of today, pooled over the four runs of each kind (pass, ≤ 35%); by step 39% (2,000) and 26% (3,500).
  A single 10 s window swings with how many replies landed in it (26–45%), so the windows are too short for this leg; the
  mock's own messages are 25% by construction (2 s of tone: 21.3 KB of base64
  JSON against 85.3 KB).
- Total on the NIC per call: 64% (2,000) and 65% (3,500) of today. It counts traffic the legs above don't: chiefly the
  call recordings uploaded to the mock MinIO (16 kHz WAV, about 32 KB per call-second either way), the mock LLM and ARI.
- **Engine CPU: +76% (2,000) and +80% (3,500): fail (≤ +10%).** Timing is worse with it on (sends over 33 ms apart about 4×,
  shard ticks 1.7× longer), still without lost audio (agent audio 1.00 in every run).
- Asterisk CPU per call: not measured (the fake Asterisk); Gate C or a real-Asterisk run.

**Why (profile, `perf record -g` 30 s on one 2,000-call run with it on):** `g711::fir` 29.3% of the engine's CPU (self) and
`roundf` 7.9%, about 37% in all, ~2.3 of its 6.2 cores, which is the whole rise. The 31-tap FIR runs every tap for every
output sample (the upsampler on a zero-stuffed input), as a sequential f32 sum the compiler can't vectorise, and `round()`
is a libm call per sample on the baseline x86-64 target. `tts::Narrow::push` is 12.9% with its children (the same filter).
The microbenchmark in the first numbers above (3.5 µs per call per 20 ms) is 7–8× below what the engine pays (~27 µs).
Stage 1 stays off until the resampler is fixed and Gate B is rerun.

**Resampler rewrite (Dec 29, after Gate B):** the filters now multiply only the 17 non-zero taps of the 31 and, going up,
skip the stuffed zeros (16 multiplies for an even output, 1 for an odd one, against 31 each); rounding no longer calls
libm. Output is identical, sample for sample, to the old filters (tests against a copy of them: noise, full-scale clipping,
silence, a tone, 200 frames). Down + up per 20 ms frame, release, sandbox: 3.4–4.2 µs before, 1.55–1.70 µs after
(**2.2–2.5×**). Built for x86-64-v3 (AVX2, not what we ship) both are faster: 1.9 µs and 1.0–1.3 µs.

**Then in whole numbers (same day):** the taps in Q15 (×2^15, rounded), 16-bit samples, 32-bit sums (eight lanes per SSE2
instruction instead of four). No longer bit-identical: within 2 steps of the f32 filters on the test signal (noise, clipping,
silence, a tone; a step is 1/32768 of full scale, about -90 dBFS), at most 9 by construction at full scale; the sums can't
overflow (bound checked in a test, and a worst-case input run in a debug build). Down + up per frame, same run: original
2.66–2.70 µs, integer 0.65 µs (**4.1×**). Gate B to rerun with it.

### Gate B rerun at `6b24f1a` (Dec 29, 20:19–20:37, .82 → .88): every gate passes
Neon `6b24f1a` (the integer resampler), release, Rust 1.97.0; engine on .88 (`~/vaani_dl`), loadgen of the same build on
.82. The first Gate B's setup and method: 8 workers × 2,000 calls and 16 × 3,500, `MEDIA_SHARDS=auto`, `SHARD_RECEIVE=1`,
`TOKIO_ALT_TIMER=1`, `STT_SPEECH_ONLY=1`, ramp 100/s, 60 s calls, each step `NARROWBAND` empty / `asterisk,tts` / empty /
`asterisk,tts`; CPU and timing over a 60 s steady window, wire bytes over a 10 s window inside it (`ss -tin`, payload + 66
bytes per segment), per call-second. Production had no calls; no setup failures, engine hangups, lost media or dropped
frames in any run; agent audio 1.00 throughout.

| Run | Engine cores | Sends > 33 ms | Pacer > 13 ms late | Shard tick mean | Gaps > 60 ms | AudioSocket wire B/s | TTS wire B/s | NIC B/s per call |
|---|---|---|---|---|---|---|---|---|
| 2,000 off | 3.40 | 0.055% | 0.091% | 1.71 ms | 0 | 71,163 | 19,876 | 174,623 |
| 2,000 on | **3.45** | 0.065% | 0.108% | 1.79 ms | 0 | 38,989 | 4,162 | 124,928 |
| 2,000 off | 3.37 | 0.044% | 0.076% | 1.70 ms | 0 | 71,175 | 17,508 | 176,044 |
| 2,000 on | **3.44** | 0.037% | 0.071% | 1.78 ms | 0 | 39,003 | 4,831 | 123,157 |
| 3,500 off | 6.28 | 0.071% | 0.125% | 1.58 ms | 0 | 70,844 | 19,372 | 145,202 |
| 3,500 on | **6.58** | 0.065% | 0.122% | 1.70 ms | 0 | 39,106 | 5,147 | 93,259 |
| 3,500 off | 6.36 | 0.092% | 0.159% | 1.61 ms | 0 | 70,990 | 20,874 | 143,142 |
| 3,500 on | **6.59** | 0.076% | 0.136% | 1.71 ms | 0 | 39,065 | 5,481 | 97,016 |

Against the design's gates:
- **Engine CPU: +1.8% (2,000) and +4.2% (3,500): pass** (≤ +10%; +76% and +80% at `4696942`).
- AudioSocket bytes on the wire **55%** of today (pass, ≤ 60%); TTS bytes **25%** pooled over the four runs of each kind
  (pass, ≤ 35%); NIC total per call 71% (2,000) and 66% (3,500).
- Timing the same with it on and off: sends over 33 ms apart 0.04–0.09% both ways, pacer over 13 ms late 0.07–0.16%,
  shard ticks +0.1 ms. **No gaps** in any run (3–318 in the 8 kHz runs at `4696942`).
- Asterisk CPU per call: not measured (the fake Asterisk); Gate C or a real-Asterisk run.

**Profile** (`perf record -g`, 30 s, one 2,000-call run with `asterisk,tts`, 8 workers): `g711::Upsampler::process` **4.17%**
and `g711::Downsampler::process` **3.47%** of the engine's CPU (self), **7.6%** together, against 37% for `g711::fir` and
`roundf` at `4696942`. `tts::Narrow::push` is under 1% self (below the report's cut-off) and isn't in the 30 largest
with-children entries (the 30th is 9.0%), so under 9% with the upsampling it calls, against 12.9% before; its exact
with-children share wasn't read (the link to .88 dropped before that query). The largest self entries are now the VAD
(earshot preprocess 5.5%, predict 4.3%), the resampler, and `Stepper::play` (3.5%).

## Direct SIP calls: 480, DTMF, narrowband TTS (Dec 30, via voice_agent_230)

Test engine on .88 (neon `f10f40d`, production untouched): `~/realcall.sh <tag> <number> [VAR=value ...]`, which is
`~/amdcall.sh` (`TELEPHONY=sip`, peers file `voice_agent_230` only, campaigns off, AMD shadow, `VAD_MIN_DBFS=-45`,
8 workers, alt timer, `MEDIA_SHARDS=auto`, `SHARD_RECEIVE=1`) plus the call's own settings; `WF=<id>` picks the workflow
(default 27, org 7). Logs `~/real-<tag>.log`. The owner's mobiles; every call had audio both ways, 0 lost packets, a
completed Dograh run with its recording in MinIO. LLM: Gemini 3.5 Flash Lite to run 37937, then
`sarvam/sarvam-105b-conversations` (the owner switched org 7's model in Dograh).

| Run | Call | Extra settings | Length | Reply p50 | Caller wait p50 / p95 | Caller RTP | Result |
|---:|---|---|---:|---:|---|---|---|
| 37932–37935 | answered, voicemail, switched off, declined | none | | | | | see `docs/operations/SIP_SWITCH.md`; 480 → `UNAVAILABLE` |
| 37936 | T2: speakerphone | gate shadow, `SIP_DTMF=1` | 38 s | 879 ms | 1,339 / 1,579 ms | 548 packets (silence suppression) | keys 1 2 3 # logged |
| 37937 | T3: soft voice | gate shadow, `SIP_DTMF=1`, `RTP_MEASURE=1` | 67 s | 700 ms | 1,120 / 1,520 ms | 3,321, jitter 0.03 ms (max 5.7) | keys 9 0 * logged |
| 37938 | N1 | `NARROWBAND=tts` | 46 s | 740 ms | 1,179 / 1,539 ms | 2,294, jitter 0.04 ms | voice "same" (only the greeting was TTS) |
| 37940 | N2 | `NARROWBAND=tts` | 74 s | 619 ms | 1,060 / 1,219 ms | 1,350 | voice "same" (every line TTS, ~41 s) |
| 37941 | N3 | `NARROWBAND=tts`, gate shadow | 62 s | 659 ms | 1,099 / 1,239 ms | 3,094, jitter 0.05 ms | voice "same" (every line TTS, ~34 s) |

- **DTMF over direct SIP (`SIP_DTMF=1`) works:** 7 of 7 keys arrived in order as RFC 4733 events from voice_agent_230
  (`dtmf.key digit=… source="rtp"`). It logs only; the agent doesn't act on keys yet. `ARI_DTMF` not tried (needs the
  ARI login).
- **Narrowband TTS on real calls: the owner heard no difference, 3 of 3** (Gate C needs 20, listened to; `asterisk` leg
  not tried, ARI only). Reply times were no slower than 16 kHz.
- **Workflow 27 is mostly Dograh's recorded clips** (`recordings=[…]` on `turn.agent`); `NARROWBAND=tts` changes only
  generated speech, so use a workflow without clips, or a model that ignores them (below), to hear it.
- **`sarvam-105b-conversations` doesn't play clips:** it calls the clip id (`pio0efzp`, a misspelled `vsxxfi8z`) or an
  invented `play_recording` as a tool (`tool.unknown`, ignored) and the line is spoken by TTS. Otherwise the calls
  went normally (every question, the caller's name, End Call). Production's workflow 27 uses it from the next campaign.
- **A workflow with no caller ID of its own dials from the org's first `from_numbers`** (…4524), which routes to
  `server225`: with only `voice_agent_230` in the peers file the test call failed before dialing (`sip.peer_unknown`,
  workflow 56). The test call creates its Dograh run before the routing check: run 37939 is `completed` with tags
  `not_connected`, `telephony_failed` (no `sip_code`), so the failed attempt is recorded, not left open.
- Every connected run logged `run.usage_cycle_missing` (org 7 has no Dograh usage cycle).

## Workflow cache (`WORKFLOW_CACHE_SECONDS`), Stages A and B (Jan 2, 12:20–12:45 IST, .88 + .82)

`neon` `d1633c5`, Rust 1.100.1, release build in `~/vaani_lab` on .88, as a second process beside production (idle:
`vaani_calls_active` 0 before every run). Postgres: the throwaway `vaani-loadtest-pg` on .88, never Dograh's. Stage C
(a real campaign: clip warm-up, per-call variables, edits within 30 s) is not run yet.

**Stage A, the Postgres tests** (`DOGRAH_TEST_DB_URL` = the load-test database, `REQUIRE_TEST_SERVICES=1`): **5 of 5
pass**: `a_campaign_is_warmed_when_it_starts_running`, `a_failed_or_partial_read_is_not_cached`,
`calls_arriving_together_share_one_read`, `loads_a_workflow_from_postgres`,
`the_workflow_cache_reuses_the_rows_and_renders_each_calls_variables`.

**Stage B, cache off against on under load.** The last gate's setup (8 workers, `MEDIA_SHARDS=auto`, `SHARD_RECEIVE=1`,
`TOKIO_ALT_TIMER=1`, `LOG_LEVEL=warn`, `NO_CALLER_AUDIO_SECONDS=0`, `LOAD_SHED_CPU_PERCENT=0`, `STT_SPEECH_ONLY` off),
`loadgen` from the same commit on .82: 1,000 calls of 60 s ± 20%, ramp 50/s, held 180 s, runs alternated. The window is
25 s to 178 s after the engine connected (after the ramp); calls = `vaani_calls_started_total` in the window; Postgres
work = `xact_commit + xact_rollback` of `pg_stat_database` (transactions, not statements).

| Run | `WORKFLOW_CACHE_SECONDS` | `source="cache"` in window | `source="db"` in window (run) | Calls | Transactions per call | `vaani_db_pool_timeouts_total` | Engine CPU in window | Setup p50 / p95 | Setup failed | Agent audio | Gaps > 60 ms, run (window) |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|
| B1 | 0 | 0 | 2,236 (3,236) | 2,236 | 9.11 | 0 | 450.5 s | 5 / 7 ms | 0 | 1.00 | 0 (0) |
| B2 | 30 | 2,211 | **5 (6)** | 2,216 | **8.17** | 0 | 456.3 s | 4 / 7 ms | 0 | 1.00 | 82 (0) |
| B3 | 0 | 0 | 2,250 (3,250) | 2,250 | 9.15 | 0 | 455.9 s | 5 / 7 ms | 0 | 1.00 | 76 (0) |
| B4 | 30 | 2,231 | **5 (6)** | 2,236 | **8.16** | 0 | 457.5 s | 4 / 7 ms | 0 | 1.00 | 51 (0) |

- **Reads:** with the cache on, one read at the start (the first 1,000 calls shared it) and one per 30 s after (5 in the
  153 s window); off, every call reads.
- **Postgres work falls by ~1 transaction per call** (9.11 / 9.15 → 8.17 / 8.16: 0.94–0.99), just under the 1–3 the
  commit expected. loadgen's workflow is the smallest case (one node, no tools, no clips); a workflow with tools and
  recordings should save more per call, not measured.
- **Calls unaffected:** 0 setup failures, agent audio 1.00 and 0 pool timeouts in all four; setup p50 4 against 5 ms,
  p95 7 either way; engine CPU equal within noise (456–458 against 451–456 CPU-s).
- **Gaps:** 0 in every window. Three runs had one burst while the ramp started (5–15 s) or at the final teardown
  (B2 82, B3 76 with the cache off, B4 51): not the cache.
- The first B3 was discarded: a stale copy of the run script started its own loadgen at 12:32, which drove B3's engine.
  B3 and B4 were rerun clean (12:36–12:45); B1 and B2 ran before it and were unaffected (0 failures, 0 media lost).

## Allocator comparison (Nov 14, development sandbox, not production)

glibc malloc (default) vs `mimalloc` 0.1 vs `tikv-jemallocator` 0.6, the same source built with a Cargo feature, 3 interleaved runs each.
Release build; loadgen with mock providers on the same 4-vCPU box (so absolute figures are optimistic); 800 concurrent calls, ramp 40/s,
40 s calls, 45 s hold, `LOG_LEVEL=warn`. "After" is RSS 12 s after the last call ended. Agent audio was 1.00 in every run.

| Allocator | Core per call | Peak RSS | RSS after the run | Gaps > 60 ms |
|---|---|---|---|---|
| glibc (default) | 0.00260 | **1,180 MB** | 526 MB | 0 |
| mimalloc | **0.00250** (-4%, in all 3 runs) | 1,688 MB (+43%) | 205 MB | 0 |
| jemalloc | 0.00260 | 1,398 MB (+18%) | **82 MB** | 578 in one run, 0 in the other two |

Reading: none wins outright. The default has the lowest peak, which is what a box must be sized for; mimalloc saves about 4% CPU for 43% more
peak memory; jemalloc gives memory back best after a burst for 18% more peak. The default stays. If engine memory after load matters more than
the peak (a box shared with other work), jemalloc is the one to retest, on the real box and with real providers. Not tested: decay tuning
(`MALLOC_CONF`), glibc's `MALLOC_ARENA_MAX`/`malloc_trim`, long steady runs.

## Allocator retest (Dec 10, Docker, not production)

After Dec 6 kept 997 MB with no calls, glibc vs `tikv-jemallocator` 0.8 (jemalloc 5.4.0, `background_threads`), built from `neon`
(`3523dfc`). Docker on a 16-CPU dev machine, the engine and loadgen in one container; 200 concurrent calls of 30 s, ramp 20/s, 120 s
of dialing (~850 calls per run), `LOG_LEVEL=warn`, load shedding off, then 120 s idle with the engine up. Two rounds, interleaved.
jemalloc's background thread was checked live, not only compiled in: 4 `jemalloc_bg_thd` threads in the running engine, and its
stats at exit print `opt.background_thread: true (background_thread: true)`.

| Run | RSS start | Peak RSS | At 0 calls | +10 s | +60 s | +120 s | Core per call | Gaps > 60 ms | Hung up by the engine |
|---|---|---|---|---|---|---|---|---|---|
| glibc 1 | 35 MB | 443 MB | 260 MB | 255 MB | 248 MB | 248 MB | 0.00706 | 504 | 0 |
| jemalloc 1 | 42 MB | 401 MB | 84 MB | 41 MB | 38 MB | 38 MB | 0.00721 (+2%) | 599 | 1 |
| glibc 2 | 32 MB | 465 MB | 286 MB | 277 MB | 268 MB | 268 MB | 0.00596 | 3 | 0 |
| jemalloc 2 | 46 MB | 407 MB | 74 MB | 46 MB | 39 MB | 39 MB | 0.00743 (+25%) | 84 | 3 |

Every run: agent audio 1.00, setup failed 0, media lost 0.

Reading: jemalloc gives memory back within ~10 s of the last call and has a 9–12% lower peak (Nov 14: +18%). But its CPU per call
and its audio gaps were higher in both rounds, and the engine hung up 1 and 3 calls (glibc 0; the cause wasn't found). The shared box
makes CPU and gaps noisy (glibc alone: 0.00596–0.00706, 3–504 gaps), yet every pairing so far, Nov 14's included, points the same way.
**glibc stays.** Next: watch two production campaigns on `neon` without a restart, to see whether glibc's retained ~1 GB is reused
(flat) or grows. Not tested: engine and generator on separate CPUs, `MALLOC_CONF` decay tuning, `malloc_trim`.

## base64-simd and simd-json vs base64 and serde_json (Nov 14, development sandbox)

**Micro-benchmarks** (a scratch crate, release build, AVX2 machine, base64 0.22 / base64-simd 0.8 / serde_json / simd-json 0.15, the work the engine does per message):

| Operation | Current | SIMD | |
|---|---|---|---|
| base64 encode, one 640 B frame (STT, 50/s per call) | 248 ns | 97 ns | 2.6x faster |
| base64 decode, 32 KB TTS chunk | 13.5 us | 3.7 us | 3.6x faster |
| STT audio message, `json!` + `to_string` | 833 ns | 970 ns (simd-json) | **slower** |
| same message with `format!` and base64-simd | | 129 ns | 6.5x faster (no JSON library) |
| TTS audio message parse (43 KB) | 4.5 us | 12.5 us (simd-json, incl. the copy it needs) | **2.8x slower** |
| STT transcript event parse (140 B) | 112 ns | 331 ns | **3x slower** |
| LLM stream chunk parse (160 B) | 172 ns | 418 ns | **2.4x slower** |

simd-json parses in place, so it needs a mutable copy of every `&str` we receive; our messages are small, which is where it loses.

**Load test** (800 concurrent calls, 3 interleaved runs per binary, the same method as the allocator test, mock providers, shared 4-vCPU box):

| Binary | Core per call (avg, min-max) | Peak RSS |
|---|---|---|
| baseline | 0.00242 (0.00224-0.00251) | 1,178 MB |
| base64-simd (STT encode, TTS decode) | 0.00237 (0.00229-0.00244) | 1,175 MB |
| simd-json (STT, TTS and LLM parsing) | 0.00234 (0.00219-0.00251) | 1,181 MB |

The three differences (2-3%) are smaller than the spread between runs of the same binary (12%): **no measurable end-to-end difference.**
At 800 calls the STT encode is 40,000 frames/s x ~150 ns saved = about 0.006 core of the ~1.9 the engine uses (0.3%); building the STT
message with `format!` would save about 0.03 core (1.5%). Neither is worth a dependency.
