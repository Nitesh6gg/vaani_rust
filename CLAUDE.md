# Vaani (Rust) — Agent Guidance

Rust port of the Go voice agent in `nitesh6gg/vaani` (see its `CLAUDE.md` and `docs/`; behaviour
should match unless this repo says otherwise). ARI telephony + AudioSocket media + Sarvam STT/TTS +
OpenAI-compatible LLM + Earshot VAD, config from Dograh's Postgres. `README.md` has status and the
to-port list.

## Layout
A Cargo workspace. `crates/` holds the libraries, in one-way layers: `metrics`, `telemetry` ← `media` ← `ai` ← `agent` ← the app
(the root package: `src/`). A lower crate never names a higher one (the compiler refuses), so the agent can't reach Dograh or telephony.
The crate roots alias their neighbours (`use vaani_media as media;`), so paths read `crate::media::Frame` everywhere.
- `src/ari/` — events WebSocket + REST (`mod.rs`; its REST client has a 30 s TCP keepalive, its events WebSocket a 30 s ping), per-call lifecycle (`manager/`: `mod.rs` the
  event dispatcher and shutdown, `answer.rs` ringing → answered, `call.rs` bridge + agent + backstop, `teardown.rs`, `transfer.rs`; tests by topic in `manager/tests/`)
- `crates/media/src/` — AudioSocket codec, per-call reader/writer tasks + pacer (`call.rs`), port pool, `g711.rs` (G.711 and the 8 ↔ 16 kHz resampler, used by direct SIP and `NARROWBAND`), `conntrack.rs` (logs on the first
  call whether the kernel's conntrack tracks the audio; RUNBOOK "Connection tracking for audio")
- `crates/ai/src/` — `stt.rs`, `tts.rs`, `llm.rs`, `chunker.rs`
- `crates/agent/src/` — `handler/` (the per-call state machine: `mod.rs` the tick and events, `listening.rs`, `speaking.rs`,
  `interrupt.rs`, `timers.rs`, `turn.rs`), `vad.rs` (Earshot), `workflow.rs`, `backchannel.rs`,
  `calllog.rs` (Dograh's call-history events + summary), `recorder.rs` (mono mix + WAV), `recordings.rs` (`●`/`▸` reply router),
  `shards.rs` (media shards, `MEDIA_SHARDS`: N tasks with one 20 ms clock each stepping their calls; `Runner` picks shards or a task per call, and the `MediaMode`: with `SHARD_RECEIVE=1` the shard also reads each call's socket),
  `amd.rs` (answering-machine detection on outbound calls, `AMD`/`AMD_LLM`: phrases, plain answers, an optional LLM classifier; acts only where
  the workflow's Dograh "Voicemail Detection" is on),
  `talker.rs` (the talker gate, `BARGE_IN_TALKER_GATE`: this caller's own speech level, against which background voices are judged; `examples/talker_sim.rs` replays it on labelled `RECORD_CALLER_DIR` recordings)
- `src/dograh/` — Postgres reads: `store.rs`, `workflow.rs`, `services.rs`, `tools.rs`, `template.rs`;
  writes: `run.rs` (`workflow_runs`); MinIO: `storage.rs` (SigV4), `recordings.rs` (clips via ffmpeg)
- `src/campaign/` — outbound campaigns (`docs/architecture/OUTBOUND.md`): `runner.rs` the dialer, `limiter.rs` Redis counters, `testcall.rs`;
  `src/ari/outbound.rs` is `Manager::dial` (ARI only); `src/dograh/campaign.rs`/`outbound.rs` its tables
- `src/sip/` — direct SIP outbound (`TELEPHONY=sip`, no Asterisk; `docs/operations/RUNBOOK.md`): `mod.rs` the rsipstack endpoint, `dial.rs`
  the `SipPlacer` (INVITE → agent → BYE), `invite.rs` INVITE/SDP, `media.rs` RTP ↔ 640-byte frames, `arrival.rs` how the RTP arrived (jitter, loss, lateness; measured only, `RTP_MEASURE=1`), `status.rs`, `peers.rs`
- `src/load.rs` — CPU guard (`LOAD_SHED_CPU_PERCENT`): refuse *new* calls while the machine is over the limit; `src/ari/sweep.rs` —
  hangs up channels of our Stasis app that nothing tracks (`ORPHAN_SWEEP_SECONDS`)
- `crates/telemetry/` — OTLP logs and traces (`OTEL_EXPORTER_OTLP_ENDPOINT`): a `call` span per call (the call's trace id is the `trace_id`
  on its log lines), `llm.request` child spans; no-op when unset. Spans are `tracing` spans exported by `tracing-opentelemetry` (its layer sees
  spans only, and the log filters are per layer, so `LOG_LEVEL` never hides them); the log lines go through our own layer, keyed by `call_id`
  (a call's lines are written from many tasks that are in no span). Time is `jiff` (`Timestamp`; zones from its bundled tz database)
- `src/bin/loadgen.rs` — load generator: fake Asterisk (ARI + AudioSocket callers) and mock STT/TTS/LLM (`docs/performance/LOADTEST.md`)
- `src/callagent.rs` — builds a call's agent from Dograh; `crates/testkit/` — mock Sarvam/LLM/MinIO servers (a dev-dependency only);
  `crates/metrics/` — the `/metrics` counters

## Invariants (from the Go repo; where they live here)
1. **20ms pacer**: `media::call::new_ticker()` — `tokio::time::interval` with `MissedTickBehavior::Skip`
   (coalesces after a stall). Never `sleep(20ms)` loops, never the default `Burst`.
2. **Media = ARI externalMedia over AudioSocket** (`transport=tcp`, `slin16`). RTP is out of scope.
3. **No allocation per frame**: frames are `Frame = [u8; 640]` moved by value.
4. **Two tasks per call** (reader, writer) joined to the agent by bounded channels (agent audio out: cap 5; caller audio in:
   cap 50, and the agent's tick takes EVERY frame waiting, `Agent::hear_late`, never one per tick) — or, with `MEDIA_SHARDS>0`,
   **one reader task per call, and its media stepped by a shard** (one 20 ms interval per shard, `crates/agent/src/shards.rs`;
   the frame goes out from the shard's tick through a non-blocking `FrameSink`, no writer task) — or, with `MEDIA_SHARDS>0`
   and `SHARD_RECEIVE=1`, **no task per call for media**: the shard reads each call's own socket without blocking
   (`FrameSource`, the socket out of tokio's epoll) and writes its frame on the same tick; never a task per frame.
5. **One shared HTTP client** (`ai::llm::http()`, HTTP/2, 200 idle/host). No per-request clients.
6. **One ARI WebSocket per process** (`ari::run_events`).
7. **Barge-in = 5 cuts, only once CONFIRMED** (`Agent::confirm_interruption` → `cut_reply`): stop feeding
   the queue, cancel the turn (LLM), close the TTS connection, flush the queue; STT stays fed always. A
   detected interruption only *pauses* (`paused`); no transcript + 1.2s quiet (`FALSE_INTERRUPTION`) resumes from the sentence start, and a bare
   acknowledgement ("जी", "ok") arriving over a paused reply resumes it at once.
8. **slin16 inside the engine.** With `NARROWBAND` a network leg carries 8 kHz, resampled at the edge (`crates/media/src/g711.rs`). 9. **One media socket per call, bound BEFORE Asterisk is told the address**
   (`Manager::setup`; the manager test connects immediately after the externalMedia request returns).
10. n/a (RTP). 11. **AudioSocket frame = ONE write** (`audiosocket::write_frame`, 643-byte buffer).

## Conventions
- **An inbound caller is answered only when the agent is ready** (`Manager::setup`): workflow loaded and STT open first (the caller rings),
  then a setup turn at Asterisk (`MAX_CONCURRENT_SETUPS`), then `answer`. The whole wait is bounded by `ANSWER_WAIT_SECONDS`; past it, or on
  any failure before the answer, the caller is refused with `hangup_reason("congestion")`, never answered late. Outbound calls are already answered.
- **Every HTTP client and provider WebSocket sends `ai::USER_AGENT`** (`Rust-http-client/1.1`): reqwest sends none, and Bifrost names the app from it.
  A new client gets `.user_agent(crate::ai::USER_AGENT)`.
- **Provider WebSockets open through `ai::ws_connect`**, which uses one TLS setup built once (`ai::tls_connector`): left to
  itself tokio-tungstenite reads and parses the system CA bundle on every connection (~2 ms CPU and a file descriptor).
- Dograh queries: `use super::store::Cached` wherever `db.query(...)` is called, so statements are prepared once per
  connection (tokio-postgres's own `query(&str)` is two round trips). The dialer's pre-dial read is one query, `Store::dial_check`.
- **A pooled Postgres connection (`Store::db()`) is held for statements only**: never across a MinIO transfer, an LLM call, a clip
  download, or while asking for a second connection (`finish_run` releases it before uploads; `workflow` before loading clips).
  A pool whose connections are all held by tasks that want another never recovers; `for_test_pool` (pool of 1-2) reproduces it.
- **Post-call work is bounded** (`Manager::record_run`, `POST_CALL_WORKERS`): at most that many ended calls write their Dograh
  record at once; shutdown waits `SHUTDOWN_WAIT_SECONDS` for them. New per-call work after teardown goes through the same pool.
- Errors: `anyhow` with `.context()`, never panic in the request path. Logging: `tracing`, `call_id` on
  every call line, an `event` field (`turn.user`, `call.summary`, …). INFO tells the call's story; detail is DEBUG.
- **A change to the media path or the runtime ships behind a setting whose default is today's behaviour** (`TOKIO_ALT_TIMER`,
  `MEDIA_SHARDS`, both 0), with a README row, until a load gate and real calls have passed with it on.
- Edition 2024: `gen` is reserved — use `generation`.
- Tests: a behaviour that matters gets a test that fails if it breaks. Provider behaviour is tested against
  `testkit` mocks speaking the real protocol; Postgres tests are gated on `DOGRAH_TEST_DB_URL`, Redis ones on `REDIS_TEST_URL`;
  they skip when unset unless `REQUIRE_TEST_SERVICES` is set (CI), when a missing URL fails the run. Wait for results by polling, never a fixed sleep.
- A test-only helper that another crate's tests need goes behind that crate's `testing` feature
  (`#[cfg(any(test, feature = "testing"))]`), switched on in the user's `[dev-dependencies]`; plain `#[cfg(test)]` is invisible across crates.
  Library versions live once, in the root `[workspace.dependencies]`.
- `cargo fmt` (140 cols), `cargo clippy --all-targets` (at the root: every crate) clean before committing.
