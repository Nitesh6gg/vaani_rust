# Narrowband Stage 1 (Asterisk + TTS legs) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Behind `NARROWBAND=asterisk,tts` (empty by default), carry 8 kHz audio between Asterisk and the engine and from
Sarvam TTS to the engine, while the engine inside stays 16 kHz.

**Architecture:** The G.711 codec and the 8↔16 kHz half-band resampler move from `src/sip/g711.rs` to `crates/media`.
The AudioSocket reader upsamples 320-byte frames into the usual 640-byte `Frame`; the writer and `SocketSink` downsample
on the way out. The TTS client asks Sarvam for 8 kHz μ-law and turns it into 16 kHz PCM before the agent sees it.

**Tech Stack:** Rust 2024, tokio, tokio-tungstenite; no new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-29-narrowband-design.md` (approved Dec 29). Stage 1 only: §5.1–5.3, 5.5–5.7, §7 Stage 1, §8 without the STT test.

**Base:** branch from `origin/neon`. Work on a new branch `narrowband`.

**Precondition (spec §7 Stage 0):** Tasks 2–3 (the Asterisk leg) start once the server agent has reported item 1 (which
kind byte and size Asterisk 20.19 (production) sends for `format=slin`, and whether it plays kind 0x10 / 320 bytes). Task 4 (TTS) starts
once it has reported item 3 (Sarvam accepts `speech_sample_rate=8000` + `output_audio_codec=mulaw`; raw bytes or a header).
Task 1 needs neither. If the answers differ from the spec's expectation, follow the spec's stated fallback (§5.3, §7) and
ledger it.

## Global Constraints

- Default (`NARROWBAND` unset or empty) is byte-for-byte today's behaviour: `format: "slin16"`, kind 0x12 frames, TTS config `speech_sample_rate: "16000"`, `output_audio_codec: "linear16"`.
- `NARROWBAND` accepts `""` or a comma list of `asterisk`, `tts`. `stt` and `all` are refused at start in Stage 1 (message names Stage 2). Any other word is an error.
- Engine inside unchanged: `Frame = [u8; 640]` slin16 everywhere past the reader and before the writer; VAD, talker gate, recorder (16 kHz WAV), clips untouched.
- With the Asterisk leg off, a 320-byte audio frame is `BadAudio` as today.
- No allocation per frame (invariant 3). A narrowband AudioSocket frame is ONE write of 3 + 320 bytes, kind `0x10` (invariant 11).
- No new crates or dependencies. `cargo fmt` (140 cols) and `cargo clippy --all-targets -- -D warnings` clean at the root.
- Tests poll, never fixed sleeps. Postgres-gated tests need `DOGRAH_TEST_DB_URL`.
- Commit messages end with the session's attribution lines; no model names.

## Review Focus

- A narrowband call whose Asterisk sends kind 0x12 (or 0x11) with 320 bytes: heard as 8 kHz audio, not dropped (Task 1 test).
- A narrowband call whose Asterisk ignores `format=slin` and sends 640-byte frames: heard as today, not dropped (Task 1 and Task 2 tests).
- Narrowband frames must count as caller audio (`packets_in`, `caller_frame()`), or the dead-media check ends a live call after `MEDIA_DEAD_TIMEOUT` (Task 2 test).
- Sarvam answering a sentence with `error` instead of `final`: the μ-law tail left in the carry is emitted and attributed before the request is popped, never glued to the next sentence (Task 4 test).
- A partial socket write of a narrowband frame in `SocketSink`: the remaining bytes of the 323-byte frame are flushed, not 643 (Task 2 test).

---

### Task 1: G.711 and the resampler move to `crates/media`; the AudioSocket codec reads 8 kHz frames

**Files:**
- Move: `src/sip/g711.rs` → `crates/media/src/g711.rs` (`git mv`, then fix paths)
- Modify: `crates/media/src/lib.rs` (`pub mod g711;`), `src/sip/mod.rs` (`pub use crate::media::g711;` in place of `pub mod g711;`), `src/sip/media.rs` (imports only)
- Modify: `crates/media/src/audiosocket.rs`

**Interfaces:**
- Produces (in `vaani_media::g711`): everything it has today (`ulaw_decode`, `alaw_decode`, `ulaw_encode`, `alaw_encode`, `Upsampler`, `Downsampler`), plus
  - `pub const NARROW_SIZE: usize = 320;` and `pub type NarrowFrame = [u8; NARROW_SIZE];` (20 ms of 8 kHz s16le)
  - `impl Upsampler { pub fn frame(&mut self, n: &NarrowFrame) -> Frame }` (s16le bytes in and out, via `process`)
  - `impl Downsampler { pub fn frame(&mut self, f: &Frame) -> NarrowFrame }`
- Produces (in `vaani_media::audiosocket`):
  - `pub const KIND_SLIN: u8 = 0x10;` and `pub const KIND_SLIN12: u8 = 0x11;` (`KIND_SLIN16 = 0x12` stays)
  - `Inbound::Audio8(NarrowFrame)` (new variant)
  - `pub async fn read_frame<R>(r: &mut R, narrow: bool) -> io::Result<Inbound>` and `pub fn parse(buf: &[u8], narrow: bool) -> Option<(Inbound, usize)>`
  - Rule with `narrow == false`: exactly today's. With `narrow == true`: kind 0x10/0x11/0x12 with 320 bytes → `Audio8`, with 640 → `Audio`, other length → `BadAudio(len)`; other kinds as today.

- [ ] **Step 1: Move the file and keep the build green**

`git mv src/sip/g711.rs crates/media/src/g711.rs`; fix `use` lines (`super::FRAME_SIZE` etc. now `crate::`). Every existing `g711` test moves with it.
Run: `cargo test -p vaani-media g711 && cargo test --bin vaani sip::`
Expected: all pass, same count as before the move.

- [ ] **Step 2: Write the failing tests**

In `crates/media/src/g711.rs` tests:
```rust
#[test]
fn a_tone_keeps_its_level_through_down_and_up() {
    // 1 kHz sine at -12 dBFS, 50 frames; skip the first 2 frames (filter warm-up).
    let (mut down, mut up) = (Downsampler::new(), Upsampler::new());
    let out: Vec<Frame> = tone_frames(1000.0, 50).iter().map(|f| up.frame(&down.frame(f))).collect();
    let db = |fs: &[Frame]| 20.0 * (fs.iter().map(crate::rms).sum::<f64>() / fs.len() as f64 / 32768.0).log10();
    assert!((db(&out[2..]) - db(&tone_frames(1000.0, 50)[2..])).abs() < 0.5);
}
#[test]
fn frame_helpers_are_byte_frames() {
    let mut down = Downsampler::new();
    assert_eq!(down.frame(&crate::SILENCE), [0u8; NARROW_SIZE]);
    assert_eq!(Upsampler::new().frame(&[0u8; NARROW_SIZE]), crate::SILENCE);
}
```
(`tone_frames` is a test helper you write; `crate::rms` is the existing `lib.rs` function — use whatever its real return type is.)

In `crates/media/src/audiosocket.rs` tests:
```rust
#[test]
fn narrow_calls_take_320_byte_audio_of_any_audio_kind() {
    for kind in [KIND_SLIN, KIND_SLIN12, KIND_SLIN16] {
        let wire = framed(kind, &[7u8; 320]);
        assert_eq!(parse(&wire, true), Some((Inbound::Audio8([7u8; 320]), 323)));
    }
    assert_eq!(parse(&framed(KIND_SLIN, &[1u8; 640]), true).unwrap().0, Inbound::Audio([1u8; 640]));
    assert_eq!(parse(&framed(KIND_SLIN16, &[0u8; 500]), true).unwrap().0, Inbound::BadAudio(500));
}
#[test]
fn wide_calls_keep_todays_rules() {
    assert_eq!(parse(&framed(KIND_SLIN16, &[0u8; 320]), false).unwrap().0, Inbound::BadAudio(320));
    assert_eq!(parse(&framed(KIND_SLIN, &[0u8; 320]), false).unwrap().0, Inbound::Control(KIND_SLIN, vec![0u8; 320]));
}
#[tokio::test]
async fn read_frame_follows_the_same_rules() {
    // the two cases above through read_frame(&mut &wire[..], narrow), both values of narrow
}
#[tokio::test]
async fn a_narrow_write_is_one_323_byte_frame() {
    let mut wire = Vec::new();
    let mut scratch = [0u8; HEADER_SIZE + FRAME_SIZE];
    write_frame(&mut wire, &mut scratch, KIND_SLIN, &[3u8; 320]).await.unwrap();
    assert_eq!(wire.len(), 323);
    assert_eq!(&wire[..3], &[0x10, 0x01, 0x40]);
}
```
(`framed(kind, payload)` builds `kind | len BE | payload`; one may already exist in `call.rs` tests — reuse or copy it.)

- [ ] **Step 3: Run them to verify they fail**

Run: `cargo test -p vaani-media`
Expected: compile errors (`frame`, `NARROW_SIZE`, `KIND_SLIN`, `Audio8`, the `narrow` argument don't exist).

- [ ] **Step 4: Implement**

Add the constants, `Audio8`, the `narrow` parameter and the helpers per the Interfaces block. `read_frame` reads a 320-byte payload into a stack `[u8; 320]`, as it does for 640 today (no `Vec` for audio). Update every caller to pass `false` for now (`call.rs` reader and `SocketSource`, test helpers in `e2e_tests.rs`, `src/ari/manager/tests/*`, loadgen if it uses them); Task 2 makes the reader pass the call's value.

- [ ] **Step 5: Run the tests to verify they pass**

Run: `cargo test -p vaani-media && cargo test --workspace --no-run`
Expected: pass; the workspace builds.

- [ ] **Step 6: Commit**

```bash
git add -A crates/media src/sip
git commit -m "media: G.711 and the 8/16 kHz resampler move to the media crate; AudioSocket parses 8 kHz frames on narrowband calls"
```

---

### Task 2: A call's media reads and writes 8 kHz on the Asterisk leg

**Files:**
- Modify: `crates/media/src/call.rs`
- Modify: callers of `call::spawn` (`src/ari/manager/call.rs:112`, `crates/agent/src/e2e_tests.rs` `receive_media`)

**Interfaces:**
- Consumes: Task 1's `audiosocket::{parse, read_frame, KIND_SLIN, Inbound::Audio8}`, `g711::{Upsampler, Downsampler, NarrowFrame}`.
- Produces: `pub fn spawn(call_id: String, stream: TcpStream, dead_after: Duration, cancel: CancellationToken, mode: MediaMode, narrow: bool) -> MediaIo`.
  With `narrow`, in all three modes (Tasks, Direct, Receive):
  - inbound `Audio8` is upsampled with ONE `Upsampler` per call (owned by `read_loop` or `SocketSource`) and handled exactly as `Audio` is (same counters: `packets_in`, `caller_frame()`, `AUDIOSOCKET_FRAMES_IN`; `AUDIOSOCKET_BYTES_IN` adds the real payload size, 320);
  - outbound frames are downsampled with ONE `Downsampler` per call (owned by the writer task or `SocketSink`) and written as kind `KIND_SLIN`, 320 bytes, one write;
  - a 640-byte inbound frame is still heard (Review Focus 2).
  Without `narrow`: today's behaviour. The manager passes `false` until Task 3.

- [ ] **Step 1: Write the failing tests** (in `call.rs` tests, beside the existing socket tests; one per mode where the existing tests have one per mode)

```rust
#[tokio::test]
async fn a_narrow_call_hears_8khz_frames_as_16khz_and_sends_8khz() {
    // For each MediaMode: spawn(..., narrow = true) over a loopback pair. Far end writes 10 frames of a 1 kHz tone
    // at 8 kHz (KIND_SLIN, 320 bytes). Poll read_frames until 10 frames arrive; each is 640 bytes, the last 8 have
    // rms within 1 dB of the same tone at 16 kHz. Then send 5 agent frames; the far end reads 5 frames with
    // header [0x10, 0x01, 0x40] and 320-byte payloads (plus filler silence frames, same shape).
}
#[tokio::test]
async fn narrow_frames_count_as_caller_audio() {
    // narrow = true, dead_after = 200 ms, Tasks mode. Far end writes a 320-byte frame every 20 ms for 600 ms.
    // stats.packets_in >= 25, and `closed` is NOT cancelled at 600 ms (the dead check saw caller frames).
}
#[tokio::test]
async fn a_narrow_call_still_hears_640_byte_frames() {
    // narrow = true; far end writes KIND_SLIN16 640-byte frames; they arrive unchanged; stats.malformed == 0.
}
#[test]
fn a_partial_write_of_a_narrow_frame_flushes_the_rest_of_323_bytes() {
    // Like the existing SocketSink partial-write test, with narrow on and a writer that takes 100 bytes:
    // the flushed remainder is 223 bytes and the far end parses one whole KIND_SLIN frame.
}
```
Add `narrow: false` to the existing `spawn` calls; they must keep passing unchanged.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p vaani-media call::`
Expected: compile error (`spawn` takes 5 arguments), then, once the argument exists, the four tests fail.

- [ ] **Step 3: Implement** per the Interfaces block. The resampler state is a field (`Option<Upsampler>` / `Option<Downsampler>`, `Some` when narrow), never created per frame. `SocketSource::parse` passes `narrow` to `audiosocket::parse`; its "frame too big for `buf`" branch treats `KIND_SLIN`/`KIND_SLIN12` like `KIND_SLIN16` when narrow.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p vaani-media && cargo test -p vaani-agent e2e`
Expected: pass.

- [ ] **Step 5: Commit**

```bash
git add -A crates/media crates/agent src/ari
git commit -m "media: narrowband calls read and write 8 kHz AudioSocket frames, resampled at the edge"
```

---

### Task 3: `NARROWBAND` setting; the manager asks Asterisk for 8 kHz

**Files:**
- Modify: `src/config.rs`, `src/main.rs` (`media.mode` log), `src/ari/mod.rs` (`external_media_audiosocket`), `src/ari/manager/answer.rs:173`, `src/ari/manager/call.rs:112`
- Test: `src/config.rs` tests, `src/ari/manager/tests/call.rs`
- Docs: `README.md` (settings table row), `CLAUDE.md` (invariant 8 wording, the `g711.rs` line moves from `src/sip/` to `crates/media/src/`)

**Interfaces:**
- Produces: `#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)] pub struct Narrowband { pub asterisk: bool, pub tts: bool }` in `src/config.rs`, with `impl Display` giving `"asterisk,tts"`, `"asterisk"`, `"tts"` or `""`; `Config.narrowband: Narrowband`; `fn parse_narrowband(v: &str) -> Result<Narrowband>`.
- Produces: `pub async fn external_media_audiosocket(&self, channel_id: &str, external_host: &str, uuid: &str, narrow: bool) -> Result<()>` — `"format": if narrow { "slin" } else { "slin16" }`.
- Consumes: Task 2's `spawn(..., narrow)`; the manager passes `self.cfg.narrowband.asterisk` to both.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn narrowband_parses_the_stage_1_legs() {
    assert_eq!(parse_narrowband("").unwrap(), Narrowband::default());
    assert_eq!(parse_narrowband("asterisk").unwrap(), Narrowband { asterisk: true, tts: false });
    assert_eq!(parse_narrowband(" tts , asterisk ").unwrap(), Narrowband { asterisk: true, tts: true });
    assert_eq!(Narrowband { asterisk: true, tts: true }.to_string(), "asterisk,tts");
    for refused in ["stt", "all", "asterisk,stt"] {
        assert!(parse_narrowband(refused).unwrap_err().to_string().contains("Stage 2"), "{refused}");
    }
    assert!(parse_narrowband("asterix").is_err());
}
```
In `src/ari/manager/tests/call.rs`, beside the existing test that plays Asterisk (reads `ext` from `mock_ari`'s receiver, connects, sends the UUID frame, streams frames):
```rust
// narrowband_call_asks_for_slin_and_hears_8khz_frames (gated like its neighbour on DOGRAH_TEST_DB_URL):
// guard_mgr with cfg.narrowband.asterisk = true. assert_eq!(ext["format"], "slin");
// stream KIND_SLIN 320-byte frames; the agent answers (existing wait_for on the logged REST lines);
// frames read back from the engine have kind 0x10 and 320 bytes.
// And in the existing default-config test: assert_eq!(ext["format"], "slin16");
```

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test --bin vaani config:: ari::manager::tests::call` (with `DOGRAH_TEST_DB_URL` set)
Expected: compile errors, then failures.

- [ ] **Step 3: Implement.** `NARROWBAND` read with `get("NARROWBAND", "")`. Refusal message: `config: NARROWBAND={v:?}: the stt leg is Stage 2 and not built yet; use asterisk and/or tts`. `media.mode` gains `narrowband = %cfg.narrowband`. With `TELEPHONY=sip`, the `asterisk` leg has no effect (no AudioSocket); say so in the README row, no code.

README row: `| NARROWBAND | (empty) | 8 kHz on network legs: asterisk (AudioSocket slin), tts (Sarvam 8 kHz μ-law); the engine stays 16 kHz inside. Off until the load gate and real calls pass |`.
CLAUDE.md invariant 8: `**slin16 inside the engine.** With NARROWBAND a network leg carries 8 kHz, resampled at the edge (crates/media/src/g711.rs).`

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test --bin vaani config:: ari::`
Expected: pass.

- [ ] **Step 5: Commit**

```bash
git add src/config.rs src/main.rs src/ari README.md CLAUDE.md
git commit -m "NARROWBAND=asterisk: ask Asterisk for 8 kHz AudioSocket audio"
```

---

### Task 4: TTS leg: 8 kHz μ-law from Sarvam, 16 kHz PCM to the agent

**Files:**
- Modify: `crates/ai/src/tts.rs`, `crates/testkit/src/lib.rs` (`mock_tts`), `src/callagent.rs`, every `TtsConfig { .. }` literal (`crates/agent/src/e2e_tests.rs` ×2, `crates/agent/src/handler/mod.rs` `tts_cfg`, the `tts.rs` test)

**Interfaces:**
- Consumes: `vaani_media::g711::{ulaw_decode, ulaw_encode, Upsampler}`; Task 3's `Config.narrowband.tts`.
- Produces: `TtsConfig.narrowband: bool`. With it, the config message carries `"speech_sample_rate": "8000"` and `"output_audio_codec": "mulaw"`; without it, today's `"16000"` / `"linear16"`.
- Produces (private to `tts.rs`): `struct Narrow { up: Upsampler, carry: [i16; 160], carried: usize }` with
  - `fn push(&mut self, mulaw: &[u8], out: &mut Vec<u8>)` — decodes each byte into `carry`; every full 160 samples → `up.process` → 640 s16le bytes appended to `out`;
  - `fn flush(&mut self, out: &mut Vec<u8>)` — if `carried > 0`, pads with zeros to 160, emits 640 bytes, resets `carried`.
  One `Narrow` per connection, owned by `run` and passed to `handle` as `Option<&mut Narrow>`. On an `audio` message: `push`, emit `TtsEvent::Audio` with the 16 kHz bytes (skip the event if empty). On `final` AND on `error`: `flush` and emit the tail with the CURRENT attribution (`book.attribute()`) BEFORE `on_final()` pops the request.
- Produces (testkit): `mock_tts` records the config message in `TtsLog.config: Mutex<Option<serde_json::Value>>`; when it asked `mulaw` at `"8000"`, each reply is `frames * 160` μ-law bytes of the same tone (`ulaw_encode(TONE)`), base64, instead of 16 kHz PCM.

- [ ] **Step 1: Write the failing tests** (in `tts.rs` tests)

```rust
#[test]
fn narrow_turns_odd_mulaw_chunks_into_whole_16khz_blocks() {
    let mulaw: Vec<u8> = (0..441).map(|i| ulaw_encode(tone_sample(i))).collect(); // 1 kHz at 8 kHz
    let (mut n, mut out) = (Narrow::new(), Vec::new());
    for chunk in [&mulaw[..101], &mulaw[101..434], &mulaw[434..]] { n.push(chunk, &mut out); }
    assert_eq!(out.len(), 2 * 640); // 441 samples = 2 whole blocks + 121 carried
    n.flush(&mut out);
    assert_eq!(out.len(), 3 * 640);
    // No join artefact: within the first 2 blocks (past 1 ms warm-up), no step between adjacent samples is larger
    // than 1.5 × the largest step of a clean 1 kHz sine at the same level at 16 kHz.
}
#[tokio::test]
async fn narrowband_tts_asks_for_8khz_mulaw_and_delivers_16khz() {
    // mock_tts(10); connect with narrowband: true; speak("नमस्ते", 1).
    // log.config: data.speech_sample_rate == "8000", data.output_audio_codec == "mulaw".
    // Sum of Audio pcm lengths before Done == 10 * 640 (10 frames of 8 kHz → 10 frames of 16 kHz).
}
#[tokio::test]
async fn the_tail_is_flushed_with_its_own_request_on_final_and_on_error() {
    // Drive `handle` directly with a Book holding two requests (req 1 "a", req 2 "b"):
    // audio of 200 μ-law bytes, then `final` → events: Audio(640 bytes, req 1), Audio(640 bytes, req 1), then req 1's Done-side events.
    // Then audio of 50 bytes, then an `error` message → Audio(640 bytes, req 2) before req 2 is popped.
}
#[tokio::test]
async fn wideband_tts_config_is_unchanged() {
    // narrowband: false → speech_sample_rate "16000", output_audio_codec "linear16", audio passed through as today.
}
```

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p vaani-ai tts::`
Expected: compile errors (`narrowband`, `Narrow`, `TtsLog.config`).

- [ ] **Step 3: Implement** per the Interfaces block. `callagent.rs` sets `narrowband: cfg.narrowband.tts`. If Stage 0 reported a WAV header on μ-law chunks, strip a leading `RIFF…data` header per chunk in `push`'s caller and ledger it.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p vaani-ai && cargo test -p vaani-agent`
Expected: pass.

- [ ] **Step 5: Commit**

```bash
git add -A crates/ai crates/testkit crates/agent src/callagent.rs
git commit -m "NARROWBAND=tts: Sarvam TTS at 8 kHz mu-law, upsampled to 16 kHz before the agent"
```

---

### Task 5: End to end, load generator, docs

**Files:**
- Modify: `crates/agent/src/e2e_tests.rs`, `src/bin/loadgen.rs`
- Docs: `docs/operations/RUNBOOK.md`, `docs/performance/LOADTEST.md`, `docs/performance/BENCHMARK.md`

**Interfaces:**
- Consumes: `spawn(..., narrow)` (Task 2), `TtsConfig.narrowband` and `mock_tts` μ-law mode (Task 4).
- Produces: `RigMedia::ReceiveNarrow` (or a `narrow: bool` beside `RigMedia::Receive`) in the e2e rig: `receive_media` spawns with `narrow = true`, its far end writes `KIND_SLIN` frames (the rig's 16 kHz caller frames downsampled with a `Downsampler`) and upsamples what it reads back; the rig's `TtsConfig.narrowband = true`.

- [ ] **Step 1: Write the failing test**

```rust
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn narrowband_call_matches_a_wideband_one() {
    // Like receive_mode_summary_matches_run_mode: scripted_call(RigMedia::Receive) vs scripted_call(RigMedia::ReceiveNarrow).
    // Same end_reason, user_turns, agent_replies, barge_ins (the script includes a barge-in), nodes_visited, event kinds;
    // event offsets within 40 ms. The narrow call's recording WAV header says 16000 Hz.
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `cargo test -p vaani-agent narrowband_call_matches`
Expected: compile error (`ReceiveNarrow`).

- [ ] **Step 3: Implement** the rig variant. Loadgen: the fake Asterisk stores the externalMedia `format`; `stream` sends `KIND_SLIN` 320-byte frames when it is `"slin"` and counts inbound `KIND_SLIN` frames as `frames_in` (same `GAP` check); `serve_tts` reads the config message and answers 100 frames of 8 kHz μ-law (`ulaw_encode(1000)`, 16,000 bytes) when it asked `mulaw`. No new loadgen flag: it follows what the engine asks.

Docs:
- RUNBOOK: "Narrowband legs": what `NARROWBAND` does; how to see a call's legs (`media.mode` line at start; `tcpdump -c 5` on the AudioSocket port shows 323-byte frames); turning it off is unsetting it and restarting.
- LOADTEST: run the engine with `NARROWBAND=asterisk,tts`; loadgen needs nothing.
- BENCHMARK: an empty "Narrowband, Gate B" section header with what to record (spec §7 Gate B list), filled by the operator.

- [ ] **Step 4: Run the whole suite**

Run: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --workspace` (Postgres and Redis up, `DOGRAH_TEST_DB_URL`, `REDIS_TEST_URL` set)
Expected: clean, all pass. Then `cargo run --release --bin loadgen -- --help` still works, and a 20-call loadgen run against an engine with `NARROWBAND=asterisk,tts` shows `gaps 0` and nonzero `frames_in`.

- [ ] **Step 5: Commit**

```bash
git add -A crates/agent src/bin/loadgen.rs docs
git commit -m "narrowband: end-to-end test, loadgen follows the engine's format, runbook and load-test docs"
```

---

## After the plan (operator, not this plan)

Gate B (ladder, spec §7) and Gate C (20 real calls) with `NARROWBAND=asterisk,tts`; then the owner decides the default.
Stage 2 (the `stt` leg and Gate A) is a separate plan, written only if the owner asks for it after Gate B.
