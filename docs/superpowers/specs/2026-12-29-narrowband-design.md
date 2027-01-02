# Narrowband (8 kHz) network legs — design

Status: design, for the owner's approval. Builder-checked Dec 29. Asked for on Dec 28 after the load ladder's 3,500-call step collapsed on a 1 Gbit
link between .88 and .131.

## 1. Why

Every call reaching us is 8 kHz audio: both trunks offer only G.711 (PCMU/PCMA, `src/sip/fixtures/*.invite`). Yet three
of our network legs carry 16 kHz:

| Leg | Today | Per call |
|---|---|---:|
| Asterisk ↔ engine | AudioSocket `slin16` (`src/ari/mod.rs` `external_media_audiosocket`, `format: "slin16"`) | ~0.28 Mbit/s each way |
| Engine → Sarvam STT | 16 kHz PCM, base64 in JSON (`crates/ai/src/stt.rs`, `sample_rate=16000`); with `STT_SPEECH_ONLY=1` (production) only while the caller speaks | ~0.37 Mbit/s while sent, ~0.18 averaged |
| Sarvam TTS → engine | 16 kHz `linear16`, base64 (`crates/ai/src/tts.rs`, `speech_sample_rate: "16000"`) | ~0.37 Mbit/s while speaking |

Asterisk upsamples the caller's 8 kHz to 16 kHz for us, and we send that to Sarvam. The upper half of the band is empty.
On the way back we ask Sarvam for 16 kHz, and Asterisk shrinks it to 8 kHz for the phone. Half the bytes on these legs
carry nothing the caller hears or says.

At 10,000 calls that is ~1.8 Gbit/s of upload to Sarvam (with the speech gate; ~3.7 without) plus ~1.5 Gbit/s of TTS
download while agents speak, and ~2.8 Gbit/s each way between the engines and Asterisk. The
ladder showed it: .131's ~1 Gbit path to .88 carries ~1,000–1,500 calls (`docs/performance/NETWORK.md`).

Others carry the phone call's real size: Twilio Media Streams send AI apps 8 kHz μ-law, and Sarvam documents 8 kHz STT
input and 8 kHz μ-law TTS output as its telephony settings.

## 2. Goals, non-goals, anti-goals

**Goals**
- G1: each of the three legs can carry 8 kHz instead of 16 kHz, chosen per leg, behind a setting whose default is today.
- G2: the engine inside is unchanged: 20 ms `Frame = [u8; 640]` slin16 for the VAD (Earshot accepts only 16 kHz), the talker
  gate, the recorder, clips and hold sounds. Conversion happens at the edges only.
- G3: bandwidth per call roughly halves with all three legs on (§6), on both telephony paths where the leg exists.

**Non-goals**
- Wideband callers (G.722, Opus, HD voice): no trunk offers them today. 16 kHz stays the default and the way back.
- Compressed codecs to Sarvam STT: its WebSocket takes PCM only (wav, pcm_s16le, pcm_l16, pcm_raw).
- A direct-SIP shortcut that passes Sarvam's 8 kHz straight to the RTP packetizer without the round trip through 16 kHz.
  It would save CPU, but the agent's playout queue is 16 kHz. Later, if a profile shows it.
- Self-hosted STT/TTS, cells behind Kamailio: other designs.

**Anti-goals** (a failure even if the bytes halve)
- Transcripts get worse: more wrong words, or turns ending at different times (§7 Gate A decides).
- The VAD, barge-in or talker gate behave differently (they must see the same 16 kHz they see today).
- A per-frame allocation, or a second AudioSocket write per frame (invariants 3 and 11).
- Engine CPU per call rising by more than the resampling it takes over from Asterisk (§7 Gate B).

## 3. Constraints

- CLAUDE.md invariants hold. Invariant 8 ("slin16 end to end") becomes "slin16 inside the engine; with `NARROWBAND` a
  network leg may carry 8 kHz, converted at the edge". The CLAUDE.md line is updated in the same change.
- Behind a setting, default off, README row, until a load gate and real calls pass with it on.
- No new dependencies. The resampler exists: `src/sip/g711.rs` `Upsampler`/`Downsampler`, a 31-tap half-band FIR with
  history across frames, already in production on every direct-SIP call. Its cost is already in the SIP bench figures
  (4.1 cores at 3,000 calls, shard receive).

## 4. Approaches considered

1. **All legs at once, one switch.** Simplest. But the STT leg carries the only real risk (accuracy), and it would hold
   back the two legs that are pure wins.
2. **Per-leg list, one setting** (chosen). `NARROWBAND=asterisk,stt,tts` (any subset, or `all`). One README row, one log
   field. **Built in two stages (our call):** Stage 1 is the `asterisk` and `tts` legs, which carry no accuracy risk and
   most of the bytes. The `stt` leg, with the harness its accuracy gate needs (§7 Gate A), is Stage 2: a separate plan,
   written only if the owner wants it once Stage 1's numbers are in. With the speech gate already halving the STT upload,
   the `stt` leg saves ~0.9 Gbit/s at 10,000 calls, and it is the only leg that can hurt transcripts.
3. **Engine at 8 kHz inside.** Halves internal CPU too, but Earshot needs 16 kHz, and the recorder, clips and talker gate
   would all change. Far bigger, for no network gain.

## 5. Design

### 5.1 Setting

`NARROWBAND`: empty (default) or a comma list of `asterisk`, `stt`, `tts`, or `all`. An unknown word is a start-up error
(as `parse_talker_gate`). Logged at start in `media.mode` as `narrowband="asterisk,stt"`. Carried as
`Narrowband { asterisk: bool, stt: bool, tts: bool }` in `Config`, and per leg into the configs that need it
(`SttConfig.narrowband`, `TtsConfig.narrowband`, the manager's externalMedia request).

### 5.2 The resampler moves down a layer

`Upsampler`/`Downsampler` move from `src/sip/g711.rs` to `crates/media/src/resample.rs` (the AudioSocket code in
`crates/media` and the STT/TTS code in `crates/ai` both need them; `ai` already depends on `media`). `src/sip` uses them
from there. A pure move, with their existing tests.

### 5.3 Asterisk leg (`asterisk`, ARI only)

- The externalMedia request asks `format: "slin"` (8 kHz) instead of `"slin16"`.
- **Inbound frames are told apart by length, not kind**, and only on a call whose leg is narrowband (our call: with the
  leg off, a 320-byte frame stays `BadAudio` as today). The docs give 0x10 = 8 kHz and 0x12 = 16 kHz, but field reports
  say some Asterisk versions send 0x10 for every rate. With the leg on, an audio kind (0x10, 0x11, 0x12) with 320 bytes is
  a narrowband frame, with 640 bytes a 16 kHz frame, anything else `BadAudio`.
  `Inbound::Audio8([u8; 320])` is new; the reader upsamples it into a `Frame` with a per-call `Upsampler`, before it
  reaches the agent (the same place in task mode and in `SocketSource` for shard receive).
- **Outbound:** the writer task or the direct `FrameSink` downsamples each 640-byte frame to 320 bytes with a per-call
  `Downsampler`, and writes kind 0x10 with a 320-byte payload in ONE write (`HEADER_SIZE + 320`; invariant 11).
- Which kind Asterisk 20.19 (production; chan_sip) sends and accepts for `slin` is checked in Stage 0 (§7). If it sends 0x10 and accepts 0x10,
  the above holds. If not, the kind we write follows what it sends. If it refuses `format=slin` over AudioSocket at all,
  the `asterisk` leg is dropped from the plan (direct SIP has no such leg).
- Bridging: Asterisk now transcodes G.711 ↔ slin (8 kHz) without resampling, so its CPU per call falls.

### 5.4 STT leg (`stt`, both telephony paths; Stage 2)

- URL `sample_rate=8000`, and every audio message `"sample_rate":8000` (Sarvam: the two must match).
- `SttClient::feed` keeps taking the 16 kHz `Frame`. The STT task downsamples each frame to 160 samples with a per-call
  `Downsampler` into its existing batch buffer (3 frames per message: 960 bytes instead of 1,920). No allocation: the
  batch `Vec` and JSON `String` are reused as today.
- Downsampling a frame Asterisk or our SIP code upsampled from 8 kHz gives back the original band. The two half-band
  filters in series cost about 0.1 dB at 3.4 kHz, inaudible and below G.711's own roll-off.
- `testkit`'s mock STT reads `sample_rate` and checks each message's payload length against it, so a mismatch fails tests.

### 5.5 TTS leg (`tts`, both telephony paths)

- Config `speech_sample_rate: "8000"`, `output_audio_codec: "mulaw"` (Sarvam's telephony setting; 64 kbit/s before base64,
  a quarter of today).
- `crates/ai/src/tts.rs` decodes μ-law (the decoder moves with the resampler, or `media` gains `ulaw_decode`), upsamples in
  blocks of 160 samples with a per-connection `Upsampler`, and emits `TtsEvent::Audio` with 16 kHz PCM as today. The agent
  sees no difference.
- Sarvam's chunks are of any length: a carry buffer (fixed `[i16; 160]`) holds the remainder between chunks. At each
  `final` (Sarvam sends one per text sent, i.e. per sentence), a partial block is padded with silence and emitted (at most
  20 ms), so a sentence's tail stays attributed to its own request.
- If Stage 0 shows μ-law chunks arrive with a header (WAV) rather than raw bytes, the header is skipped per chunk. A barge-in closes the
  connection, so the carry and filter history go with it.
- Recorded clips (`src/dograh/recordings.rs`, decoded by ffmpeg at 16 kHz) are not TTS and are unchanged.
- `testkit`'s mock TTS honours `speech_sample_rate`/`output_audio_codec`: it returns μ-law at 8 kHz when asked.

### 5.6 Unchanged

Earshot VAD, the talker gate, the recorder (16 kHz WAV), clips, hold ring and beep, the call log, barge-in, direct-SIP RTP
(already G.711), billing (Sarvam bills STT by audio seconds and TTS by characters, not bytes).

### 5.7 Loadgen and docs

- `src/bin/loadgen.rs`'s fake Asterisk reads the externalMedia `format` and sends and expects 320-byte frames for `slin`.
  Its own mock TTS (`serve_tts`) follows 5.5, as does `testkit`'s `mock_tts`. The ladder can then run either way.
- README row, CLAUDE.md invariant 8 and the layout line for `resample.rs`, RUNBOOK (how to check a call's leg rates),
  BENCHMARK (the bandwidth per call at each setting).

## 6. What it saves (per call, estimated from the formats, `STT_SPEECH_ONLY=1` as in production; Gate B measures it)

| | Today | Stage 1 (`asterisk,tts`) | + Stage 2 (`all`) |
|---|---:|---:|---:|
| Engine ↔ Asterisk, each way | ~0.28 Mbit/s | ~0.15 (8 kHz payload; per-packet headers don't shrink) | ~0.15 |
| TTS from Sarvam, while speaking | ~0.37 | ~0.09 | ~0.09 |
| STT to Sarvam, averaged | ~0.18 | ~0.18 | ~0.09 |
| 10,000 calls, engines ↔ Asterisk, each way | ~2.8 Gbit/s | ~1.5 Gbit/s | ~1.5 Gbit/s |
| 10,000 calls, Sarvam (up / down while speaking) | ~1.8 / ~1.5 Gbit/s | ~1.8 / ~0.4 | ~0.9 / ~0.4 |

Direct SIP has no Asterisk leg (G.711 RTP, ~0.09 Mbit/s each way), so only the Sarvam rows apply to it.

## 7. Stages and gates

**Stage 0: confirm the facts (the server agent, with throwaway commands on .88, not committed: `curl` to ARI, a small
listener that logs each AudioSocket header and plays back test frames, `websocat`-style probes to Sarvam).** The
`asterisk` task of Stage 1 starts only after item 1's answer; the `tts` task only after item 3's.
1. Asterisk 20.19 (production; chan_sip): an externalMedia channel with `format=slin` → which kind byte and payload length it sends, and whether it
   plays a kind 0x10 / 320-byte frame we send.
2. (For Stage 2 only.) Sarvam STT with each model Dograh's workflows configure accepts `sample_rate=8000` on the classic
   `/speech-to-text/ws` and returns transcripts.
3. Sarvam TTS WebSocket with each bulbul model the workflows use accepts `speech_sample_rate=8000`,
   `output_audio_codec=mulaw`, and whether its audio chunks are raw μ-law bytes or carry a header.
   If μ-law is refused there, `linear16` at 8000 (half today's bytes instead of a quarter) is the fallback, and the design
   changes only in 5.5's decode step.

**Stage 0 results (Dec 29, after Stage 1 was merged; both match what Stage 1 assumes, so no change):**
- Item 1, production Asterisk 20.19 (192.168.26.249), one temporary mixing bridge with two externalMedia AudioSocket
  channels to a listener on .88, under its own Stasis app (`stage0probe`, so the engine's app saw nothing), all deleted after:
  - `format=slin`: Asterisk sends **kind 0x10, 320 bytes**, 50 frames a second (525 frames in 10.5 s, no other kind or size).
    `format=slin16`: kind 0x12, 640 bytes, as today.
  - It **plays our 0x10 / 320-byte frames**: a 1 kHz tone at amplitude 8000 sent on the `slin` channel came out of the
    `slin16` one at 997 Hz, RMS 5,639 (a full-level tone is 5,657). A stock sound played into the bridge reached both
    channels at the same level (RMS 3,469 at 8 kHz, 3,470 at 16 kHz).
- Item 2 (Stage 2 only): not run.
- Item 3, Sarvam TTS WebSocket, one Hindi sentence per case, the engine's own config message:

  | Model (voice) | 16000 linear16 (today) | 8000 mulaw | 8000 linear16 |
  |---|---|---|---|
  | `bulbul:v3` (simran) | accepted, 143,000 B, first audio 262 ms | **accepted**, 42,900 B, 252 ms | accepted, 68,200 B, 249 ms |
  | `bulbul:v4-flash` (simran_hi_sales) | accepted, 129,800 B, 174 ms | **accepted**, 34,100 B, 162 ms | accepted, 70,400 B, 110 ms |

  - μ-law chunks are **raw bytes**: `content_type` `audio/mulaw`, no `RIFF` header, the first bytes `ff` (μ-law
    silence). Chunk sizes are multiples of 1,100 bytes, not of a 20 ms frame (160), which the decoder's carry handles. Every
    request ended with `final`, no errors.
  - 8 kHz μ-law is 8,000 bytes per second of speech against 32,000 today (a quarter). Each case was synthesised
    separately, so the durations differ (4.1–5.4 s); compare per second. The level matched 16 kHz on both models.

**Stage 1: build the `asterisk` and `tts` legs** (one PR, `NARROWBAND` empty by default; `stt` parses but is refused at
start with "not built yet" until Stage 2), with the tests in §8.

**Stage 2 (separate plan, owner's choice after Gate B): the `stt` leg and Gate A.**

**Gate A (Stage 2): STT accuracy at 8 kHz (operator, Sarvam credits).** Its harness belongs to Stage 2's plan: it cuts
`RECORD_CALLER_DIR` call recordings into turns, streams each in real time with `vad_signals` at both rates, and fixes
one text normalisation (Devanagari and Latin spellings, numerals, punctuation) before comparing. The same 200 caller turns (from `RECORD_CALLER_DIR`
recordings, Hindi and Hinglish, quiet and noisy) sent to Sarvam at 16 kHz and at 8 kHz (downsampled by our `Downsampler`).
- Pass (our call; the owner may change it):
  - character error rate between each 8 kHz transcript and its 16 kHz one, plus against a human reference for 50 of them:
    no more than 1 point worse;
  - every transcript whose meaning changed is read by a person;
  - the STT's end-of-speech time (`stt_endpoint_ms`) is within 10% at p50 and p95.
- Until it passes, `stt` stays off.

**Gate B: load (operator).** The ladder on .82 → .88 (the shared VM host) at 2,000 and 3,500 calls, `NARROWBAND` empty
against `asterisk,tts`, interleaved, `STT_SPEECH_ONLY=1` on both sides. Bytes are measured on the wire (the NIC's
counters, so headers and ACKs included):
- bytes per call between the engine and the fake Asterisk at most 60% of today (8 kHz payload plus unchanged headers
  is ~55%);
- TTS bytes per call from the mock at most 35% of today;
- the total per call is reported, not gated;
- engine CPU per call no more than +10% (it takes over Asterisk's resampling);
- `vaani_send_spacing_ms` unchanged;
- Asterisk CPU per call lower.

**Gate C: real calls.** 20 calls on the .88 test engine with each leg on, listened to (the agent's voice through μ-law and
back; barge-in; transcripts in Dograh). Then the owner decides the defaults.

## 8. Tests (each fails if its behaviour breaks)

- `resample` (moved): existing tests pass unchanged; a 1 kHz tone through down + up keeps its level within 0.5 dB.
- AudioSocket: with the leg on, 320-byte frames of kind 0x10 and of kind 0x12 both parse as `Audio8`; 640 bytes as
  `Audio`; 500 bytes `BadAudio`; with the leg off, a 320-byte frame is `BadAudio` as today; a narrowband write is one
  buffer of 3 + 320 bytes with kind 0x10.
- Manager (fake ARI): with `asterisk` on, the externalMedia request has `format: "slin"`, and the call's agent hears a
  narrowband caller as 16 kHz frames (task mode and shard receive); without it, `slin16` as today.
- Config: `stt` in `NARROWBAND` is refused at start until Stage 2.
- TTS (testkit mock): with `tts` on, the config asks 8000/mulaw; a reply split into odd-length chunks (e.g. 101, 333, 7
  bytes) comes out as 16 kHz audio of the right total length and no gap at the joins (no sample-level discontinuity above
  the tone's slope); a partial block is flushed at each `final` with that request's tag; off, today's config.
- End to end (`e2e_tests`, loadgen-style fake Asterisk): with `asterisk,tts`, a call greets, hears the caller, barges in and ends
  normally; the recording is 16 kHz WAV.
- Config: `NARROWBAND` parses `""`, `all`, any subset; an unknown word is an error.

## 9. Left to the builder

- Where exactly the per-call `Upsampler`/`Downsampler` live in the AudioSocket reader and writer.
- Whether `ulaw_decode` moves to `crates/media` or the TTS client gets its own copy of the table (prefer the move).
- Log field names beyond `narrowband` in `media.mode`.

## 10. Open (owner only)

- Stage 2 (the `stt` leg) is decided after Gate B. If chosen, its Gate A uses caller recordings from `RECORD_CALLER_DIR` on
  .88, ~400 Sarvam STT requests, and 50 human-checked transcripts: the owner names who checks them.
