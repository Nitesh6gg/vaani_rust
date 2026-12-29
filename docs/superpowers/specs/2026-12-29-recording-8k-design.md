# 8 kHz call recordings — design (short)

Status: approach approved Dec 29 (8 kHz WAV now; Opus later as a separate job, not in the engine). Asked for on Dec 29, after the question "is our recording stored in 16 kHz?".

## Why

Every call's recording is a 16 kHz, 16-bit mono WAV (`crates/agent/src/recorder.rs`), uploaded to Dograh's MinIO as
`recordings/<run id>.wav` (`src/dograh/run.rs`). That's 32 KB a second: about 5.8 MB for a 3-minute call. At 10,000 calls
at once it means ~2.6 Gbit/s of uploads to MinIO, and about 1.7 TB a month at 10,000 three-minute calls a day.

The caller's half is 8 kHz phone audio (G.711 on both trunks), so the top half of the band is empty. The agent's voice
is real 16 kHz only when the TTS leg is 16 kHz, and with `NARROWBAND=tts` it isn't.

## Goals, non-goals, anti-goals

- **Goal:** behind `RECORDING_SAMPLE_RATE=8000` (default `16000`, today), each call's recording is an 8 kHz WAV:
  half the bytes stored and uploaded. The file is still `recordings/<run id>.wav`, `audio/wav`.
- **Non-goals:**
  - compressed formats: Opus at 16 kbps is 1/17 the size (0.33 MB for 3 minutes, sandbox) but cost 0.9–1.4 s of CPU per
    3-minute call (≈50–75 sandbox cores at 10,000 calls). Decided: **later, as a separate job** off the engine boxes that
    converts finished recordings and updates `recording_url`, after checking Dograh's player and downloads take `.ogg`;
  - the caller-only lab recordings (`RECORD_CALLER_DIR`): they stay 16 kHz, because `examples/talker_sim.rs` and the
    narrowband Stage 2 STT A/B read them at 16 kHz;
  - the recorder's memory during the call (`vaani_recording_bytes`): unchanged (see Approaches).
- **Anti-goals:**
  - the caller or the agent sounding worse than on the phone call itself;
  - the two sides drifting apart in the recording;
  - any work in a shard's 20 ms tick.

## Approaches

1. **Convert each frame as it's recorded.** This halves the recorder's memory too. But `MixRecorder::late` mixes late
   caller frames back into the slots they belong to, which are 16 kHz frames. With an 8 kHz buffer, each late frame
   would need its own downsampling and its own filter history, mixed into audio already filtered. That's more code,
   and a click wherever the two filters disagree.
2. **Convert once, after the call, before upload** (chosen). The recorder is untouched. The finished WAV is downsampled
   in place (the output is half the length and written behind the read position, so no second buffer) by the same
   `g711::Downsampler` the direct-SIP and narrowband code use. It runs in the post-call work, which is already bounded
   (`POST_CALL_WORKERS`), inside `spawn_blocking` as the upload's hashing already does (`storage.rs`). It is never in
   a shard's tick: a 54-minute recording takes ~160 ms (≈1 µs per 20 ms frame, release build).
3. **Ask MinIO or Dograh to convert.** Neither does; we'd be adding a service.

## Design

- **Setting:** `RECORDING_SAMPLE_RATE`: `16000` (default) or `8000`; anything else is a start-up error. It goes in the
  `media.mode` start line as `recording_sample_rate`, and gets a README row.
- **Code:** `pub fn wav_to_8k(wav: Vec<u8>) -> Vec<u8>` in `crates/agent/src/recorder.rs`. It takes the 16 kHz WAV the
  recorder makes and returns an 8 kHz WAV built in the same buffer:
  - header: 8000 Hz, byte rate 16000, the new data length;
  - the audio downsampled 20 ms at a time through one `Downsampler`, the final partial frame (if any) zero-padded;
  - the `Vec` truncated to the new length;
  - an empty input stays empty.
- **Where:** `Store::finish_run` (`src/dograh/run.rs`), just before `put("recordings/{id}.wav", ...)`, when the setting
  is 8000: `end.recording = spawn_blocking(move || wav_to_8k(rec)).await?`. A failed blocking task is logged and uploads
  the 16 kHz original (the recording is never lost over this).
- **Unchanged:** the recorder, its 100 MB cap and the `recording_truncated` flag, the caller-only track, the transcript,
  the call's duration and cost (from the call's clock, not the file), the upload path and key.

## Tests

- `wav_to_8k`:
  - a 3-second 16 kHz WAV becomes 8 kHz: the header says 8000 / 16000 / data length = half, and the file size is
    44 + half the audio;
  - a 1 kHz tone keeps its level within 0.5 dB, and a 6 kHz tone drops by more than 40 dB (no aliasing);
  - a length that isn't a whole number of frames is padded, not cut;
  - empty stays empty.
- `finish_run` (Postgres-gated, against the mock MinIO): with `RECORDING_SAMPLE_RATE=8000` the uploaded object's header
  says 8000 and its size is about half; with the default, the uploaded bytes are exactly the recorder's (byte for byte
  today).
- Config: `8000` and `16000` parse; `44100` and `abc` fail.

## Rollout

1. Build behind the setting (one PR into `neon`).
2. **Check first (the owner or the server agent):** a few 8 kHz recordings open and play in Dograh's call history (the
   UI's audio player and the download), and nothing else that reads `recordings/` (QA tooling, exports) assumes 16 kHz.
3. Turn it on for one campaign, listen to 10 recordings next to the same calls' 16 kHz ones, then decide the default.

## Left to the builder

The `Config` field name and the exact log wording.

## Open (owner only)

Is anything outside Dograh's UI reading the recordings (a QA team's tool, an export, a client's download) that we should
check in step 2?
