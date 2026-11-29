# R&D: target speaker extraction (TSE) for caller audio

Branch `feature/tse`. Status: **research only, nothing is built**. Written Nov 29, 2026. Everything here comes from web-search
summaries and our own code; most doc sites were unreachable when it was written, so each claim carries its status:
**(read)** = seen in a search result or our code, **(unverified)** = from memory or a vendor claim, **(our data)** = measured by us.

## 1. The problem

While testing from a mobile phone in an office, colleagues talking nearby were captured, sometimes louder than the tester, and
their words reached the speech-to-text (STT) and added errors (Nov 2026 office test). Our engine has no way to tell voices apart:

- The voice detector (Earshot) is speaker-agnostic; it drives barge-in and the optional STT gate.
- The STT gate (`STT_SPEECH_ONLY`) passes audio when the detector hears speech **or** the level is high, so it cannot reject a voice.
- A volume-based rule ("treat much quieter speech as background") fails exactly when the background voice is louder, as in the test.

TSE keeps one person's voice and removes the others. It differs from noise suppression, which removes non-speech noise only.

## 2. Constraints that shape any solution

| Constraint | Source |
|---|---|
| Audio is **8 kHz phone speech** (G.711 alaw/ulaw on the trunk) up-sampled by Asterisk to 16 kHz slin16: real content stops near 3.4-4 kHz | our Asterisk setup (our data) |
| Hindi, Hinglish, English; mobile networks; noisy places | our callers |
| **No enrollment sample**: we know nothing about whoever picks up an outbound call | our system |
| Real time on 20 ms frames (640 bytes); no allocation per frame; two tasks per call (CLAUDE.md invariants 3, 4) | repo |
| 500 concurrent calls on a 32-core engine; today ~0.0104 core and ~2.7 MB per call | our data |
| Prefer pure Rust or light dependencies; the VAD (Earshot) needs no ONNX runtime | repo convention |
| The STT may do worse on processed audio (several studies: denoising before Whisper-class STT can raise word errors) | see section 4 |

## 3. Who is "the target"? (the hard part on phone calls)

Most TSE models take a reference clip of the target's voice. We have none, so one of these must stand in:

| Approach | How it works | Main risk |
|---|---|---|
| **Self-enrollment from the call** | Take the caller's first clean seconds (after the greeting) as the reference | The caller may speak while others talk; the first words may be contaminated |
| **Dominant/closest speaker** (what vendor "voice isolation" does) | The model keeps the main voice without a reference | Unknown behaviour when a background voice is louder (our office case) |
| **Speaker-verification gate** (no audio change) | Compare each speech segment's voice fingerprint with the caller's first words; ignore mismatches | Works on whole segments; fails when two voices overlap |
| Enrollment-free extraction models (mixture predicts the speaker cues) | Research: "NS-Extractor" self-enrollment, set-of-speaker-embeddings, enroll-on-wakeup (arXiv 2306.16241, 2602.15519, 2604.03219) | Research code; none verified for streaming or phone audio |

## 4. Landscape (what exists)

| Option | Kind | Status for us |
|---|---|---|
| **WeSep** (wenet-e2e/WeSep, Interspeech 2024, arXiv 2409.15799) | Open TSE toolkit (Conv-TasNet-style models, Wespeaker embeddings, on-the-fly mixing) | (read) A README mirror lists pretrained models and CLI as unchecked; streaming/ONNX unconfirmed. Check the repo. |
| **VoxLock** (arXiv 2610.40727; huggingface.co/arbazsiddiqui/voxlock; Apache-2.0) | Open target-speaker extraction made for voice agents without an enrollment step: 27M-parameter streaming band-split RNN, 24 ms algorithmic delay, ONNX on CPU; community Pipecat filter | (read) Without a sample it keeps the **loudest** voice (about 3 s of the first 15 s) and can lock onto the wrong one: our office case. A community report gives 0.73x real time on one vCPU, i.e. about **0.7 core per call** (about 350 cores at 500 calls): too heavy to run on every call. Author-reported WER only; no 8 kHz or Hindi evidence found. Best E4 candidate. |
| **Waveformer** (vb000/Waveformer) | Streaming target *sound* extraction; ~10 ms chunks, repo reports <20 ms on one CPU thread | (read) Not speech-specific, no Hindi or phone-audio evidence |
| Personalized enhancement: **pDCCRN, E3Net, VoiceFilter-Lite, Personalized PercepNet, pDeepFilterNet2** (arXiv 2110.09625, 2204.00771, 2211.02773, 2106.04129, 2404.08022) | Low-complexity, streaming, speaker-conditioned (d-vector/ECAPA) | (read) Papers; Personalized PercepNet targets 48 kHz; no ONNX or 8 kHz evidence found. Weights availability unknown. |
| 3S-TSE, TargetVoice, StarTSE, MeanFlow-TSE (arXiv 2312.10979, Interspeech 2025, 2604.19635) | Recent lightweight/streaming research | (read) Code availability varies; unverified for telephony |
| **Krisp VIVA** voice isolation; **ai-coustics Voice Focus** | Commercial SDKs that keep the primary speaker | (read) Telephony models exist (Krisp "tel", up to 16 kHz); licensed, no Rust SDK found, no public price; independent evidence thin (one review: pooled WER 40.1% -> 10.2% on background speech; ai-coustics' own benchmark says Krisp raised WER on 4 of 5 STT providers) |
| Speaker embeddings in Rust: **polyvoice**, **pyannote-rs**, speakrs (WeSpeaker/ECAPA via ONNX) | Fingerprint models for a verification gate | (read) Crates exist; streaming latency and Hindi phone-audio accuracy unverified |

## 5. Does it help the STT, or hurt it?

Mixed evidence, so we measure on our own audio before trusting any number:

- Hurts: preprints (arXiv 2512.17562, 2603.04710) found enhancement raised Whisper-class errors; Deepgram and AssemblyAI advise
  denoising only the VAD/barge-in path and sending original audio to the STT (vendor posts).
- Helps: vendor-reported 10-25% relative WER reduction (ai-coustics); one independent review of Krisp isolation on background speech.
- For Indic phone audio: a 2026 Indic ASR study says neural restoration can add artifacts on telephony (arXiv 2606.09335; snippet only).
- Nothing tests Sarvam STT with TSE. We must.

## 6. Proposed experiments (offline first; nothing touches the engine)

Gate each step on the result of the previous one.

| # | Experiment | Needs | Decision it gives |
|---|---|---|---|
| E0 | **Collect data**: the optional debug caller-audio recording (Go has it, Rust does not yet) for office test calls in three conditions: quiet, background quieter than the caller, background louder | Engine change (approval), consent for the test calls | Without recordings nothing below is possible |
| E1 | **Baseline**: replay recordings through Sarvam STT; count wrong or extra words and junk transcripts; list false barge-ins | E0 + a hand-labelled subset | How big is the problem, per condition |
| E2 | **Synthetic mixtures**: clean Hindi/Hinglish speech + interfering speech at several target-to-interferer ratios (including interferer louder), passed through a G.711 8 kHz simulation | Open Hindi speech (licence check), a script | A cheap, repeatable test set with known answers |
| E3 | **Speaker-verification gate**: embedding model on the caller's first utterance, then accept/reject later segments | Open embedding model (ONNX), script | Does a whole-segment gate fix enough of E1's errors? |
| E4 | **Model-based extraction** on E2/E1 audio: first **VoxLock** (open weights, built for voice agents), then a WeSep or personalized-enhancement model if weights exist. Try both with no sample (its own loudest-voice pick) and with the caller's first seconds as the sample | Weights, script | WER and false-barge-in change versus raw audio, at 8 kHz; does it keep the caller when a background voice is louder? What is the real CPU per stream? |
| E5 | **Vendor isolation SDK** on the same audio (Krisp tel model, ai-coustics) via evaluation access | Vendor access | Is buying better than building? Does it keep the caller when a background voice is louder? |
| E6 | **Cost**: CPU and latency per call for the surviving options at 8/16 kHz, extrapolated to 500 calls | E3-E5 survivors | Fits the 32-core budget? |

Metrics: STT word error rate on a labelled subset; extra-word and junk-transcript rate; false barge-in pauses per call-minute;
share of real interruptions still detected (no regression); added latency per frame; CPU per call. SI-SDR only as a secondary,
since our goal is the STT result, not listening quality.

Decision rule (proposed): adopt something only if it cuts extra-word errors clearly, loses no real barge-ins, adds under ~20 ms
per frame and under ~0.05 core per call, and does not worsen the STT's word error rate on the caller's own speech.

## 7. Where it would plug in (if it survives)

- Per call, one filter/state object in the agent's per-frame path (`feed_stt` / VAD input in `agent/handler.rs`), processing the
  20 ms frame in place; model weights shared across calls.
- Barge-in/VAD path first; the STT path only if E1-E4 show a gain (section 5).
- Enrollment state per call (embedding of the caller's first speech), reset on a transfer or when the greeting plays.
- A runtime: ONNX via `ort` (C++ runtime) or `tract` (pure Rust) if a model survives; none needed for rules or the volume gate.

## 8. Risks and open questions

- **VoxLock's cost:** one community figure says about 0.7 core per call. If E4 shows it works, the ways to make it fit 500 calls are: run it only on calls where a problem is detected, quantise or shrink it, distil it into a smaller model (the licence allows it), or use a GPU.

- No open model for Hindi on 8 kHz phone audio was found; any model may need fine-tuning on our own recordings (consent, labelling).
- Enrollment contamination in the first seconds; callers on speakerphone; the caller changing position.
- Echo of the agent's own voice is a different problem (no echo cancellation in the engine); check transcripts against agent text first.
- Whether Sarvam's STT already has a speaker-focus or noise-robust mode: ask Sarvam.
- Recording and storing caller audio needs consent and a retention rule; colleagues' voices in office tests need agreement.

## 9. Sources (search results; pages not all readable)

arXiv 2409.15799 (WeSep); github.com/vb000/Waveformer; arXiv 2110.09625, 2204.00771, 2211.02773, 2106.04129, 2404.08022
(personalized enhancement); arXiv 2312.10979 (3S-TSE); arXiv 2604.19635 (StarTSE); arXiv 2306.16241, 2602.15519, 2604.03219,
2505.05114 (enrollment-free extraction); arXiv 2512.17562, 2603.04710 (enhancement vs Whisper); arXiv 2606.09335 (Indic ASR);
docs.rs polyvoice, pyannote-rs; ai-coustics.com/blog/krisp-vs-ai-coustics; docs.livekit.io noise cancellation;
apidog.com Krisp voice isolation review; docs.pipecat.ai Krisp VIVA filter; our `docs/RUNBOOK.md` and Asterisk notes.
