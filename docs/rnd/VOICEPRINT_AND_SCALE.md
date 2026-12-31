# R&D: a voiceprint so only the caller can interrupt, and more calls per box

Dec 31, 2026. **Research only, nothing built.** Builds on `docs/rnd/TSE.md` (branch `feature/tse`, Nov 29), the talker
gate (`crates/agent/src/talker.rs`, `tools/vadlab/RESULTS.md`), `docs/performance/OPTIMIZATION_RND.md` and
`BENCHMARK.md`. Each outside claim names its source (section 9); **(ours)** = measured by us.

**Short answer.**
- A voiceprint helps, but **not alone**. On real Hindi phone traffic, the best voiceprint models are wrong about **30%** of
  the time on one utterance under a second long. On a short "हाँ" or "रुको", one guess is no better than a loudness check.
- What works is **layers**: loudness for the instant pause (built), a voiceprint for the *confirmation* (which already
  waits ~3 s for the transcript, so it adds no delay), a filter on transcripts, and cutting the STT stream once a long
  background voice is identified.
- **Zero false transcripts is not reachable.** No system can tell the caller from a louder person who speaks first, or
  from two people talking at once. The target is a measured number: leaked background words per minute, lost caller
  words, false pauses per call-minute.
- More calls: **the engine is no longer the limit** (4,000 calls at 0.003 core per call with mock providers, ours).
  The limits are one engine per site, provider concurrency, the network link and telephony. Part B ranks them.

---

# Part A: the voiceprint

## A1. The problem and what it costs (ours)

- **STT bill.** Sarvam bills the audio it is sent: ₹30 an hour, per second (Sarvam pricing). Production sends **65% of
  call time** (Campaign 26: 23,914 s for 36,921 s of calls), with the speech-only gate on. Per 1,000 call-minutes that is
  650 STT minutes = **₹325**. The caller's own speech is a smaller share; the rest is pre-roll, hangover, noise and other
  people. *If* the caller speaks about 30–35% of the call (to measure, V1 below), sending only the caller would cost
  ~₹150–175: **up to ~half of the STT bill**.
- **A false turn costs more than its STT seconds.** A bystander's words that become a transcript start an LLM request
  and a TTS reply. Bulbul v3 is ₹30 per 10,000 characters (₹20 for Bulbul v4 Flash), so a 150–300 character reply costs
  ₹0.45–0.90, plus LLM tokens and extra call minutes. The agent also answers someone who isn't the caller.
- **False pauses.** Campaign 26: 1,023 pauses, 157 resumed with no transcript (p90 10 s of agent silence); on Dec 30, a
  background line cut the agent and became the caller's "answer" (N3, `tools/vadlab/RESULTS.md`).
- **Not measured yet:** how many confirmed turns came from someone other than the caller. That number sets the real
  saving; V1 measures it.

## A2. What we already have (layer 0)

| Piece | What it does | Status (ours) |
|---|---|---|
| Earshot VAD + `VAD_MIN_DBFS=-45` | speech or not | production |
| `STT_SPEECH_ONLY` | sends the STT only speech + 1 s pre-roll + 0.7 s hangover | production (65% of call time sent) |
| Ack filter, false-interruption resume | "जी", "ok" and noise don't cut the reply | production |
| Talker gate (`BARGE_IN_TALKER_GATE`) | judges speech over the agent by the caller's own loudness | shadow: never blocked the caller (0 of 21), would have blocked 6 of 9 background lines |

The talker gate's two known gaps are the same two a voiceprint has to solve: **nothing to compare with before the
caller's first answer**, and **learning a background line as the caller**.

## A3. What the field knows (2026)

| Technique | What it is | Numbers | Fit for us |
|---|---|---|---|
| **Voiceprint (speaker embedding)**: TitaNet-Small 6.4M params, CAM++ ~7M, ECAPA-TDNN | turns a speech segment into a vector; same speaker = close vectors | Live Hindi voice-agent traffic, one VAD chunk (<~1 s): EER **30.6%** TitaNet-Small, 31.3% CAM++, **ECAPA 51% (chance)** although it scored 29.8% on the clean benchmark. Full VAD chunks beat 700 ms crops by 1–2 points. Denoising first made it worse. (arXiv 2611.09516) | **Yes, as one input.** Weak on one short chunk, better on longer and repeated ones. Raw audio. Precision-leaning threshold. Never ECAPA. |
| CPU cost of an embedding | | CAM++ ~2× faster than ECAPA and ResNet34, single thread (CAM++ paper). One ONNX ECAPA report: 0.008× real time (informal). | Cheap if run only on candidate segments (A6). |
| **Personal VAD** | VAD that outputs target / other / none per frame, given the caller's voiceprint | 130K params (Google, 2019; v2.0 2022; short-enrollment work 2026) | Good shape, but needs an enrollment and no open Hindi phone model. Later. |
| **Foreground VAD** (Mamba-FVAD, Sep 2026) | enrollment-free: only the *sustained dominant* speaker counts | 1–2 ms per frame on CPU; beats commercial VADs and enrollment-based systems on background false alarms (abstract) | **Promising**, no weights or code published yet. Its training recipe (mix competing speakers, label only the foreground) can be reproduced. Watch. |
| **Target speaker extraction**: VoxLock | rebuilds the audio with only the caller's voice | Krisp benchmark: WER 23.2% → **5.0%**, leaked background words 66.5 → **0.11 a minute**; caller words lost 4.2% (same as raw). **0.61–1.1 CPU core per call** (int8, 80/20 ms chunks), 16 kHz, English-trained, auto-enrolls on the loudest 3 s. A wrong sample gives 23% WER. (arXiv 2610.40727) | Best quality, **too costly for every call** (2,000 calls = 1,200–2,200 cores). Only for flagged calls, or on a GPU. |
| Krisp Voice Isolation, telephony models | licensed SDK, keeps the primary speaker | 8–16 kHz "tel" and "tel-lite" models, ~20–25 ms; expects the talker within ~30 cm. Krisp's BVC does **not** run at 8 kHz. (Krisp docs) | A buy option; no public price; no Rust SDK. |
| Denoisers (DeepFilterNet, RNNoise) | remove non-speech noise | background *speech* passes through; raised voiceprint EER; can raise STT errors | Not the tool for this. |
| A vendor CPU phone stack (Ermis Voice, Dec 2026, vendor paper) | own STT/TTS + turn detection on 8 kHz | **No speaker identity at all**: background speech handled by STT robustness and noise adaptation; still loses 12% of caller utterances and closes 13% of turns too early | Shows the field hasn't solved this in production either |

Three lessons from the field:
1. **Verify on raw audio, use whole segments, and combine scores across segments.** One short chunk is weak.
2. **Abstain rather than enroll doubtful speech.** A voiceprint that learns one bystander line is worse than none
   (meeting-enrollment work, 2026). Our talker gate's gap 2 is exactly this.
3. **Validate on our own calls.** Rankings flipped between the clean benchmark and live traffic.

## A4. The design: four layers, cheapest first

```
caller audio ─► VAD + loudness ─► PAUSE (instant, built)
                                     │
             (transcript arrives ~3 s later anyway)
                                     ▼
            voiceprint of the same span + loudness ─► CONFIRM the cut, or RESUME   (layer 1)
                                     ▼
            transcript whose audio is not the caller ─► dropped, no LLM turn        (layer 2)
                                     ▼
            long background voice (TV, colleague) ─► close the STT gate for its tail (layer 3, the bill)
                                     ▼
            calls still leaking ─► target speaker extraction on that call only     (layer 4, optional)
```

**Layer 1: confirm with the voiceprint.** The pause stays instant and loudness-only, as today. The *cut* is decided
when the transcript arrives: on real calls that is 2.8–3.9 s after the pause (Dec 30). By then the span holds ≥1 s of
speech, which is the range where a voiceprint is usable. So the voiceprint adds **no delay**. Rule, not a model:

| Loudness vs caller | Voiceprint vs caller | Decision |
|---|---|---|
| caller-like | match | cut (a real interruption) |
| caller-like | clear mismatch | resume; log `voiceprint=mismatch` |
| far below | match | cut (the caller turned away) |
| far below | mismatch or unsure | resume |
| no enrollment yet | – | as today (loudness only) |

**Layer 2: drop transcripts that aren't the caller.** Apply the same check to every final transcript said while the
agent is silent, too. A dropped transcript starts no LLM request and no TTS: this is where most of the money is (A1).
Keep a "two people" escape: if mismatched speech keeps coming and answers the agent's question, the phone may have been
handed to someone else ("मेरी पत्नी से बात कीजिए"). Then re-enroll and accept them.

**Layer 3: cut the STT stream for long background voices.** The STT is billed by audio sent, and a voiceprint needs ~1 s
before it decides, so the first second always goes out. A TV or colleague usually talks for many seconds: once a
segment is judged background, close `STT_SPEECH_ONLY`'s gate until it ends. This saves the *tail*. Invariant 7 changes
here ("STT always fed"), so it needs its own design and approval. Layers 1–2 don't touch it.

**Layer 4: extraction on flagged calls only.** If a call keeps leaking after layers 1–3, run a VoxLock-class model on
that call, within a cap (say at most N such calls a box). Only if V6 shows it still helps after layers 1–3.

**A bill lever next to the voiceprint: don't send every turn to the LLM.** Ermis answers yes/no and slot replies with
rules and calls the LLM on 0.7% of caller turns, against 58% when the LLM answers every turn: ~80× less LLM cost, with
task success no worse in their test (65% vs 60%, not proven equal; vendor paper). We already have plain-answer word
lists (`hearing.rs`, AMD stage 1). Worth its own R&D once the false turns are gone.

### Enrollment: who is "the caller"?

- **From the call itself.** Outbound: the first answer after the greeting. Learn only from spans that are: said while the
  agent was silent; ≥1.5 s of speech; the loudest in the call so far (talker gate passes); not overlapping another voice.
  Keep a running average of the last 3–5 good spans (a centroid), as the talker gate keeps 20 levels.
- **Never learn a span the gate would block.** This fixes the talker gate's gap 2 as well.
- **Before enrollment** (the first answer, often a short "हाँ जी"), fall back to loudness only, as today.
- **Retries of the same number:** reusing a voiceprint across calls is biometric data under India's DPDP Act 2023. Keep
  it inside one call and discard it at hang-up, unless legal says otherwise.

### Where it plugs in (for the build plan; no code now)

- A `Voiceprint` beside `Talker` in `crates/agent/src/talker.rs`: an embedding centroid and the span ring it already keeps.
- Judgements in `Agent::confirm_interruption` (layer 1), `on_final_transcript` (layer 2) and `sttgate.rs` (layer 3).
- **The model never runs on the 20 ms tick.** Spans go to a small blocking pool (one or two threads); the answer comes
  back as an event, as the AMD classifier does. Invariants 1, 3 and 4 are unchanged.
- Settings: `VOICEPRINT=off|shadow|on`, model path, threshold. Off by default, with a README row (repo rule).
- Runtime: ONNX via `ort` (fast, C++ library) or `tract` (pure Rust, slower). Measure both on the chosen model.

### Model choice

Start with **TitaNet-Small** (best on live Hindi traffic, 6.4M params) and **CAM++** (fastest; int8 builds exist for
sherpa-onnx and the `polyvoice` crate). Drop ECAPA. Both are trained at 16 kHz; our audio is 8 kHz phone audio upsampled
to 16 kHz, which is the case the live benchmark measured. Fine-tuning on our own calls later can bring large gains: the
benchmark cites in-domain fine-tuning reaching under 1% EER on telephony. That needs labelled data (V0).

## A5. Experiments (offline first; each step gates the next)

The lab exists: `RECORD_CALLER_DIR` saves caller-only audio, and `examples/talker_sim.rs` replays it with labels.

| # | Experiment | Decision it gives |
|---|---|---|
| V0 | **Data.** Record test calls in four set-ups: quiet; a quieter person nearby; a **louder** person nearby; TV. Label who spoke each span. Uses the same process as the talker gate's labels. Production recordings only once the owner says who may listen (standing rule). | Without labels nothing below can be scored |
| V1 | **Baseline.** On V0, count: background words that became transcripts, false pauses, false cuts, and the caller's share of STT seconds | The real size of the prize (A1) |
| V2 | **Voiceprint offline.** TitaNet-Small and CAM++ on V0 spans: EER per span length (0.5/1/2/3 s), with 1–5 enrollment spans, fused with loudness. CPU per span with `ort` and `tract` | Whether layer 1 can beat loudness alone. Pick the model and threshold |
| V3 | **Shadow in the engine.** `VOICEPRINT=shadow` logs its verdict on every pause and transcript, as the talker gate did | Same numbers on live calls; CPU at load (loadgen) |
| V4 | **Layer 1 on** (confirmation only) | False cuts down, real interruptions not lost |
| V5 | **Layer 2 on** (transcripts) | LLM turns per call, background words leaked per minute |
| V6 | Layer 3 design and approval (invariant 7), then **on** | STT seconds per call-minute (the bill) |
| V7 | Layer 4 on flagged calls (VoxLock; Krisp evaluation) | Whether the remaining leak justifies the cost |

**Pass rules (proposed):**
- the caller's words lost: no worse than today;
- real interruptions still cut: ≥ 98%;
- background words leaked per minute: at least halved;
- CPU: ≤ 0.001 core per call at 2,000 calls (a third of today's whole engine).

## A6. CPU budget (estimate, to measure in V2/V3)

An embedding runs only on **candidate spans**: speech over the agent, and final transcripts, ~1–3 s each, a few per
minute. Assume ~10% of call time, and an embedder at ~0.01× real time on one thread (the ONNX ECAPA report; CAM++ is
faster). That is about **0.001 core per call**, roughly a third of today's engine per call (0.003 at 4,000 calls, ours).
Running it on every frame would cost ten times that and isn't needed.

## A7. Risks

- **Speakerphone or a handset held away.** The caller is quieter and further away, and the voiceprint is noisier. The
  rule table falls back to "resume", the safe side (the agent keeps talking).
- **The phone is handed over.** Covered by the re-enroll escape (layer 2).
- **Two people at once** (overlap). A whole-span voiceprint can't separate them. Only layer 4 can.
- **Hindi, Hinglish, 8 kHz, many Indian mobile codecs.** All public numbers are on other data except the one Hindi
  voice-agent benchmark. V2 decides.
- **Biometric data:** keep embeddings in memory for one call only; never log or store them.

---

# Part B: more concurrent calls

## B1. Where we are (ours)

- Engine with shards, shard receive and the per-worker timer: **4,000 calls on 24 workers at 11.9 cores** (37% of .88's
  32 cores, 0.003 core per call), no dropped frames. 5,000 ran at 14.6 cores, but the load generator was saturated.
- Direct SIP bench: **3,000 calls at 4.1 cores** (0.0014 core per call) with shard receive.
- Production peaked at ~185 talking calls (Campaign 26). **The engine has 8–20× headroom** over a few hundred calls. The limits are elsewhere.
- For scale: a stack that runs its own STT and TTS on CPU needs ~0.32–0.57 vCPU per call (Ermis: 24 calls on 16 vCPU),
  ~100× our engine. Self-hosting STT to cut the Sarvam bill would trade it for that many more cores.

## B2. The real limits, in the order they bite

| # | Limit | Why | What to do |
|---|---|---|---|
| 1 | **Provider concurrency** | Every call holds an STT WebSocket and a TTS stream and makes LLM requests. Sarvam's limits are per plan (pages show 60/200/1,000 concurrent, or 150–4,000 requests a minute; check the dashboard). Campaign 26 hit **2,460 LLM HTTP 429s** | Admission control: the dialer paces new calls by provider headroom (free STT slots, recent 429s), not only by `max_concurrency`. Raise the plan or add keys/accounts. Keep LLM fallbacks in Bifrost. Count the 429s per provider in metrics |
| 2 | **One engine per site** | The capacity counter (`vaani_capacity:calls`), startup recovery and the orphan sweep assume one engine (`TECH_DEBT.md` #5). Over ARI, Asterisk sends a Stasis app's events to only one client | **Scale out.** Node-scoped capacity keys and recovery, with per-node leases in Redis. Direct SIP removes the ARI tie: N engines, each with its own peers and caller IDs, or a SIP load balancer in front. This is the biggest lever, more than any CPU work |
| 3 | **Network link** | ~160 KB/s per call on the NIC (ours, 16 kHz); .131's ~1 Gbit path carries ~1,000–1,500 calls (`NETWORK.md`). Uplink to Sarvam at 10,000 calls: ~2.2 Gbit/s | `NARROWBAND` cuts NIC bytes to 64% (Gate B, ours), but its resampler adds 76–80% CPU: fix the resampler (polyphase, SIMD) first. Send 8 kHz to the STT if Sarvam accepts it (E2) |
| 4 | **Telephony** | Asterisk (4 vCPU) was 26% busy at ~180 calls in Campaign 26: roughly ~700 calls if it scales linearly (estimate); trunk channel limits | Direct SIP (`SIP_SWITCH.md`) takes Asterisk out of the media path. Ask the trunk providers for their channel caps |
| 5 | **Engine CPU** (after 1–4) | ~half of the engine's CPU is runtime and kernel overhead (`OPTIMIZATION_RND.md`) | In order of gain per effort: PGO build (5–15%); STT messages 60 → 100 ms (E3); skip the VAD's network on near-silence (E5); then thread-per-core + one shared RTP port per core + `recvmmsg`/`sendmmsg` + GRO/GSO (C1/C2). Batching pays only with a **shared** socket: with one socket per call, each batch read returns ~1 packet (an SBC's prototype measured +6–13%) |
| 6 | **Kernel and NIC** | `sendto` 15% and the VMware NIC driver 8% of engine CPU (Dec 6, ours) | NOTRACK on the audio ports (C3, runbook), NIC interrupt coalescing (C4), RSS queues pinned to the cores that run the shards, and SR-IOV or a passthrough NIC from VMware. Not busy-polling (burns CPU) |
| 7 | **Memory** | RSS 7.8 GB at 3,500 calls (~2.2 MB a call); a recording is ~1.9 MB per call-minute in memory | `RECORDING_SAMPLE_RATE=8000` halves upload and storage. Stream the recording to disk instead of holding it, if memory becomes the limit |
| 8 | **Post-call work and Postgres** | every ended call writes its run, uploads its recording, runs QA | Already bounded (`POST_CALL_WORKERS`). At several thousand calls ending per minute, size the pool and MinIO for it; batch the run writes if needed |
| 9 | **Layer 4 of Part A** | extraction at ~0.6–1 core per call would undo all the above | Only on flagged calls, with a hard cap per box |

## B3. Order of work (proposal)

| Step | What | Code? | Gain |
|---|---|---|---|
| 1 | Measure provider headroom: Sarvam plan limits, 429s per provider, the STT slots a campaign holds | none | Knowing the first wall |
| 2 | Dialer admission by provider headroom | small | No more 429 storms; calls fail early instead of mid-call |
| 3 | Direct SIP in production (`SIP_SWITCH.md`) | done, rollout | Removes Asterisk's ~700-call wall and a machine |
| 4 | Multi-engine (TECH_DEBT #5): node-scoped capacity, recovery, sweep | medium | Linear scale-out: N boxes = N × calls |
| 5 | PGO build; E3 100 ms STT messages | build + one constant | ~10–20% CPU |
| 6 | Narrowband with a fast resampler | medium | NIC bytes to ~64%; the link carries ~1.5× the calls |
| 7 | Thread-per-core + shared port + batched I/O | large (invariants 4, 9) | Only if CPU becomes the wall after 1–6 |

---

## 9. Sources

- Sarvam pricing (₹30/h STT, per second; Bulbul v3 ₹30/10K chars, v4 Flash ₹20): docs.sarvam.ai/api/getting-started/pricing, sarvam.ai/api-pricing
- Sarvam rate limits (per plan; versions differ): docs.sarvam.ai/api/getting-started/ratelimits
- Speaker embedders in the sub-second regime for voice agents (Hindi live traffic, Nov 2026): arxiv.org/abs/2611.09516
- CAM++ (speed vs ECAPA/ResNet34): arxiv.org/abs/2303.00332
- ECAPA via ONNX Runtime, informal RTF: dev.to/kiarina (grouping utterances by speaker)
- Personal VAD: arxiv.org/abs/1908.04284; Personal VAD 2.0: arxiv.org/abs/2204.03793; short enrollment: arxiv.org/abs/2601.12769
- Foreground VAD (Mamba-FVAD, Sep 2026, abstract only): arxiv.org/abs/2609.19856
- VoxLock (Oct 2026): arxiv.org/abs/2610.40727
- Ermis Voice, CPU telephone voice agents (Dec 2026, vendor authors): arxiv.org/abs/2612.12906
- Krisp voice isolation and BVC docs: developers-docs.krisp.ai/docs/voice-isolation, developers-docs.krisp.ai/docs/krisp-rtc-bvc-nc
- Enrollment contamination ("abstain rather than enroll"): arxiv.org/abs/2611.04394
- Batched RTP I/O in an SBC (one packet per read per socket; +6–13%): github.com/rasonyang/freesbc issue 172, PR 227
- Int8 speaker models: huggingface.co/csukuangfj/speaker-embedding-models, docs.rs/polyvoice
- Ours: `docs/reports/CAMPAIGN_26_REPORT.md`, `tools/vadlab/RESULTS.md`, `docs/performance/BENCHMARK.md`, `NETWORK.md`,
  `OPTIMIZATION_RND.md`, `docs/architecture/TECH_DEBT.md`, branch `feature/tse` `docs/rnd/TSE.md`
