# VAD lab results

Every lab session, to pick the barge-in settings. Laptop mic, Phone-line sound on, unless noted. All lanes judge the
same audio. A stop with no Space held counts as false.

- **Dead air:** silence caused by false stops.
- **Stuck:** a false stop that lasted the full 10 s.
- **STT:** the share of the audio that would be sent to Sarvam (its bill).
- **Lane names:** "1.2" = Earshot 1.2 (before Dec 9), "2.0" = Earshot 2.0 (production since Dec 9). Threshold 0.65 and
  wait 200 ms unless noted. "Floor −40" and "gap 12" lanes wait 300 ms.

## Leader (Dec 16, after the 24-interruption test and the sweep): Earshot 1.2 @ 0.65, 200 ms wait

- It caught **24/24** real interruptions.
- Against production as it really ran until Dec 17 (2.0 @ 0.65, **500 ms** wait, from the server's `.env`): caught 24
  vs 19 of 24; on the Dec 14 office noise, false stops 23 vs 25, dead air 60 s vs 134 s, stuck 0 vs 7.
- A floor (−44 on this mic) shaves a little more. Floor and gap values are mic-specific, so production's must come from
  the engine's `speech_db` / `background_db` logs.
- **Revised Dec 16:** the earlier leader, "floor −40 + 300 ms wait", caught only 18/24, and the 300 ms wait alone loses
  4 of 24 (see "Sweep").
- **Dec 17:** the server's `.env` has `BARGE_IN_MIN_SPEECH_MS=500` (the code default is 200). Earshot 1.2 needs the
  200 ms wait: at 500 ms it catches only 10/24. Set both together (see "Wait sweep · Dec 17").
- **Dec 23:** add the floor `VAD_MIN_DBFS=-45` on phone lines (see "Real calls · Dec 23"). In production since 18:29
  IST Dec 23 (systemd drop-in `vad-floor.conf`; `.env` doesn't set it).

## TinyASR (Telegram) · Jan 1: offline STT in place of Sarvam? (lab; real calls in the next section)

**Status: parked until Telegram ships a new Hindi pack.** It's fast enough, but it misses too many short answers
(see "Why the real calls went wrong"). Keep Sarvam. To re-test a new pack, swap `TINYASR_MODEL` and run the offline
mode and the page again; it takes about 10 minutes.

**What it is:** Telegram's on-device speech-to-text (huggingface.co/TelegramMessenger/TinyASR). The Hindi pack is
`hi-mr-ur.tzf`: 30 MiB download, ~120 MiB RAM, one copy shared by every call. **Licence:** the models are Apache-2.0,
but the `tinyasr` crate 0.1.0 is GPL-3.0. That is fine in this lab (never shipped), but the engine can't link it until
there's an Apache release or the author confirms.

**How to run it**
1. Download the model pack and `silero_vad.onnx` from the model page and unpack the `.gz`.
2. Set `TINYASR_MODEL=…/hi-mr-ur.tzf TINYASR_VAD=…/silero_vad.onnx`, optionally `TINYASR_LANG` (default `hi`) and
   `TINYASR_BEAM` (default 4).
3. Live: `cargo run --release`. The TinyASR card transcribes each stretch the engine's STT gate would send Sarvam
   (Earshot 2.0 @ 0.65, floor −45 dBFS, 1 s pre-roll, 0.7 s hangover) once it ends. This works for the mic and for Replay.
4. Offline, on the server: `vadlab offline --log engine.log <RECORD_CALLER_DIR folder>`. It cuts each `-caller.wav` the
   same way and prints a speed/CPU table. With `--log` (the engine's log for those calls, text or `LOG_FORMAT=json`) it
   also sets TinyASR's words beside Sarvam's `stt.transcript` lines for the same call (`tinyasr_vs_sarvam.md`).
   "Disagreement" is not an error rate: Sarvam isn't ground truth, so read both. It writes no audio anywhere; the
   recordings stay where they are.
5. Docker (Windows via Docker Desktop, or Linux), models included and checksum-checked at build time:
   `docker compose -f tools/vadlab/compose.yaml up -d --build`, then http://localhost:8790. The mic is the browser's.
   Offline mode on recordings put in `tools/vadlab/data` (git-ignored): `docker compose -f tools/vadlab/compose.yaml run
   --rm vadlab offline .`. `VADLAB_ADDR` sets the listening address (the container uses `0.0.0.0:8790`).

**Transcript per lane (Jan 1):** the transcript panel's "Cut speech with" picks which VAD cuts the speech TinyASR
hears: production's settings (the default, as above) or any lane's, so a lane's threshold or floor shows up as words
cut off or noise sent as speech.

**Talker gate in the lab (Jan 1):** any lane can run the engine's own talker gate (`crates/agent/src/talker.rs`,
compiled in unchanged; Tune → Talker gate dB, production default 12). The lab learns your voice from your Space presses
(the engine learns it from answers given while the agent is silent, which the always-"talking" lab has none of), judges
each would-be stop on its last 400 ms as the engine does, and blocks nothing before the first press. The scoreboard's
"Gate ignored" counts runs it kept from stopping the agent, in red any said with Space held (your voice). A laptop mic
far from the mouth narrows the gap between you and the room that the gate relies on: hold it close, like a handset.

**Bench, Dec 31:** 30 FLEURS Hindi dev clips, 355 s of read speech. Phone = an 8 kHz μ-law round trip. One thread on a
4-vCPU Xeon (2.3 GHz, AVX-512). WER is word error against FLEURS's normalised text.

| Mode | WER | Speed, one core | Slowest step |
|---|---:|---:|---:|
| Live streaming (partial text as you speak), clean, beam 4 | 8.0% | 2.3x real time | 520 ms |
| Live streaming, phone, beam 4 | 7.9% | 2.3x | 606 ms |
| Live streaming, phone, beam 1 + low-CPU | 10.2% | 4.3x | 368 ms |
| **Finished utterance, phone, beam 4** (what the lab uses) | **7.9%** | **23x** | – |
| Finished utterance, phone, beam 1 | 8.5% | 26x | – |

- Telegram's own card says 10.4% on FLEURS Hindi. **Correction:** the first scoring said 5.9–7.8%, but that Python
  scorer split Hindi words into letters (`\w` doesn't match vowel signs). The table above is rescored.
- Live streaming re-decodes the open sentence, so it costs ~10x more than decoding each utterance once when it ends.
  The engine acts only on final transcripts, so the lab uses the finished-utterance mode.
- Any step can block for up to 0.6 s, so it must never run on the 20 ms tick (in the lab it runs on its own thread).
- English words come out in English letters ("Armed waters ने कहा…", "whole chair"); Sarvam writes them in Devanagari.
- The Hindi pack has no end-of-turn detector (the English pack does); our own VAD ends the utterance anyway.
- A demo "call" stitched from 6 clips ran at 21–25x through the page. One clip that peaks at −50 dBFS never reached
  TinyASR: the production gate (floor −45) wouldn't send it to Sarvam either.
- **Still to learn, from real calls on .88:** noisy 8 kHz Hinglish speech, numbers and amounts, short answers ("हाँ",
  "नहीं"), and CPU per call-minute on .88's own CPU.

## TinyASR, real calls on .88 · Jan 1

`vadlab offline` (neon `7bd5586`, built on .88), `hi-mr-ur.tzf`, language `hi`, one thread. Input: the 4 caller-only
recordings on .88. These are the tester's own test calls (workflow 27, direct SIP via voice_agent_230, the talker gate
calls in the next section): Dec 26 ×1 and Dec 30 ×3, **3.9 call-minutes**, all 16 kHz mono. Sarvam's side: the same
calls' 33 `stt.transcript` lines. CPU: Intel Xeon Gold 6240R @ 2.40 GHz, 32 vCPUs. Production ran beside it with 0
calls. The per-call comparison (`tinyasr_vs_sarvam.md`, `tinyasr_utterances.tsv`) holds what was said, so it stays on
.88 (`~/tinyasr/run/beam4`, `beam1`).

Beam 4 (the default):

| Recordings | Call audio | Sent to the STT | Utterances (empty) | Decode time | Speed, one core | Decode p50 / p95 / max | Calls a core (est.) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 3.9 min | 2.5 min (63%) | 47 (31) | 6.6 s | 22.6x real time | 131 / 251 / 483 ms | 36 |

Against Sarvam (4 calls with transcripts): disagreement 56.3% of 158 words.

Beam 1 (the fastest):

| Recordings | Call audio | Sent to the STT | Utterances (empty) | Decode time | Speed, one core | Decode p50 / p95 / max | Calls a core (est.) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 3.9 min | 2.5 min (63%) | 47 (21) | 5.6 s | 26.3x real time | 109 / 269 / 421 ms | 42 |

Against Sarvam (4 calls with transcripts): disagreement 55.7% of 158 words.

**Speed matches the Dec 31 bench** (23x and 26x on the 4-vCPU Xeon). **The words don't.** Read per call, the
disagreement is mostly text TinyASR never wrote:
- **Beam 4 wrote 86 words against Sarvam's 158.** 31 of 47 utterances came back empty. 6 of those took 3–6 ms:
  TinyASR's own Silero VAD found no speech in them (in both runs). The others were decoded to nothing.
- **Beam 1 wrote 145 words**, finding most of what beam 4 dropped. But 6 utterances came out as one of two stock
  phrases that match nothing Sarvam wrote at that point, and one more real sentence ended with one of them. From the text
  alone, those can't be told apart as silence, a background voice, or a garbled line.

| Pattern | Beam 4 | Beam 1 |
|---|---|---|
| Numbers and amounts | none spoken in these calls (0 digit tokens on either side): **not tested** | same |
| Short answers Sarvam wrote (9: हाँ, जी, अच्छा, हलो…) | 7 missed, 2 right. 2 of the 7 were background voices (tester's labels), which a miss doesn't hurt | same 7 missed |
| Hinglish | 5 words in English letters (one call), 1 of them a non-word for "ma'am". Elsewhere "मैम" and "हेलो" stayed in Devanagari. Sarvam writes them all in Devanagari | same |
| Extra text where Sarvam had none | 0 | 6 utterances (+1 tail), the stock phrases above |

**The 3 calls with the most disagreement** (beam 4):
1. Dec 26, office with colleagues nearby, **73%**: text for 4 of 19 utterances. Missed most of the short answers, 3
   full sentences at the tester's level (−15 to −16 dBFS), and 2 lines at background level (−29, −33).
2. Dec 30, speakerphone, **70%**: text for 3 of 10 utterances. 3 had no speech for TinyASR's VAD, and the caller's name
   came out as a different name.
3. Dec 30, soft voice, **47%**: 2 of the tester's 5 sentences (both questions) came back empty. Beam 1 got both.

**Which side looks right, where the text makes it clear:** Sarvam in 5 cases: the caller's name, a verb that changed the
meaning, the word for "satisfied" in two calls, and "ma'am". TinyASR in 1 (a word in the speakerphone call that fits
the survey question where Sarvam's doesn't).

**Reading:** 4 calls and one tester's voice on one phone, so this is a first look, not a verdict. On this audio, TinyASR
at beam 4 returns about half the words Sarvam does, and beam 1 fills the gaps partly with invented text. Still untested:
numbers, other callers, other phones, and longer calls.

- **Done differently from the instructions:** `RECORD_CALLER_DIR` is the test engine's (`~/tgrec`), because production
  records no caller audio. Sarvam's lines came from the test engine's own log files, because these calls didn't run
  under the `vaani` service. Those logs are colour-coded (ANSI) text, and the offline parser needs `call_id=` in plain
  text, so the colour codes were stripped first (`sed 's/\x1b\[[0-9;]*m//g'`). Nothing was skipped: all 4 WAVs were
  16 kHz, and all 4 calls were in the log.

### Why the real calls went wrong: short answers (Jan 1)

The same clean FLEURS phone clips that scored 7.9% whole, cut to their first 2 or 4 words (timed by a full decode) and
padded like vadlab (1 s of silence before, 0.7 s after). Throwaway bench in the session scratchpad, 30 clips:

| Piece | Empty, beam 4 | Empty, beam 1 |
|---|---:|---:|
| 2 words (~0.8 s of speech) | 9 of 30 | 1 of 30 |
| 4 words | 4 of 30 | 1 of 30 |

- **More silence after the words doesn't help:** 7, 9 and 8 of 30 empty with 0.2 s, 0.7 s and 2 s after (beam 4).
- **Beam 1 rarely comes back empty, but it finishes the sentence with a guess:** "वैज्ञानिकों का" comes out as
  "वैज्ञानिकों का मेहनत करता है", and "यदि आप" as "यदि आपको बता दूँगा". That's the "stock phrases" on the real calls.
- **It does catch some short words:** 21 of 30 two-word pieces at beam 4, 2 of the 9 short answers on the real calls,
  and "hello" came through in the tester's own mic test. It just isn't reliable, and a missed "हाँ" is the agent not
  hearing a yes.
- **So the cause is the model, not the phone line or vadlab's cutting.** TinyASR was trained mostly on YouTube
  (YODAS), which is full of long sentences. Phone calls are mostly short answers.

## Talker gate, real calls · Dec 26–30 (shadow; direct SIP via voice_agent_230)

`BARGE_IN_TALKER_GATE=shadow` (offset 12 dB, the defaults): the gate learns the caller's own speech level from their
answers and judges each pause and each transcript said over the agent (`talker_gate` = `pass` / `block` on
`agent.barge_in.detected` and `stt.transcript`). Shadow only logs; nothing was blocked. Test engine on .88 (neon,
`~/realcall.sh`, logs `~/real-*.log`), workflow 27, the tester's mobile handset; who spoke each line is the tester's own
label. Earshot 1.2 @ 0.65, 200 ms, floor −45 as production.

| Call | Run | Setting | Tester's lines over the agent | Background lines | Learned level |
|---|---|---|---|---|---|
| 1 · Dec 26 | 37926 | office, colleagues nearby | 6, at −9 to −24: **0 blocked** | 6, at −28 to −41: 3 blocked (4 at offset 9) | −23, then **−28** |
| 2 · Dec 30 18:19 IST | 37936 | speakerphone on the desk | 3, at −15 to −17: **0 blocked** | "हाँ हाँ" −33: **blocked** | −19.2 |
| 3 · Dec 30 22:19 IST | 37937 | soft voice, handset | 5, at −17 to −25: **0 blocked**, 0 false pauses | none | −24.6 → −20.6 |
| N3 · Dec 30 22:43 IST | 37941 | another person talking nearby | 7, at −18 to −24: **0 blocked** | "यह तेरा भूत बना बना के बहुत मारेंगे" −36.5 and "हाँ" −44: **both blocked** | −19.0 → −21.5 |

- **The gate never blocked the tester's voice** (21 lines over 4 calls) and would have stopped 6 of the 9 background
  lines it judged. In N3 the background line really did cut the agent and became the caller's answer (shadow: not
  blocked).
- **Gap 1: nothing to compare against before the first answer.** Call 2's first caller turn, "वह अभी" (−29, not the
  tester), came before any level was learned (`talker_gate="no_ref"`) and was taken as the answer; the agent asked the
  name again.
- **Gap 2: learning a background line.** Call 1 learned a colleague's line said while the agent listened: the level
  moved from −23 to −28, letting quieter background through. Proposed (not built): don't learn a line the gate would
  block; weight the level toward louder turns.
- N2 (run 37940, gate off, a person nearby): 4 of the 5 pauses that started an interruption were at −29 to −42, the
  tester's own at −15; the gate's verdicts weren't logged.
- Also seen: a confirmed interruption keeps the agent silent until the STT's final transcript: 2.8–3.9 s on all 5 in N3,
  7.3 s once in N2 (a long sentence). Not the gate.
- Before `on`: fix both gaps, then a call with the gate `on`.

## Real calls · Dec 23 (direct SIP via voice_agent_230; Earshot 1.2 @ 0.65, 200 ms wait)

Test engine on .88 (`TELEPHONY=sip`), same barge-in settings as production, tester on a mobile handset.

Every pause logged in SigNoz over 30 days (`speech_db` = the loudest hop the model called speech; runs 37828–37830 on
Dec 17 over ARI, 37915 and 37917 on Dec 23 over SIP, no floor):

| Outcome | Count | `speech_db` |
|---|---:|---|
| Real interruption, confirmed | 15 | −7.3 to −27.0 (one at −72.2, below) |
| False, quiet | 2 | **−51.8, −52.2** (agent silent 2.5 s and 4.2 s) |
| False, loud | 1 | −28.6 (no words: a cough or a voice nearby) |
| Held as acknowledgement | 1 | −20.1 |

- The background sat at −65 to −70 dBFS on every call. The −72.2 confirmed one (run 37830) was a quiet trigger whose
  pause the caller happened to talk into; with a floor, the caller's speech would have paused the agent by itself.
- **Floor −45:** 7 dB above both quiet false stops and 18 dB below the quietest real interruption. The lab's −33 lost
  real interruptions on the laptop mic, whose voices sit far lower than a handset's.
- A level floor can't fix the −28.6 kind: loud non-speech is left to the 2 s false-interruption resume.

Run 37918 (18:20 IST, 58 s), `VAD_MIN_DBFS=-45`. The tester made quiet background noise during the agent's turns and
interrupted twice:

| Time (IST) | What the caller said | `speech_db` | `background_db` | Result |
|---|---|---|---|---|
| 18:21:07 | "मैम बिजली, मैम" over the agent | −22.4 | −65.8 | confirmed, cut after 604 ms paused |
| 18:21:17 | "बिल्कुल असंतुष्ट" over the agent | −25.8 | −67.1 | confirmed, cut after 1084 ms paused |

- **0 false stops** (run 37915, no floor: 3), both real interruptions caught, and the tester heard no stray pauses.
- Not VAD: the caller's "बीजेपी" is in the recording but Sarvam returned only "हाँ।" for it (STT, same on ARI).
- The peer sent RTP only while the caller spoke on runs 37917–37918 (86 and 631 packets in 45 and 58 s); the engine
  fills the gaps with silence for the STT and VAD, so the floor sees the same levels.

## Production check · Dec 17 (first call on Earshot 1.2 @ 0.65, 200 ms wait)
Run 37828, 56 s, phone handset. The caller tried close to the mic, loud, and 1 m away.

| Time (IST) | What the caller said | `speech_db` | `background_db` | Result |
|---|---|---|---|---|
| 22:40:49 | "ठीक है" over the agent | −20.1 | −69.6 | paused 683 ms, held as an acknowledgement, reply resumed |
| 22:41:01 | "महंगाई है मैम" over the agent | −7.3 | −67.8 | confirmed, reply cut after 1192 ms paused |

- On a real phone line the background sits near −70 dBFS (the tracker's floor), and the handset voice is **50–60 dB above
  it**. On the laptop mic it was only 6–8 dB above. A gap rule can be far stricter on calls than the lab allows.
- Only two pauses were logged. The pause lines are the only place loudness is logged, so if the 1 m test was spoken over the agent,
  Earshot 1.2 did not pause for it.

Run 37829 (22:47–22:49 IST, 84 s): the caller talked over the agent close to the mic and from 1 m.

| Time (IST) | What the caller said | `speech_db` | `background_db` | Paused before cut |
|---|---|---|---|---|
| 22:48:07 | "लेकिन मैम, एक चीज़ और मुझे जाननी है" | −24.9 | −70.0 | 2692 ms |
| 22:48:11 | "कि मुझे अपना पूरा नाम बताना पड़ेगा…" | −14.8 | −68.9 | 3433 ms |
| 22:48:39 | "मेरा नाम नितेश कुमार है" | −25.2 | −68.6 | 1517 ms |
| 22:48:47 | "कौन सी वर्तमान सरकार मैम?" | −25.0 | −68.6 | 1783 ms |
| 22:49:01 | "मैम वैसे तो देखिए अगर" | −27.0 | −68.1 | 3136 ms |
| 22:49:05 | "कहा जाए कि अगर आप" | −25.1 | −68.5 | 976 ms |

- 6 pauses, all 6 confirmed by a transcript, 0 false interruptions.
- Close to the mic and 1 m away logged almost the same level (−25 to −27 dBFS; one −15). The phone's own gain control
  evens out distance, so the loudness rule cannot tell a near caller from a far one. A rule could still sit well below
  −27 dBFS, about 40 dB over this line's background, and keep every real interruption seen so far.
- `speech_db` is the loudest hop in the vote window when the pause starts (the first ~0.2 s of speech), not the
  whole utterance.
- `paused_ms` is the caller's phrase plus the STT's reply. The agent is already silent during it.

Run 37830 (22:56–22:57 IST, 64 s): a YouTube news video played on a laptop 1–1.5 m from the phone. The caller also
spoke at times.

| Time (IST) | Transcript that confirmed the pause | Source | `speech_db` | `background_db` |
|---|---|---|---|---|
| 22:57:05 | "कांग्रेस के नेताओं को सुनेंगे" | video | −72.2 | −70.0 |
| 22:57:09 | "जी, आपको मैं" | caller | −11.2 | −65.8 |
| 22:57:11 | "जी, आपको मेरा नाम क्यों चाहिए?" | caller | −14.6 | −65.9 |
| 22:57:14 | "सरकारी स्कूल के हॉस्टल में 39 छात्रों… हेलो" | video + caller | −25.4 | −66.7 |
| 22:57:47 | "गेहूं घोटाला सामने आया" | video | −25.3 | −66.1 |
| 22:57:49 | "मुश्किल में डाल दिया। कई विपक्षी दल…" | video | −22.6 | −68.5 |

- The video reached the line at the caller's own level (−22 to −25 dBFS, the same as the caller's 1 m voice in run 37829);
  the phone's gain control lifts it. Sarvam transcribed it word for word, so every video pause was "confirmed" and cut
  the reply. Video lines also became caller turns, and the agent ended the call on one.
- No floor or gap separates it. A floor above −25 would also block real callers (−25 to −27 in run 37829).
- The VAD did its job: this is clear speech. Talk from a TV is a conversation-level problem, for the transcript filter or the
  prompt, not the VAD.
- One pause started on hops at −72 dBFS, at the line's background. Earshot 1.2 called near-silence speech and Sarvam
  still heard words in it. A floor around −50 dBFS would only stop pauses like this one.
The same two sessions (A: 24 marks; B: 5 min office noise, all stops false), at the waits production could use.

| Setup | A: caught | A: false | B: false | B: dead air | B: stuck |
|---|---|---|---|---|---|
| 2.0 @ 0.65, 500 ms (production until Dec 17) | 19/24 | 1 | 25 | 134 s | 7 |
| 2.0 @ 0.65, 400 ms | 22/24 | 3 | 29 | 157 s | 9 |
| 2.0 @ 0.65, 300 ms | 23/24 | 7 | 31 | 171 s | 9 |
| 2.0 @ 0.8, 500 ms | 11/24 | 0 | 18 | 81 s | 2 |
| 1.2 @ 0.65, 500 ms | **10/24** | 2 | 8 | 22 s | 0 |
| 1.2 @ 0.65, 400 ms | 14/24 | 2 | 10 | 32 s | 0 |
| 1.2 @ 0.65, 250 ms | 22/24 | 3 | 19 | 50 s | 0 |
| **1.2 @ 0.65, 200 ms** | **24/24** | 4 | 23 | 60 s | **0** |
| 1.2 @ 0.5, 500 ms | 21/24 | 3 | 22 | 88 s | 1 |
| 1.2 @ 0.5, 400 ms | 24/24 | 4 | 29 | 105 s | 2 |
| 1.2 @ 0.5, 300 ms | 24/24 | 5 | 33 | 121 s | 2 |

Earshot 1.2's speech score dips between syllables, so its runs are short: a long wait throws real speech away.

## Sweep · Dec 16
The two saved sessions were replayed through 61 lane setups (`tools/vadlab/sweep.mjs`, same server code). The lab
lanes reproduced the screenshot's numbers exactly.

- **A:** `vadlab-2026-12-16-10-09-29.wav`, session 7, 24 marked interruptions.
- **B:** `vadlab-2026-12-14T08-05-46-969Z.wav`, 5 min of office noise, unmarked. All its stops count as false, so B is an
  upper bound.

| Setup | A: caught | A: false | B: false | B: dead air | B: stuck | B: STT |
|---|---|---|---|---|---|---|
| 2.0 @ 0.65, 200 ms (production) | 24/24 | 7 | 33 | 188 s | 9 | 83% |
| 2.0 @ 0.75, 200 ms | 24/24 | 5 | 32 | 157 s | 5 | 79% |
| 2.0 @ 0.8, 200 ms | 24/24 | 3 | 32 | 133 s | 3 | 74% |
| 2.0 @ 0.85, 200 ms | 23/24 | 1 | 30 | 105 s | 1 | 66% |
| **1.2 @ 0.65, 200 ms** | **24/24** | 4 | 23 | 60 s | **0** | 46% |
| **1.2 @ 0.65, 200 ms, floor −44** | **24/24** | 4 | 20 | 52 s | **0** | 46% |
| 1.2 @ 0.65, 200 ms, floor −42 | 23/24 | 4 | 17 | 39 s | 0 | 45% |
| 1.2 @ 0.6, 200 ms, floor −42 | 24/24 | 6 | 17 | 53 s | 1 | 50% |
| 1.2 @ 0.7, 200 ms | 22/24 | 1 | 13 | 31 s | 0 | 43% |
| 1.2 @ 0.65, 250 ms | 22/24 | 3 | 19 | 50 s | 0 | 46% |
| 1.2 @ 0.65, 300 ms | 20/24 | 2 | 16 | 43 s | 0 | 46% |
| 1.2 @ 0.65, 300 ms, floor −40 | 18/24 | 2 | 8 | 17 s | 0 | 43% |
| 1.2 @ 0.65, 300 ms, gap 8 / 10 / 12 / 15 | 20 / 16 / 9 / 6 of 24 | 2 / 2 / 1 / 1 | 15 / 14 / 14 / 7 | – | 0 | 46% |
| 1.2 @ 0.65, 200 ms, gap 6 / 8 / 10 | 23 / 22 / 22 of 24 | 4 | 23 / 23 / 21 | – | 0 | 46% |
| TinySilero 0.5, 200 ms | 23/24 | 8 | 24 | 92 s | 2 | 54% |

**What it shows**
- **The model matters most.** On B, 2.0 has 30–33 false stops at any threshold that still catches the speech, while 1.2
  has 20–23, with no stuck stops.
- **The wait costs real speech.** The 24 presses lasted 0.7–2.8 s, but the VAD's speech runs inside them break up, so
  250 ms loses 2 and 300 ms loses 4.
- **On this laptop mic the voice is only about 6–8 dB above the room** (background about −49 dBFS, presses average −29 to
  −39 dBFS).
  - A gap of 6 already loses one press, and gap 20 caught 0/24.
  - A floor above about −44 starts to lose presses.
  - A handset puts the mouth centimetres from the mic, so phone calls should allow a much larger gap. That is what the
    engine logs are for.

## Sessions

### 8 · Dec 21 · 0.6 min · office, colleagues talking nearby, tester silent · no Space marks
Saved as `vadlab-2026-12-21-11-09-54.wav` (37.5 s). Room background −48 dBFS. The babble never stopped: hops at a median
of −41 dBFS with peaks at −28, and no quiet second in the file. Every stop is false.

Live, every default lane was stopped for most of the file: 4–5 false stops, 22–32 s of dead air out of 37 s, and up to 3
stuck. The sweep below replays this file and sessions A and B from "Sweep · Dec 16" through the same lab code.

| Setup | A: caught | A: false | B: false / dead air / stuck | Dec 21: false / dead air / stuck |
|---|---|---|---|---|
| 2.0 @ 0.65, 200 ms | 24/24 | 7 | 33 / 188 s / 9 | 4 / 30 s / 3 |
| **1.2 @ 0.65, 200 ms (production since Dec 17)** | **24/24** | 4 | 23 / 60 s / 0 | 5 / 30 s / 2 |
| 1.2 @ 0.65, 200 ms, floor −44 | 24/24 | 4 | 20 / 52 s / 0 | 5 / 30 s / 2 |
| 1.2 @ 0.65, 200 ms, floor −40 | 22/24 | 4 | 12 / 25 s / 0 | 5 / 27 s / 1 |
| 1.2 @ 0.65, 200 ms, floor −36 | 19/24 | 2 | 2 / 3 s / 0 | 4 / 9 s / 0 |
| 1.2 @ 0.65, 200 ms, floor −33 | 10/24 | 2 | 2 / 3 s / 0 | **0** |
| 1.2 @ 0.65, 200 ms, floor −30 | 5/24 | 1 | 0 | 0 |
| 1.2 @ 0.65, 200 ms, gap 10 / 12 / 15 / 18 | 22 / 18 / 10 / 1 of 24 | 4 / 4 / 3 / 1 | 21 / 19 / 11 / 4 | 5 / 6 / 4 / 3 |
| 1.2 @ 0.75, 200 ms | 15/24 | 2 | 8 / 13 s / 0 | 6 / 14 s / 0 |
| 1.2 @ 0.8, 200 ms | 9/24 | 0 | 3 / 5 s / 0 | 3 / 4 s / 0 |
| 1.2 @ 0.85, 200 ms | 3/24 | 0 | 0 | **0** |
| 1.2 @ 0.65, 300 ms | 20/24 | 2 | 16 / 43 s / 0 | 5 / 30 s / 2 |
| 2.0 @ 0.85, 200 ms, floor −36 | 18/24 | 1 | 2 / 3 s / 0 | 4 / 16 s / 0 |
| TinySilero 0.5, 200 ms | 23/24 | 8 | 24 / 92 s / 2 | 5 / 32 s / 3 |

- Only two setups have no false stops on this file: threshold 0.85, and a −33 floor. They catch 3 and 10 of the 24 real
  interruptions. On the laptop mic, colleagues a desk away are as loud as the tester, and they are real speech. No
  threshold, floor or gap separates them without deafening the agent.
- The leader stays 1.2 @ 0.65, 200 ms. A floor of −44 is free on this mic, but floor values don't carry over to the phone.
- The next useful test is on the phone path, not the laptop: a real call from this office with the handset on the desk,
  tester silent for 2 min, then the same call with the tester speaking. The pause lines' `speech_db` then show whether
  nearby colleagues reach the line below the callers' −25 to −27 dBFS (run 37829). If they do, `VAD_MIN_DBFS` can go
  in between them.

### 7 · Dec 16 · 1.9 min · office, 24 real interruptions (Space held)
Room background −49 dBFS. Saved as `vadlab-2026-12-16-10-09-29.wav`. The gap lane was set to 20 dB.

| Lane | Caught | False stops | Dead air | Stuck | STT |
|---|---|---|---|---|---|
| 2.0 (production) | 24/24 | 7 | 34 s | 1 | 91% |
| 2.0 @ 0.85 | 23/24 | 1 | 3 s | 0 | 90% |
| **1.2** | **24/24** | 4 | 12 s | 0 | 90% |
| 1.2 + floor −40, 300 ms | **18/24** | 2 | 8 s | 0 | 90% |
| 1.2 + gap 20 dB, 300 ms | **0/24** | 1 | 3 s | 0 | 89% |
| TinySilero (fixed) | 23/24 | 8 | 34 s | 0 | 92% |

### 6 · Dec 16 · 1.9 min · office, colleagues talking (quietly at first, then louder), tester silent
Room background −54 dBFS, much noisier than session 5's −69. Every stop is false.

| Lane | False stops | Dead air | Stuck | Longest stop | Heard as speech | STT |
|---|---|---|---|---|---|---|
| 2.0 (production) | 10 | 39 s | 2 | 10.0 s | 24% | 65% |
| 2.0 @ 0.85 | 7 | 29 s | 0 | 6.0 s | 11% | 49% |
| 1.2 | 5 | 13 s | 0 | 5.4 s | 8% | 42% |
| **1.2 + gap 12 dB** | **3** | 10 s | 0 | 3.9 s | 6% | 42% |
| **1.2 + floor −40** | **3** | **8 s** | 0 | 3.2 s | 4% | 42% |
| TinySilero (fixed) | 4 | 25 s | 2 | 10.0 s | 18% | 45% |

- **The gap rule adapted to the room.** Here background + 12 dB is about −42, the same as the floor, so both lanes stopped
  3 times. In session 5's quiet room the same 12 dB only asked for −57.
- **The floor and gap lanes' 3 stops came from the louder colleagues.** On a laptop mic, a colleague talking loudly
  nearby reaches the mic about as loud as the tester, so no loudness rule can separate them. On a handset the caller's
  mouth is centimetres from the mic, so the separation is much larger. Only the engine logs can show by how much.
- **TinySilero hears colleagues' speech well** (18% heard as speech, 2 stuck): it is a speech detector, not a
  background filter.

### 5 · Dec 15 · 2.0 min · YouTube video 1 m from the laptop, nobody speaking
Room background −69 dBFS. Every stop is false: the video is background speech.

| Lane | False stops | Dead air | Stuck | Heard as speech | STT |
|---|---|---|---|---|---|
| 2.0 (production) | 12 | **110 s of 120** | **11** | 83% | 100% |
| 2.0 @ 0.85 | 12 | 107 s | 10 | 59% | 100% |
| 1.2 | 2 | 11 s | 0 | 6% | 68% |
| 1.2 + gap 12 dB | 2 | 10 s | 0 | 6% | 68% |
| **1.2 + floor −40** | **0** | **0 s** | 0 | 0% | **9%** |
| TinySilero (fixed) | 3 | 7 s | 0 | 3% | 32% |

- **Finding:** a video playing near the caller keeps production paused almost the whole time, and a stricter threshold
  doesn't help.
- In a quiet room, "gap 12" only asks for −57 dBFS, which the video reaches. Here a gap would need about 25 dB to match
  the −40 floor.

### 4 · Dec 15 · 4.0 min · silence, cough, clap, video 1 m away, then a human voice · 3 Space marks

| Lane | Caught | False stops | Dead air | Stuck | STT |
|---|---|---|---|---|---|
| 2.0 (production) | 3/3 | 17 | 74 s | 3 | 57% |
| 2.0 @ 0.85 | 3/3 | 16 | 56 s | 3 | 48% |
| 1.2 | 3/3 | 11 | 27 s | 0 | 31% |
| 1.2 + gap 12 dB | 3/3 | 9 | 24 s | 0 | 31% |
| **1.2 + floor −40** | **3/3** | **5** | **10 s** | 0 | 25% |
| TinySilero (fixed) | **2/3** | 0 | 0 s | 0 | 23% |

The last 15 s held two long speech blocks with no Space held. Every Earshot lane stopped on them and counted it as
false, so if that was the tester's voice, each Earshot lane's false count is about 2 too high.

### 3 · Dec 14 · 1.5 min · office noise · 2 Space marks (earlier lab: no gap lane, TinySilero not yet fixed)

| Lane | Caught | False stops | Dead air |
|---|---|---|---|
| 2.0 (production) | – | 10 | 43 s (already paused by noise when the tester spoke) |
| 2.0 @ 0.85 | – | 11 | – |
| 1.2 | – | 9 | 16 s |
| **1.2 + floor −40** | **2/2** | **6** | **11 s** |
| TinySilero (before the fix) | 0/2 | – | – |

### 1–2 · Dec 14 · 5.0 min · office (typing, colleagues talking) · no Space marks
File: `vadlab-2026-12-14T08-05-46-969Z.wav`.

The table is a replay on Dec 15 through the current lab. Every stop counts as false, including any of the tester's own
speech.

| Lane | False stops | Dead air | Stuck |
|---|---|---|---|
| 2.0 (production) | 33 | 188 s | 9 |
| 2.0 @ 0.85 | 30 | 105 s | 1 |
| 1.2 | 23 | 60 s | 0 |
| 1.2 + gap 12 dB | 14 | 32 s | 0 |
| **1.2 + floor −40** | **8** | **17 s** | 0 |
| TinySilero (fixed) | 24 | 92 s | 2 |

The live run on Dec 14 gave:
- 1.2: 20 false stops, 48 s.
- 2.0: 31 false stops, 177 s, 9 stuck.
- 2.0 @ 0.75: 31 false stops, 147 s.
- RNNoise in front of 2.0: 41 false stops, 232 s. RNNoise keeps voices, so it makes this worse.

### Known voice · Dec 15 · synthetic
A TTS sentence, played loud and then 20 dB quieter (both marked), with 3 s of white noise before it (unmarked).

| Lane | 1.2 | 2.0 | 2.0 @ 0.85 | 1.2 + floor −40 | 1.2 + gap 12 | TinySilero (fixed) |
|---|---|---|---|---|---|---|
| Caught | 2/2 | 2/2 | 2/2 | **1/2** (missed the quiet one) | 2/2 | 2/2 |
| False stops | 1 | 0 | 0 | 1 | 1 | 0 |

A fixed floor can miss a soft voice. That's what the 20-press test with soft speech has to settle.

## What each change does (so far)
- **Earshot 2.0 → 1.2:** 2–6× fewer false stops in every session, and no missed real speech.
- **Stricter threshold on 2.0 (0.85):** little or no gain.
- **Loudness floor:** the biggest gain against background voices and video. It risks missing soft speech, and its value
  depends on the line's level.
- **Gap over background:** adapts to the room and the line. In a noisy room (session 6), 12 dB matched the −40 floor.
  In a quiet room (session 5) it was too small: try 20–25 dB there.
- **300 ms wait:** ignores coughs and claps, but loses about 1 real interruption in 6 (session 7). Keep 200 ms.
- **RNNoise:** worse (it keeps voices).
- **TinySilero:** fixed (it heard no quiet speech before). On the laptop mic it still hears too little: it missed 1 of 3
  real interruptions in session 4.

## Next tests
1. Production: one campaign on the Dec 15 build with `VAD_MODEL=earshot12`, `VAD_THRESHOLD=0.65` and
   `BARGE_IN_MIN_SPEECH_MS=200`, with no floor or gap. Then compare `speech_db` and `background_db` on false vs confirmed
   pauses, and set `VAD_MIN_SNR_DB` / `VAD_MIN_DBFS` from them.
2. Lab: save every session, so the sweep can replay it. A session with a video playing *and* Space presses is still
   missing.
3. Talker gate: fix the two learning gaps ("Talker gate, real calls"), then real calls with `BARGE_IN_TALKER_GATE=on`.
