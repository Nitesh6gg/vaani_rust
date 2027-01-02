# Answering-machine detection: end machine calls, retry the contact (design, v2)

Status: design, for the owner's review. **v2, Dec 30:** rewritten after reading what LiveKit, Vapi, Retell, ElevenLabs,
Exotel, Twilio, upstream Dograh and one independent study publish (§2). Three stages, cheapest first: a human-first
short check, then carrier/voicemail phrases, then an **optional** small Hindi/Hinglish LLM classifier for doubtful turns
(§6.5, switched separately, off by default). Multi-turn within a window; "uncertain" always means "treat as a person".
Shadow first, with a gate of under 0.5% of people wrongly marked machine (§7).

Kept from v1 (owner, Dec 28): hang up on voicemail, no message; carrier announcements hang up and retry as no answer;
IVRs log only; greet at once; step 0 in scope. **Changed from v1:** v1 acted only on phrases; v2 adds the optional
LLM stage (the owner's decision, §11), multi-turn checking, the human-first rule, the uncertain verdict, Dograh's
per-workflow toggle, and the 0.5% target. Code references checked against `neon` (`f723d6e`).

## 1. Why

An outbound call that reaches a machine (voicemail, a carrier announcement on an answered call, an IVR) is handled
like a person: greeted, transcribed, answered by the LLM, spoken to. The only way out is the LLM calling Dograh's
`end_call` tool with reason `voicemail_detected` (the example in its description, `src/dograh/tools.rs:151`), after at
least one paid turn. And **that ending is neither recorded as voicemail nor retried**:

```
LLM end_call {"reason":"voicemail_detected"}
  → handler/turn.rs run_tool, ToolKind::EndCall (:453): reason only logged (tool.end_call); Event::Closing{END_CALL_TOOL}
  → Summary.end_reason "end_call_tool" → Dograh call_disposition "end_call_tool"
  → Outcome::after (ari/outbound.rs:55; also sip/dial.rs:259): status "" (only calllog::dead_air reasons kept)
  → campaign/runner.rs finish_call: connected, status "" → no retry
```

`RetryConfig::eligible("voicemail")` (`dograh/campaign.rs:45`) is never called with "voicemail": `finish_call` retries
a connected call only as `"no_answer"`, and `retry_reason` (`runner.rs:129`) maps only busy/no-answer for unconnected
calls. So Dograh's `retry_on_voicemail` (default true) does nothing on Vaani (`OUTBOUND.md:166`).

Dograh's own "Enable Voicemail Detection" toggle (per workflow, in `workflow_configurations.voicemail_detection`) runs
only inside Dograh's engine: **on calls Vaani runs, switching it on does nothing today.**

**Why it matters:** contacts reached on a machine are lost instead of retried; each machine call costs a greeting plus
one or more LLM turns; machine calls are indistinguishable from real ones in Dograh's call list.

## 2. What others do, and what we take from it

| Who | Signal | Published result |
|---|---|---|
| Exotel, Twilio, Asterisk `AMD()` | Audio timing: initial silence, greeting length, silence after it; Twilio also tones | Exotel: 60–75% (docs), 80% (blog). Twilio: "close to 100%" only in the US, waiting for the beep |
| Beep detection (Vapi, optional, Twilio calls only) | A tone after the greeting | arXiv 2604.09675: a beep on only 0.3% of voicemails; 50.7% accuracy, 23% false alarms |
| LiveKit v2 (Dec 2026) | Transcripts from two STTs → LLM, every turn, up to 60 s | 92–93% of calls right; **0 people classed machine** in 514 test runs; ~10% end "uncertain" |
| Vapi, Retell, ElevenLabs | LLM on audio or transcript, polled or continuous | no independent numbers |
| Upstream Dograh `AnswerSupervisor` (main) | Pattern rules first, LLM only when they don't decide, every turn | none published |
| arXiv 2604.09675 (one author, English only) | A small tree model on 15 speech-timing features, no transcript | 96.1% on 764 calls; 0.3% people marked machine over 77,000 calls; 46 ms CPU |

What we take:
1. **The worst mistake is hanging up on a person** (LiveKit's words). Short answers with nothing machine-like are human
   at once; doubt is "uncertain", and uncertain is treated as a person.
2. **One verdict from the opening is not enough.** LiveKit replaced its single-turn v1 because split greetings, menus
   leading to voicemail and call screeners made the first verdict wrong by turn two or three. We check every final
   transcript inside a window.
3. **"Unavailable" is its own outcome** (LiveKit: full mailbox, number out of service): ends the call like voicemail,
   but the follow-up differs. Ours: `carrier_announcement`, retried as no answer.
4. **Greet at once; detect in the background.** Twilio's FAQ: its blocking mode causes "several seconds of silence and
   hung-up calls". Campaign 25 (median call 8 s) says the same.
5. **Audio timing alone is too weak to hang up on, and beeps are useless as a detector.** Timing goes to shadow, as
   training data for a model of our own later (§6.6).
6. **Nobody publishes a number for Hindi or any Indian language** (none of the sources above). We must measure it on
   our own calls before anything acts.
7. Upstream Dograh reached the same shape independently (rules first, LLM for the rest, every turn), which is some
   reassurance the layering is right.

## 3. Goals, non-goals, anti-goals

**Goals**
- G1: an outbound call answered by voicemail or a carrier announcement is recognised within `AMD_WINDOW_SECONDS` of the
  agent's start and hung up, on **both outbound paths**: ARI (`src/ari/outbound.rs`, AudioSocket) and direct SIP
  (`src/sip/dial.rs`, `TELEPHONY=sip`). Stages 1–2 need no LLM request; stage 3 (optional) one small one per doubtful turn.
- G2: Dograh records `voicemail_detected` or `carrier_announcement`; the campaign retries them under
  `retry_on_voicemail` and `retry_on_no_answer` respectively.
- G3 (step 0): the LLM's own `end_call(reason ~ "voicemail")` counts the same way, with no setting.
- G4: behind `AMD=off|shadow|on` (default `off`) and, for stage 3, `AMD_LLM=off|on` (default `off`). Acting also needs
  the workflow's Dograh toggle on (§6.9).
- G5: shadow logs every stage's verdict separately, so phrases alone and phrases + LLM are judged apart (§7).

**Non-goals**
- Leaving a message (owner, Dec 28). Navigating IVRs (logged only). Call screeners (iOS/Android): no stage targets them;
  a screener's questions read as a person and the agent answers, as today.
- Inbound calls (ARI and `src/sip/answer.rs`).
- Acting on audio timing (shadow only, §6.6). Early media (183 before the answer): SIP drops it at the 200
  (`sip/dial.rs`), ARI never sees it; such calls already end not connected. Fax/modem tones. Training a model now.
- Dograh's other voicemail settings (its timers, a separate provider/model/key): they tune Dograh's own engine (§6.9).

**Anti-goals** (a failure even if it detects machines well)
- **Hanging up on a person.** A hang-up needs a stage-2 phrase or a stage-3 machine answer; never timing, never one
  ambiguous word, never "uncertain", never a timeout or an LLM error.
- Any silence before the greeting, or any added delay before the agent answers a person.
- Per-frame allocation or per-frame work beyond a few compares; a long-lived task per call.
- Any change with `AMD=off` beyond step 0 (which only records and retries an ending that already happens).

## 4. Constraints

- CLAUDE.md invariants hold: 20 ms tick, no allocation per frame, STT fed always, barge-in = 5 cuts.
- The agent crate cannot see telephony or Dograh: the detector lives in `crates/agent`, gets its settings in
  `AgentConfig`, and is set only for outbound calls by `src/callagent.rs`.
- No new dependencies. Stage 3 reuses the call's LLM client and the extraction pattern (`extract.rs`: `LlmClient::stream`
  under a timeout, `parse_llm_json`). Tests as CLAUDE.md says (testkit mocks, polling; Postgres/Redis gated).

## 5. Approaches considered

| | A. Audio timing | B. Phrases only (v1) | C. LLM on every call (Dograh's `nitesh` branch) | **D. Layered (chosen)** | E. Our own timing model |
|---|---|---|---|---|---|
| How | VAD timing in the first 4–5 s | Sarvam finals vs phrase lists | Classify the first turn | Short check → phrases → LLM for doubtful turns only, every turn in a window | A small trained model on timing features |
| People wrongly hung up | High in India (TV, traffic, a chatty "हाँ जी बोलिए, कौन?") | Lowest | Prompt- and model-dependent; English-only prompt | Low: only clear phrases or a clear LLM verdict act | Unknown for Indian calls |
| Machines missed | Medium | Personal greetings with no stock phrase | Low | Low with stage 3; as B without | Unknown |
| Cost | none | none | one LLM request per call | none for stages 1–2; one small request per doubtful turn | ~46 ms CPU per call |
| Needs | — | phrase lists | — | phrase lists, a prompt | thousands of labelled calls |

**D**, because it keeps B's safety and zero cost for the common cases (people saying "हेलो", fixed carrier recordings),
and uses an LLM only where phrases can't decide. Stage 3 is separable: with `AMD_LLM=off`, D is exactly B plus the
human-first rule and multi-turn. **E** is the long-term replacement for stage 3 once shadow has produced labelled data;
not in this design.

## 6. Design

### 6.1 Step 0: the LLM's voicemail verdict counts (no setting)

- `crates/agent/src/calllog.rs`: `pub const VOICEMAIL: &str = "voicemail_detected"` and
  `pub const CARRIER_ANNOUNCEMENT: &str = "carrier_announcement"`; `dead_air()` also true for `CARRIER_ANNOUNCEMENT`.
- `handler/turn.rs run_tool`, `ToolKind::EndCall`: if the lower-cased reason contains `voicemail`, send
  `Event::Closing { reason: calllog::VOICEMAIL }` instead of `END_CALL_TOOL` (first reason still wins, `CallLog::ending`).
- `src/ari/outbound.rs Outcome::after`: keep the end reason as `status` when `dead_air(r) || r == calllog::VOICEMAIL`.
  Both paths call it (`ari/outbound.rs:123`, `sip/dial.rs:259`).
- `src/campaign/runner.rs finish_call`, connected branch: status `calllog::VOICEMAIL` → `self.retry(c, q, "voicemail")`;
  any other non-empty status → `"no_answer"` as today. `campaign.finished` gains `end_status = out.status`.
- Dograh's disposition: as today, an extracted `call_disposition` wins, else the end reason. The campaign retry reads
  `Outcome`, not the disposition, so it holds either way.

### 6.2 The detector: one state per call, three stages per transcript

`crates/agent/src/amd.rs` (new). `pub struct Amd { pub mode: AmdMode /* Shadow | On */, pub window: Duration,
pub llm: Option<AmdLlm> }`; `AgentConfig.amd: Option<Amd>` (`None` = off, or inbound). Per-call state in the agent:
`started: Instant` (agent start), `human: bool`, `verdict: Option<Verdict>`, `llm_calls: u8`, `llm_in_flight: bool`,
the window's finals so far (a `Vec<String>`, pushed per transcript, never per frame).

Hook: `handler/listening.rs on_final_transcript`, right after the `hung_up` check (before the talker gate, which could
drop a machine voice as background, and before `caller_cannot_hear`). For each final while `verdict.is_none()`,
`!self.ending` and `started.elapsed() < window`:

```
stage 1  human-first: short and plain        → human = true (stage 3 stops; stage 2 keeps watching)
stage 2  phrases: announcement / voicemail   → verdict (acts in `on`), IVR → logged
stage 3  (AMD_LLM=on) not human, no verdict,
         < 3 calls, none in flight           → classify in the background; the turn goes on meanwhile
window ends with no verdict                  → "undecided", logged; the call is a person's
```

The transcript then continues as today (it becomes a turn, is held, or is ignored) unless a verdict ends the call.
**The agent never waits for the detector:** a person is answered as fast as today.

### 6.3 Stage 1: human-first short check

A final is "short and plain" when it has at most 3 words (`hearing::words`, made `pub(crate)`) and every word is in a
small greeting/assent list: `hello`, `हेलो`, `हलो`, `hi`, `हाँ`, `हां`, `जी`, `haan`, `ji`, `yes`, `हाँ जी`, `बोलिए`,
`बोलो`, `कौन`, `who`, `speaking`, `नमस्ते`, `namaste`. Then `human = true`.

- Effect: stage 3 is never called for this call (the common case costs nothing).
- Stage 2 keeps watching to the window's end, so a split greeting ("Hello!" then "the person you are calling is not
  available…", LiveKit's documented gap) is still caught by its phrase. Stage 2's rules are written so a person
  never matches them (§6.4).
- Our call: words, not audio duration. Sarvam's finals carry no timing; a long "हेलो…" is still a person.

### 6.4 Stage 2: carrier announcements and voicemail phrases

`pub fn classify(text: &str) -> Option<Kind>`, `Kind = Announcement | Voicemail | Ivr`, on `hearing::words()`
(lower-case, nukta dropped, danda split). **Phrases a person does not say**: second-person, recorded wording.

- **Announcement** = a *recorded number-cue* (`आप जिस नंबर पर`, `जिस नंबर पर आप`, `the number you have dialled`,
  `the number you are calling`, `the subscriber you are calling`, `आपके द्वारा डायल`) **and** a *state-cue*
  (`switched off`, `not reachable`, `out of coverage`, `does not exist`, `not in service`, `बंद है`, `पहुँच से बाहर`,
  `कवरेज क्षेत्र से बाहर`, `मौजूद नहीं`, `उत्तर नहीं दे रहे`, `incoming calls barred`, `temporarily out of service`,
  `busy on another call`, `व्यस्त है`). v1's bare `नंबर` + `बंद है` is dropped: "मेरा दूसरा नंबर बंद है" is a person.
- **Voicemail** = one strong phrase (`leave a message`, `leave your message`, `after the beep`, `after the tone`,
  `record your message`, `voicemail`, `voice mail`, `mailbox`, `संदेश रिकॉर्ड`, `बीप के बाद`, `वॉइसमेल`) **or**
  (`is not available` / `can't take your call` / `cannot take your call`) **and** `message`.
- **Ivr** (logged only, never acts): `press 1`…`press 9`, `दबाएं`, `दबाइए`, `for english press`, `अंग्रेज़ी के लिए`.
- Indian announcements often play twice, sometimes in the circle's regional language first: the window (§6.8) is long
  enough for the Hindi or English repeat. Phase 0 (§8) confirms Sarvam's real spellings; lists grow by code change.

### 6.5 Stage 3 (optional, `AMD_LLM=on`): a small Hindi/Hinglish classifier

**Separate switch, off by default; everything else in this design works without it.**

- **When:** a final in the window that stages 1–2 did not decide, `human` false, at most 3 calls per call (LiveKit's
  `max_uncertain_turns` default), one in flight. Expected on a minority of calls (people who answer with a sentence,
  personal voicemail greetings); shadow measures the share and the cost.
- **How:** a short background request with the call's own LLM client (`AgentConfig.llm`, the workflow's model: Dograh's
  `use_workflow_llm` default), as `extract.rs` does: `LlmClient::stream` with its own `CancellationToken`, under
  `AMD_LLM_TIMEOUT` (default 2 s; LiveKit's `inference_timeout`, Dograh's budget 3 s). The result comes back as an
  `Event::Amd { generation, verdict }`. The call ending cancels it.
- **Input:** the window's caller finals so far, in order, nothing else (no workflow prompt, no call variables).
- **Output:** one JSON object `{"answer": "<label>"}`, parsed with `parse_llm_json`. Labels: `human`, `voicemail`,
  `unavailable` (→ `carrier_announcement`), `ivr`, `uncertain`. Also accepted, for Dograh's own prompts: `conversation`
  (→ human), `VOICEMAIL` (→ voicemail). **Anything else, a timeout or an error → uncertain.**
- **Verdicts:** `human` → `human = true` (stage 3 stops); `voicemail` / `unavailable` → verdict (acts in `on`); `ivr` →
  logged; `uncertain` → nothing, the next final may ask again.
- **Prompt** (draft; the builder tunes it on phase-0 transcripts, it stays in code with a test per label):

  > An AI agent placed an outbound phone call in India. Below is what the other side said in the first seconds, as
  > speech-to-text (Hindi, English or Hinglish, Devanagari or Latin, possibly misspelt). Decide who answered:
  > human — a person speaking ("हेलो, कौन बोल रहा है?", "haan ji boliye", "मैं अभी ड्राइव कर रहा हूँ").
  > voicemail — a recorded greeting asking to leave a message, personal or automatic.
  > unavailable — a carrier announcement: the number is switched off, not reachable, busy, out of coverage, or does
  > not exist ("आप जिस नंबर पर कॉल कर रहे हैं वह अभी बंद है").
  > ivr — a recorded menu ("press 1", "हिंदी के लिए 2 दबाएं").
  > uncertain — not enough to tell. If in any doubt, answer uncertain, never voicemail or unavailable.
  > Reply with only {"answer": "<one label>"}.

- **Dograh's custom prompt:** if the workflow's `voicemail_detection.system_prompt` is set, it replaces this one (the
  owner wrote it in Dograh's UI); the parser accepts its labels as above.
- **Cost:** shadow reports requests per 100 outbound calls and their tokens, from the LLM usage the client returns.

### 6.6 Audio timing (shadow data only)

A fixed-size `Timing` struct in the per-call state, fed once per tick from the `vad.detect(pcm)` verdict the tick
already computes: first-speech onset, longest unbroken speech, speech ratio, number of speech runs, over the window.
Logged once when the window closes. No buffers, no allocation. It never acts. It is the feature set approach E (a
model of our own, like arXiv 2604.09675) would train on, with the lab's labels.

### 6.7 What a verdict does

- `shadow`: log `amd.verdict` with `acted=false`; nothing else changes.
- `on`, and the workflow's Dograh toggle on (§6.9): Voicemail → `self.log.ending(calllog::VOICEMAIL)`; Announcement →
  `self.log.ending(calllog::CARRIER_ANNOUNCEMENT)`; then `self.end_call(reason)` + `self.hangup()` at once, exactly as
  `caller_cannot_hear` does (`handler/listening.rs:329`). The normal ending path runs the cuts (turn cancelled, TTS
  closed, queue flushed). A stage-2 verdict comes before the transcript becomes a turn: no LLM request. A stage-3
  verdict arrives later; any turn already started is cut like any ending.
- **The end-of-call extraction is skipped** for a detector ending: there was no conversation, it saves an LLM request,
  and it keeps an extracted `call_disposition` from masking the verdict. `Finisher.last = None`.
- The greeting is never delayed. A machine talking over it pauses it through barge-in, as today.
- **One verdict per call.** After it, no stage runs.

### 6.8 End reasons, dispositions and campaign retry

| Ending | `end_reason` / Dograh disposition | `Outcome.status` | Campaign retry (`RetryConfig::eligible`) |
|---|---|---|---|
| Detector: voicemail; or LLM `end_call` with "voicemail" | `voicemail_detected` | `voicemail_detected` | `"voicemail"` → `retry_on_voicemail` (default true) |
| Detector: carrier announcement (stage 2, or stage 3 `unavailable`) | `carrier_announcement` | `carrier_announcement` | `"no_answer"` → `retry_on_no_answer` |
| IVR, undecided, shadow verdicts, `AMD=off` | unchanged | unchanged | unchanged |

Retries go out on a caller ID not tried yet, as for any unanswered retry (`OUTBOUND.md:50`, `tried_caller_ids`).

### 6.9 Settings and Dograh's toggle

| Setting | Default | Meaning |
|---|---|---|
| `AMD` | `off` | Outbound only. `off` changes nothing. `shadow`: stages 1–2 (and 3 if `AMD_LLM=on`) run on **every** outbound call and only log. `on`: verdicts act on calls whose workflow has Dograh's "Voicemail Detection" on; other outbound calls are handled as in `shadow` |
| `AMD_LLM` | `off` | Stage 3. `on` adds the classifier for doubtful turns (§6.5), in shadow or on |
| `AMD_WINDOW_SECONDS` | `12` | Only finals this long after the agent's start are classified (4–30). 12 s covers an announcement's second-language repeat |
| `AMD_LLM_TIMEOUT_MS` | `2000` | Stage 3's deadline per request (500–5000); past it, uncertain |

Parsed in `src/config.rs` like `parse_talker_gate` (bad value → start-up error), logged at start.

**Dograh's toggle** is read where `call_limits` reads `workflow_configurations` (`src/dograh/store.rs:201`): only
`voicemail_detection.enabled` (bool, default false) and `voicemail_detection.system_prompt` (string, optional). It lands
in `LoadedWorkflow` and, through `callagent.rs`, in `Amd`. Our calls: the toggle is the per-workflow switch for **acting**
(the owner already sees it in Dograh's UI); shadow ignores it so measurement covers all traffic. The other fields are
not used. They differ by Dograh version: the `nitesh` branch has `use_workflow_llm`, `provider`, `model`, `api_key`,
`long_speech_timeout` (8 s); upstream `main` has `listening_window_ms`, `classify_budget_ms`, `voicemail_action` and
more. Reading only the two shared fields keeps us working after a Dograh upgrade. A workflow with
`use_workflow_llm: false` gets one warning per load and still uses its workflow LLM.

### 6.10 Logs, metrics, call history

- `amd.verdict` (INFO): `call_id`, `stage` (`human_first|phrase|llm`), `kind`
  (`human|voicemail|announcement|ivr|uncertain`), `text`, `after_ms` (from agent start), `mode`, `acted`, and for stage 3
  `llm_ms`, `llm_answer` (raw label).
- `amd.window` (INFO in shadow, DEBUG in on), once per call at the window's end: `outcome`
  (`human|voicemail|announcement|undecided`), `finals`, `llm_calls`, and the timing features.
- `vaani_amd_verdicts_total{stage, kind, acted}` and `vaani_amd_llm_total{result}` (`ok|timeout|error`)
  (`crates/metrics`, fixed label arrays like `campaign_outcome`).
- `Summary.amd: Option<{stage, kind, after_ms, acted}>` → `call.summary` field `amd`, and `gathered_context.amd` in
  Dograh, shadow verdicts included, so the lab finds them in Postgres. Transcript kept.

## 7. Rollout and the gate

1. Ship step 0 alone (records and retries what already happens).
2. Ship the detector. `AMD=shadow`, `AMD_LLM=off` on production outbound. Nothing changes for callers.
3. Lab phase 1 (§8) on stages 1–2. **Gate for acting on phrases:** of the labelled human openings, the 95% upper bound
   on those marked machine is **under 0.5%**: with zero errors that needs **at least 650 labelled people** (rule of
   three: 3 / 650 ≈ 0.46%); with errors, more. Also report machines caught and time to verdict (p50, p90).
4. `AMD=on` for one campaign (its workflow's Dograh toggle on); watch dispositions, retries, complaints.
5. **Stage 3, only if the owner wants it (§11):** `AMD_LLM=on` in shadow; same gate on the combined verdict, judged
   on its own; report extra machines caught and the cost per 100 calls. Then the owner decides.
6. Later, and not in this design: approach E trained on the shadow data, run beside stage 3 until it matches.

## 8. Lab and measurement

- **Phase 0, no code:** from Dograh's runs of past campaigns (25, 26), pull each call's first user transcripts; search
  them for announcement/voicemail/IVR words. Output: how common each machine kind is, Sarvam's real spellings for the
  lists and the prompt, and the share of first turns that are short and plain (stage 1's reach). Also check which
  production workflows have `voicemail_detection` set, and its exact shape.
- **Phase 1, shadow:** about 850 outbound openings labelled from their first 12 s (person, voicemail, announcement,
  IVR, screener, silence), aiming for ≥650 people. Per call: each stage's verdict, `after_ms`, the timing features.
  Report per stage: people marked machine, machines missed, undecided, time to verdict; for stage 3, cost.
- Recordings stay on the servers. Savings: LLM requests and TTS characters on calls labelled machine, before and after.

## 9. Tests (each fails if its behaviour breaks)

- `amd::classify`: Hindi, English, Hinglish, with and without nukta and danda; negatives from people ("फ़ोन बंद था",
  "मेरा दूसरा नंबर बंद है", "busy हूँ", "हेलो कौन", "message कर दो", "number बताइए", "अभी available नहीं हूँ").
- Stage 1: "हेलो", "हाँ जी बोलिए" → human; "हेलो आप कौन बोल रहे हैं मुझे अभी" (more than 3 words) → not short.
- Stage 3 parser: each label, Dograh's `conversation`/`VOICEMAIL`, garbage, empty → the right verdict or uncertain.
- Agent e2e (`crates/agent/src/e2e_tests.rs`, beside `three_hellos_after_the_agent_spoke_end_the_call_as_caller_cannot_hear`),
  `on` with the toggle on:
  - an announcement final in the window → hangup, `carrier_announcement`, **zero LLM requests**, no extraction;
  - a voicemail phrase → `voicemail_detected`; an IVR phrase → `acted=false`, the turn goes on;
  - "हेलो" then, 4 s later, a voicemail phrase → `voicemail_detected` (split greeting);
  - "हेलो" then a long doubtful sentence, `AMD_LLM=on` → **no classifier request** (stage 1 stopped stage 3);
  - `AMD_LLM=on`, mock LLM answers `voicemail` → hangup; answers `uncertain`, garbage, or stalls past the timeout →
    the call goes on, and the person's turn was answered with no added delay;
  - the toggle off → `acted=false`, as shadow. `shadow`: same inputs → `amd.verdict acted=false`, turns as normal.
    `off`, and `amd: None` (inbound): no `amd.*` lines.
- Window: a phrase after it → no verdict; only one verdict per call; at most 3 classifier requests per call.
- Step 0: `end_call {"reason":"voicemail_detected"}` → end reason `voicemail_detected`; other reasons stay `end_call_tool`.
- `Outcome::after`: `voicemail_detected` and `carrier_announcement` kept as status; `end_call_tool` not.
- Runner (gated, beside `a_dead_air_call_is_retried_as_no_answer`): connected + `voicemail_detected` → retry with
  `retry_reason` `voicemail` when `retry_on_voicemail`, none when false; `carrier_announcement` → `no_answer`.
- Both paths, beside `a_dead_air_outbound_call_reports_its_end_reason` (`ari/manager/tests/outbound.rs`) and
  `a_dead_air_call_reports_its_end_reason` (`sip/dial.rs`): a scripted announcement transcript ends the call with that
  status (SIP: BYE sent).
- Dograh: `voicemail_detection` read from `workflow_configurations` in both shapes (`nitesh` and upstream), missing,
  garbage → off.
- Config: `AMD`, `AMD_LLM` parse their values and reject others; window and timeout out of range rejected.

## 10. Left to the builder

- The exact phrase and stage-1 word lists after phase 0, within the rules in §6.3–6.4.
- The prompt's final wording and examples, within §6.5's labels and its "doubt → uncertain" rule.
- The `Timing` feature set, within "fixed size, fed once per tick".
- Docs: README rows; `OUTBOUND.md:166` rewritten; CLAUDE.md layout line for `amd.rs`.

## 11. Open (owner only)

1. **Stage 3, the LLM classifier:** build it now (off by default, switched on only after its own shadow gate), or
   build stages 1–2 first and decide on stage 3 after phase 1's numbers. The rest of the design is the same either way.
2. **Who labels ~850 call openings** (§8 phase 1), and permission to listen to those recordings (on the servers only).
   Until answered, phase 0 and the shadow rollout can proceed; the gate in §7 cannot.
3. **Dograh's toggle as the switch for acting** (§6.9): proposed yes. The alternative, `AMD=on` acting on every
   outbound call, ignores what the UI shows.

Calls made in this design for the owner to check: words not audio duration for stage 1 (§6.3); the agent never waits
for stage 3, so a stage-3 machine may cost one LLM turn first (§6.2); at most 3 classifier requests per call (§6.5);
only `enabled` and `system_prompt` read from Dograh's setting (§6.9); 12 s window (§6.9); ≥650 labelled people for the
0.5% gate (§7).
