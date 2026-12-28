# Answering-machine detection: end machine calls, retry the contact (design)

Status: design. Owner decisions Dec 28: hang up on voicemail (no message); act only on clear voicemail/announcement
words, audio timing shadow-only; carrier announcements hang up and retry as no answer; IVRs log only; greet at once;
step 0 in scope. One item open (§10). References checked against `neon` (`7ffcab7`).

## 1. Why

An outbound call that reaches a machine (voicemail, a carrier announcement on an answered call, an IVR) is handled
like a person: greeted, transcribed, answered by the LLM, spoken to. The only way out is the LLM calling Dograh's
`end_call` tool with reason `voicemail_detected` (the example in its description, `src/dograh/tools.rs:151`), after at
least one paid turn. And **that ending is neither recorded as voicemail nor retried**:

```
LLM end_call {"reason":"voicemail_detected"}
  → handler/turn.rs run_tool, ToolKind::EndCall: reason only logged (tool.end_call); Event::Closing{calllog::END_CALL_TOOL}
  → Summary.end_reason "end_call_tool"  → Dograh call_disposition "end_call_tool" (dograh/run.rs gathered_context)
  → Outcome::after (ari/outbound.rs:55; also sip/dial.rs:257): status "" (only calllog::dead_air reasons kept)
  → campaign/runner.rs finish_call: connected, status "" → no retry
```

`RetryConfig::eligible("voicemail")` (`dograh/campaign.rs:45`) is never called with "voicemail": `finish_call` retries
a connected call only as `"no_answer"`, and `retry_reason` (`runner.rs:129`) maps only busy/no-answer for unconnected
calls. So Dograh's `retry_on_voicemail` (default true) does nothing on Vaani (`OUTBOUND.md:166`).

**Why it matters to the business:** contacts reached on a machine are lost instead of retried; each machine call costs
a greeting plus one or more LLM turns; the LLM's voicemail verdicts are invisible in Dograh's call list.

## 2. Goals, non-goals, anti-goals

**Goals**
- G1: an outbound call answered by a voicemail or a carrier announcement is recognised from clear words within
  `AMD_WINDOW_SECONDS` of the agent's start and hung up, with no LLM request for it, on **both outbound paths**: ARI
  (`src/ari/outbound.rs`, AudioSocket) and direct SIP (`src/sip/dial.rs`, `TELEPHONY=sip`).
- G2: Dograh records `voicemail_detected` (Dograh's EndTaskReason) or `carrier_announcement`; the campaign retries them
  under `retry_on_voicemail` and `retry_on_no_answer` respectively.
- G3 (step 0): the LLM's own `end_call(reason ~ "voicemail")` counts the same way, with no setting.
- G4: behind `AMD=off|shadow|on`, default `off`; `shadow` logs verdicts without acting (as `BARGE_IN_TALKER_GATE`).

**Non-goals**
- Leaving a message: not now, owner Dec 28.
- Inbound calls (ARI and `src/sip/answer.rs`): the caller chose to call.
- Acting on audio timing (measured in shadow only, §5.3); acting on IVRs (logged only).
- Early media (183 before the answer): SIP drops it at the 200 (`sip/dial.rs:227`), ARI never sees it; such calls
  already end with a SIP code and a not-connected status. Fax/modem tones. Training a model.

**Anti-goals** (a failure even if it detects machines well)
- **Hanging up on a person.** A verdict needs a stock machine phrase, never timing or one ambiguous word (§5.2).
- Any silence before the greeting: campaign 25 (median call 8 s, most hang up after the greeting) says it loses people.
- Per-frame allocation, a new task per call, or noticeable CPU per call.
- Any change with `AMD=off` beyond step 0 (which only records and retries an ending that already happens).

## 3. Constraints

- CLAUDE.md invariants hold: 20 ms tick, no allocation per frame, STT fed always, barge-in = 5 cuts.
- The agent crate cannot see telephony or Dograh: the detector lives in `crates/agent`, gets its settings in
  `AgentConfig`, and is set only for outbound calls by `src/callagent.rs`.
- No new dependencies. Tests as CLAUDE.md says (testkit mocks, polling; Postgres/Redis tests gated).

## 4. Approaches considered

| | A. Audio timing in the tick | B. Transcript phrases (**chosen**) | C. LLM classifier call |
|---|---|---|---|
| How | VAD per frame: first-speech onset, longest unbroken speech, speech ratio in the first 4–5 s | Sarvam finals in the window matched against Hindi/English/Hinglish phrase lists | A small prompt on the first transcript |
| Wrong "machine" on a person | **High in India** (TV, traffic, a chatty "हाँ जी बोलिए, कौन बोल रहा है?") | **Low**: people don't say "after the beep" or "आप जिस नंबर पर कॉल कर रहे हैं" | Medium, prompt- and model-dependent |
| Missed machines | Medium | Personal greetings with no stock phrase | Low |
| Cost | a few compares per tick | one match per final in the window | an LLM request on every outbound call |

Asterisk `AMD()` and Twilio time speech and silence (A); Vapi, Retell, ElevenLabs read the transcript (B/C). Published
heuristic AMD is ~70–85% accurate. **B acts; A runs in shadow to collect data** (owner, Dec 28): B reuses the STT every
call already pays for and has the lowest false-machine risk. C is rejected: an LLM call on every human call to save one
on machine calls, and step 0 already makes the main LLM's verdict count.

## 5. Design

### 5.1 Step 0: the LLM's voicemail verdict counts (no setting)

- `crates/agent/src/calllog.rs`: `pub const VOICEMAIL: &str = "voicemail_detected"` and
  `pub const CARRIER_ANNOUNCEMENT: &str = "carrier_announcement"`; `dead_air()` also true for `CARRIER_ANNOUNCEMENT`.
- `handler/turn.rs run_tool`, `ToolKind::EndCall`: if the lower-cased reason contains `voicemail`, send
  `Event::Closing { reason: calllog::VOICEMAIL }` instead of `END_CALL_TOOL` (first reason still wins, `CallLog::ending`).
- `src/ari/outbound.rs Outcome::after`: keep the end reason as `status` when `dead_air(r) || r == calllog::VOICEMAIL`.
  Both paths call it (`ari/manager/call.rs:138` via `agent_done`, `sip/dial.rs:257`), so both get it.
- `src/campaign/runner.rs finish_call`, connected branch: status `calllog::VOICEMAIL` → `self.retry(c, q, "voicemail")`;
  any other non-empty status → `"no_answer"` as today. `campaign.finished` gains `end_status = out.status`.
- Dograh's disposition: as today, an extracted `call_disposition` wins, else the end reason (`gathered_context`). The
  campaign retry reads `Outcome`, not the disposition, so it holds either way.

### 5.2 The detector (`crates/agent/src/amd.rs`, new)

- `pub struct Amd { pub mode: AmdMode /* Shadow | On */, pub window: Duration }`; `AgentConfig.amd: Option<Amd>`
  (`None` = off). `src/callagent.rs`: `prepare` has `info.direction`; `Prepared` gains `outbound: bool` so
  `into_agent` sets `amd` only when `cfg.amd.is_some() && outbound` (our call: the smallest plumbing).
- `pub fn classify(text: &str) -> Option<Kind>`, `Kind = Voicemail | Announcement | Ivr`, matched on
  `hearing::words()` (made `pub(crate)`: lower-case, nukta dropped, danda split). **Two cues where one is ambiguous:**
  - Announcement = number-cue (`number`, `नंबर`, `dialled`, `जिस नंबर`, `कॉल कर रहे`) **and** state-cue
    (`switched off`, `not reachable`, `out of coverage`, `does not exist`, `बंद है`, `पहुँच से बाहर`,
    `कवरेज क्षेत्र से बाहर`, `मौजूद नहीं`, `उत्तर नहीं दे रहे`, `incoming calls barred`, `temporarily out of service`).
  - Voicemail = one strong phrase (`leave a/your message`, `after the beep/tone`, `record your message`, `voicemail`,
    `mailbox`, `संदेश रिकॉर्ड`, `बीप के बाद`) **or** `not available`/`can't take your call` **and** `message`.
  - Ivr (logged only): `press 1`…`press 9`, `दबाएं`, `for english press`.
  First lists from §7 phase 0 (how Sarvam actually writes these); they grow from shadow logs, by code change.
- Hook: `handler/listening.rs on_final_transcript`, right after the `hung_up` check (so before the talker gate, which
  could drop a machine voice as background, and before `caller_cannot_hear`): if `cfg.amd` is set, no verdict yet,
  `!self.ending`, the transcript arrives within `window` of the agent's start, and `classify` matches → verdict.
  **One verdict per call** (our call); transcripts after the window are never classified.
- `Ivr` never acts, in `on` either (owner): logged with `acted=false`, the call carries on.

### 5.3 Audio timing (shadow data only)

A fixed-size `Timing` struct in `Amd`'s per-call state, fed once per tick from the `vad.detect(pcm)` verdict the tick
already computes (`handler/mod.rs process_frame`, `speaking.rs`): first-speech onset, longest unbroken speech, speech
ratio, transcript count, over the window. Logged once when the window closes. No buffers, no allocation. It never acts.

### 5.4 What a verdict does

- `shadow`: log `amd.verdict` with `acted=false`; nothing else changes.
- `on`, Voicemail → `self.log.ending(calllog::VOICEMAIL)`; Announcement → `self.log.ending(calllog::CARRIER_ANNOUNCEMENT)`;
  then `self.end_call(reason)` + `self.hangup()` at once, exactly as `caller_cannot_hear` does. The transcript never
  becomes a turn: no LLM request. The normal ending path runs the cuts (turn cancelled, TTS closed, queue flushed).
- **The end-of-call extraction is skipped** for a detector ending (our call): there was no conversation, it saves an
  LLM request, and it keeps an extracted `call_disposition` from masking the verdict. `Finisher.last = None`.
- The greeting is never delayed. A machine talking over it pauses it through barge-in, as today.

### 5.5 End reasons, dispositions and campaign retry

| Ending | `end_reason` / Dograh disposition | `Outcome.status` | Campaign retry (`RetryConfig::eligible`) |
|---|---|---|---|
| Detector: voicemail; or LLM `end_call` with "voicemail" | `voicemail_detected` | `voicemail_detected` | `"voicemail"` → `retry_on_voicemail` (default true) |
| Detector: carrier announcement | `carrier_announcement` | `carrier_announcement` | `"no_answer"` → `retry_on_no_answer` |
| IVR, shadow verdicts, `AMD=off` | unchanged | unchanged | unchanged |

Retries go out on a caller ID not tried yet, as for any unanswered retry (`OUTBOUND.md`, `tried_caller_ids`), with
`retry_reason` in the contact's variables. Both reasons appear in Dograh's call list and its disposition mapping.

### 5.6 Settings (README rows)

| Setting | Default | Meaning |
|---|---|---|
| `AMD` | `off` | Outbound only. `off` changes nothing; `shadow` logs verdicts and timing (`amd.verdict`, `amd.timing`, `vaani_amd_verdicts_total`); `on` hangs up on clear voicemail and carrier-announcement words (`voicemail_detected`, `carrier_announcement`), retried by the campaign |
| `AMD_WINDOW_SECONDS` | `8` | Only what the callee says this long after the agent starts is classified (1–30) |

Parsed in `src/config.rs` like `parse_talker_gate` (bad value → start-up error), logged at start.

### 5.7 Logs, metrics, call history

- `amd.verdict` (INFO): `call_id`, `kind` (`voicemail|announcement|ivr`), `text`, `after_ms` (from agent start),
  `mode`, `acted`.
- `amd.timing` (INFO in shadow, DEBUG in on): `first_speech_ms`, `longest_speech_ms`, `speech_ratio`, `transcripts`.
- `vaani_amd_verdicts_total{kind, acted}` (`crates/metrics`, fixed label arrays like `campaign_outcome`).
- `Summary.amd: Option<{kind, after_ms, acted}>` → `call.summary` (`callagent.rs log_summary`) field `amd`, and
  `gathered_context.amd` in Dograh, shadow verdicts included, so the lab can find them in Postgres. Transcript kept.

## 6. Shadow first, then on

1. Ship step 0 alone (records and retries what already happens).
2. Ship the detector; `AMD=shadow` on production outbound. Nothing changes for callers.
3. Lab (§7). Gate: zero false machine verdicts in ≥500 labelled human openings (rule of three: under ~0.6% at 95%
   confidence); verdict p50 ≤ 5 s after the agent's start.
4. `AMD=on` for one campaign; watch dispositions, retries, complaints. Then the owner decides the default.

## 7. Lab and measurement

- **Phase 0, no code:** from Dograh's runs of past campaigns (25, 26), pull each call's first user transcripts; search
  them for announcement/voicemail words. Output: how common machines are, and Sarvam's real spellings for the lists.
- **Phase 1, shadow:** ~500 outbound openings labelled from their first 10 s (person, voicemail, announcement, IVR,
  silence; who and permission: §10). Per call: shadow verdict, `after_ms`, the timing features. Report false machine,
  missed, time to verdict, and which timing rule (if any) would catch the misses with no extra false machine.
- Recordings stay on the servers. Savings: LLM requests and TTS characters on calls labelled machine, before and after.

## 8. Tests (each fails if its behaviour breaks)

- `amd::classify`: Hindi, English, Hinglish, with/without nukta and danda; negatives from people ("फ़ोन बंद था",
  "busy हूँ", "हेलो कौन", "message कर दो", "number बताइए", "अभी available नहीं हूँ").
- Agent e2e (`crates/agent/src/e2e_tests.rs`, beside `three_hellos_…_caller_cannot_hear`), `on`: a final "आप जिस नंबर
  पर कॉल कर रहे हैं वह अभी बंद है" in the window → hangup, `carrier_announcement`, **zero LLM requests**, no extraction;
  a voicemail phrase → `voicemail_detected`; an IVR phrase → `acted=false`, the turn goes on. `shadow`: same input →
  `amd.verdict acted=false`, LLM turn happens. `off`, and `amd: None` (inbound): no `amd.*` lines.
- Window: a phrase after it → no verdict; a person-like transcript then a voicemail phrase inside it → verdict; only
  one verdict per call.
- Step 0: `end_call {"reason":"voicemail_detected"}` → end reason `voicemail_detected`; other reasons stay `end_call_tool`.
- `Outcome::after`: `voicemail_detected` and `carrier_announcement` kept as status; `end_call_tool` not.
- Runner (gated, beside `a_dead_air_call_is_retried_as_no_answer`): connected + `voicemail_detected` → retry with
  `retry_reason` `voicemail` when `retry_on_voicemail`, none when false; `carrier_announcement` → `no_answer`.
- Both paths, beside the dead-air tests (`ari/manager/tests/outbound.rs a_dead_air_outbound_call_reports_its_end_reason`,
  `sip/dial.rs a_dead_air_call_reports_its_end_reason`): a scripted announcement transcript ends the call with that
  status (SIP: BYE sent).
- Config: `AMD` parses off/shadow/on, rejects others; `AMD_WINDOW_SECONDS` out of range rejected.

## 9. Left to the builder

- The exact phrase lists after phase 0, within the two-cue rule.
- The `Timing` feature set, within "fixed size, fed once per tick".
- How the window's start is kept (an `Instant` in the `Amd` state set at agent start is the obvious one).
- Docs: README rows; `OUTBOUND.md:166` rewritten; CLAUDE.md layout line for `amd.rs`.

## 10. Open (owner only)

- Who labels the ~500 call openings for the lab (§7 phase 1), and permission to listen to those recordings (on the
  servers only). Until answered, phase 0 and the shadow rollout can proceed; the gate in §6 step 3 cannot.
