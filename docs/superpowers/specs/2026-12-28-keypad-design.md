# Keypad: the caller presses keys (DTMF in) — design

Status: design. Approach and design approved by the owner on Dec 28 ("caller pressing keys is enough for now").

## 1. Why

Dograh already defines a **Keypad** step (node type `keypad`): number entry ("enter your 10-digit account number, then
press hash") or a menu choice ("for billing press 1"). Its own description says it runs "on Asterisk calls", code-run,
with no LLM. Our engine doesn't know the step:

- **The workflow loader treats every node as an AI step** (`src/dograh/workflow.rs`, `build`: every non-global node becomes
  an agent `Node` with its prompt). A keypad node has no `prompt`, only `say`, so it would run as an AI step with an empty
  prompt, and its paths (`Done`, `Failed`, `1`, `2`…) would be offered to the LLM as functions.
- **Keys never reach the agent.** Asterisk reports every keypress as an ARI `ChannelDtmfReceived` event, which
  `ari::parse_event` drops (the Go engine logged it at debug and did nothing). On direct SIP our SDP answer refuses
  telephone-event (`src/sip/invite.rs`, `sdp_answer`: "we take no DTMF"), and the depacketizer counts any that arrive as a
  wrong payload type (`src/sip/media.rs`, `Depacketizer::push`).

Keypresses are a basic feature buyers ask for: account numbers, menu choices, consent ("press 1 to agree"). Keys are exact
where speech recognition of digits in Hindi/English mixes is not.

## 2. Goals, non-goals, anti-goals

**Goals**
- G1: a workflow with Keypad steps runs them exactly as Dograh describes (§4), on both telephony paths (Asterisk/ARI and
  direct SIP).
- G2: keys are heard within one tick of their arrival, and a keypress stops the step's spoken line at once.
- G3: nothing changes for workflows without Keypad steps, and keys pressed outside a Keypad step change nothing (logged).

**Non-goals**
- Sending keys (DTMF out, the agent navigating a company's phone menu): not now (owner, Dec 28).
- In-band tone detection (keys as audio tones). Both known trunks offer RFC 4733 telephone-event (their INVITE fixtures,
  `src/sip/fixtures/*.invite`), and Asterisk turns in-band tones into events itself when its endpoint is set to.
- Spoken digits as an alternative to keys inside a Keypad step.
- Keys as input to AI steps (e.g. the LLM seeing "caller pressed 5" in a normal conversation).

**Anti-goals** (a failure even if keypads work)
- A key counted twice (RFC 4733 sends each event's end packet three times; Asterisk might report a key on two channels).
- A PIN, OTP, password or CVV visible in a transcript, a log line, the call history in Dograh, or the LLM's history.
- The idle check-in ("are you there?") firing while the caller is typing.
- A workflow with Keypad steps failing to load, or crashing a call, because a path is missing.

## 3. Constraints

- CLAUDE.md invariants hold; the SDP/RTP change is behind a setting whose default is today's behaviour (§5.6).
- No new dependencies. Tests as CLAUDE.md says; fmt, clippy clean.
- Behaviour matches Dograh's node description (§4), which is the spec; where it is silent, §5 says what we do and marks
  it "our call".
- Runs in the agent's existing state machine (`crates/agent/src/handler/`): a Keypad step is driven by the 20 ms tick
  and the agent's events, never a task per key.

## 4. Dograh's Keypad step (the spec, from Dograh's node schema, Dec 28)

Fields: `name`; `mode` `number` (default) | `menu`; `say` (required, `{{template_variables}}`); `digits_min` (1, 1–50);
`digits_max` (10, 1–50); `end_key` `#` (default) | `*` | `none`; `first_key_timeout` s (5, 1–30); `next_key_timeout` s
(3, 1–15); `max_tries` (3, 1–5); `retry_say` ("Sorry, I didn't get that."); `confirm` (true); `confirm_say` ("You entered
{{digits}}. Press 1 if that's correct, or 2 to enter it again."; `{{digits}}` = the number one digit at a time);
`save_as` (snake_case; names with pin, otp, password or cvv are hidden in transcripts); `languages`: rows of
`language` (hi, en, mr, ta, te, bn, gu, kn, ml, pa, or) with their own `say`, `retry_say`, `confirm_say`.

Behaviour (Dograh's words, condensed):
- **Number mode:** says `say`, collects digits until `digits_max`, the end key or a pause; checks `digits_min`;
  optionally reads the number back (1 = correct, 2 = re-enter); saves it as `save_as`; takes the path labelled `Done`.
  With an end key, the entry ends when it is pressed (or after a pause); without one, it ends at once at `digits_max`.
  The end key is not saved.
- **Menu mode:** takes the path whose label is the pressed key (`1`, `2`, `0`, `*`, `#`).
- After `max_tries` failed tries it takes the path labelled `Failed`. Edge conditions are not used.
- `first_key_timeout`: how long to wait after speaking before it counts as no key. `next_key_timeout`: a pause this long
  after a digit ends the entry.
- Lines come from the `languages` row matching the call's `user_language` (else the main lines).
- When the start node's only path goes to a keypad node, that keypad plays right after the greeting without waiting for
  the caller.

## 5. Design

### 5.1 Workflow loading (`src/dograh/workflow.rs` → `crates/agent/src/workflow.rs`)

- `JsonNode`/`NodeData` read the keypad fields (§4). A node of type `keypad` becomes an agent `Node` with
  `keypad: Some(Keypad { … })` (the fields, its lines rendered with the call's variables like prompts are today, and the
  language rows) and no prompt.
- **Edges out of a keypad node are not LLM functions.** They become `Keypad.paths`: label → node index, labels matched
  case-insensitively and trimmed (`Done`, `Failed`, `1`…). Edges *into* a keypad node stay normal LLM functions of their
  source node (the LLM chooses to go to the keypad, as today).
- Load-time warnings (logged with the workflow's other warnings, the call still runs): number mode without a `Done`
  path; menu mode with no key paths; no `Failed` path; a path label that is neither `Done`, `Failed` nor a key.
- `user_language`: the call's template variable of that name (starting context, e.g. a campaign contact's), looked up when
  each line is spoken, so a value set later in the call still counts; the matching language row's non-empty lines replace
  the main ones. Absent or unmatched: the main lines.
- **Parsing is tolerant** (our call: Dograh writes mixed types, see `recording_ref`): numbers may arrive as JSON numbers
  or strings; `languages` as a list or as an object wrapping one; an unreadable field takes its default with a load
  warning. A keypad node never makes a workflow fail to load. The loader test uses a real `workflow_json` exported from
  Dograh with a keypad node (Rollout step 0).
- **Saved numbers are not `{{variables}}` in later nodes** (our call): prompts and lines are rendered once when the call
  starts (`src/dograh/workflow.rs`). The number reaches later steps through the LLM history (§5.4), and the LLM can pass
  it to a tool as an argument. A later node's prompt that writes `{{account_number}}` gets the call's starting value
  (usually empty); the README says so. Rendering on node entry is a separate change.

### 5.2 Where keys come from

One per-call bounded channel of keys, `AgentIo.keys: mpsc::Receiver<Key>` (cap 32; a full channel drops and counts),
`Key { digit: char, source }`, digits `0-9 * # A-D`. The agent drains it on its tick like `stt_events`.

- **Asterisk (ARI)**, with `ARI_DTMF=1` (§5.6): Asterisk raises keypress events for a channel in a bridge only when the
  bridge is created as `mixing,dtmf_events` (in that order; `src/ari/mod.rs` creates plain `mixing` today). With that type
  the tones are no longer passed through to the externalMedia leg, which we ignore anyway. `ari::parse_event` adds
  `Event::ChannelDtmfReceived { channel, digit, duration_ms }`. The manager sends it to the call whose **caller** channel has that id (the call's key sender kept with the call's state); keys on
  any other channel (the externalMedia channel, a transfer leg) are ignored, so a key can't arrive twice. AudioSocket
  DTMF frames (kind 0x03) stay ignored as today, for the same reason.
- **Direct SIP (RFC 4733)**, with `SIP_DTMF=1` (§5.6):
  - The SDP answer adds `telephone-event` with the payload type the peer offered (101 on both known trunks) and
    `a=fmtp:<pt> 0-15`; our offer already lists it (`sdp_offer`). The negotiated type is kept per call.
  - The RTP receive code shared by task mode and shard receive (`RtpIn`/`Depacketizer`) recognises packets of that
    payload type before the codec check: event code 0–15 → digit. **A key is emitted on the first packet of a new event**
    (a new RTP timestamp), and its repeats and the three end packets are ignored. Emitting at the start rather than at the
    end bit is our call: it is faster and survives lost end packets.
  - Event packets are not caller audio: they don't count as `rtp_dropped_pt`, don't feed the dead-media clock, and
    don't move the latch.

### 5.3 Running a Keypad step (the agent)

New agent state while `node.keypad` is set, with its sub-state: `Saying` (its line is playing), `Waiting` (first-key
timer), `Collecting` (next-key timer), `Confirming` (read-back playing or waiting for 1/2).

- **Entering:** from an LLM edge (`take_edge`): the transition speech plays, the LLM turn ends there (no reply is
  generated in a keypad node), then the step starts once that audio has played. From the start node when its only path
  goes to a keypad: the step starts as soon as the greeting has played, without waiting for the caller.
- **Lines** (`say`, `retry_say`, `confirm_say`) are spoken like the greeting: fixed text through the call's TTS
  connection, no LLM (`Greeting::Text` → a general fixed-line turn). They go to the call log as agent lines and to the
  LLM history as assistant messages.
- **A key while a line plays** stops the line at once (the queue is flushed and the TTS generation dropped, the same cut
  as a confirmed barge-in, without touching any LLM turn since none runs) and is taken as input ("type-ahead").
- **Timers** start when the line has finished playing: `first_key_timeout` before the first key, `next_key_timeout`
  after each digit. They are agent timers (`post_after`, like the false-interruption check), not tasks per key.
- **Number mode:** digits are appended up to `digits_max`. The entry ends at the end key (not saved), at the pause, or,
  with `end_key = none`, at once on the `digits_max`-th digit. With an end key and `digits_max` reached, further digits
  are ignored until the end key or the pause. Fewer than `digits_min` digits, or no key, is a failed try.
- **Confirm (number mode, `confirm` true):** speaks `confirm_say` with `{{digits}}` as the digits separated by spaces.
  `1` → done. `2` → asks again from `say`, **not counted as a failed try** (our call: the caller corrected themselves).
  Any other key or no key within `first_key_timeout` → a failed try.
- **Menu mode:** the first key decides: a path with that label → take it; any other key, or no key → a failed try.
- **A failed try:** with tries left, speak `retry_say` then `say` again. At `max_tries` failed tries, take `Failed`; with no
  `Failed` path, end the call with end reason `keypad_failed` after the retry line (our call; logged as a warning at load).
- **Leaving:** the path's edge has no transition speech or condition (Dograh's keypad uses neither). The next node is
  entered as by any transition (`NodeEntered`, call log). If it is an AI step, **an LLM turn starts at once** (the caller
  has just acted; our call), with the keypad's result in its history (§5.4). If it is another keypad, that step starts. If
  it is an end node, it behaves as entering an end node does today.
- **During the step:** the caller's audio still reaches the STT (invariant: STT always fed); transcripts are logged and
  ignored (`stt.transcript.ignored`, `why=keypad`), voice barge-in is off for keypad lines, and the idle check-in timer
  is stopped. `max_call_duration` still applies. A hangup ends it like any step.
- **Keys outside a Keypad step** are logged at INFO (`keypad.key_ignored`) and change nothing.

### 5.4 What the result looks like

- **Saved number:** `save_as` → the run's variables, merged like extracted variables (`Summary::merge_extracted`), so
  Dograh's run record and webhooks get it.
- **LLM history:** one user message, e.g. `[keypad] account_number: 1234567890` (number) or `[keypad] pressed 2` (menu).
- **Call log / Dograh call history:** the keys as a user line (`[keypad] 1234567890`), the lines the agent spoke as agent
  lines, the node entered as today.
- **Sensitive names** (`save_as` containing `pin`, `otp`, `password` or `cvv` anywhere, case-insensitive: Dograh's rule
  as written, which also catches `mpin` and `upi_pin`; a postcode should be named `postal_code`, since `pincode` is hidden
  too, and the README says so): the digits are shown as
  `****` in the call log, the LLM history, every log line and the confirm read-back's log record (the read-back itself
  is spoken: the caller asked to hear it). The saved variable keeps the real value, as Dograh's rule hides it only in
  transcripts. Hiding it from the LLM too is our call: keeps it out of the LLM provider; a workflow that must check a PIN
  through a tool needs a later feature.
- **Metrics:** `vaani_keypresses_total{source="ari"|"rtp"}`, `vaani_keypad_steps_total{outcome="done"|"menu"|"failed"|"hangup"}`.
- **Logs (INFO):** `keypad.started` (node, mode), `keypad.entry` (masked digits, try), `keypad.done` / `keypad.failed`
  (path taken, tries).

### 5.5 Unchanged

Workflows without Keypad steps; the LLM's functions on AI steps; barge-in on AI steps; recordings; transfers (keys during
a transfer's hold are ignored like any key outside a step).

### 5.6 Settings

- `SIP_DTMF`: `0` (default) or `1`. With 1, direct-SIP calls accept telephone-event in the SDP answer and decode it
  (§5.2). With 0, the SDP answer and RTP handling are exactly today's; keys on direct SIP never arrive, so a Keypad step
  there ends on its timers (`Failed`). Logged at start.
- `ARI_DTMF`: `0` (default) or `1`. With 1, call bridges are created as `mixing,dtmf_events` and keypress events reach
  the call (§5.2). With 0, bridges are plain `mixing` as today and a Keypad step on the Asterisk path ends on its timers.
  Logged at start.
- README rows; CLAUDE.md layout line.

## 6. Tests (each fails if its behaviour breaks)

- **Loader:** a keypad node becomes a `Keypad` with its fields, defaults and rendered lines; its out-edges are paths and not
  LLM functions; edges into it remain functions; the language row for `user_language` replaces non-empty lines; each
  load warning in §5.1.
- **ARI:** bridges are `mixing,dtmf_events` only with `ARI_DTMF=1`; `parse_event` reads `ChannelDtmfReceived`; the manager delivers a caller-channel key to that call's agent and
  ignores a key on the externalMedia channel (fake-ARI manager test).
- **RFC 4733:** a digit's packets (start, repeats, three end packets) give one key; two presses of the same digit
  (different timestamps) give two; lost end packets still give the key; event packets don't count as wrong payload type;
  the SDP answer includes telephone-event with the offered type only with `SIP_DTMF=1`; both receive modes.
- **Agent (e2e rig, keys injected through `AgentIo.keys`):** number entry ended by `#`, by the pause, at `digits_max`
  without an end key; too few digits → retry line → second try; confirm 1 → `Done`, 2 → re-asked without using a try;
  menu key → its path, unknown key → retry; `max_tries` → `Failed`, and with no `Failed` path the call ends with
  `keypad_failed`; a key during `say` stops the line; no idle check-in during the step; speech during the step is not
  answered; start → keypad plays right after the greeting; after `Done` into an AI step an LLM turn starts with the
  `[keypad]` message in its history; `save_as` lands in the run's variables; a `pin` entry is `****` in the call log,
  logs and LLM history but real in the variables; a key outside a step changes nothing.
- **End to end (SIP):** with `SIP_DTMF=1`, a scripted SIP call with RFC 4733 events completes a number entry
  (`src/sip/dial.rs` test style).

## 7. Rollout

0. Before building: export one real `workflow_json` with a keypad node (number mode with languages and confirm, and a menu)
   from Dograh's database on .88, with no secrets, as the loader's test fixture.
1. Merge with `ARI_DTMF=0` and `SIP_DTMF=0`.
2. Real calls: a keypad workflow on the Asterisk path (test engine on .88, `ARI_DTMF=1`), and on direct SIP via .230 with `SIP_DTMF=1`;
   the owner presses keys on a phone (number + confirm, menu, a wrong entry, the Failed path). Check each key arrives once.
3. Then both on by default, on the owner's word.

## 8. Left to the builder

- How fixed lines share code with the greeting (a general "fixed line" turn or a sibling).
- The exact sub-state representation and timer events.
- How the key sender is stored with an ARI call and with a SIP call.
- Log field names beyond the events in §5.4.
