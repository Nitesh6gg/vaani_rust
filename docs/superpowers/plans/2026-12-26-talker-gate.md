# Talker Gate (False Barge-ins from Background Voices) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stop a TV, radio or distant person from pausing or answering the agent by comparing each candidate's loudness
with this caller's own speech level, first as logging only (shadow), then enforced behind a setting.

**Architecture:** A per-call `Talker` keeps the last 4 s of caller-frame levels and this caller's speech level learned
from turns spoken while the agent was silent. Two decisions consult it: the barge-in pause (speaking.rs) and a
transcript arriving during the agent's turn (listening.rs). `BARGE_IN_TALKER_GATE=off|shadow|on`; `shadow` logs what
it would do. A lab simulator runs the same `Talker` code on caller-only recordings, so lab and engine use one ruler.

**Tech Stack:** Rust 2024, the existing `vaani-agent`, `vaani-media`, `vaani-metrics` crates; tokio 1.54.1. Works the same
with `MEDIA_SHARDS` on or off: every hook is in the agent's frame and transcript handling, which both modes share.

**Spec:** the R&D doc "Stopping false barge-ins on Vaani calls" (https://claude.ai/artifact/1jKs3EeCFKJVqJucqmqgEG),
layers 1–3 of its ranked plan, with the corrections below from reading the code (Dec 26).

### Corrections to the doc this plan builds on
1. Layers 3 and 4 already exist: pause-then-confirm-or-resume (`FALSE_INTERRUPTION` 1.2 s, `interrupt.rs`) and a
   backchannel list with Devanagari, Latin and Urdu forms (`backchannel.rs`, `ACK_FILTER`). Tune them; don't rebuild.
2. A gate on the pause alone is not enough. Speech that does not pause the agent but is transcribed is **held** and,
   if it fell in the reply's last sentence, **delivered as the caller's turn** when the reply ends
   (`listening.rs` `hold_speech` / `settle_held`). The transcript itself must be gated (Task 4).
3. TV speech while the caller is silent and the agent is listening becomes a caller turn today. This plan only logs
   that case (shadow); dropping turns in Listening waits for shadow data.
4. Dograh recordings are one mono mix of caller and agent, so the lab cannot measure clean caller levels or speaker
   embeddings from them. Task 5 saves a caller-only track on test engines.
5. The STT is already Sarvam's realtime WebSocket (`saaras:v4`, `vad_signals=true`, flush), finals only in our parser.
6. The logged `speech_db` is the loudest speech hop (peak-like). The gate uses one measure for both the reference and
   the candidate: the 90th percentile of 20 ms frame levels over the span (`Talker::level`).
7. Speaker check (doc layer 5) at 500 checks/s is ~13 cores, about the whole engine at 5,000 calls (14.6); it also needs
   a new runtime dependency and model downloads. Separate plan, after this gate's data.

## Global Constraints

- Branch `talker-gate` from `neon` (it holds A4 since merge `bef09c6`, Dec 26). Never push to `main`, `neon` or `sip`.
- Every new behaviour behind a setting whose default is today's behaviour: `BARGE_IN_TALKER_GATE` default `off`.
- No new dependencies. No allocation per frame (CLAUDE.md invariant 3): `Talker`'s ring is allocated once.
- Invariant 7 holds: a pause is not a cut; the gate only decides whether to pause and whether a transcript counts.
- Values: offset `BARGE_IN_TALKER_DB=12`, floor `BARGE_IN_TALKER_FLOOR_DBFS=-38` (= `STT_GATE_RMS_FLOOR` 400),
  ceiling `BARGE_IN_TALKER_CEILING_DBFS=-22`, window 4 s, reference = median of the last 20 learned turns, a span
  needs ≥ 5 frames, transcript span starts 300 ms before the STT's speech start.
- `cargo +1.97.0 fmt --check` and `cargo +1.97.0 clippy --all-targets -- -D warnings` clean before every commit; tests as
  CI (Postgres, Redis); log lines carry `call_id` and `event`.

## Review Focus

1. **No reference yet** (the agent's greeting, before the caller's first turn): behaviour must equal today's. Task 3/4.
2. **A soft real interruption** ("रुकिए" said quietly) must still pause when it is within the offset; the ceiling keeps
   the threshold at or below −22 dBFS whatever the reference. Task 1 (clamp) and Task 4 (recall test).
3. **The caller talks over the TV**: the span's 90th percentile is the caller's loud frames, so it passes. Task 1.
4. **A held TV transcript in the reply's last sentence** is dropped with `on`, not delivered. Task 4.
5. **A quiet caller (speakerphone, −30 dBFS)**: the threshold falls to the floor (−38) and their −35 dBFS speech
   passes. Task 1.

---

### Task 1: `Talker`: frame levels, caller reference, verdict

**Files:**
- Create: `crates/agent/src/talker.rs` (+ `pub mod talker;` in `crates/agent/src/lib.rs`)

**Interfaces:**
- Produces:

```rust
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum GateMode { Shadow, On }
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TalkerGate { pub mode: GateMode, pub offset_db: f32, pub floor_db: f32, pub ceiling_db: f32 }
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Verdict { NoReference, Pass { margin_db: f32 }, Block { margin_db: f32 } } // margin = level - threshold
impl Verdict { pub fn label(&self) -> &'static str } // "no_ref" | "pass" | "block"
pub struct Talker { /* ring of (Instant, f32) cap 200, learned: VecDeque<f32> cap 20 */ }
impl Talker {
    pub fn new() -> Self;
    pub fn frame(&mut self, at: Instant, pcm: &Frame);           // dBFS of the frame into the ring; drops > 4 s old
    pub fn level(&self, from: Instant, to: Instant) -> Option<f32>; // p90 dBFS of frames in [from, to]; None if < 5
    pub fn learn(&mut self, level: f32);                          // keeps the last 20
    pub fn reference_pct(&self, pct: f32) -> Option<f32>;         // percentile of learned levels
    pub fn reference(&self) -> Option<f32>;                       // reference_pct(50.0)
    pub fn verdict(&self, level: f32, gate: &TalkerGate) -> Verdict; // threshold = clamp(ref - offset, floor, ceiling)
}
```

- [ ] **Step 1: Write the failing tests** (in `talker.rs`, frames built at a given amplitude)

```rust
#[test] fn level_is_the_90th_percentile_of_the_span() { /* 10 frames at -40, 10 at -12 in the span -> ~-12; outside the span ignored */ }
#[test] fn too_few_frames_have_no_level() { /* 4 frames -> None */ }
#[test] fn the_ring_keeps_only_4_seconds() { /* frames older than 4 s are gone from level() */ }
#[test] fn no_reference_until_a_turn_is_learned() { /* verdict == NoReference */ }
#[test] fn a_tv_15_db_below_the_caller_is_blocked() { /* learn -12 x3; verdict(-28) == Block{margin -4}; verdict(-20) == Pass */ }
#[test] fn the_threshold_is_clamped() { /* ref -5 -> threshold -22 (ceiling): verdict(-23) Block, (-21) Pass;
                                          ref -30 -> threshold -38 (floor): verdict(-35) Pass */ }
#[test] fn the_reference_is_the_median_so_one_shout_doesnt_move_it() { /* learn -14,-13,-12,-2 -> reference ~ -12.5 */ }
#[test] fn the_ring_never_allocates_after_new() { /* capacity before == after 1,000 frames */ }
```

- [ ] **Step 2: Run** `cargo +1.97.0 test -p vaani-agent talker` — Expected: FAIL (module missing).
- [ ] **Step 3: Implement** — frame dBFS via `vad::dbfs` on the decoded samples (or `media::rms` → dBFS, the same
  formula); percentile by sorting a small copy of the span (≤ 200 values, only on a decision, never per frame).
- [ ] **Step 4: Run** — Expected: all PASS.
- [ ] **Step 5: Commit** `agent: Talker, the caller's own speech level and a verdict against it`

### Task 2: Settings, wiring and learning the caller's level

**Files:**
- Modify: `src/config.rs` (`talker_gate: Option<TalkerGate>` from the four settings; `for_test` = `None`),
  `crates/agent/src/handler/mod.rs` (`AgentConfig.talker_gate`, `Agent.talker: Talker`), `src/callagent.rs` (pass it),
  `crates/agent/src/handler/listening.rs`, `crates/agent/src/calllog.rs` (`Summary.talker_ref_db: Option<f32>`),
  `src/callagent.rs` `log_summary` (`talker_ref_db` on `call.summary`), `README.md` (four rows)
- Test: `src/config.rs`, `crates/agent/src/e2e_tests.rs`

**Interfaces:**
- Consumes: Task 1.
- Produces: `Agent.talker` fed every caller frame (`process_frame` and `hear_late`); `Agent::utterance_level(&self) ->
  Option<f32>` = `talker.level(utt_start - 300 ms or now - 3 s, speech_end_at or now)`; learning in `accept_user_turn`
  only when the transcript arrived in `State::Listening` and is not held speech.

- [ ] **Step 1: Failing tests**

```rust
// config.rs
#[test] fn talker_gate_parses_off_shadow_on() { /* unset/"off" -> None; "shadow" -> Some(mode Shadow, 12, -38, -22); "on"; "x" -> Err */ }
// e2e_tests.rs (rig_tuned with talker_gate = Shadow)
#[tokio::test] async fn a_turn_said_while_the_agent_listens_teaches_the_callers_level() {
    /* after the opening plays, send 25 loud() frames (9000 ≈ -11 dBFS) then a final transcript;
       end the call: summary.talker_ref_db is within 2 dB of -11 */ }
#[tokio::test] async fn speech_over_the_agent_does_not_teach_the_callers_level() {
    /* loud frames + transcript while Speaking (held) -> talker_ref_db == None */ }
```

- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement** the settings (`BARGE_IN_TALKER_GATE`, `BARGE_IN_TALKER_DB`, `BARGE_IN_TALKER_FLOOR_DBFS`,
  `BARGE_IN_TALKER_CEILING_DBFS`), the wiring, and `talker.learn` + an INFO line `event="talker.learned"` (level,
  reference). README rows say `off` changes nothing.
- [ ] **Step 4: Run** `cargo +1.97.0 test` — Expected: all PASS.
- [ ] **Step 5: Commit** `agent: learn each caller's speech level (BARGE_IN_TALKER_GATE, off by default)`

### Task 3: Shadow verdicts on the pause and the transcript

**Files:**
- Modify: `crates/agent/src/handler/speaking.rs` (pause), `crates/agent/src/handler/listening.rs`
  (`on_final_transcript`), `crates/metrics/src/lib.rs`
- Test: `crates/agent/src/e2e_tests.rs`

**Interfaces:**
- Consumes: Tasks 1–2.
- Produces: metric `vaani_talker_gate_total{at="pause|transcript|listening",verdict="no_ref|pass|block"}`
  (`metrics::talker_gate(at: &str, verdict: &str)`); fields `talker_level_db`, `talker_ref_db`, `talker_gate` on
  `agent.barge_in.detected` and `stt.transcript`. The pause candidate's level is `talker.level(run_start - 200 ms, now)`.
  `at="listening"` marks a transcript that arrived in `State::Listening`.

- [ ] **Step 1: Failing test** (rig with `vad` accepting hops louder than 500 so quiet speech is detected, gate Shadow)

```rust
#[tokio::test] async fn shadow_mode_logs_a_block_but_still_pauses() {
    /* learn the caller at 9000 (as Task 2); during the next reply send 15 frames at 1500 (≈ -27 dBFS):
       the reply pauses (as today); vaani_talker_gate_total{at="pause",verdict="block"} rose by 1 */ }
#[tokio::test] async fn without_a_reference_the_verdict_is_no_ref() { /* quiet speech over the opening -> verdict no_ref */ }
```

- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement** the verdicts as logging and counting only.
- [ ] **Step 4: Run** `cargo +1.97.0 test` — Expected: all PASS.
- [ ] **Step 5: Commit** `agent: shadow verdicts of the talker gate on pauses and transcripts`

### Task 4: Enforcement (`BARGE_IN_TALKER_GATE=on`)

**Files:**
- Modify: `crates/agent/src/handler/speaking.rs`, `crates/agent/src/handler/listening.rs`
- Test: `crates/agent/src/e2e_tests.rs`

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces, only in `On`: a `Block` at the pause does not pause (logged once per speech run, `event="talker.ignored"`,
  `at="pause"`); a transcript with `Block` while `Speaking`, `Thinking` or paused is ignored (`why="background_voice"`)
  and a paused reply resumes (`resume_reply("background voice")`); `Listening` stays shadow.

- [ ] **Step 1: Failing tests** (same rig, gate On)

```rust
#[tokio::test] async fn a_tv_level_voice_neither_pauses_nor_is_answered() {
    /* learned 9000; 15 frames at 1500 + transcript during the reply: no pause, the reply plays in full,
       llm_reqs unchanged, no held speech delivered */ }
#[tokio::test] async fn the_callers_own_interruption_still_cuts() { /* 9000 frames + transcript -> pause, cut, new turn */ }
#[tokio::test] async fn a_soft_interruption_within_the_offset_still_cuts() { /* 2500 (≈ -22.4 dBFS, 11 dB below) -> cuts */ }
#[tokio::test] async fn before_the_first_turn_the_gate_does_nothing() { /* quiet speech over the opening pauses as today */ }
#[tokio::test] async fn a_held_tv_line_in_the_last_sentence_is_not_delivered() { /* 1500-level speech + transcript in the
       final sentence: summary.held_delivered == 0, no second LLM request */ }
```

- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement**.
- [ ] **Step 4: Run** `cargo +1.97.0 test` — Expected: all PASS.
- [ ] **Step 5: Commit** `agent: the talker gate stops background voices pausing or answering the agent (on)`

### Task 5: Caller-only recording for the lab

**Files:**
- Modify: `src/config.rs` (`record_caller_dir: String`, `RECORD_CALLER_DIR`, empty = off), `crates/agent/src/recorder.rs`
  (`MixRecorder::keep_caller(&mut self)`; caller frames into a second buffer under the same 100 MB cap),
  `crates/agent/src/calllog.rs` (`Summary.caller_recording: Option<Recording>`), `src/callagent.rs` (after the call,
  `tokio::fs::write("<dir>/<call_id>-caller.wav", ...)`, a WARN on failure, never in the media path), `README.md`

- [ ] **Step 1: Failing test** `recorder.rs`: `keeping_the_caller_saves_only_their_frames` (frames 1000 in, agent 3000
  out: mix holds both, caller track holds only 1000-level samples; without `keep_caller` it is `None`).
- [ ] **Step 2: Run** — FAIL. **Step 3: Implement.** **Step 4: Run** `cargo +1.97.0 test` — PASS.
- [ ] **Step 5: Commit** `recorder: an optional caller-only track for the lab (RECORD_CALLER_DIR)`

### Task 6: Lab simulator on the engine's own `Talker`

**Files:**
- Modify: `crates/agent/src/talker.rs` (`pub fn simulate(...)`)
- Create: `crates/agent/examples/talker_sim.rs` (reads a caller WAV and a labels CSV, prints a Markdown table)

**Interfaces:**
- Produces:

```rust
pub struct LabelledSpan { pub start_ms: u64, pub end_ms: u64, pub label: String, pub agent_speaking: bool } // label: caller | tv | person | echo | noise
pub struct SimRow { pub offset_db: f32, pub ref_pct: f32, pub gain_db: f32, pub blocked_background: usize, pub background: usize,
                    pub missed_caller: usize, pub caller: usize, pub worst_margin_db: f32 }
/// Learns from caller spans with agent_speaking == false; judges spans with agent_speaking == true. `gain_db` shifts
/// background spans up and caller spans down by that much (a closer TV, a softer caller).
pub fn simulate(pcm: &[i16], spans: &[LabelledSpan], offsets: &[f32], pcts: &[f32], gains: &[f32]) -> Vec<SimRow>;
```

- [ ] **Step 1: Failing test** `simulate_counts_blocks_and_misses`: synthetic audio (caller spans at −12, TV spans at
  −28) → offset 12, p50, gain 0: all TV blocked, 0 callers missed; gain +10: TV at −18 passes (0 blocked).
- [ ] **Step 2: Run** — FAIL. **Step 3: Implement** `simulate` and the example (`cargo run -p vaani-agent --example
  talker_sim -- <caller.wav> <labels.csv>`; offsets 9/12/15, pct 50/75, gains 0/6/10). **Step 4: Run** — PASS.
- [ ] **Step 5: Commit** `agent: talker_sim, the gate replayed on labelled caller recordings`

### After the code (owner and operator, not this plan's tasks)

1. Test calls on the test engine with `RECORD_CALLER_DIR` and `BARGE_IN_TALKER_GATE=shadow`, the doc's protocol:
   handset / speakerphone / earphones; quiet, TV at 3 m and 1 m, a second person, street; normal / soft / loud; ~5
   planned interruptions each. Label spans; run `talker_sim`; log the session in `tools/vadlab/RESULTS.md`.
2. Choose the offset from the table (zero wrong replies, real-interruption recall ≥ 95%, 100% for "रुकिए"/"नहीं").
3. One test call with `on`; then one campaign in `shadow`, review disagreements; then `on`.
4. Separate plans later, if the data shows what remains: speaker check on candidate turns, an LLM "not for me"
   tool, echo correlation, a Krisp trial on the VAD path.
