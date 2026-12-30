//! A call as Dograh's call history shows it: the conversation, node
//! transitions and function calls as `realtime_feedback_events`, the nodes
//! visited, why the call ended, and what it used (tokens, TTS characters, STT
//! audio). Owned by the agent task, so no locking.

use crate::ai::llm::Usage;
use jiff::Timestamp;
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::{collections::HashMap, time::Instant};

/// Dograh's end-of-call reasons (pipecat EndTaskReason) Vaani can produce;
/// saved as the run's call_disposition. The first one reported wins.
pub const END_NODE: &str = "user_qualified"; // the End node's closing line played
pub const END_CALL_TOOL: &str = "end_call_tool"; // the LLM called end_call
pub const CALLER_SILENT: &str = "user_idle_max_duration_exceeded"; // caller silent twice
pub const MAX_DURATION: &str = "call_duration_exceeded"; // max_call_duration reached
pub const TRANSFER: &str = "transfer_call"; // handed over to a transfer destination
pub const LLM_DOWN: &str = "llm_unavailable"; // the LLM failed several turns in a row
pub const NO_CALLER_AUDIO: &str = "no_caller_audio"; // not one sound from the caller since the answer
pub const CALLER_CANNOT_HEAR: &str = "caller_cannot_hear"; // "hello? hello? hello?", or "आवाज़ नहीं आ रही"
pub const VOICEMAIL: &str = "voicemail_detected"; // a voicemail greeting answered (the LLM's end_call, or AMD)
pub const CARRIER_ANNOUNCEMENT: &str = "carrier_announcement"; // a carrier's recorded announcement answered (AMD)
pub const AGENT_ERROR: &str = "agent_error"; // the agent failed (it panicked): the call was ended
pub const USER_HANGUP: &str = "user_hangup"; // none of the above: the caller hung up

/// An ending with no conversation in it although the call connected: the dialer retries the contact as unanswered.
/// A carrier's announcement counts (no one was reached); a voicemail does not (Dograh retries it under its own rule).
pub fn dead_air(reason: &str) -> bool {
    reason == NO_CALLER_AUDIO || reason == CALLER_CANNOT_HEAR || reason == CARRIER_ANNOUNCEMENT
}

/// Dograh's realtime feedback event types, as its run page reads them.
const USER_TRANSCRIPTION: &str = "rtf-user-transcription";
const BOT_TEXT: &str = "rtf-bot-text";
const NODE_TRANSITION: &str = "rtf-node-transition";
const FUNCTION_START: &str = "rtf-function-call-start";
const FUNCTION_END: &str = "rtf-function-call-end";
// Turn timing that QA's per-call metrics read (qa/metrics.py compute_call_metrics).
const LATENCY: &str = "rtf-latency-measured";
const TTFB: &str = "rtf-ttfb-metric";

/// One entry of Dograh's realtime_feedback_events (InMemoryLogsBuffer's shape).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct LogEvent {
    #[serde(rename = "type")]
    pub kind: String,
    pub payload: Map<String, Value>,
    pub timestamp: String,
    pub turn: u32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub node_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub node_name: String,
}

/// Python's `isoformat()` on a UTC datetime, which is what Dograh stores: the
/// event's own timestamp with microseconds, a turn's with milliseconds.
fn event_time(t: Timestamp) -> String {
    t.strftime("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string()
}
fn turn_time(t: Timestamp) -> String {
    t.strftime("%Y-%m-%dT%H:%M:%S%.3f+00:00").to_string()
}
/// The wall-clock time a past `Instant` corresponds to.
fn wall(at: Instant) -> Timestamp {
    let now = Timestamp::now();
    now.checked_sub(at.elapsed()).unwrap_or(now)
}

/// Dograh's _safe_parse_timestamp/_event_sort_key: the payload's (turn)
/// timestamp, else the event's own, compared at the millisecond -- the turn
/// stamps' precision -- so events sharing a millisecond keep the order they
/// were logged in.
pub fn event_sort_time(e: &LogEvent) -> i64 {
    let ts = e.payload.get("timestamp").and_then(Value::as_str).filter(|t| !t.is_empty()).unwrap_or(&e.timestamp);
    ts.parse::<Timestamp>().map(|t| t.as_millisecond()).unwrap_or(0)
}

#[derive(Default)]
pub struct CallLog {
    events: Vec<LogEvent>,
    turn: u32,
    node: Option<(String, String)>, // (id, name)
    visited: Vec<String>,
    reason: Option<&'static str>,
    user_spoke: bool,
    pub agent_replies: u32,
    pub barge_ins: u32,
    pub pauses: u32,
    pub false_interruptions: u32,
    pub held_speech: u32,
    pub held_delivered: u32,
    pub errors: HashMap<String, u32>,
    pub reply_latencies_ms: Vec<u64>,
    /// The caller's real wait per reply: our VAD's last speech -> the reply's first audio.
    pub caller_waits_ms: Vec<u64>,
    pub llm_usage: HashMap<String, Usage>,
    pub tts_chars: u64,
    pub stt_seconds: f64,
    pub stt_gated: bool,
}

/// Everything a call recorded, for Dograh's run and the summary log line.
#[derive(Default)]
pub struct Summary {
    pub events: Vec<LogEvent>,
    pub nodes_visited: Vec<String>,
    /// `None` until something ended the call: then it's a caller hangup.
    pub end_reason: Option<&'static str>,
    pub user_spoke: bool,
    pub user_turns: u32,
    pub agent_replies: u32,
    pub barge_ins: u32,
    pub pauses: u32,
    pub false_interruptions: u32,
    pub held_speech: u32,
    pub held_delivered: u32,
    pub errors: HashMap<String, u32>,
    pub reply_latencies_ms: Vec<u64>,
    /// The caller's real wait per reply: our VAD's last speech -> the reply's first audio.
    pub caller_waits_ms: Vec<u64>,
    pub llm_usage: HashMap<String, Usage>,
    pub tts_chars: u64,
    pub stt_seconds: f64,
    /// Only the caller's speech was sent to the STT (`STT_SPEECH_ONLY`), not every frame of the call.
    pub stt_gated: bool,
    /// The caller's learned speech level (dBFS) at the end of the call, with the talker gate set.
    pub talker_ref_db: Option<f32>,
    /// Answering-machine detection's verdict (`AMD`), shadow ones included.
    pub amd: Option<crate::amd::Verdict>,
    /// The caller-only recording (`RECORD_CALLER_DIR`).
    pub caller_recording: Option<crate::recorder::Recording>,
    /// Every variable extraction's result merged, later ones winning (`None`: none
    /// returned); `extracted_keys` its keys in arrival order.
    pub extracted: Option<Map<String, Value>>,
    pub extracted_keys: Vec<String>,
    /// 16kHz mono PCM16 of the whole call (caller and agent mixed); empty when nothing was recorded.
    pub recording: crate::recorder::Recording,
    pub recording_truncated: bool,
}

/// What's left of a call whose agent failed: the `agent_error` ending and nothing else (what it held went with it).
pub fn error_summary() -> Summary {
    Summary { end_reason: Some(AGENT_ERROR), ..Default::default() }
}

impl Summary {
    /// Merges one extraction's variables (keys in the order the LLM wrote them),
    /// as Dograh updates gathered_context with it.
    pub fn merge_extracted(&mut self, vars: Map<String, Value>) {
        let all = self.extracted.get_or_insert_with(Map::new);
        for (k, v) in vars {
            if !all.contains_key(&k) {
                self.extracted_keys.push(k.clone());
            }
            all.insert(k, v);
        }
    }

    /// Adds tokens under Dograh's usage_info key (`<processor>|||<model>`).
    pub fn add_llm_usage(&mut self, processor: &str, model: &str, u: Usage) {
        let t = self.llm_usage.entry(format!("{processor}{model}")).or_default();
        t.prompt += u.prompt;
        t.completion += u.completion;
        t.total += u.total;
        t.cached += u.cached;
    }
}

impl CallLog {
    fn add(&mut self, kind: &str, payload: Map<String, Value>) {
        let (node_id, node_name) = self.node.clone().unwrap_or_default();
        self.events.push(LogEvent {
            kind: kind.into(),
            payload,
            timestamp: event_time(Timestamp::now()),
            turn: self.turn,
            node_id,
            node_name,
        });
    }

    fn obj(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    /// The conversation moved to node `(id, name)` (or started there).
    pub fn node_entered(&mut self, id: &str, name: &str, allow_interrupt: bool) {
        let prev = self.node.clone();
        self.add(
            NODE_TRANSITION,
            Self::obj(json!({
                "node_id": id, "node_name": name,
                "previous_node_id": prev.as_ref().map(|p| &p.0), "previous_node_name": prev.as_ref().map(|p| &p.1),
                "allow_interrupt": allow_interrupt,
            })),
        );
        self.node = Some((id.to_string(), name.to_string()));
        if !self.visited.iter().any(|v| v == name) {
            self.visited.push(name.to_string());
        }
    }

    /// A caller transcript became a turn. `started` is when the caller began
    /// saying it -- the time Dograh's transcript shows; the event's own
    /// timestamp stays when it was logged.
    pub fn user_said(&mut self, text: &str, started: Option<Instant>) {
        self.turn += 1;
        self.user_spoke |= !text.is_empty();
        let ts = turn_time(started.map(wall).unwrap_or_else(Timestamp::now));
        self.add(USER_TRANSCRIPTION, Self::obj(json!({"text": text, "final": true, "timestamp": ts})));
    }

    /// What the caller heard of one reply; `started` is when the reply began.
    pub fn agent_said(&mut self, text: &str, started: Option<Instant>) {
        let ts = turn_time(started.map(wall).unwrap_or_else(Timestamp::now));
        self.add(BOT_TEXT, Self::obj(json!({"text": text, "timestamp": ts})));
    }

    pub fn function_started(&mut self, name: &str, call_id: &str) {
        self.add(FUNCTION_START, Self::obj(json!({"function_name": name, "tool_call_id": call_id})));
    }

    pub fn function_ended(&mut self, name: &str, call_id: &str, result: &str) {
        let r = if result.is_empty() { Value::Null } else { json!(result) }; // Dograh: None for an empty result
        self.add(FUNCTION_END, Self::obj(json!({"function_name": name, "tool_call_id": call_id, "result": r})));
    }

    /// One reply's wait as the caller experienced it (Dograh's user-to-bot
    /// response latency), also kept for the summary's percentiles.
    pub fn reply_latency(&mut self, d: std::time::Duration) {
        self.reply_latencies_ms.push(d.as_millis() as u64);
        self.add(LATENCY, Self::obj(json!({"latency_seconds": d.as_secs_f64()})));
    }

    /// One reply's wait from the caller's last speech (our VAD) to the first reply audio the engine produces. It starts
    /// before `reply_latency` does (that begins at the STT's end-of-speech, which comes only after the flush's quiet), and
    /// it ends before the audio is heard: the playout queue (up to 100 ms), Asterisk and the phone network come after.
    /// Not part of Dograh's call history: the call summary and `vaani_caller_wait_ms` only.
    pub fn caller_wait(&mut self, d: std::time::Duration) {
        crate::metrics::caller_wait(d);
        self.caller_waits_ms.push(d.as_millis() as u64);
    }

    /// One turn's time to first byte for a service ("stt", "llm", "tts"), for Dograh's call history. The
    /// process metrics are fed by the agent, which knows the provider and model.
    pub fn ttfb(&mut self, service: &str, d: std::time::Duration) {
        self.add(TTFB, Self::obj(json!({"ttfb_seconds": d.as_secs_f64(), "service": service})));
    }

    /// Why the call is ending; only the first reason counts.
    pub fn ending(&mut self, reason: &'static str) {
        self.reason.get_or_insert(reason);
    }

    pub fn error(&mut self, stage: &str) {
        crate::metrics::agent_error(stage);
        *self.errors.entry(stage.to_string()).or_default() += 1;
    }

    pub fn llm_used(&mut self, key: &str, u: Usage) {
        let t = self.llm_usage.entry(key.to_string()).or_default();
        t.prompt += u.prompt;
        t.completion += u.completion;
        t.total += u.total;
        t.cached += u.cached;
    }

    pub fn into_summary(self) -> Summary {
        Summary {
            events: sorted(self.events),
            nodes_visited: self.visited,
            end_reason: self.reason,
            user_spoke: self.user_spoke,
            user_turns: self.turn,
            agent_replies: self.agent_replies,
            barge_ins: self.barge_ins,
            pauses: self.pauses,
            false_interruptions: self.false_interruptions,
            held_speech: self.held_speech,
            held_delivered: self.held_delivered,
            errors: self.errors,
            reply_latencies_ms: self.reply_latencies_ms,
            caller_waits_ms: self.caller_waits_ms,
            llm_usage: self.llm_usage,
            tts_chars: self.tts_chars,
            stt_seconds: self.stt_seconds,
            stt_gated: self.stt_gated,
            ..Default::default()
        }
    }
}

/// Dograh's _sorted_events (what it stores, and what its transcript is built
/// from): a stable sort by `event_sort_time`, so a turn sits where it started
/// -- an interrupted reply before the caller who cut in.
fn sorted(mut events: Vec<LogEvent>) -> Vec<LogEvent> {
    // Cached: each timestamp is parsed once, not on every comparison (also a stable sort).
    events.sort_by_cached_key(event_sort_time);
    events
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_call_log_feeds_the_process_metrics() {
        let mut log = CallLog::default();
        log.error("tts_open");
        assert!(crate::metrics::render().contains("vaani_agent_errors_total{stage=\"tts_open\"} "));
    }

    #[test]
    fn nodes_visited_once_each_and_first_end_reason_wins() {
        let mut l = CallLog::default();
        l.node_entered("1", "Start", false);
        l.node_entered("2", "Main", true);
        l.node_entered("1", "Start", false);
        l.ending(END_CALL_TOOL);
        l.ending(MAX_DURATION);
        let s = l.into_summary();
        assert_eq!(s.nodes_visited, ["Start", "Main"]);
        assert_eq!(s.end_reason, Some(END_CALL_TOOL));
        assert_eq!(s.events[1].payload["previous_node_name"], "Start");
        assert_eq!(s.events[0].payload["previous_node_id"], Value::Null);
    }

    #[test]
    fn events_carry_turn_and_node_and_sort_by_when_the_turn_started() {
        let mut l = CallLog::default();
        l.node_entered("1", "Start", false);
        let started = Instant::now();
        std::thread::sleep(Duration::from_millis(30));
        l.user_said("नमस्ते", Some(Instant::now()));
        // The agent's reply began BEFORE the caller's utterance that cut it off, but was logged after.
        l.agent_said("welcome to", Some(started));
        let s = l.into_summary();
        let kinds: Vec<_> = s.events.iter().map(|e| (e.kind.as_str(), e.turn)).collect();
        assert_eq!(kinds, [(NODE_TRANSITION, 0), (BOT_TEXT, 1), (USER_TRANSCRIPTION, 1)]);
        assert_eq!(s.events[2].node_name, "Start");
        assert!(s.user_spoke && s.user_turns == 1);
        let j = serde_json::to_value(&s.events[1]).unwrap();
        assert!(j["timestamp"].as_str().unwrap().ends_with("+00:00") && j.get("node_id").is_some());
    }

    #[test]
    fn events_at_the_same_moment_keep_the_order_they_were_logged_in() {
        let mut l = CallLog::default();
        let t = Instant::now();
        l.user_said("हाँ", Some(t));
        l.agent_said("ठीक है", Some(t));
        l.user_said("जी", Some(t));
        let s = l.into_summary();
        let texts: Vec<_> = s.events.iter().filter_map(|e| e.payload.get("text").and_then(Value::as_str)).collect();
        assert_eq!(texts, ["हाँ", "ठीक है", "जी"], "a stable sort, as Dograh's");
    }

    #[test]
    fn function_results_and_usage() {
        let mut l = CallLog::default();
        l.function_ended("f", "c1", "");
        l.llm_used("LLM|||m", Usage { prompt: 5, completion: 2, total: 7, cached: 1 });
        l.llm_used("LLM|||m", Usage { prompt: 1, completion: 1, total: 2, cached: 0 });
        assert_eq!(l.llm_usage["LLM|||m"], Usage { prompt: 6, completion: 3, total: 9, cached: 1 });
        assert_eq!(l.events[0].payload["result"], Value::Null);
    }

    /// Python's isoformat() shapes Dograh stores: microseconds for an event, milliseconds for a turn, "+00:00", and sorted back by milliseconds.
    #[test]
    fn timestamps_have_dograhs_shapes_and_sort_back() {
        let t: Timestamp = "2026-11-13T06:25:54.123456789Z".parse().unwrap();
        assert_eq!(event_time(t), "2026-11-13T06:25:54.123456+00:00");
        assert_eq!(turn_time(t), "2026-11-13T06:25:54.123+00:00");
        assert_eq!(turn_time(t).parse::<Timestamp>().unwrap().as_millisecond(), t.as_millisecond());
        assert!(wall(Instant::now() - Duration::from_secs(5)) < Timestamp::now());
    }
}
