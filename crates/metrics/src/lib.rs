//! Process counters and a tiny Prometheus-text endpoint (`/metrics`,
//! `/healthz`). Hand-rolled on purpose: four numbers don't need a dependency.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

pub static CALLS_ACTIVE: AtomicU64 = AtomicU64::new(0);
/// `vaani_calls_started_total{direction}`: calls bridged to the media plane (answered).
pub static CALLS_STARTED: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
const DIRECTIONS: [&str; 2] = ["inbound", "outbound"];

pub fn call_started(direction: &str) {
    if let Some(i) = DIRECTIONS.iter().position(|d| *d == direction) {
        CALLS_STARTED[i].fetch_add(1, Relaxed);
    }
}
pub static MEDIA_PORTS_IN_USE: AtomicU64 = AtomicU64::new(0);
pub static ARI_CONNECTED: AtomicBool = AtomicBool::new(false);

// Outbound campaigns.
pub static CAMPAIGN_DIALS: AtomicU64 = AtomicU64::new(0);
/// Redis commands of the dialer that failed (after a timeout), by the step that issued them.
pub static REDIS_ERRORS: AtomicU64 = AtomicU64::new(0);
pub static CAMPAIGN_RETRIES: AtomicU64 = AtomicU64::new(0);
pub static CAMPAIGNS_COMPLETED: AtomicU64 = AtomicU64::new(0);
pub static CAMPAIGN_CALLS_IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
/// `vaani_campaign_outcomes_total{status}`: connected, busy, no-answer, unavailable, rejected, failed.
pub static CAMPAIGN_OUTCOMES: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
const OUTCOME_LABELS: [&str; 6] = ["connected", "busy", "no-answer", "unavailable", "rejected", "failed"];
/// `vaani_campaign_pauses_total{reason}`: breaker, wallet, provider.
pub static CAMPAIGN_PAUSES: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];
const PAUSE_LABELS: [&str; 3] = ["breaker", "wallet", "provider"];

/// `vaani_workflow_loads_total{source}`: a call's workflow from the cache (`WORKFLOW_CACHE_SECONDS`) or from the database.
pub static WORKFLOW_LOADS: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
const WORKFLOW_SOURCES: [&str; 2] = ["cache", "db"];

pub fn workflow_load(from_cache: bool) {
    WORKFLOW_LOADS[usize::from(!from_cache)].fetch_add(1, Relaxed);
}

pub fn campaign_outcome(status: &str) {
    if let Some(i) = OUTCOME_LABELS.iter().position(|l| *l == status) {
        CAMPAIGN_OUTCOMES[i].fetch_add(1, Relaxed);
    }
}

pub fn campaign_pause(reason: &str) {
    if let Some(i) = PAUSE_LABELS.iter().position(|l| *l == reason) {
        CAMPAIGN_PAUSES[i].fetch_add(1, Relaxed);
    }
}

// Load and call setup.
/// The machine's CPU use over the last 5 seconds, in thousandths (`vaani_cpu_load_ratio`).
pub static CPU_LOAD_PERMILLE: AtomicU64 = AtomicU64::new(0);
pub static OVERLOADED: AtomicBool = AtomicBool::new(false);
/// `vaani_calls_rejected_total{reason,direction}`: calls refused or held back.
/// The `not_a_peer` .. `shutdown` reasons are the SIP peers' calls (`TELEPHONY=sip`).
pub static CALLS_REJECTED: [AtomicU64; 9] = [const { AtomicU64::new(0) }; 9];
const REJECTED_LABELS: [(&str, &str); 9] = [
    ("cpu", "inbound"),
    ("cpu", "outbound"),
    ("setup", "outbound"),
    ("answer_wait", "inbound"),
    ("not_a_peer", "inbound"),
    ("setup_failed", "inbound"),
    ("no_codec", "inbound"),
    ("no_port", "inbound"),
    ("shutdown", "inbound"),
];
/// Answered calls staged and not yet bridged.
pub static CALLS_SETTING_UP: AtomicU64 = AtomicU64::new(0);
pub static CALLS_SETUP_TIMEOUT: AtomicU64 = AtomicU64::new(0);
pub static ORPHAN_CHANNELS: AtomicU64 = AtomicU64::new(0);
/// ARI events read from the WebSocket and not yet handled.
pub static ARI_EVENT_QUEUE: AtomicU64 = AtomicU64::new(0);

pub fn call_rejected(reason: &str, direction: &str) {
    if let Some(i) = REJECTED_LABELS.iter().position(|l| *l == (reason, direction)) {
        CALLS_REJECTED[i].fetch_add(1, Relaxed);
    }
}

// Same names as the Go server's, and the same buckets except the finer latency ones (TTFB_MS), so one set of dashboards and queries reads both engines.

/// A fixed-bucket Prometheus histogram on atomics. `N` is the bucket count: the bounds plus +Inf.
pub struct Histogram<const N: usize> {
    bounds: &'static [f64],
    counts: [AtomicU64; N],
    /// The sum in thousandths of a unit (a millisecond histogram keeps microseconds).
    sum_milli: AtomicU64,
}

impl<const N: usize> Histogram<N> {
    pub const fn new(bounds: &'static [f64]) -> Self {
        assert!(bounds.len() + 1 == N, "N is the number of bounds plus one");
        Self { bounds, counts: [const { AtomicU64::new(0) }; N], sum_milli: AtomicU64::new(0) }
    }

    pub fn observe(&self, v: f64) {
        let i = self.bounds.iter().position(|b| v <= *b).unwrap_or(self.bounds.len());
        self.counts[i].fetch_add(1, Relaxed);
        self.sum_milli.fetch_add((v.max(0.0) * 1000.0).round() as u64, Relaxed);
    }

    /// How many values have been observed.
    #[cfg(any(test, feature = "testing"))]
    pub fn count(&self) -> u64 {
        self.counts.iter().map(|c| c.load(Relaxed)).sum()
    }

    fn render(&self, out: &mut String, name: &str, labels: &str) {
        let counts: Vec<u64> = self.counts.iter().map(|c| c.load(Relaxed)).collect();
        render_histogram(out, name, labels, self.bounds, &counts, self.sum_milli.load(Relaxed) as f64 / 1000.0);
    }
}

/// `name_bucket{le=..}` (cumulative), `_sum` and `_count` for `counts` (one per bound, then +Inf).
fn render_histogram(out: &mut String, name: &str, labels: &str, bounds: &[f64], counts: &[u64], sum: f64) {
    let sep = if labels.is_empty() { "" } else { "," };
    let mut cum = 0;
    for (b, c) in bounds.iter().zip(counts) {
        cum += c;
        out.push_str(&format!("{name}_bucket{{{labels}{sep}le=\"{b}\"}} {cum}\n"));
    }
    cum += counts.last().copied().unwrap_or(0);
    out.push_str(&format!("{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {cum}\n"));
    let l = if labels.is_empty() { String::new() } else { format!("{{{labels}}}") };
    out.push_str(&format!("{name}_sum{l} {sum}\n{name}_count{l} {cum}\n"));
}

/// 50ms..25.6s: a fast TTS first chunk through a slow LLM first token on a cold connection.
/// Finer than the Go server's doubling buckets between 100ms and 1.6s, where replies live: a
/// percentile is interpolated inside its bucket, so a 449ms reply in a 400-800ms bucket read as
/// a p99 of 776ms. The Go bounds (50, 100, 200, ... 25600) are all still here.
const TTFB_MS: [f64; 17] =
    [50.0, 100.0, 150.0, 200.0, 250.0, 300.0, 400.0, 500.0, 600.0, 800.0, 1000.0, 1200.0, 1600.0, 3200.0, 6400.0, 12800.0, 25600.0];
/// 1s..~34m.
const CALL_SECONDS: [f64; 12] = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 2048.0];
/// 10ms..~20s.
const TOOL_MS: [f64; 12] = [10.0, 20.0, 40.0, 80.0, 160.0, 320.0, 640.0, 1280.0, 2560.0, 5120.0, 10240.0, 20480.0];
const PACER_MS: [f64; 8] = [0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 13.0, 21.0];

/// Histograms whose label values are only known at run time (a provider's model names), one series per
/// label set. `labels` is the rendered set, e.g. `provider="sarvam",model="bulbul:v3"`.
pub struct Labeled {
    bounds: &'static [f64],
    series: std::sync::Mutex<std::collections::BTreeMap<String, (Vec<u64>, f64)>>,
}

impl Labeled {
    pub const fn new(bounds: &'static [f64]) -> Self {
        Self { bounds, series: std::sync::Mutex::new(std::collections::BTreeMap::new()) }
    }

    pub fn observe(&self, labels: &str, v: f64) {
        let mut s = self.series.lock().unwrap();
        let (counts, sum) = s.entry(labels.to_string()).or_insert_with(|| (vec![0; self.bounds.len() + 1], 0.0));
        counts[self.bounds.iter().position(|b| v <= *b).unwrap_or(self.bounds.len())] += 1;
        *sum += v.max(0.0);
    }

    /// Exports the series for `labels` at zero if it doesn't exist yet. A series that first appears already
    /// holding values loses them on the dashboard: SigNoz (like Prometheus' rate) counts a cumulative series'
    /// growth from its previous sample, and its first sample has none.
    pub fn touch(&self, labels: &str) {
        self.series.lock().unwrap().entry(labels.to_string()).or_insert_with(|| (vec![0; self.bounds.len() + 1], 0.0));
    }

    /// How many values have been observed under `labels`.
    #[cfg(any(test, feature = "testing"))]
    pub fn count(&self, labels: &str) -> u64 {
        self.series.lock().unwrap().get(labels).map_or(0, |(c, _)| c.iter().sum())
    }

    fn render(&self, out: &mut String, name: &str) {
        out.push_str(&format!("# TYPE {name} histogram\n"));
        for (labels, (counts, sum)) in self.series.lock().unwrap().iter() {
            render_histogram(out, name, labels, self.bounds, counts, *sum);
        }
    }
}

/// `provider="..",model=".."`, quotes and backslashes escaped as Prometheus wants.
pub fn provider_labels(provider: &str, model: &str) -> String {
    let esc = |v: &str| v.replace('\\', "\\\\").replace('"', "\\\"");
    format!("provider=\"{}\",model=\"{}\"", esc(provider), esc(model))
}

fn ms(d: std::time::Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// `vaani_llm_ttft_ms{provider,model}`: the transcript accepted to the LLM's first token.
pub static LLM_TTFT_MS: Labeled = Labeled::new(&TTFB_MS);
/// `vaani_stt_endpoint_ms{provider,model}`: the STT's end of speech to its final transcript.
pub static STT_ENDPOINT_MS: Labeled = Labeled::new(&TTFB_MS);
/// `vaani_tts_ttfa_ms{source}`: the transcript accepted to the reply's first audio, by where that audio came
/// from: `tts` (synthesised) or `recording` (a Dograh recording, which waits only for the LLM to name it).
pub static TTS_TTFA_MS: Labeled = Labeled::new(&TTFB_MS);
/// `vaani_tts_synthesis_ms{provider,model}`: text handed to the TTS provider to its first audio for that text,
/// counted from when the provider could start on it (not while it was still busy with the sentence before).
/// The provider's own speed, without the LLM in it.
pub static TTS_SYNTHESIS_MS: Labeled = Labeled::new(&TTFB_MS);
/// `vaani_recording_load_ms{cache}`: one Dograh recording made ready for a call: `memory` (already loaded),
/// `disk` (converted before, read back) or `download` (fetched from MinIO and converted by ffmpeg).
pub static RECORDING_LOAD_MS: Labeled = Labeled::new(&TTFB_MS);
/// The LLM asked for a recording (`● <id>`) that the organization doesn't have; the text it wrote was spoken instead.
pub static RECORDING_MISSING: AtomicU64 = AtomicU64::new(0);

pub fn llm_ttft(provider: &str, model: &str, d: std::time::Duration) {
    LLM_TTFT_MS.observe(&provider_labels(provider, model), ms(d));
}
pub fn stt_endpoint(provider: &str, model: &str, d: std::time::Duration) {
    STT_ENDPOINT_MS.observe(&provider_labels(provider, model), ms(d));
}
/// `source`: "tts" or "recording".
pub fn reply_first_audio(source: &str, d: std::time::Duration) {
    TTS_TTFA_MS.observe(&format!("source=\"{source}\""), ms(d));
}
pub fn tts_synthesis(provider: &str, model: &str, d: std::time::Duration) {
    TTS_SYNTHESIS_MS.observe(&provider_labels(provider, model), ms(d));
}
/// `cache`: "memory", "disk" or "download".
pub fn recording_load(cache: &str, d: std::time::Duration) {
    RECORDING_LOAD_MS.observe(&format!("cache=\"{cache}\""), ms(d));
}

/// At start: the series whose labels are fixed, at zero (`Labeled::touch`).
pub fn init_series() {
    for source in ["tts", "recording"] {
        TTS_TTFA_MS.touch(&format!("source=\"{source}\""));
    }
    for cache in ["memory", "disk", "download"] {
        RECORDING_LOAD_MS.touch(&format!("cache=\"{cache}\""));
    }
}

/// When a call's workflow is loaded: its providers' and models' series, at zero if new, so the call's first
/// turns (usually a scrape or more later) count on the dashboard.
pub fn touch_providers(llm: (&str, &str), stt: (&str, &str), tts: (&str, &str)) {
    LLM_TTFT_MS.touch(&provider_labels(llm.0, llm.1));
    STT_ENDPOINT_MS.touch(&provider_labels(stt.0, stt.1));
    TTS_SYNTHESIS_MS.touch(&provider_labels(tts.0, tts.1));
}
/// The caller's wait for a reply: our VAD's last speech to the first reply audio the engine produces. It includes the
/// flush's quiet that `reply_latency` (from Sarvam's END_SPEECH) leaves out; it excludes the playout queue (up to
/// 100 ms), Asterisk and the phone network.
pub static CALLER_WAIT_MS: Histogram<18> = Histogram::new(&TTFB_MS);
/// Bridged calls, from staging (answer) to teardown.
pub static CALL_DURATION_SECONDS: Histogram<13> = Histogram::new(&CALL_SECONDS);
/// How far each 20ms tick of a call's writer was from its nominal interval.
pub static PACER_DRIFT_MS: Histogram<9> = Histogram::new(&PACER_MS);
const SHARD_TICK_BOUNDS: [f64; 9] = [1.0, 2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 50.0, 100.0];
/// `vaani_shard_tick_ms`: how long one media shard's tick took, stepping all its calls (over 20 ms: its next tick is late).
pub static SHARD_TICK_MS: Histogram<10> = Histogram::new(&SHARD_TICK_BOUNDS);
const SEND_SPACING_BOUNDS: [f64; 12] = [5.0, 7.0, 10.0, 15.0, 18.0, 22.0, 25.0, 30.0, 33.0, 40.0, 60.0, 100.0];
/// `vaani_send_spacing_ms`: the real time between two sends of one call's audio (20 ms is on time), read by the clock at
/// each send, by whichever sends it: the call's writer task or its shard. `vaani_pacer_drift_ms` differs: a writer task
/// takes it from its ticker's schedule, which shows only whole missed ticks.
pub static SEND_SPACING_MS: Histogram<13> = Histogram::new(&SEND_SPACING_BOUNDS);
const SHARD_WAKE_BOUNDS: [f64; 8] = [1.0, 2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 50.0];
/// `vaani_shard_wake_late_ms`: how long after its scheduled time each shard tick began (the runtime busy elsewhere).
pub static SHARD_WAKE_LATE_MS: Histogram<9> = Histogram::new(&SHARD_WAKE_BOUNDS);
/// `vaani_shard_slow_ticks_total`: shard ticks that took over 10 ms.
pub static SHARD_SLOW_TICKS: AtomicU64 = AtomicU64::new(0);
/// The parts of one call's step on a shard, for the two counters below (`SHARD_PROFILE=1` only).
pub const SHARD_PARTS: [&str; 4] = ["frames", "stt", "events", "play"];
/// `vaani_shard_slow_tick_part_us_total{part}`: the time slow ticks spent in each part, summed over their calls.
pub static SHARD_SLOW_TICK_PART_US: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
/// `vaani_shard_slow_steps_total{part}`: single call steps over 5 ms, by the part that took longest.
pub static SHARD_SLOW_STEPS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];

/// `vaani_talker_gate_total{at, verdict}`: the talker gate's verdicts — at a barge-in pause, at a transcript said over
/// the agent, at one begun in the reply's last half second and arriving after it (`tail`: never dropped), at a transcript
/// said while it listened — as no_ref, pass or block (`BARGE_IN_TALKER_GATE`).
const TALKER_AT: [&str; 4] = ["pause", "transcript", "tail", "listening"];
const TALKER_VERDICT: [&str; 3] = ["no_ref", "pass", "block"];
static TALKER_GATE: [AtomicU64; 12] = [const { AtomicU64::new(0) }; 12];

pub fn talker_gate(at: &str, verdict: &str) {
    if let (Some(a), Some(v)) = (TALKER_AT.iter().position(|s| *s == at), TALKER_VERDICT.iter().position(|s| *s == verdict)) {
        TALKER_GATE[a * 3 + v].fetch_add(1, Relaxed);
    }
}
/// `vaani_amd_verdicts_total{stage, kind, acted}`: answering-machine detection's verdicts (`AMD`).
const AMD_STAGE: [&str; 3] = ["human_first", "phrase", "llm"];
const AMD_KIND: [&str; 4] = ["human", "voicemail", "announcement", "ivr"];
static AMD_VERDICTS: [AtomicU64; 24] = [const { AtomicU64::new(0) }; 24];
/// `vaani_amd_llm_total{result}`: the AMD classifier's requests (`AMD_LLM`).
const AMD_LLM_RESULT: [&str; 3] = ["ok", "timeout", "error"];
static AMD_LLM: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];

pub fn amd_verdict(stage: &str, kind: &str, acted: bool) {
    if let (Some(s), Some(k)) = (AMD_STAGE.iter().position(|x| *x == stage), AMD_KIND.iter().position(|x| *x == kind)) {
        AMD_VERDICTS[(s * 4 + k) * 2 + acted as usize].fetch_add(1, Relaxed);
    }
}

pub fn amd_llm(result: &str) {
    if let Some(i) = AMD_LLM_RESULT.iter().position(|x| *x == result) {
        AMD_LLM[i].fetch_add(1, Relaxed);
    }
}

/// `vaani_shard_calls{shard}`: calls on each media shard, after its latest tick.
static SHARD_CALLS: std::sync::OnceLock<Vec<AtomicU64>> = std::sync::OnceLock::new();

/// Sizes `vaani_shard_calls` for `n` shards (the first call wins: one shard set per process).
pub fn init_shards(n: usize) {
    let _ = SHARD_CALLS.set((0..n).map(|_| AtomicU64::new(0)).collect());
}

/// Shard `i` now has `calls` calls.
pub fn shard_calls(i: usize, calls: usize) {
    if let Some(c) = SHARD_CALLS.get().and_then(|v| v.get(i)) {
        c.store(calls as u64, Relaxed);
    }
}

pub fn caller_wait(d: std::time::Duration) {
    CALLER_WAIT_MS.observe(d.as_secs_f64() * 1000.0);
}

// Agent.
pub static AGENT_BARGEIN: AtomicU64 = AtomicU64::new(0);
pub static AGENT_INTERRUPTION_PAUSES: AtomicU64 = AtomicU64::new(0);
pub static AGENT_FALSE_INTERRUPTIONS: AtomicU64 = AtomicU64::new(0);
pub static AGENT_TURNS: AtomicU64 = AtomicU64::new(0);
pub static RECORDING_TRUNCATED: AtomicU64 = AtomicU64::new(0);
/// Seconds of caller audio sent to the STT (what Sarvam bills), in microseconds; added when a call ends.
pub static STT_AUDIO_MICROS: AtomicU64 = AtomicU64::new(0);

pub fn add_stt_seconds(s: f64) {
    STT_AUDIO_MICROS.fetch_add((s.max(0.0) * 1e6) as u64, Relaxed);
}

/// `vaani_agent_errors_total{stage}`.
const ERROR_STAGES: [&str; 9] =
    ["stt", "llm", "tts_open", "tts_speak", "tts_cancel", "tts_outbound_full", "tts_closed", "tts_drain_timeout", "panic"];
static AGENT_ERRORS: [AtomicU64; 9] = [const { AtomicU64::new(0) }; 9];

pub fn agent_error(stage: &str) {
    if let Some(i) = ERROR_STAGES.iter().position(|s| *s == stage) {
        AGENT_ERRORS[i].fetch_add(1, Relaxed);
    }
}

/// `vaani_llm_retries_total{result}`: recovered, exhausted.
static LLM_RETRIES: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
/// `vaani_llm_fallback_total{kind}`: apology, hangup.
static LLM_FALLBACK: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];

pub fn llm_retry(result: &str) {
    LLM_RETRIES[usize::from(result == "exhausted")].fetch_add(1, Relaxed);
}

pub fn llm_fallback(kind: &str) {
    LLM_FALLBACK[usize::from(kind == "hangup")].fetch_add(1, Relaxed);
}

/// Per tool: runs ok, runs failed, and a duration histogram's counts and sum.
#[derive(Default)]
struct ToolStats {
    ok: u64,
    err: u64,
    counts: [u64; 13],
    sum_ms: f64,
}
static TOOLS: std::sync::Mutex<std::collections::BTreeMap<String, ToolStats>> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// One tool run (an http_api function): its outcome and how long it took.
pub fn tool_run(tool: &str, ok: bool, ms: f64) {
    let mut t = TOOLS.lock().unwrap();
    let s = t.entry(tool.to_string()).or_default();
    if ok {
        s.ok += 1;
    } else {
        s.err += 1;
    }
    s.counts[TOOL_MS.iter().position(|b| ms <= *b).unwrap_or(TOOL_MS.len())] += 1;
    s.sum_ms += ms;
}

// Media (AudioSocket).
pub static AUDIOSOCKET_FRAMES_IN: AtomicU64 = AtomicU64::new(0);
pub static AUDIOSOCKET_FRAMES_OUT: AtomicU64 = AtomicU64::new(0);
pub static AUDIOSOCKET_BYTES_IN: AtomicU64 = AtomicU64::new(0);
pub static AUDIOSOCKET_SILENCE_SENT: AtomicU64 = AtomicU64::new(0);
pub static AUDIOSOCKET_SEND_ERRORS: AtomicU64 = AtomicU64::new(0);
/// `vaani_audiosocket_partial_writes_total`: frames a media shard (direct output) could write only partly; the rest is
/// flushed at once (invariant 11: Asterisk waits 5 ms for a frame's payload), or the media closes after 20 ms.
pub static AUDIOSOCKET_PARTIAL_WRITES: AtomicU64 = AtomicU64::new(0);
pub static AUDIOSOCKET_MALFORMED: AtomicU64 = AtomicU64::new(0);
/// Agent output frames dropped because the outbound queue was full (the writer not keeping up).
pub static MEDIA_QUEUE_DROPPED: AtomicU64 = AtomicU64::new(0);
/// Caller frames dropped because the agent's tick was behind (the reader never blocks).
pub static MEDIA_INBOUND_DROPPED: AtomicU64 = AtomicU64::new(0);
/// Caller frames that arrived more than one to a tick (start-up, or a clump from Asterisk) and were
/// still heard: they would have been dropped before the agent took every waiting frame.
pub static MEDIA_INBOUND_LATE: AtomicU64 = AtomicU64::new(0);
/// Calls whose media ended with no inbound audio for MEDIA_DEAD_TIMEOUT_SECONDS (the Go server's watchdog
/// counts at 5 s and hangs up at the timeout; here the one event is the hangup).
pub static MEDIA_WATCHDOG_TIMEOUTS: AtomicU64 = AtomicU64::new(0);
pub static ARI_RECONNECTS: AtomicU64 = AtomicU64::new(0);

// Direct SIP (`TELEPHONY=sip`).
/// Set in SIP mode: there is no ARI connection to report, so /healthz is 200 while the process is up.
pub static SIP_MODE: AtomicBool = AtomicBool::new(false);
/// `vaani_rtp_packets_in_total`: RTP packets of the calls' codec read and decoded (SIP; AudioSocket has its own).
pub static RTP_PACKETS_IN: AtomicU64 = AtomicU64::new(0);
/// `vaani_rtp_send_errors_total`: RTP sends from a media shard (direct output) that the socket refused with an error other
/// than a full buffer; the frame is lost, the call carries on.
pub static RTP_SEND_ERRORS: AtomicU64 = AtomicU64::new(0);
/// `vaani_rtp_dropped_total{why}`: RTP packets dropped, by why (an indexed array).
pub static RTP_DROPPED: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];
pub const RTP_DROPPED_PT: usize = 0;
pub const RTP_DROPPED_MALFORMED: usize = 1;
/// From an address other than the one the call latched to.
pub const RTP_DROPPED_SOURCE: usize = 2;
const RTP_DROPPED_WHY: [&str; 3] = ["pt", "malformed", "source"];
/// `vaani_keypresses_total{source}`: keys the callers pressed (DTMF): from Asterisk (`ari`, ARI_DTMF) or RFC 4733
/// telephone-event on direct SIP (`rtp`, SIP_DTMF).
pub static KEYPRESSES: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
pub const KEY_SOURCE_ARI: usize = 0;
pub const KEY_SOURCE_RTP: usize = 1;
const KEY_SOURCES: [&str; 2] = ["ari", "rtp"];
/// `vaani_rtp_lost_total`: RTP packets that never arrived, by sequence number, added when each call ends (SIP).
pub static RTP_LOST: AtomicU64 = AtomicU64::new(0);
/// `vaani_rtp_late_total{over_ms}`: RTP audio packets more than 20, 40 and 80 ms behind the call's fastest one, added when
/// each call ends: how many a jitter buffer that deep would have saved (SIP; there is none).
pub static RTP_LATE: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];
const RTP_LATE_OVER: [&str; 3] = ["20", "40", "80"];
const RTP_JITTER_BOUNDS: [f64; 8] = [1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 50.0, 100.0];
/// `vaani_rtp_jitter_ms`: each SIP call's RFC 3550 interarrival jitter at its end, observed once per call.
pub static RTP_JITTER_MS: Histogram<9> = Histogram::new(&RTP_JITTER_BOUNDS);
/// How long an INVITE waited for its peer's `SIP_PEER_INVITE_RATE` cap.
pub static SIP_RATE_WAIT_SECONDS: Histogram<9> = Histogram::new(&RATE_WAIT_SECONDS);
const RATE_WAIT_SECONDS: [f64; 8] = [0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0];
/// INVITEs per peer, and final responses per peer and code ("timeout": none came).
static SIP_INVITES: std::sync::Mutex<std::collections::BTreeMap<String, u64>> = std::sync::Mutex::new(std::collections::BTreeMap::new());
static SIP_RESPONSES: std::sync::Mutex<std::collections::BTreeMap<(String, String), u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

pub fn sip_invite(peer: &str) {
    *SIP_INVITES.lock().unwrap().entry(peer.to_string()).or_default() += 1;
}

pub fn sip_response(peer: &str, code: &str) {
    *SIP_RESPONSES.lock().unwrap().entry((peer.to_string(), code.to_string())).or_default() += 1;
}
/// Ended calls writing their Dograh record right now, and waiting for a worker to do so (`POST_CALL_WORKERS`).
pub static POST_CALL_RUNNING: AtomicU64 = AtomicU64::new(0);
pub static POST_CALL_WAITING: AtomicU64 = AtomicU64::new(0);

/// Counts `gauge` up while it lives: right even when the task holding it is dropped mid-way.
pub struct Counted(&'static AtomicU64);

impl Counted {
    pub fn new(gauge: &'static AtomicU64) -> Self {
        gauge.fetch_add(1, Relaxed);
        Self(gauge)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}
/// Callers that gave up waiting for a free Postgres connection (`vaani_db_pool_timeouts_total`).
pub static DB_POOL_TIMEOUTS: AtomicU64 = AtomicU64::new(0);

/// (connections in use, callers waiting for one, pool size) of the Dograh Postgres pool.
type PoolReading = std::sync::Arc<dyn Fn() -> (usize, usize, usize) + Send + Sync>;
static DB_POOL: std::sync::RwLock<Option<PoolReading>> = std::sync::RwLock::new(None);

pub fn set_db_pool(reading: PoolReading) {
    *DB_POOL.write().unwrap() = Some(reading);
}
/// Call recordings held in memory right now (calls in progress, and finished ones until their upload starts).
pub static RECORDING_BYTES: AtomicU64 = AtomicU64::new(0);

/// Received and transmitted bytes of every network interface, from /proc/self/net/dev, as the Go server's
/// process collector reads them (the process's whole network namespace: loopback included).
pub fn parse_net_dev(text: &str) -> (u64, u64) {
    text.lines()
        .filter_map(|l| l.split_once(':'))
        .map(|(_, v)| v.split_whitespace().map(|n| n.parse::<u64>().unwrap_or(0)).collect::<Vec<_>>())
        .filter(|f| f.len() >= 9)
        .fold((0, 0), |(rx, tx), f| (rx + f[0], tx + f[8]))
}

/// What the kernel says about this process, in the units of Prometheus' standard `process_*` metrics
/// (and of the Go server's, so `docs/performance/BENCHMARK.md`'s method works unchanged on either engine).
#[derive(Debug, Default, PartialEq)]
pub struct ProcStats {
    pub cpu_seconds: f64,
    pub resident_bytes: u64,
    pub resident_peak_bytes: u64,
    pub virtual_bytes: u64,
    pub threads: u64,
}

/// Linux's USER_HZ: the unit of /proc/<pid>/stat's CPU times (100 on every mainstream build).
const CLOCK_TICKS: f64 = 100.0;

/// Parses /proc/self/stat (CPU time) and /proc/self/status (memory, threads).
pub fn parse_proc(stat: &str, status: &str) -> ProcStats {
    // Fields after the parenthesised command name (which may itself contain spaces): utime and stime are the 12th and 13th.
    let after: Vec<&str> = stat.rsplit_once(") ").map_or("", |(_, r)| r).split_whitespace().collect();
    let tick = |i: usize| after.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    let kb = |key: &str| status.lines().find_map(|l| l.strip_prefix(key)?.split_whitespace().next()?.parse::<u64>().ok()).unwrap_or(0);
    ProcStats {
        cpu_seconds: (tick(11) + tick(12)) / CLOCK_TICKS,
        resident_bytes: kb("VmRSS:") * 1024,
        resident_peak_bytes: kb("VmHWM:") * 1024,
        virtual_bytes: kb("VmSize:") * 1024,
        threads: kb("Threads:"),
    }
}

pub fn proc_stats() -> ProcStats {
    let read = |p| std::fs::read_to_string(p).unwrap_or_default();
    parse_proc(&read("/proc/self/stat"), &read("/proc/self/status"))
}

pub fn render() -> String {
    let mut out = format!(
        "# TYPE vaani_calls_active gauge\nvaani_calls_active {}\n\
         # TYPE vaani_media_ports_in_use gauge\nvaani_media_ports_in_use {}\n\
         # TYPE vaani_ari_connected gauge\nvaani_ari_connected {}\n\
         # TYPE vaani_campaign_dials_total counter\nvaani_campaign_dials_total {}\n\
         # TYPE vaani_campaign_retries_total counter\nvaani_campaign_retries_total {}\n\
         # TYPE vaani_campaigns_completed_total counter\nvaani_campaigns_completed_total {}\n\
         # TYPE vaani_campaign_calls_in_flight gauge\nvaani_campaign_calls_in_flight {}\n",
        CALLS_ACTIVE.load(Relaxed),
        MEDIA_PORTS_IN_USE.load(Relaxed),
        u8::from(ARI_CONNECTED.load(Relaxed)),
        CAMPAIGN_DIALS.load(Relaxed),
        CAMPAIGN_RETRIES.load(Relaxed),
        CAMPAIGNS_COMPLETED.load(Relaxed),
        CAMPAIGN_CALLS_IN_FLIGHT.load(Relaxed),
    );
    out.push_str(&format!(
        "# TYPE vaani_redis_errors_total counter
vaani_redis_errors_total {}
",
        REDIS_ERRORS.load(Relaxed)
    ));
    let p = proc_stats();
    let open_fds = std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count());
    // The open-file limit in force: `process_open_fds` near it means calls are about to fail (Dec 2: 1,021 of 1,024).
    let max_fds = std::fs::read_to_string("/proc/self/limits")
        .ok()
        .and_then(|l| l.lines().find(|l| l.starts_with("Max open files"))?.split_whitespace().nth(3)?.parse::<u64>().ok())
        .unwrap_or(0);
    let tasks = tokio::runtime::Handle::try_current().map_or(0, |h| h.metrics().num_alive_tasks());
    out.push_str(&format!(
        "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total {:.2}\n\
         # TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {}\n\
         # TYPE process_resident_memory_peak_bytes gauge\nprocess_resident_memory_peak_bytes {}\n\
         # TYPE process_virtual_memory_bytes gauge\nprocess_virtual_memory_bytes {}\n\
         # TYPE process_threads gauge\nprocess_threads {}\n\
         # TYPE process_open_fds gauge\nprocess_open_fds {open_fds}\n\
         # TYPE process_max_fds gauge\nprocess_max_fds {max_fds}\n\
         # TYPE vaani_tokio_alive_tasks gauge\nvaani_tokio_alive_tasks {tasks}\n",
        p.cpu_seconds, p.resident_bytes, p.resident_peak_bytes, p.virtual_bytes, p.threads
    ));
    out.push_str(&format!(
        "# TYPE vaani_cpu_load_ratio gauge\nvaani_cpu_load_ratio {:.3}\n\
         # TYPE vaani_overloaded gauge\nvaani_overloaded {}\n\
         # TYPE vaani_calls_setting_up gauge\nvaani_calls_setting_up {}\n\
         # TYPE vaani_calls_setup_timeout_total counter\nvaani_calls_setup_timeout_total {}\n\
         # TYPE vaani_orphan_channels_hung_up_total counter\nvaani_orphan_channels_hung_up_total {}\n\
         # TYPE vaani_ari_event_queue_length gauge\nvaani_ari_event_queue_length {}\n",
        CPU_LOAD_PERMILLE.load(Relaxed) as f64 / 1000.0,
        u8::from(OVERLOADED.load(Relaxed)),
        CALLS_SETTING_UP.load(Relaxed),
        CALLS_SETUP_TIMEOUT.load(Relaxed),
        ORPHAN_CHANNELS.load(Relaxed),
        ARI_EVENT_QUEUE.load(Relaxed),
    ));
    let (in_use, waiting, max) = DB_POOL.read().unwrap().as_ref().map_or((0, 0, 0), |f| f());
    out.push_str(&format!(
        "# TYPE vaani_db_pool_in_use gauge\nvaani_db_pool_in_use {in_use}\n\
         # TYPE vaani_db_pool_waiting gauge\nvaani_db_pool_waiting {waiting}\n\
         # TYPE vaani_db_pool_max gauge\nvaani_db_pool_max {max}\n\
         # TYPE vaani_db_pool_timeouts_total counter\nvaani_db_pool_timeouts_total {}\n",
        DB_POOL_TIMEOUTS.load(Relaxed)
    ));
    out.push_str(&format!(
        "# TYPE vaani_post_call_running gauge\nvaani_post_call_running {}\n\
         # TYPE vaani_post_call_waiting gauge\nvaani_post_call_waiting {}\n",
        POST_CALL_RUNNING.load(Relaxed),
        POST_CALL_WAITING.load(Relaxed)
    ));
    out.push_str("# TYPE vaani_calls_rejected_total counter\n");
    for ((reason, direction), c) in REJECTED_LABELS.iter().zip(&CALLS_REJECTED) {
        out.push_str(&format!("vaani_calls_rejected_total{{reason=\"{reason}\",direction=\"{direction}\"}} {}\n", c.load(Relaxed)));
    }
    out.push_str("# TYPE vaani_campaign_outcomes_total counter\n");
    for (l, c) in OUTCOME_LABELS.iter().zip(&CAMPAIGN_OUTCOMES) {
        out.push_str(&format!("vaani_campaign_outcomes_total{{status=\"{l}\"}} {}\n", c.load(Relaxed)));
    }
    out.push_str("# TYPE vaani_campaign_pauses_total counter\n");
    for (l, c) in PAUSE_LABELS.iter().zip(&CAMPAIGN_PAUSES) {
        out.push_str(&format!("vaani_campaign_pauses_total{{reason=\"{l}\"}} {}\n", c.load(Relaxed)));
    }
    out.push_str("# TYPE vaani_workflow_loads_total counter\n");
    for (l, c) in WORKFLOW_SOURCES.iter().zip(&WORKFLOW_LOADS) {
        out.push_str(&format!("vaani_workflow_loads_total{{source=\"{l}\"}} {}\n", c.load(Relaxed)));
    }
    let (rx, tx) = parse_net_dev(&std::fs::read_to_string("/proc/self/net/dev").unwrap_or_default());
    out.push_str(&format!(
        "# TYPE process_network_receive_bytes_total counter\nprocess_network_receive_bytes_total {rx}\n\
         # TYPE process_network_transmit_bytes_total counter\nprocess_network_transmit_bytes_total {tx}\n"
    ));
    out.push_str("# TYPE vaani_calls_started_total counter\n");
    for (d, c) in DIRECTIONS.iter().zip(&CALLS_STARTED) {
        out.push_str(&format!("vaani_calls_started_total{{direction=\"{d}\"}} {}\n", c.load(Relaxed)));
    }
    for (name, h) in [
        ("vaani_llm_ttft_ms", &LLM_TTFT_MS),
        ("vaani_tts_ttfa_ms", &TTS_TTFA_MS),
        ("vaani_tts_synthesis_ms", &TTS_SYNTHESIS_MS),
        ("vaani_stt_endpoint_ms", &STT_ENDPOINT_MS),
        ("vaani_recording_load_ms", &RECORDING_LOAD_MS),
    ] {
        h.render(&mut out, name);
    }
    out.push_str("# TYPE vaani_caller_wait_ms histogram\n");
    CALLER_WAIT_MS.render(&mut out, "vaani_caller_wait_ms", "");
    out.push_str("# TYPE vaani_call_duration_seconds histogram\n");
    CALL_DURATION_SECONDS.render(&mut out, "vaani_call_duration_seconds", "");
    out.push_str("# TYPE vaani_pacer_drift_ms histogram\n");
    PACER_DRIFT_MS.render(&mut out, "vaani_pacer_drift_ms", "");
    out.push_str("# TYPE vaani_shard_tick_ms histogram\n");
    SHARD_TICK_MS.render(&mut out, "vaani_shard_tick_ms", "");
    out.push_str("# TYPE vaani_send_spacing_ms histogram\n");
    SEND_SPACING_MS.render(&mut out, "vaani_send_spacing_ms", "");
    out.push_str("# TYPE vaani_shard_wake_late_ms histogram\n");
    SHARD_WAKE_LATE_MS.render(&mut out, "vaani_shard_wake_late_ms", "");
    out.push_str(&format!(
        "# TYPE vaani_shard_slow_ticks_total counter\nvaani_shard_slow_ticks_total {}\n",
        SHARD_SLOW_TICKS.load(Relaxed)
    ));
    out.push_str("# TYPE vaani_shard_slow_tick_part_us_total counter\n");
    for (part, n) in SHARD_PARTS.iter().zip(&SHARD_SLOW_TICK_PART_US) {
        out.push_str(&format!("vaani_shard_slow_tick_part_us_total{{part=\"{part}\"}} {}\n", n.load(Relaxed)));
    }
    out.push_str("# TYPE vaani_shard_slow_steps_total counter\n");
    for (part, n) in SHARD_PARTS.iter().zip(&SHARD_SLOW_STEPS) {
        out.push_str(&format!("vaani_shard_slow_steps_total{{part=\"{part}\"}} {}\n", n.load(Relaxed)));
    }
    out.push_str("# TYPE vaani_talker_gate_total counter\n");
    for (a, at) in TALKER_AT.iter().enumerate() {
        for (v, verdict) in TALKER_VERDICT.iter().enumerate() {
            out.push_str(&format!(
                "vaani_talker_gate_total{{at=\"{at}\",verdict=\"{verdict}\"}} {}\n",
                TALKER_GATE[a * 3 + v].load(Relaxed)
            ));
        }
    }
    out.push_str("# TYPE vaani_amd_verdicts_total counter\n");
    for (si, stage) in AMD_STAGE.iter().enumerate() {
        for (ki, kind) in AMD_KIND.iter().enumerate() {
            for acted in [false, true] {
                let n = AMD_VERDICTS[(si * 4 + ki) * 2 + acted as usize].load(Relaxed);
                out.push_str(&format!("vaani_amd_verdicts_total{{stage=\"{stage}\",kind=\"{kind}\",acted=\"{acted}\"}} {n}\n"));
            }
        }
    }
    out.push_str("# TYPE vaani_amd_llm_total counter\n");
    for (result, n) in AMD_LLM_RESULT.iter().zip(&AMD_LLM) {
        out.push_str(&format!("vaani_amd_llm_total{{result=\"{result}\"}} {}\n", n.load(Relaxed)));
    }
    if let Some(shards) = SHARD_CALLS.get() {
        out.push_str("# TYPE vaani_shard_calls gauge\n");
        for (i, n) in shards.iter().enumerate() {
            out.push_str(&format!("vaani_shard_calls{{shard=\"{i}\"}} {}\n", n.load(Relaxed)));
        }
    }
    let c = |a: &AtomicU64| a.load(Relaxed);
    out.push_str(&format!(
        "# TYPE vaani_agent_bargein_total counter\nvaani_agent_bargein_total {}\n\
         # TYPE vaani_agent_interruption_pauses_total counter\nvaani_agent_interruption_pauses_total {}\n\
         # TYPE vaani_agent_false_interruptions_total counter\nvaani_agent_false_interruptions_total {}\n\
         # TYPE vaani_agent_turns_total counter\nvaani_agent_turns_total {}\n\
         # TYPE vaani_recording_truncated_total counter\nvaani_recording_truncated_total {}\n\
         # TYPE vaani_recording_missing_total counter\nvaani_recording_missing_total {}\n\
         # TYPE vaani_stt_audio_seconds_total counter\nvaani_stt_audio_seconds_total {}\n\
         # TYPE vaani_audiosocket_frames_in_total counter\nvaani_audiosocket_frames_in_total {}\n\
         # TYPE vaani_audiosocket_frames_out_total counter\nvaani_audiosocket_frames_out_total {}\n\
         # TYPE vaani_audiosocket_bytes_in_total counter\nvaani_audiosocket_bytes_in_total {}\n\
         # TYPE vaani_audiosocket_silence_sent_total counter\nvaani_audiosocket_silence_sent_total {}\n\
         # TYPE vaani_audiosocket_send_errors_total counter\nvaani_audiosocket_send_errors_total {}\n\
         # TYPE vaani_audiosocket_malformed_total counter\nvaani_audiosocket_malformed_total {}\n\
         # TYPE vaani_media_queue_dropped_total counter\nvaani_media_queue_dropped_total {}\n\
         # TYPE vaani_media_inbound_dropped_total counter\nvaani_media_inbound_dropped_total {}\n\
         # TYPE vaani_media_inbound_late_total counter\nvaani_media_inbound_late_total {}\n\
         # TYPE vaani_media_watchdog_timeouts_total counter\nvaani_media_watchdog_timeouts_total {}\n\
         # TYPE vaani_ari_reconnects_total counter\nvaani_ari_reconnects_total {}\n\
         # TYPE vaani_recording_bytes gauge\nvaani_recording_bytes {}\n",
        c(&AGENT_BARGEIN),
        c(&AGENT_INTERRUPTION_PAUSES),
        c(&AGENT_FALSE_INTERRUPTIONS),
        c(&AGENT_TURNS),
        c(&RECORDING_TRUNCATED),
        c(&RECORDING_MISSING),
        c(&STT_AUDIO_MICROS) as f64 / 1e6,
        c(&AUDIOSOCKET_FRAMES_IN),
        c(&AUDIOSOCKET_FRAMES_OUT),
        c(&AUDIOSOCKET_BYTES_IN),
        c(&AUDIOSOCKET_SILENCE_SENT),
        c(&AUDIOSOCKET_SEND_ERRORS),
        c(&AUDIOSOCKET_MALFORMED),
        c(&MEDIA_QUEUE_DROPPED),
        c(&MEDIA_INBOUND_DROPPED),
        c(&MEDIA_INBOUND_LATE),
        c(&MEDIA_WATCHDOG_TIMEOUTS),
        c(&ARI_RECONNECTS),
        c(&RECORDING_BYTES),
    ));
    out.push_str("# TYPE vaani_agent_errors_total counter\n");
    for (stage, n) in ERROR_STAGES.iter().zip(&AGENT_ERRORS) {
        out.push_str(&format!("vaani_agent_errors_total{{stage=\"{stage}\"}} {}\n", c(n)));
    }
    out.push_str("# TYPE vaani_llm_retries_total counter\n");
    for (r, n) in ["recovered", "exhausted"].iter().zip(&LLM_RETRIES) {
        out.push_str(&format!("vaani_llm_retries_total{{result=\"{r}\"}} {}\n", c(n)));
    }
    out.push_str("# TYPE vaani_llm_fallback_total counter\n");
    for (k, n) in ["apology", "hangup"].iter().zip(&LLM_FALLBACK) {
        out.push_str(&format!("vaani_llm_fallback_total{{kind=\"{k}\"}} {}\n", c(n)));
    }
    out.push_str(&format!("# TYPE vaani_rtp_packets_in_total counter\nvaani_rtp_packets_in_total {}\n", c(&RTP_PACKETS_IN)));
    out.push_str(&format!("# TYPE vaani_rtp_send_errors_total counter\nvaani_rtp_send_errors_total {}\n", c(&RTP_SEND_ERRORS)));
    out.push_str(&format!(
        "# TYPE vaani_audiosocket_partial_writes_total counter\nvaani_audiosocket_partial_writes_total {}\n",
        c(&AUDIOSOCKET_PARTIAL_WRITES)
    ));
    out.push_str(&format!("# TYPE vaani_rtp_lost_total counter\nvaani_rtp_lost_total {}\n", c(&RTP_LOST)));
    out.push_str("# TYPE vaani_keypresses_total counter\n");
    for (source, n) in KEY_SOURCES.iter().zip(&KEYPRESSES) {
        out.push_str(&format!("vaani_keypresses_total{{source=\"{source}\"}} {}\n", c(n)));
    }
    out.push_str("# TYPE vaani_rtp_late_total counter\n");
    for (over, n) in RTP_LATE_OVER.iter().zip(&RTP_LATE) {
        out.push_str(&format!("vaani_rtp_late_total{{over_ms=\"{over}\"}} {}\n", c(n)));
    }
    RTP_JITTER_MS.render(&mut out, "vaani_rtp_jitter_ms", "");
    out.push_str("# TYPE vaani_rtp_dropped_total counter\n");
    for (why, n) in RTP_DROPPED_WHY.iter().zip(&RTP_DROPPED) {
        out.push_str(&format!("vaani_rtp_dropped_total{{why=\"{why}\"}} {}\n", c(n)));
    }
    out.push_str("# TYPE vaani_sip_rate_wait_seconds histogram\n");
    SIP_RATE_WAIT_SECONDS.render(&mut out, "vaani_sip_rate_wait_seconds", "");
    out.push_str("# TYPE vaani_sip_invites_total counter\n");
    for (peer, n) in SIP_INVITES.lock().unwrap().iter() {
        out.push_str(&format!("vaani_sip_invites_total{{peer=\"{peer}\"}} {n}\n"));
    }
    out.push_str("# TYPE vaani_sip_responses_total counter\n");
    for ((peer, code), n) in SIP_RESPONSES.lock().unwrap().iter() {
        out.push_str(&format!("vaani_sip_responses_total{{peer=\"{peer}\",code=\"{code}\"}} {n}\n"));
    }
    {
        let tools = TOOLS.lock().unwrap();
        out.push_str("# TYPE vaani_tool_calls_total counter\n");
        for (t, s) in tools.iter() {
            out.push_str(&format!(
                "vaani_tool_calls_total{{tool=\"{t}\",outcome=\"ok\"}} {}\nvaani_tool_calls_total{{tool=\"{t}\",outcome=\"error\"}} {}\n",
                s.ok, s.err
            ));
        }
        out.push_str("# TYPE vaani_tool_call_duration_ms histogram\n");
        for (t, s) in tools.iter() {
            render_histogram(&mut out, "vaani_tool_call_duration_ms", &format!("tool=\"{t}\""), &TOOL_MS, &s.counts, s.sum_ms);
        }
    }
    out
}

/// Serves until the process exits; a bind failure is logged, never fatal.
pub async fn serve(addr: String) {
    let lis = match TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => return tracing::error!(addr, error = %e, "metrics listener failed"),
    };
    loop {
        let Ok((mut s, _)) = lis.accept().await else { continue };
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let n = s.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let (code, body) = match req.split_whitespace().nth(1) {
                Some("/metrics") => ("200 OK", render()),
                // 503 while ARI is down: the process is up but can't take calls.
                Some("/healthz") if ARI_CONNECTED.load(Relaxed) || SIP_MODE.load(Relaxed) => ("200 OK", "ok\n".into()),
                Some("/healthz") => ("503 Service Unavailable", "ari disconnected\n".into()),
                _ => ("404 Not Found", String::new()),
            };
            let resp =
                format!("HTTP/1.1 {code}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            let _ = s.write_all(resp.as_bytes()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cpu_time_and_memory_like_the_kernel_writes_them() {
        // The command name can hold spaces and parentheses; utime=250, stime=50 ticks -> 3.00s.
        let stat = "123 (va ani) x) S 1 123 123 0 -1 4194304 100 0 0 0 250 50 0 0 20 0 9 0 5000 1000000 500 18446744073709551615";
        let status = "Name:\tvaani\nVmPeak:\t  900000 kB\nVmSize:\t  800000 kB\nVmHWM:\t   60000 kB\nVmRSS:\t   51200 kB\nThreads:\t17\n";
        assert_eq!(
            parse_proc(stat, status),
            ProcStats {
                cpu_seconds: 3.0,
                resident_bytes: 51200 * 1024,
                resident_peak_bytes: 60000 * 1024,
                virtual_bytes: 800000 * 1024,
                threads: 17
            }
        );
        assert_eq!(parse_proc("", ""), ProcStats::default(), "unreadable input is zeros, not a panic");
    }

    #[tokio::test]
    async fn the_endpoint_reports_this_processs_own_numbers() {
        let m = render();
        let value = |name: &str| {
            m.lines().find_map(|l| l.strip_prefix(name)?.trim().parse::<f64>().ok()).unwrap_or_else(|| panic!("{name} missing from\n{m}"))
        };
        if cfg!(target_os = "linux") {
            assert!(value("process_resident_memory_bytes ") > 1_000_000.0, "a running test binary holds more than 1 MB");
            assert!(
                value("process_threads ") >= 1.0
                    && value("process_open_fds ") >= 3.0
                    && value("process_max_fds ") >= value("process_open_fds ")
            );
            assert!(value("process_resident_memory_peak_bytes ") >= value("process_resident_memory_bytes "));
        }
        assert!(value("vaani_tokio_alive_tasks ") >= 0.0 && value("process_cpu_seconds_total ") >= 0.0);
        for name in [
            "vaani_cpu_load_ratio ",
            "vaani_overloaded ",
            "vaani_calls_setting_up ",
            "vaani_calls_setup_timeout_total ",
            "vaani_orphan_channels_hung_up_total ",
            "vaani_ari_event_queue_length ",
        ] {
            value(name);
        }
        for (reason, direction) in REJECTED_LABELS {
            assert!(m.contains(&format!("vaani_calls_rejected_total{{reason=\"{reason}\",direction=\"{direction}\"}} ")), "{m}");
        }
    }

    #[test]
    fn histograms_render_cumulative_buckets_like_prometheus() {
        static H: Histogram<3> = Histogram::new(&[10.0, 100.0]);
        for v in [5.0, 50.0, 100.0, 500.0] {
            H.observe(v); // 100 is inside the 100 bucket: bounds are inclusive
        }
        let mut out = String::new();
        H.render(&mut out, "h", "");
        assert_eq!(out, "h_bucket{le=\"10\"} 1\nh_bucket{le=\"100\"} 3\nh_bucket{le=\"+Inf\"} 4\nh_sum 655\nh_count 4\n", "{out}");
        let mut labelled = String::new();
        render_histogram(&mut labelled, "t", "tool=\"x\"", &[10.0], &[1, 2], 7.5);
        assert_eq!(
            labelled,
            "t_bucket{tool=\"x\",le=\"10\"} 1\nt_bucket{tool=\"x\",le=\"+Inf\"} 3\nt_sum{tool=\"x\"} 7.5\nt_count{tool=\"x\"} 3\n"
        );
    }

    #[test]
    fn network_bytes_sum_every_interface_like_the_go_collector() {
        let dev = "Inter-|   Receive                                                |  Transmit\n face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n    lo: 1000 10 0 0 0 0 0 0 2000 10 0 0 0 0 0 0\n  eth0: 5000 50 0 0 0 0 0 0 7000 40 0 0 0 0 0 0\n";
        assert_eq!(parse_net_dev(dev), (6000, 9000));
        assert_eq!(parse_net_dev(""), (0, 0));
    }

    /// Every series the Go server exports that matters for comparing the two engines is here too, under the same name.
    #[test]
    fn the_engine_comparison_series_exist_under_the_go_names() {
        llm_ttft("bifrost", "gemini/x", std::time::Duration::from_millis(300));
        stt_endpoint("sarvam", "saaras:v3", std::time::Duration::from_millis(120));
        reply_first_audio("recording", std::time::Duration::from_millis(800));
        tts_synthesis("sarvam", "bulbul:v3", std::time::Duration::from_millis(250));
        recording_load("download", std::time::Duration::from_millis(900));
        tool_run("lookup", true, 25.0);
        agent_error("llm");
        let m = render();
        for name in [
            "vaani_call_duration_seconds_bucket{le=\"1\"}",
            "vaani_call_duration_seconds_count",
            "vaani_llm_ttft_ms_bucket{provider=\"bifrost\",model=\"gemini/x\",le=\"50\"}",
            "vaani_tts_ttfa_ms_sum{source=\"recording\"}",
            "vaani_tts_synthesis_ms_count{provider=\"sarvam\",model=\"bulbul:v3\"}",
            "vaani_stt_endpoint_ms_count{provider=\"sarvam\",model=\"saaras:v3\"}",
            "vaani_recording_load_ms_bucket{cache=\"download\",le=\"1000\"}",
            "vaani_recording_missing_total",
            "vaani_caller_wait_ms_count",
            "vaani_pacer_drift_ms_bucket{le=\"0.5\"}",
            "vaani_calls_started_total{direction=\"inbound\"}",
            "vaani_calls_started_total{direction=\"outbound\"}",
            "vaani_agent_errors_total{stage=\"tts_closed\"}",
            "vaani_agent_turns_total",
            "vaani_agent_bargein_total",
            "vaani_agent_false_interruptions_total",
            "vaani_agent_interruption_pauses_total",
            "vaani_stt_audio_seconds_total",
            "vaani_llm_retries_total{result=\"recovered\"}",
            "vaani_llm_fallback_total{kind=\"hangup\"}",
            "vaani_tool_calls_total{tool=\"lookup\",outcome=\"ok\"}",
            "vaani_tool_call_duration_ms_bucket{tool=\"lookup\",le=\"40\"}",
            "vaani_audiosocket_frames_in_total",
            "vaani_audiosocket_frames_out_total",
            "vaani_audiosocket_bytes_in_total",
            "vaani_audiosocket_silence_sent_total",
            "vaani_audiosocket_send_errors_total",
            "vaani_audiosocket_malformed_total",
            "vaani_rtp_packets_in_total",
            "vaani_rtp_lost_total",
            "vaani_keypresses_total{source=\"ari\"}",
            "vaani_keypresses_total{source=\"rtp\"}",
            "vaani_rtp_late_total{over_ms=\"20\"}",
            "vaani_rtp_late_total{over_ms=\"80\"}",
            "vaani_rtp_jitter_ms_bucket{le=\"5\"}",
            "vaani_media_queue_dropped_total",
            "vaani_media_watchdog_timeouts_total",
            "vaani_recording_truncated_total",
            "vaani_ari_reconnects_total",
            "vaani_recording_bytes",
            "vaani_post_call_running",
            "vaani_post_call_waiting",
            "vaani_db_pool_in_use",
            "vaani_db_pool_waiting",
            "vaani_db_pool_max",
            "vaani_db_pool_timeouts_total",
            "process_network_receive_bytes_total",
            "process_network_transmit_bytes_total",
        ] {
            assert!(m.contains(name), "{name} missing from\n{m}");
        }
        assert!(LLM_TTFT_MS.count(&provider_labels("bifrost", "gemini/x")) >= 1);
    }

    /// The series a dashboard needs exist at zero before anything is observed, and touching one that already holds
    /// values leaves them alone.
    #[test]
    fn series_are_exported_at_zero_before_their_first_value() {
        init_series();
        touch_providers(("prov-t", "llm-t"), ("sarvam", "stt-t"), ("sarvam", "tts-t"));
        let m = render();
        for series in [
            "vaani_tts_ttfa_ms_count{source=\"tts\"}",
            "vaani_tts_ttfa_ms_count{source=\"recording\"}",
            "vaani_recording_load_ms_count{cache=\"memory\"}",
            "vaani_recording_load_ms_count{cache=\"download\"}",
            "vaani_llm_ttft_ms_count{provider=\"prov-t\",model=\"llm-t\"} 0",
            "vaani_stt_endpoint_ms_count{provider=\"sarvam\",model=\"stt-t\"} 0",
            "vaani_tts_synthesis_ms_count{provider=\"sarvam\",model=\"tts-t\"} 0",
            "vaani_campaign_outcomes_total{status=\"unavailable\"}",
        ] {
            assert!(m.contains(series), "{series} missing from\n{m}");
        }
        llm_ttft("prov-t", "llm-t", std::time::Duration::from_millis(5));
        touch_providers(("prov-t", "llm-t"), ("sarvam", "stt-t"), ("sarvam", "tts-t"));
        assert_eq!(LLM_TTFT_MS.count(&provider_labels("prov-t", "llm-t")), 1, "touch keeps what was observed");
    }

    #[test]
    fn labeled_histograms_keep_one_series_per_label_set_and_escape_values() {
        static H: Labeled = Labeled::new(&[10.0]);
        H.observe("a=\"1\"", 5.0);
        H.observe("a=\"1\"", 50.0);
        H.observe("a=\"2\"", 5.0);
        let mut out = String::new();
        H.render(&mut out, "h");
        assert!(out.contains("h_bucket{a=\"1\",le=\"10\"} 1\nh_bucket{a=\"1\",le=\"+Inf\"} 2\n"), "{out}");
        assert!(out.contains("h_count{a=\"2\"} 1\n"), "{out}");
        assert_eq!(provider_labels("p", "a\"b"), "provider=\"p\",model=\"a\\\"b\"");
    }
}
