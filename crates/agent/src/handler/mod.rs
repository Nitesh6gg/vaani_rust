//! The per-call agent: caller audio -> STT -> LLM -> sentence chunks -> TTS ->
//! 20ms playout, with barge-in.
//!
//! One task owns ALL mutable call state and multiplexes three things in a
//! `select!`: the 20ms release tick (caller frame in, agent frame out), the
//! STT's events, and events posted by the helper tasks (LLM turn, TTS
//! forwarder, timers). No locks and no cross-thread flags: the Go version's
//! atomics-plus-signals between the frame goroutine and its event goroutine
//! become plain method calls.
//!
//! States: Listening -> (STT final) -> Thinking -> (first TTS audio) ->
//! Speaking -> (queue drained + TTS delivery done) -> Listening.
//!
//! INVARIANT #7 (barge-in is 5 cuts): the cuts run only once an interruption
//! is CONFIRMED. A detected one first *pauses* playback (no frames popped, STT
//! still fed, LLM/TTS keep queueing); a transcript confirms it and runs all
//! five cuts (stop feeding the outbound queue, STT context, LLM cancel, TTS
//! connection close, queue flush) while no transcript and 1.2s of quiet resumes
//! the reply from the start of the interrupted sentence. A pause is not a cut.
//! The STT is fed the caller's audio continuously in every state; transcripts
//! are filtered, not audio.

use super::{
    backchannel::backchannel,
    calllog::{self, CallLog, Summary},
    extract::{self, Finisher},
    hearing,
    recorder::MixRecorder,
    recordings::{ClipRouter, RECORDING_MARKER, strip_recording_refs},
    sttgate::{GateConfig, SttGate},
    vad::BargeInDetector,
    workflow::{Clip, Edge, Node, Tool, ToolKind, Workflow, plain_history, request_messages},
};
use crate::{
    ai::{
        chunker::{SentenceChunker, is_digit, is_letter, is_mark},
        llm::{LlmClient, LlmError, Message, ToolCall, Usage},
        stt::{SttClient, SttEvent},
        tts::{TtsClient, TtsConfig, TtsEvent},
    },
    media::{
        FRAME_SIZE, Frame, SILENCE,
        call::{MediaIo, new_ticker},
    },
    metrics,
};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;

mod interrupt;
mod listening;
pub use listening::junk_transcript;
mod speaking;
mod timers;
mod turn;

/// ~30s of queued playout; synthesis outruns real time so a whole reply can
/// arrive long before it has played.
const OUTBOUND_BUFFER_FRAMES: usize = 1500;
/// 10s of ticks Speaking with an empty queue and no TTS delivery-done: dead.
const SPEAKING_DRAIN_TIMEOUT_TICKS: u32 = 500;
/// A paused reply resumes when no transcript confirmed the interruption and the
/// caller has been quiet this long; the cap holds even if the STT's VAD never
/// reports the caller stopping.
/// How long the caller must be quiet, with no transcript, before a paused reply plays on (was 2 s; Sarvam's
/// transcript lands ~0.7 s after speech ends, so 1.2 s still leaves room for it).
const FALSE_INTERRUPTION: Duration = Duration::from_millis(1200);
const FALSE_INTERRUPTION_MAX_PAUSE: Duration = Duration::from_secs(10);
const MAX_TOOL_ROUNDS: usize = 5;
const TOOL_TIMEOUT: Duration = Duration::from_secs(10);
/// E3 counts what the caller says only once the agent has been audible this long (frames: 2 s), and ends the call at
/// this many "hello"s in a row.
const CANNOT_HEAR_AFTER: u32 = 100;
const HELLOS_CANNOT_HEAR: usize = 3;
/// RMS (sample units) of an audible frame: -80 dBFS. Digital silence is 0; a live line's background is ~10 (-70 dBFS).
const AUDIBLE_RMS: f64 = 3.3;
/// An STT speech start older than this belongs to an earlier utterance.
const MAX_UTTERANCE_AGE: Duration = Duration::from_secs(60);
/// Sarvam signals speech start a little after it begins: an utterance's level is measured from this much earlier.
const UTTERANCE_LEAD: Duration = Duration::from_millis(300);
/// A transcript whose speech began at most this long before the reply ended, and that arrives after it, is taken as an
/// answer to the reply's last words: the talker gate doesn't drop it. By the STT's speech start, which comes ~0.3 s late.
const TAIL_OVERLAP: Duration = Duration::from_millis(500);
/// A barge-in's level is measured from this long before its speech run began (the VAD's votes lag the voice).
const PAUSE_LEAD: Duration = Duration::from_millis(200);
/// The talker gate judges a speech run over the agent on its most recent this-long.
const PAUSE_SPAN: Duration = Duration::from_millis(400);

/// Dograh's caller-silence instructions, added as user messages exactly as it does.
const IDLE_FIRST: &str =
    "The user has been quiet. Politely and briefly ask if they're still there in the language that the user has been speaking so far.";
const IDLE_FINAL: &str = "The user has been quiet. We will be disconnecting the call now. Wish them a good day in the language that the user has been speaking so far.";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum State {
    Listening,
    Transcribing,
    Thinking,
    Speaking,
}

/// Hands the caller over to the transfer destination (called once it answered).
pub type ConnectFn = Box<dyn FnOnce() -> futures_util::future::BoxFuture<'static, anyhow::Result<()>> + Send>;
/// Dials `destination` and waits (up to `timeout`) for it to answer; on success returns the
/// function that completes the handover.
pub type TransferFn = Arc<dyn Fn(String, Duration) -> futures_util::future::BoxFuture<'static, anyhow::Result<ConnectFn>> + Send + Sync>;

/// How long hold music waits for the transfer's spoken message to start arriving from TTS before
/// starting anyway -- so the ring doesn't start and then get interrupted by the message.
const HOLD_MESSAGE_WAIT_TICKS: u32 = 150;

pub struct AgentConfig {
    pub call_id: String,
    pub workflow: Arc<Workflow>,
    pub llm: LlmClient,
    pub tts: TtsConfig,
    pub vad: Box<dyn BargeInDetector>,
    pub barge_in_enabled: bool,
    pub barge_in_min_speech: Duration,
    pub barge_in_guard: Duration,
    pub post_cut_silence: Duration,
    /// 0 = off: see `Config::stt_flush_after`.
    pub stt_flush_after: Duration,
    /// `Some`: send the STT only the caller's speech (see `sttgate`).
    pub stt_gate: Option<GateConfig>,
    /// `Some`: judge speech over the agent and its transcript against this caller's own level (`talker`).
    pub talker_gate: Option<crate::talker::TalkerGate>,
    /// `Some`: answering-machine detection on this outbound call (`AMD`; `amd.rs`).
    pub amd: Option<crate::amd::Amd>,
    /// Keep a caller-only recording too (`RECORD_CALLER_DIR`).
    pub record_caller: bool,
    pub ack_filter: bool,
    pub ack_end_margin: Duration,
    /// 0 disables caller-silence handling.
    pub idle_timeout: Duration,
    /// 0 = off: see `Config::no_caller_audio`.
    pub no_caller_audio: Duration,
    /// 0 = no cap.
    pub max_duration: Duration,
    pub llm_max_failed_turns: u32,
    pub llm_fallback_text: String,
    /// Hangs the caller up (fire-and-forget: it's an ARI REST call).
    pub hangup: Arc<dyn Fn() + Send + Sync>,
    /// `None`: the switch can't transfer, and a transfer tool reports so to the LLM.
    pub transfer: Option<TransferFn>,
    /// Loops to the caller while a transfer rings; the beep plays when it answers.
    pub hold_audio: Arc<Vec<u8>>,
    pub beep_audio: Arc<Vec<u8>>,
}

pub struct AgentIo {
    pub media: MediaIo,
    pub stt: SttClient,
    pub stt_events: UnboundedReceiver<SttEvent>,
}

// ---------------------------------------------------------------- events ---

enum Event {
    /// TTS connection `conn` was opened by a turn task.
    TtsOpened {
        conn: u64,
        client: Arc<TtsClient>,
    },
    TtsOpenFailed {
        generation: u64,
    },
    Tts {
        conn: u64,
        ev: TtsEvent,
    },
    NodeEntered {
        generation: u64,
        idx: usize,
    },
    /// The call is ending (end_call tool, or an end node was reached): no more interruptions.
    Closing {
        generation: u64,
        reason: &'static str,
    },
    /// The conversation is leaving node `node`, which has an extraction: run it in the background.
    StartExtraction {
        node: usize,
        history: Vec<Message>,
    },
    /// The LLM called a tool or took an edge (`result` set when it finished).
    Function {
        name: String,
        call_id: String,
        result: Option<String>,
    },
    /// A transfer is ringing or has answered: what the caller hears meanwhile.
    Hold(HoldCmd),
    LlmUsage(Usage),
    TtsChars(u64),
    LlmDone(LlmDone),
    Resume(u64),
    Idle(u64),
    /// `no_caller_audio` has passed since the agent's first reply ended.
    NoCallerAudio,
    MaxDuration,
    /// end_call ran in a turn that an interruption then cancelled: the call must still end.
    EndCallTool,
    /// The AMD classifier's answer (`llm_answer`: its raw label; "timeout" / "error" when there was none).
    Amd {
        kind: crate::amd::Kind,
        llm_answer: String,
        llm_ms: u64,
    },
}

enum HoldCmd {
    /// Loop the hold audio (after the tool's spoken message, if `wait_for_message`).
    Ring {
        wait_for_message: bool,
    },
    /// Play the beep once; `done` fires when it finished.
    Beep {
        done: tokio::sync::oneshot::Sender<()>,
    },
    Off,
}

/// Canned audio (hold loop or beep) fed to the caller frame by frame during a transfer.
struct Hold {
    pcm: Arc<Vec<u8>>,
    looped: bool,
    wait_for_message: bool,
    pos: usize,
    waited: u32,
    saw_message: bool,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Hold {
    /// The next 20ms frame, or `None` once a one-shot player has finished (or there's nothing to play).
    fn next(&mut self) -> Option<Frame> {
        if self.pos + FRAME_SIZE > self.pcm.len() {
            if !self.looped || self.pcm.len() < FRAME_SIZE {
                if let Some(d) = self.done.take() {
                    let _ = d.send(());
                }
                return None;
            }
            self.pos = 0;
        }
        let mut f = [0u8; FRAME_SIZE];
        f.copy_from_slice(&self.pcm[self.pos..self.pos + FRAME_SIZE]);
        self.pos += FRAME_SIZE;
        Some(f)
    }
}

struct LlmDone {
    generation: u64,
    failed: bool,
    tool_msgs: Vec<Message>,
    end_call: bool,
    ttft: Option<Duration>,
}

struct OutFrame {
    pcm: Frame,
    generation: u64,
    req: u64,
}

struct SpokenChunk {
    req: u64,
    text: String,
}

struct Held {
    text: String,
    generation: u64,
    at: Instant,
}

struct TtsHandle {
    client: Arc<TtsClient>,
    conn: u64,
}

// ----------------------------------------------------------------- agent ---

struct Agent {
    cfg: AgentConfig,
    id: String,
    ev_tx: UnboundedSender<Event>,
    stt: SttClient,
    cancel: CancellationToken,
    log: CallLog,
    recorder: MixRecorder,
    stt_frames: u64,
    gate: Option<SttGate>,
    flushed_utt: Option<Instant>,
    llm_usage_key: String,
    turn_speech_end: Option<Instant>,
    /// The turn's timing from the caller's side: our VAD's last speech before its transcript (what the
    /// caller's wait starts from: the STT's end-of-speech comes only after our flush), the STT flush that
    /// followed it, and whether the turn had to open its TTS socket first.
    turn_vad_end: Option<Instant>,
    turn_flush: Option<Instant>,
    turn_tts_cold: bool,
    flushed_at: Option<Instant>,
    /// Extractions running in the background, in the order they started.
    extracting: Vec<extract::Pending>,
    hold: Option<Hold>,

    state: State,
    node: usize,
    history: Vec<Message>,
    generation: u64,
    turn: u32,
    turn_cancel: Option<CancellationToken>,
    llm_failures: Arc<AtomicU32>,
    tool_running: Arc<AtomicBool>,
    transferred: Arc<AtomicBool>,

    tts: Option<TtsHandle>,
    next_conn: u64,
    tts_buf: Vec<u8>,
    out_q: VecDeque<OutFrame>,
    tts_delivery_done: bool,
    empty_ticks: u32,
    drop_warned_gen: u64,

    // reply bookkeeping (what the caller actually heard)
    turn_chunks: Vec<SpokenChunk>,
    turn_tool_msgs: Vec<Message>,
    hangup_after_turn: bool,
    playing_req: u64,
    playing_since: Instant,
    turn_started: Instant,
    ttfa_logged_gen: u64,
    turn_ttfa: Option<Duration>,
    /// The turn's first audio was a recording, not synthesised speech.
    turn_ttfa_clip: bool,
    turn_ttft: Option<Duration>,

    // barge-in
    paused: bool,
    paused_at: Instant,
    /// The first STT queue drop in this call was logged.
    stt_drop_warned: bool,
    /// The STT's START_SPEECH after the pause began (zero: it already had the caller speaking),
    /// logged with how the pause ended, to tell real interruptions from noise.
    stt_speech_after_pause: Option<Duration>,
    /// At the pause: the loudest speech hop that triggered it and the line's background (dBFS),
    /// logged with how the pause ended, to set a loudness rule from real calls.
    pause_levels: (f32, f32),
    speaking_since: Instant,
    speech_run_start: Option<Instant>,
    silence_until: Option<Instant>,
    resume_seq: u64,
    // replay of the interrupted sentence after a false interruption
    sent_frames: Vec<Frame>,
    sent_gen: u64,
    sent_req: u64,
    replay_pending: bool,
    replaying: bool,
    replay_idx: usize,
    held: Vec<Held>,
    /// This caller's frame levels and learned speech level (fed only when the talker gate is set).
    talker: crate::talker::Talker,
    /// The current speech run over the agent was judged background (logged once per run).
    talker_blocked_run: bool,
    /// Answering-machine detection (`AgentConfig.amd`).
    amd: Option<crate::amd::Detector>,

    // caller timing
    caller_speaking: bool,
    utt_start: Option<Instant>,
    speech_end_at: Option<Instant>,
    /// Where in the recording (frames, `MixRecorder::frames`) the STT's start and end of speech came: logged with the
    /// transcript, so a `RECORD_CALLER_DIR` recording can be lined up with Sarvam's transcripts (the VAD lab).
    utt_start_frame: usize,
    speech_end_frame: Option<usize>,
    prev_speech_end_at: Option<Instant>,
    agent_quiet_since: Instant,

    // what the caller was sent: characters given to the TTS this turn, and audible frames that left this turn and in all
    turn_tts_chars: u64,
    turn_audible: u32,
    audible_total: u32,
    /// "hello"s in a row from the caller since the agent was audible for `CANNOT_HEAR_AFTER` (`hearing`).
    hellos: usize,

    // dead air: whether one audible frame has come from the caller, and whether its clock was started
    caller_heard: bool,
    dead_air_armed: bool,

    // idle / ending
    idle_task: Option<tokio::task::AbortHandle>,
    idle_seq: u64,
    idle_count: u32,
    idle_armed: bool,
    ending: bool,
    closing: bool,
    hung_up: bool,
    /// Why the agent hung up, for its log line (the Dograh disposition is in `log`).
    end_label: String,
}

/// Runs the agent for one call until the call ends (`cancel`, far-end hangup): its own 20 ms tick, and the STT's and
/// helper tasks' events as they come.
pub async fn run(cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> (Summary, Finisher) {
    let mut s = Stepper::new(cfg, io, cancel.clone());
    let mut tick = new_ticker();
    let closed = s.media.closed.clone();
    let cancelled = cancel.cancelled();
    let media_closed = closed.cancelled();
    tokio::pin!(cancelled);
    tokio::pin!(media_closed);
    loop {
        tokio::select! {
            biased;
            _ = &mut cancelled => break,
            _ = &mut media_closed => break,
            _ = tick.tick() => {
                let pcm = s.take_frames();
                s.play(pcm);
            }
            Some(ev) = s.stt_events.recv() => s.a.on_stt(ev),
            Some(ev) = s.events.recv() => s.a.on_event(ev),
        }
    }
    s.finish()
}

/// `run`, but a panic inside it ends only this call: it is logged (`agent.panic`) and counted
/// (`vaani_agent_errors_total{stage="panic"}`), the call is cancelled (so it is hung up and its port freed), and the call
/// gets the `agent_error` ending with nothing to extract.
pub async fn run_guarded(cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> (Summary, Finisher) {
    use futures_util::FutureExt;
    let (call_id, llm) = (cfg.call_id.clone(), cfg.llm.clone());
    match std::panic::AssertUnwindSafe(run(cfg, io, cancel.clone())).catch_unwind().await {
        Ok(done) => done,
        Err(_) => agent_panicked(call_id, llm, &cancel),
    }
}

/// The panic path shared by `run_guarded` and the media shards.
pub fn agent_panicked(call_id: String, llm: LlmClient, cancel: &CancellationToken) -> (Summary, Finisher) {
    tracing::error!(call_id = %call_id, event = "agent.panic", "the call's agent panicked; ending the call");
    metrics::agent_error("panic");
    cancel.cancel();
    (calllog::error_summary(), Finisher::none(call_id, llm))
}

/// Tests only: the call whose agent panics on its next tick (keyed by call so tests running alongside are unaffected).
#[cfg(any(test, feature = "testing"))]
pub static PANIC_CALL: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// One call's agent, stepped from outside: `run`'s own loop, or a media shard's tick (`tick`).
pub struct Stepper {
    a: Agent,
    media: MediaIo,
    stt_events: UnboundedReceiver<SttEvent>,
    events: UnboundedReceiver<Event>,
    /// Reused: allocates only the first time frames arrive late.
    backlog: Vec<Frame>,
    cancel: CancellationToken,
}

impl Stepper {
    /// Builds the agent and starts the call (greeting or opening turn), and its max-duration timer.
    pub fn new(cfg: AgentConfig, io: AgentIo, cancel: CancellationToken) -> Self {
        let (ev_tx, events) = mpsc::unbounded_channel();
        let AgentIo { media, stt, stt_events } = io;
        let mut a = Agent::new(cfg, ev_tx, stt, cancel.clone());
        if a.cfg.record_caller {
            a.recorder.keep_caller();
        }
        if a.cfg.max_duration > Duration::ZERO {
            let (tx, d, c) = (a.ev_tx.clone(), a.cfg.max_duration, cancel.clone());
            tokio::spawn(async move {
                tokio::select! { _ = c.cancelled() => {}, _ = tokio::time::sleep(d) => { let _ = tx.send(Event::MaxDuration); } }
            });
        }
        let mut s = Stepper { a, media, stt_events, events, backlog: Vec::new(), cancel };
        s.a.start();
        s
    }

    pub fn call_id(&self) -> &str {
        &self.a.id
    }

    /// The call's LLM (for a finisher with nothing pending, when the call fails).
    pub fn llm(&self) -> &LlmClient {
        &self.a.cfg.llm
    }

    /// The call is over: its token cancelled or its media closed.
    pub fn done(&self) -> bool {
        self.cancel.is_cancelled() || self.media.closed.is_cancelled()
    }

    /// Everything the caller sent since the last tick. Normally one frame; several after the call's start-up or a clump
    /// from Asterisk. The older ones are heard (STT, VAD, recording) and the newest is returned for the tick (silence when
    /// none came): taking one per tick could never catch up, and the queue's overflow was the caller's words.
    pub fn take_frames(&mut self) -> Frame {
        let Self { a, media, backlog, .. } = self;
        let mut newest: Option<Frame> = None;
        let n = media.read_frames(&mut |f| {
            if let Some(older) = newest.replace(f) {
                a.hear_late(&older);
                backlog.push(older);
            }
        });
        if n > 1 {
            metrics::MEDIA_INBOUND_LATE.fetch_add(n as u64 - 1, Relaxed);
            a.recorder.late(backlog);
            backlog.clear();
        }
        newest.unwrap_or(SILENCE)
    }

    /// Acts on every STT event, then every helper-task event, waiting now.
    pub fn drain_events(&mut self) {
        self.drain_stt();
        self.drain_helpers();
    }

    fn drain_stt(&mut self) {
        while let Ok(ev) = self.stt_events.try_recv() {
            self.a.on_stt(ev);
        }
    }

    fn drain_helpers(&mut self) {
        while let Ok(ev) = self.events.try_recv() {
            self.a.on_event(ev);
        }
    }

    /// The tick's caller frame in, the agent's frame out.
    pub fn play(&mut self, pcm: Frame) {
        #[cfg(any(test, feature = "testing"))]
        if PANIC_CALL.lock().unwrap().as_deref() == Some(self.a.id.as_str()) {
            panic!("PANIC_CALL: test panic in {}", self.a.id);
        }
        let a = &mut self.a;
        let out = a.process_frame(&pcm);
        a.recorder.frame(&pcm, out.as_ref());
        if self.media.emit(out)
            && let Some(out) = &out
        {
            a.sent(out);
        }
    }

    /// A shard's step: frames in, events, frame out, in that order. With direct output (no writer task) the dead-media
    /// check runs here first; a dead call is `done` and plays nothing more.
    pub fn tick(&mut self) {
        if self.media.check_dead(&self.a.id) {
            return;
        }
        if !crate::shards::profile::on() {
            let pcm = self.take_frames();
            self.drain_events();
            self.play(pcm);
            return;
        }
        // SHARD_PROFILE=1: the same steps, timed (frames, stt, events, play).
        let us = |a: Instant, b: Instant| (b - a).as_micros() as u64;
        let t0 = Instant::now();
        let pcm = self.take_frames();
        let t1 = Instant::now();
        self.drain_stt();
        let t2 = Instant::now();
        self.drain_helpers();
        let t3 = Instant::now();
        self.play(pcm);
        let t4 = Instant::now();
        crate::shards::profile::add_step([us(t0, t1), us(t1, t2), us(t2, t3), us(t3, t4)]);
    }

    /// The call ended: what it heard and said, and the extraction still to run after teardown.
    pub fn finish(self) -> (Summary, Finisher) {
        let mut a = self.a;
        // The call ended mid-reply (usually the caller hanging up): log what they
        // heard of it, which would otherwise be lost.
        if !a.turn_chunks.is_empty() {
            a.record_reply(true);
        }
        a.stop_idle_timer();
        if let Some(t) = a.tts.take() {
            t.client.cancel();
        }
        a.cancel_turn();
        if a.transferred.load(Relaxed) {
            a.log.ending(calllog::TRANSFER);
        }
        a.stt_frames_to_log();
        // Dograh extracts the last node's variables as the call ends, after any still
        // running from earlier nodes: handed back, to run after teardown.
        // A machine answered: nothing to extract (and an extracted disposition must not mask the verdict).
        let machine = a.amd.as_ref().is_some_and(|d| d.acted());
        let last =
            a.node().extraction.clone().filter(|_| !machine).map(|x| (a.node().name.clone(), (*x).clone(), std::mem::take(&mut a.history)));
        let finisher = Finisher { call_id: a.id.clone(), llm: a.cfg.llm.clone(), pending: std::mem::take(&mut a.extracting), last };
        let truncated = a.recorder.truncated;
        if truncated {
            metrics::RECORDING_TRUNCATED.fetch_add(1, Relaxed);
        }
        let mut summary = a.log.into_summary();
        summary.recording_truncated = truncated;
        summary.talker_ref_db = a.talker.reference();
        summary.amd = a.amd.as_ref().and_then(|d| d.finish(&a.id));
        summary.caller_recording = a.recorder.finish_caller();
        summary.recording = a.recorder.finish();
        (summary, finisher)
    }
}

impl Agent {
    fn new(cfg: AgentConfig, ev_tx: UnboundedSender<Event>, stt: SttClient, cancel: CancellationToken) -> Agent {
        let now = Instant::now();
        let node = cfg.workflow.start;
        let amd = cfg.amd.clone().map(|a| crate::amd::Detector::new(a, now));
        let gate = cfg.stt_gate.map(|g| SttGate::new(g, now));
        let llm_usage_key = format!("LLM|||{}", cfg.llm.model);
        Agent {
            id: cfg.call_id.clone(),
            cfg,
            ev_tx,
            stt,
            cancel,
            log: CallLog::default(),
            recorder: MixRecorder::default(),
            stt_frames: 0,
            gate,
            flushed_utt: None,
            llm_usage_key,
            turn_speech_end: None,
            turn_vad_end: None,
            turn_flush: None,
            turn_tts_cold: false,
            flushed_at: None,
            extracting: vec![],
            hold: None,
            state: State::Listening,
            node,
            history: vec![],
            generation: 0,
            turn: 0,
            turn_cancel: None,
            llm_failures: Arc::new(AtomicU32::new(0)),
            tool_running: Arc::new(AtomicBool::new(false)),
            transferred: Arc::new(AtomicBool::new(false)),
            tts: None,
            next_conn: 0,
            tts_buf: vec![],
            out_q: VecDeque::new(),
            tts_delivery_done: false,
            empty_ticks: 0,
            drop_warned_gen: 0,
            turn_chunks: vec![],
            turn_tool_msgs: vec![],
            hangup_after_turn: false,
            playing_req: 0,
            playing_since: now,
            turn_started: now,
            ttfa_logged_gen: 0,
            turn_ttfa: None,
            turn_ttfa_clip: false,
            turn_ttft: None,
            paused: false,
            paused_at: now,
            stt_speech_after_pause: None,
            pause_levels: (-100.0, -100.0),
            stt_drop_warned: false,
            speaking_since: now,
            speech_run_start: None,
            silence_until: None,
            resume_seq: 0,
            sent_frames: vec![],
            sent_gen: 0,
            sent_req: 0,
            replay_pending: false,
            replaying: false,
            replay_idx: 0,
            held: vec![],
            talker: crate::talker::Talker::new(),
            talker_blocked_run: false,
            amd,
            caller_speaking: false,
            utt_start: None,
            speech_end_at: None,
            utt_start_frame: 0,
            speech_end_frame: None,
            prev_speech_end_at: None,
            agent_quiet_since: now,
            turn_tts_chars: 0,
            turn_audible: 0,
            audible_total: 0,
            hellos: 0,
            caller_heard: false,
            dead_air_armed: false,
            idle_task: None,
            idle_seq: 0,
            idle_count: 0,
            idle_armed: false,
            ending: false,
            closing: false,
            hung_up: false,
            end_label: String::new(),
        }
    }
}

/// Appends `pcm` to `buf` and hands out every whole frame in order; the rest stays in `buf` for the next audio.
/// The used bytes leave `buf` in one drain: draining a frame at a time moved the rest of a recorded clip forward
/// once per frame (a 30 s clip: 13 ms on one worker, against 0.4 ms).
fn split_frames(buf: &mut Vec<u8>, pcm: &[u8], mut each: impl FnMut(Frame)) {
    buf.extend_from_slice(pcm);
    let whole = buf.len() - buf.len() % FRAME_SIZE;
    for c in buf[..whole].chunks_exact(FRAME_SIZE) {
        let mut f = [0u8; FRAME_SIZE];
        f.copy_from_slice(c);
        each(f);
    }
    buf.drain(..whole);
}

impl Agent {
    fn node(&self) -> &Node {
        &self.cfg.workflow.nodes[self.node]
    }

    fn agent_error(&mut self, stage: &str) {
        self.log.error(stage);
    }

    fn post_after(&self, after: Duration, ev: Event) {
        let (tx, c) = (self.ev_tx.clone(), self.cancel.clone());
        tokio::spawn(async move {
            tokio::select! { _ = c.cancelled() => {}, _ = tokio::time::sleep(after) => { let _ = tx.send(ev); } }
        });
    }

    // ------------------------------------------------------------- start ---

    fn start(&mut self) {
        let n = self.node();
        let (id, name, allow) = (n.id.clone(), n.name.clone(), n.allow_interrupt);
        self.log.node_entered(&id, &name, allow);
        let n = self.node();
        let greeting = match (&n.greeting_clip, n.greeting.is_empty()) {
            (Some(clip), _) => Some(Greeting::Clip(clip.clone())),
            (None, false) => Some(Greeting::Text(n.greeting.clone())),
            (None, true) => None,
        };
        match greeting {
            Some(g) => self.start_greeting(g),
            None => {
                tracing::debug!(call_id = %self.id, event = "agent.opening", "llm speaks first");
                self.start_turn();
            }
        }
    }

    // ------------------------------------------------------- frame handling ---

    /// One 20ms tick: feed the caller's frame onward, return the agent's frame
    /// (None = nothing to play; the writer sends silence).
    fn process_frame(&mut self, pcm: &Frame) -> Option<Frame> {
        self.listen_for_caller(pcm);
        self.amd_tick();
        // The caller's audio always reaches the STT, whatever the agent is
        // doing: feeding only while listening clipped the first syllable of
        // answers given over the agent. What to do with each transcript is
        // decided when it arrives.
        // During a transfer the caller is waiting: already-queued agent speech (the
        // "please stay on the line" message) plays first, then the hold audio.
        // Nothing reaches the STT and barge-in is off.
        if self.hold.is_some() {
            return self.process_hold_frame();
        }
        self.feed_stt(pcm);
        if !self.cfg.stt_flush_after.is_zero() {
            self.maybe_flush_stt();
        }
        match self.state {
            State::Speaking => self.process_speaking_frame(pcm),
            _ => {
                // Same frame the STT just got, so the VAD's "last speech" lines
                // up with what Sarvam endpoints. Timing only; verdict unused.
                self.cfg.vad.detect(pcm);
                None
            }
        }
    }

    fn on_event(&mut self, ev: Event) {
        match ev {
            Event::TtsOpened { conn, client } => {
                if conn == self.next_conn && self.tts.is_none() {
                    self.tts = Some(TtsHandle { client, conn });
                } else {
                    client.cancel(); // a cut superseded the turn that opened it
                }
            }
            Event::TtsOpenFailed { generation } => {
                if generation == self.generation {
                    self.agent_error("tts_open");
                    self.state = State::Listening;
                    self.cancel_turn();
                    tracing::error!(call_id = %self.id, event = "tts.error", generation, "tts open failed");
                }
            }
            Event::Tts { conn, ev } => match ev {
                TtsEvent::Audio { pcm, generation, req, text, clip } => self.on_tts_audio(&pcm, generation, req, text, clip),
                TtsEvent::Done(g) => self.on_tts_done(g),
                TtsEvent::Closed => self.on_tts_closed(conn),
            },
            Event::NodeEntered { generation, idx } => {
                if generation == self.generation {
                    self.node = idx;
                    let n = self.node();
                    let (id, name, allow) = (n.id.clone(), n.name.clone(), n.allow_interrupt);
                    self.log.node_entered(&id, &name, allow);
                }
            }
            Event::Closing { generation, reason } => {
                self.log.ending(reason);
                if generation == self.generation {
                    self.closing = true; // no interrupting the goodbye, as in Dograh
                }
            }
            Event::StartExtraction { node, history } => {
                if let Some(x) = self.cfg.workflow.nodes[node].extraction.clone() {
                    let (id, llm, name) = (self.id.clone(), self.cfg.llm.clone(), self.cfg.workflow.nodes[node].name.clone());
                    self.extracting.push(tokio::spawn(async move { extract::extract(&id, &name, &llm, &x, &history).await }));
                }
            }
            Event::Function { name, call_id, result } => match result {
                None => self.log.function_started(&name, &call_id),
                Some(r) => self.log.function_ended(&name, &call_id, &r),
            },
            Event::Hold(cmd) => {
                let hold = |pcm: &Arc<Vec<u8>>, looped, wait_for_message, done| Hold {
                    pcm: pcm.clone(),
                    looped,
                    wait_for_message,
                    pos: 0,
                    waited: 0,
                    saw_message: false,
                    done,
                };
                self.hold = match cmd {
                    HoldCmd::Ring { wait_for_message } => Some(hold(&self.cfg.hold_audio, true, wait_for_message, None)),
                    HoldCmd::Beep { done } => Some(hold(&self.cfg.beep_audio, false, false, Some(done))),
                    HoldCmd::Off => None,
                };
            }
            Event::LlmUsage(u) => {
                let key = self.llm_usage_key.clone();
                self.log.llm_used(&key, u);
            }
            Event::TtsChars(n) => {
                self.log.tts_chars += n;
                self.turn_tts_chars += n;
            }
            Event::LlmDone(e) => self.on_llm_done(e),
            Event::Resume(seq) => self.on_resume_check(seq),
            Event::Idle(seq) => self.on_idle(seq),
            Event::NoCallerAudio => self.on_no_caller_audio(),
            Event::MaxDuration => {
                tracing::info!(call_id = %self.id, event = "call.max_duration", hung_up_before = self.hung_up, "max call duration reached; ending the call");
                self.log.ending(calllog::MAX_DURATION);
                if self.hung_up {
                    // The agent hung up already, yet the call is still here: that hangup didn't reach Asterisk
                    // (Dec 2: refused under load, and these calls stayed up 13 minutes). Send it again.
                    (self.cfg.hangup)();
                } else {
                    self.end_call("max_call_duration");
                }
            }
            Event::EndCallTool => self.end_call("end_call"),
            Event::Amd { kind, llm_answer, llm_ms } => {
                if let Some(d) = self.amd.as_mut() {
                    let step = d.on_answer(kind, Instant::now());
                    let heard = d.heard(); // what the classifier judged, for the log
                    self.amd_step(step, &heard, Some((llm_ms, &llm_answer)));
                }
            }
        }
    }

    // ---------------------------------------------------------------- STT ---

    /// Ends the call for `reason`: right away when no reply is in progress,
    /// otherwise once the current one has played (`finish_turn`).
    fn end_call(&mut self, reason: &str) {
        self.ending = true;
        self.end_label = reason.into();
        self.closing = true;
        self.stop_idle_timer();
        if matches!(self.state, State::Listening | State::Transcribing) {
            self.hangup();
        }
    }

    fn hangup(&mut self) {
        if self.hung_up {
            return;
        }
        self.hung_up = true;
        let reason = if self.end_label.is_empty() { "end_call" } else { &self.end_label };
        tracing::info!(call_id = %self.id, event = "call.ended_by_agent", reason, node = %self.node().name, "agent ending call");
        (self.cfg.hangup)();
    }

    // -------------------------------------------------------------- turns ---
}

// ------------------------------------------------------------ turn tasks ---
// Their types; the tasks themselves are in `turn.rs`.

struct FailurePolicy {
    max_failed: u32,
    text: String,
}

impl FailurePolicy {
    /// What to say after the n-th consecutive failed turn, and whether to hang up.
    fn line(&self, n: u32) -> (String, bool) {
        if self.max_failed > 0 && n >= self.max_failed {
            ("I'm sorry, I'm having trouble right now. Goodbye.".into(), true)
        } else if self.text.is_empty() {
            ("Sorry, could you say that again?".into(), false)
        } else {
            (self.text.clone(), false)
        }
    }
}

struct TurnCtx {
    wf: Arc<Workflow>,
    node: usize,
    history: Vec<Message>,
    llm: LlmClient,
    tts_cfg: TtsConfig,
    tts: Option<Arc<TtsClient>>,
    conn: u64,
    generation: u64,
    cancel: CancellationToken,
    call_cancel: CancellationToken,
    ev: UnboundedSender<Event>,
    call_id: String,
    failures: Arc<AtomicU32>,
    tool_running: Arc<AtomicBool>,
    /// Set just before the handover: connecting cancels the agent, so the end reason can't wait for an event.
    transferred: Arc<AtomicBool>,
    fallback: FailurePolicy,
    started: Instant,
    greeting: Option<Greeting>,
    transfer: Option<TransferFn>,
}

/// The start node's opening, spoken before the caller says anything.
enum Greeting {
    Text(String),
    /// A recording, played as-is; recorded in history as its transcript.
    Clip(Arc<Clip>),
}

impl Greeting {
    fn text(&self) -> &str {
        match self {
            Greeting::Text(t) => t,
            Greeting::Clip(c) => &c.transcript,
        }
    }
}

#[derive(PartialEq, Clone, Copy)]
enum Action {
    None,
    EndCall,
    /// The caller is now with the transfer destination.
    Transferred,
}

#[cfg(test)]
mod tests {
    use super::{listening::*, turn::*, *};

    /// A TTS that refuses `refusals` handshakes (HTTP 503), then accepts.
    async fn flaky_tts(refusals: usize) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", lis.local_addr().unwrap());
        tokio::spawn(async move {
            for n in 0.. {
                let Ok((mut s, _)) = lis.accept().await else { return };
                if n < refusals {
                    let mut buf = [0u8; 2048];
                    let _ = s.read(&mut buf).await;
                    let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\nbusy").await;
                } else {
                    tokio::spawn(async move {
                        let _ws = tokio_tungstenite::accept_async(s).await;
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    });
                }
            }
        });
        url
    }

    fn tts_cfg(ws_url: String) -> TtsConfig {
        TtsConfig { ws_url, api_key: "k".into(), model: "bulbul:v3".into(), voice: "v".into(), language: "hi-IN".into(), narrowband: false }
    }

    /// One refused handshake is retried and the turn gets its TTS; two in a row are the turn's failure.
    #[tokio::test]
    async fn a_refused_tts_open_is_retried_once() {
        let (call, turn) = (CancellationToken::new(), CancellationToken::new());
        let r = open_tts("t", &tts_cfg(flaky_tts(1).await), &call, &turn).await.expect("not cancelled");
        assert!(r.is_ok(), "the second attempt connects: {:?}", r.err());
        let r = open_tts("t", &tts_cfg(flaky_tts(2).await), &call, &turn).await.expect("not cancelled");
        let err = format!("{:#}", r.err().expect("both attempts refused"));
        assert!(err.contains("503") && err.contains("busy"), "the provider's answer is in the error: {err}");
        call.cancel();
    }

    #[test]
    fn junk_transcripts() {
        for j in ["ह", "म", ".", "", "?!", "a"] {
            assert!(junk_transcript(j), "{j:?}");
        }
        for ok in ["जी", "ना", "हाँ", "5", "ok", "no"] {
            assert!(!junk_transcript(ok), "{ok:?}");
        }
    }

    #[test]
    fn failure_policy_falls_back_then_hangs_up() {
        let p = FailurePolicy { max_failed: 3, text: String::new() };
        assert!(!p.line(1).1 && !p.line(2).1);
        assert!(p.line(3).1);
        let never = FailurePolicy { max_failed: 0, text: "custom".into() };
        assert_eq!(never.line(99), ("custom".to_string(), false));
    }

    #[test]
    fn truncate_is_char_safe() {
        assert_eq!(truncate("नमस्ते दुनिया", 3), "नमस…");
        assert_eq!(truncate("ab", 5), "ab");
    }

    #[test]
    fn split_frames_hands_out_whole_frames_in_order_and_keeps_the_rest() {
        // A 30 s recorded clip plus 100 bytes, arriving in uneven pieces (one whole clip, as `play` sends it, is the last).
        let audio: Vec<u8> = (0..1500 * FRAME_SIZE + 100).map(|i| (i % 251) as u8).collect();
        let (mut buf, mut out) = (Vec::new(), Vec::<u8>::new());
        let mut frames = 0;
        for piece in [&audio[..1000], &audio[1000..1639], &audio[1639..1640], &audio[1640..]] {
            split_frames(&mut buf, piece, |f| {
                frames += 1;
                out.extend_from_slice(&f);
            });
        }
        assert_eq!(frames, 1500);
        assert!(out == audio[..1500 * FRAME_SIZE], "every frame, in order, byte for byte");
        assert_eq!(buf, audio[1500 * FRAME_SIZE..], "the partial frame waits for the next audio");
    }
}
