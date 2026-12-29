//! Builds one call's agent: the Dograh workflow (read fresh per call, so a
//! publish in the editor applies to the next call), the models it configures,
//! and the STT connection.

use crate::{
    agent::{
        calllog, extract,
        handler::{AgentConfig, AgentIo, TransferFn},
        sttgate::GateConfig,
        vad::VoteDetector,
    },
    ai::{
        llm::LlmClient,
        stt::{SttClient, SttConfig, SttEvent},
        tts::TtsConfig,
    },
    config::Config,
    dograh::{
        LoadedWorkflow, Store,
        run::{RunEnd, RunMeta},
    },
    media::call::{MediaIo, MediaStats},
    metrics,
};
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc::UnboundedReceiver};
use tokio_util::sync::CancellationToken;

/// Bounds the Dograh read: a stuck database must not hold a ringing call forever.
const LOAD_TIMEOUT: Duration = Duration::from_secs(10);

pub struct CallInfo {
    pub id: String,
    pub caller_number: String,
    pub called_number: String,
    /// "inbound", or "outbound" for a call Vaani dialed.
    pub direction: &'static str,
    /// An outbound campaign call has its own workflow, a Dograh run the dialer created before dialing,
    /// and the contact's template variables; an inbound call uses DOGRAH_WORKFLOW_ID and gets a run created.
    pub workflow_id: Option<i32>,
    pub run_id: Option<i64>,
    pub variables: serde_json::Map<String, Value>,
}

/// Everything a call needs before its media connection exists.
pub struct Prepared {
    wf: LoadedWorkflow,
    stt: SttClient,
    stt_events: UnboundedReceiver<SttEvent>,
}

/// Loads the workflow and opens the STT. Runs concurrently with Asterisk
/// connecting the media socket, so neither waits for the other.
pub async fn prepare(cfg: &Config, store: &Store, info: &CallInfo, cancel: &CancellationToken) -> Result<Prepared> {
    // The contact's variables, over which the call's own numbers are laid.
    let mut vars = info.variables.clone();
    vars.insert("caller_number".into(), json!(info.caller_number));
    vars.insert("called_number".into(), json!(info.called_number));
    let wf = tokio::time::timeout(LOAD_TIMEOUT, store.workflow(info.workflow_id.unwrap_or(cfg.dograh_workflow_id), &vars))
        .await
        .context("dograh: workflow load timed out")??;
    for w in &wf.warnings {
        tracing::warn!(call_id = %info.id, component = "dograh", event = "workflow.warning", workflow_id = wf.id, "agent: workflow: {w}");
    }
    tracing::info!(call_id = %info.id, component = "dograh", event = "workflow.loaded", workflow_id = wf.id, definition_id = wf.definition_id,
        nodes = wf.workflow.nodes.len(), llm_model = %wf.services.llm.model, "agent workflow loaded");
    let s = &wf.services;
    crate::metrics::touch_providers(
        (&s.llm.provider, &s.llm.model),
        (crate::ai::stt::PROVIDER, &s.stt.model),
        (crate::ai::tts::PROVIDER, &s.tts.model),
    );

    let (stt, stt_events) = SttClient::connect(
        &info.id,
        SttConfig {
            ws_url: cfg.stt_ws_url.clone(),
            api_key: wf.services.stt.api_key.clone(),
            model: wf.services.stt.model.clone(),
            language: wf.services.stt.language.clone(),
            flush_signal: !cfg.stt_flush_after.is_zero(),
        },
        cancel.clone(),
    )
    .await?;
    Ok(Prepared { wf, stt, stt_events })
}

impl Prepared {
    /// What the call's Dograh run needs to remember about its workflow.
    pub fn run_meta(&self) -> RunMeta {
        self.wf.run_meta()
    }

    /// The workflow's `max_call_duration` (zero: no limit).
    pub fn max_duration(&self) -> Duration {
        self.wf.max_duration
    }

    /// Assembles the agent once the media connection is up. `hangup` hangs the
    /// caller's channel up (which fires StasisEnd and the normal teardown).
    pub fn into_agent(
        self,
        cfg: &Config,
        call_id: &str,
        media: MediaIo,
        hangup: Arc<dyn Fn() + Send + Sync>,
        transfer: Option<TransferFn>,
    ) -> (AgentConfig, AgentIo) {
        let Prepared { wf, stt, stt_events } = self;
        let s = &wf.services;
        let mut llm = LlmClient::new(&s.llm.base_url, &s.llm.api_key, &s.llm.model);
        llm.retries = cfg.llm_retries;
        llm.retry_max_wait = cfg.llm_retry_max_wait;
        llm.call_id = call_id.to_string();
        llm.provider = s.llm.provider.clone();
        let agent = AgentConfig {
            call_id: call_id.to_string(),
            workflow: Arc::new(wf.workflow),
            llm,
            tts: TtsConfig {
                ws_url: cfg.tts_ws_url.clone(),
                api_key: s.tts.api_key.clone(),
                model: s.tts.model.clone(),
                voice: s.tts.voice.clone(),
                language: s.tts.language.clone(),
                narrowband: cfg.narrowband.tts,
            },
            vad: Box::new(VoteDetector::earshot(cfg.vad_model, cfg.vad_threshold).with_loudness(cfg.vad_loudness)),
            barge_in_enabled: cfg.barge_in_enabled,
            barge_in_min_speech: cfg.barge_in_min_speech,
            barge_in_guard: cfg.barge_in_guard,
            talker_gate: cfg.talker_gate,
            record_caller: !cfg.record_caller_dir.is_empty(),
            post_cut_silence: cfg.post_cut_silence,
            stt_flush_after: cfg.stt_flush_after,
            stt_gate: cfg.stt_speech_only.then_some(GateConfig {
                preroll: cfg.stt_preroll,
                hangover: cfg.stt_hangover,
                rms_floor: cfg.stt_gate_rms_floor,
            }),
            ack_filter: cfg.ack_filter,
            ack_end_margin: cfg.ack_end_margin,
            idle_timeout: wf.idle_timeout,
            no_caller_audio: cfg.no_caller_audio,
            max_duration: wf.max_duration,
            llm_max_failed_turns: cfg.llm_max_failed_turns,
            llm_fallback_text: cfg.llm_fallback_text.clone(),
            hangup,
            transfer,
            hold_audio: crate::assets::transfer_hold_ring(),
            beep_audio: crate::assets::beep(),
        };
        (agent, AgentIo { media, stt, stt_events })
    }
}

/// What a finished call hands to `PostCall::record`.
pub struct CallEnd {
    pub meta: RunMeta,
    pub run: tokio::task::JoinHandle<anyhow::Result<i64>>,
    pub summary: calllog::Summary,
    pub finisher: extract::Finisher,
    pub duration: Duration,
}

/// Writes the caller-only recording to `<dir>/<id>-caller.wav` (`RECORD_CALLER_DIR`, the lab's input); after the call,
/// never in the media path. An empty recording is skipped; a failed write is a warning, nothing more.
pub async fn save_caller_recording(dir: &str, id: &str, wav: Vec<u8>) {
    if dir.is_empty() || wav.is_empty() {
        return;
    }
    let path = std::path::Path::new(dir).join(format!("{id}-caller.wav"));
    if let Err(e) = tokio::fs::write(&path, &wav).await {
        tracing::warn!(call_id = %id, event = "recording.caller_save_failed", path = %path.display(), error = %e,
            "could not save the caller-only recording");
    }
}

/// The call's one summary line: what to chart and alert on (duration, turns,
/// reply latency, interruptions, errors, outcome).
pub fn log_summary(id: &str, duration: Duration, s: &calllog::Summary, stats: &MediaStats) {
    let (p50, p95) = percentiles(&s.reply_latencies_ms);
    let (w50, w95) = percentiles(&s.caller_waits_ms);
    let audio = stats.caller_audio();
    tracing::info!(call_id = %id, component = "agent", event = "call.summary", duration_s = duration.as_secs_f64().round() as u64,
        disposition = s.end_reason.unwrap_or(calllog::USER_HANGUP), user_turns = s.user_turns, agent_replies = s.agent_replies,
        bargeins = s.barge_ins, pauses = s.pauses, false_interruptions = s.false_interruptions,
        talker_ref_db = s.talker_ref_db,
        held_speech = s.held_speech, held_delivered = s.held_delivered, nodes = ?s.nodes_visited,
        recording_bytes = s.recording.pcm_len(), stt_audio_s = (s.stt_seconds * 10.0).round() / 10.0,
        reply_latency_p50_ms = p50, reply_latency_p95_ms = p95,
        caller_wait_p50_ms = w50, caller_wait_p95_ms = w95, errors = ?s.errors,
        packets_in = stats.packets_in.load(Relaxed), packets_out = stats.packets_out.load(Relaxed),
        silence_out = stats.silence_out.load(Relaxed), inbound_dropped = stats.inbound_dropped.load(Relaxed),
        caller_audio = audio.shape(), first_caller_frame_ms = audio.first_ms, max_caller_gap_ms = audio.max_gap_ms,
        caller_audio_end_gap_ms = audio.end_gap_ms, "call summary");
}

/// 50th and 95th percentile (nearest rank) of `v`, `None` when empty.
fn percentiles(v: &[u64]) -> (Option<u64>, Option<u64>) {
    if v.is_empty() {
        return (None, None);
    }
    let mut s = v.to_vec();
    s.sort_unstable();
    let rank = |p: f64| s[((p * s.len() as f64).ceil() as usize).saturating_sub(1).min(s.len() - 1)];
    (Some(rank(0.50)), Some(rank(0.95)))
}

/// Writes ended calls' Dograh records, `POST_CALL_WORKERS` at a time; shared by the ARI and SIP call managers.
pub struct PostCall {
    cfg: Arc<Config>,
    store: Store,
    pub(crate) sem: Arc<Semaphore>,
}

impl PostCall {
    pub fn new(cfg: Arc<Config>, store: Store) -> Self {
        let sem = Arc::new(Semaphore::new(cfg.post_call_workers));
        Self { cfg, store, sem }
    }

    /// Completes the call's run in Dograh: conversation, usage, disposition, and
    /// the recording and transcript uploaded to MinIO. Failures are logged; the
    /// call itself is never affected. Runs AFTER teardown, so a slow upload never holds the call's port.
    /// Writes the ended call's Dograh record, at most `POST_CALL_WORKERS` calls at a time: a burst of hang-ups
    /// would otherwise open an extraction, a pair of uploads and several statements for every one of them at
    /// once. A call waiting for a worker keeps its recording in memory (`vaani_post_call_waiting`).
    pub async fn record(&self, id: &str, end: CallEnd) {
        let waiting = metrics::Counted::new(&metrics::POST_CALL_WAITING);
        let queued = std::time::Instant::now();
        let Ok(_permit) = self.sem.acquire().await else { return };
        drop(waiting);
        let _running = metrics::Counted::new(&metrics::POST_CALL_RUNNING);
        if queued.elapsed() >= Duration::from_secs(5) {
            tracing::info!(call_id = %id, event = "post_call.queued", waited_ms = queued.elapsed().as_millis() as u64, "this call's record waited for a post-call worker");
        }
        self.record_now(id, end).await;
    }

    async fn record_now(&self, id: &str, mut end: CallEnd) {
        if let Some(caller) = end.summary.caller_recording.take() {
            save_caller_recording(&self.cfg.record_caller_dir, id, caller.into_wav()).await;
        }
        // Dograh's end-of-call extraction, now that the call is torn down.
        end.finisher.finish(&mut end.summary).await;
        let run_id = match end.run.await {
            Ok(Ok(run_id)) => run_id,
            Ok(Err(e)) => {
                tracing::error!(call_id = %id, component = "dograh", event = "run.create_failed", error = %format!("{e:#}"), "dograh run: not created; this call won't appear in Dograh");
                return;
            }
            Err(_) => return,
        };
        crate::telemetry::set_run(id, run_id);
        tracing::info!(call_id = %id, component = "dograh", event = "run.created", run_id, workflow_id = end.meta.workflow_id, "dograh run created");

        if end.summary.recording_truncated {
            tracing::warn!(call_id = %id, component = "media", event = "recording.truncated", "call recording hit its size cap; the end of the call is missing from it");
        }
        let recording = std::mem::take(&mut end.summary.recording).into_wav();
        let recording_bytes = recording.len();
        let storage = self.cfg.storage();
        let run_end = RunEnd { summary: &end.summary, duration: end.duration, recording };
        match self.store.finish_run(&end.meta, run_id, run_end, storage.as_ref()).await {
            Ok(()) => tracing::info!(call_id = %id, component = "dograh", event = "run.completed", run_id,
                disposition = end.summary.end_reason.unwrap_or(calllog::USER_HANGUP), events = end.summary.events.len(),
                recording_bytes, minio = storage.is_some(), "dograh run completed"),
            Err(e) => {
                tracing::error!(call_id = %id, component = "dograh", event = "run.complete_failed", run_id, error = %format!("{e:#}"), "dograh run: completing it failed");
                return;
            }
        }
        // Dograh's cost job, likewise never triggered for Vaani's calls.
        self.store.record_cost(id, &end.meta, run_id, &end.summary, end.duration).await;
    }
}

#[cfg(test)]
mod caller_recording_tests {
    use super::*;

    #[tokio::test]
    async fn the_caller_recording_is_saved_under_the_call_id() {
        let dir = std::env::temp_dir().join(format!("vaani-caller-{}", std::process::id()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let d = dir.to_str().unwrap();
        save_caller_recording(d, "call-1", vec![1, 2, 3]).await;
        assert_eq!(tokio::fs::read(dir.join("call-1-caller.wav")).await.unwrap(), [1, 2, 3]);
        save_caller_recording(d, "call-2", vec![]).await;
        assert!(!dir.join("call-2-caller.wav").exists(), "an empty recording is skipped");
        save_caller_recording("", "call-3", vec![1]).await; // off: nothing written anywhere
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
