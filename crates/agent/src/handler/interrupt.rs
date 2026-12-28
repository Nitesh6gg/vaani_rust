//! Barge-in: a detected interruption pauses, a transcript confirms it and cuts the reply, quiet resumes it.

use super::*;

impl Agent {
    pub(super) fn interruptible(&self) -> bool {
        self.cfg.barge_in_enabled && self.node().allow_interrupt && !self.closing && !self.node().end
    }

    pub(super) fn schedule_resume_check(&mut self, after: Duration) {
        self.resume_seq += 1;
        self.post_after(after, Event::Resume(self.resume_seq));
    }

    /// Resumes a paused reply once the caller has been quiet for
    /// `FALSE_INTERRUPTION` with no transcript confirming the interruption.
    pub(super) fn on_resume_check(&mut self, seq: u64) {
        if seq != self.resume_seq || !self.paused {
            return;
        }
        let paused = self.paused_at.elapsed();
        let mut quiet_since = self.paused_at;
        if let Some(last) = self.cfg.vad.last_speech_at().filter(|l| *l > quiet_since) {
            quiet_since = last;
        }
        if let Some(p) = self.prev_speech_end_at.filter(|p| *p > quiet_since) {
            quiet_since = p;
        }
        if self.caller_speaking {
            quiet_since = Instant::now(); // the STT still has them mid-utterance
        }
        let quiet = quiet_since.elapsed();
        if quiet < FALSE_INTERRUPTION && paused < FALSE_INTERRUPTION_MAX_PAUSE {
            let wait = (FALSE_INTERRUPTION - quiet).min(FALSE_INTERRUPTION_MAX_PAUSE - paused);
            return self.schedule_resume_check(wait);
        }
        self.resume_reply("no transcript");
    }

    /// Lets the paused reply play on; it restarts from the start of the
    /// sentence it was paused in.
    pub(super) fn resume_reply(&mut self, reason: &str) {
        self.resume_seq += 1; // any pending check is now stale
        self.replay_pending = true;
        self.paused = false;
        let msg = if matches!(reason, "no transcript" | "backchannel") {
            self.log.false_interruptions += 1;
            metrics::AGENT_FALSE_INTERRUPTIONS.fetch_add(1, Relaxed);
            "false interruption; resuming the reply"
        } else {
            "resuming the reply"
        };
        let (speech_db, background_db) = self.pause_dbs();
        tracing::info!(call_id = %self.id, generation = self.generation, paused_ms = self.paused_at.elapsed().as_millis() as u64,
            stt_speech_ms = self.stt_speech_ms(), speech_db, background_db, reason, "{msg}");
    }

    /// A transcript arrived while paused: the caller really is talking. Cut the
    /// reply (the five cuts) so their words become the next turn.
    pub(super) fn confirm_interruption(&mut self) {
        self.resume_seq += 1;
        // State before `paused`: never "not paused" while still Speaking, or a
        // frame of the reply being cut would play.
        self.state = State::Transcribing;
        self.paused = false;
        self.log.barge_ins += 1;
        metrics::AGENT_BARGEIN.fetch_add(1, Relaxed);
        self.drop_held("a real interruption followed"); // its words carry the meaning
        let (speech_db, background_db) = self.pause_dbs();
        tracing::info!(call_id = %self.id, event = "agent.barge_in.confirmed", generation = self.generation,
            paused_ms = self.paused_at.elapsed().as_millis() as u64, stt_speech_ms = self.stt_speech_ms(),
            speech_db, background_db, "agent barge-in confirmed; reply cut");
        self.cut_reply();
    }

    /// The talker gate's verdict on a span of `level`, counted under `at` (`vaani_talker_gate_total`). `None` when the
    /// gate is off or the span was too short to have a level.
    pub(super) fn talker_verdict(&self, at: &str, level: Option<f32>) -> Option<crate::talker::Verdict> {
        let gate = self.cfg.talker_gate.as_ref()?;
        let verdict = self.talker.verdict(level?, gate);
        metrics::talker_gate(at, verdict.label());
        Some(verdict)
    }

    /// With the gate `on`: whether this speech run is background (TV, people nearby) and must not pause the reply.
    /// Judged on every frame of the run, counted and logged once per run.
    pub(super) fn talker_blocks_pause(&mut self, level: Option<f32>) -> bool {
        let (Some(gate), Some(level)) = (self.cfg.talker_gate, level) else { return false };
        if gate.mode != crate::talker::GateMode::On {
            return false;
        }
        let verdict = self.talker.verdict(level, &gate);
        let crate::talker::Verdict::Block { margin_db } = verdict else { return false };
        if !self.talker_blocked_run {
            self.talker_blocked_run = true;
            metrics::talker_gate("pause", verdict.label());
            tracing::info!(call_id = %self.id, event = "talker.ignored", at = "pause", level_db = level,
                reference_db = self.talker.reference(), margin_db, "speech judged background; the reply plays on");
        }
        true
    }

    /// `pause_levels` rounded to 0.1 dB for the logs.
    pub(super) fn pause_dbs(&self) -> (f64, f64) {
        let r = |x: f32| (f64::from(x) * 10.0).round() / 10.0;
        (r(self.pause_levels.0), r(self.pause_levels.1))
    }

    /// The cuts: LLM and TTS cancelled, queued audio dropped, only what the
    /// caller heard recorded. (Cut #1, "pacer stop", is leaving the queue
    /// unfed: the write tick keeps emitting silence per invariants #1/#9.)
    fn cut_reply(&mut self) {
        self.cancel_turn(); // cut: LLM
        // Recorded before the generation advances, under its own turn's number.
        // `playing_req` is stable: playback stopped when the reply was paused.
        self.record_reply(true);
        self.generation += 1; // invalidates the interrupted turn's in-flight audio/done events
        self.agent_quiet_since = Instant::now();
        if let Some(t) = self.tts.take() {
            t.client.cancel(); // cut: TTS connection (the provider has no per-request cancel)
        }
        self.tts_buf.clear();
        // If delivery had just finished for the interrupted generation, leaving
        // this set would end the next turn on its first transient empty tick.
        self.tts_delivery_done = false;
        self.out_q.clear(); // cut: queue flush
        self.sent_frames.clear();
        self.replaying = false;
    }
}
