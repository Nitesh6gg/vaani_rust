//! Hearing the caller: feeding the STT, its events, and what a final transcript does.

use super::*;

impl Agent {
    /// The caller audio handed to the STT is what Sarvam bills: every frame of the
    /// call, or with the gate only the speech (and its pre-roll).
    pub(super) fn stt_frames_to_log(&mut self) {
        self.log.stt_seconds = match &self.gate {
            Some(g) => g.sent_seconds(),
            None => self.stt_frames as f64 * crate::media::FRAME_INTERVAL.as_secs_f64(),
        };
        self.log.stt_gated = self.gate.is_some();
        metrics::add_stt_seconds(self.log.stt_seconds);
    }

    /// Hands the caller's frame to the STT: all of them, or with the gate only
    /// the speech (the gate keeps the audio before it).
    pub(super) fn feed_stt(&mut self, pcm: &Frame) {
        let Some(gate) = self.gate.as_mut() else {
            self.stt_frames += 1;
            if !self.stt.feed(pcm) {
                self.stt_queue_full();
            }
            return;
        };
        let now = Instant::now();
        let why = gate.cfg().voiced(self.cfg.vad.last_speech_at(), now, pcm);
        let (stt, mut failed) = (&self.stt, false);
        if gate.frame(pcm, why, now, &mut |f| failed |= !stt.feed(f)) {
            tracing::debug!(call_id = %self.id, component = "stt", event = "stt.gate_open", reason = ?why, preroll_ms = 0, "stt gate open");
        }
        if failed {
            self.stt_queue_full();
        }
    }

    /// The STT's queue was full (its sends to Sarvam are stalled): the frame or flush was dropped.
    /// Counted every time; logged once per call, the rest are in `vaani_agent_errors_total{stage="stt"}`.
    fn stt_queue_full(&mut self) {
        self.log.error("stt");
        if !self.stt_drop_warned {
            self.stt_drop_warned = true;
            tracing::warn!(call_id = %self.id, event = "stt.frames_dropped", state = ?self.state,
                "stt queue full; caller audio dropped (first in this call)");
        }
    }

    /// Asks the STT to finalize the current utterance once the VAD has heard
    /// `stt_flush_after` of quiet after it -- at most once per utterance.
    pub(super) fn maybe_flush_stt(&mut self) {
        /// The VAD's last speech must be no older than this before the STT's onset.
        const ONSET_SLACK: Duration = Duration::from_millis(500);
        let Some(utt) = self.utt_start.filter(|u| self.caller_speaking && self.flushed_utt != Some(*u)) else { return };
        // The VAD didn't hear this utterance: no flush, the STT's own end-of-speech decides.
        let Some(last) = self.cfg.vad.last_speech_at().filter(|l| *l >= utt.checked_sub(ONSET_SLACK).unwrap_or(utt)) else { return };
        let quiet = last.elapsed();
        if quiet < self.cfg.stt_flush_after {
            return;
        }
        self.flushed_utt = Some(utt);
        self.flushed_at = Some(Instant::now());
        if self.stt.flush() {
            tracing::debug!(call_id = %self.id, event = "stt.flush", quiet_ms = quiet.as_millis() as u64, "stt flush sent");
        } else {
            self.stt_queue_full();
        }
    }

    /// A caller frame that arrived behind others in one tick: it reaches the STT and the VAD like any
    /// frame, but takes no tick of its own (nothing is played for it, and it decides no barge-in).
    pub(super) fn hear_late(&mut self, pcm: &Frame) {
        self.listen_for_caller(pcm);
        if self.hold.is_some() {
            return; // during a transfer nothing reaches the STT
        }
        self.feed_stt(pcm);
        self.cfg.vad.detect(pcm);
    }

    /// Until the caller's line has carried one audible frame. A live line always carries some background noise (-65 to
    /// -70 dBFS on real calls, Dec 2025); a dead one carries digital silence (Asterisk's zeros) or nothing (the frames
    /// we fill in are zeros too).
    pub(super) fn listen_for_caller(&mut self, pcm: &Frame) {
        if !self.caller_heard && crate::media::rms(pcm) >= AUDIBLE_RMS {
            self.caller_heard = true;
        }
        if self.cfg.talker_gate.is_some() {
            self.talker.frame(Instant::now(), pcm);
        }
    }

    /// The level of the utterance a transcript belongs to: from 300 ms before the STT heard speech start (its signal
    /// comes late) to its speech end, or the last second when the STT sent no start.
    pub(super) fn utterance_level(&mut self, speech_end: Option<Instant>) -> Option<f32> {
        let now = Instant::now();
        let from = match self.utterance_start() {
            Some(s) => s.checked_sub(UTTERANCE_LEAD).unwrap_or(s),
            None => now.checked_sub(Duration::from_secs(1)).unwrap_or(now),
        };
        self.talker.level(from, speech_end.unwrap_or(now))
    }

    pub(super) fn on_stt(&mut self, ev: SttEvent) {
        match ev {
            SttEvent::SpeechStarted => self.on_caller_speech(true),
            SttEvent::SpeechEnded => self.on_caller_speech(false),
            SttEvent::Final(text, request_id) => self.on_final_transcript(text, request_id),
        }
    }

    /// The caller started speaking (stop the silence clock) or stopped. When
    /// they stopped without it becoming a turn, the clock restarts, so noise
    /// that never became words can't switch silence detection off for good.
    fn on_caller_speech(&mut self, started: bool) {
        self.caller_speaking = started;
        let now = Instant::now();
        if started {
            self.utt_start = Some(now);
            self.utt_start_frame = self.recorder.frames();
            self.speech_end_at = None;
            self.speech_end_frame = None;
            self.stop_idle_timer();
            self.idle_count = 0;
            if self.paused && self.stt_speech_after_pause.is_none() {
                self.stt_speech_after_pause = Some(self.paused_at.elapsed());
            }
            tracing::debug!(call_id = %self.id, event = "stt.speech_started", state = ?self.state, "stt speech started");
            return;
        }
        self.speech_end_at = Some(now);
        self.speech_end_frame = Some(self.recorder.frames());
        tracing::debug!(call_id = %self.id, event = "stt.speech_ended", "stt speech ended");
        self.prev_speech_end_at = Some(now);
        if self.idle_armed && self.state == State::Listening {
            self.start_idle_timer();
        }
    }

    fn on_final_transcript(&mut self, text: String, request_id: String) {
        let speech_end = self.speech_end_at.take();
        // The speech's place in the recording, in seconds. The STT signals both a little late (~0.2-0.5 s).
        let secs = |f: usize| f as f64 / 50.0;
        let speech_from_s = self.utterance_start().map(|_| secs(self.utt_start_frame));
        let speech_to_s = self.speech_end_frame.take().map(secs);
        // Said over the agent (speaking, preparing, or paused by it), or begun before it went quiet (the transcript lands
        // ~0.7 s after the speech, often once the reply has ended): it may be someone else, so it never teaches the
        // caller's level, and the talker gate judges it as speech over the agent.
        let began_over_agent = self.utterance_start().is_some_and(|s| s < self.agent_quiet_since);
        let still_over_agent = self.paused || matches!(self.state, State::Speaking | State::Thinking);
        let over_agent = still_over_agent || began_over_agent;
        // Begun in the reply's last half second and arriving once it has ended: most likely the caller answering its last
        // words. The gate doesn't drop it (a lost answer leaves the caller waiting in silence; a TV line answered is the
        // milder mistake), but it still never teaches the caller's level, and it is counted apart (`at="tail"`).
        let tail =
            !still_over_agent && began_over_agent && self.utterance_start().is_some_and(|s| s + TAIL_OVERLAP >= self.agent_quiet_since);
        let level = self.cfg.talker_gate.and_then(|_| self.utterance_level(speech_end));
        let at = if tail {
            "tail"
        } else if over_agent {
            "transcript"
        } else {
            "listening"
        };
        let talker = self.talker_verdict(at, level);
        tracing::info!(call_id = %self.id, event = "stt.transcript", request_id = %request_id, text = %text,
            talker_level_db = level, talker_ref_db = self.talker.reference(), talker_gate = talker.map(|v| v.label()),
            talker_at = at, speech_from_s, speech_to_s, "transcript received");
        let ignore = |a: &Self, why: &str| {
            tracing::info!(call_id = %a.id, event = "stt.transcript.ignored", why, text = %text, "transcript ignored");
        };

        if self.hung_up {
            // The agent said goodbye and hung up; the line is only still open because the hangup hasn't taken
            // yet. No new turns: on Dec 2 one such call went on for 14 more replies after its goodbye.
            return ignore(self, "hung_up");
        }
        if self.amd_final(&text) {
            return; // a machine answered: the call is ending
        }
        if over_agent
            && !tail
            && matches!(talker, Some(crate::talker::Verdict::Block { .. }))
            && self.cfg.talker_gate.is_some_and(|g| g.mode == crate::talker::GateMode::On)
        {
            // Background (a TV, people nearby) said over the agent: neither an interruption, nor held, nor answered.
            // While listening the gate only logs (a quiet caller's real turn must not be lost).
            ignore(self, "background_voice");
            if self.paused && !self.closing {
                self.resume_reply("background voice");
            }
            return;
        }
        if self.caller_cannot_hear(&text) {
            return;
        }

        if self.silence_until.is_some_and(|t| Instant::now() < t) {
            // Arrived too soon after the pause to be what the caller says now:
            // Sarvam needs ~0.7s after they stop, so this one was already on its
            // way. It neither confirms the interruption nor starts a turn.
            //
            // One exception: a bare acknowledgement ("जी", "ok") this soon is most likely the very sound that
            // paused the reply, and ignoring it left the agent silent until the next transcript (5.5 s of dead
            // air in a Nov 17 test call). Treat it as an acknowledgement and play on.
            if self.paused && !self.closing && self.cfg.ack_filter && backchannel(&text) {
                self.hold_speech(text, "an acknowledgement over a paused reply");
                return self.resume_reply("backchannel");
            }
            return ignore(self, "post_cut");
        }

        if self.paused {
            if junk_transcript(&text) {
                return ignore(self, "junk"); // a lone letter is what noise transcribes to
            }
            if self.closing {
                ignore(self, "closing"); // the caller is muted while the goodbye plays
                return self.resume_reply("call ending");
            }
            if self.cfg.ack_filter && backchannel(&text) {
                // "जी", "हाँ", "ok" over a paused reply: not "stop". Held, not
                // dropped: said during the reply's last sentence it's an answer.
                self.hold_speech(text, "an acknowledgement over a paused reply");
                return self.resume_reply("backchannel");
            }
            self.confirm_interruption(); // real: cut, and this becomes the next turn
        }

        // Said entirely while the agent was preparing or speaking, with no
        // interruption: the caller is muted, as in Dograh (its mute discards
        // transcripts, not audio). An answer that began over the agent but
        // ended after it arrives in Listening instead, whole.
        match self.state {
            State::Speaking if self.cfg.ack_filter && self.interruptible() && !junk_transcript(&text) => {
                return self.hold_speech(text, "said over the agent, too short to pause it");
            }
            State::Speaking => return ignore(self, "agent_speaking"),
            State::Thinking => return ignore(self, "agent_thinking"),
            _ => {}
        }
        if let Some(level) = level
            && !over_agent
        {
            self.talker.learn(level);
            tracing::info!(call_id = %self.id, event = "talker.learned", level_db = level, reference_db = self.talker.reference(),
                "caller speech level learned");
        }
        let started = self.utterance_start();
        self.accept_user_turn(text, started, speech_end);
    }

    fn utterance_start(&self) -> Option<Instant> {
        self.utt_start.filter(|t| t.elapsed() < MAX_UTTERANCE_AGE)
    }

    fn accept_user_turn(&mut self, text: String, started: Option<Instant>, speech_end: Option<Instant>) {
        self.history.push(Message::new("user", text.clone()));
        self.turn += 1;
        self.log.user_said(&text, started);
        self.turn_speech_end = speech_end;
        // Only a fresh transcript (not held speech) times a wait, as for `turn_speech_end`. A flush from
        // before this utterance's last speech belongs to an earlier, ignored utterance.
        // The utterance's start must be known: without it, `last_speech_at` could be an earlier utterance's and inflate the wait.
        self.turn_vad_end = speech_end.and(self.cfg.vad.last_speech_at()).filter(|l| started.is_some_and(|s| *l >= s));
        self.turn_flush = self.flushed_at.take().filter(|f| self.turn_vad_end.is_some_and(|v| *f > v));
        let endpoint_ms = speech_end.map(|t| t.elapsed().as_millis() as u64);
        if let Some(t) = speech_end {
            // Sarvam's end-of-speech -> its transcript: Dograh's STT TTFB.
            self.log.ttfb("stt", t.elapsed());
            crate::metrics::stt_endpoint(crate::ai::stt::PROVIDER, &self.stt.model, t.elapsed());
        }
        tracing::info!(call_id = %self.id, event = "turn.user", turn = self.turn, node = %self.node().name,
            generation = self.generation + 1, text = %text, endpoint_ms, "caller turn");
        self.idle_count = 0;
        self.start_turn();
    }

    // -------------------------------------------------------- held speech ---

    /// Keeps what the caller said over the agent until the reply finishes,
    /// instead of dropping it ("interrupting the agent is recoverable,
    /// discarding a real user turn is not").
    fn hold_speech(&mut self, text: String, why: &str) {
        let at = self.utterance_start().unwrap_or_else(Instant::now);
        tracing::info!(call_id = %self.id, event = "agent.speech.held", why, text = %text, generation = self.generation, "caller speech held until the reply ends");
        self.log.held_speech += 1;
        self.held.push(Held { text, generation: self.generation, at });
    }

    pub(super) fn drop_held(&mut self, why: &str) {
        for h in self.held.drain(..) {
            tracing::info!(call_id = %self.id, event = "agent.speech.dropped", why, text = %h.text, "held caller speech dropped");
        }
    }

    /// Once reply `generation` has fully played: what the caller said during
    /// its last sentence (from `ack_end_margin` before it began) answers what
    /// the agent was finishing and becomes their turn now; earlier is dropped.
    pub(super) fn settle_held(&mut self, generation: u64) -> bool {
        let held = std::mem::take(&mut self.held);
        let from = self.playing_since.checked_sub(self.cfg.ack_end_margin).unwrap_or(self.playing_since);
        let mut answer = vec![];
        let mut at: Option<Instant> = None;
        for h in held {
            let drop_why = if h.generation != generation {
                Some("said over an earlier reply")
            } else if h.at < from {
                Some("said before the reply's last sentence")
            } else {
                None
            };
            match drop_why {
                Some(why) => {
                    tracing::info!(call_id = %self.id, event = "agent.speech.dropped", why, text = %h.text, "held caller speech dropped")
                }
                None => {
                    at.get_or_insert(h.at);
                    answer.push(h.text);
                }
            }
        }
        if answer.is_empty() {
            return false;
        }
        let text = answer.join(" ");
        self.log.held_delivered += 1;
        tracing::info!(call_id = %self.id, event = "agent.speech.delivered", text = %text, "held caller speech delivered as their turn");
        self.accept_user_turn(text, at, None);
        true
    }

    // --------------------------------------------------------------- idle ---

    /// E3: whether `text`, said once the agent has been audible for `CANNOT_HEAR_AFTER`, shows a caller who can't hear
    /// it: "hello" three times in a row (`HELLOS_CANNOT_HEAR`; any other answer starts the count over) or a complaint
    /// ("आवाज़ नहीं आ रही"). Then the call ends at once, whatever the agent was doing: nothing more it says is heard.
    /// Dograh sees `caller_cannot_hear`; the dialer retries the contact as unanswered.
    fn caller_cannot_hear(&mut self, text: &str) -> bool {
        if self.ending || self.audible_total < CANNOT_HEAR_AFTER {
            return false;
        }
        let why = if hearing::cannot_hear(text) {
            "complaint"
        } else if let Some(n) = hearing::hellos(text) {
            self.hellos += n;
            if self.hellos < HELLOS_CANNOT_HEAR {
                return false;
            }
            "hellos"
        } else {
            if !junk_transcript(text) {
                self.hellos = 0;
            }
            return false;
        };
        tracing::info!(call_id = %self.id, event = "caller.cannot_hear", why, text = %text, agent_audible_ms = self.audible_total * 20,
            "the caller can't hear the agent; ending the call");
        self.log.ending(calllog::CALLER_CANNOT_HEAR);
        self.end_call(calllog::CALLER_CANNOT_HEAR);
        self.hangup();
        true
    }

    /// AMD: the detector's stages on a final transcript (before the talker gate, which could drop a machine's voice as
    /// background). True when its verdict ended the call. The transcript otherwise goes on as today: the agent never
    /// waits for the detector.
    fn amd_final(&mut self, text: &str) -> bool {
        let Some(d) = self.amd.as_mut() else { return false };
        if self.ending {
            return false;
        }
        let step = d.on_final(text, Instant::now());
        self.amd_step(step, text, None)
    }

    /// Acts on what the detector decided: logs a verdict, ends the call on an acting machine, or asks the classifier.
    pub(super) fn amd_step(&mut self, step: crate::amd::Step, text: &str, llm: Option<(u64, &str)>) -> bool {
        use crate::amd::{Kind, Step};
        match step {
            Step::Nothing => false,
            Step::Ask => {
                self.amd_ask();
                false
            }
            Step::Decided(kind, v) => {
                let mode = self.amd.as_ref().map_or("", |d| if d.cfg.mode == crate::amd::AmdMode::On { "on" } else { "shadow" });
                tracing::info!(call_id = %self.id, event = "amd.verdict", stage = v.stage, kind = v.kind, text = %text, after_ms = v.after_ms,
                    mode, acted = v.acted, llm_ms = llm.map(|l| l.0), llm_answer = llm.map(|l| l.1), "who answered");
                crate::metrics::amd_verdict(v.stage, v.kind, v.acted);
                if !v.acted || self.ending {
                    return false;
                }
                let reason = if kind == Kind::Voicemail { calllog::VOICEMAIL } else { calllog::CARRIER_ANNOUNCEMENT };
                self.log.ending(reason);
                self.end_call(reason);
                self.hangup();
                true
            }
        }
    }

    /// Asks the classifier in the background with the call's own LLM, under its deadline; the answer comes back as
    /// `Event::Amd`. Its tokens count as the call's.
    fn amd_ask(&mut self) {
        let Some((messages, timeout)) = self.amd.as_ref().and_then(|d| d.request()) else { return };
        let (tx, llm, cancel) = (self.ev_tx.clone(), self.cfg.llm.clone(), self.cancel.child_token());
        tokio::spawn(async move {
            let started = Instant::now();
            let mut reply = String::new();
            let res = tokio::time::timeout(timeout, llm.stream(&cancel, &messages, &[], &mut |t| reply.push_str(t))).await;
            let (kind, answer, result) = match res {
                Ok(Ok(out)) => {
                    if let Some(u) = out.usage {
                        let _ = tx.send(Event::LlmUsage(u));
                    }
                    (crate::amd::parse_answer(&reply), reply.chars().take(80).collect(), "ok")
                }
                Ok(Err(_)) => (crate::amd::Kind::Uncertain, "error".into(), "error"),
                Err(_) => (crate::amd::Kind::Uncertain, "timeout".into(), "timeout"),
            };
            crate::metrics::amd_llm(result);
            let _ = tx.send(Event::Amd { kind, llm_answer: answer, llm_ms: started.elapsed().as_millis() as u64 });
        });
    }

    /// Once per tick: the detector's timing features, from the VAD's last speech.
    pub(super) fn amd_tick(&mut self) {
        if let Some(d) = self.amd.as_mut() {
            d.tick(Instant::now(), self.cfg.vad.last_speech_at());
        }
    }

    // ------------------------------------------------------------- ending ---

    /// `stt_speech_after_pause` in ms; absent from the log line when the STT never heard speech.
    pub(super) fn stt_speech_ms(&self) -> Option<u64> {
        self.stt_speech_after_pause.map(|d| d.as_millis() as u64)
    }
}

/// A transcript with no digit and fewer than two letters/vowel signs: a lone
/// letter like "ह" or punctuation only. Deliberately narrow: real one-word
/// answers like "जी", "ना", "हाँ" (letter + vowel sign) or "5" still count.
pub fn junk_transcript(text: &str) -> bool {
    let mut n = 0;
    for c in text.chars() {
        if is_digit(c) {
            return false;
        }
        if is_letter(c) || is_mark(c) {
            n += 1;
        }
    }
    n < 2
}
