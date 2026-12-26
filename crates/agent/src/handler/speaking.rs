//! The agent's voice: TTS audio into the reply queue, a frame out per tick, hold music, the end of a reply.

use super::*;

impl Agent {
    /// A frame of ours left for the caller.
    pub(super) fn sent(&mut self, pcm: &Frame) {
        if crate::media::rms(pcm) >= AUDIBLE_RMS {
            self.turn_audible += 1;
            self.audible_total += 1;
        }
    }

    pub(super) fn process_hold_frame(&mut self) -> Option<Frame> {
        if let Some(f) = self.out_q.pop_front() {
            self.playing_req = f.req;
            self.hold.as_mut()?.saw_message = true;
            return Some(f.pcm);
        }
        let h = self.hold.as_mut()?;
        if h.wait_for_message && !h.saw_message && h.waited < HOLD_MESSAGE_WAIT_TICKS {
            h.waited += 1;
            return None;
        }
        h.next()
    }

    pub(super) fn process_speaking_frame(&mut self, pcm: &Frame) -> Option<Frame> {
        // Paused on a possible interruption: play nothing, leave the queued
        // reply where it is. The STT is still being fed; the VAD keeps timing.
        if self.paused {
            self.cfg.vad.detect(pcm);
            return None;
        }

        // Runs on every Speaking frame, cuts enabled or not (observe-only mode).
        let detected = self.cfg.vad.detect(pcm);
        let now = Instant::now();
        if !detected {
            self.speech_run_start = None;
            self.talker_blocked_run = false;
        } else if self.speech_run_start.is_none() {
            self.speech_run_start = Some(now);
        }

        let run = self.speech_run_start.map(|s| now - s).unwrap_or_default();
        let would_pause =
            detected && run >= self.cfg.barge_in_min_speech && now - self.speaking_since >= self.cfg.barge_in_guard && self.interruptible();
        // The talker gate's level for this speech run: its last 400 ms (from just before the VAD's votes began), so a
        // caller who starts talking over a blocked TV is heard as soon as their voice dominates.
        let talker_level = if would_pause && self.cfg.talker_gate.is_some() {
            let run_from = self.speech_run_start.map(|s| s.checked_sub(PAUSE_LEAD).unwrap_or(s)).unwrap_or(now);
            self.talker.level(run_from.max(now.checked_sub(PAUSE_SPAN).unwrap_or(now)), now)
        } else {
            None
        };
        if would_pause && self.talker_blocks_pause(talker_level) {
            // Background (TV, people nearby): no pause, the reply plays on.
        } else if would_pause {
            let talker = self.talker_verdict("pause", talker_level);
            // Pause, don't cut: whether this is the caller or noise isn't known yet.
            self.paused = true;
            self.log.pauses += 1;
            metrics::AGENT_INTERRUPTION_PAUSES.fetch_add(1, Relaxed);
            self.paused_at = now;
            self.stt_speech_after_pause = self.caller_speaking.then_some(Duration::ZERO);
            self.pause_levels = self.cfg.vad.levels();
            self.cfg.vad.reset();
            self.speech_run_start = None;
            self.silence_until = Some(now + self.cfg.post_cut_silence);
            self.empty_ticks = 0;
            let (speech_db, background_db) = self.pause_dbs();
            tracing::info!(call_id = %self.id, event = "agent.barge_in.detected", speech_db, background_db,
                talker_level_db = talker_level, talker_ref_db = self.talker.reference(), talker_gate = talker.map(|v| v.label()),
                "agent barge-in detected; pausing the reply");
            self.schedule_resume_check(FALSE_INTERRUPTION);
            return None;
        }

        // After a false interruption: replay the interrupted sentence from its start.
        if self.replay_pending {
            self.replay_pending = false;
            self.replay_idx = 0;
            self.replaying = !self.sent_frames.is_empty();
        }
        if self.replaying {
            if let Some(f) = self.sent_frames.get(self.replay_idx) {
                self.replay_idx += 1;
                self.empty_ticks = 0;
                return Some(*f);
            }
            self.replaying = false;
        }

        if let Some(f) = self.out_q.pop_front() {
            self.empty_ticks = 0;
            if f.generation != self.sent_gen || f.req != self.sent_req {
                (self.sent_gen, self.sent_req) = (f.generation, f.req);
                self.sent_frames.clear(); // a new sentence starts playing
                self.playing_since = now;
            }
            self.playing_req = f.req;
            self.sent_frames.push(f.pcm);
            return Some(f.pcm);
        }

        // Nothing queued. If TTS finished delivering this generation too, the
        // reply is fully played: end the turn.
        if self.tts_delivery_done {
            self.tts_delivery_done = false;
            self.empty_ticks = 0;
            self.finish_turn();
            return None;
        }

        if self.tool_running.load(Relaxed) {
            self.empty_ticks = 0; // waiting on a tool, not a dead TTS connection
            return None;
        }

        // Dead-call safeguard: TTS went silent mid-turn without delivery-done.
        self.empty_ticks += 1;
        if self.empty_ticks >= SPEAKING_DRAIN_TIMEOUT_TICKS {
            self.empty_ticks = 0;
            self.agent_error("tts_drain_timeout");
            tracing::warn!(call_id = %self.id, "speaking with empty outbound queue and no tts delivery-done for 10s; forcing turn end (tts connection likely dead)");
            self.state = State::Listening;
            self.tts_buf.clear();
            self.agent_quiet_since = now;
            self.record_reply(true);
            if self.ending {
                self.hangup();
            }
        }
        None
    }

    // ------------------------------------------------------------- events ---

    pub(super) fn on_tts_audio(&mut self, pcm: &[u8], generation: u64, req: u64, text: String, clip: bool) {
        if generation != self.generation {
            return; // stale audio from an interrupted turn
        }
        if !text.is_empty() && self.turn_chunks.last().is_none_or(|c| c.req != req) {
            self.turn_chunks.push(SpokenChunk { req, text });
        }
        if self.ttfa_logged_gen != generation {
            self.ttfa_logged_gen = generation;
            let ttfa = self.turn_started.elapsed();
            self.turn_ttfa = Some(ttfa);
            self.turn_ttfa_clip = clip;
            tracing::debug!(call_id = %self.id, event = "tts.first_audio", generation, latency_ms = ttfa.as_millis() as u64, "tts first audio");
            if let Some(t) = self.turn_speech_end.take() {
                // The caller's wait, from the STT's end-of-speech to the reply's first audio.
                self.log.reply_latency(t.elapsed());
            }
            if let Some(v) = self.turn_vad_end.take() {
                let wait = v.elapsed();
                self.log.caller_wait(wait);
                let ms = |a: Instant, b: Instant| b.saturating_duration_since(a).as_millis() as u64;
                let flush = self.turn_flush.take();
                tracing::info!(call_id = %self.id, event = "turn.timing", generation, caller_wait_ms = wait.as_millis() as u64,
                    vad_end_to_flush_ms = flush.map(|f| ms(v, f)), flush_to_transcript_ms = flush.map(|f| ms(f, self.turn_started)),
                    transcript_to_audio_ms = ttfa.as_millis() as u64, tts_cold = self.turn_tts_cold, "turn timing");
            }
            // Start draining to the caller only once real audio has arrived,
            // not when text is merely sent: flipping earlier left a silence gap
            // as long as Sarvam's synthesis + network round trip.
            if self.state == State::Thinking {
                self.state = State::Speaking;
                self.speaking_since = Instant::now();
            } else {
                tracing::warn!(call_id = %self.id, generation, state = ?self.state, "tts audio arrived but state was not Thinking; Speaking transition skipped");
            }
        }
        let mut buf = std::mem::take(&mut self.tts_buf);
        split_frames(&mut buf, pcm, |f| {
            if self.out_q.len() >= OUTBOUND_BUFFER_FRAMES {
                self.agent_error("tts_outbound_full");
                if self.drop_warned_gen != generation {
                    self.drop_warned_gen = generation;
                    tracing::warn!(call_id = %self.id, generation, "tts outbound buffer full, dropping frames");
                }
                return;
            }
            self.out_q.push_back(OutFrame { pcm: f, generation, req });
        });
        self.tts_buf = buf;
    }

    /// Sarvam has finished *sending* this generation's audio -- not the caller
    /// finished *hearing* it. It delivers far faster than real time, so ending
    /// the turn here would cut most replies off early; while Speaking this only
    /// records delivery, and the tick that drains the queue ends the turn.
    pub(super) fn on_tts_done(&mut self, generation: u64) {
        if generation != self.generation {
            return;
        }
        tracing::debug!(call_id = %self.id, event = "tts.delivered", generation, "tts delivery complete");
        match self.state {
            // No audio was ever sent (e.g. the LLM produced no output): nothing to drain.
            State::Thinking => self.finish_turn(),
            State::Speaking => self.tts_delivery_done = true,
            _ => {} // Transcribing: a barge-in already cut this turn
        }
    }

    /// TTS connection `conn` is gone. If it's still the call's TTS, forget it so
    /// the next turn opens a fresh one, and end the turn instead of waiting for
    /// audio that can't come: what already arrived still plays out first.
    pub(super) fn on_tts_closed(&mut self, conn: u64) {
        if self.tts.as_ref().is_none_or(|t| t.conn != conn) {
            return;
        }
        self.tts = None;
        match self.state {
            State::Thinking => {
                tracing::warn!(call_id = %self.id, event = "tts.lost", generation = self.generation, "tts connection lost before the reply's audio; ending the turn");
                self.agent_error("tts_closed");
                self.cancel_turn();
                self.finish_turn();
            }
            State::Speaking => {
                tracing::warn!(call_id = %self.id, event = "tts.lost", generation = self.generation, "tts connection lost mid-reply; playing what arrived, then ending the turn");
                self.agent_error("tts_closed");
                self.cancel_turn();
                self.tts_delivery_done = true; // no more audio is coming for this generation
            }
            _ => {}
        }
    }

    /// Ends the turn: back to Listening, record the reply, then hang up,
    /// deliver a held answer, or start the caller-silence clock.
    pub(super) fn finish_turn(&mut self) {
        if matches!(self.state, State::Speaking | State::Thinking) {
            self.state = State::Listening;
        }
        tracing::debug!(call_id = %self.id, event = "agent.turn.completed", generation = self.generation,
            total_latency_ms = self.turn_started.elapsed().as_millis() as u64, "turn complete");
        self.agent_quiet_since = Instant::now();
        if self.turn_tts_chars > 0 && self.turn_audible == 0 {
            // E1: text went to the TTS, the reply ran to its end, and not one audible frame left: whatever the line does,
            // the caller heard nothing of this reply, and the fault is on our side (a TTS that returned nothing or
            // silence, audio lost on its way out).
            tracing::error!(call_id = %self.id, event = "agent.audio_missing", generation = self.generation,
                tts_chars = self.turn_tts_chars, "the reply ended without one audible frame sent to the caller");
            self.agent_error("audio_missing");
        }
        self.record_reply(false);
        self.tts_buf.clear();

        if self.hangup_after_turn || self.ending {
            self.drop_held("the call is ending");
            self.hangup_after_turn = false;
            return self.hangup();
        }
        if self.settle_held(self.generation) {
            return; // the caller's held answer is the next turn: no silence clock
        }
        // The agent has finished speaking: now the caller-silence clock runs.
        self.idle_armed = true;
        self.start_idle_timer();
        self.arm_dead_air();
        // The TTS connection stays open for the next turn (billed once per call).
    }

    /// Appends the reply to history as the agent's own turn. Played in full
    /// (`cut` false): every sentence. Cut short (barge-in, dead TTS): only up to
    /// the sentence playing at the cut -- what the caller actually started
    /// hearing -- so the LLM's memory matches the conversation they had. No
    /// "(interrupted)" marker: the LLM imitates markers and anything it writes
    /// gets spoken.
    pub(super) fn record_reply(&mut self, cut: bool) {
        let played = self.playing_req;
        let mut text = String::new();
        let mut last = '\0';
        for c in &self.turn_chunks {
            if cut && (played == 0 || c.req > played) {
                break;
            }
            // LLM chunks carry their own spacing and pieces spoken on their own
            // are sent with a trailing space; the one gap is between two LLM
            // rounds ("नमस्ते।Thank you"): add a space after a sentence end or
            // comma only, as a chunk can end mid-word.
            if (matches!(last, '.' | '!' | '?' | '\n' | '।' | '॥' | ',')) && c.text.chars().next().is_some_and(|f| !f.is_whitespace()) {
                text.push(' ');
            }
            text.push_str(&c.text);
            last = c.text.chars().last().unwrap_or(last);
        }
        self.turn_chunks.clear();

        // Tool calls and results go in first, even when cut: they really ran.
        self.history.append(&mut self.turn_tool_msgs);

        let text = text.trim().to_string();
        if text.is_empty() {
            return;
        }
        self.history.push(Message::new("assistant", text.clone()));
        if let Some(d) = self.turn_ttft {
            self.log.ttfb("llm", d);
            crate::metrics::llm_ttft(&self.cfg.llm.provider, &self.cfg.llm.model, d);
        }
        if let Some(d) = self.turn_ttfa {
            crate::metrics::reply_first_audio(if self.turn_ttfa_clip { "recording" } else { "tts" }, d);
            // Dograh records a TTS time only when its TTS spoke: a recording's start is not one.
            if !self.turn_ttfa_clip {
                self.log.ttfb("tts", d);
            }
        }
        // The LLM's own history keeps "● <id>" (it needs the format it's asked to
        // follow); the call's log and transcript get only what was said.
        let (spoken, recordings) = strip_recording_refs(&text);
        if !spoken.is_empty() {
            self.log.agent_said(&spoken, Some(self.turn_started));
        }
        tracing::info!(call_id = %self.id, event = "turn.agent", turn = self.turn, node = %self.node().name,
            generation = self.generation, cut, text = %spoken, recordings = ?recordings, audible_ms = self.turn_audible * 20,
            llm_ttft_ms = self.turn_ttft.map(|d| d.as_millis() as u64),
            tts_ttfa_ms = self.turn_ttfa.map(|d| d.as_millis() as u64), "agent turn");
    }

    // ----------------------------------------------------------- barge-in ---
}
