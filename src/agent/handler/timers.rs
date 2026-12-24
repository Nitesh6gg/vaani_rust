//! The caller-silence (idle) prompts and the dead-air hangup.

use super::*;

impl Agent {
    pub(super) fn start_idle_timer(&mut self) {
        self.stop_idle_timer();
        if self.cfg.idle_timeout.is_zero() || self.ending {
            return;
        }
        let (tx, d, seq, c) = (self.ev_tx.clone(), self.cfg.idle_timeout, self.idle_seq, self.cancel.clone());
        let h = tokio::spawn(async move {
            tokio::select! { _ = c.cancelled() => {}, _ = tokio::time::sleep(d) => { let _ = tx.send(Event::Idle(seq)); } }
        });
        self.idle_task = Some(h.abort_handle());
    }

    pub(super) fn stop_idle_timer(&mut self) {
        if let Some(h) = self.idle_task.take() {
            h.abort();
        }
        self.idle_seq += 1; // a timer that already fired is now stale
    }

    /// The caller said nothing for `idle_timeout` since the agent last spoke.
    /// First time the LLM checks they're still there; the second time in a row
    /// it says goodbye and the call ends after that.
    pub(super) fn on_idle(&mut self, seq: u64) {
        if seq != self.idle_seq || self.ending || self.state != State::Listening {
            return;
        }
        if self.dead_air_armed && !self.caller_heard {
            // Not one sound from the caller yet: the dead-air rule ends this call without an LLM turn. Asked again
            // later, in case the line comes alive and the caller then stays silent.
            return self.start_idle_timer();
        }
        self.idle_task = None;
        self.idle_count += 1;
        let mut prompt = IDLE_FIRST;
        if self.idle_count >= 2 {
            prompt = IDLE_FINAL;
            self.ending = true;
            self.log.ending(calllog::CALLER_SILENT);
            self.closing = true;
        }
        tracing::info!(call_id = %self.id, event = "caller.silent", times = self.idle_count, ending_call = self.ending, "caller silent");
        self.history.push(Message::new("user", prompt));
        self.start_turn();
    }

    /// Starts the dead-air clock once, when the agent's first reply has ended and nothing has been heard yet.
    pub(super) fn arm_dead_air(&mut self) {
        if self.dead_air_armed || self.caller_heard || self.cfg.no_caller_audio.is_zero() {
            return;
        }
        self.dead_air_armed = true;
        self.post_after(self.cfg.no_caller_audio, Event::NoCallerAudio);
    }

    /// Not one audible frame from the caller since the answer, `no_caller_audio` after the agent's first reply: the
    /// caller's audio never reaches us (one-way audio) or nobody is there. No "are you there?" turns: nobody would hear
    /// the answer to them. Dograh sees `no_caller_audio`; the dialer retries the contact as unanswered.
    pub(super) fn on_no_caller_audio(&mut self) {
        if self.caller_heard || self.ending {
            return;
        }
        tracing::info!(call_id = %self.id, event = "caller.no_audio", after_ms = self.cfg.no_caller_audio.as_millis() as u64,
            "no audio from the caller since the answer: dead air, ending the call");
        self.log.ending(calllog::NO_CALLER_AUDIO);
        self.end_call(calllog::NO_CALLER_AUDIO);
    }
}
