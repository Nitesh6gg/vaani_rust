//! One agent turn: starting it, the LLM stream, tools and transfer, and speaking its sentences.

use super::*;

impl Agent {
    fn turn_ctx(&mut self, greeting: Option<Greeting>) -> TurnCtx {
        self.generation += 1;
        (self.turn_tts_chars, self.turn_audible) = (0, 0);
        self.turn_started = Instant::now();
        self.start_turn_chunks();
        let cancel = self.cancel.child_token();
        self.turn_cancel = Some(cancel.clone());
        self.turn_tts_cold = self.tts.is_none();
        if self.tts.is_none() {
            self.next_conn += 1;
        }
        TurnCtx {
            wf: self.cfg.workflow.clone(),
            node: self.node,
            history: self.history.clone(),
            llm: self.cfg.llm.clone(),
            tts_cfg: self.cfg.tts.clone(),
            tts: self.tts.as_ref().map(|t| t.client.clone()),
            conn: self.next_conn,
            generation: self.generation,
            cancel,
            call_cancel: self.cancel.clone(),
            ev: self.ev_tx.clone(),
            call_id: self.id.clone(),
            failures: self.llm_failures.clone(),
            tool_running: self.tool_running.clone(),
            transferred: self.transferred.clone(),
            fallback: FailurePolicy { max_failed: self.cfg.llm_max_failed_turns, text: self.cfg.llm_fallback_text.clone() },
            started: self.turn_started,
            greeting,
            transfer: self.cfg.transfer.clone(),
        }
    }

    /// Speaks the start node's fixed greeting before the caller says anything,
    /// bypassing the LLM. It reaches history like any reply (via `record_reply`,
    /// once it has played) so the LLM doesn't greet again.
    pub(super) fn start_greeting(&mut self, g: Greeting) {
        self.state = State::Thinking;
        tracing::debug!(call_id = %self.id, event = "agent.greeting", text = %g.text(), "agent greeting");
        let ctx = self.turn_ctx(Some(g));
        tokio::spawn(turn_task(ctx));
    }

    /// One LLM turn over the current history: after the caller spoke, at call
    /// start when the LLM opens, or when the caller has gone silent.
    pub(super) fn start_turn(&mut self) {
        self.log.agent_replies += 1;
        metrics::AGENT_TURNS.fetch_add(1, Relaxed);
        self.stop_idle_timer();
        self.state = State::Thinking;
        let ctx = self.turn_ctx(None);
        tokio::spawn(turn_task(ctx));
    }

    fn start_turn_chunks(&mut self) {
        self.turn_chunks.clear();
        self.turn_tool_msgs.clear();
        self.hangup_after_turn = false;
        self.turn_ttfa = None;
        self.turn_ttft = None;
        self.playing_req = 0;
    }

    pub(super) fn cancel_turn(&mut self) {
        if let Some(c) = self.turn_cancel.take() {
            c.cancel();
        }
    }

    pub(super) fn on_llm_done(&mut self, e: LlmDone) {
        if e.failed {
            self.agent_error("llm");
        }
        if e.generation != self.generation {
            return; // a barge-in already moved on; that turn's tools don't matter now
        }
        self.turn_tool_msgs = e.tool_msgs;
        self.hangup_after_turn = e.end_call;
        self.turn_ttft = e.ttft;
        // Listening follows via on_tts_done once the TTS yields this
        // generation: end_generation fires it at once if nothing was said.
    }

    // ---------------------------------------------------------------- TTS ---
}

impl TurnCtx {
    pub(super) fn speak(&self, tts: &TtsClient, text: &str) {
        if self.cancel.is_cancelled() {
            return; // turn already cancelled
        }
        match tts.speak(text, self.generation) {
            // Dograh bills TTS per character.
            Ok(()) => {
                let _ = self.ev.send(Event::TtsChars(text.chars().count() as u64));
            }
            Err(e) if !self.cancel.is_cancelled() => {
                tracing::warn!(call_id = %self.call_id, event = "tts.error", generation = self.generation, error = %e, "tts speak failed");
            }
            Err(_) => {}
        }
    }

    /// Queues `clip` in place of synthesized speech, after whatever this turn
    /// already sent to TTS; `text` is what the turn records for it (history, call
    /// log). Unlike `speak` it costs no TTS characters.
    pub(super) fn play_clip(&self, tts: &TtsClient, clip: &Clip, text: &str) {
        if self.cancel.is_cancelled() {
            return;
        }
        match tts.play(clip.pcm.clone(), text, self.generation) {
            Ok(()) => {
                tracing::debug!(call_id = %self.call_id, event = "tts.clip", generation = self.generation, recording_id = %clip.id, audio_ms = clip.pcm.len() / 32, "recorded clip queued")
            }
            Err(e) if !self.cancel.is_cancelled() => {
                tracing::warn!(call_id = %self.call_id, event = "tts.error", generation = self.generation, recording_id = %clip.id, error = %e, "recorded clip failed")
            }
            Err(_) => {}
        }
    }

    /// Plays the recording the LLM asked for with "● <id>": what the turn records
    /// is the marker, id and transcript, so the LLM's history shows the reply
    /// format it's asked to keep, as Dograh's context does. Reports whether the
    /// recording exists; if not, nothing was played and the caller falls back to
    /// speaking the text the LLM wrote (`ClipRouter::speak_rest`).
    pub(super) fn play_recording(&self, tts: &TtsClient, clips: &std::collections::HashMap<String, Arc<Clip>>, id: &str) -> bool {
        let Some(clip) = clips.get(id) else {
            crate::metrics::RECORDING_MISSING.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(call_id = %self.call_id, generation = self.generation, event = "tts.clip_missing", recording_id = %id,
                "llm asked for a recording that isn't available; speaking the text it wrote instead");
            return false;
        };
        self.play_clip(tts, clip, &format!("{RECORDING_MARKER} {} {} ", clip.id, clip.transcript));
        true
    }
}

/// Tries to open the TTS this many times before the turn gives up, `TTS_OPEN_RETRY_AFTER` apart: a provider's
/// brief refusal (a busy moment, a dropped handshake) shouldn't leave the caller in silence for a whole turn.
const TTS_OPEN_ATTEMPTS: u32 = 2;

#[cfg(not(test))]
const TTS_OPEN_RETRY_AFTER: Duration = Duration::from_millis(300);

#[cfg(test)]
const TTS_OPEN_RETRY_AFTER: Duration = Duration::from_millis(50);

/// Opens the TTS, retrying a failure (`TTS_OPEN_ATTEMPTS`). `None` when `cancel` fired first (the turn is
/// over); otherwise the last attempt's result. Each failed attempt but the last is logged as `tts.open_retry`.
pub(super) async fn open_tts(
    call_id: &str,
    cfg: &TtsConfig,
    call_cancel: &CancellationToken,
    cancel: &CancellationToken,
) -> Option<anyhow::Result<(TtsClient, UnboundedReceiver<TtsEvent>)>> {
    let mut attempt = 1;
    loop {
        let r = tokio::select! {
            _ = cancel.cancelled() => return None,
            r = TtsClient::connect(call_id, cfg.clone(), call_cancel) => r,
        };
        match r {
            Err(e) if attempt < TTS_OPEN_ATTEMPTS => {
                tracing::warn!(call_id, event = "tts.open_retry", attempt, error = %format!("{e:#}"), "tts open failed; retrying");
                attempt += 1;
                tokio::select! {
                    _ = cancel.cancelled() => return None,
                    _ = tokio::time::sleep(TTS_OPEN_RETRY_AFTER) => {}
                }
            }
            r => return Some(r),
        }
    }
}

/// Opens the TTS (lazily, once per call -- it's billed on open), then speaks
/// the greeting or runs the LLM turn. Runs off the agent task so a slow
/// handshake never stalls the 20ms tick.
async fn turn_task(c: TurnCtx) {
    let tts = match c.tts.clone() {
        Some(t) => t,
        None => {
            let Some(res) = open_tts(&c.call_id, &c.tts_cfg, &c.call_cancel, &c.cancel).await else { return };
            match res {
                Ok((client, mut rx)) => {
                    let client = Arc::new(client);
                    let _ = c.ev.send(Event::TtsOpened { conn: c.conn, client: client.clone() });
                    let (ev, conn) = (c.ev.clone(), c.conn);
                    tokio::spawn(async move {
                        while let Some(e) = rx.recv().await {
                            if ev.send(Event::Tts { conn, ev: e }).is_err() {
                                break;
                            }
                        }
                    });
                    client
                }
                Err(e) => {
                    tracing::error!(call_id = %c.call_id, event = "tts.error", error = %format!("{e:#}"), "tts open failed");
                    let _ = c.ev.send(Event::TtsOpenFailed { generation: c.generation });
                    return;
                }
            }
        }
    };

    match &c.greeting {
        Some(Greeting::Clip(clip)) => {
            // A recorded greeting goes into history as its transcript, as Dograh's does.
            c.play_clip(&tts, clip, &clip.transcript);
            tts.end_generation(c.generation);
            return;
        }
        Some(Greeting::Text(g)) => {
            let mut chunker = SentenceChunker::default();
            for chunk in chunker.feed(g) {
                c.speak(&tts, &chunk);
            }
            let rest = chunker.flush();
            if !rest.is_empty() {
                c.speak(&tts, &rest);
            }
            tts.end_generation(c.generation);
            return;
        }
        None => {}
    }
    run_llm_turn(&c, &tts).await;
}

/// Streams the LLM's reply for one turn, speaking it sentence by sentence as it
/// arrives. When the model calls tools, any text it wrote first ("ek second,
/// main check kar raha hoon") is spoken at once, the tools run, their results go
/// back to the model, and it streams again -- up to `MAX_TOOL_ROUNDS`. An
/// end_call tool stops the loop; the call hangs up once the reply has played.
async fn run_llm_turn(c: &TurnCtx, tts: &Arc<TtsClient>) {
    let wf = &c.wf;
    let mut node = c.node;
    let mut history = c.history.clone();
    let (mut tool_msgs, mut end_call, mut spoke, mut transferred) = (vec![], false, false, false);
    let mut err: Option<LlmError> = None;
    let mut ttft: Option<Duration> = None;
    let mut chunker = SentenceChunker::default();

    for round in 0..MAX_TOOL_ROUNDS {
        let n = &wf.nodes[node];
        let tools = n.tool_defs();
        let mut msgs = request_messages(n, &history);
        if tools.is_empty() {
            msgs = plain_history(&msgs);
        }
        let mut said = String::new();
        // A node with recordings answers "● <id>" (play it) or "▸ <text>". The
        // clips are the round's node's, even if a tool call moves `node` below.
        let round_clips = n.clips.clone();
        let mut router = round_clips.as_ref().map(|_| ClipRouter::default());
        let res = c
            .llm
            .stream(&c.cancel, &msgs, &tools, &mut |tok| {
                ttft.get_or_insert_with(|| c.started.elapsed());
                said.push_str(tok);
                let speak = match (router.as_mut(), round_clips.as_ref()) {
                    (Some(r), Some(clips)) => {
                        let (mut speak, id) = r.feed(tok);
                        if let Some(id) = id
                            && !c.play_recording(tts, clips, &id)
                        {
                            speak += &r.speak_rest();
                        }
                        speak
                    }
                    _ => tok.to_string(),
                };
                for chunk in chunker.feed(&speak) {
                    c.speak(tts, &chunk);
                }
            })
            .await;
        spoke |= !said.is_empty();

        if c.cancel.is_cancelled() {
            // Cancelled by barge-in or teardown; a barge-in already cancelled
            // this TTS, so no further speak for the generation is possible.
            tracing::debug!(call_id = %c.call_id, event = "llm.cancelled", generation = c.generation, "llm turn cancelled");
            return;
        }
        let calls = match res {
            Ok(out) => {
                if let Some(u) = out.usage {
                    let _ = c.ev.send(Event::LlmUsage(u));
                }
                out.calls
            }
            Err(e) => {
                err = Some(e);
                break;
            }
        };
        if let (Some(r), Some(clips)) = (router.as_mut(), round_clips.as_ref()) {
            let (speak, id) = r.flush();
            if let Some(id) = id {
                c.play_recording(tts, clips, &id);
            }
            for chunk in chunker.feed(&speak) {
                c.speak(tts, &chunk);
            }
        }
        // Speak the tail now, before any tool runs, so the caller isn't left in silence.
        let rest = chunker.flush();
        if !rest.is_empty() {
            c.speak(tts, &rest);
        }
        if calls.is_empty() {
            break;
        }
        if round == MAX_TOOL_ROUNDS - 1 {
            tracing::warn!(call_id = %c.call_id, event = "llm.tool_round_limit", rounds = MAX_TOOL_ROUNDS, "llm tool round limit reached; ending turn");
            break;
        }

        // Within this turn the model sees what it said alongside its calls. The
        // copy kept for long-term history drops that text: record_reply stores
        // everything actually spoken as one message.
        let mut am = Message::new("assistant", said);
        am.tool_calls = calls.clone();
        history.push(am);
        let mut tm = Message::new("assistant", "");
        tm.tool_calls = calls.clone();
        tool_msgs.push(tm);

        for call in &calls {
            let _ = c.ev.send(Event::Function { name: call.function.name.clone(), call_id: call.id.clone(), result: None });
            let (result, action) = if let Some(e) = wf.nodes[node].edge(&call.function.name) {
                // Dograh extracts the node's variables as the conversation leaves it.
                if wf.nodes[node].extraction.is_some() {
                    let _ = c.ev.send(Event::StartExtraction { node, history: history.clone() });
                }
                let r = take_edge(c, tts, node, e);
                node = e.to;
                (r, Action::None)
            } else {
                run_tool(c, tts, node, call).await
            };
            let _ = c.ev.send(Event::Function { name: call.function.name.clone(), call_id: call.id.clone(), result: Some(result.clone()) });
            let mut m = Message::new("tool", result);
            m.tool_call_id = call.id.clone();
            history.push(m.clone());
            tool_msgs.push(m);
            end_call |= action == Action::EndCall;
            transferred |= action == Action::Transferred;
        }

        if c.cancel.is_cancelled() {
            // end_call already ran (the call is recorded as ending and the
            // caller muted): the call must still end, not carry on half-closed
            // because an interruption cut this turn.
            if end_call && !c.call_cancel.is_cancelled() {
                let _ = c.ev.send(Event::EndCallTool);
            }
            return;
        }
        // Neither needs another LLM round: end_call's goodbye has been said, and
        // after a transfer the caller is talking to a person.
        if end_call || transferred {
            break;
        }
    }

    // A failed turn with nothing said would leave the caller in silence: say a
    // fixed line (not through the failing LLM), and after enough in a row, say
    // goodbye and hang up.
    if err.is_some() && !spoke {
        let n = c.failures.fetch_add(1, Relaxed) + 1;
        let (text, hangup) = c.fallback.line(n);
        c.speak(tts, &format!("{text} "));
        metrics::llm_fallback(if hangup { "hangup" } else { "apology" });
        tracing::warn!(call_id = %c.call_id, event = "llm.fallback", consecutive_failures = n, "llm failed; spoke fallback");
        if hangup {
            let _ = c.ev.send(Event::Closing { generation: c.generation, reason: calllog::LLM_DOWN });
        }
        end_call |= hangup;
    } else if err.is_none() {
        c.failures.store(0, Relaxed);
    }

    // At an end node the reply just generated is the closing line.
    end_call |= wf.nodes[node].end;

    match &err {
        None => tracing::debug!(call_id = %c.call_id, event = "llm.done", generation = c.generation,
            duration_ms = c.started.elapsed().as_millis() as u64, "llm turn complete"),
        Some(e) => {
            let (status, request_id) = c.llm.last_request();
            tracing::error!(call_id = %c.call_id, event = "llm.error", generation = c.generation, model = %c.llm.model, status,
                request_id = %request_id, error = %e, "llm turn error")
        }
    }

    // Sent BEFORE end_generation: that can emit Done at once (nothing pending),
    // and the agent must already know end_call/tool_msgs when it does. Both go
    // through the same ordered channel path, so order is kept.
    let _ = c.ev.send(Event::LlmDone(LlmDone { generation: c.generation, failed: err.is_some(), tool_msgs, end_call, ttft }));
    tts.end_generation(c.generation);
}

/// The LLM called an edge's function: speak the transition, switch node.
/// Returns Dograh's transition result.
fn take_edge(c: &TurnCtx, tts: &TtsClient, from: usize, e: &Edge) -> String {
    let (to, via) = (e.to, e.def.name.as_str());
    // Trailing space: a piece spoken on its own must not run into the LLM's
    // reply in the recorded text.
    match (&e.speech_clip, e.speech.is_empty()) {
        (Some(clip), _) => c.play_clip(tts, clip, &format!("{} ", clip.transcript)),
        (None, false) => c.speak(tts, &format!("{} ", e.speech)),
        (None, true) => {}
    }
    let (f, t) = (&c.wf.nodes[from], &c.wf.nodes[to]);
    tracing::info!(call_id = %c.call_id, event = "workflow.node_transition", generation = c.generation,
        from = %f.name, to = %t.name, via, allow_interrupt = t.allow_interrupt, "node transition");
    let _ = c.ev.send(Event::NodeEntered { generation: c.generation, idx: to });
    if t.end {
        let _ = c.ev.send(Event::Closing { generation: c.generation, reason: calllog::END_NODE }); // Dograh mutes the caller at the end node
    }
    r#"{"status":"done"}"#.to_string()
}

fn tool_error(e: impl std::fmt::Display) -> String {
    serde_json::json!({"status": "error", "error": e.to_string()}).to_string()
}

/// Runs one tool call of `node`. The tool's message is spoken first. Unknown
/// tools and failures become error results the LLM can react to.
async fn run_tool(c: &TurnCtx, tts: &TtsClient, node: usize, call: &ToolCall) -> (String, Action) {
    let name = &call.function.name;
    let Some(t) = c.wf.nodes[node].tool(name) else {
        tracing::warn!(call_id = %c.call_id, event = "tool.unknown", tool = %name, "llm called an unknown tool");
        return (tool_error(format!("unknown tool {name:?}")), Action::None);
    };
    tracing::info!(call_id = %c.call_id, event = "tool.call", tool = %name, args = %truncate(&call.function.arguments, 200), "tool call");
    match (&t.message_clip, t.message.is_empty()) {
        (Some(clip), _) => c.play_clip(tts, clip, &format!("{} ", clip.transcript)),
        (None, false) => c.speak(tts, &format!("{} ", t.message)),
        (None, true) => {}
    }
    match &t.kind {
        ToolKind::EndCall => {
            let reason = serde_json::from_str::<serde_json::Value>(&call.function.arguments)
                .ok()
                .and_then(|v| v.get("reason")?.as_str().map(String::from))
                .unwrap_or_default();
            tracing::info!(call_id = %c.call_id, event = "tool.end_call", reason, "end call requested");
            // The LLM judged it a voicemail (Dograh's tool description suggests "voicemail_detected"): recorded as such, so the
            // dialer retries the contact under retry_on_voicemail.
            let ending = if reason.to_lowercase().contains("voicemail") { calllog::VOICEMAIL } else { calllog::END_CALL_TOOL };
            let _ = c.ev.send(Event::Closing { generation: c.generation, reason: ending }); // no interrupting the goodbye
            (r#"{"status":"success","action":"ending_call"}"#.to_string(), Action::EndCall)
        }
        ToolKind::Transfer { destination, timeout } => transfer(c, t, destination, *timeout).await,
        ToolKind::Function(run) => {
            c.tool_running.store(true, Relaxed);
            let args = serde_json::from_str(&call.function.arguments).unwrap_or(serde_json::Value::Null);
            let start = Instant::now();
            let res = tokio::time::timeout(TOOL_TIMEOUT, run(args)).await;
            c.tool_running.store(false, Relaxed);
            let ms = start.elapsed().as_millis() as u64;
            metrics::tool_run(name, matches!(res, Ok(Ok(_))), start.elapsed().as_secs_f64() * 1000.0);
            match res {
                Ok(Ok(r)) => {
                    tracing::info!(call_id = %c.call_id, event = "tool.result", tool = %name, duration_ms = ms, result = %truncate(&r, 200), "tool result");
                    (r, Action::None)
                }
                Ok(Err(e)) => {
                    tracing::error!(call_id = %c.call_id, event = "tool.error", tool = %name, duration_ms = ms, error = %e, "tool failed");
                    (tool_error(e), Action::None)
                }
                Err(_) => (tool_error("tool timed out"), Action::None),
            }
        }
    }
}

fn transfer_failed(reason: &str) -> String {
    serde_json::json!({"status": "failed", "reason": reason}).to_string()
}

/// Runs a Transfer tool: ring the destination with hold music playing to the
/// caller; on answer play the beep, then hand over (Dograh's transfer flow: hold
/// loop while waiting, beep, then bridge swap).
pub(super) async fn transfer(c: &TurnCtx, t: &Tool, destination: &str, timeout: Duration) -> (String, Action) {
    let Some(dial) = &c.transfer else { return (transfer_failed("call transfer is not available"), Action::None) };
    tracing::info!(call_id = %c.call_id, event = "transfer.dialing", generation = c.generation, destination, timeout_s = timeout.as_secs(), "transfer dialing");
    let _ = c.ev.send(Event::Hold(HoldCmd::Ring { wait_for_message: !t.message.is_empty() || t.message_clip.is_some() }));
    let started = Instant::now();
    let after_ms = || started.elapsed().as_millis() as u64;

    let connect = match dial(destination.to_string(), timeout).await {
        Ok(connect) => connect,
        Err(e) => {
            let _ = c.ev.send(Event::Hold(HoldCmd::Off));
            tracing::warn!(call_id = %c.call_id, event = "transfer.failed", generation = c.generation, destination, after_ms = after_ms(), error = %format!("{e:#}"), "transfer failed");
            return (transfer_failed(&format!("{e:#}")), Action::None);
        }
    };
    tracing::info!(call_id = %c.call_id, event = "transfer.answered", generation = c.generation, destination, after_ms = after_ms(), "transfer answered");

    // Beep, and let it finish playing before the handover cuts this leg off.
    let (done, finished) = tokio::sync::oneshot::channel();
    let _ = c.ev.send(Event::Hold(HoldCmd::Beep { done }));
    let _ = tokio::time::timeout(Duration::from_secs(2), finished).await;

    c.transferred.store(true, Relaxed);
    if let Err(e) = connect().await {
        c.transferred.store(false, Relaxed);
        let _ = c.ev.send(Event::Hold(HoldCmd::Off));
        tracing::warn!(call_id = %c.call_id, event = "transfer.failed", generation = c.generation, error = %format!("{e:#}"), "transfer handover failed");
        return (transfer_failed(&format!("{e:#}")), Action::None);
    }
    tracing::info!(call_id = %c.call_id, event = "transfer.connected", generation = c.generation, destination, "call transferred");
    let _ = c.ev.send(Event::Closing { generation: c.generation, reason: calllog::TRANSFER });
    (r#"{"status":"success","action":"transferred"}"#.to_string(), Action::Transferred)
}

pub(super) fn truncate(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}
