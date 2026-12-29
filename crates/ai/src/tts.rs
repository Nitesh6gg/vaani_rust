//! Sarvam Bulbul TTS over one WebSocket per call, reused across turns
//! (the connection is billed on open, so it is opened lazily by the agent).
//!
//! Protocol facts (verified live in the Go server):
//! * `send_completion_event=true` is REQUIRED in the URL, else Sarvam accepts
//!   everything and silently emits zero audio.
//! * TTS needs a ~20s `{"type":"ping"}` keepalive (STT must never get one).
//! * `request_id` on audio is a session id, not per request. Audio and `final`
//!   events arrive strictly in send order, so a FIFO of outstanding requests
//!   attributes each chunk to a generation.
//! * Whitespace-only text is rejected with an error INSTEAD of a `final`;
//!   the FIFO must pop on error too or that generation's Done never fires.
//! * There is no "stop" message: a barge-in closes the whole connection.
//!
//! Events (audio, done, closed) travel on ONE channel, so a generation's audio
//! is always delivered before its Done.

use super::{WsStream, request_id_in, urlenc, ws_connect};
use crate::media::g711::{Upsampler, ulaw_decode};
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as Ws;
use tokio_util::sync::CancellationToken;

const BASE_URL: &str = "wss://api.sarvam.ai/text-to-speech/ws";
const KEEPALIVE: Duration = Duration::from_secs(20);
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct TtsConfig {
    pub ws_url: String,
    pub api_key: String,
    pub model: String,
    pub voice: String,
    pub language: String,
    /// `NARROWBAND=tts`: ask for 8 kHz μ-law (Sarvam's telephony setting, a quarter of the bytes) and upsample it to
    /// 16 kHz here, so the agent gets the same PCM as from `linear16` at 16 kHz.
    pub narrowband: bool,
}

#[derive(Debug)]
pub enum TtsEvent {
    /// Decoded 16kHz s16le PCM, not frame aligned. `req`/`text` name the
    /// Speak call (one sentence) it belongs to, to know how far playback got.
    /// `clip`: a recorded clip (`play`), not synthesised audio.
    /// Shared: a recorded clip is handed over without a copy.
    Audio { pcm: Arc<Vec<u8>>, generation: u64, req: u64, text: String, clip: bool },
    /// Every Speak(generation) call's audio has fully arrived.
    Done(u64),
    /// The connection is gone (provider closed it, or we did).
    Closed,
}

#[derive(Clone)]
struct Pending {
    generation: u64,
    req: u64,
    text: String,
    /// A recorded clip (`play`): never sent to Sarvam, its audio goes out as soon
    /// as every request before it has finished.
    pcm: Option<Arc<Vec<u8>>>,
    /// When the provider could start on this text: when it was sent, or when the request before it finished
    /// if that was later (the provider works through one connection's requests in order).
    ready: Instant,
    /// Its first audio has been timed (`vaani_tts_synthesis_ms`).
    timed: bool,
}

#[derive(Default)]
struct Book {
    pending: Vec<Pending>, // FIFO, one per outstanding Speak, in send order
    ended: HashSet<u64>,   // EndGeneration called
    last: Option<Pending>, // most recent request, for audio arriving between requests
    next_req: u64,
    closed: bool,
}

impl Book {
    fn has_pending(&self, generation: u64) -> bool {
        self.pending.iter().any(|p| p.generation == generation)
    }
    /// Pops the oldest request (final or error). Returns its text and the events
    /// that follow: Done if that finished its generation, then any recorded clips
    /// queued behind it, which play now.
    fn on_final(&mut self) -> (String, Vec<TtsEvent>) {
        if self.pending.is_empty() {
            return (String::new(), vec![]);
        }
        let p = self.pending.remove(0);
        // The provider starts on the next text only now.
        if let Some(next) = self.pending.first_mut() {
            next.ready = next.ready.max(Instant::now());
        }
        let mut evs = vec![];
        if self.ended.contains(&p.generation) && !self.has_pending(p.generation) {
            evs.push(TtsEvent::Done(p.generation));
        }
        evs.extend(self.drain_clips());
        (p.text, evs)
    }

    /// Emits every recorded clip at the head of `pending`: once the requests
    /// before one have finished, its audio is next in line.
    fn drain_clips(&mut self) -> Vec<TtsEvent> {
        let mut evs = vec![];
        while self.pending.first().is_some_and(|p| p.pcm.is_some()) {
            let p = self.pending.remove(0);
            evs.push(TtsEvent::Audio { pcm: p.pcm.unwrap_or_default(), generation: p.generation, req: p.req, text: p.text, clip: true });
            if self.ended.contains(&p.generation) && !self.has_pending(p.generation) {
                evs.push(TtsEvent::Done(p.generation));
            }
        }
        evs
    }
    fn attribute(&self) -> Option<Pending> {
        self.pending.first().or(self.last.as_ref()).cloned()
    }

    /// For the first audio of the text the provider is working on: how long the provider took, from when it
    /// could start on it. `None` for any later audio of the same text.
    fn first_audio(&mut self) -> Option<Duration> {
        let p = self.pending.first_mut().filter(|p| p.pcm.is_none() && !p.timed)?;
        p.timed = true;
        Some(p.ready.elapsed())
    }
}

pub struct TtsClient {
    book: Arc<Mutex<Book>>,
    out: mpsc::UnboundedSender<String>, // messages for the writer task
    events: mpsc::UnboundedSender<TtsEvent>,
    cancel: CancellationToken,
}

impl TtsClient {
    pub async fn connect(call_id: &str, cfg: TtsConfig, parent: &CancellationToken) -> Result<(Self, mpsc::UnboundedReceiver<TtsEvent>)> {
        let base = if cfg.ws_url.is_empty() { BASE_URL } else { &cfg.ws_url };
        let url = format!("{base}?model={}&send_completion_event=true", urlenc(&cfg.model));
        let (ws, rid) = ws_connect(&url, "api-subscription-key", &cfg.api_key, DIAL_TIMEOUT).await.context("tts: connect")?;
        tracing::info!(call_id, event = "tts.connected", request_id = rid.as_deref().unwrap_or(""), "tts connected");

        let cancel = parent.child_token();
        let book = Arc::new(Mutex::new(Book { next_req: 0, ..Default::default() }));
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();

        // Config goes first; everything else follows on the same ordered queue.
        let mut speech = serde_json::json!({
            "target_language_code": cfg.language,
            "speaker": cfg.voice,
            "speech_sample_rate": if cfg.narrowband { "8000" } else { "16000" },
            "enable_preprocessing": false,
            "output_audio_codec": if cfg.narrowband { "mulaw" } else { "linear16" },
            "pace": 1.0,
            "model": cfg.model,
        });
        // Bulbul v4 always preprocesses and can't switch it off.
        if cfg.model.starts_with("bulbul:v4") {
            speech.as_object_mut().unwrap().remove("enable_preprocessing");
        }
        let _ = out_tx.send(serde_json::json!({"type": "config", "data": speech}).to_string());

        let narrow = cfg.narrowband.then(Narrow::new);
        tokio::spawn(run(call_id.to_string(), cfg.model.clone(), ws, out_rx, book.clone(), ev_tx.clone(), cancel.clone(), narrow));
        Ok((Self { book, out: out_tx, events: ev_tx, cancel }, ev_rx))
    }

    /// Queues `text` for synthesis, tagged `generation`. Whitespace-only text is a no-op.
    pub fn speak(&self, text: &str, generation: u64) -> Result<()> {
        if text.trim().is_empty() {
            return Ok(());
        }
        {
            let mut b = self.book.lock().unwrap();
            if b.closed {
                anyhow::bail!("tts: client closed");
            }
            b.next_req += 1;
            // Queued behind other text, the provider starts on this one only when that finishes (`on_final`).
            let p = Pending { generation, req: b.next_req, text: text.to_string(), pcm: None, ready: Instant::now(), timed: false };
            b.last = Some(p.clone());
            b.pending.push(p);
        }
        let send = |v: serde_json::Value| self.out.send(v.to_string()).map_err(|_| anyhow::anyhow!("tts: connection closed"));
        send(serde_json::json!({"type": "text", "data": {"text": text}}))?;
        send(serde_json::json!({"type": "flush"}))
    }

    /// Queues a recorded clip (16kHz s16le PCM) in `speak`'s place: delivered as
    /// audio tagged `generation` and `text`, in order after every earlier
    /// speak/play call's audio, and counted toward the generation's Done.
    /// Nothing is sent to Sarvam.
    pub fn play(&self, pcm: Arc<Vec<u8>>, text: &str, generation: u64) -> Result<()> {
        if pcm.is_empty() {
            return Ok(());
        }
        let evs = {
            let mut b = self.book.lock().unwrap();
            if b.closed {
                anyhow::bail!("tts: client closed");
            }
            b.next_req += 1;
            let p = Pending { generation, req: b.next_req, text: text.to_string(), pcm: Some(pcm), ready: Instant::now(), timed: false };
            b.pending.push(p);
            b.drain_clips()
        };
        for e in evs {
            let _ = self.events.send(e);
        }
        Ok(())
    }

    /// No more `speak(generation)` calls are coming. Done fires once their audio has
    /// all arrived -- immediately if none was ever pending.
    pub fn end_generation(&self, generation: u64) {
        let mut b = self.book.lock().unwrap();
        b.ended.insert(generation);
        if !b.has_pending(generation) && !b.closed {
            let _ = self.events.send(TtsEvent::Done(generation));
        }
    }

    /// Barge-in cut #3: drops the connection and any in-flight audio.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }
}

impl Drop for TtsClient {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Deserialize)]
struct Inbound {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    data: InboundData,
}
#[derive(Deserialize, Default)]
struct InboundData {
    #[serde(default)]
    audio: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    event_type: String,
    #[serde(default)]
    request_id: String,
}

/// A narrowband connection's audio (`TtsConfig::narrowband`): 8 kHz μ-law in chunks of any length, out as 16 kHz s16le in
/// whole 20 ms blocks. One per connection: a barge-in closes the connection, and the carry and filter history go with it.
struct Narrow {
    up: Upsampler,
    carry: [i16; 160],
    carried: usize,
}

impl Narrow {
    fn new() -> Self {
        Self { up: Upsampler::new(), carry: [0; 160], carried: 0 }
    }

    /// Decodes `mulaw` and appends every whole 160-sample block, upsampled (640 bytes), to `out`; the rest waits in `carry`.
    fn push(&mut self, mulaw: &[u8], out: &mut Vec<u8>) {
        for &b in mulaw {
            self.carry[self.carried] = ulaw_decode(b);
            self.carried += 1;
            if self.carried == 160 {
                self.block(out);
            }
        }
    }

    /// The carried tail, padded with silence to a block (at most 20 ms), at the end of a request.
    fn flush(&mut self, out: &mut Vec<u8>) {
        if self.carried > 0 {
            self.carry[self.carried..].fill(0);
            self.block(out);
        }
    }

    fn block(&mut self, out: &mut Vec<u8>) {
        let mut wide = [0i16; 320];
        self.up.process(&self.carry, &mut wide);
        out.extend(wide.iter().flat_map(|s| s.to_le_bytes()));
        self.carried = 0;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    call_id: String,
    model: String,
    ws: WsStream,
    mut out: mpsc::UnboundedReceiver<String>,
    book: Arc<Mutex<Book>>,
    events: mpsc::UnboundedSender<TtsEvent>,
    cancel: CancellationToken,
    mut narrow: Option<Narrow>,
) {
    let (mut sink, mut rd) = ws.split();
    let mut ping = tokio::time::interval(KEEPALIVE);
    ping.tick().await; // first tick is immediate

    let (mut session_logged, mut close) = (false, String::new());
    let self_closed = loop {
        tokio::select! {
            _ = cancel.cancelled() => break true,
            _ = ping.tick() => {
                if sink.send(Ws::text(r#"{"type":"ping"}"#)).await.is_err() { break false; }
            }
            m = out.recv() => {
                let Some(m) = m else { break true };
                if sink.send(Ws::text(m)).await.is_err() { break false; }
            }
            msg = rd.next() => match msg {
                Some(Ok(Ws::Text(t))) => {
                    if !session_logged && let Some(id) = request_id_in(t.as_str()) {
                        session_logged = true;
                        tracing::info!(call_id = %call_id, event = "tts.session", request_id = %id, "tts provider request id");
                    }
                    handle(&call_id, &model, t.as_str(), &book, &events, narrow.as_mut())
                }
                Some(Ok(Ws::Close(f))) => {
                    if let Some(f) = f { close = format!("{} {}", u16::from(f.code), f.reason); }
                    break false
                }
                None => break false,
                Some(Ok(_)) => {}
                Some(Err(e)) => { tracing::error!(call_id = %call_id, error = %e, "tts websocket error"); break false; }
            }
        }
    };
    if !self_closed {
        // A silent exit made "Sarvam stopped responding" and "we closed it"
        // indistinguishable in production: log loudly only if not ours.
        tracing::error!(call_id = %call_id, event = "tts.closed", close = %close, "tts websocket closed by provider");
    }
    book.lock().unwrap().closed = true;
    let _ = events.send(TtsEvent::Closed);
    let _ = sink.close().await;
}

/// This client's provider, for the latency metrics' labels.
pub const PROVIDER: &str = "sarvam";

/// One provider message. `narrow`: the connection's 8 kHz μ-law decoder, whose carried tail is emitted, still attributed to
/// the request it belongs to, before a `final` or `error` pops that request.
fn handle(
    call_id: &str,
    model: &str,
    text: &str,
    book: &Mutex<Book>,
    events: &mpsc::UnboundedSender<TtsEvent>,
    narrow: Option<&mut Narrow>,
) {
    let Ok(m) = serde_json::from_str::<Inbound>(text) else { return };
    let ends_request = matches!((m.kind.as_str(), m.data.event_type.as_str()), ("error", _) | ("event", "final"));
    let mut narrow = narrow;
    if ends_request && let Some(n) = narrow.as_deref_mut() {
        let mut tail = Vec::new();
        n.flush(&mut tail);
        if !tail.is_empty() {
            emit_audio(call_id, model, tail, book, events);
        }
    }
    match (m.kind.as_str(), m.data.event_type.as_str()) {
        ("error", _) => {
            // Sarvam sends error INSTEAD of final: popping resolves the slot
            // and names exactly the sentence that was rejected.
            let (rejected, evs) = book.lock().unwrap().on_final();
            tracing::warn!(call_id, event = "tts.provider_error", request_id = %m.data.request_id, message = %m.data.message, rejected_text = %truncate(&rejected, 80), "tts provider error");
            for e in evs {
                let _ = events.send(e);
            }
        }
        ("event", "final") => {
            let evs = book.lock().unwrap().on_final().1;
            for e in evs {
                let _ = events.send(e);
            }
        }
        ("audio", _) if !m.data.audio.is_empty() => {
            let Ok(raw) = STANDARD.decode(m.data.audio) else { return };
            let pcm = match narrow {
                Some(n) => {
                    let mut pcm = Vec::with_capacity((raw.len() / 160 + 1) * 640);
                    n.push(&raw, &mut pcm);
                    pcm
                }
                None => raw,
            };
            if !pcm.is_empty() {
                emit_audio(call_id, model, pcm, book, events);
            }
        }
        _ => {}
    }
}

/// Sends 16 kHz PCM as the current request's audio, timing the request's first audio.
fn emit_audio(call_id: &str, model: &str, pcm: Vec<u8>, book: &Mutex<Book>, events: &mpsc::UnboundedSender<TtsEvent>) {
    let (p, took) = {
        let mut b = book.lock().unwrap();
        (b.attribute(), b.first_audio())
    };
    if let Some(d) = took {
        crate::metrics::tts_synthesis(PROVIDER, model, d);
        tracing::debug!(
            call_id,
            event = "tts.synthesis",
            provider = PROVIDER,
            model,
            latency_ms = d.as_millis() as u64,
            "tts first audio for a text"
        );
    }
    let (generation, req, text) = p.map(|p| (p.generation, p.req, p.text)).unwrap_or_default();
    let _ = events.send(TtsEvent::Audio { pcm: Arc::new(pcm), generation, req, text, clip: false });
}

fn truncate(s: &str, max: usize) -> String {
    let mut it = s.chars();
    let head: String = it.by_ref().take(max).collect();
    if it.next().is_some() { head + "…" } else { head }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a provider's support asks for: the session's request id, the id on an error, and why the provider closed the socket.
    #[tokio::test]
    async fn the_providers_request_id_errors_and_close_reason_are_logged() {
        use crate::testkit::logs;
        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
        logs::install();
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", lis.local_addr().unwrap());
        tokio::spawn(async move {
            let (s, _) = lis.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(s).await.unwrap();
            let _ = ws.send(Ws::text(r#"{"type":"event","data":{"event_type":"started","request_id":"req-tts-1"}}"#)).await;
            let _ = ws.send(Ws::text(r#"{"type":"error","data":{"message":"overloaded","request_id":"req-tts-2"}}"#)).await;
            let _ = ws.send(Ws::Close(Some(CloseFrame { code: CloseCode::Error, reason: "try later".into() }))).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let cancel = CancellationToken::new();
        let cfg = TtsConfig {
            ws_url: url,
            api_key: "k".into(),
            model: "bulbul:v3".into(),
            voice: "v".into(),
            language: "hi-IN".into(),
            narrowband: false,
        };
        let (_tts, _events) = TtsClient::connect("cap-tts", cfg, &cancel).await.unwrap();

        assert_eq!(logs::wait_for("cap-tts", "tts.session").await["request_id"], "req-tts-1");
        let err = logs::wait_for("cap-tts", "tts.provider_error").await;
        assert_eq!((err["request_id"].as_str(), err["message"].as_str()), ("req-tts-2", "overloaded"));
        let closed = logs::wait_for("cap-tts", "tts.closed").await;
        assert!(closed["close"].contains("1011") && closed["close"].contains("try later"), "{closed:?}");
        cancel.cancel();
    }

    fn feed(book: &Mutex<Book>, tx: &mpsc::UnboundedSender<TtsEvent>, json: &str) {
        handle("t", "bulbul:v3", json, book, tx, None);
    }
    fn speak(book: &Mutex<Book>, generation: u64, text: &str) {
        let mut b = book.lock().unwrap();
        b.next_req += 1;
        let p = Pending { generation, req: b.next_req, text: text.into(), pcm: None, ready: Instant::now(), timed: false };
        b.last = Some(p.clone());
        b.pending.push(p);
    }

    /// The provider's time for a text runs from when it could start on it: a sentence queued behind another is
    /// timed from that one's final, not from when it was sent, and each text is timed once.
    #[test]
    fn synthesis_is_timed_from_when_the_provider_can_start_on_the_text() {
        let book = Mutex::new(Book::default());
        speak(&book, 1, "one.");
        speak(&book, 1, "two.");
        std::thread::sleep(Duration::from_millis(40));
        let first = book.lock().unwrap().first_audio().expect("one.'s first audio is timed");
        assert!(first >= Duration::from_millis(40), "{first:?}");
        assert_eq!(book.lock().unwrap().first_audio(), None, "later audio of the same text is not timed again");
        book.lock().unwrap().on_final(); // one. done: the provider starts on two. now
        let second = book.lock().unwrap().first_audio().expect("two.'s first audio is timed");
        assert!(second < Duration::from_millis(40), "timed from one.'s final, not from when it was sent: {second:?}");
    }

    #[test]
    fn audio_is_attributed_fifo_and_done_fires_after_the_last_final() {
        let book = Mutex::new(Book::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        speak(&book, 7, "one.");
        speak(&book, 7, "two.");
        book.lock().unwrap().ended.insert(7);

        let audio = format!(r#"{{"type":"audio","data":{{"audio":"{}"}}}}"#, STANDARD.encode([1u8, 2, 3, 4]));
        feed(&book, &tx, &audio);
        feed(&book, &tx, r#"{"type":"event","data":{"event_type":"final"}}"#);
        feed(&book, &tx, &audio);
        // an error (rejected whitespace) resolves the slot exactly like a final
        feed(&book, &tx, r#"{"type":"error","data":{"message":"400: 'text' cannot be empty"}}"#);

        let mut got = vec![];
        while let Ok(ev) = rx.try_recv() {
            got.push(ev);
        }
        assert_eq!(got.len(), 3);
        assert!(matches!(&got[0], TtsEvent::Audio { generation: 7, req: 1, text, .. } if text == "one."));
        assert!(matches!(&got[1], TtsEvent::Audio { generation: 7, req: 2, text, .. } if text == "two."));
        assert!(matches!(got[2], TtsEvent::Done(7)));
    }

    #[test]
    fn a_recorded_clip_plays_after_the_requests_before_it_and_counts_toward_done() {
        let book = Mutex::new(Book::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        speak(&book, 4, "intro.");
        {
            // play(): a clip queued behind "intro." waits its turn.
            let mut b = book.lock().unwrap();
            b.next_req += 1;
            let p = Pending {
                generation: 4,
                req: b.next_req,
                text: "● clip1 hello ".into(),
                pcm: Some(Arc::new(vec![9, 9])),
                ready: Instant::now(),
                timed: false,
            };
            b.pending.push(p);
            b.ended.insert(4);
            assert!(b.drain_clips().is_empty(), "the clip must wait for the request before it");
        }
        feed(&book, &tx, r#"{"type":"event","data":{"event_type":"final"}}"#);
        let evs: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert!(
            matches!(&evs[0], TtsEvent::Audio { pcm, generation: 4, req: 2, text, clip: true } if **pcm == [9, 9] && text == "● clip1 hello "),
            "{evs:?}"
        );
        assert!(matches!(evs[1], TtsEvent::Done(4)), "Done follows the clip, the last thing of the generation: {evs:?}");
        assert_eq!(evs.len(), 2);
    }

    #[test]
    fn done_waits_for_end_generation() {
        let book = Mutex::new(Book::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        speak(&book, 1, "x");
        feed(&book, &tx, r#"{"type":"event","data":{"event_type":"final"}}"#);
        assert!(rx.try_recv().is_err()); // LLM may still produce more text for generation 1
        assert_eq!(truncate("abcdef", 3), "abc…");
    }

    /// A 1 kHz tone at 8 kHz, amplitude 8000, sample `i`.
    fn tone_sample(i: usize) -> i16 {
        (8000.0 * (2.0 * std::f64::consts::PI * 1000.0 * i as f64 / 8000.0).sin()) as i16
    }

    fn samples(pcm: &[u8]) -> Vec<i16> {
        pcm.chunks_exact(2).map(|b| i16::from_le_bytes([b[0], b[1]])).collect()
    }

    #[test]
    fn narrow_turns_odd_mulaw_chunks_into_whole_16khz_blocks() {
        use crate::media::g711::ulaw_encode;
        let mulaw: Vec<u8> = (0..441).map(|i| ulaw_encode(tone_sample(i))).collect();
        let (mut n, mut out) = (Narrow::new(), Vec::new());
        for chunk in [&mulaw[..101], &mulaw[101..434], &mulaw[434..]] {
            n.push(chunk, &mut out);
        }
        assert_eq!(out.len(), 2 * 640, "441 samples: 2 whole blocks, 121 carried");
        n.flush(&mut out);
        assert_eq!(out.len(), 3 * 640, "the carried tail padded to a block");
        n.flush(&mut out);
        assert_eq!(out.len(), 3 * 640, "nothing left to flush");
        // No artefact at the chunk joins: past the filter's warm-up, no step between adjacent 16 kHz samples is bigger than a
        // clean 1 kHz sine's largest step at 16 kHz (8000 * 2π * 1000 / 16000 ≈ 3142), with room for μ-law's error.
        let s = samples(&out[..2 * 640]);
        let biggest = s.windows(2).skip(32).map(|w| (w[1] as i32 - w[0] as i32).abs()).max().unwrap();
        assert!(biggest < 3600, "a step of {biggest}");
    }

    #[test]
    fn the_tail_is_flushed_with_its_own_request_on_final_and_on_error() {
        use crate::media::g711::ulaw_encode;
        let book = Mutex::new(Book::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        speak(&book, 1, "a");
        speak(&book, 1, "b");
        let mut n = Narrow::new();
        let audio = |len: usize| {
            let b: Vec<u8> = (0..len).map(|i| ulaw_encode(tone_sample(i))).collect();
            format!(r#"{{"type":"audio","data":{{"audio":"{}"}}}}"#, STANDARD.encode(b))
        };
        handle("t", "bulbul:v3", &audio(200), &book, &tx, Some(&mut n));
        handle("t", "bulbul:v3", r#"{"type":"event","data":{"event_type":"final"}}"#, &book, &tx, Some(&mut n));
        handle("t", "bulbul:v3", &audio(50), &book, &tx, Some(&mut n));
        handle("t", "bulbul:v3", r#"{"type":"error","data":{"message":"no"}}"#, &book, &tx, Some(&mut n));
        let mut got = vec![];
        while let Ok(TtsEvent::Audio { pcm, req, .. }) = rx.try_recv() {
            got.push((pcm.len(), req));
        }
        assert_eq!(got, vec![(640, 1), (640, 1), (640, 2)], "a's block and tail, then b's tail before b is popped");
        assert!(book.lock().unwrap().pending.is_empty());
    }

    #[tokio::test]
    async fn narrowband_tts_asks_for_8khz_mulaw_and_delivers_16khz() {
        let (url, log) = crate::testkit::mock_tts(10).await;
        let cancel = CancellationToken::new();
        let cfg = TtsConfig {
            ws_url: url,
            api_key: "k".into(),
            model: "bulbul:v3".into(),
            voice: "v".into(),
            language: "hi-IN".into(),
            narrowband: true,
        };
        let (tts, mut events) = TtsClient::connect("t", cfg, &cancel).await.unwrap();
        tts.speak("नमस्ते", 1).unwrap();
        tts.end_generation(1);
        let mut bytes = 0;
        let mut tone = 0;
        loop {
            match tokio::time::timeout(Duration::from_secs(3), events.recv()).await.unwrap().unwrap() {
                TtsEvent::Audio { pcm, .. } => {
                    bytes += pcm.len();
                    tone += samples(&pcm).iter().filter(|s| (**s - crate::testkit::TONE).abs() < 50).count();
                }
                TtsEvent::Done(1) => break,
                _ => {}
            }
        }
        assert_eq!(bytes, 10 * 640, "10 frames of 8 kHz come out as 10 frames of 16 kHz");
        assert!(tone > 3000, "the tone survives, {tone} samples near it");
        let config = log.config.lock().unwrap().clone().unwrap();
        assert_eq!(
            (config["data"]["speech_sample_rate"].as_str(), config["data"]["output_audio_codec"].as_str()),
            (Some("8000"), Some("mulaw"))
        );
        cancel.cancel();
    }

    #[tokio::test]
    async fn wideband_tts_config_is_unchanged() {
        let (url, log) = crate::testkit::mock_tts(10).await;
        let cancel = CancellationToken::new();
        let cfg = TtsConfig {
            ws_url: url,
            api_key: "k".into(),
            model: "bulbul:v3".into(),
            voice: "v".into(),
            language: "hi-IN".into(),
            narrowband: false,
        };
        let (tts, mut events) = TtsClient::connect("t", cfg, &cancel).await.unwrap();
        tts.speak("नमस्ते", 1).unwrap();
        tts.end_generation(1);
        let mut bytes = 0;
        loop {
            match tokio::time::timeout(Duration::from_secs(3), events.recv()).await.unwrap().unwrap() {
                TtsEvent::Audio { pcm, .. } => bytes += pcm.len(),
                TtsEvent::Done(1) => break,
                _ => {}
            }
        }
        assert_eq!(bytes, 10 * 640);
        let config = log.config.lock().unwrap().clone().unwrap();
        assert_eq!(
            (config["data"]["speech_sample_rate"].as_str(), config["data"]["output_audio_codec"].as_str()),
            (Some("16000"), Some("linear16"))
        );
        cancel.cancel();
    }
}
