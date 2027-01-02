//! Mock Sarvam STT/TTS WebSocket servers and a mock OpenAI-compatible LLM:
//! the real wire protocol, no network.

// The workspace's other crates, under the module names the code uses (`crate::media::Frame`).
use vaani_media as media;

use crate::media::FRAME_SIZE;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
};
use tokio_tungstenite::tungstenite::Message as Ws;

pub const TONE: i16 = 1000;

pub fn tone_b64(frames: usize) -> String {
    let mut pcm = Vec::with_capacity(frames * FRAME_SIZE);
    for _ in 0..frames * FRAME_SIZE / 2 {
        pcm.extend_from_slice(&TONE.to_le_bytes());
    }
    STANDARD.encode(pcm)
}

/// `frames` 20 ms frames of the tone at 8 kHz μ-law (160 bytes each), base64.
pub fn tone_mulaw_b64(frames: usize) -> String {
    STANDARD.encode(vec![crate::media::g711::ulaw_encode(TONE); frames * 160])
}

#[derive(Default)]
pub struct TtsLog {
    pub texts: Mutex<Vec<String>>,
    pub connections: AtomicUsize,
    pub closed: AtomicUsize,
    /// The last connection's `config` message.
    pub config: Mutex<Option<serde_json::Value>>,
}

/// Mock Sarvam TTS: every `text`+`flush` is answered with `frames` frames of
/// tone, then a `final` event. A connection whose config asks `mulaw` at 8000
/// (`NARROWBAND=tts`) gets the tone as 8 kHz μ-law, as Sarvam sends it.
pub async fn mock_tts(frames: usize) -> (String, Arc<TtsLog>) {
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", lis.local_addr().unwrap());
    let log = Arc::new(TtsLog::default());
    let l = log.clone();
    tokio::spawn(async move {
        loop {
            let (s, _) = lis.accept().await.unwrap();
            let l = l.clone();
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(s).await.unwrap();
                l.connections.fetch_add(1, SeqCst);
                let (mut pending, mut mulaw) = (String::new(), false);
                while let Some(Ok(m)) = ws.next().await {
                    let Ws::Text(t) = m else { continue };
                    let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
                    match v["type"].as_str() {
                        Some("config") => {
                            mulaw = v["data"]["output_audio_codec"] == "mulaw" && v["data"]["speech_sample_rate"] == "8000";
                            *l.config.lock().unwrap() = Some(v);
                        }
                        Some("text") => pending = v["data"]["text"].as_str().unwrap().to_string(),
                        Some("flush") => {
                            l.texts.lock().unwrap().push(std::mem::take(&mut pending));
                            let b64 = if mulaw { tone_mulaw_b64(frames) } else { tone_b64(frames) };
                            let audio = format!(r#"{{"type":"audio","data":{{"audio":"{b64}"}}}}"#);
                            let _ = ws.send(Ws::text(audio)).await;
                            let _ = ws.send(Ws::text(r#"{"type":"event","data":{"event_type":"final"}}"#)).await;
                        }
                        _ => {}
                    }
                }
                l.closed.fetch_add(1, SeqCst);
            });
        }
    });
    (url, log)
}

/// Mock Sarvam STT: counts audio messages, sends whatever the test pushes. The first connection is the one counted and
/// sent to; any later one (a second call) is accepted and read, and hears nothing.
pub async fn mock_stt() -> (String, mpsc::UnboundedSender<String>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", lis.local_addr().unwrap());
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let (audio, flushes) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (a, f) = (audio.clone(), flushes.clone());
    tokio::spawn(async move {
        let (s, _) = lis.accept().await.unwrap();
        tokio::spawn(async move {
            while let Ok((s, _)) = lis.accept().await {
                tokio::spawn(async move {
                    if let Ok(mut ws) = tokio_tungstenite::accept_async(s).await {
                        while let Some(Ok(_)) = ws.next().await {}
                    }
                });
            }
        });
        let mut ws = tokio_tungstenite::accept_async(s).await.unwrap();
        loop {
            tokio::select! {
                m = ws.next() => match m {
                    Some(Ok(Ws::Text(t))) => {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(t.as_str())
                            && let Some(b64) = v["audio"]["data"].as_str()
                            && let Ok(raw) = STANDARD.decode(b64)
                        {
                            a.fetch_add((raw.len() / crate::media::FRAME_SIZE).max(1), SeqCst);
                        }
                        if t.as_str().contains("\"flush\"") { f.fetch_add(1, SeqCst); }
                    }
                    Some(Ok(_)) => {}
                    _ => break,
                },
                Some(out) = rx.recv() => { let _ = ws.send(Ws::text(out)).await; }
            }
        }
    });
    (url, tx, audio, flushes)
}

/// Mock LLM: answers each request with `reply(request_body)` as SSE.
pub async fn mock_llm(
    reply: impl Fn(&serde_json::Value) -> String + Send + Sync + 'static,
) -> (String, Arc<Mutex<Vec<serde_json::Value>>>) {
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", lis.local_addr().unwrap());
    let reqs = Arc::new(Mutex::new(vec![]));
    let r = reqs.clone();
    let reply = Arc::new(reply);
    tokio::spawn(async move {
        loop {
            let (mut s, _) = lis.accept().await.unwrap();
            let (r, reply) = (r.clone(), reply.clone());
            tokio::spawn(async move {
                let mut buf = vec![];
                let body = loop {
                    let mut chunk = [0u8; 8192];
                    let n = s.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&buf).to_string();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let len = head
                            .to_lowercase()
                            .split("content-length:")
                            .nth(1)
                            .and_then(|v| v.split("\r\n").next()?.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if body.len() >= len {
                            break serde_json::from_str::<serde_json::Value>(&body[..len]).unwrap();
                        }
                    }
                };
                let sse = reply(&body);
                r.lock().unwrap().push(body);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    sse.len()
                );
                let _ = s.write_all(head.as_bytes()).await;
                let _ = s.write_all(sse.as_bytes()).await;
            });
        }
    });
    (url, reqs)
}

pub fn sse(text: &str) -> String {
    // The usage chunk comes last, as OpenAI-compatible providers send it with include_usage.
    format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        serde_json::json!({"choices":[{"delta":{"content":text}}]}),
        serde_json::json!({"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120}})
    )
}

/// Mock Sarvam STT accepting any number of connections; only counts audio messages.
pub async fn mock_stt_multi() -> (String, Arc<AtomicUsize>) {
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", lis.local_addr().unwrap());
    let audio = Arc::new(AtomicUsize::new(0));
    let a = audio.clone();
    tokio::spawn(async move {
        loop {
            let (s, _) = lis.accept().await.unwrap();
            let a = a.clone();
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(s).await.unwrap();
                while let Some(Ok(m)) = ws.next().await {
                    if matches!(&m, Ws::Text(t) if t.as_str().contains("\"audio\"")) {
                        a.fetch_add(1, SeqCst);
                    }
                }
            });
        }
    });
    (url, audio)
}

/// Mock MinIO: records every PUT as (path, body) and answers 200.
pub async fn mock_minio() -> (String, Arc<Mutex<Vec<(String, Vec<u8>)>>>) {
    mock_minio_slow(std::time::Duration::ZERO).await
}

/// `mock_minio` that takes `delay` to answer each PUT (a MinIO under load).
pub async fn mock_minio_slow(delay: std::time::Duration) -> (String, Arc<Mutex<Vec<(String, Vec<u8>)>>>) {
    let (addr, puts, _) = mock_minio_peak(delay).await;
    (addr, puts)
}

/// `mock_minio_slow` that also reports the most uploads it ever had in flight at once.
pub async fn mock_minio_peak(delay: std::time::Duration) -> (String, Arc<Mutex<Vec<(String, Vec<u8>)>>>, Arc<AtomicUsize>) {
    let (now, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let peak_out = peak.clone();
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = lis.local_addr().unwrap().to_string();
    let puts = Arc::new(Mutex::new(vec![]));
    let p = puts.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = lis.accept().await.unwrap();
            let (p, now, peak) = (p.clone(), now.clone(), peak.clone());
            tokio::spawn(async move {
                let mut buf = vec![];
                loop {
                    let mut c = [0u8; 65536];
                    let n = s.read(&mut c).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&c[..n]);
                    let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
                    let head = String::from_utf8_lossy(&buf[..split]).to_lowercase();
                    let len = head
                        .split("content-length: ")
                        .nth(1)
                        .and_then(|v| v.split("\r\n").next()?.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if buf.len() < split + 4 + len {
                        continue;
                    }
                    let path = head.lines().next().unwrap().split_whitespace().nth(1).unwrap().to_string();
                    p.lock().unwrap().push((path, buf[split + 4..split + 4 + len].to_vec()));
                    let n = now.fetch_add(1, SeqCst) + 1;
                    peak.fetch_max(n, SeqCst);
                    tokio::time::sleep(delay).await;
                    now.fetch_sub(1, SeqCst);
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                    return;
                }
            });
        }
    });
    (addr, puts, peak_out)
}

/// Mock MinIO serving GET for the given objects ("/bucket/key" -> bytes); 404 otherwise.
pub async fn mock_minio_objects(objects: Vec<(String, Vec<u8>)>) -> String {
    mock_minio_objects_slow(objects, std::time::Duration::ZERO).await
}

/// `mock_minio_objects` that takes `delay` to serve each GET (a cold clip download).
pub async fn mock_minio_objects_slow(objects: Vec<(String, Vec<u8>)>, delay: std::time::Duration) -> String {
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = lis.local_addr().unwrap().to_string();
    let objects = Arc::new(objects);
    tokio::spawn(async move {
        loop {
            let (mut s, _) = lis.accept().await.unwrap();
            let objects = objects.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let path = String::from_utf8_lossy(&buf[..n])
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1).map(String::from))
                    .unwrap_or_default();
                tokio::time::sleep(delay).await;
                match objects.iter().find(|(p, _)| *p == path) {
                    Some((_, body)) => {
                        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                        let _ = s.write_all(head.as_bytes()).await;
                        let _ = s.write_all(body).await;
                    }
                    None => {
                        let _ = s.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                    }
                }
            });
        }
    });
    addr
}

/// The slice of Dograh's schema campaigns use (types as Dograh has them: enum states, json documents).
pub const CAMPAIGN_SCHEMA: &str = r#"
    CREATE TYPE campaign_state AS ENUM ('created', 'running', 'paused', 'completed', 'failed');
    CREATE TYPE queued_run_state AS ENUM ('queued', 'processing', 'processed', 'failed');
    CREATE TABLE organization_configurations (id serial PRIMARY KEY, organization_id bigint, key text, value jsonb);
    CREATE TABLE organizations (id bigint PRIMARY KEY, billing_mode text, billing_rate_per_min_inr numeric, wallet_balance_inr numeric, credit_limit_inr numeric);
    CREATE TABLE workflows (id serial PRIMARY KEY, user_id int, organization_id int, released_definition_id int, template_context_variables jsonb, call_disposition_codes json);
    CREATE TABLE workflow_definitions (id serial PRIMARY KEY, workflow_id int, workflow_json jsonb, template_context_variables jsonb, workflow_configurations jsonb, is_current bool);
    CREATE TABLE campaigns (id serial PRIMARY KEY, organization_id int, workflow_id int, state campaign_state, rate_limit_per_second int DEFAULT 1,
        retry_config json, orchestrator_metadata json, processed_rows int DEFAULT 0, failed_rows int DEFAULT 0, completed_at timestamptz);
    CREATE TABLE queued_runs (id serial PRIMARY KEY, campaign_id int, source_uuid text, context_variables json, state queued_run_state DEFAULT 'queued',
        retry_count int DEFAULT 0, parent_queued_run_id int, scheduled_for timestamptz, retry_reason text, created_at timestamptz DEFAULT now(),
        processed_at timestamptz, UNIQUE (campaign_id, source_uuid, retry_count));
    CREATE TABLE workflow_runs (id bigserial PRIMARY KEY, name text, workflow_id int, definition_id bigint, mode text, call_type text, state text,
        is_completed bool, usage_info json, cost_info json, initial_context json, gathered_context json, logs json, annotations json,
        created_at timestamptz, recording_url text, transcript_url text, storage_backend text, campaign_id int, queued_run_id int);
"#;

/// Captures the log lines of calls whose id starts with `cap-` (or `vaani-sip-`, a SIP call), so a test can assert on what the engine logged (its `event`
/// and fields). The subscriber is global and installed once; other tests are unaffected.
pub mod logs {
    use std::{collections::BTreeMap, fmt::Debug, sync::Mutex, sync::Once};
    use tracing::{
        Event, Subscriber,
        field::{Field, Visit},
    };
    use tracing_subscriber::{Layer, layer::Context, layer::SubscriberExt, util::SubscriberInitExt};

    pub type Logged = BTreeMap<String, String>;
    static EVENTS: Mutex<Vec<Logged>> = Mutex::new(Vec::new());

    #[derive(Default)]
    struct Fields(Logged);
    impl Visit for Fields {
        fn record_debug(&mut self, f: &Field, v: &dyn Debug) {
            self.0.insert(f.name().into(), format!("{v:?}"));
        }
        fn record_str(&mut self, f: &Field, v: &str) {
            self.0.insert(f.name().into(), v.into());
        }
    }

    struct Capture;
    impl<S: Subscriber> Layer<S> for Capture {
        fn on_event(&self, e: &Event<'_>, _: Context<'_, S>) {
            let mut v = Fields::default();
            e.record(&mut v);
            let sip = v.0.get("event").is_some_and(|e| e.starts_with("sip."));
            if sip || v.0.get("call_id").is_some_and(|c| c.starts_with("cap-") || c.starts_with("vaani-sip-")) {
                EVENTS.lock().unwrap().push(v.0);
            }
        }
    }

    pub fn install() {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| {
            let _ = tracing_subscriber::registry().with(Capture).try_init();
        });
    }

    /// The captured lines of `call_id`.
    pub fn of(call_id: &str) -> Vec<Logged> {
        EVENTS.lock().unwrap().iter().filter(|l| l.get("call_id").map(String::as_str) == Some(call_id)).cloned().collect()
    }

    /// The captured lines whose `event` is `event` and whose `field` is `value`.
    pub fn with(event: &str, field: &str, value: &str) -> Vec<Logged> {
        let is = |l: &Logged, k: &str, v: &str| l.get(k).map(String::as_str) == Some(v);
        EVENTS.lock().unwrap().iter().filter(|l| is(l, "event", event) && is(l, field, value)).cloned().collect()
    }

    /// The captured line of `call_id` whose `event` is `event`, once it has been logged (waits up to 5 s).
    pub async fn wait_for(call_id: &str, event: &str) -> Logged {
        for _ in 0..200 {
            if let Some(l) = of(call_id).into_iter().find(|l| l.get("event").map(String::as_str) == Some(event)) {
                return l;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("{call_id}: no {event} line was logged; got {:?}", of(call_id));
    }
}
