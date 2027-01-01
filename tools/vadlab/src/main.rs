//! vadlab: talk into the laptop mic (or replay a recording) and watch several barge-in detector setups judge the
//! same audio.
//!
//!   cd tools/vadlab && cargo run --release      then open http://localhost:8790 (Chrome or Edge)
//!   cargo run --release -- offline [--log engine.log] <caller.wav or folder>...   TinyASR on call recordings
//!   cargo run --release -- score [--log engine.log] <caller.wav or folder>...     every setup on call recordings (src/score.rs)
//!   docker compose -f tools/vadlab/compose.yaml up --build     the same page from Docker (Windows or Linux), TinyASR on
//!
//! With `TINYASR_MODEL` and `TINYASR_VAD` set, a TinyASR lane transcribes each utterance the engine's STT gate would send
//! (src/asr.rs).
//!
//! The detector code is the engine's own (crates/agent/src/vad.rs and sttgate.rs, compiled in here unchanged).

mod asr;
mod dsp;
mod lane;
mod score;
mod silero;
#[path = "../../../crates/agent/src/sttgate.rs"]
#[allow(dead_code)] // the engine's file; the lab doesn't use all of it
mod sttgate;
#[path = "../../../crates/agent/src/talker.rs"]
#[allow(dead_code)] // the engine's file; the lab doesn't use all of it
mod talker;
/// talker.rs's tests count allocations with the engine's own counter.
#[cfg(test)]
#[path = "../../../crates/agent/src/alloc_count.rs"]
mod alloc_count;
#[path = "../../../crates/agent/src/vad.rs"]
#[allow(dead_code)] // the engine's file; the lab picks its own models
mod vad;

/// What vad.rs and sttgate.rs use from the engine's media module (crates/media/src/lib.rs), with the same values.
mod media {
    use std::time::Duration;
    pub const FRAME_SIZE: usize = 640;
    pub const FRAME_INTERVAL: Duration = Duration::from_millis(20);
    pub type Frame = [u8; FRAME_SIZE];
    pub const SILENCE: Frame = [0u8; FRAME_SIZE];
    /// RMS of one LE PCM16 frame, in sample units (0..32768).
    pub fn rms(pcm: &[u8]) -> f64 {
        let n = pcm.len() / 2;
        if n == 0 {
            return 0.0;
        }
        let sum: f64 = pcm.chunks_exact(2).map(|b| f64::from(i16::from_le_bytes([b[0], b[1]])).powi(2)).sum();
        (sum / n as f64).sqrt()
    }
}

use axum::{
    Router,
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::{Html, IntoResponse},
    routing::get,
};
use lane::{Lane, LaneCfg};
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};

/// TinyASR, loaded once at start (None: the lane is off); or why it couldn't load.
static ASR: OnceLock<Result<Option<Arc<asr::Asr>>, String>> = OnceLock::new();

fn asr_info() -> String {
    match ASR.get() {
        Some(Ok(Some(a))) => a.info(),
        Some(Err(e)) => format!("TinyASR failed to load: {e}"),
        _ => "TinyASR off: start vadlab with TINYASR_MODEL and TINYASR_VAD set (see src/asr.rs)".into(),
    }
}

/// A decoding thread for one session: utterances in, results out, one at a time (so decode times don't share a core).
fn decoder(asr: Arc<asr::Asr>) -> (std::sync::mpsc::Sender<asr::Utterance>, tokio::sync::mpsc::UnboundedReceiver<asr::Decoded>) {
    let (tx, rx) = std::sync::mpsc::channel::<asr::Utterance>();
    let (out, results) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for u in rx {
            if out.send(asr.transcribe(&u)).is_err() {
                return;
            }
        }
    });
    (tx, results)
}

/// Where the page is served; `VADLAB_ADDR` overrides it (`0.0.0.0:8790` inside Docker, see compose.yaml).
const ADDR: &str = "127.0.0.1:8790";
/// One frame on the wire: a label byte (1 = spacebar down) and 320 LE PCM16 samples at 16 kHz.
const WIRE_FRAME: usize = 1 + 640;

/// The lanes a session starts with; the page can change any of them.
fn defaults() -> Vec<LaneCfg> {
    let c = |name: &str, model: &str, thr, floor_db, snr_db, min_ms| LaneCfg {
        name: name.into(),
        model: model.into(),
        thr,
        floor_db,
        snr_db,
        min_ms,
        rnnoise: false,
        talker_db: None,
    };
    let gated = LaneCfg { talker_db: Some(12.0), ..c("Candidate: production + talker gate", "e20", 0.65, None, None, 200) };
    vec![
        c("Before Dec 9 (Earshot 1.2)", "e12", 0.65, None, None, 200),
        c("Production now (Earshot 2.0)", "e20", 0.65, None, None, 200),
        c("Production, stricter", "e20", 0.85, None, None, 200),
        c("Candidate: 1.2 + loudness floor", "e12", 0.65, Some(-40.0), None, 300),
        c("Candidate: 1.2 + gap over background", "e12", 0.65, None, Some(12.0), 300),
        c("TinySilero (fixed)", "silero", 0.5, None, None, 200),
        gated,
    ]
}

async fn reply(ws: &mut WebSocket, v: Value) -> bool {
    ws.send(Message::Text(v.to_string().into())).await.is_ok()
}

/// TinyASR's cut follows lane `pick` (None: production's own VAD, `asr::Utterances`): that lane gets an assembler,
/// kept if it already has one; every other lane has none. Only while TinyASR is on (`on`).
fn attach_asr(lanes: &mut [Lane], pick: Option<usize>, on: bool) {
    for (i, l) in lanes.iter_mut().enumerate() {
        l.asr = if on && pick == Some(i) { l.asr.take().or_else(|| Some(asr::Assembler::default())) } else { None };
    }
}

async fn session(mut ws: WebSocket) {
    let mut lanes: Vec<Lane> = defaults().into_iter().map(Lane::new).collect();
    let mut phone = dsp::PhoneLine::new();
    let mut phone_on = true;
    let mut pcm = vec![0i16; 320];
    let mut cut = asr::Utterances::default();
    // Which lane TinyASR's cut follows (None: production's settings).
    let mut asr_lane: Option<usize> = None;
    let (to_asr, mut from_asr) = match ASR.get() {
        Some(Ok(Some(a))) => {
            let (tx, rx) = decoder(a.clone());
            (Some(tx), rx)
        }
        _ => (None, tokio::sync::mpsc::unbounded_channel().1),
    };
    loop {
        let msg = tokio::select! {
            m = ws.recv() => match m { Some(Ok(m)) => m, _ => return },
            Some(d) = from_asr.recv() => {
                if !reply(&mut ws, json!({"asr": d})).await {
                    return;
                }
                continue;
            }
        };
        match msg {
            Message::Text(t) => {
                let Ok(cmd) = serde_json::from_str::<Value>(t.as_str()) else { continue };
                if let Some(on) = cmd["phone"].as_bool() {
                    phone_on = on;
                }
                // {"asr_lane": 2} or {"asr_lane": null}: which VAD cuts the speech TinyASR transcribes.
                if let Some(v) = cmd.get("asr_lane") {
                    asr_lane = v.as_u64().map(|i| i as usize).filter(|i| *i < lanes.len());
                    cut = asr::Utterances::default();
                    for l in lanes.iter_mut() {
                        l.asr = None; // a fresh cut: nothing half-heard carries over
                    }
                }
                // A changed setting restarts that lane (its scores belong to one setup).
                if let (Some(i), Ok(cfg)) = (cmd["set"].as_u64(), serde_json::from_value::<LaneCfg>(cmd["cfg"].clone()))
                    && let Some(l) = lanes.get_mut(i as usize)
                {
                    *l = Lane::new(cfg);
                }
                if cmd["reset"].as_bool() == Some(true) {
                    lanes = lanes.iter().map(|l| Lane::new(l.cfg.clone())).collect();
                    phone = dsp::PhoneLine::new();
                    cut = asr::Utterances::default();
                }
                if cmd["defaults"].as_bool() == Some(true) {
                    lanes = defaults().into_iter().map(Lane::new).collect();
                }
                attach_asr(&mut lanes, asr_lane, to_asr.is_some());
                // The end of a replay or of the mic: transcribe what is still open.
                if cmd["flush"].as_bool() == Some(true)
                    && let Some(tx) = &to_asr
                    && let Some(u) = match asr_lane {
                        Some(i) => lanes.get_mut(i).and_then(Lane::finish_utterance),
                        None => cut.finish(),
                    }
                {
                    let _ = tx.send(u);
                }
                let stats: Vec<Value> = lanes.iter().map(Lane::stats_json).collect();
                let reply_json = json!({"st": stats, "phone": phone_on, "asr_info": asr_info(), "asr_on": to_asr.is_some(), "asr_lane": asr_lane});
                if !reply(&mut ws, reply_json).await {
                    return;
                }
            }
            Message::Binary(b) => {
                let (mut frames, mut labels, mut events) = (vec![], vec![], vec![]);
                for chunk in b.chunks_exact(WIRE_FRAME) {
                    let label = chunk[0] == 1;
                    for (s, b) in pcm.iter_mut().zip(chunk[1..].chunks_exact(2)) {
                        *s = i16::from_le_bytes([b[0], b[1]]);
                    }
                    if phone_on {
                        phone.process(&mut pcm);
                    }
                    let row: Vec<[f32; 5]> = lanes.iter_mut().enumerate().map(|(i, l)| l.frame(&pcm, label, i, &mut events)).collect();
                    if let Some(tx) = &to_asr
                        && let Some(u) = match asr_lane {
                            Some(i) => lanes.get_mut(i).and_then(Lane::take_utterance),
                            None => cut.frame(&pcm),
                        }
                    {
                        let _ = tx.send(u);
                    }
                    frames.push(row);
                    labels.push(label);
                }
                let stats: Vec<Value> = lanes.iter().map(Lane::stats_json).collect();
                if !reply(&mut ws, json!({"f": frames, "lab": labels, "ev": events, "st": stats})).await {
                    return;
                }
            }
            Message::Close(_) => return,
            _ => {}
        }
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("offline") {
        if let Err(e) = asr::offline(&args[2..]) {
            eprintln!("vadlab offline: {e}");
            std::process::exit(1);
        }
        return;
    }
    if args.get(1).map(String::as_str) == Some("score") {
        if let Err(e) = score::score(&args[2..]) {
            eprintln!("vadlab score: {e}");
            std::process::exit(1);
        }
        return;
    }
    let _ = ASR.set(asr::Asr::from_env().map(|a| a.map(Arc::new)));
    println!("{}", asr_info());
    let app = Router::new()
        .route("/", get(|| async { Html(include_str!("../index.html")) }))
        .route("/ws", get(|ws: WebSocketUpgrade| async { ws.on_upgrade(session).into_response() }));
    let addr = std::env::var("VADLAB_ADDR").unwrap_or_else(|_| ADDR.into());
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap_or_else(|e| panic!("bind {addr}: {e} (is vadlab already running?)"));
    println!("vadlab: open http://localhost:8790 in Chrome or Edge");
    axum::serve(listener, app).await.expect("serve");
}
