//! vadlab: talk into the laptop mic and watch several barge-in detector setups judge the same audio live.
//!
//!   cd tools/vadlab && cargo run --release      then open http://localhost:8790 (Chrome or Edge)
//!
//! The detector code is the engine's own (src/agent/vad.rs and sttgate.rs, compiled in here unchanged).

#[path = "../../../src/agent/vad.rs"]
mod vad;
#[path = "../../../src/agent/sttgate.rs"]
#[allow(dead_code)] // the engine's file; the lab doesn't use all of it
mod sttgate;
mod dsp;
mod lane;

/// What vad.rs and sttgate.rs use from the engine's media module (src/media/mod.rs), with the same values.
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
use lane::{Lane, Model};
use serde_json::{Value, json};
use std::sync::atomic::Ordering::Relaxed;

const ADDR: &str = "127.0.0.1:8790";
/// One frame on the wire: a label byte (1 = spacebar down) and 320 LE PCM16 samples at 16 kHz.
const WIRE_FRAME: usize = 1 + 640;

fn earshot1() -> Model {
    let mut d = earshot1::Detector::default_boxed();
    Box::new(move |h| d.predict_i16(h))
}

fn earshot2() -> Model {
    let mut d = earshot::Detector::default();
    Box::new(move |h| d.predict(h).as_f32())
}

/// The lanes, all fed the same audio. Thresholds can be changed live from the page.
fn lanes(thr: &[f32]) -> Vec<Lane> {
    let t = |i: usize, d: f32| thr.get(i).copied().unwrap_or(d);
    vec![
        Lane::new("earshot 1.2 (until Dec 9)", t(0, 0.65), earshot1(), false),
        Lane::new("earshot 2.0 (production)", t(1, 0.65), earshot2(), false),
        Lane::new("earshot 2.0, other threshold", t(2, 0.75), earshot2(), false),
        Lane::new("RNNoise -> earshot 2.0", t(3, 0.65), earshot2(), true),
    ]
}

async fn session(mut ws: WebSocket) {
    let mut lanes = lanes(&[]);
    let mut phone = dsp::PhoneLine::new();
    let mut phone_on = true;
    let mut pcm = vec![0i16; 320];
    while let Some(Ok(msg)) = ws.recv().await {
        match msg {
            Message::Text(t) => {
                let Ok(cmd) = serde_json::from_str::<Value>(t.as_str()) else { continue };
                if let Some(on) = cmd["phone"].as_bool() {
                    phone_on = on;
                }
                if let Some(thr) = cmd["thr"].as_array() {
                    for (l, v) in lanes.iter().zip(thr) {
                        if let Some(v) = v.as_f64() {
                            l.thr.store((v as f32).to_bits(), Relaxed);
                        }
                    }
                }
                if cmd["reset"].as_bool() == Some(true) {
                    let thr: Vec<f32> = lanes.iter().map(Lane::threshold).collect();
                    lanes = self::lanes(&thr);
                    phone = dsp::PhoneLine::new();
                }
                let stats: Vec<Value> = lanes.iter().map(Lane::stats_json).collect();
                if ws.send(Message::Text(json!({"st": stats}).to_string().into())).await.is_err() {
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
                    let row: Vec<[f32; 3]> = lanes.iter_mut().enumerate().map(|(i, l)| l.frame(&pcm, label, i, &mut events)).collect();
                    frames.push(row);
                    labels.push(label);
                }
                let stats: Vec<Value> = lanes.iter().map(Lane::stats_json).collect();
                let reply = json!({"f": frames, "lab": labels, "ev": events, "st": stats});
                if ws.send(Message::Text(reply.to_string().into())).await.is_err() {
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
    let app = Router::new()
        .route("/", get(|| async { Html(include_str!("../index.html")) }))
        .route("/ws", get(|ws: WebSocketUpgrade| async { ws.on_upgrade(session).into_response() }));
    let listener = tokio::net::TcpListener::bind(ADDR).await.expect("bind 127.0.0.1:8790");
    println!("vadlab: open http://localhost:8790 in Chrome or Edge");
    axum::serve(listener, app).await.expect("serve");
}
