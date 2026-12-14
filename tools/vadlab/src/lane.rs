//! One detector setup fed the live audio, as if the agent were always talking: the engine's vote detector (vad.rs),
//! its pause rule (BARGE_IN_MIN_SPEECH 200 ms), its resume rule (1.2 s with no speech hop, 10 s cap) and its STT gate
//! (sttgate.rs). Time is the audio's own (20 ms per frame), so a burst of frames over the WebSocket changes nothing.
//! Unlike production, nothing from the STT (START_SPEECH, transcripts) can confirm or hold a pause: the VAD alone.

use crate::{
    dsp::Denoiser,
    media::{FRAME_INTERVAL, Frame},
    sttgate::{GateConfig, SttGate},
    vad::{BargeInDetector, VoteDetector},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// The handler pauses once a run has lasted 200 ms, timed from its first frame: the 11th frame.
const MIN_RUN: usize = 11;
const RESUME_QUIET: Duration = Duration::from_millis(1200);
const MAX_PAUSE: Duration = Duration::from_secs(10);
/// A pause counts as real if the spacebar was down within this long before it.
const LABEL_SLACK: Duration = Duration::from_millis(500);
/// A spacebar press shorter than this isn't scored.
const MIN_PRESS: Duration = Duration::from_millis(300);
/// Production's defaults (STT_PREROLL_MS, STT_HANGOVER_MS, STT_GATE_RMS_FLOOR).
const GATE: GateConfig = GateConfig { preroll: Duration::from_millis(1000), hangover: Duration::from_millis(700), rms_floor: 400.0 };

pub type Model = Box<dyn FnMut(&[i16]) -> f32 + Send>;

#[derive(Default)]
pub struct Stats {
    pub frames: u64,
    pub hops: u64,
    pub speech_hops: u64,
    pub pauses: u64,
    pub false_pauses: u64,
    pub false_pause_ms: u64,
    pub capped: u64,
    pub longest_ms: u64,
    pub presses: u64,
    pub caught: u64,
}

pub struct Lane {
    pub name: &'static str,
    pub thr: Arc<AtomicU32>,
    probs: Arc<Mutex<Vec<f32>>>,
    vad: VoteDetector,
    denoise: Option<Denoiser>,
    gate: SttGate,
    t0: Instant,
    idx: u32,
    last_speech: Option<Instant>,
    run: usize,
    paused_at: Option<Instant>,
    paused_real: bool,
    last_label: Option<Instant>,
    press: Option<(Instant, bool)>, // start, a pause was on during it
    pub stats: Stats,
}

impl Lane {
    pub fn new(name: &'static str, threshold: f32, mut model: Model, denoise: bool) -> Self {
        let thr = Arc::new(AtomicU32::new(threshold.to_bits()));
        let probs = Arc::new(Mutex::new(Vec::new()));
        let (t, p) = (thr.clone(), probs.clone());
        let vad = VoteDetector::new(Box::new(move |hop| {
            let prob = model(hop);
            p.lock().unwrap().push(prob);
            prob >= f32::from_bits(t.load(Relaxed))
        }));
        let t0 = Instant::now();
        Self {
            name,
            thr,
            probs,
            vad,
            denoise: denoise.then(Denoiser::new),
            gate: SttGate::new(GATE, t0),
            t0,
            idx: 0,
            last_speech: None,
            run: 0,
            paused_at: None,
            paused_real: false,
            last_label: None,
            press: None,
            stats: Stats::default(),
        }
    }

    pub fn threshold(&self) -> f32 {
        f32::from_bits(self.thr.load(Relaxed))
    }

    /// One 20 ms frame; `label` = the spacebar is down (really speaking). Returns [highest hop probability, voted
    /// speech, paused] for the display, and pushes pause/resume events.
    pub fn frame(&mut self, pcm: &[i16], label: bool, lane: usize, events: &mut Vec<Value>) -> [f32; 3] {
        let now = self.t0 + FRAME_INTERVAL * self.idx;
        self.idx += 1;
        let mut samples = pcm.to_vec();
        if let Some(d) = self.denoise.as_mut() {
            d.process(&mut samples);
        }
        let mut frame: Frame = [0; crate::media::FRAME_SIZE];
        for (d, s) in frame.chunks_exact_mut(2).zip(&samples) {
            d.copy_from_slice(&s.to_le_bytes());
        }

        let detected = self.vad.detect(&frame);
        let t = self.threshold();
        let mut pmax = 0.0f32;
        for p in self.probs.lock().unwrap().drain(..) {
            pmax = pmax.max(p);
            self.stats.hops += 1;
            if p >= t {
                self.stats.speech_hops += 1;
                self.last_speech = Some(now);
            }
        }
        self.stats.frames += 1;

        if label {
            self.last_label = Some(now);
        }
        match (self.press, label) {
            (None, true) => self.press = Some((now, self.paused_at.is_some())),
            (Some((start, covered)), true) => self.press = Some((start, covered || self.paused_at.is_some())),
            (Some((start, covered)), false) => {
                self.press = None;
                if now - start >= MIN_PRESS {
                    self.stats.presses += 1;
                    self.stats.caught += covered as u64;
                }
            }
            (None, false) => {}
        }

        match self.paused_at {
            None => {
                self.run = if detected { self.run + 1 } else { 0 };
                if self.run >= MIN_RUN {
                    let real = self.last_label.is_some_and(|l| now - l <= LABEL_SLACK);
                    self.paused_at = Some(now);
                    self.paused_real = real;
                    self.run = 0;
                    self.vad.reset();
                    self.stats.pauses += 1;
                    self.stats.false_pauses += !real as u64;
                    if let Some((s, _)) = self.press {
                        self.press = Some((s, true));
                    }
                    events.push(json!({"lane": lane, "kind": "pause", "real": real, "t": self.idx}));
                }
            }
            Some(at) => {
                let quiet_since = self.last_speech.filter(|l| *l > at).unwrap_or(at);
                let capped = now - at >= MAX_PAUSE;
                if now - quiet_since >= RESUME_QUIET || capped {
                    let ms = (now - at).as_millis() as u64;
                    self.stats.longest_ms = self.stats.longest_ms.max(ms);
                    self.stats.capped += capped as u64;
                    if !self.paused_real {
                        self.stats.false_pause_ms += ms;
                    }
                    self.paused_at = None;
                    self.run = 0;
                    events.push(json!({"lane": lane, "kind": "resume", "ms": ms, "capped": capped, "t": self.idx}));
                }
            }
        }

        let why = self.gate.cfg().voiced(self.last_speech, now, &frame);
        self.gate.frame(&frame, why, now, &mut |_| {});
        [pmax, detected as u8 as f32, self.paused_at.is_some() as u8 as f32]
    }

    pub fn stats_json(&self) -> Value {
        let s = &self.stats;
        let min = s.frames as f64 * 0.02 / 60.0;
        json!({
            "name": self.name,
            "threshold": self.threshold(),
            "minutes": min,
            "pauses": s.pauses,
            "false_pauses": s.false_pauses,
            "false_per_min": if min > 0.0 { s.false_pauses as f64 / min } else { 0.0 },
            "false_dead_air_s": s.false_pause_ms as f64 / 1000.0,
            "capped": s.capped,
            "longest_ms": s.longest_ms,
            "presses": s.presses,
            "caught": s.caught,
            "speech_pct": 100.0 * s.speech_hops as f64 / s.hops.max(1) as f64,
            "gate_pct": 100.0 * self.gate.sent_frames as f64 / s.frames.max(1) as f64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stand-in model: loud hops are speech.
    fn lane() -> Lane {
        Lane::new("test", 0.5, Box::new(|h| if h.iter().all(|s| s.abs() > 1000) { 1.0 } else { 0.0 }), false)
    }

    fn feed(l: &mut Lane, loud: bool, label: bool, frames: usize, ev: &mut Vec<Value>) {
        let pcm = [if loud { 8000i16 } else { 0 }; 320];
        for _ in 0..frames {
            l.frame(&pcm, label, 0, ev);
        }
    }

    #[test]
    fn noise_pauses_falsely_resumes_after_quiet_and_held_speech_is_caught() {
        let (mut l, mut ev) = (lane(), vec![]);
        feed(&mut l, false, false, 50, &mut ev);
        feed(&mut l, true, false, 50, &mut ev); // 1 s of "noise", no spacebar
        assert_eq!((l.stats.pauses, l.stats.false_pauses), (1, 1));
        feed(&mut l, false, false, 100, &mut ev); // 2 s quiet: resumes 1.2 s after the last speech
        assert_eq!(ev.iter().filter(|e| e["kind"] == "resume").count(), 1);
        let ms = ev.iter().find(|e| e["kind"] == "resume").unwrap()["ms"].as_u64().unwrap();
        assert!((1800..=2100).contains(&ms), "paused ~0.75 s of noise + 1.2 s quiet, got {ms}");

        feed(&mut l, true, true, 40, &mut ev); // really speaking, spacebar down
        feed(&mut l, false, false, 100, &mut ev);
        assert_eq!((l.stats.pauses, l.stats.false_pauses), (2, 1), "the second pause is real");
        assert_eq!((l.stats.presses, l.stats.caught), (1, 1));

        feed(&mut l, true, false, 600, &mut ev); // 12 s of constant noise: the 10 s cap ends it
        assert_eq!(l.stats.capped, 1);
    }
}
