//! One detector setup fed the audio, as if the agent were always talking: the engine's vote detector (vad.rs), its
//! pause rule (a speech run of `min_ms`, production BARGE_IN_MIN_SPEECH_MS = 200), its resume rule (1.2 s with no
//! speech hop, 10 s cap) and its STT gate (sttgate.rs). Time is the audio's own (20 ms per frame), so a burst of
//! frames over the WebSocket (or a replay faster than real time) changes nothing.
//! Unlike production, nothing from the STT (START_SPEECH, transcripts) can confirm or hold a pause: the VAD alone.

use crate::{
    dsp::Denoiser,
    media::{FRAME_INTERVAL, Frame},
    silero::{CHUNK, TinySilero},
    sttgate::{GateConfig, SttGate},
    vad::{BargeInDetector, Loudness, VoteDetector, dbfs},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const RESUME_QUIET: Duration = Duration::from_millis(1200);
const MAX_PAUSE: Duration = Duration::from_secs(10);
/// A pause counts as real if the spacebar was down within this long before it.
const LABEL_SLACK: Duration = Duration::from_millis(500);
/// A spacebar press shorter than this isn't scored.
const MIN_PRESS: Duration = Duration::from_millis(300);
/// Production's defaults (STT_PREROLL_MS, STT_HANGOVER_MS, STT_GATE_RMS_FLOOR).
const GATE: GateConfig = GateConfig { preroll: Duration::from_millis(1000), hangover: Duration::from_millis(700), rms_floor: 400.0 };

pub type Model = Box<dyn FnMut(&[i16]) -> f32 + Send>;

/// A lane's settings, as the page sends them.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct LaneCfg {
    /// The lane's title on the page.
    #[serde(default)]
    pub name: String,
    /// "e12" (earshot 1.2), "e20" (earshot 2.0) or "silero" (TinySilero).
    pub model: String,
    /// Speech if the model's probability is at least this.
    pub thr: f32,
    /// If set, a hop also has to be at least this loud (dBFS) to count as speech.
    pub floor_db: Option<f32>,
    /// If set, a hop also has to be this many dB above the line's background (the engine's VAD_MIN_SNR_DB).
    #[serde(default)]
    pub snr_db: Option<f32>,
    /// How long speech has to last before the agent pauses.
    pub min_ms: u32,
    /// RNNoise in front of the model.
    pub rnnoise: bool,
}

fn model(name: &str) -> Model {
    match name {
        "e12" => {
            let mut d = earshot1::Detector::default_boxed();
            Box::new(move |h| d.predict_i16(h))
        }
        "silero" => {
            // One prediction per 512 samples (two hops): the second hop of each pair gets it, the first keeps the last.
            let (mut s, mut buf, mut last) = (TinySilero::new(), Vec::with_capacity(CHUNK), 0.0);
            Box::new(move |h| {
                buf.extend(h.iter().map(|x| *x as f32 / 32768.0));
                if buf.len() >= CHUNK {
                    last = s.predict(&buf[..CHUNK]);
                    buf.clear();
                }
                last
            })
        }
        _ => {
            let mut d = earshot::Detector::default();
            Box::new(move |h| d.predict(h).as_f32())
        }
    }
}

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
    pub cfg: LaneCfg,
    min_run: usize,
    /// Each hop's model probability since the last frame (the verdicts come from `vad.frame_hops()`).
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
    pub fn new(cfg: LaneCfg) -> Self {
        let m = model(&cfg.model);
        Self::with_model(cfg, m)
    }

    pub fn with_model(cfg: LaneCfg, mut model: Model) -> Self {
        let probs = Arc::new(Mutex::new(Vec::new()));
        let (p, thr) = (probs.clone(), cfg.thr);
        // The engine's detector and loudness rule; only the model is the lab's choice.
        let vad = VoteDetector::new(Box::new(move |hop| {
            let prob = model(hop);
            p.lock().unwrap().push(prob);
            prob >= thr
        }))
        .with_loudness(Loudness { floor_db: cfg.floor_db, snr_db: cfg.snr_db });
        let t0 = Instant::now();
        Self {
            // The handler pauses once a run has lasted min_ms, timed from its first frame: 200 ms = the 11th frame.
            min_run: (cfg.min_ms / 20) as usize + 1,
            denoise: cfg.rnnoise.then(Denoiser::new),
            cfg,
            probs,
            vad,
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

    /// One 20 ms frame; `label` = the spacebar is down (really speaking). Returns [highest hop probability, the
    /// frame's loudness in dBFS, paused, the line's background in dBFS] for the display, and pushes pause/resume events.
    pub fn frame(&mut self, pcm: &[i16], label: bool, lane: usize, events: &mut Vec<Value>) -> [f32; 4] {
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
        let mut pmax = 0.0f32;
        for (p, hop) in self.probs.lock().unwrap().drain(..).zip(self.vad.frame_hops()) {
            pmax = pmax.max(p);
            self.stats.hops += 1;
            if hop.speech {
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
                if self.run >= self.min_run {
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
                    events.push(json!({"lane": lane, "kind": "resume", "ms": ms, "capped": capped, "real": self.paused_real, "t": self.idx}));
                }
            }
        }

        let why = self.gate.cfg().voiced(self.last_speech, now, &frame);
        self.gate.frame(&frame, why, now, &mut |_| {});
        [pmax, dbfs(&samples), self.paused_at.is_some() as u8 as f32, self.vad.background()]
    }

    pub fn stats_json(&self) -> Value {
        let s = &self.stats;
        let min = s.frames as f64 * 0.02 / 60.0;
        json!({
            "cfg": self.cfg,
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

    fn cfg(floor_db: Option<f32>, min_ms: u32) -> LaneCfg {
        LaneCfg { name: String::new(), model: "test".into(), thr: 0.5, floor_db, snr_db: None, min_ms, rnnoise: false }
    }

    /// A stand-in model: any non-silent hop is speech.
    fn lane(c: LaneCfg) -> Lane {
        Lane::with_model(c, Box::new(|h| if h.iter().any(|s| *s != 0) { 1.0 } else { 0.0 }))
    }

    fn feed(l: &mut Lane, level: i16, label: bool, frames: usize, ev: &mut Vec<Value>) {
        let pcm = [level; 320];
        for _ in 0..frames {
            l.frame(&pcm, label, 0, ev);
        }
    }

    #[test]
    fn noise_pauses_falsely_resumes_after_quiet_and_held_speech_is_caught() {
        let (mut l, mut ev) = (lane(cfg(None, 200)), vec![]);
        feed(&mut l, 0, false, 50, &mut ev);
        feed(&mut l, 8000, false, 50, &mut ev); // 1 s of "noise", no spacebar
        assert_eq!((l.stats.pauses, l.stats.false_pauses), (1, 1));
        feed(&mut l, 0, false, 100, &mut ev); // 2 s quiet: resumes 1.2 s after the last speech
        let ms = ev.iter().find(|e| e["kind"] == "resume").unwrap()["ms"].as_u64().unwrap();
        assert!((1800..=2100).contains(&ms), "paused ~0.75 s of noise + 1.2 s quiet, got {ms}");

        feed(&mut l, 8000, true, 40, &mut ev); // really speaking, spacebar down
        feed(&mut l, 0, false, 100, &mut ev);
        assert_eq!((l.stats.pauses, l.stats.false_pauses), (2, 1), "the second pause is real");
        assert_eq!((l.stats.presses, l.stats.caught), (1, 1));

        feed(&mut l, 8000, false, 600, &mut ev); // 12 s of constant noise: the 10 s cap ends it
        assert_eq!(l.stats.capped, 1);
    }

    #[test]
    fn a_loudness_floor_ignores_quiet_sound_and_min_speech_ignores_short_bursts() {
        let mut ev = vec![];
        // 300 ~ -41 dBFS: under a -35 floor, so never speech.
        let mut quiet = lane(cfg(Some(-35.0), 200));
        feed(&mut quiet, 300, false, 100, &mut ev);
        assert_eq!(quiet.stats.pauses, 0);
        feed(&mut quiet, 8000, false, 30, &mut ev); // ~ -12 dBFS: speech
        assert_eq!(quiet.stats.pauses, 1);

        // A 300 ms burst pauses at 200 ms, not at 400 ms.
        let (mut fast, mut slow) = (lane(cfg(None, 200)), lane(cfg(None, 400)));
        for l in [&mut fast, &mut slow] {
            feed(l, 8000, false, 15, &mut ev);
            feed(l, 0, false, 10, &mut ev);
        }
        assert_eq!((fast.stats.pauses, slow.stats.pauses), (1, 0));
    }

    #[test]
    fn every_model_runs() {
        let mut ev = vec![];
        for m in ["e12", "e20", "silero"] {
            let mut l = Lane::new(LaneCfg { name: m.into(), model: m.into(), thr: 0.5, floor_db: None, snr_db: None, min_ms: 200, rnnoise: true });
            feed(&mut l, 0, false, 30, &mut ev);
            assert_eq!(l.stats.hops, 30 * 320 / 256, "{m}");
        }
    }
}
