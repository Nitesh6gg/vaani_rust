//! Barge-in detection: the Earshot VAD (pure Rust, 16ms hops) with the same
//! vote window as the Go server's TEN VAD detector. Runs locally on the inbound
//! audio because it must react within a fraction of a second; the STT only
//! produces a transcript once the caller pauses, and that transcript then
//! confirms or dismisses the interruption.
//!
//! An optional loudness rule (VAD_MIN_DBFS, VAD_MIN_SNR_DB) can veto a hop the
//! model calls speech: a caller speaks into the handset, well above their room,
//! while voices behind them reach the line much closer to its background.

use crate::media::Frame;
use std::{str::FromStr, time::Instant};

/// Earshot's analysis hop: 256 samples = 16ms at 16kHz. It does not divide the
/// 20ms media frame (320 samples), so samples carry over between frames.
pub const HOP: usize = 256;
/// A hop votes; `VOTES` of the last `HISTORY` hops must say "speech".
const HISTORY: usize = 5;
const VOTES: usize = 3;

/// The background follows quieter hops fast (~0.15 s) and louder ones slowly
/// (~8 s), so it sits near the quiet between words: a caller's speech barely
/// moves it, a noisier room is learned within seconds.
// ponytail: asymmetric smoothing, not full minimum statistics; switch if the logs show long babble dragging it up.
const BG_FALL: f32 = 0.1;
const BG_RISE: f32 = 0.002;
/// Digital silence (a gap, a muted line) doesn't drag the background below this.
const BG_MIN_DB: f32 = -70.0;

pub trait BargeInDetector: Send {
    /// One 20ms LE PCM16 frame -> does the caller count as speaking right now?
    fn detect(&mut self, pcm: &Frame) -> bool;
    /// Clears the vote window (on pausing a reply, so stale votes don't re-trigger).
    fn reset(&mut self);
    /// When a hop last came back as speech (any single hop, not the window).
    fn last_speech_at(&self) -> Option<Instant>;
    /// The loudest speech hop in the vote window and the line's background, in dBFS (for the logs).
    fn levels(&self) -> (f32, f32);
}

/// Verdict for one hop of samples; injectable so the voting is testable.
pub type HopFn = Box<dyn FnMut(&[i16]) -> bool + Send>;

/// The model judging each hop (VAD_MODEL).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VadModel {
    /// Earshot 2.0, in production since Dec 9.
    #[default]
    Earshot2,
    /// Earshot 1.2, the model before: fewer false stops in the office lab at the same threshold.
    Earshot12,
}

impl FromStr for VadModel {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "earshot2" => Ok(Self::Earshot2),
            "earshot12" => Ok(Self::Earshot12),
            _ => Err(format!("VAD_MODEL={s:?}: expected earshot2 or earshot12")),
        }
    }
}

/// A hop the model calls speech must also be at least `floor_db` loud and/or
/// `snr_db` above the line's background (both dBFS / dB; `None` = off).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Loudness {
    pub floor_db: Option<f32>,
    pub snr_db: Option<f32>,
}

impl Loudness {
    pub fn passes(&self, db: f32, background: f32) -> bool {
        self.floor_db.is_none_or(|f| db >= f) && self.snr_db.is_none_or(|m| db >= background + m)
    }
}

/// Loudness of samples in dBFS (0 = full scale; -100 for silence).
pub fn dbfs(pcm: &[i16]) -> f32 {
    let sum: f64 = pcm.iter().map(|s| f64::from(*s).powi(2)).sum();
    let rms = (sum / pcm.len().max(1) as f64).sqrt() / 32768.0;
    if rms > 0.0 { (20.0 * rms.log10()).max(-100.0) as f32 } else { -100.0 }
}

/// One hop of the last frame: its loudness and the final verdict (model and loudness rule).
#[derive(Clone, Copy, Debug, Default)]
#[allow(dead_code)] // tools/vadlab reads the fields
pub struct Hop {
    pub db: f32,
    pub speech: bool,
}

pub struct VoteDetector {
    hop: HopFn,
    rule: Loudness,
    carry: Vec<i16>,
    history: [bool; HISTORY],
    hop_db: [f32; HISTORY],
    idx: usize,
    last_speech: Option<Instant>,
    background: Option<f32>,
    /// The last frame's hops: 320 samples plus < 256 carried make at most two.
    frame_hops: [Hop; 2],
    n_frame_hops: usize,
}

impl VoteDetector {
    pub fn new(hop: HopFn) -> Self {
        Self {
            hop,
            rule: Loudness::default(),
            carry: Vec::with_capacity(HOP + 320),
            history: [false; HISTORY],
            hop_db: [-100.0; HISTORY],
            idx: 0,
            last_speech: None,
            background: None,
            frame_hops: [Hop::default(); 2],
            n_frame_hops: 0,
        }
    }

    /// The production detector: `threshold` in 0..1 (0.5 is Earshot's default).
    pub fn earshot(model: VadModel, threshold: f32) -> Self {
        match model {
            VadModel::Earshot2 => {
                let mut det = Box::new(earshot::Detector::default());
                Self::new(Box::new(move |hop| det.predict(hop).as_f32() >= threshold))
            }
            VadModel::Earshot12 => {
                let mut det = earshot1::Detector::default_boxed();
                Self::new(Box::new(move |hop| det.predict_i16(hop) >= threshold))
            }
        }
    }

    pub fn with_loudness(mut self, rule: Loudness) -> Self {
        self.rule = rule;
        self
    }

    /// The line's background level in dBFS (-100 before any audio).
    pub fn background(&self) -> f32 {
        self.background.unwrap_or(-100.0)
    }

    /// The hops the last `detect` judged (zero to two).
    #[allow(dead_code)] // tools/vadlab draws them
    pub fn frame_hops(&self) -> &[Hop] {
        &self.frame_hops[..self.n_frame_hops]
    }
}

impl BargeInDetector for VoteDetector {
    fn detect(&mut self, pcm: &Frame) -> bool {
        self.carry.extend(pcm.chunks_exact(2).map(|b| i16::from_le_bytes([b[0], b[1]])));
        self.n_frame_hops = 0;
        let mut start = 0;
        while self.carry.len() - start >= HOP {
            let samples = &self.carry[start..start + HOP];
            let db = dbfs(samples);
            let bg = self.background.map_or(db, |b| b + (db - b) * if db < b { BG_FALL } else { BG_RISE }).max(BG_MIN_DB);
            self.background = Some(bg);
            // The model first: it keeps state across hops and must hear every one.
            let speech = (self.hop)(samples) && self.rule.passes(db, bg);
            self.history[self.idx] = speech;
            self.hop_db[self.idx] = db;
            self.idx = (self.idx + 1) % HISTORY;
            if speech {
                self.last_speech = Some(Instant::now());
            }
            if self.n_frame_hops < self.frame_hops.len() {
                self.frame_hops[self.n_frame_hops] = Hop { db, speech };
                self.n_frame_hops += 1;
            }
            start += HOP;
        }
        self.carry.drain(..start);
        self.history.iter().filter(|s| **s).count() >= VOTES
    }

    fn reset(&mut self) {
        self.history = [false; HISTORY];
        self.idx = 0;
    }

    fn last_speech_at(&self) -> Option<Instant> {
        self.last_speech
    }

    fn levels(&self) -> (f32, f32) {
        let speech_db = self.history.iter().zip(&self.hop_db).filter(|(s, _)| **s).map(|(_, d)| *d).fold(-100.0, f32::max);
        (speech_db, self.background())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::SILENCE;

    fn level(v: i16) -> Frame {
        let mut f = SILENCE;
        for c in f.chunks_exact_mut(2) {
            c.copy_from_slice(&v.to_le_bytes());
        }
        f
    }

    fn loud() -> Frame {
        level(8000)
    }

    /// Fake hop verdict: loud samples are speech.
    fn energy() -> VoteDetector {
        VoteDetector::new(Box::new(|h| h.iter().all(|s| s.abs() > 1000)))
    }

    #[test]
    fn votes_need_three_speech_hops_and_hops_straddle_frames() {
        let mut d = energy();
        // 320 samples/frame, 256/hop: frame 1 -> 1 hop, frame 2 -> 1 hop (64 carried), ...
        assert!(!d.detect(&loud())); // 1 vote
        assert!(!d.detect(&loud())); // 2 votes
        assert!(d.detect(&loud())); // 3-4 votes -> speech
        assert!(d.last_speech_at().is_some());
        d.reset();
        assert!(!d.detect(&SILENCE));
    }

    #[test]
    fn single_click_is_not_speech() {
        let mut d = energy();
        assert!(!d.detect(&loud()));
        for _ in 0..10 {
            assert!(!d.detect(&SILENCE));
        }
    }

    #[test]
    fn earshot_runs_and_calls_silence_silence() {
        for m in [VadModel::Earshot2, VadModel::Earshot12] {
            let mut d = VoteDetector::earshot(m, 0.5);
            for _ in 0..50 {
                assert!(!d.detect(&SILENCE), "{m:?}");
            }
        }
    }

    #[test]
    fn the_loudness_rule_vetoes_speech_near_the_background() {
        // 1500 (-27 dBFS) and 16000 (-6 dBFS) are both "speech" to the fake model; 16000 is 21 dB above 1500.
        let rule = Loudness { floor_db: None, snr_db: Some(15.0) };
        let (mut plain, mut gated) = (energy(), energy().with_loudness(rule));
        let mut heard = (false, false);
        for _ in 0..100 {
            heard.0 |= plain.detect(&level(1500));
            heard.1 |= gated.detect(&level(1500));
        }
        assert_eq!(heard, (true, false), "steady sound is the background: only the plain detector calls it speech");
        assert!((gated.background() + 26.8).abs() < 0.5, "background {}", gated.background());
        assert!((0..4).any(|_| gated.detect(&level(16000))), "a voice well above the background passes");
        let (speech, bg) = gated.levels();
        assert!((speech + 6.2).abs() < 0.5 && bg < -26.0, "levels {speech} / {bg}");
        assert_eq!(gated.frame_hops().len(), 1);

        let mut floor = energy().with_loudness(Loudness { floor_db: Some(-20.0), snr_db: None });
        assert!(!(0..10).any(|_| floor.detect(&level(1500))), "under the floor");
    }

    #[test]
    fn digital_silence_does_not_sink_the_background() {
        let mut d = energy();
        for _ in 0..100 {
            d.detect(&SILENCE);
        }
        assert_eq!(d.background(), BG_MIN_DB);
        assert_eq!(d.levels().0, -100.0, "no speech hop in the window");
    }
}
