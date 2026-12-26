//! The caller's own speech level, against which background voices are judged (the talker gate).
//!
//! A handset's microphone is a few centimetres from the caller's mouth and metres from a TV, so the TV arrives much
//! quieter: on a real call (Dec 25) the caller measured −10 to −13 dBFS and the TV −28 to −41. `Talker` keeps the last
//! 4 s of caller-frame levels and learns this caller's level from turns spoken while the agent was silent; a candidate
//! (speech over the agent, or its transcript) more than `offset_db` below that level is judged background.
//! One measure for both sides: the 90th percentile of the span's 20 ms frame levels.

use crate::media::{self, Frame};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

/// How long the frame ring reaches back (a long transcript's speech start is still inside it).
const WINDOW: Duration = Duration::from_secs(4);
/// 4 s of 20 ms frames, plus a few for late frames arriving in a clump.
const RING: usize = 220;
/// The learned turns the reference is taken from.
const LEARNED: usize = 20;
/// A span with fewer frames has no level (too short to judge).
const MIN_FRAMES: usize = 5;
/// The level percentile of a span's frames.
const SPAN_PCT: f32 = 90.0;

/// `BARGE_IN_TALKER_GATE`: `Shadow` only logs what the gate would do; `On` acts on it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum GateMode {
    Shadow,
    On,
}

/// The gate's settings: background is below `reference − offset_db`, clamped between `floor_db` and `ceiling_db`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TalkerGate {
    pub mode: GateMode,
    pub offset_db: f32,
    pub floor_db: f32,
    pub ceiling_db: f32,
}

/// A candidate against the caller's level; `margin_db` is its level minus the threshold.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Verdict {
    NoReference,
    Pass { margin_db: f32 },
    Block { margin_db: f32 },
}

impl Verdict {
    pub fn label(&self) -> &'static str {
        match self {
            Verdict::NoReference => "no_ref",
            Verdict::Pass { .. } => "pass",
            Verdict::Block { .. } => "block",
        }
    }
}

pub struct Talker {
    frames: VecDeque<(Instant, f32)>,
    learned: VecDeque<f32>,
}

impl Default for Talker {
    fn default() -> Self {
        Self::new()
    }
}

impl Talker {
    pub fn new() -> Self {
        Self { frames: VecDeque::with_capacity(RING), learned: VecDeque::with_capacity(LEARNED) }
    }

    /// One caller frame (every frame, in every state): its level goes into the ring; frames over 4 s old leave it.
    pub fn frame(&mut self, at: Instant, pcm: &Frame) {
        while self.frames.front().is_some_and(|(t, _)| at.saturating_duration_since(*t) > WINDOW) || self.frames.len() >= RING {
            self.frames.pop_front();
        }
        let rms = media::rms(pcm) / 32768.0;
        let db = if rms > 0.0 { (20.0 * rms.log10()).max(-100.0) as f32 } else { -100.0 };
        self.frames.push_back((at, db));
    }

    /// The span's level: the 90th percentile of its frames' levels (None with fewer than 5 frames).
    pub fn level(&self, from: Instant, to: Instant) -> Option<f32> {
        let mut v: Vec<f32> = self.frames.iter().filter(|(t, _)| *t >= from && *t <= to).map(|(_, d)| *d).collect();
        if v.len() < MIN_FRAMES {
            return None;
        }
        Some(percentile(&mut v, SPAN_PCT))
    }

    /// A caller turn's level, from a turn spoken while the agent was silent; the last 20 are kept.
    pub fn learn(&mut self, level: f32) {
        if self.learned.len() == LEARNED {
            self.learned.pop_front();
        }
        self.learned.push_back(level);
    }

    pub fn reference_pct(&self, pct: f32) -> Option<f32> {
        if self.learned.is_empty() {
            return None;
        }
        let mut v: Vec<f32> = self.learned.iter().copied().collect();
        Some(percentile(&mut v, pct))
    }

    /// This caller's level: the median of the learned turns (one shout or one quiet turn doesn't move it).
    pub fn reference(&self) -> Option<f32> {
        self.reference_pct(50.0)
    }

    pub fn verdict(&self, level: f32, gate: &TalkerGate) -> Verdict {
        let Some(reference) = self.reference() else { return Verdict::NoReference };
        let threshold = (reference - gate.offset_db).clamp(gate.floor_db, gate.ceiling_db);
        let margin_db = level - threshold;
        if margin_db < 0.0 { Verdict::Block { margin_db } } else { Verdict::Pass { margin_db } }
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.frames.capacity()
    }
}

/// The `pct` percentile of `v`, interpolated between the two nearest values (a few learned turns still give distinct
/// percentiles); `v` is reordered and not empty. Only on a decision, never per frame.
fn percentile(v: &mut [f32], pct: f32) -> f32 {
    v.sort_by(f32::total_cmp);
    let pos = (pct / 100.0).clamp(0.0, 1.0) * (v.len() - 1) as f32;
    let (lo, hi) = (pos.floor() as usize, pos.ceil() as usize);
    v[lo] + (v[hi] - v[lo]) * (pos - lo as f32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::SILENCE;
    use std::time::{Duration, Instant};

    /// A frame of a constant level: amplitude `a` is 20·log10(a/32768) dBFS.
    fn frame(a: i16) -> Frame {
        let mut f = SILENCE;
        for c in f.chunks_exact_mut(2) {
            c.copy_from_slice(&a.to_le_bytes());
        }
        f
    }

    /// The amplitude of a level in dBFS.
    fn amp(db: f32) -> i16 {
        (32768.0 * 10f32.powf(db / 20.0)) as i16
    }

    fn gate(mode: GateMode) -> TalkerGate {
        TalkerGate { mode, offset_db: 12.0, floor_db: -38.0, ceiling_db: -22.0 }
    }

    /// `n` frames of level `db`, 20 ms apart from `t0 + start` frames in.
    fn feed(t: &mut Talker, t0: Instant, start: u32, n: u32, db: f32) {
        for i in 0..n {
            t.frame(t0 + Duration::from_millis(20 * u64::from(start + i)), &frame(amp(db)));
        }
    }

    #[test]
    fn level_is_the_90th_percentile_of_the_span() {
        let (mut t, t0) = (Talker::new(), Instant::now());
        feed(&mut t, t0, 0, 10, -60.0); // before the span
        feed(&mut t, t0, 10, 10, -40.0);
        feed(&mut t, t0, 20, 10, -12.0);
        let ms = |n: u64| t0 + Duration::from_millis(20 * n);
        let l = t.level(ms(10), ms(29)).unwrap();
        assert!((l - -12.0).abs() < 0.5, "the loud half of the span sets its level: {l}");
        let quiet = t.level(ms(10), ms(19)).unwrap();
        assert!((quiet - -40.0).abs() < 0.5, "{quiet}");
    }

    #[test]
    fn too_few_frames_have_no_level() {
        let (mut t, t0) = (Talker::new(), Instant::now());
        feed(&mut t, t0, 0, 4, -20.0);
        assert_eq!(t.level(t0, t0 + Duration::from_secs(1)), None);
    }

    #[test]
    fn the_ring_keeps_only_4_seconds() {
        let (mut t, t0) = (Talker::new(), Instant::now());
        feed(&mut t, t0, 0, 50, -10.0); // the first second
        feed(&mut t, t0, 50, 200, -50.0); // the next four
        assert_eq!(t.level(t0, t0 + Duration::from_millis(990)), None, "older than 4 s: gone");
        let l = t.level(t0, t0 + Duration::from_secs(6)).unwrap();
        assert!((l - -50.0).abs() < 0.5, "{l}");
    }

    #[test]
    fn no_reference_until_a_turn_is_learned() {
        let t = Talker::new();
        assert_eq!(t.reference(), None);
        assert_eq!(t.verdict(-28.0, &gate(GateMode::On)), Verdict::NoReference);
        assert_eq!(Verdict::NoReference.label(), "no_ref");
    }

    #[test]
    fn a_tv_15_db_below_the_caller_is_blocked() {
        let mut t = Talker::new();
        for _ in 0..3 {
            t.learn(-12.0);
        }
        let g = gate(GateMode::On);
        // threshold = -12 - 12 = -24
        assert!(matches!(t.verdict(-28.0, &g), Verdict::Block { margin_db } if (margin_db - -4.0).abs() < 0.01));
        assert!(matches!(t.verdict(-20.0, &g), Verdict::Pass { margin_db } if (margin_db - 4.0).abs() < 0.01));
        assert_eq!(t.verdict(-28.0, &g).label(), "block");
        assert_eq!(t.verdict(-20.0, &g).label(), "pass");
    }

    #[test]
    fn the_threshold_is_clamped() {
        let g = gate(GateMode::On);
        let mut loud = Talker::new();
        loud.learn(-5.0); // -17 would be the threshold: the ceiling holds it at -22
        assert!(matches!(loud.verdict(-23.0, &g), Verdict::Block { .. }));
        assert!(matches!(loud.verdict(-21.0, &g), Verdict::Pass { .. }));
        let mut quiet = Talker::new();
        quiet.learn(-30.0); // -42 would be the threshold: the floor holds it at -38
        assert!(matches!(quiet.verdict(-35.0, &g), Verdict::Pass { .. }));
        assert!(matches!(quiet.verdict(-39.0, &g), Verdict::Block { .. }));
    }

    #[test]
    fn the_reference_is_the_median_so_one_shout_doesnt_move_it() {
        let mut t = Talker::new();
        for l in [-14.0, -13.0, -12.0, -2.0] {
            t.learn(l);
        }
        let r = t.reference().unwrap();
        assert!((-13.5..=-12.0).contains(&r), "{r}");
        assert!(t.reference_pct(75.0).unwrap() > r);
    }

    #[test]
    fn only_the_last_20_turns_are_kept() {
        let mut t = Talker::new();
        for _ in 0..20 {
            t.learn(-40.0);
        }
        for _ in 0..20 {
            t.learn(-10.0);
        }
        assert_eq!(t.reference(), Some(-10.0));
    }

    #[test]
    fn the_ring_never_allocates_after_new() {
        let (mut t, t0) = (Talker::new(), Instant::now());
        let cap = t.capacity();
        feed(&mut t, t0, 0, 1_000, -20.0);
        assert_eq!(t.capacity(), cap, "no allocation per frame (invariant 3)");
    }
}
