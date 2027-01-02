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
    /// Where `level` sorts a span's frame levels: asked on every frame while background speech runs over a reply, so it
    /// must not allocate (invariant 3).
    scratch: [f32; RING],
}

impl Default for Talker {
    fn default() -> Self {
        Self::new()
    }
}

impl Talker {
    pub fn new() -> Self {
        Self { frames: VecDeque::with_capacity(RING), learned: VecDeque::with_capacity(LEARNED), scratch: [0.0; RING] }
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
    pub fn level(&mut self, from: Instant, to: Instant) -> Option<f32> {
        let mut n = 0;
        for (slot, (_, d)) in self.scratch.iter_mut().zip(self.frames.iter().filter(|(t, _)| *t >= from && *t <= to)) {
            *slot = *d;
            n += 1;
        }
        span_level(&mut self.scratch[..n])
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
        let margin_db = level - threshold(reference, gate);
        if margin_db < 0.0 { Verdict::Block { margin_db } } else { Verdict::Pass { margin_db } }
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.frames.capacity()
    }
}

/// Below this level a candidate is background: `offset_db` under the caller's level, clamped.
fn threshold(reference: f32, gate: &TalkerGate) -> f32 {
    (reference - gate.offset_db).clamp(gate.floor_db, gate.ceiling_db)
}

/// A span's level from its frame levels (reordered): the 90th percentile, or None with fewer than 5 frames.
fn span_level(v: &mut [f32]) -> Option<f32> {
    (v.len() >= MIN_FRAMES).then(|| percentile(v, SPAN_PCT))
}

/// A stretch of a caller-only recording, labelled by hand for the lab: `caller`, or what else spoke (`tv`, `person`,
/// `echo`, `noise`), and whether the agent was speaking over it.
pub struct LabelledSpan {
    pub start_ms: u64,
    pub end_ms: u64,
    pub label: String,
    pub agent_speaking: bool,
}

/// One setting of the gate, replayed: of the spans over the agent, how many background ones it blocks and how many of
/// the caller's it misses; `worst_margin_db` is the smallest safety margin over all of them (negative = a wrong verdict).
#[derive(Debug, PartialEq)]
pub struct SimRow {
    pub offset_db: f32,
    pub ref_pct: f32,
    pub gain_db: f32,
    pub blocked_background: usize,
    pub background: usize,
    pub missed_caller: usize,
    pub caller: usize,
    pub worst_margin_db: f32,
}

/// The gate's floor and ceiling the lab replays with (the defaults of `BARGE_IN_TALKER_FLOOR_DBFS` / `_CEILING_DBFS`).
const SIM_FLOOR_DB: f32 = -38.0;
const SIM_CEILING_DB: f32 = -22.0;

/// The talker gate replayed on a labelled caller-only recording (16 kHz), with the engine's own level and threshold:
/// the caller's level is learned from caller spans said while the agent was silent, and every span over the agent is
/// judged. `gain_db` moves background spans up and caller spans down by that much (a closer TV, a softer caller).
/// Rows go gain by gain, then percentile, then offset; none without a learned caller span.
pub fn simulate(pcm: &[i16], spans: &[LabelledSpan], offsets: &[f32], pcts: &[f32], gains: &[f32]) -> Vec<SimRow> {
    let frame_db: Vec<f32> = pcm.chunks_exact(320).map(crate::vad::dbfs).collect();
    let level_of = |s: &LabelledSpan, shift: f32| {
        let a = ((s.start_ms / 20) as usize).min(frame_db.len());
        let b = ((s.end_ms / 20) as usize).clamp(a, frame_db.len());
        let mut v: Vec<f32> = frame_db[a..b].iter().map(|d| d + shift).collect();
        span_level(&mut v)
    };
    let shift = |s: &LabelledSpan, gain: f32| if s.label == "caller" { -gain } else { gain };
    let mut rows = Vec::new();
    for &gain in gains {
        let mut talker = Talker::new();
        for s in spans.iter().filter(|s| s.label == "caller" && !s.agent_speaking) {
            if let Some(level) = level_of(s, shift(s, gain)) {
                talker.learn(level);
            }
        }
        for &pct in pcts {
            let Some(reference) = talker.reference_pct(pct) else { return Vec::new() };
            for &offset_db in offsets {
                let gate = TalkerGate { mode: GateMode::On, offset_db, floor_db: SIM_FLOOR_DB, ceiling_db: SIM_CEILING_DB };
                let th = threshold(reference, &gate);
                let mut row = SimRow {
                    offset_db,
                    ref_pct: pct,
                    gain_db: gain,
                    blocked_background: 0,
                    background: 0,
                    missed_caller: 0,
                    caller: 0,
                    worst_margin_db: f32::INFINITY,
                };
                for s in spans.iter().filter(|s| s.agent_speaking) {
                    let Some(level) = level_of(s, shift(s, gain)) else { continue };
                    let margin = level - th;
                    if s.label == "caller" {
                        row.caller += 1;
                        row.missed_caller += usize::from(margin < 0.0);
                        row.worst_margin_db = row.worst_margin_db.min(margin);
                    } else {
                        row.background += 1;
                        row.blocked_background += usize::from(margin < 0.0);
                        row.worst_margin_db = row.worst_margin_db.min(-margin);
                    }
                }
                rows.push(row);
            }
        }
    }
    rows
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

    /// `ms` of 16 kHz audio at a constant level.
    fn audio(db: f32, ms: usize) -> Vec<i16> {
        vec![amp(db); ms * 16]
    }

    fn span(start_ms: u64, end_ms: u64, label: &str, agent_speaking: bool) -> LabelledSpan {
        LabelledSpan { start_ms, end_ms, label: label.into(), agent_speaking }
    }

    #[test]
    fn simulate_counts_blocks_and_misses() {
        // 0-1 s and 1-2 s: the caller while the agent listens (learned); 2-3 s: the caller over the agent;
        // 3-4 s and 4-5 s: a TV over the agent.
        let mut pcm = audio(-12.0, 3_000);
        pcm.extend(audio(-28.0, 2_000));
        let spans = [
            span(0, 1_000, "caller", false),
            span(1_000, 2_000, "caller", false),
            span(2_000, 3_000, "caller", true),
            span(3_000, 4_000, "tv", true),
            span(4_000, 5_000, "tv", true),
        ];
        let rows = simulate(&pcm, &spans, &[12.0], &[50.0], &[0.0, 10.0]);
        assert_eq!(rows.len(), 2);
        let r0 = &rows[0];
        assert_eq!((r0.gain_db, r0.blocked_background, r0.background, r0.missed_caller, r0.caller), (0.0, 2, 2, 0, 1));
        assert!(r0.worst_margin_db > 3.0, "4 dB clear on the TV's side, 12 on the caller's: {}", r0.worst_margin_db);
        // A TV 10 dB closer and a caller 10 dB softer: the TV at -18 passes, the caller still does.
        let r10 = &rows[1];
        assert_eq!((r10.gain_db, r10.blocked_background, r10.missed_caller), (10.0, 0, 0));
        assert!(r10.worst_margin_db < 0.0, "a TV passing is a wrong verdict");
    }

    #[test]
    fn simulate_without_a_learned_turn_has_no_rows() {
        let pcm = audio(-28.0, 1_000);
        assert!(simulate(&pcm, &[span(0, 1_000, "tv", true)], &[12.0], &[50.0], &[0.0]).is_empty());
    }

    #[test]
    fn a_level_allocates_nothing() {
        // Asked on every frame while background speech runs over a reply (`speaking.rs`): invariant 3.
        let (mut t, t0) = (Talker::new(), Instant::now());
        feed(&mut t, t0, 0, RING as u32, -20.0);
        let before = crate::alloc_count::allocations();
        let l = t.level(t0, t0 + Duration::from_secs(10));
        assert_eq!(crate::alloc_count::allocations(), before, "level() allocated");
        assert!(l.is_some_and(|l| (l - -20.0).abs() < 0.5), "{l:?}");
    }

    #[test]
    fn the_ring_never_allocates_after_new() {
        let (mut t, t0) = (Talker::new(), Instant::now());
        let cap = t.capacity();
        feed(&mut t, t0, 0, 1_000, -20.0);
        assert_eq!(t.capacity(), cap, "no allocation per frame (invariant 3)");
    }
}
