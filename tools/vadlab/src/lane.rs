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
    talker::{GateMode, Talker, TalkerGate, Verdict},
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
/// The talker gate's clamp, production's defaults (BARGE_IN_TALKER_FLOOR_DBFS, BARGE_IN_TALKER_CEILING_DBFS).
const TALKER_FLOOR_DB: f32 = -38.0;
const TALKER_CEILING_DB: f32 = -22.0;
/// As the engine's handler: a speech run is judged on its last 400 ms, from 200 ms before the VAD's votes began.
const PAUSE_LEAD: Duration = Duration::from_millis(200);
const PAUSE_SPAN: Duration = Duration::from_millis(400);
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
    /// If set, the engine's talker gate (BARGE_IN_TALKER_DB): speech more than this many dB below your own voice doesn't
    /// stop the agent. Your voice is learned from your Space presses (the engine learns it from answers given while the
    /// agent is silent, which the lab, always "talking", has none of).
    #[serde(default)]
    pub talker_db: Option<f32>,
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
    /// Speech runs the talker gate kept from stopping the agent; `_real` of them with Space held (your voice ignored).
    pub talker_blocked: u64,
    pub talker_blocked_real: u64,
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
    /// Your voice's level (learned from Space presses) and the frames' levels, when the talker gate is on.
    pub talker: Talker,
    talker_gate: Option<TalkerGate>,
    run_start: Option<Instant>,
    /// This speech run was already counted as ignored.
    blocked_run: bool,
    /// Set on the lane the page picked for TinyASR: its gate's output becomes utterances (`take_utterance`).
    pub asr: Option<crate::asr::Assembler>,
    ready: Option<crate::asr::Utterance>,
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
        let talker_gate =
            cfg.talker_db.map(|offset_db| TalkerGate { mode: GateMode::On, offset_db, floor_db: TALKER_FLOOR_DB, ceiling_db: TALKER_CEILING_DB });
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
            talker: Talker::new(),
            talker_gate,
            run_start: None,
            blocked_run: false,
            asr: None,
            ready: None,
        }
    }

    /// One 20 ms frame; `label` = the spacebar is down (really speaking). Returns [highest hop probability, the
    /// frame's loudness in dBFS, paused, the line's background in dBFS, the talker gate's threshold in dBFS (-100: none)]
    /// for the display, and pushes pause/resume events.
    pub fn frame(&mut self, pcm: &[i16], label: bool, lane: usize, events: &mut Vec<Value>) -> [f32; 5] {
        let now = self.t0 + FRAME_INTERVAL * self.idx;
        self.idx += 1;
        if self.talker_gate.is_some() {
            // The raw line, as the engine measures it (before any RNNoise).
            let mut raw: Frame = [0; crate::media::FRAME_SIZE];
            for (d, s) in raw.chunks_exact_mut(2).zip(pcm) {
                d.copy_from_slice(&s.to_le_bytes());
            }
            self.talker.frame(now, &raw);
        }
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
                    // Your voice: what the talker gate compares everything else with.
                    if self.talker_gate.is_some()
                        && let Some(level) = self.talker.level(start, now)
                    {
                        self.talker.learn(level);
                    }
                }
            }
            (None, false) => {}
        }

        match self.paused_at {
            None => {
                self.run = if detected { self.run + 1 } else { 0 };
                if self.run == 0 {
                    self.run_start = None;
                    self.blocked_run = false;
                } else if self.run == 1 {
                    self.run_start = Some(now);
                }
                if self.run >= self.min_run && self.talker_blocks(now, label) {
                    // Background by its level: the reply plays on; judged again on the next frame of the run.
                } else if self.run >= self.min_run {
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

        let threshold = match (self.talker_gate, self.talker.reference()) {
            (Some(g), Some(r)) => (r - g.offset_db).clamp(g.floor_db, g.ceiling_db),
            _ => -100.0,
        };
        let why = self.gate.cfg().voiced(self.last_speech, now, &frame);
        let mut sent = Vec::new();
        let collect = self.asr.is_some();
        let opened = self.gate.frame(&frame, why, now, &mut |f| {
            if collect {
                sent.push(*f);
            }
        });
        if let Some(u) = self.asr.as_mut().and_then(|a| a.push(opened, &sent)) {
            self.ready = Some(u);
        }
        [pmax, dbfs(&samples), self.paused_at.is_some() as u8 as f32, self.vad.background(), threshold]
    }

    /// With the talker gate on: whether this speech run is too far below your voice to stop the agent (the engine's
    /// `talker_blocks_pause`: its last 400 ms, counted once per run). No learned voice yet: nothing is blocked.
    fn talker_blocks(&mut self, now: Instant, label: bool) -> bool {
        let Some(gate) = self.talker_gate else { return false };
        let from = self.run_start.map(|s| s.checked_sub(PAUSE_LEAD).unwrap_or(s)).unwrap_or(now);
        let Some(level) = self.talker.level(from.max(now.checked_sub(PAUSE_SPAN).unwrap_or(now)), now) else { return false };
        if !matches!(self.talker.verdict(level, &gate), Verdict::Block { .. }) {
            return false;
        }
        if !self.blocked_run {
            self.blocked_run = true;
            self.stats.talker_blocked += 1;
            self.stats.talker_blocked_real += (label || self.last_label.is_some_and(|l| now - l <= LABEL_SLACK)) as u64;
        }
        true
    }

    /// The utterance this lane's gate just ended, when the lane is picked for TinyASR.
    pub fn take_utterance(&mut self) -> Option<crate::asr::Utterance> {
        self.ready.take()
    }

    /// The utterance still open at the end of the audio.
    pub fn finish_utterance(&mut self) -> Option<crate::asr::Utterance> {
        self.asr.as_mut().and_then(crate::asr::Assembler::finish)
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
            "talker_blocked": s.talker_blocked,
            "talker_blocked_real": s.talker_blocked_real,
            "talker_ref_db": self.talker.reference(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(floor_db: Option<f32>, min_ms: u32) -> LaneCfg {
        LaneCfg { name: String::new(), model: "test".into(), thr: 0.5, floor_db, snr_db: None, min_ms, rnnoise: false, talker_db: None }
    }

    fn gated() -> LaneCfg {
        LaneCfg { talker_db: Some(12.0), ..cfg(None, 200) }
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
    fn a_lane_chosen_for_tinyasr_hands_out_what_its_gate_sends() {
        let mut ev = vec![];
        // The floor makes the two lanes' verdicts differ: 300 (~-41 dBFS) is speech to one, not to the other.
        let (mut open, mut strict, mut idle) = (lane(cfg(None, 200)), lane(cfg(Some(-35.0), 200)), lane(cfg(None, 200)));
        open.asr = Some(crate::asr::Assembler::default());
        strict.asr = Some(crate::asr::Assembler::default());
        let mut got = [vec![], vec![], vec![]];
        for (level, frames) in [(0, 100), (300, 50), (0, 100)] {
            for _ in 0..frames {
                for (i, l) in [&mut open, &mut strict, &mut idle].into_iter().enumerate() {
                    l.frame(&[level; 320], false, 0, &mut ev);
                    got[i].extend(l.take_utterance());
                }
            }
        }
        assert_eq!(got[0].len(), 1, "the soft second is one utterance to the lane that hears it");
        let secs = got[0][0].pcm.len() as f64 / 16000.0;
        assert!((2.6..=2.8).contains(&secs), "1 s pre-roll + 1 s + 0.7 s hangover, got {secs}");
        assert!(got[1].is_empty(), "under the floor: the strict lane's gate never opens on it");
        assert!(got[2].is_empty() && idle.asr.is_none(), "a lane not chosen for TinyASR hands out nothing");
    }

    #[test]
    fn the_talker_gate_ignores_speech_well_below_your_learned_voice() {
        let (mut l, mut ev) = (lane(gated()), vec![]);
        // Your voice, Space held: ~-12 dBFS, learned when the press ends. Threshold -12 - 12 = -24 dBFS.
        feed(&mut l, 8000, true, 50, &mut ev);
        feed(&mut l, 0, false, 100, &mut ev);
        assert_eq!((l.stats.pauses, l.stats.caught), (1, 1), "your own speech still stops the agent");
        assert!(l.talker.reference().is_some_and(|r| (r - -12.3).abs() < 1.0), "learned {:?}", l.talker.reference());

        // Someone nearby, ~-30 dBFS, no Space: 18 dB below you, so the reply plays on.
        feed(&mut l, 1000, false, 50, &mut ev);
        feed(&mut l, 0, false, 100, &mut ev);
        assert_eq!((l.stats.pauses, l.stats.false_pauses, l.stats.talker_blocked), (1, 0, 1), "one run ignored, once");

        // Loud speech without Space still stops it (a false stop: the gate only judges level).
        feed(&mut l, 8000, false, 30, &mut ev);
        assert_eq!((l.stats.pauses, l.stats.false_pauses), (2, 1));
        let th = l.frame(&[8000; 320], false, 0, &mut ev)[4];
        assert!((th - -24.3).abs() < 1.0, "the threshold drawn on the chart: {th}");
    }

    #[test]
    fn before_your_first_press_the_talker_gate_blocks_nothing() {
        let (mut l, mut ev) = (lane(gated()), vec![]);
        feed(&mut l, 1000, false, 50, &mut ev);
        assert_eq!((l.stats.pauses, l.stats.talker_blocked), (1, 0), "no reference yet: as in the engine, it passes");
        assert_eq!(l.frame(&[0; 320], false, 0, &mut ev)[4], -100.0, "no threshold to draw");
    }

    #[test]
    fn every_model_runs() {
        let mut ev = vec![];
        for m in ["e12", "e20", "silero"] {
            let mut l = Lane::new(LaneCfg { name: m.into(), model: m.into(), thr: 0.5, floor_db: None, snr_db: None, min_ms: 200, rnnoise: true, talker_db: None });
            feed(&mut l, 0, false, 30, &mut ev);
            assert_eq!(l.stats.hops, 30 * 320 / 256, "{m}");
        }
    }
}
