//! Calibrates the barge-in VAD threshold for earshot 2.0 against earshot 1.2 (production until Dec 9) by replaying call
//! recordings through the production vote detector (`vad.rs`) and STT gate (`sttgate.rs`). Not a unit test:
//!
//!   VADCAL_DIR=/path/to/wavs cargo test --release -p vaani-agent vadcal -- --ignored --nocapture
//!
//! Optional: VADCAL_REF (1.2's threshold, 0.65), STT_PREROLL_MS (1000), STT_HANGOVER_MS (700), STT_GATE_RMS_FLOOR (400),
//! BARGE_IN_MIN_SPEECH_MS (200) -- set them as in production's `.env`.
//!
//! The recordings are Vaani's own: 16 kHz mono PCM16 with the caller AND the agent mixed in, so the agent's speech
//! counts as speech for both models. Compare the rows with each other, not with production's absolute figures.
//! "Onsets" are speech runs long enough to pause a reply (then one per burst, until 1.2 s without a speech hop).

use super::{
    sttgate::{GateConfig, SttGate},
    vad::{BargeInDetector, HOP, VoteDetector},
};
use crate::media::{FRAME_INTERVAL, FRAME_SIZE, Frame};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const THRESHOLDS: [f32; 10] = [0.50, 0.55, 0.60, 0.65, 0.70, 0.75, 0.80, 0.85, 0.90, 0.95];
/// A pause ends after this long without speech (handler/mod.rs `FALSE_INTERRUPTION`); only then can another one start.
const REARM: Duration = Duration::from_millis(1200);
const SAMPLES_PER_FRAME: usize = FRAME_SIZE / 2;

#[derive(Default)]
struct Row {
    hops: u64,
    speech_hops: u64,
    onsets: u64,
    frames: u64,
    sent: u64,
    /// Hops this row calls speech and the reference (1.2) doesn't, and the reverse.
    extra: u64,
    missed: u64,
}

/// The samples of a 16 kHz mono PCM16 WAV; `None` for any other format.
fn parse_wav(b: &[u8]) -> Option<Vec<i16>> {
    let u16le = |i: usize| u16::from_le_bytes([b[i], b[i + 1]]);
    let u32le = |i: usize| u32::from_le_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]]);
    if b.len() < 12 || &b[0..4] != b"RIFF" || &b[8..12] != b"WAVE" {
        return None;
    }
    let (mut i, mut fmt_ok) = (12, false);
    while i + 8 <= b.len() {
        let (id, n, body) = (&b[i..i + 4], u32le(i + 4) as usize, i + 8);
        if id == b"fmt " && body + 16 <= b.len() {
            fmt_ok = u16le(body) == 1 && u16le(body + 2) == 1 && u32le(body + 4) == 16_000 && u16le(body + 14) == 16;
        } else if id == b"data" {
            let end = body.saturating_add(n).min(b.len());
            return fmt_ok.then(|| b[body..end].chunks_exact(2).map(|c| i16::from_le_bytes([c[0], c[1]])).collect());
        }
        i = body.saturating_add(n + (n & 1));
    }
    None
}

/// Replays one recording at threshold `t` over the per-hop probabilities `p`, as production would see it.
fn replay(samples: &[i16], p: &Arc<Vec<f32>>, t: f32, reference: (&[f32], f32), gate_cfg: GateConfig, min_run: usize, row: &mut Row) {
    let (pp, mut k) = (p.clone(), 0usize);
    let mut vad = VoteDetector::new(Box::new(move |_| {
        let s = pp[k] >= t;
        k += 1;
        s
    }));
    let t0 = Instant::now();
    let mut gate = SttGate::new(gate_cfg, t0);
    let (mut last_speech, mut run, mut armed) = (None, 0usize, true);
    for (i, chunk) in samples.chunks_exact(SAMPLES_PER_FRAME).enumerate() {
        let mut frame: Frame = [0; FRAME_SIZE];
        for (d, s) in frame.chunks_exact_mut(2).zip(chunk) {
            d.copy_from_slice(&s.to_le_bytes());
        }
        let now = t0 + FRAME_INTERVAL * i as u32;
        let detected = vad.detect(&frame);
        // The hops this frame completed: hop h covers samples [h*HOP, (h+1)*HOP).
        for h in SAMPLES_PER_FRAME * i / HOP..SAMPLES_PER_FRAME * (i + 1) / HOP {
            let (speech, ref_speech) = (p[h] >= t, reference.0[h] >= reference.1);
            row.hops += 1;
            row.speech_hops += speech as u64;
            row.extra += (speech && !ref_speech) as u64;
            row.missed += (ref_speech && !speech) as u64;
            if speech {
                last_speech = Some(now);
            }
        }
        if !armed && last_speech.is_none_or(|l| now - l >= REARM) {
            armed = true;
        }
        run = if detected { run + 1 } else { 0 };
        if armed && run >= min_run {
            row.onsets += 1;
            armed = false;
            run = 0;
            vad.reset();
        }
        gate.frame(&frame, gate.cfg().voiced(last_speech, now, &frame), now, &mut |_| {});
        row.frames += 1;
    }
    row.sent += gate.sent_frames;
}

fn env_or(key: &str, default: f64) -> f64 {
    std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[test]
#[ignore]
fn vadcal() {
    let dir = std::env::var("VADCAL_DIR").expect("VADCAL_DIR: a folder of call recordings (.wav)");
    let ref_t = env_or("VADCAL_REF", 0.65) as f32;
    let ms = |key, d| Duration::from_millis(env_or(key, d) as u64);
    let gate_cfg = GateConfig {
        preroll: ms("STT_PREROLL_MS", 1000.0),
        hangover: ms("STT_HANGOVER_MS", 700.0),
        rms_floor: env_or("STT_GATE_RMS_FLOOR", 400.0),
    };
    // The handler pauses once a run has lasted BARGE_IN_MIN_SPEECH_MS, timed from its first frame: 200 ms = the 11th frame.
    let min_run = (env_or("BARGE_IN_MIN_SPEECH_MS", 200.0) / 20.0) as usize + 1;

    let mut paths: Vec<_> = std::fs::read_dir(&dir)
        .expect("VADCAL_DIR readable")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x.eq_ignore_ascii_case("wav")))
        .collect();
    paths.sort();
    let (mut reference, mut rows) = (Row::default(), THRESHOLDS.map(|_| Row::default()));
    let (mut used, mut skipped) = (0, vec![]);
    for path in &paths {
        let Some(samples) = std::fs::read(path).ok().and_then(|b| parse_wav(&b)) else {
            skipped.push(path.display().to_string());
            continue;
        };
        used += 1;
        // A fresh detector per recording, as per call in production.
        let mut d1 = earshot1::Detector::default_boxed();
        let p1: Arc<Vec<f32>> = Arc::new(samples.chunks_exact(HOP).map(|h| d1.predict_i16(h)).collect());
        let mut d2 = earshot::Detector::default();
        let p2: Arc<Vec<f32>> = Arc::new(samples.chunks_exact(HOP).map(|h| d2.predict(h).as_f32()).collect());
        replay(&samples, &p1, ref_t, (&p1, ref_t), gate_cfg, min_run, &mut reference);
        for (t, row) in THRESHOLDS.iter().zip(rows.iter_mut()) {
            replay(&samples, &p2, *t, (&p1, ref_t), gate_cfg, min_run, row);
        }
    }
    assert!(used > 0, "no 16 kHz mono PCM16 .wav in {dir} (skipped {})", skipped.len());

    let minutes = reference.frames as f64 * 0.02 / 60.0;
    let pct = |a: u64, b: u64| 100.0 * a as f64 / b.max(1) as f64;
    println!("\n{used} recordings, {minutes:.1} min of audio; skipped {}: {skipped:?}", skipped.len());
    println!(
        "gate: preroll {:?}, hangover {:?}, rms floor {}; pause after {min_run} detected frames\n",
        gate_cfg.preroll, gate_cfg.hangover, gate_cfg.rms_floor
    );
    println!("model  thr   speech hops  onsets/min  gate sent  speech where 1.2 heard none  silence where 1.2 heard speech");
    let line = |name: &str, t: f32, r: &Row| {
        println!(
            "{name:5}  {t:.2}  {:10.1}%  {:10.2}  {:8.1}%  {:26.1}%  {:30.1}%",
            pct(r.speech_hops, r.hops),
            r.onsets as f64 / minutes,
            pct(r.sent, r.frames),
            pct(r.extra, r.hops),
            pct(r.missed, r.hops)
        )
    };
    line("1.2", ref_t, &reference);
    for (t, r) in THRESHOLDS.iter().zip(&rows) {
        line("2.0", *t, r);
    }
    let closest = |f: &dyn Fn(&Row) -> f64| {
        let want = f(&reference);
        THRESHOLDS.iter().zip(&rows).min_by(|a, b| (f(a.1) - want).abs().total_cmp(&(f(b.1) - want).abs())).map(|(t, _)| *t).unwrap()
    };
    println!(
        "\n2.0 closest to 1.2 @ {ref_t:.2}: by onsets (pauses) {:.2}, by gate sent (STT seconds) {:.2}, by speech hops {:.2}",
        closest(&|r| r.onsets as f64),
        closest(&|r| pct(r.sent, r.frames)),
        closest(&|r| pct(r.speech_hops, r.hops))
    );
}

#[test]
fn parses_the_recorders_wav_and_rejects_other_formats() {
    let pcm: Vec<u8> = [1i16, -2, 300].iter().flat_map(|s| s.to_le_bytes()).collect();
    assert_eq!(parse_wav(&super::recorder::wav(&pcm)), Some(vec![1, -2, 300]));
    let mut stereo = super::recorder::wav(&pcm);
    stereo[22] = 2; // channels
    assert_eq!(parse_wav(&stereo), None);
    assert_eq!(parse_wav(b"not a wav"), None);
}
