//! TinyASR (Telegram) on what production would send Sarvam: the engine's own VAD and STT gate (vad.rs, sttgate.rs)
//! cut the caller's audio into utterances, and each utterance is transcribed once it ends ("finished-utterance"
//! mode: ~23x real time a core on x86, Dec 31; the live streaming mode re-decodes the open sentence and costs ~10x
//! more). The engine acts only on final transcripts, so nothing needs the partial text.
//!
//! Model files (unpacked, from huggingface.co/TelegramMessenger/TinyASR, Apache-2.0): `TINYASR_MODEL` (e.g.
//! `hi-mr-ur.tzf`) and `TINYASR_VAD` (`silero_vad.onnx`); `TINYASR_LANG` (default `hi`), `TINYASR_BEAM` (default 4).
//! The `tinyasr` crate 0.1.0 is GPL-3.0: fine in this lab, which is never shipped; not linkable into the engine as is.

use crate::{
    media::{FRAME_INTERVAL, FRAME_SIZE, Frame},
    sttgate::{GateConfig, SttGate},
    vad::{BargeInDetector, Loudness, VadModel, VoteDetector},
};
use serde::Serialize;
use std::time::{Duration, Instant};

/// Production's gate (STT_PREROLL_MS, STT_HANGOVER_MS, STT_GATE_RMS_FLOOR) and VAD (Earshot 2.0 @ 0.65, VAD_MIN_DBFS -45).
const GATE: GateConfig = GateConfig { preroll: Duration::from_millis(1000), hangover: Duration::from_millis(700), rms_floor: 400.0 };
const VAD_THRESHOLD: f32 = 0.65;
const FLOOR_DB: f32 = -45.0;
/// A gate held open longer than this (steady noise) is cut, so a result still comes out.
const MAX_UTTERANCE: usize = 30 * 50;

/// One stretch of audio the gate sent, pre-roll and hangover included: what Sarvam would transcribe.
pub struct Utterance {
    /// Where it starts, in seconds of the audio.
    pub start_s: f64,
    pub pcm: Vec<i16>,
}

/// Utterances from what an STT gate sends, one frame's output at a time: a new one when the gate opens, ended when it
/// closes (or sends only keepalive silence). Fed by `Utterances` (production's VAD) or by the lane the page picks.
#[derive(Default)]
pub struct Assembler {
    idx: u32,
    cur: Option<Utterance>,
    /// Frames the gate sent, keepalive silence included (what Sarvam bills).
    pub sent_frames: u64,
}

impl Assembler {
    /// One frame's gate output: whether the gate `opened` on it and the frames it `sent`. Returns the utterance that
    /// ended on it, if one did.
    pub fn push(&mut self, opened: bool, sent: &[Frame]) -> Option<Utterance> {
        self.idx += 1;
        self.sent_frames += sent.len() as u64;
        let mut ended = None;
        if opened {
            // The gate sends its pre-roll and this frame: a new utterance starts that many frames back.
            ended = self.cur.take();
            let start = f64::from(self.idx) * 0.02 - sent.len() as f64 * 0.02;
            self.cur = Some(Utterance { start_s: start.max(0.0), pcm: Vec::with_capacity(sent.len() * 320 * 4) });
        } else if sent.len() != 1 {
            // Open, the gate sends exactly one frame; none (closed) or five (keepalive silence) means no utterance.
            ended = self.cur.take();
        }
        if let Some(u) = self.cur.as_mut() {
            for f in sent {
                u.pcm.extend(f.chunks_exact(2).map(|b| i16::from_le_bytes([b[0], b[1]])));
            }
            if u.pcm.len() >= MAX_UTTERANCE * 320 {
                ended = self.cur.take();
            }
        }
        ended
    }

    /// The utterance still open at the end of the audio.
    pub fn finish(&mut self) -> Option<Utterance> {
        self.cur.take()
    }
}

/// The engine's VAD and STT gate, fed 20 ms frames; hands out each utterance when the gate closes.
pub struct Utterances {
    vad: VoteDetector,
    gate: SttGate,
    t0: Instant,
    idx: u32,
    last_speech: Option<Instant>,
    asm: Assembler,
}

impl Default for Utterances {
    fn default() -> Self {
        let vad =
            VoteDetector::earshot(VadModel::Earshot2, VAD_THRESHOLD).with_loudness(Loudness { floor_db: Some(FLOOR_DB), snr_db: None });
        Self::with_vad(vad)
    }
}

impl Utterances {
    fn with_vad(vad: VoteDetector) -> Self {
        let t0 = Instant::now();
        Self { vad, gate: SttGate::new(GATE, t0), t0, idx: 0, last_speech: None, asm: Assembler::default() }
    }

    /// Frames the gate sent, keepalive silence included (what Sarvam bills).
    pub fn sent_frames(&self) -> u64 {
        self.asm.sent_frames
    }

    /// One 20 ms frame (320 samples). Returns the utterance that ended on it, if one did.
    pub fn frame(&mut self, pcm: &[i16]) -> Option<Utterance> {
        let now = self.t0 + FRAME_INTERVAL * self.idx;
        self.idx += 1;
        let mut frame: Frame = [0; FRAME_SIZE];
        for (d, s) in frame.chunks_exact_mut(2).zip(pcm) {
            d.copy_from_slice(&s.to_le_bytes());
        }
        self.vad.detect(&frame);
        if self.vad.frame_hops().iter().any(|h| h.speech) {
            self.last_speech = Some(now);
        }
        let why = self.gate.cfg().voiced(self.last_speech, now, &frame);
        let mut sent: Vec<Frame> = Vec::new();
        let opened = self.gate.frame(&frame, why, now, &mut |f| sent.push(*f));
        self.asm.push(opened, &sent)
    }

    /// The utterance still open at the end of the audio.
    pub fn finish(&mut self) -> Option<Utterance> {
        self.asm.finish()
    }
}

/// A transcribed utterance, as the page and the offline report show it.
#[derive(Clone, Debug, Serialize)]
pub struct Decoded {
    pub start_s: f64,
    pub audio_s: f64,
    pub decode_ms: f64,
    pub text: String,
}

pub struct Asr {
    models: tinyasr::Models,
    pub lang: String,
    pub beam: usize,
}

impl Asr {
    /// From `TINYASR_MODEL` / `TINYASR_VAD`; `Ok(None)` when `TINYASR_MODEL` isn't set (the lane is off).
    pub fn from_env() -> Result<Option<Asr>, String> {
        let Ok(model) = std::env::var("TINYASR_MODEL") else { return Ok(None) };
        let vad = std::env::var("TINYASR_VAD").map_err(|_| "TINYASR_VAD (silero_vad.onnx) must be set with TINYASR_MODEL".to_string())?;
        let read = |p: &str| std::fs::read(p).map_err(|e| format!("{p}: {e} (unpack the .gz first)"));
        let (asr, vad) = (read(&model)?, read(&vad)?);
        let mut models = tinyasr::Models::load(tinyasr::Files { asr: &asr, vad: &vad }).map_err(|e| format!("{model}: {e}"))?;
        // One thread an utterance, as a server running many calls would; decode time then reads as CPU time.
        models.set_threads(1);
        let lang = std::env::var("TINYASR_LANG").unwrap_or_else(|_| "hi".into());
        if !models.langs().iter().any(|l| l.eq_ignore_ascii_case(&lang)) {
            return Err(format!("TINYASR_LANG={lang}: {model} has {:?}", models.langs()));
        }
        let beam = std::env::var("TINYASR_BEAM").ok().and_then(|b| b.parse().ok()).unwrap_or(tinyasr::DEFAULT_BEAM);
        Ok(Some(Asr { models, lang, beam }))
    }

    pub fn info(&self) -> String {
        format!("TinyASR on: language {}, beam {}, 1 thread", self.lang, self.beam)
    }

    /// One finished utterance, with the time it took (one thread, so about its CPU time on an idle machine).
    pub fn transcribe(&self, u: &Utterance) -> Decoded {
        let audio: Vec<f32> = u.pcm.iter().map(|s| f32::from(*s) / 32768.0).collect();
        let t = Instant::now();
        let words: Vec<tinyasr::Word> =
            tinyasr::Transcription::new(&self.models, &audio, &[self.lang.as_str()], self.beam).flatten().collect();
        let decode_ms = t.elapsed().as_secs_f64() * 1000.0;
        let mut text = String::new();
        for w in words {
            if !text.is_empty() && !w.join {
                text.push(' ');
            }
            text.push_str(&w.text);
        }
        Decoded { start_s: u.start_s, audio_s: u.pcm.len() as f64 / 16000.0, decode_ms, text }
    }
}

// ------------------------------------------------------------------------------------------------ offline mode ---

/// `vadlab offline [--log engine.log] <caller.wav or folder>...`: every `RECORD_CALLER_DIR` recording cut into the
/// utterances the gate would send, each transcribed; with the engine's log, set beside Sarvam's transcripts of the
/// same call. Writes `tinyasr_utterances.tsv` and `tinyasr_vs_sarvam.md` in the current folder; prints a summary.
pub fn offline(args: &[String]) -> Result<(), String> {
    let asr = Asr::from_env()?.ok_or("set TINYASR_MODEL and TINYASR_VAD (see src/asr.rs)")?;
    let (log, paths) = inputs(args, "offline")?;
    let sarvam = match &log {
        Some(p) => sarvam_transcripts(&std::fs::read_to_string(p).map_err(|e| format!("{p}: {e}"))?),
        None => Default::default(),
    };
    eprintln!("{} over {} recordings", asr.info(), paths.len());

    let mut tsv = String::from("call_id\tstart_s\taudio_s\tdecode_ms\ttext\n");
    let mut md = String::from(
        "# TinyASR beside Sarvam, per call\n\nDisagreement = word edits between the two, over Sarvam's words (Sarvam is not ground truth: read both).\n\n",
    );
    let mut rows = Vec::new();
    let (mut audio_s, mut sent_s, mut decode_ms, mut n_utt, mut empty) = (0.0, 0.0, 0.0, 0usize, 0usize);
    let mut per_utt_ms = Vec::new();
    for p in &paths {
        let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
        let Some(pcm) = wav16k(&std::fs::read(p).map_err(|e| format!("{name}: {e}"))?) else {
            eprintln!("skipped {name}: not a 16 kHz 16-bit mono WAV");
            continue;
        };
        let call_id = call_id(&name);
        let mut cut = Utterances::default();
        let mut utts = Vec::new();
        for f in pcm.chunks_exact(320) {
            utts.extend(cut.frame(f));
        }
        utts.extend(cut.finish());
        let mut texts = Vec::new();
        for u in &utts {
            let d = asr.transcribe(u);
            decode_ms += d.decode_ms;
            per_utt_ms.push(d.decode_ms);
            n_utt += 1;
            empty += d.text.trim().is_empty() as usize;
            tsv.push_str(&format!(
                "{call_id}\t{:.2}\t{:.2}\t{:.0}\t{}\n",
                d.start_s,
                d.audio_s,
                d.decode_ms,
                d.text.replace(['\t', '\n'], " ")
            ));
            if !d.text.trim().is_empty() {
                texts.push(d.text);
            }
        }
        audio_s += pcm.len() as f64 / 16000.0;
        sent_s += cut.sent_frames() as f64 * 0.02;
        let ours = texts.join(" ");
        let theirs = sarvam.get(&call_id).map(|v| v.join(" "));
        md.push_str(&format!("## {call_id}\n\n- **TinyASR:** {ours}\n"));
        if let Some(s) = &theirs {
            let (e, n) = (edits(&words(s), &words(&ours)), words(s).len());
            md.push_str(&format!(
                "- **Sarvam:** {s}\n- Disagreement {:.0}% of {n} words; digits TinyASR {} / Sarvam {}\n",
                100.0 * e as f64 / n.max(1) as f64,
                digits(&ours),
                digits(s)
            ));
            rows.push((call_id.clone(), e, n));
        }
        md.push('\n');
    }
    std::fs::write("tinyasr_utterances.tsv", tsv).map_err(|e| e.to_string())?;
    std::fs::write("tinyasr_vs_sarvam.md", md).map_err(|e| e.to_string())?;

    per_utt_ms.sort_by(f64::total_cmp);
    let pct = |q: f64| per_utt_ms.get(((per_utt_ms.len() as f64 - 1.0) * q).round() as usize).copied().unwrap_or(0.0);
    let rtf = decode_ms / 1000.0 / sent_s.max(1e-9);
    let share = sent_s / audio_s.max(1e-9);
    println!(
        "| Recordings | Call audio | Sent to the STT | Utterances (empty) | Decode time | Speed, one core | Decode p50 / p95 / max | Calls a core (est.) |"
    );
    println!("|---:|---:|---:|---:|---:|---:|---:|---:|");
    println!(
        "| {} | {:.1} min | {:.1} min ({:.0}%) | {n_utt} ({empty}) | {:.1} s | {:.1}x real time | {:.0} / {:.0} / {:.0} ms | {:.0} |",
        paths.len(),
        audio_s / 60.0,
        sent_s / 60.0,
        100.0 * share,
        decode_ms / 1000.0,
        1.0 / rtf.max(1e-9),
        pct(0.5),
        pct(0.95),
        pct(1.0),
        1.0 / (rtf * share).max(1e-9)
    );
    if !rows.is_empty() {
        let (e, n): (usize, usize) = rows.iter().fold((0, 0), |a, r| (a.0 + r.1, a.1 + r.2));
        println!(
            "\nAgainst Sarvam ({} calls with transcripts): disagreement {:.1}% of {n} words. Per call: tinyasr_vs_sarvam.md",
            rows.len(),
            100.0 * e as f64 / n.max(1) as f64
        );
    } else if log.is_some() {
        println!("\nNo `stt.transcript` line in the log matched these recordings' call ids.");
    }
    println!("Utterances: tinyasr_utterances.tsv");
    Ok(())
}

/// `[--log engine.log] <wav or folder>...`: the log, and the WAV files (a folder's, sorted).
pub fn inputs(args: &[String], cmd: &str) -> Result<(Option<String>, Vec<std::path::PathBuf>), String> {
    let (mut log, mut paths) = (None, Vec::new());
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--log" {
            log = Some(it.next().ok_or("--log needs a file")?.clone());
        } else if std::path::Path::new(a).is_dir() {
            let mut v: Vec<_> = std::fs::read_dir(a).map_err(|e| format!("{a}: {e}"))?.filter_map(|e| e.ok().map(|e| e.path())).collect();
            v.retain(|p| p.extension().is_some_and(|x| x.eq_ignore_ascii_case("wav")));
            v.sort();
            paths.extend(v);
        } else {
            paths.push(a.into());
        }
    }
    if paths.is_empty() {
        return Err(format!("usage: vadlab {cmd} [--log engine.log] <caller.wav or folder>..."));
    }
    Ok((log, paths))
}

/// A `RECORD_CALLER_DIR` recording's call id: its file name without `.wav` and `-caller`.
pub fn call_id(file_name: &str) -> String {
    file_name.trim_end_matches(".wav").trim_end_matches("-caller").to_string()
}

/// The samples of a 16 kHz, 16-bit, mono PCM WAV (a `RECORD_CALLER_DIR` recording).
pub fn wav16k(b: &[u8]) -> Option<Vec<i16>> {
    if b.len() < 44 || &b[..4] != b"RIFF" || &b[8..12] != b"WAVE" {
        return None;
    }
    let (mut i, mut fmt_ok) = (12, false);
    while i + 8 <= b.len() {
        let len = u32::from_le_bytes(b[i + 4..i + 8].try_into().ok()?) as usize;
        let body = b.get(i + 8..(i + 8 + len).min(b.len()))?;
        match &b[i..i + 4] {
            b"fmt " if body.len() >= 16 => {
                let (tag, ch, rate, bits) = (
                    u16::from_le_bytes([body[0], body[1]]),
                    u16::from_le_bytes([body[2], body[3]]),
                    u32::from_le_bytes(body[4..8].try_into().ok()?),
                    u16::from_le_bytes([body[14], body[15]]),
                );
                fmt_ok = tag == 1 && ch == 1 && rate == 16000 && bits == 16;
            }
            b"data" => return fmt_ok.then(|| body.chunks_exact(2).map(|c| i16::from_le_bytes([c[0], c[1]])).collect()),
            _ => {}
        }
        i += 8 + len + (len & 1);
    }
    None
}

/// Sarvam's final transcripts per call, from the engine's `stt.transcript` lines (`LOG_FORMAT=json` or the default text).
fn sarvam_transcripts(log: &str) -> std::collections::HashMap<String, Vec<String>> {
    let mut out: std::collections::HashMap<String, Vec<String>> = Default::default();
    for line in log.lines() {
        if let Some((id, text)) = transcript_line(line) {
            out.entry(id).or_default().push(text);
        }
    }
    out
}

pub fn transcript_line(line: &str) -> Option<(String, String)> {
    if let Some(j) = line.find('{').and_then(|i| serde_json::from_str::<serde_json::Value>(&line[i..]).ok()) {
        let f = if j["fields"].is_object() { &j["fields"] } else { &j };
        if f["event"] != "stt.transcript" {
            return None;
        }
        return Some((f["call_id"].as_str()?.to_string(), f["text"].as_str()?.to_string()));
    }
    // Text format: `call_id=<id> event="stt.transcript" request_id=.. text=<text> talker_..=..`: the text ends at the first
    // talker field (`talker_level_db` only when the gate is on; `talker_at` always).
    if !line.contains("event=\"stt.transcript\"") && !line.contains("event=stt.transcript ") {
        return None;
    }
    let id = line.split("call_id=").nth(1)?.split_whitespace().next()?.trim_matches('"');
    let rest = line.split(" text=").nth(1)?;
    let text = rest.split(" talker_").next()?.trim().trim_matches('"');
    Some((id.to_string(), text.to_string()))
}

fn words(s: &str) -> Vec<String> {
    s.to_lowercase()
        .split(|c: char| c.is_whitespace() || (c.is_ascii_punctuation() && c != '\'') || c == '।')
        .filter(|w| !w.is_empty())
        .map(String::from)
        .collect()
}

/// Word edit distance (substitutions, insertions, deletions).
fn edits(a: &[String], b: &[String]) -> usize {
    let mut d: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut prev = d[0];
        d[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let cur = d[j + 1];
            d[j + 1] = (d[j + 1] + 1).min(d[j] + 1).min(prev + usize::from(x != y));
            prev = cur;
        }
    }
    d[b.len()]
}

/// Tokens with a digit (ASCII or Devanagari): amounts, dates, phone numbers.
fn digits(s: &str) -> usize {
    s.split_whitespace().filter(|w| w.chars().any(|c| c.is_ascii_digit() || ('०'..='९').contains(&c))).count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed(u: &mut Utterances, level: i16, frames: usize, out: &mut Vec<Utterance>) {
        let pcm = [level; 320];
        for _ in 0..frames {
            out.extend(u.frame(&pcm));
        }
    }

    /// A stand-in VAD that never hears speech: the gate then opens on loudness alone (STT_GATE_RMS_FLOOR).
    fn cutter() -> Utterances {
        Utterances::with_vad(VoteDetector::new(Box::new(|_| false)))
    }

    #[test]
    fn a_loud_second_is_one_utterance_with_its_preroll_and_hangover() {
        let (mut u, mut out) = (cutter(), vec![]);
        feed(&mut u, 0, 100, &mut out); // 2 s quiet
        feed(&mut u, 8000, 50, &mut out); // 1 s loud
        feed(&mut u, 0, 100, &mut out); // 2 s quiet: the gate closes 0.7 s after
        assert_eq!(out.len(), 1);
        let secs = out[0].pcm.len() as f64 / 16000.0;
        assert!((2.6..=2.8).contains(&secs), "1 s pre-roll + 1 s + 0.7 s hangover, got {secs}");
        assert!((out[0].start_s - 1.0).abs() < 0.05, "starts 1 s before the sound, got {}", out[0].start_s);
    }

    #[test]
    fn keepalive_silence_is_not_an_utterance_and_two_sounds_are_two() {
        let (mut u, mut out) = (cutter(), vec![]);
        feed(&mut u, 0, 50 * 45, &mut out); // 45 s quiet: two keepalives go out
        assert!(out.is_empty() && u.sent_frames() >= 10, "keepalives sent ({}) but no utterance", u.sent_frames());
        feed(&mut u, 8000, 20, &mut out);
        feed(&mut u, 0, 100, &mut out);
        feed(&mut u, 8000, 20, &mut out);
        assert_eq!(out.len(), 1);
        assert!(u.finish().is_some(), "the second one is still open at the end");
    }

    #[test]
    fn sarvam_lines_in_both_log_formats() {
        let json = r#"{"timestamp":"t","level":"INFO","fields":{"message":"transcript received","call_id":"c1","event":"stt.transcript","text":"हाँ जी 15 तारीख"}}"#;
        assert_eq!(transcript_line(json), Some(("c1".into(), "हाँ जी 15 तारीख".into())));
        let text = r#"2026-12-30T10:00:00Z INFO vaani_agent::handler::listening: transcript received call_id=c2 event="stt.transcript" request_id=r text=मेरा नाम राम है talker_level_db=-20.1"#;
        assert_eq!(transcript_line(text), Some(("c2".into(), "मेरा नाम राम है".into())));
        // Talker gate off: no level, so the text runs up to `talker_at` (and the speech's place after it).
        let gate_off =
            r#"call_id=c3 event="stt.transcript" request_id=r text=हाँ जी talker_at=listening speech_from_s=12.4 speech_to_s=13.1"#;
        assert_eq!(transcript_line(gate_off), Some(("c3".into(), "हाँ जी".into())));
        let ignored = r#"call_id=c2 event="stt.transcript.ignored" why=junk text=हम्म"#;
        assert_eq!(transcript_line(ignored), None);
    }

    #[test]
    fn disagreement_counts_word_edits_and_digits() {
        assert_eq!(edits(&words("मेरा नाम राम है।"), &words("मेरा नाम श्याम है")), 1);
        assert_eq!(edits(&words("a b c"), &words("a c d e")), 3);
        assert_eq!(digits("EMI 15 तारीख को ₹२००० देना"), 2);
    }
}
