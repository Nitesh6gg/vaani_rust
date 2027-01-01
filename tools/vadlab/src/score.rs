//! `vadlab score [--log engine.log] <caller.wav or folder>...`: every default setup (the page's lanes) over real calls'
//! caller recordings (`RECORD_CALLER_DIR`), with no browser and nobody listening.
//!
//! Where the caller really spoke comes from the engine's own log: each `stt.transcript` line with words carries its
//! speech's place in the recording (`speech_from_s`, `speech_to_s`). Those stretches are the Space marks a tester would
//! have held, so "real caught" and "false stops" mean what they mean on the page. Calls logged before those fields
//! existed, or without `--log`, have no marks: their stops all count as false.
//!
//! Limits: Sarvam only heard what the production STT gate sent, so speech the gate cut has no mark (a setup that stops
//! for it counts a false stop). As on the page, every setup judges the audio as if the agent were always talking.

use crate::{asr, lane::Lane};
use serde_json::Value;
use std::collections::HashMap;

/// Sarvam signals the start of speech late (its own VAD, then the network): a mark starts this much earlier.
const LEAD_S: f64 = 0.5;

/// Per call, the stretches (seconds into its recording) where Sarvam heard words.
pub fn speech_spans(log: &str) -> HashMap<String, Vec<(f64, f64)>> {
    let mut out: HashMap<String, Vec<(f64, f64)>> = HashMap::new();
    for line in log.lines() {
        if let Some((id, span)) = span_line(line) {
            out.entry(id).or_default().push(span);
        }
    }
    out
}

fn span_line(line: &str) -> Option<(String, (f64, f64))> {
    let (id, text) = asr::transcript_line(line)?;
    if text.trim().is_empty() {
        return None; // no words: nothing says the caller spoke
    }
    let num = |k: &str| -> Option<f64> {
        if let Some(j) = line.find('{').and_then(|i| serde_json::from_str::<Value>(&line[i..]).ok()) {
            let f = if j["fields"].is_object() { &j["fields"] } else { &j };
            return f[k].as_f64();
        }
        line.split(&format!(" {k}=")).nth(1)?.split_whitespace().next()?.trim_matches('"').parse().ok()
    };
    let (from, to) = (num("speech_from_s")?, num("speech_to_s")?);
    (to > from).then_some((id, (from, to)))
}

/// Per 20 ms frame: inside a mark (from `LEAD_S` before a span's start to its end).
pub fn marks(spans: &[(f64, f64)], frames: usize) -> Vec<bool> {
    let mut m = vec![false; frames];
    for &(from, to) in spans {
        let a = ((from - LEAD_S).max(0.0) * 50.0) as usize;
        let b = ((to * 50.0).ceil() as usize).min(frames);
        for x in m.iter_mut().take(b).skip(a) {
            *x = true;
        }
    }
    m
}

/// One setup's totals over every call.
#[derive(Default, Clone)]
struct Total {
    minutes: f64,
    pauses: u64,
    false_pauses: u64,
    dead_air_s: f64,
    capped: u64,
    presses: u64,
    caught: u64,
    sent_min: f64,
    blocked: u64,
    blocked_real: u64,
}

impl Total {
    fn add(&mut self, s: &Value) {
        let n = |k: &str| s[k].as_f64().unwrap_or(0.0);
        let u = |k: &str| s[k].as_u64().unwrap_or(0);
        self.minutes += n("minutes");
        self.pauses += u("pauses");
        self.false_pauses += u("false_pauses");
        self.dead_air_s += n("false_dead_air_s");
        self.capped += u("capped");
        self.presses += u("presses");
        self.caught += u("caught");
        self.sent_min += n("gate_pct") / 100.0 * n("minutes");
        self.blocked += u("talker_blocked");
        self.blocked_real += u("talker_blocked_real");
    }
}

pub fn score(args: &[String]) -> Result<(), String> {
    let (log, paths) = asr::inputs(args, "score")?;
    let spans = match &log {
        Some(p) => speech_spans(&std::fs::read_to_string(p).map_err(|e| format!("{p}: {e}"))?),
        None => HashMap::new(),
    };
    let setups = crate::defaults();
    let mut totals = vec![Total::default(); setups.len()];
    let mut tsv = String::from("call_id\tsetup\tminutes\tmarks\tcaught\tstops\tfalse_stops\tdead_air_s\tstuck_10s\tsent_to_stt_pct\n");
    let (mut calls, mut marked_calls, mut n_marks) = (0usize, 0usize, 0usize);
    let mut events = Vec::new();
    for p in &paths {
        let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
        let Some(pcm) = asr::wav16k(&std::fs::read(p).map_err(|e| format!("{name}: {e}"))?) else {
            eprintln!("skipped {name}: not a 16 kHz 16-bit mono WAV");
            continue;
        };
        let id = asr::call_id(&name);
        let frames: Vec<&[i16]> = pcm.chunks_exact(320).collect();
        let call_spans = spans.get(&id).map(Vec::as_slice).unwrap_or(&[]);
        let m = marks(call_spans, frames.len());
        calls += 1;
        marked_calls += !call_spans.is_empty() as usize;
        n_marks += call_spans.len();
        for (i, cfg) in setups.iter().enumerate() {
            let mut lane = Lane::new(cfg.clone());
            for (f, &mark) in frames.iter().zip(&m) {
                events.clear();
                lane.frame(f, mark, i, &mut events);
            }
            let s = lane.stats_json();
            totals[i].add(&s);
            tsv.push_str(&format!(
                "{id}\t{}\t{:.2}\t{}\t{}\t{}\t{}\t{:.1}\t{}\t{:.0}\n",
                cfg.name,
                s["minutes"].as_f64().unwrap_or(0.0),
                s["presses"],
                s["caught"],
                s["pauses"],
                s["false_pauses"],
                s["false_dead_air_s"].as_f64().unwrap_or(0.0),
                s["capped"],
                s["gate_pct"].as_f64().unwrap_or(0.0)
            ));
        }
        eprint!("\rscored {calls} of {}", paths.len());
    }
    eprintln!();
    if calls == 0 {
        return Err("no 16 kHz mono WAV among the inputs".into());
    }
    std::fs::write("vadlab_score.tsv", tsv).map_err(|e| e.to_string())?;

    let minutes = totals[0].minutes;
    println!(
        "{calls} calls, {minutes:.1} min of caller audio; {marked_calls} calls with speech marks ({n_marks} stretches Sarvam heard words in)\n"
    );
    println!("| Setup | Real caught | False / min | Dead air | Stuck 10 s | Sent to STT | Gate ignored |");
    println!("|---|---:|---:|---:|---:|---:|---:|");
    for (cfg, t) in setups.iter().zip(&totals) {
        let caught = if t.presses > 0 {
            format!("{} / {} ({:.0}%)", t.caught, t.presses, 100.0 * t.caught as f64 / t.presses as f64)
        } else {
            "no marks".into()
        };
        let gate = if cfg.talker_db.is_some() { format!("{} ({} real)", t.blocked, t.blocked_real) } else { "off".into() };
        println!(
            "| {} | {caught} | {:.2} ({}) | {:.0} s | {} | {:.0}% | {gate} |",
            cfg.name,
            t.false_pauses as f64 / t.minutes.max(1e-9),
            t.false_pauses,
            t.dead_air_s,
            t.capped,
            100.0 * t.sent_min / t.minutes.max(1e-9)
        );
    }
    if log.is_none() {
        println!("\nNo --log: no speech marks, so every stop counts as false and nothing can be caught.");
    } else if marked_calls == 0 {
        println!("\nNo `stt.transcript` line with speech_from_s/speech_to_s matched these recordings' call ids (logged before Jan 1?).");
    }
    println!("Per call and setup: vadlab_score.tsv");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spans_come_from_transcripts_with_words_and_a_place() {
        let log = [
            r#"call_id=c1 event="stt.transcript" request_id=r text=हाँ जी talker_at=listening speech_from_s=12.4 speech_to_s=13.1"#,
            r#"{"fields":{"event":"stt.transcript","call_id":"c1","text":"नहीं","speech_from_s":20.0,"speech_to_s":20.5}}"#,
            r#"call_id=c1 event="stt.transcript" request_id=r text= talker_at=listening speech_from_s=30 speech_to_s=31"#, // no words
            r#"call_id=c2 event="stt.transcript" request_id=r text=ok talker_at=listening"#, // logged before the fields
            r#"call_id=c2 event="stt.transcript" request_id=r text=ok talker_at=listening speech_from_s=5"#, // no end
        ]
        .join("\n");
        let s = speech_spans(&log);
        assert_eq!(s["c1"], vec![(12.4, 13.1), (20.0, 20.5)]);
        assert!(!s.contains_key("c2"));
    }

    #[test]
    fn a_mark_starts_early_by_the_stts_lag() {
        let m = marks(&[(1.0, 1.2)], 100);
        let on: Vec<usize> = m.iter().enumerate().filter(|(_, x)| **x).map(|(i, _)| i).collect();
        assert_eq!((on[0], *on.last().unwrap()), (25, 59), "0.5 s .. 1.2 s");
        assert_eq!(marks(&[(0.1, 9.0)], 10), vec![true; 10], "clamped to the recording");
    }
}
