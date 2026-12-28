//! The talker gate replayed on a labelled caller-only recording, with the engine's own code (`talker::simulate`).
//!
//! `cargo run --release -p vaani-agent --example talker_sim -- <call_id>-caller.wav labels.csv`
//!
//! - The WAV: a `RECORD_CALLER_DIR` recording (16 kHz, 16-bit, mono).
//! - labels.csv: one span a line, `start_ms,end_ms,label,agent_speaking` (label `caller`, `tv`, `person`, `echo` or
//!   `noise`; agent_speaking `1` or `0`); `#` lines and a header line are skipped.
//!
//! Prints one Markdown row per offset (9/12/15 dB), reference percentile (50/75) and gain shift (0/6/10 dB: background
//! spans that much louder and caller spans that much softer), for `tools/vadlab/RESULTS.md`.

use vaani_agent::talker::{LabelledSpan, simulate};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let [_, wav, labels] = args.as_slice() else {
        eprintln!("usage: talker_sim <caller.wav> <labels.csv>");
        std::process::exit(2);
    };
    let bytes = std::fs::read(wav).unwrap_or_else(|e| fail(&format!("{wav}: {e}")));
    let pcm = samples(&bytes).unwrap_or_else(|| fail(&format!("{wav}: not a 16-bit PCM WAV with a data chunk")));
    let text = std::fs::read_to_string(labels).unwrap_or_else(|e| fail(&format!("{labels}: {e}")));
    let spans: Vec<LabelledSpan> = text.lines().filter_map(span).collect();
    let rows = simulate(&pcm, &spans, &[9.0, 12.0, 15.0], &[50.0, 75.0], &[0.0, 6.0, 10.0]);
    if rows.is_empty() {
        fail("no caller span with agent_speaking 0: nothing to learn the caller's level from");
    }
    println!("| Offset | Reference | Gain | Background blocked | Caller missed | Worst margin |");
    println!("|---:|---:|---:|---:|---:|---:|");
    for r in rows {
        println!(
            "| {} dB | p{} | {:+} dB | {} of {} | {} of {} | {:.1} dB |",
            r.offset_db, r.ref_pct, r.gain_db, r.blocked_background, r.background, r.missed_caller, r.caller, r.worst_margin_db
        );
    }
}

fn fail(msg: &str) -> ! {
    eprintln!("talker_sim: {msg}");
    std::process::exit(1);
}

/// The samples of a 16-bit PCM WAV: whatever follows its `data` chunk header.
fn samples(wav: &[u8]) -> Option<Vec<i16>> {
    let at = wav.windows(4).position(|w| w == b"data")? + 8;
    Some(wav.get(at..)?.chunks_exact(2).map(|b| i16::from_le_bytes([b[0], b[1]])).collect())
}

/// One labels.csv line (`None` for a comment, a header or a malformed line).
fn span(line: &str) -> Option<LabelledSpan> {
    let f: Vec<&str> = line.split(',').map(str::trim).collect();
    let [start, end, label, agent] = f.as_slice() else { return None };
    Some(LabelledSpan { start_ms: start.parse().ok()?, end_ms: end.parse().ok()?, label: (*label).into(), agent_speaking: *agent == "1" })
}
