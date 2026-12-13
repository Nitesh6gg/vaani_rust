//! The per-call media work a direct-SIP engine must do, identical in both spikes so only the SIP/RTP
//! library differs: decode G.711 → 8 kHz PCM → 16 kHz `[u8; 640]` frame (the engine's format), and back.
//! A bounded channel (cap 50) joins the "caller audio in" side to a 20 ms ticker that sends the reply,
//! as the engine's reader/writer tasks do. The "agent" here echoes what it hears.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

pub type Frame = [u8; 640];

pub static ACTIVE: AtomicUsize = AtomicUsize::new(0);
pub static CALLS: AtomicU64 = AtomicU64::new(0);
pub static RX: AtomicU64 = AtomicU64::new(0);
pub static TX: AtomicU64 = AtomicU64::new(0);
pub static RX_DROPPED: AtomicU64 = AtomicU64::new(0);
pub static LATE_TICKS: AtomicU64 = AtomicU64::new(0);

pub fn alaw_to_linear(a: u8) -> i16 {
    let a = a ^ 0x55;
    let mut t = ((a & 0x0f) as i16) << 4;
    let seg = (a & 0x70) >> 4;
    match seg {
        0 => t += 8,
        1 => t += 0x108,
        _ => {
            t += 0x108;
            t <<= seg - 1;
        }
    }
    if a & 0x80 != 0 { t } else { -t }
}

pub fn ulaw_to_linear(u: u8) -> i16 {
    let u = !u;
    let mut t = (((u & 0x0f) as i16) << 3) + 0x84;
    t <<= (u & 0x70) >> 4;
    if u & 0x80 != 0 { 0x84 - t } else { t - 0x84 }
}

pub fn linear_to_alaw(pcm: i16) -> u8 {
    let mut p = pcm >> 3;
    let mask = if p >= 0 { 0xd5 } else { p = -p - 1; 0x55 };
    const SEG: [i16; 8] = [0x1f, 0x3f, 0x7f, 0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff];
    let seg = SEG.iter().position(|&s| p <= s).unwrap_or(8) as u8;
    if seg >= 8 {
        return 0x7f ^ mask;
    }
    let aval = (seg << 4) | (if seg < 2 { (p >> 1) & 0x0f } else { (p >> seg) & 0x0f }) as u8;
    aval ^ mask
}

pub fn linear_to_ulaw(pcm: i16) -> u8 {
    const BIAS: i32 = 0x84;
    let mut p = pcm as i32 >> 2;
    let mask = if p < 0 { p = -p; 0x7f } else { 0xff };
    p += BIAS >> 2;
    if p > 0x1fff { p = 0x1fff; }
    let seg = (0..8).find(|&s| p <= (0x3f << s)).unwrap_or(8);
    if seg >= 8 {
        return (0x7f ^ mask) as u8;
    }
    let uval = ((seg << 4) | ((p >> (seg + 1)) & 0x0f)) as u8;
    uval ^ mask as u8
}

/// 160 G.711 bytes (20 ms at 8 kHz) → one 16 kHz frame: decode, then linear-interpolate 2×.
pub fn g711_to_frame(payload: &[u8], alaw: bool, out: &mut Frame) {
    let mut prev = 0i32;
    for (i, &b) in payload.iter().take(160).enumerate() {
        let s = if alaw { alaw_to_linear(b) } else { ulaw_to_linear(b) } as i32;
        let mid = ((prev + s) / 2) as i16;
        out[i * 4..i * 4 + 2].copy_from_slice(&mid.to_le_bytes());
        out[i * 4 + 2..i * 4 + 4].copy_from_slice(&(s as i16).to_le_bytes());
        prev = s;
    }
}

/// One 16 kHz frame → 160 G.711 bytes: average sample pairs, encode.
pub fn frame_to_g711(f: &Frame, alaw: bool, out: &mut [u8; 160]) {
    for (i, o) in out.iter_mut().enumerate() {
        let a = i16::from_le_bytes([f[i * 4], f[i * 4 + 1]]) as i32;
        let b = i16::from_le_bytes([f[i * 4 + 2], f[i * 4 + 3]]) as i32;
        let s = ((a + b) / 2) as i16;
        *o = if alaw { linear_to_alaw(s) } else { linear_to_ulaw(s) };
    }
}

/// 8 kHz PCM samples (rvoip hands these over already decoded) → one 16 kHz frame.
pub fn pcm8k_to_frame(samples: &[i16], out: &mut Frame) {
    let mut prev = 0i32;
    for (i, &s) in samples.iter().take(160).enumerate() {
        let s = s as i32;
        let mid = ((prev + s) / 2) as i16;
        out[i * 4..i * 4 + 2].copy_from_slice(&mid.to_le_bytes());
        out[i * 4 + 2..i * 4 + 4].copy_from_slice(&(s as i16).to_le_bytes());
        prev = s;
    }
}

/// One 16 kHz frame → 160 PCM samples at 8 kHz.
pub fn frame_to_pcm8k(f: &Frame, out: &mut [i16; 160]) {
    for (i, o) in out.iter_mut().enumerate() {
        let a = i16::from_le_bytes([f[i * 4], f[i * 4 + 1]]) as i32;
        let b = i16::from_le_bytes([f[i * 4 + 2], f[i * 4 + 3]]) as i32;
        *o = ((a + b) / 2) as i16;
    }
}

/// The engine's pacer (invariant 1): 20 ms, missed ticks skipped.
pub fn ticker() -> tokio::time::Interval {
    let mut t = tokio::time::interval(Duration::from_millis(20));
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    t
}

/// Prints the counters every 5 s, plus this process's CPU (utime+stime) and RSS, so a run's
/// steady state can be read off the log.
pub fn spawn_reporter() {
    tokio::spawn(async move {
        let tick = clk_tck();
        let mut last = (std::time::Instant::now(), cpu_ticks());
        let mut i = tokio::time::interval(Duration::from_secs(5));
        loop {
            i.tick().await;
            let (now, cpu) = (std::time::Instant::now(), cpu_ticks());
            let cores = (cpu - last.1) as f64 / tick / now.duration_since(last.0).as_secs_f64();
            let active = ACTIVE.load(Relaxed);
            println!(
                "stats active={active} calls={} rx={} tx={} rx_dropped={} late_ticks={} cores={cores:.3} core_per_call={:.5} rss_mb={:.1}",
                CALLS.load(Relaxed),
                RX.load(Relaxed),
                TX.load(Relaxed),
                RX_DROPPED.load(Relaxed),
                LATE_TICKS.load(Relaxed),
                if active > 0 { cores / active as f64 } else { 0.0 },
                rss_mb()
            );
            last = (now, cpu);
        }
    });
}

fn clk_tck() -> f64 {
    100.0
}

fn cpu_ticks() -> u64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let rest = s.rsplit_once(')').map(|x| x.1).unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    f.get(11).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) + f.get(12).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
}

fn rss_mb() -> f64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    s.split_whitespace().nth(1).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0) * 4096.0 / 1e6
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn g711_round_trips() {
        for s in [-32000i16, -1000, -1, 0, 1, 1000, 32000] {
            let a = alaw_to_linear(linear_to_alaw(s));
            let u = ulaw_to_linear(linear_to_ulaw(s));
            assert!((a as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 16, "alaw {s} -> {a}");
            assert!((u as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 16, "ulaw {s} -> {u}");
        }
    }
}
