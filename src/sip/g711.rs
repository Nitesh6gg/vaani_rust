//! G.711 (µ-law, A-law) and the 8 ↔ 16 kHz resampling between the peers' 8 kHz RTP and the engine's
//! slin16 frames.

const fn ulaw_to_linear(u: u8) -> i16 {
    let u = !u;
    let t = ((((u & 0x0f) as i16) << 3) + 0x84) << ((u & 0x70) >> 4);
    if u & 0x80 != 0 { 0x84 - t } else { t - 0x84 }
}

const fn alaw_to_linear(a: u8) -> i16 {
    let a = a ^ 0x55;
    let mut t = ((a & 0x0f) as i16) << 4;
    let seg = (a & 0x70) >> 4;
    t += if seg == 0 { 8 } else { 0x108 };
    if seg > 1 {
        t <<= seg - 1;
    }
    if a & 0x80 != 0 { t } else { -t }
}

const fn table(alaw: bool) -> [i16; 256] {
    let mut t = [0i16; 256];
    let mut i = 0;
    while i < 256 {
        t[i] = if alaw { alaw_to_linear(i as u8) } else { ulaw_to_linear(i as u8) };
        i += 1;
    }
    t
}

const ULAW: [i16; 256] = table(false);
const ALAW: [i16; 256] = table(true);

pub fn ulaw_decode(b: u8) -> i16 {
    ULAW[b as usize]
}

pub fn alaw_decode(b: u8) -> i16 {
    ALAW[b as usize]
}

/// ITU-T G.711 µ-law, as in Sun's g711.c.
pub fn ulaw_encode(s: i16) -> u8 {
    let mut p = s as i32 >> 2;
    let mask = if p < 0 {
        p = -p;
        0x7f
    } else {
        0xff
    };
    p = (p + (0x84 >> 2)).min(0x1fff);
    let seg = (0..8).find(|&seg| p < (0x40 << seg)).unwrap_or(8);
    if seg >= 8 {
        return 0x7f ^ mask as u8;
    }
    (((seg << 4) | ((p >> (seg + 1)) & 0x0f)) as u8) ^ mask as u8
}

/// ITU-T G.711 A-law, as in Sun's g711.c.
pub fn alaw_encode(s: i16) -> u8 {
    const SEG: [i16; 8] = [0x1f, 0x3f, 0x7f, 0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff];
    let mut p = s >> 3;
    let mask = if p >= 0 {
        0xd5
    } else {
        p = -p - 1;
        0x55
    };
    let Some(seg) = SEG.iter().position(|&top| p <= top) else { return 0x7f ^ mask };
    let low = if seg < 2 { (p >> 1) & 0x0f } else { (p >> seg) & 0x0f };
    (((seg as u8) << 4) | low as u8) ^ mask
}

/// Half-band low-pass, 31 taps, Kaiser window (β = 8), cutoff 4 kHz at 16 kHz; sums to 1.
/// -0.1 dB at 3 kHz, -0.9 dB at 3.4 kHz, -38 dB at 5 kHz, -88 dB at 6 kHz.
const TAPS: [f32; 31] = [
    -0.00004963,
    0.0,
    0.000642254,
    0.0,
    -0.002734441,
    0.0,
    0.008020324,
    0.0,
    -0.019227639,
    0.0,
    0.041536704,
    0.0,
    -0.091224805,
    0.0,
    0.31304553,
    0.4999834,
    0.31304553,
    0.0,
    -0.091224805,
    0.0,
    0.041536704,
    0.0,
    -0.019227639,
    0.0,
    0.008020324,
    0.0,
    -0.002734441,
    0.0,
    0.000642254,
    0.0,
    -0.00004963,
];
const HIST: usize = TAPS.len() - 1;

/// Filters `ext` (HIST samples of history, then the new ones) at output position `n` (index of the newest sample in `ext`).
fn fir(ext: &[f32], n: usize) -> f32 {
    TAPS.iter().enumerate().map(|(j, h)| h * ext[n - j]).sum()
}

fn clamp(x: f32) -> i16 {
    x.round().clamp(i16::MIN as f32, i16::MAX as f32) as i16
}

/// 8 → 16 kHz: zero-stuff, then the half-band filter (gain 2). Keeps its history across frames.
pub struct Upsampler {
    hist: [f32; HIST],
}

impl Upsampler {
    pub fn new() -> Self {
        Self { hist: [0.0; HIST] }
    }

    pub fn process(&mut self, input: &[i16; 160], out: &mut [i16; 320]) {
        let mut ext = [0f32; HIST + 320];
        ext[..HIST].copy_from_slice(&self.hist);
        for (i, &s) in input.iter().enumerate() {
            ext[HIST + 2 * i] = s as f32;
        }
        for (k, o) in out.iter_mut().enumerate() {
            *o = clamp(2.0 * fir(&ext, HIST + k));
        }
        self.hist.copy_from_slice(&ext[320..]);
    }
}

/// 16 → 8 kHz: the half-band filter, then every other sample. Keeps its history across frames.
pub struct Downsampler {
    hist: [f32; HIST],
}

impl Downsampler {
    pub fn new() -> Self {
        Self { hist: [0.0; HIST] }
    }

    pub fn process(&mut self, input: &[i16; 320], out: &mut [i16; 160]) {
        let mut ext = [0f32; HIST + 320];
        ext[..HIST].copy_from_slice(&self.hist);
        for (e, &s) in ext[HIST..].iter_mut().zip(input) {
            *e = s as f32;
        }
        for (k, o) in out.iter_mut().enumerate() {
            *o = clamp(fir(&ext, HIST + 2 * k + 1));
        }
        self.hist.copy_from_slice(&ext[320..]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rms(x: &[i16]) -> f64 {
        (x.iter().map(|&s| (s as f64) * (s as f64)).sum::<f64>() / x.len() as f64).sqrt()
    }

    fn tone(hz: f64, rate: f64, n: usize, amp: f64) -> Vec<i16> {
        (0..n).map(|i| (amp * (2.0 * std::f64::consts::PI * hz * i as f64 / rate).sin()) as i16).collect()
    }

    #[test]
    fn g711_round_trips_within_quantization() {
        for s in (-32000i16..32000).step_by(97) {
            assert!((ulaw_decode(ulaw_encode(s)) as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 8, "ulaw {s}");
            assert!((alaw_decode(alaw_encode(s)) as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 16, "alaw {s}");
        }
    }

    fn up_down(input: &[i16]) -> Vec<i16> {
        let (mut up, mut down) = (Upsampler::new(), Downsampler::new());
        let (mut wide, mut narrow) = ([0i16; 320], [0i16; 160]);
        let mut out = Vec::new();
        for block in input.chunks_exact(160) {
            up.process(block.try_into().unwrap(), &mut wide);
            down.process(&wide, &mut narrow);
            out.extend_from_slice(&narrow);
        }
        out
    }

    #[test]
    fn a_1khz_tone_survives_up_and_down_within_half_a_db() {
        let input = tone(1000.0, 8000.0, 8000, 8000.0);
        let out = up_down(&input);
        let db = 20.0 * (rms(&out[4000..]) / rms(&input[4000..])).log10();
        assert!(db.abs() < 0.5, "{db} dB");
    }

    #[test]
    fn a_6khz_tone_is_cut_by_40db_going_down() {
        let input = tone(6000.0, 16000.0, 16000, 8000.0);
        let mut down = Downsampler::new();
        let mut narrow = [0i16; 160];
        let mut out = Vec::new();
        for block in input.chunks_exact(320) {
            down.process(block.try_into().unwrap(), &mut narrow);
            out.extend_from_slice(&narrow);
        }
        let db = 20.0 * (rms(&out[4000..]) / rms(&input[8000..])).log10();
        assert!(db < -40.0, "{db} dB");
    }

    #[test]
    fn filters_carry_state_across_frames() {
        // A 1 kHz tone through the up then down filters in 50 blocks: no click at block edges, so the largest
        // step between consecutive samples across an edge is no bigger than twice the largest inside a block.
        let out = up_down(&tone(1000.0, 8000.0, 8000, 8000.0));
        let step = |i: usize| (out[i] as i32 - out[i - 1] as i32).abs();
        let (mut inside, mut edge) = (0, 0);
        for i in 160..out.len() {
            if i % 160 == 0 { edge = edge.max(step(i)) } else { inside = inside.max(step(i)) }
        }
        assert!(edge < 2 * inside, "edge {edge} inside {inside}");
    }
}
