//! G.711 (µ-law, A-law) and the 8 ↔ 16 kHz resampling between 8 kHz network audio (SIP peers' RTP, AudioSocket `slin`,
//! Sarvam's telephony TTS) and the engine's slin16 frames.

use crate::{FRAME_SIZE, Frame};

/// 20 ms of 8 kHz s16le mono: a narrowband network frame.
pub const NARROW_SIZE: usize = 320;
pub type NarrowFrame = [u8; NARROW_SIZE];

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

// A half-band filter's taps are zero at every odd distance from the centre: only the 16 even taps and the centre (15) are
// not. The filters below multiply only those, and only by samples that aren't the upsampler's stuffed zeros, in the same
// order as the full sum (adding a zero never changes an f32 sum), so their output is the full filter's exactly
// (`tests::the_*_matches_the_reference_sample_for_sample`): a quarter of the multiplies going up, about half going down.

/// TAPS[0], TAPS[2], .. TAPS[30].
const EVEN: [f32; 16] = {
    let mut e = [0.0; 16];
    let mut t = 0;
    while t < 16 {
        e[t] = TAPS[2 * t];
        t += 1;
    }
    e
};
const MID: f32 = TAPS[15];

/// `x.round()` (half away from zero) clamped to i16, without the libm call `round` is on baseline x86-64: the truncation
/// is one instruction and the fraction `x - t` is exact at these magnitudes. Clamping first gives the same result, since
/// the bounds are whole numbers.
fn to_i16(x: f32) -> i16 {
    let x = x.clamp(i16::MIN as f32, i16::MAX as f32);
    let t = x as i32;
    let f = x - t as f32;
    (t + (f >= 0.5) as i32 - (f <= -0.5) as i32) as i16
}

/// 8 → 16 kHz: zero-stuff, then the half-band filter (gain 2). Keeps its history across frames.
///
/// With zeros stuffed between the samples, an even output takes the 16 even taps on 16 real samples and an odd output
/// only the centre tap on one, so the history is just the last 15 real samples.
#[derive(Default)]
pub struct Upsampler {
    hist: [f32; 15],
}

impl Upsampler {
    pub fn new() -> Self {
        Self { hist: [0.0; 15] }
    }

    pub fn process(&mut self, input: &[i16; 160], out: &mut [i16; 320]) {
        // xs[15 + i] is input sample i; xs[..15] the previous frame's last 15.
        let mut xs = [0f32; 15 + 160];
        xs[..15].copy_from_slice(&self.hist);
        for (x, &s) in xs[15..].iter_mut().zip(input) {
            *x = s as f32;
        }
        // Tap by tap across all outputs (vectorises; each output still sums its taps in order).
        let mut acc = [0f32; 160];
        for (t, h) in EVEN.iter().enumerate() {
            for (a, x) in acc.iter_mut().zip(&xs[15 - t..15 - t + 160]) {
                *a += h * x;
            }
        }
        for (m, pair) in out.chunks_exact_mut(2).enumerate() {
            pair[0] = to_i16(2.0 * acc[m]);
            pair[1] = to_i16(2.0 * (MID * xs[8 + m]));
        }
        self.hist.copy_from_slice(&xs[160..]);
    }

    /// `process` on byte frames: 20 ms of 8 kHz s16le in, a 16 kHz `Frame` out.
    pub fn frame(&mut self, n: &NarrowFrame) -> Frame {
        let (mut input, mut wide) = ([0i16; 160], [0i16; 320]);
        for (s, b) in input.iter_mut().zip(n.chunks_exact(2)) {
            *s = i16::from_le_bytes([b[0], b[1]]);
        }
        self.process(&input, &mut wide);
        let mut f = [0u8; FRAME_SIZE];
        for (b, s) in f.chunks_exact_mut(2).zip(wide) {
            b.copy_from_slice(&s.to_le_bytes());
        }
        f
    }
}

/// 16 → 8 kHz: the half-band filter, then every other sample. Keeps its history across frames.
#[derive(Default)]
pub struct Downsampler {
    hist: [f32; HIST],
}

impl Downsampler {
    pub fn new() -> Self {
        Self { hist: [0.0; HIST] }
    }

    pub fn process(&mut self, input: &[i16; 320], out: &mut [i16; 160]) {
        // The history and the frame split by parity: output k is sample 31 + 2k of the history-plus-frame, so an even tap
        // j reads odd samples (odd[15 - j/2 + k]) and the centre tap even ones (even[8 + k]).
        let (mut even, mut odd) = ([0f32; 15 + 160], [0f32; 15 + 160]);
        for (q, pair) in self.hist.chunks_exact(2).enumerate() {
            (even[q], odd[q]) = (pair[0], pair[1]);
        }
        for (q, pair) in input.chunks_exact(2).enumerate() {
            (even[15 + q], odd[15 + q]) = (pair[0] as f32, pair[1] as f32);
        }
        let mut acc = [0f32; 160];
        let mut tap = |h: f32, xs: &[f32]| {
            for (a, x) in acc.iter_mut().zip(xs) {
                *a += h * x;
            }
        };
        // In the full sum's order: taps 0, 2, .. 14, then the centre, then 16, .. 30.
        for (t, &h) in EVEN.iter().enumerate().take(8) {
            tap(h, &odd[15 - t..]);
        }
        tap(MID, &even[8..]);
        for (t, &h) in EVEN.iter().enumerate().skip(8) {
            tap(h, &odd[15 - t..]);
        }
        for (o, a) in out.iter_mut().zip(acc) {
            *o = to_i16(a);
        }
        for (pair, (e, o)) in self.hist.chunks_exact_mut(2).zip(even[160..].iter().zip(&odd[160..])) {
            (pair[0], pair[1]) = (*e, *o);
        }
    }

    /// `process` on byte frames: a 16 kHz `Frame` in, 20 ms of 8 kHz s16le out.
    pub fn frame(&mut self, f: &Frame) -> NarrowFrame {
        let (mut input, mut narrow) = ([0i16; 320], [0i16; 160]);
        for (s, b) in input.iter_mut().zip(f.chunks_exact(2)) {
            *s = i16::from_le_bytes([b[0], b[1]]);
        }
        self.process(&input, &mut narrow);
        let mut n = [0u8; NARROW_SIZE];
        for (b, s) in n.chunks_exact_mut(2).zip(narrow) {
            b.copy_from_slice(&s.to_le_bytes());
        }
        n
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

    /// The filters as first written (every tap on every sample, `f32::round`): the reference the faster ones must match
    /// sample for sample.
    mod reference {
        use super::super::{HIST, TAPS};

        fn fir(ext: &[f32], n: usize) -> f32 {
            TAPS.iter().enumerate().map(|(j, h)| h * ext[n - j]).sum()
        }

        fn clamp(x: f32) -> i16 {
            x.round().clamp(i16::MIN as f32, i16::MAX as f32) as i16
        }

        pub struct Up([f32; HIST]);
        impl Up {
            pub fn new() -> Self {
                Self([0.0; HIST])
            }
            pub fn process(&mut self, input: &[i16; 160], out: &mut [i16; 320]) {
                let mut ext = [0f32; HIST + 320];
                ext[..HIST].copy_from_slice(&self.0);
                for (i, &s) in input.iter().enumerate() {
                    ext[HIST + 2 * i] = s as f32;
                }
                for (k, o) in out.iter_mut().enumerate() {
                    *o = clamp(2.0 * fir(&ext, HIST + k));
                }
                self.0.copy_from_slice(&ext[320..]);
            }
        }

        pub struct Down([f32; HIST]);
        impl Down {
            pub fn new() -> Self {
                Self([0.0; HIST])
            }
            pub fn process(&mut self, input: &[i16; 320], out: &mut [i16; 160]) {
                let mut ext = [0f32; HIST + 320];
                ext[..HIST].copy_from_slice(&self.0);
                for (e, &s) in ext[HIST..].iter_mut().zip(input) {
                    *e = s as f32;
                }
                for (k, o) in out.iter_mut().enumerate() {
                    *o = clamp(fir(&ext, HIST + 2 * k + 1));
                }
                self.0.copy_from_slice(&ext[320..]);
            }
        }
    }

    /// Noise, full-scale square bursts (clipping), silence and a tone, 200 frames: the filters keep their history across
    /// frames, so every frame edge is checked too.
    fn hard_signal(n: usize) -> Vec<i16> {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        (0..n)
            .map(|i| match (i / 1600) % 4 {
                0 => {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    (seed >> 48) as i16
                }
                1 => {
                    if (i / 7) % 2 == 0 {
                        i16::MAX
                    } else {
                        i16::MIN
                    }
                }
                2 => 0,
                _ => (12000.0 * (i as f64 * 0.37).sin()) as i16,
            })
            .collect()
    }

    #[test]
    fn the_upsampler_matches_the_reference_sample_for_sample() {
        let (mut fast, mut slow) = (Upsampler::new(), reference::Up::new());
        let (mut a, mut b) = ([0i16; 320], [0i16; 320]);
        for (n, block) in hard_signal(160 * 200).chunks_exact(160).enumerate() {
            fast.process(block.try_into().unwrap(), &mut a);
            slow.process(block.try_into().unwrap(), &mut b);
            assert_eq!(a, b, "frame {n}");
        }
    }

    #[test]
    fn the_downsampler_matches_the_reference_sample_for_sample() {
        let (mut fast, mut slow) = (Downsampler::new(), reference::Down::new());
        let (mut a, mut b) = ([0i16; 160], [0i16; 160]);
        for (n, block) in hard_signal(320 * 200).chunks_exact(320).enumerate() {
            fast.process(block.try_into().unwrap(), &mut a);
            slow.process(block.try_into().unwrap(), &mut b);
            assert_eq!(a, b, "frame {n}");
        }
    }

    #[test]
    fn rounding_matches_f32_round_and_clamps() {
        for x in [
            0.0f32,
            0.49999997,
            0.5,
            1.5,
            2.5,
            -0.5,
            -1.5,
            -2.5,
            -0.49999997,
            32766.5,
            32767.4,
            32767.6,
            40000.0,
            -32768.4,
            -32768.6,
            -40000.0,
        ] {
            assert_eq!(to_i16(x), x.round().clamp(i16::MIN as f32, i16::MAX as f32) as i16, "{x}");
        }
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

    fn bytes(x: &[i16]) -> Vec<u8> {
        x.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    #[test]
    fn a_tone_keeps_its_level_through_frame_down_and_up() {
        let wide = bytes(&tone(1000.0, 16000.0, 16000, 8000.0));
        let (mut down, mut up) = (Downsampler::new(), Upsampler::new());
        let out: Vec<u8> = wide.chunks_exact(crate::FRAME_SIZE).flat_map(|f| up.frame(&down.frame(f.try_into().unwrap()))).collect();
        let db = 20.0 * (crate::rms(&out[3200..]) / crate::rms(&wide[3200..])).log10();
        assert!(db.abs() < 0.5, "{db} dB");
    }

    #[test]
    fn frame_helpers_are_byte_frames() {
        let mut down = Downsampler::new();
        assert_eq!(down.frame(&crate::SILENCE), [0u8; NARROW_SIZE]);
        assert_eq!(Upsampler::new().frame(&[0u8; NARROW_SIZE]), crate::SILENCE);
        // Little-endian samples: a constant 1000 at 8 kHz comes back as about 1000 at 16 kHz once the filter has settled.
        let narrow: NarrowFrame = bytes(&[1000i16; 160]).try_into().unwrap();
        let mut up = Upsampler::new();
        up.frame(&narrow);
        let f = up.frame(&narrow);
        let s = i16::from_le_bytes([f[320], f[321]]);
        assert!((s - 1000).abs() < 20, "{s}");
    }
}
