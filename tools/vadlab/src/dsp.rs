//! The audio paths in front of the VAD: a phone line (what Asterisk hands the engine from a G.711 trunk) and RNNoise.

/// Windowed-sinc low-pass FIR (Hamming), unity gain at DC; `cutoff` is a fraction of the sample rate.
pub struct Fir {
    taps: Vec<f32>,
    hist: Vec<f32>,
    pos: usize,
}

impl Fir {
    pub fn lowpass(n: usize, cutoff: f32) -> Self {
        let m = (n - 1) as f32;
        let mut taps: Vec<f32> = (0..n)
            .map(|i| {
                let x = i as f32 - m / 2.0;
                let sinc = if x == 0.0 { 2.0 * cutoff } else { (2.0 * std::f32::consts::PI * cutoff * x).sin() / (std::f32::consts::PI * x) };
                sinc * (0.54 - 0.46 * (2.0 * std::f32::consts::PI * i as f32 / m).cos())
            })
            .collect();
        let sum: f32 = taps.iter().sum();
        taps.iter_mut().for_each(|t| *t /= sum);
        Self { hist: vec![0.0; n], taps, pos: 0 }
    }

    pub fn push(&mut self, x: f32) -> f32 {
        let n = self.taps.len();
        self.hist[self.pos] = x;
        self.pos = (self.pos + 1) % n;
        // hist[pos] is now the oldest sample.
        self.taps.iter().enumerate().map(|(i, t)| t * self.hist[(self.pos + n - 1 - i) % n]).sum()
    }
}

/// G.711 mu-law encode.
pub fn mulaw_encode(s: i16) -> u8 {
    const BIAS: i32 = 0x84;
    let sign = if s < 0 { 0x80 } else { 0 };
    let x = (s as i32).abs().min(32635) + BIAS; // 0x84..=0x7FFF
    // The segment: which of bits 7..14 is the highest set.
    let exp = (31 - x.leading_zeros() as i32 - 7).clamp(0, 7);
    let mant = (x >> (exp + 3)) & 0x0F;
    !((sign | (exp << 4) | mant) as u8)
}

/// G.711 mu-law decode.
pub fn mulaw_decode(u: u8) -> i16 {
    let u = !u;
    let (sign, exp, mant) = (u & 0x80, (u >> 4) & 0x07, u & 0x0F);
    let x = ((((mant as i32) << 3) + 0x84) << exp) - 0x84;
    (if sign != 0 { -x } else { x }) as i16
}

/// 16 kHz -> 8 kHz, through G.711 mu-law, -> 16 kHz: the narrowband audio a phone call carries.
pub struct PhoneLine {
    down: Fir,
    up: Fir,
    odd: bool,
}

impl PhoneLine {
    pub fn new() -> Self {
        // 3.4 kHz: the telephone band's top.
        Self { down: Fir::lowpass(63, 3400.0 / 16000.0), up: Fir::lowpass(63, 3400.0 / 16000.0), odd: false }
    }

    pub fn process(&mut self, pcm: &mut [i16]) {
        for s in pcm.iter_mut() {
            let lp = self.down.push(*s as f32);
            // Keep every second sample (8 kHz); in between, zero-stuff back up (gain 2 makes up for the zeros).
            let narrow = if self.odd { 0.0 } else { 2.0 * mulaw_decode(mulaw_encode(clamp(lp))) as f32 };
            self.odd = !self.odd;
            *s = clamp(self.up.push(narrow));
        }
    }
}

fn clamp(x: f32) -> i16 {
    x.round().clamp(-32768.0, 32767.0) as i16
}

/// RNNoise (nnnoiseless) on 16 kHz audio: it runs at 48 kHz, so up x3, denoise, down x3.
pub struct Denoiser {
    state: Box<nnnoiseless::DenoiseState<'static>>,
    up: Fir,
    down: Fir,
    buf: Vec<f32>,
    out48: Vec<f32>,
}

impl Denoiser {
    pub fn new() -> Self {
        Self {
            state: nnnoiseless::DenoiseState::new(),
            up: Fir::lowpass(63, 7600.0 / 48000.0),
            down: Fir::lowpass(63, 7600.0 / 48000.0),
            buf: Vec::with_capacity(960),
            out48: vec![0.0; nnnoiseless::DenoiseState::FRAME_SIZE],
        }
    }

    /// One 20 ms frame (320 samples) in place; the 960 samples at 48 kHz are exactly two RNNoise frames.
    pub fn process(&mut self, pcm: &mut [i16]) {
        self.buf.clear();
        for s in pcm.iter() {
            self.buf.push(self.up.push(3.0 * *s as f32));
            self.buf.push(self.up.push(0.0));
            self.buf.push(self.up.push(0.0));
        }
        let n = nnnoiseless::DenoiseState::FRAME_SIZE;
        let mut k = 0;
        for chunk in self.buf.chunks_exact(n) {
            self.state.process_frame(&mut self.out48, chunk);
            for (j, y) in self.out48.iter().enumerate() {
                let lp = self.down.push(*y);
                if j % 3 == 0 {
                    pcm[k] = clamp(lp);
                    k += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mulaw_round_trips_within_its_step() {
        for s in [0i16, 1, -1, 100, -100, 1000, -1000, 8000, -8000, 32000, -32000] {
            let back = mulaw_decode(mulaw_encode(s));
            assert!((back as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 4, "{s} -> {back}");
        }
    }
}
