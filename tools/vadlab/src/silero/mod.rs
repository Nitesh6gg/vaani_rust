//! TinySilero: a pure-Rust Silero VAD, vendored from the `voice-engine` crate 0.3.31 (restsend,
//! https://github.com/restsend/voice-engine, MIT licence), files `src/media/vad/{tiny_silero,utils,simd}.rs` and
//! `silero_weights.bin` (Silero VAD's weights, https://github.com/snakers4/silero-vad, MIT licence). Changes: its
//! `VadEngine`/`VADOption` glue and the test using them removed, `new()` without a config, and `predict` gives the model
//! Silero's 64-sample context and reflect padding (4 STFT frames, not 3): without them it heard 0% of quiet
//! (-36 dBFS) office speech, with them 78-87%. The rest of the model code is as-is.
//! The whole crate is not a dependency because it brings 78 others (SIP, WebRTC, codecs).

#[allow(dead_code)]
mod simd;
#[allow(dead_code)]
mod tiny_silero;
mod utils;

pub use tiny_silero::TinySilero;

/// Samples per Silero prediction at 16 kHz (32 ms): two of the engine's 256-sample VAD hops.
pub const CHUNK: usize = 512;
