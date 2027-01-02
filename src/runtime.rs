//! The tokio runtime, built explicitly so settings can be read first (A4 stage 1).
//!
//! `main` loads `.env` before calling [`build`], so `TOKIO_WORKER_THREADS` and `TOKIO_ALT_TIMER` work from `.env` as
//! well as from the environment (which wins, as `config::load_dotenv` keeps variables already set).

/// `TOKIO_ALT_TIMER=1`: tokio's per-worker timer wheels instead of the shared one (unstable; needs the
/// `tokio_unstable` build flag that `.cargo/config.toml` sets).
pub fn alt_timer_from_env() -> bool {
    parse_alt_timer(&std::env::var("TOKIO_ALT_TIMER").unwrap_or_default())
}

fn parse_alt_timer(v: &str) -> bool {
    v.trim() == "1"
}

/// Whether this build can use the alternative timer (it was built with `--cfg tokio_unstable`).
pub fn alt_timer_available() -> bool {
    cfg!(tokio_unstable)
}

/// The multi-thread runtime. tokio still reads `TOKIO_WORKER_THREADS` itself. With `alt_timer` on a build without
/// `tokio_unstable` it builds the default timer; `main` logs `runtime.alt_timer_unavailable` once logging is up.
pub fn build(alt_timer: bool) -> std::io::Result<tokio::runtime::Runtime> {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.enable_all();
    #[cfg(tokio_unstable)]
    if alt_timer {
        b.enable_alt_timer();
    }
    #[cfg(not(tokio_unstable))]
    let _ = alt_timer;
    b.build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn the_runtime_sleeps_and_wakes_with_either_timer() {
        for alt in [false, true] {
            let rt = build(alt).unwrap();
            let took = rt.block_on(async {
                let t = Instant::now();
                tokio::time::sleep(Duration::from_millis(30)).await;
                t.elapsed()
            });
            assert!(took >= Duration::from_millis(30), "alt={alt}: {took:?}");
        }
    }

    #[test]
    fn alt_timer_is_off_unless_set_to_1() {
        assert!(!parse_alt_timer(""));
        assert!(!parse_alt_timer("0"));
        assert!(!parse_alt_timer("true"));
        assert!(parse_alt_timer("1"));
    }

    #[test]
    fn this_build_has_the_alt_timer() {
        // .cargo/config.toml sets --cfg tokio_unstable; without it TOKIO_ALT_TIMER=1 silently builds the default timer.
        assert!(alt_timer_available());
    }
}
