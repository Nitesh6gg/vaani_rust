//! One call's media plane over an accepted AudioSocket TCP connection:
//!
//! ```text
//! TCP read -> reader task -> inbound (cap 50) -> [agent's 20ms tick takes all that wait]
//! [agent] -> outbound (cap 5) -> writer task (own 20ms tick) -> TCP write
//! ```
//!
//! Exactly two tasks per call (reader, writer) joined by bounded channels --
//! never a task per frame (invariant #4). The writer keeps ticking and sends
//! silence when nothing is queued, so a slow agent never starves the far end
//! (invariants #1/#7). Ticks use a coalescing interval: after a stall the
//! missed ticks are skipped, not replayed in a burst.

use super::{FRAME_INTERVAL, FRAME_SIZE, Frame, SILENCE, audiosocket};
use crate::metrics;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpStream, tcp::OwnedReadHalf},
    sync::mpsc,
    time::{self, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

/// Agent audio waiting for the writer (~100ms).
const QUEUE: usize = 5;
/// Caller audio waiting for the agent (1 s). The agent takes everything waiting on each tick, so this
/// only fills while it can't: as the call starts (the workflow loading, the STT connecting) or when
/// Asterisk delivers a clump of frames after a stall. With 5 slots here and one frame taken per tick,
/// 40% of the calls of a real campaign lost caller audio, mostly their first words.
pub const INBOUND_QUEUE: usize = 50;

pub struct MediaStats {
    pub packets_in: AtomicU64,
    pub packets_out: AtomicU64,
    pub silence_out: AtomicU64,
    pub malformed: AtomicU64,
    pub inbound_dropped: AtomicU64,
    /// RTP only (a SIP call): packets of another payload type than the call's codec (telephone-event, comfort noise...),
    /// and sequence numbers that didn't follow the previous one (loss or reordering; there is no jitter buffer).
    pub rtp_dropped_pt: AtomicU64,
    pub rtp_gaps: AtomicU64,
    /// RTP from an address other than the latched one, dropped (SIP only).
    pub rtp_dropped_source: AtomicU64,
    /// When the media connection was set up: the offsets below count from here.
    origin: std::time::Instant,
    /// Offsets (ms) of the first and the latest caller frame; `NEVER` until one arrives.
    first_in_ms: AtomicU64,
    last_in_ms: AtomicU64,
    /// The longest wait (ms) between two caller frames.
    max_gap_ms: AtomicU64,
    /// When the media connection ended (offset, ms); `NEVER` while it is up. The gap at the end is measured to here, not to
    /// when the summary happens to be written (which can wait behind other post-call work).
    ended_ms: AtomicU64,
    /// Set by whichever task first declares the media dead (the writer's tick or the reader's slow check), so it is logged
    /// and counted once.
    dead_declared: AtomicBool,
}

const NEVER: u64 = u64::MAX;

impl Default for MediaStats {
    fn default() -> Self {
        Self {
            packets_in: AtomicU64::new(0),
            packets_out: AtomicU64::new(0),
            silence_out: AtomicU64::new(0),
            malformed: AtomicU64::new(0),
            inbound_dropped: AtomicU64::new(0),
            rtp_dropped_pt: AtomicU64::new(0),
            rtp_gaps: AtomicU64::new(0),
            rtp_dropped_source: AtomicU64::new(0),
            origin: std::time::Instant::now(),
            first_in_ms: AtomicU64::new(NEVER),
            last_in_ms: AtomicU64::new(NEVER),
            max_gap_ms: AtomicU64::new(0),
            ended_ms: AtomicU64::new(NEVER),
            dead_declared: AtomicBool::new(false),
        }
    }
}

/// When the caller's audio arrived, over a call's media: what tells "no audio at all" from "it started late", "it had holes"
/// and "it stopped before the end". Offsets are ms from the media connection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CallerAudio {
    pub first_ms: Option<u64>,
    /// The longest wait between two caller frames (a clump of frames after a stall shows here).
    pub max_gap_ms: u64,
    /// How long before now the latest caller frame came (the whole age when there was none).
    pub end_gap_ms: u64,
}

impl CallerAudio {
    /// One word for the call's caller audio: `none` (no frame ever), `late_start` (first after 2 s), `gaps` (a wait of 1 s or
    /// more inside the call), `stopped` (nothing for the last 5 s) or `ok`.
    pub fn shape(&self) -> &'static str {
        match self.first_ms {
            None => "none",
            Some(f) if f >= 2000 => "late_start",
            _ if self.max_gap_ms >= 1000 => "gaps",
            _ if self.end_gap_ms >= 5000 => "stopped",
            _ => "ok",
        }
    }
}

impl MediaStats {
    /// A caller frame has been read.
    pub fn caller_frame(&self) {
        let now = self.origin.elapsed().as_millis() as u64;
        let _ = self.first_in_ms.compare_exchange(NEVER, now, Relaxed, Relaxed);
        let prev = self.last_in_ms.swap(now, Relaxed);
        if prev != NEVER {
            self.max_gap_ms.fetch_max(now.saturating_sub(prev), Relaxed);
        }
    }

    /// The media connection ended: the end gap stops growing.
    pub fn media_ended(&self) {
        let _ = self.ended_ms.compare_exchange(NEVER, self.origin.elapsed().as_millis() as u64, Relaxed, Relaxed);
    }

    /// How long since the latest caller frame, or since the media connection was set up if none came yet.
    pub fn quiet_for(&self) -> Duration {
        let now = self.origin.elapsed().as_millis() as u64;
        let last = self.last_in_ms.load(Relaxed);
        Duration::from_millis(if last == NEVER { now } else { now.saturating_sub(last) })
    }

    pub fn caller_audio(&self) -> CallerAudio {
        let ended = self.ended_ms.load(Relaxed);
        let now = if ended == NEVER { self.origin.elapsed().as_millis() as u64 } else { ended };
        let (first, last) = (self.first_in_ms.load(Relaxed), self.last_in_ms.load(Relaxed));
        CallerAudio {
            first_ms: (first != NEVER).then_some(first),
            max_gap_ms: self.max_gap_ms.load(Relaxed),
            end_gap_ms: if last == NEVER { now } else { now.saturating_sub(last) },
        }
    }
}

/// What a direct sink did with a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkResult {
    Sent,
    /// Not sent, the call carries on (the socket was full).
    Dropped,
    /// The media can't be used any more: it is closed.
    Closed,
}

/// Sends one frame to the far end without waiting: a media shard's tick calls it for every call it steps.
pub trait FrameSink: Send {
    fn send(&mut self, frame: &Frame) -> SinkResult;
}

/// Where the agent's audio goes.
pub enum Output {
    /// To the call's writer task, which has its own 20 ms tick and sends silence when this is empty. `try_send`: a full
    /// queue drops (never blocks the tick).
    Queue(mpsc::Sender<Frame>),
    /// Straight to the socket on the caller's (a shard's) tick: something is sent every tick, silence when there's no frame.
    Direct(Box<dyn FrameSink>),
}

pub struct MediaIo {
    /// Caller audio, 20ms frames. Empty between arrivals: the consumer
    /// substitutes silence on its own tick, and takes every frame waiting when several are.
    pub inbound: mpsc::Receiver<Frame>,
    /// Agent audio to play: `emit`.
    pub output: Output,
    /// Cancelled when the connection ends: far-end hangup, error, or dead media.
    pub closed: CancellationToken,
    pub stats: Arc<MediaStats>,
    /// No caller audio for this long is dead media (0 = never): checked by `check_dead` with direct output.
    pub dead_after: Duration,
    /// When the direct output last sent, for the pacer drift.
    last_sent: Option<std::time::Instant>,
}

impl MediaIo {
    pub fn new(
        inbound: mpsc::Receiver<Frame>,
        output: Output,
        closed: CancellationToken,
        stats: Arc<MediaStats>,
        dead_after: Duration,
    ) -> Self {
        Self { inbound, output, closed, stats, dead_after, last_sent: None }
    }

    /// Plays one tick of agent audio; true when a real frame was accepted.
    /// - Queue: `Some` is queued for the writer (a full queue drops and counts it); `None` does nothing, the writer sends
    ///   silence.
    /// - Direct: sends the frame, or silence, every call. Times this call's spacing since its previous send against 20 ms
    ///   (`vaani_pacer_drift_ms`); a drop is counted; a closed sink closes the media.
    pub fn emit(&mut self, frame: Option<Frame>) -> bool {
        match &mut self.output {
            Output::Queue(q) => {
                let Some(f) = frame else { return false };
                if q.try_send(f).is_ok() {
                    return true;
                }
                metrics::MEDIA_QUEUE_DROPPED.fetch_add(1, Relaxed); // queue full: dropped, never blocks the tick
                false
            }
            Output::Direct(sink) => {
                let now = std::time::Instant::now();
                if let Some(prev) = self.last_sent.replace(now) {
                    metrics::PACER_DRIFT_MS.observe((now - prev).abs_diff(FRAME_INTERVAL).as_secs_f64() * 1000.0);
                }
                match sink.send(frame.as_ref().unwrap_or(&SILENCE)) {
                    SinkResult::Sent => {
                        self.stats.packets_out.fetch_add(1, Relaxed);
                        if frame.is_none() {
                            self.stats.silence_out.fetch_add(1, Relaxed);
                        }
                        frame.is_some()
                    }
                    SinkResult::Dropped => {
                        metrics::MEDIA_QUEUE_DROPPED.fetch_add(1, Relaxed);
                        false
                    }
                    SinkResult::Closed => {
                        self.stats.media_ended();
                        self.closed.cancel();
                        false
                    }
                }
            }
        }
    }

    /// Direct output with a `dead_after`: declares the media dead (once) when the caller has sent nothing for that long.
    /// With queue output the writer task checks it on its own tick.
    pub fn check_dead(&mut self, call_id: &str) -> bool {
        matches!(self.output, Output::Direct(_)) && declare_dead(call_id, &self.stats, self.dead_after, &self.closed)
    }
}

/// Whether a call's media counts as dead: `dead_after` set (0 = never) and no caller frame for that long.
pub(crate) fn dead(stats: &MediaStats, dead_after: Duration) -> bool {
    !dead_after.is_zero() && stats.quiet_for() >= dead_after
}

/// Declares the media dead if it is, once per call: logs `media.dead`, counts it, freezes the caller-audio end gap and
/// closes the media. True when this call did it.
fn declare_dead(call_id: &str, stats: &MediaStats, dead_after: Duration, closed: &CancellationToken) -> bool {
    if !dead(stats, dead_after) || stats.dead_declared.swap(true, Relaxed) {
        return false;
    }
    metrics::MEDIA_WATCHDOG_TIMEOUTS.fetch_add(1, Relaxed);
    tracing::warn!(call_id = %call_id, event = "media.dead", secs = dead_after.as_secs(), "no inbound media; ending call media");
    stats.media_ended();
    closed.cancel();
    true
}

pub fn new_ticker() -> time::Interval {
    let mut t = time::interval(FRAME_INTERVAL);
    t.set_missed_tick_behavior(MissedTickBehavior::Skip);
    t
}

/// Starts the reader and writer tasks. `dead_after` (0 = never) is how long
/// inbound may be completely silent before the call's media is declared dead.
/// `cancel` is the call's lifetime: cancelling it stops both tasks.
pub fn spawn(call_id: String, stream: TcpStream, dead_after: Duration, cancel: CancellationToken) -> MediaIo {
    let _ = stream.set_nodelay(true);
    let (rd, mut wr) = stream.into_split();
    let (in_tx, in_rx) = mpsc::channel::<Frame>(INBOUND_QUEUE);
    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(QUEUE);
    let closed = CancellationToken::new();
    let stats = Arc::new(MediaStats::default());

    tokio::spawn(read_loop(call_id.clone(), rd, in_tx, dead_after, cancel.clone(), closed.clone(), stats.clone()));

    let (closed_w, stats_w) = (closed.clone(), stats.clone());
    tokio::spawn(async move {
        let mut tick = new_ticker();
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE]; // reused: no per-frame alloc
        let mut last_tick: Option<time::Instant> = None;
        let cancelled = cancel.cancelled();
        let closed_fut = closed_w.cancelled();
        tokio::pin!(cancelled);
        tokio::pin!(closed_fut);
        loop {
            let at = tokio::select! {
                _ = &mut cancelled => break,
                _ = &mut closed_fut => break,
                at = tick.tick() => at,
            };
            // How far this tick's interval is from the nominal 20ms (a stall shows as one big miss).
            if let Some(prev) = last_tick {
                metrics::PACER_DRIFT_MS.observe((at - prev).abs_diff(FRAME_INTERVAL).as_secs_f64() * 1000.0);
            }
            last_tick = Some(at);
            // Dead media, checked on the tick the writer already has, instead of a deadline the reader re-armed per frame.
            if declare_dead(&call_id, &stats_w, dead_after, &closed_w) {
                break;
            }
            let (frame, filler) = match out_rx.try_recv() {
                Ok(f) => (f, false),
                Err(_) => (SILENCE, true),
            };
            // One write per frame (invariant #11). A failed write leaves the
            // framed stream misaligned, so it ends the call's media.
            if let Err(e) = audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN16, &frame).await {
                if !closed_w.is_cancelled() {
                    tracing::error!(call_id = %call_id, error = %e, "media write failed; closing (framed stream can no longer be trusted)");
                }
                metrics::AUDIOSOCKET_SEND_ERRORS.fetch_add(1, Relaxed);
                closed_w.cancel();
                break;
            }
            stats_w.packets_out.fetch_add(1, Relaxed);
            metrics::AUDIOSOCKET_FRAMES_OUT.fetch_add(1, Relaxed);
            if filler {
                stats_w.silence_out.fetch_add(1, Relaxed);
                metrics::AUDIOSOCKET_SILENCE_SENT.fetch_add(1, Relaxed);
            }
        }
        let _ = wr.shutdown().await;
    });

    MediaIo::new(in_rx, Output::Queue(out_tx), closed, stats, dead_after)
}

async fn read_loop(
    call_id: String,
    mut rd: OwnedReadHalf,
    tx: mpsc::Sender<Frame>,
    dead_after: Duration,
    cancel: CancellationToken,
    closed: CancellationToken,
    stats: Arc<MediaStats>,
) {
    let cancelled = cancel.cancelled();
    let closed_fut = closed.cancelled();
    tokio::pin!(cancelled);
    tokio::pin!(closed_fut);
    // No per-frame deadline: the writer's tick declares dead media within 20 ms of `dead_after`. This slow check (every
    // quarter of `dead_after`, not re-armed per frame) covers a writer blocked on a peer that stopped reading, which can't
    // reach its tick.
    let watching = !dead_after.is_zero();
    let mut check = time::interval(if watching { dead_after / 4 } else { Duration::from_secs(3600) });
    check.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let res = tokio::select! {
            _ = &mut cancelled => break,
            _ = &mut closed_fut => break,
            _ = check.tick(), if watching => {
                if declare_dead(&call_id, &stats, dead_after, &closed) {
                    break;
                }
                continue;
            }
            r = audiosocket::read_frame(&mut rd) => r,
        };
        let frame = match res {
            Err(e) => {
                if e.kind() != std::io::ErrorKind::UnexpectedEof {
                    tracing::warn!(call_id = %call_id, error = %e, "media read error");
                }
                break;
            }
            Ok(f) => f,
        };
        match frame {
            audiosocket::Inbound::Audio(f) => {
                stats.packets_in.fetch_add(1, Relaxed);
                stats.caller_frame();
                metrics::AUDIOSOCKET_FRAMES_IN.fetch_add(1, Relaxed);
                metrics::AUDIOSOCKET_BYTES_IN.fetch_add(FRAME_SIZE as u64, Relaxed);
                if tx.try_send(f).is_err() {
                    metrics::MEDIA_INBOUND_DROPPED.fetch_add(1, Relaxed);
                    stats.inbound_dropped.fetch_add(1, Relaxed); // consumer behind: drop, never block the reader
                }
            }
            audiosocket::Inbound::BadAudio(n) => {
                stats.malformed.fetch_add(1, Relaxed);
                metrics::AUDIOSOCKET_MALFORMED.fetch_add(1, Relaxed);
                tracing::debug!(call_id = %call_id, size = n, "audiosocket frame wrong size");
            }
            audiosocket::Inbound::Hangup => break,
            audiosocket::Inbound::Control(kind, _) => {
                tracing::debug!(call_id = %call_id, kind, "audiosocket control frame");
            }
        }
    }
    stats.media_ended();
    closed.cancel();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{io::AsyncReadExt, net::TcpListener};

    #[test]
    fn caller_audio_shapes() {
        let a = |first_ms, max_gap_ms, end_gap_ms| CallerAudio { first_ms, max_gap_ms, end_gap_ms }.shape();
        assert_eq!(a(None, 0, 9000), "none", "a silent caller, or one never heard");
        assert_eq!(a(Some(3500), 20, 100), "late_start");
        assert_eq!(a(Some(200), 1400, 100), "gaps");
        assert_eq!(a(Some(200), 40, 7000), "stopped");
        assert_eq!(a(Some(200), 40, 100), "ok");
        assert_eq!(a(Some(1900), 999, 4999), "ok", "just inside every limit");
    }

    #[tokio::test]
    async fn caller_frames_are_timed_from_the_connection() {
        let s = MediaStats::default();
        assert_eq!(s.caller_audio().first_ms, None);
        assert!(s.caller_audio().end_gap_ms < 1000);
        s.caller_frame();
        tokio::time::sleep(Duration::from_millis(120)).await;
        s.caller_frame();
        s.caller_frame();
        let c = s.caller_audio();
        assert!(c.first_ms.unwrap() < 100, "{c:?}");
        assert!((100..400).contains(&c.max_gap_ms), "the 120 ms wait is the longest gap: {c:?}");
        assert!(c.end_gap_ms < 100, "{c:?}");
        s.media_ended();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(s.caller_audio().end_gap_ms < 100, "frozen when the media ended, not growing with the wait for the summary");
    }

    #[tokio::test]
    async fn echo_frames_and_silence_filler() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = lis.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            let mut scratch = [0u8; 643];
            let mut f = [0u8; FRAME_SIZE];
            f[0] = 42;
            audiosocket::write_frame(&mut s, &mut scratch, audiosocket::KIND_SLIN16, &f).await.unwrap();
            // read three frames back: we expect filler silence (nothing was queued)
            let mut got = vec![];
            for _ in 0..3 {
                let mut buf = [0u8; 643];
                s.read_exact(&mut buf).await.unwrap();
                got.push(buf);
            }
            got
        });
        let (srv, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        let mut io = spawn("t".into(), srv, Duration::from_secs(5), cancel.clone());

        let f = io.inbound.recv().await.unwrap();
        assert_eq!(f[0], 42);

        let got = client.await.unwrap();
        for g in got {
            assert_eq!(&g[..3], &[0x12, 0x02, 0x80]);
            assert!(g[3..].iter().all(|b| *b == 0));
        }
        assert!(io.stats.silence_out.load(Relaxed) >= 3);
        let m = crate::metrics::render();
        let count = |name: &str| m.lines().find_map(|l| l.strip_prefix(name)?.trim().parse::<f64>().ok()).unwrap_or(0.0);
        assert!(count("vaani_pacer_drift_ms_count ") >= 2.0, "each tick after the first is timed against the nominal 20ms");
        assert!(count("vaani_audiosocket_frames_out_total ") >= 3.0 && count("vaani_audiosocket_silence_sent_total ") >= 3.0);
        cancel.cancel();
    }

    /// A server-side `MediaIo` with `dead_after`, and the connected client socket.
    async fn media_pair(dead_after: Duration) -> (MediaIo, TcpStream, CancellationToken) {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (srv, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        (spawn("t".into(), srv, dead_after, cancel.clone()), client, cancel)
    }

    #[tokio::test]
    async fn silent_peer_is_declared_dead_after_the_timeout_not_before() {
        let before = crate::metrics::MEDIA_WATCHDOG_TIMEOUTS.load(Relaxed);
        let (io, _client, cancel) = media_pair(Duration::from_millis(150)).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(!io.closed.is_cancelled(), "declared dead before dead_after");
        let t = std::time::Instant::now();
        while !io.closed.is_cancelled() && t.elapsed() < Duration::from_millis(400) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(io.closed.is_cancelled(), "a silent peer must be declared dead soon after dead_after");
        assert!(crate::metrics::MEDIA_WATCHDOG_TIMEOUTS.load(Relaxed) > before);
        cancel.cancel();
    }

    #[tokio::test]
    async fn a_peer_sending_every_20ms_is_never_declared_dead() {
        let (io, mut client, cancel) = media_pair(Duration::from_millis(100)).await;
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
        let t = std::time::Instant::now();
        while t.elapsed() < Duration::from_millis(500) {
            audiosocket::write_frame(&mut client, &mut scratch, audiosocket::KIND_SLIN16, &[1u8; FRAME_SIZE]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!io.closed.is_cancelled(), "a peer sending audio is alive");
        cancel.cancel();
    }

    #[tokio::test]
    async fn a_frozen_peer_that_neither_sends_nor_reads_is_still_declared_dead() {
        // The peer keeps the TCP connection but reads nothing: with small buffers the writer's write blocks within a few
        // frames, so its tick can't run the dead check. Media must still be declared dead (as the reader's old deadline did).
        // The frozen peer is accepted from a listener with a tiny receive buffer; our media side connects with a tiny send
        // buffer. A few 643-byte frames fill both, long before the 2 s dead_after.
        let lsock = tokio::net::TcpSocket::new_v4().unwrap();
        lsock.set_recv_buffer_size(1024).unwrap();
        lsock.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let lis = lsock.listen(8).unwrap();
        let csock = tokio::net::TcpSocket::new_v4().unwrap();
        csock.set_send_buffer_size(1024).unwrap();
        let ours = csock.connect(lis.local_addr().unwrap()).await.unwrap();
        let (_frozen, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        let io = spawn("t".into(), ours, Duration::from_secs(2), cancel.clone());
        let t = std::time::Instant::now();
        while !io.closed.is_cancelled() && t.elapsed() < Duration::from_secs(4) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(io.closed.is_cancelled(), "a frozen peer must be declared dead even while the writer is blocked");
        cancel.cancel();
    }

    #[test]
    fn read_loop_has_no_deadline_timer() {
        // Re-arming a sleep on every frame was ~50 timer operations a second per call (A4); the writer's tick checks quiet
        // time instead. The needle is split so this test's own source doesn't match it.
        let needle = concat!("time::sleep(", "dead_after)");
        assert!(!include_str!("call.rs").contains(needle), "the reader must not re-arm a per-frame deadline");
    }

    /// Records what it was sent and answers `reply`.
    struct CountingSink {
        sent: Arc<std::sync::Mutex<Vec<Frame>>>,
        reply: SinkResult,
    }

    impl FrameSink for CountingSink {
        fn send(&mut self, frame: &Frame) -> SinkResult {
            self.sent.lock().unwrap().push(*frame);
            self.reply
        }
    }

    fn direct_io(reply: SinkResult) -> (MediaIo, Arc<std::sync::Mutex<Vec<Frame>>>) {
        let sent = Arc::new(std::sync::Mutex::new(vec![]));
        let (_tx, rx) = mpsc::channel(1);
        let sink = CountingSink { sent: sent.clone(), reply };
        let io = MediaIo::new(rx, Output::Direct(Box::new(sink)), CancellationToken::new(), Arc::default(), Duration::ZERO);
        (io, sent)
    }

    #[test]
    fn direct_output_sends_silence_when_there_is_no_frame() {
        let (mut io, sent) = direct_io(SinkResult::Sent);
        for _ in 0..3 {
            assert!(!io.emit(None), "silence is not a real frame");
        }
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 3, "a direct sink is sent something every tick");
        assert!(sent.iter().all(|f| *f == SILENCE));
        assert_eq!(io.stats.silence_out.load(Relaxed), 3);
        assert_eq!(io.stats.packets_out.load(Relaxed), 3);
    }

    #[test]
    fn direct_output_sends_the_frame_given() {
        let (mut io, sent) = direct_io(SinkResult::Sent);
        assert!(io.emit(Some([7u8; FRAME_SIZE])));
        assert_eq!(sent.lock().unwrap()[0], [7u8; FRAME_SIZE]);
        assert_eq!(io.stats.silence_out.load(Relaxed), 0);
    }

    #[test]
    fn direct_output_observes_pacer_drift_once_per_send() {
        let (mut io, _) = direct_io(SinkResult::Sent);
        let before = metrics::PACER_DRIFT_MS.count();
        for _ in 0..5 {
            io.emit(None);
        }
        // Other tests running alongside can observe too, so at least: each send after the first is timed.
        assert!(metrics::PACER_DRIFT_MS.count() - before >= 4);
    }

    #[test]
    fn a_dropped_send_is_counted() {
        let (mut io, _) = direct_io(SinkResult::Dropped);
        let before = metrics::MEDIA_QUEUE_DROPPED.load(Relaxed);
        assert!(!io.emit(Some([1u8; FRAME_SIZE])));
        assert!(metrics::MEDIA_QUEUE_DROPPED.load(Relaxed) > before);
        assert!(!io.closed.is_cancelled());
    }

    #[test]
    fn a_closed_sink_cancels_the_media() {
        let (mut io, _) = direct_io(SinkResult::Closed);
        assert!(!io.emit(Some([1u8; FRAME_SIZE])));
        assert!(io.closed.is_cancelled());
    }

    #[test]
    fn queue_output_drops_when_full_and_counts_it() {
        let (_in_tx, in_rx) = mpsc::channel(1);
        let (out_tx, _out_rx) = mpsc::channel(QUEUE);
        let mut io = MediaIo::new(in_rx, Output::Queue(out_tx), CancellationToken::new(), Arc::default(), Duration::ZERO);
        assert!(!io.emit(None), "no frame: nothing queued (the writer sends silence)");
        for _ in 0..QUEUE {
            assert!(io.emit(Some([1u8; FRAME_SIZE])));
        }
        let before = metrics::MEDIA_QUEUE_DROPPED.load(Relaxed);
        assert!(!io.emit(Some([1u8; FRAME_SIZE])), "a full queue drops");
        assert!(metrics::MEDIA_QUEUE_DROPPED.load(Relaxed) > before);
    }

    #[test]
    fn check_dead_is_only_for_direct_output_with_a_timeout() {
        let (_in_tx, in_rx) = mpsc::channel(1);
        let (out_tx, _out_rx) = mpsc::channel(QUEUE);
        let mut q = MediaIo::new(in_rx, Output::Queue(out_tx), CancellationToken::new(), Arc::default(), Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(5));
        assert!(!q.check_dead("t"), "the queue's writer task checks it");
        let (mut d, _) = direct_io(SinkResult::Sent);
        assert!(!d.check_dead("t"), "dead_after 0: never");
        let (_in_tx, in_rx) = mpsc::channel(1);
        let sink = CountingSink { sent: Arc::default(), reply: SinkResult::Sent };
        let mut d = MediaIo::new(in_rx, Output::Direct(Box::new(sink)), CancellationToken::new(), Arc::default(), Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(5));
        assert!(d.check_dead("t") && d.closed.is_cancelled());
        assert!(!d.check_dead("t"), "declared once");
    }

    #[tokio::test]
    async fn far_end_close_cancels_closed_token() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = lis.local_addr().unwrap();
        let c = TcpStream::connect(addr).await.unwrap();
        let (srv, _) = lis.accept().await.unwrap();
        let io = spawn("t".into(), srv, Duration::ZERO, CancellationToken::new());
        drop(c);
        tokio::time::timeout(Duration::from_secs(2), io.closed.cancelled()).await.unwrap();
    }
}
