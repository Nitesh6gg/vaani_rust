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

use super::g711::{Downsampler, NARROW_SIZE, Upsampler};
use super::{FRAME_INTERVAL, FRAME_SIZE, Frame, SILENCE, audiosocket};
use crate::metrics;
use std::{
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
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
    /// RTP arrival (SIP only, measured: there is no jitter buffer): packets never received (by sequence number, every
    /// payload type), out of order, received twice; the sender's pauses in silence; audio packets more than 20, 40 and
    /// 80 ms behind the fastest one; RFC 3550 interarrival jitter (µs), now and its highest.
    pub rtp_lost: AtomicU64,
    pub rtp_reordered: AtomicU64,
    pub rtp_duplicates: AtomicU64,
    pub rtp_pauses: AtomicU64,
    pub rtp_late: [AtomicU64; 3],
    pub rtp_jitter_us: AtomicU64,
    pub rtp_jitter_max_us: AtomicU64,
    /// Measured packets whose arrival time was the kernel's (`SO_TIMESTAMPNS`), not the reader's clock.
    pub rtp_kernel_times: AtomicU64,
    /// AudioSocket with direct output only: frames the socket took only part of (the rest flushed by a task).
    pub partial_writes: AtomicU64,
    /// When the media connection was set up: the offsets below count from here.
    origin: std::time::Instant,
    /// Offsets (ms) of the first and the latest caller frame; `NEVER` until one arrives. Stamped when the frame is read:
    /// by the reader task as it arrives, or (shard receive) by the shard on its tick, so accurate to one tick (20 ms) there.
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
            rtp_lost: AtomicU64::new(0),
            rtp_reordered: AtomicU64::new(0),
            rtp_duplicates: AtomicU64::new(0),
            rtp_pauses: AtomicU64::new(0),
            rtp_late: [const { AtomicU64::new(0) }; 3],
            rtp_jitter_us: AtomicU64::new(0),
            rtp_jitter_max_us: AtomicU64::new(0),
            rtp_kernel_times: AtomicU64::new(0),
            partial_writes: AtomicU64::new(0),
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

/// Whether a direct source's connection is still up after a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceState {
    Open,
    /// The connection has ended (far-end hangup, EOF, or an error past its limit): not read again.
    Closed,
}

/// Caller audio read straight from the call's socket on its shard's tick, without blocking (shard receive).
pub trait FrameSource: Send {
    /// Reads everything waiting without blocking; each caller frame to `out`, in order; updates the call's MediaStats.
    fn read(&mut self, out: &mut dyn FnMut(Frame)) -> SourceState;
}

/// Where the caller's audio comes from.
pub enum Input {
    /// From the call's reader task, which wakes on every packet and queues its frame (capacity `INBOUND_QUEUE`).
    Queue(mpsc::Receiver<Frame>),
    /// From the socket itself, read on the caller's (a shard's) tick: no reader task.
    Direct(Box<dyn FrameSource>),
}

/// How a call's media runs: today's two tasks, a shard writing (A4), or a shard reading and writing (shard receive).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaMode {
    Tasks,
    Direct,
    Receive,
}

pub struct MediaIo {
    /// Caller audio, 20 ms frames: `read_frames`. Empty between arrivals: the consumer substitutes silence on its own
    /// tick, and takes every frame waiting when several are.
    pub input: Input,
    /// Agent audio to play: `emit`.
    pub output: Output,
    /// Cancelled when the connection ends: far-end hangup, error, or dead media.
    pub closed: CancellationToken,
    pub stats: Arc<MediaStats>,
    /// No caller audio for this long is dead media (0 = never): checked by `check_dead` with direct output.
    pub dead_after: Duration,
    /// When the direct output last sent, for the pacer drift.
    last_sent: Option<std::time::Instant>,
    /// A direct source said `Closed`: it isn't read again.
    source_closed: bool,
}

impl MediaIo {
    pub fn new(input: Input, output: Output, closed: CancellationToken, stats: Arc<MediaStats>, dead_after: Duration) -> Self {
        Self { input, output, closed, stats, dead_after, last_sent: None, source_closed: false }
    }

    /// Every caller frame waiting, oldest first, at most `INBOUND_QUEUE`; returns how many it gave `out`.
    /// - Queue: what the reader task queued.
    /// - Direct: one read of the source. Frames past `INBOUND_QUEUE` in one read are dropped and counted (as a full queue
    ///   drops them); on `Closed` the media ends (`stats.media_ended()`, `closed` cancelled) and the source isn't read again.
    pub fn read_frames(&mut self, out: &mut impl FnMut(Frame)) -> usize {
        let mut n = 0;
        match &mut self.input {
            Input::Queue(rx) => {
                while n < INBOUND_QUEUE
                    && let Ok(f) = rx.try_recv()
                {
                    out(f);
                    n += 1;
                }
            }
            Input::Direct(source) => {
                if self.source_closed {
                    return 0;
                }
                let mut dropped = 0u64;
                let state = source.read(&mut |f| {
                    if n < INBOUND_QUEUE {
                        out(f);
                        n += 1;
                    } else {
                        dropped += 1;
                    }
                });
                if dropped > 0 {
                    metrics::MEDIA_INBOUND_DROPPED.fetch_add(dropped, Relaxed);
                    self.stats.inbound_dropped.fetch_add(dropped, Relaxed);
                }
                if state == SourceState::Closed {
                    self.source_closed = true;
                    self.stats.media_ended();
                    self.closed.cancel();
                }
            }
        }
        n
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
                    metrics::SEND_SPACING_MS.observe((now - prev).as_secs_f64() * 1000.0);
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

/// Starts a call's media over its AudioSocket connection. `dead_after` (0 = never) is how long
/// inbound may be completely silent before the call's media is declared dead.
/// `cancel` is the call's lifetime: cancelling it stops the media's tasks.
///
/// - `Tasks`: a reader task and a writer task.
/// - `Direct`: no writer task; the agent's audio goes out through a `SocketSink` on whoever steps the call (a media shard),
///   which also runs the dead check (`MediaIo::check_dead`). The reader task stays.
/// - `Receive`: no task at all. The connection leaves tokio's epoll (`into_std`); the shard reads it (`SocketSource`) and
///   writes it (`SocketSink`) on its tick, both on the same socket. Dropping the `MediaIo` closes the connection.
///
/// `narrow` (`NARROWBAND=asterisk`, externalMedia `format: "slin"`): the wire carries 8 kHz. Each caller frame is upsampled
/// to a 16 kHz `Frame` as it is read and each agent frame downsampled as it is written (kind 0x10, 320 bytes), by one
/// resampler per call and direction, in every mode; everything past the edge is the usual 16 kHz.
pub fn spawn(
    call_id: String,
    stream: TcpStream,
    dead_after: Duration,
    cancel: CancellationToken,
    mode: MediaMode,
    narrow: bool,
) -> MediaIo {
    let _ = stream.set_nodelay(true);
    super::conntrack::check_first(&call_id, &stream);
    let closed = CancellationToken::new();
    let stats = Arc::new(MediaStats::default());

    if mode == MediaMode::Receive {
        let socket = match stream.into_std() {
            Ok(s) => Arc::new(s), // still non-blocking
            Err(e) => {
                tracing::error!(call_id = %call_id, event = "media.socket_failed", error = %e,
                    "could not take the AudioSocket connection out of tokio for the shard to read; ending call media");
                stats.media_ended();
                closed.cancel();
                return MediaIo::new(Input::Queue(mpsc::channel(1).1), Output::Queue(mpsc::channel(1).0), closed, stats, dead_after);
            }
        };
        let source = SocketSource {
            call_id: call_id.clone(),
            socket: Shared(socket.clone()),
            buf: [0u8; READ_BUF],
            len: 0,
            skip: 0,
            stats: stats.clone(),
            up: narrow.then(Upsampler::new),
        };
        let sink = SocketSink {
            call_id,
            socket: Shared(socket.clone()),
            wr: RegisterToFlush(socket),
            flushing: Arc::new(AtomicBool::new(false)),
            closed: closed.clone(),
            scratch: [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE],
            stats: stats.clone(),
            down: narrow.then(Downsampler::new),
        };
        return MediaIo::new(Input::Direct(Box::new(source)), Output::Direct(Box::new(sink)), closed, stats, dead_after);
    }

    let (in_tx, in_rx) = mpsc::channel::<Frame>(INBOUND_QUEUE);
    if mode == MediaMode::Direct {
        let (stream, socket) = match with_sender(stream) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(call_id = %call_id, event = "media.socket_failed", error = %e,
                    "could not clone the AudioSocket connection for direct output; ending call media");
                stats.media_ended();
                closed.cancel();
                return MediaIo::new(Input::Queue(in_rx), Output::Queue(mpsc::channel(1).0), closed, stats, dead_after);
            }
        };
        let (rd, wr) = stream.into_split();
        // No dead check in the reader: the shard's tick runs `MediaIo::check_dead` every 20 ms, and the sink never blocks.
        tokio::spawn(read_loop(call_id.clone(), rd, in_tx, Duration::ZERO, cancel, closed.clone(), stats.clone(), narrow));
        let sink = SocketSink {
            call_id,
            socket,
            wr: Arc::new(tokio::sync::Mutex::new(wr)),
            flushing: Arc::new(AtomicBool::new(false)),
            closed: closed.clone(),
            scratch: [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE],
            stats: stats.clone(),
            down: narrow.then(Downsampler::new),
        };
        return MediaIo::new(Input::Queue(in_rx), Output::Direct(Box::new(sink)), closed, stats, dead_after);
    }

    let (rd, mut wr) = stream.into_split();
    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(QUEUE);

    tokio::spawn(read_loop(call_id.clone(), rd, in_tx, dead_after, cancel.clone(), closed.clone(), stats.clone(), narrow));

    let (closed_w, stats_w) = (closed.clone(), stats.clone());
    tokio::spawn(async move {
        let mut tick = new_ticker();
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE]; // reused: no per-frame alloc
        let mut down = narrow.then(Downsampler::new);
        let mut last_tick: Option<time::Instant> = None;
        let mut last_send: Option<std::time::Instant> = None;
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
            // The real spacing of this call's sends, by the clock (the tick's `at` is its schedule, not when it fired).
            let now = std::time::Instant::now();
            if let Some(prev) = last_send.replace(now) {
                metrics::SEND_SPACING_MS.observe((now - prev).as_secs_f64() * 1000.0);
            }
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
            let written = match down.as_mut() {
                Some(d) => audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN, &d.frame(&frame)).await,
                None => audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN16, &frame).await,
            };
            if let Err(e) = written {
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

    MediaIo::new(Input::Queue(in_rx), Output::Queue(out_tx), closed, stats, dead_after)
}

/// How long the rest of a partly written frame may take to go out before the media is closed.
const FLUSH_WITHIN: Duration = FRAME_INTERVAL;

/// The connection for the reader, and a clone of it for writing from a shard's tick. The clone is a plain non-blocking
/// socket: tokio's `try_write` reports `WouldBlock` until its reactor has seen the socket writable, which drops a new
/// call's first frames; the kernel's own answer doesn't.
fn with_sender(stream: TcpStream) -> std::io::Result<(TcpStream, std::net::TcpStream)> {
    let std = stream.into_std()?; // still non-blocking, and the clone shares that
    let sender = std.try_clone()?;
    Ok((TcpStream::from_std(std)?, sender))
}

/// Writes the agent's audio straight from the stepping tick, never waiting. A frame goes out in one write (invariant 11);
/// when the socket takes only part of it, the rest is flushed at once by a task (Asterisk allows 5 ms between a frame's
/// header and payload), later frames are dropped until it is done, and a flush that takes longer than 20 ms closes the
/// media: the framed stream can no longer be trusted.
///
/// `W` is the non-blocking socket and `F` where the flush writes: in a call, a std clone of the connection and its tokio
/// write half (Direct), or the one shared std socket and a duplicate registered only for the flush (Receive); in tests, a
/// scripted socket that takes part of a frame on purpose (some kernels never split a 643-byte write).
struct SocketSink<W, F> {
    call_id: String,
    socket: W,
    /// Where the rest of a partly written frame goes (the same connection).
    wr: F,
    flushing: Arc<AtomicBool>,
    closed: CancellationToken,
    scratch: [u8; audiosocket::HEADER_SIZE + FRAME_SIZE],
    stats: Arc<MediaStats>,
    /// A narrowband call's resampler: frames go out at 8 kHz (kind 0x10, 320 bytes).
    down: Option<Downsampler>,
}

/// A whole AudioSocket frame's bytes, on the stack.
type Framed = [u8; audiosocket::HEADER_SIZE + FRAME_SIZE];

/// Where a flush task writes the rest of a partly written frame (`rest[..len]`), waiting for the socket as it must.
trait FlushTarget: Send + 'static {
    fn write_rest(&self, rest: Framed, len: usize) -> impl Future<Output = std::io::Result<()>> + Send + 'static;
}

/// A connection still in tokio (Direct): its write half, kept for the call.
impl<A: tokio::io::AsyncWrite + Unpin + Send + 'static> FlushTarget for Arc<tokio::sync::Mutex<A>> {
    fn write_rest(&self, rest: Framed, len: usize) -> impl Future<Output = std::io::Result<()>> + Send + 'static {
        let wr = self.clone();
        async move { wr.lock().await.write_all(&rest[..len]).await }
    }
}

/// A connection out of tokio's epoll (Receive): only while a flush runs, a duplicate of it is registered with tokio to wait
/// for writability, and dropped (deregistered) once the rest went out. Partial writes are rare, so the cost is paid only then.
struct RegisterToFlush(Arc<std::net::TcpStream>);

impl FlushTarget for RegisterToFlush {
    fn write_rest(&self, rest: Framed, len: usize) -> impl Future<Output = std::io::Result<()>> + Send + 'static {
        let socket = self.0.clone();
        async move {
            let mut dup = TcpStream::from_std(socket.try_clone()?)?;
            dup.write_all(&rest[..len]).await
        }
    }
}

/// One std socket shared by a Receive-mode call's source and sink: reads and writes go through `&TcpStream`, so the call
/// keeps one descriptor, closed when the last holder drops it.
struct Shared(Arc<std::net::TcpStream>);

impl std::io::Read for Shared {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl std::io::Write for Shared {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        (&*self.0).write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A Receive-mode call's read buffer: a few frames' worth (a frame is 643 bytes). A read that fills it reads again.
const READ_BUF: usize = 4096;

/// Reads the caller's AudioSocket frames straight from the connection on the shard's tick, never waiting: what the reader
/// task does per frame, without the task. A frame cut across two reads waits in `buf` for the rest; a frame too big for
/// `buf` (only a control frame can be) is counted and its bytes skipped.
struct SocketSource<R> {
    call_id: String,
    socket: R,
    buf: [u8; READ_BUF],
    /// Bytes waiting in `buf`.
    len: usize,
    /// Bytes still to skip of a frame too big for `buf`.
    skip: usize,
    stats: Arc<MediaStats>,
    /// A narrowband call's resampler: caller frames arrive at 8 kHz.
    up: Option<Upsampler>,
}

impl<R: std::io::Read + Send> FrameSource for SocketSource<R> {
    fn read(&mut self, out: &mut dyn FnMut(Frame)) -> SourceState {
        use std::io::ErrorKind;
        loop {
            let want = READ_BUF - self.len;
            if want == 0 {
                return SourceState::Open; // can't happen: parsing always leaves less than a frame that fits
            }
            match self.socket.read(&mut self.buf[self.len..]) {
                Ok(0) => {
                    self.parse(out);
                    return SourceState::Closed; // the far end closed the connection
                }
                Ok(n) => {
                    self.len += n;
                    if self.parse(out) {
                        return SourceState::Closed; // a hangup frame, after the frames before it were heard
                    }
                    if n < want {
                        return SourceState::Open; // drained: a full read means more may be waiting
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return SourceState::Open,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => {
                    tracing::warn!(call_id = %self.call_id, error = %e, "media read error");
                    return SourceState::Closed;
                }
            }
        }
    }
}

impl<R> SocketSource<R> {
    /// Hands every whole frame waiting in `buf` to `out` (audio) or counts it, as the reader task does, and keeps a cut
    /// frame's start for the next read. True on a hangup frame (nothing after it is parsed).
    fn parse(&mut self, out: &mut dyn FnMut(Frame)) -> bool {
        let (mut at, mut hangup) = (0, false);
        while at < self.len {
            if self.skip > 0 {
                let k = self.skip.min(self.len - at);
                (at, self.skip) = (at + k, self.skip - k);
                continue;
            }
            let rest = &self.buf[at..self.len];
            if let &[kind, hi, lo, ..] = rest {
                let size = audiosocket::HEADER_SIZE + usize::from(u16::from_be_bytes([hi, lo]));
                if size > READ_BUF {
                    match kind {
                        audiosocket::KIND_HANGUP => hangup = true,
                        audiosocket::KIND_SLIN16 => self.malformed(size - audiosocket::HEADER_SIZE),
                        audiosocket::KIND_SLIN | audiosocket::KIND_SLIN12 if self.up.is_some() => {
                            self.malformed(size - audiosocket::HEADER_SIZE)
                        }
                        _ => tracing::debug!(call_id = %self.call_id, kind, size, "audiosocket control frame too big to read; skipped"),
                    }
                    if hangup {
                        break;
                    }
                    self.skip = size;
                    continue;
                }
            }
            let Some((inbound, used)) = audiosocket::parse(rest, self.up.is_some()) else { break };
            at += used;
            let (inbound, wire) = widen(inbound, self.up.as_mut());
            match inbound {
                audiosocket::Inbound::Audio(f) => {
                    self.stats.packets_in.fetch_add(1, Relaxed);
                    self.stats.caller_frame();
                    metrics::AUDIOSOCKET_FRAMES_IN.fetch_add(1, Relaxed);
                    metrics::AUDIOSOCKET_BYTES_IN.fetch_add(wire, Relaxed);
                    out(f);
                }
                audiosocket::Inbound::BadAudio(n) => self.malformed(n),
                audiosocket::Inbound::Audio8(_) => {} // widened above: parsed only with an upsampler
                audiosocket::Inbound::Hangup => {
                    hangup = true;
                    break;
                }
                audiosocket::Inbound::Control(kind, _) => tracing::debug!(call_id = %self.call_id, kind, "audiosocket control frame"),
            }
        }
        self.buf.copy_within(at..self.len, 0);
        self.len -= at;
        hangup
    }

    fn malformed(&self, size: usize) {
        self.stats.malformed.fetch_add(1, Relaxed);
        metrics::AUDIOSOCKET_MALFORMED.fetch_add(1, Relaxed);
        tracing::debug!(call_id = %self.call_id, size, "audiosocket frame wrong size");
    }
}

impl<W, F> FrameSink for SocketSink<W, F>
where
    W: std::io::Write + Send,
    F: FlushTarget,
{
    fn send(&mut self, frame: &Frame) -> SinkResult {
        use std::io::ErrorKind;
        if self.flushing.load(Acquire) {
            return SinkResult::Dropped;
        }
        let encoded = match self.down.as_mut() {
            Some(d) => audiosocket::encode_into(&mut self.scratch, audiosocket::KIND_SLIN, &d.frame(frame)),
            None => audiosocket::encode_into(&mut self.scratch, audiosocket::KIND_SLIN16, frame),
        };
        let framed = match encoded {
            Ok(f) => f,
            Err(_) => return SinkResult::Dropped, // can't happen: the scratch fits a frame
        };
        match self.socket.write(framed) {
            Ok(n) if n == framed.len() => {}
            Ok(0) => return SinkResult::Closed,
            Ok(n) => {
                metrics::AUDIOSOCKET_PARTIAL_WRITES.fetch_add(1, Relaxed);
                self.stats.partial_writes.fetch_add(1, Relaxed);
                self.flushing.store(true, Release);
                let mut rest: Framed = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
                let len = framed.len() - n;
                rest[..len].copy_from_slice(&framed[n..]);
                let write = self.wr.write_rest(rest, len);
                let (flushing, closed, call_id) = (self.flushing.clone(), self.closed.clone(), self.call_id.clone());
                tokio::spawn(async move {
                    match time::timeout(FLUSH_WITHIN, write).await {
                        Ok(Ok(())) => flushing.store(false, Release),
                        Ok(Err(e)) => {
                            if !closed.is_cancelled() {
                                tracing::error!(call_id = %call_id, error = %e, "media write failed; closing (framed stream can no longer be trusted)");
                            }
                            metrics::AUDIOSOCKET_SEND_ERRORS.fetch_add(1, Relaxed);
                            closed.cancel();
                        }
                        Err(_) => {
                            tracing::warn!(call_id = %call_id, event = "media.flush_stalled", ms = FLUSH_WITHIN.as_millis() as u64,
                                "the rest of a partly written frame didn't go out in time; closing call media");
                            metrics::AUDIOSOCKET_SEND_ERRORS.fetch_add(1, Relaxed);
                            closed.cancel();
                        }
                    }
                });
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => return SinkResult::Dropped,
            Err(e) => {
                if !self.closed.is_cancelled() {
                    tracing::error!(call_id = %self.call_id, error = %e, "media write failed; closing (framed stream can no longer be trusted)");
                }
                metrics::AUDIOSOCKET_SEND_ERRORS.fetch_add(1, Relaxed);
                return SinkResult::Closed;
            }
        }
        metrics::AUDIOSOCKET_FRAMES_OUT.fetch_add(1, Relaxed);
        if *frame == SILENCE {
            metrics::AUDIOSOCKET_SILENCE_SENT.fetch_add(1, Relaxed);
        }
        SinkResult::Sent
    }
}

/// A narrowband call's 8 kHz caller frame as the engine hears it, a 16 kHz `Frame`, and the payload bytes it took on the
/// wire (for `vaani_audiosocket_bytes_in_total`). Anything else passes through.
fn widen(inbound: audiosocket::Inbound, up: Option<&mut Upsampler>) -> (audiosocket::Inbound, u64) {
    match (inbound, up) {
        (audiosocket::Inbound::Audio8(n), Some(up)) => (audiosocket::Inbound::Audio(up.frame(&n)), NARROW_SIZE as u64),
        (inbound, _) => (inbound, FRAME_SIZE as u64),
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_loop(
    call_id: String,
    mut rd: OwnedReadHalf,
    tx: mpsc::Sender<Frame>,
    dead_after: Duration,
    cancel: CancellationToken,
    closed: CancellationToken,
    stats: Arc<MediaStats>,
    narrow: bool,
) {
    let mut up = narrow.then(Upsampler::new);
    let cancelled = cancel.cancelled();
    let closed_fut = closed.cancelled();
    tokio::pin!(cancelled);
    tokio::pin!(closed_fut);
    // No per-frame deadline: the writer's tick declares dead media within 20 ms of `dead_after`. This slow check (every
    // quarter of `dead_after`, not re-armed per frame) covers a writer blocked on a peer that stopped reading, which can't
    // reach its tick. Direct output passes 0: the shard checks, and its sink never blocks.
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
            r = audiosocket::read_frame(&mut rd, narrow) => r,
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
        let (frame, wire) = widen(frame, up.as_mut());
        match frame {
            audiosocket::Inbound::Audio(f) => {
                stats.packets_in.fetch_add(1, Relaxed);
                stats.caller_frame();
                metrics::AUDIOSOCKET_FRAMES_IN.fetch_add(1, Relaxed);
                metrics::AUDIOSOCKET_BYTES_IN.fetch_add(wire, Relaxed);
                if tx.try_send(f).is_err() {
                    metrics::MEDIA_INBOUND_DROPPED.fetch_add(1, Relaxed);
                    stats.inbound_dropped.fetch_add(1, Relaxed); // consumer behind: drop, never block the reader
                }
            }
            audiosocket::Inbound::Audio8(_) => {} // widened above: parsed only with an upsampler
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
    use std::{collections::VecDeque, sync::atomic::AtomicUsize};
    use tokio::{io::AsyncReadExt, net::TcpListener};

    /// A source that hands out one scripted batch per `read` and counts its reads.
    struct FakeSource {
        batches: VecDeque<(Vec<Frame>, SourceState)>,
        reads: Arc<AtomicUsize>,
    }

    impl FrameSource for FakeSource {
        fn read(&mut self, out: &mut dyn FnMut(Frame)) -> SourceState {
            self.reads.fetch_add(1, Relaxed);
            let (frames, state) = self.batches.pop_front().unwrap_or((Vec::new(), SourceState::Open));
            frames.into_iter().for_each(&mut *out);
            state
        }
    }

    /// A frame whose first two bytes are `n` (little-endian), to check order.
    fn numbered(n: u16) -> Frame {
        let mut f = SILENCE;
        f[..2].copy_from_slice(&n.to_le_bytes());
        f
    }

    fn number(f: &Frame) -> u16 {
        u16::from_le_bytes([f[0], f[1]])
    }

    /// A queue-mode call's caller-audio queue.
    fn queue(io: &mut MediaIo) -> &mut mpsc::Receiver<Frame> {
        match &mut io.input {
            Input::Queue(rx) => rx,
            Input::Direct(_) => panic!("expected a queue-mode call"),
        }
    }

    fn source_io(batches: Vec<(Vec<Frame>, SourceState)>) -> (MediaIo, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let source = FakeSource { batches: batches.into(), reads: reads.clone() };
        let io = MediaIo::new(
            Input::Direct(Box::new(source)),
            Output::Queue(mpsc::channel(1).0),
            CancellationToken::new(),
            Arc::default(),
            Duration::ZERO,
        );
        (io, reads)
    }

    #[test]
    fn read_frames_from_a_queue_takes_every_waiting_frame_in_order() {
        let (tx, rx) = mpsc::channel(INBOUND_QUEUE);
        let mut io =
            MediaIo::new(Input::Queue(rx), Output::Queue(mpsc::channel(1).0), CancellationToken::new(), Arc::default(), Duration::ZERO);
        (1..=3).for_each(|n| tx.try_send(numbered(n)).unwrap());
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(number(&f))), 3);
        assert_eq!(got, [1, 2, 3]);
        assert_eq!(io.read_frames(&mut |_| panic!("nothing is waiting")), 0);
    }

    #[test]
    fn a_direct_burst_over_50_frames_keeps_50_and_counts_the_rest() {
        let (mut io, _) = source_io(vec![((1..=60).map(numbered).collect(), SourceState::Open)]);
        let before = metrics::MEDIA_INBOUND_DROPPED.load(Relaxed);
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(number(&f))), INBOUND_QUEUE);
        assert_eq!(got, (1..=50).collect::<Vec<u16>>(), "the first 50, in order");
        assert_eq!(io.stats.inbound_dropped.load(Relaxed), 10);
        // Other tests may drop frames at the same time (a global counter): at least these 10.
        assert!(metrics::MEDIA_INBOUND_DROPPED.load(Relaxed) >= before + 10);
        assert!(!io.closed.is_cancelled());
    }

    #[test]
    fn a_closed_source_ends_the_media_once() {
        let (mut io, reads) = source_io(vec![(vec![numbered(7)], SourceState::Closed)]);
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(number(&f))), 1, "the frame before the end is heard");
        assert_eq!(got, [7]);
        assert!(io.closed.is_cancelled());
        assert_ne!(io.stats.ended_ms.load(Relaxed), NEVER, "the end gap stops growing");
        assert_eq!(io.read_frames(&mut |_| panic!("a closed source gives nothing")), 0);
        assert_eq!(reads.load(Relaxed), 1, "a closed source is not read again");
    }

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
        let mut io = spawn("t".into(), srv, Duration::from_secs(5), cancel.clone(), MediaMode::Tasks, false);

        let f = queue(&mut io).recv().await.unwrap();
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
        assert!(count("vaani_send_spacing_ms_count ") >= 2.0, "the writer times its real send spacing, by the clock");
        cancel.cancel();
    }

    /// A server-side `MediaIo` with `dead_after`, and the connected client socket.
    async fn media_pair(dead_after: Duration) -> (MediaIo, TcpStream, CancellationToken) {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (srv, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        (spawn("t".into(), srv, dead_after, cancel.clone(), MediaMode::Tasks, false), client, cancel)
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
    async fn direct_media_leaves_the_dead_check_to_the_shard() {
        // With direct output the shard's tick runs `check_dead` every 20 ms, so the reader keeps no timer of its own (it
        // cost ~1% of the CPU in the Dec 26 profile). Nothing steps this call: a silent peer must not be closed by the
        // reader, and the shard's check closes it.
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (srv, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        let mut io = spawn("t".into(), srv, Duration::from_millis(60), cancel.clone(), MediaMode::Direct, false);
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(!io.closed.is_cancelled(), "the reader declared the media dead itself: it still runs its own dead-media timer");
        assert!(io.check_dead("t"), "the shard's check declares the silent peer dead");
        assert!(io.closed.is_cancelled());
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
        let io = spawn("t".into(), ours, Duration::from_secs(2), cancel.clone(), MediaMode::Tasks, false);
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
        let io = MediaIo::new(Input::Queue(rx), Output::Direct(Box::new(sink)), CancellationToken::new(), Arc::default(), Duration::ZERO);
        (io, sent)
    }

    /// Our media side (direct output, a small send buffer) and the peer (a small receive buffer), so a few frames fill both.
    async fn direct_pair_small_buffers(mode: MediaMode) -> (MediaIo, TcpStream, CancellationToken) {
        let lsock = tokio::net::TcpSocket::new_v4().unwrap();
        lsock.set_recv_buffer_size(4096).unwrap();
        lsock.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let lis = lsock.listen(8).unwrap();
        let csock = tokio::net::TcpSocket::new_v4().unwrap();
        csock.set_send_buffer_size(4096).unwrap();
        let ours = csock.connect(lis.local_addr().unwrap()).await.unwrap();
        let (peer, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        (spawn("t".into(), ours, Duration::ZERO, cancel.clone(), mode, false), peer, cancel)
    }

    #[tokio::test]
    async fn frames_on_a_real_socket_arrive_whole_and_in_order() {
        frames_to_a_slow_peer_arrive_whole_and_in_order(MediaMode::Direct).await;
    }

    #[tokio::test]
    async fn frames_on_a_real_socket_arrive_whole_and_in_order_in_receive_mode() {
        frames_to_a_slow_peer_arrive_whole_and_in_order(MediaMode::Receive).await;
    }

    async fn frames_to_a_slow_peer_arrive_whole_and_in_order(mode: MediaMode) {
        // A real connection to a slow peer (it reads in small bites, slower than we send): whatever the kernel does with
        // the writes, the peer reads only whole frames, in order, and the call lives. The partial-write cases themselves are
        // tested with a scripted socket below, since some kernels never split a 643-byte write.
        let (mut io, mut peer, cancel) = direct_pair_small_buffers(mode).await;
        let reader = tokio::spawn(async move {
            let mut wire = Vec::new();
            let mut bite = [0u8; 1000];
            tokio::time::sleep(Duration::from_millis(5)).await;
            loop {
                match tokio::time::timeout(Duration::from_millis(300), peer.read(&mut bite)).await {
                    Ok(Ok(n)) if n > 0 => wire.extend_from_slice(&bite[..n]),
                    _ => return wire,
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });
        for i in 0..200u16 {
            let mut f = [0u8; FRAME_SIZE];
            f[..2].copy_from_slice(&i.to_be_bytes());
            io.emit(Some(f));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let wire = reader.await.unwrap();
        assert!(!io.closed.is_cancelled(), "a slow but alive peer must not lose the call");
        assert_whole_frames_in_order(&wire);
        cancel.cancel();
    }

    /// The bytes parse into whole AudioSocket frames whose first two payload bytes (the frame's index) only go up.
    fn assert_whole_frames_in_order(wire: &[u8]) -> Vec<u16> {
        assert!(!wire.is_empty() && wire.len().is_multiple_of(643), "{} bytes is not whole frames", wire.len());
        let mut seen: Vec<u16> = Vec::new();
        for frame in wire.chunks_exact(643) {
            assert_eq!(&frame[..3], &[0x12, 0x02, 0x80], "a frame header where one should start");
            let i = u16::from_be_bytes([frame[3], frame[4]]);
            assert!(seen.last().is_none_or(|l| i > *l), "frame {i} after {seen:?}: out of order or torn");
            seen.push(i);
        }
        seen
    }

    /// What the scripted socket does with each write, in order; once the script runs out it takes every byte.
    enum Step {
        Take(usize),
        WouldBlock,
        Fail,
    }

    /// The sink's non-blocking socket, scripted: everything it accepts goes on `wire`.
    struct ScriptedSocket {
        wire: Arc<std::sync::Mutex<Vec<u8>>>,
        script: std::collections::VecDeque<Step>,
    }

    impl std::io::Write for ScriptedSocket {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = match self.script.pop_front() {
                Some(Step::Take(n)) => n.min(buf.len()),
                Some(Step::WouldBlock) => return Err(std::io::ErrorKind::WouldBlock.into()),
                Some(Step::Fail) => return Err(std::io::ErrorKind::BrokenPipe.into()),
                None => buf.len(),
            };
            self.wire.lock().unwrap().extend_from_slice(&buf[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The flush's writer on the same `wire`; `stall` never completes (a peer that stopped reading).
    struct FlushWire {
        wire: Arc<std::sync::Mutex<Vec<u8>>>,
        stall: bool,
    }

    impl tokio::io::AsyncWrite for FlushWire {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.stall {
                return std::task::Poll::Pending;
            }
            self.wire.lock().unwrap().extend_from_slice(buf);
            std::task::Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: std::pin::Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: std::pin::Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// A direct-output `MediaIo` whose AudioSocket sink writes to the scripted socket and flushes to `FlushWire`.
    fn scripted_io(script: Vec<Step>, stall: bool, narrow: bool) -> (MediaIo, Arc<std::sync::Mutex<Vec<u8>>>) {
        let wire = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (closed, stats) = (CancellationToken::new(), Arc::new(MediaStats::default()));
        let sink = SocketSink {
            call_id: "t".into(),
            socket: ScriptedSocket { wire: wire.clone(), script: script.into() },
            wr: Arc::new(tokio::sync::Mutex::new(FlushWire { wire: wire.clone(), stall })),
            flushing: Arc::new(AtomicBool::new(false)),
            closed: closed.clone(),
            stats: stats.clone(),
            scratch: [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE],
            down: narrow.then(Downsampler::new),
        };
        let (_tx, rx) = mpsc::channel(1);
        (MediaIo::new(Input::Queue(rx), Output::Direct(Box::new(sink)), closed, stats, Duration::ZERO), wire)
    }

    fn indexed(i: u16) -> Frame {
        let mut f = [0u8; FRAME_SIZE];
        f[..2].copy_from_slice(&i.to_be_bytes());
        f
    }

    #[tokio::test]
    async fn a_partial_write_is_finished_before_any_later_frame() {
        // Review Focus 4: frame 1 goes out only 100 bytes; its rest must follow at once and before anything else, frame 2
        // (sent while the rest is on its way) is dropped, and frame 3 goes out whole after it. The call lives.
        let (mut io, wire) = scripted_io(vec![Step::Take(643), Step::Take(100)], false, false);
        let partial_before = metrics::AUDIOSOCKET_PARTIAL_WRITES.load(Relaxed);
        assert!(io.emit(Some(indexed(0))));
        assert!(io.emit(Some(indexed(1))), "a partly written frame counts as sent: its rest is on its way");
        assert!(!io.emit(Some(indexed(2))), "nothing is written while the rest of a frame is on its way");
        let t = std::time::Instant::now();
        while wire.lock().unwrap().len() < 2 * 643 {
            assert!(t.elapsed() < Duration::from_secs(1), "the rest of frame 1 never went out");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::task::yield_now().await; // let the flush task clear its flag after its write
        let t = std::time::Instant::now();
        while !io.emit(Some(indexed(3))) {
            assert!(t.elapsed() < Duration::from_secs(1), "frames stayed held after the flush finished");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let seen = assert_whole_frames_in_order(&wire.lock().unwrap());
        assert_eq!(seen, [0, 1, 3]);
        assert_eq!(io.stats.partial_writes.load(Relaxed), 1);
        assert!(metrics::AUDIOSOCKET_PARTIAL_WRITES.load(Relaxed) > partial_before, "vaani_audiosocket_partial_writes_total");
        assert!(!io.closed.is_cancelled(), "a slow but alive peer must not lose the call");
    }

    #[tokio::test]
    async fn a_flush_that_stalls_closes_the_media_after_20_ms() {
        // The peer stopped reading mid-frame: the rest never goes out, so the framed stream can't be trusted any more.
        let (mut io, wire) = scripted_io(vec![Step::Take(100)], true, false);
        assert!(io.emit(Some(indexed(0))));
        let t = std::time::Instant::now();
        while !io.closed.is_cancelled() {
            assert!(t.elapsed() < Duration::from_millis(500), "a stalled flush must close the media");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let after = t.elapsed();
        assert!(after >= Duration::from_millis(15) && after <= Duration::from_millis(150), "closed {after:?} after the partial write");
        assert!(!io.emit(Some(indexed(1))), "nothing more is written");
        assert_eq!(wire.lock().unwrap().len(), 100, "only the first 100 bytes ever went out");
    }

    #[tokio::test]
    async fn a_full_socket_drops_the_frame_and_a_write_error_closes_the_media() {
        let (mut io, wire) = scripted_io(vec![Step::WouldBlock, Step::Fail], false, false);
        let dropped_before = metrics::MEDIA_QUEUE_DROPPED.load(Relaxed);
        assert!(!io.emit(Some(indexed(0))));
        assert!(!io.closed.is_cancelled(), "a full socket loses this 20 ms, not the call");
        assert!(metrics::MEDIA_QUEUE_DROPPED.load(Relaxed) > dropped_before);
        assert!(!io.emit(Some(indexed(1))));
        assert!(io.closed.is_cancelled(), "a write error closes the media");
        assert!(wire.lock().unwrap().is_empty());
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
    fn direct_output_times_the_real_spacing_of_its_sends() {
        let (mut io, _) = direct_io(SinkResult::Sent);
        let before = metrics::SEND_SPACING_MS.count();
        for _ in 0..3 {
            io.emit(None);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(metrics::SEND_SPACING_MS.count() - before >= 2, "vaani_send_spacing_ms: each send after the first");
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
        let mut io = MediaIo::new(Input::Queue(in_rx), Output::Queue(out_tx), CancellationToken::new(), Arc::default(), Duration::ZERO);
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
        let mut q =
            MediaIo::new(Input::Queue(in_rx), Output::Queue(out_tx), CancellationToken::new(), Arc::default(), Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(5));
        assert!(!q.check_dead("t"), "the queue's writer task checks it");
        let (mut d, _) = direct_io(SinkResult::Sent);
        assert!(!d.check_dead("t"), "dead_after 0: never");
        let (_in_tx, in_rx) = mpsc::channel(1);
        let sink = CountingSink { sent: Arc::default(), reply: SinkResult::Sent };
        let mut d = MediaIo::new(
            Input::Queue(in_rx),
            Output::Direct(Box::new(sink)),
            CancellationToken::new(),
            Arc::default(),
            Duration::from_millis(1),
        );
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
        let io = spawn("t".into(), srv, Duration::ZERO, CancellationToken::new(), MediaMode::Tasks, false);
        drop(c);
        tokio::time::timeout(Duration::from_secs(2), io.closed.cancelled()).await.unwrap();
    }

    // Receive mode (shard receive): the shard reads the call's socket on its tick; no reader or writer task.

    /// A Receive-mode call on a real loopback connection: the call, the far end (Asterisk's side), and a duplicate of our
    /// end to see what is waiting on it (`peek`) without taking it.
    async fn receive_pair() -> (MediaIo, TcpStream, std::net::TcpStream) {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let far = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (ours, _) = lis.accept().await.unwrap();
        let std = ours.into_std().unwrap();
        let peek = std.try_clone().unwrap();
        let io = spawn("t".into(), TcpStream::from_std(std).unwrap(), Duration::ZERO, CancellationToken::new(), MediaMode::Receive, false);
        (io, far, peek)
    }

    /// Polls until at least `n` bytes wait on our end.
    async fn waiting(peek: &std::net::TcpStream, n: usize) {
        let mut buf = vec![0u8; n + 1];
        let t = std::time::Instant::now();
        while !matches!(peek.peek(&mut buf), Ok(got) if got >= n) {
            assert!(t.elapsed() < Duration::from_secs(2), "{n} bytes never arrived");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Polls until our end sees the far end's close (a peek of 0 bytes).
    async fn eof_visible(peek: &std::net::TcpStream) {
        let mut buf = [0u8; 8];
        let t = std::time::Instant::now();
        while !matches!(peek.peek(&mut buf), Ok(0)) {
            assert!(t.elapsed() < Duration::from_secs(2), "the close never arrived");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn framed(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut b = vec![0u8; audiosocket::HEADER_SIZE + payload.len()];
        audiosocket::encode_into(&mut b, kind, payload).unwrap().to_vec()
    }

    #[tokio::test]
    async fn receive_mode_starts_no_task() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _far = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (ours, _) = lis.accept().await.unwrap();
        let before = tokio::runtime::Handle::current().metrics().num_alive_tasks();
        let io = spawn("t".into(), ours, Duration::ZERO, CancellationToken::new(), MediaMode::Receive, false);
        assert_eq!(tokio::runtime::Handle::current().metrics().num_alive_tasks(), before, "no reader or writer task");
        assert!(matches!(io.input, Input::Direct(_)) && matches!(io.output, Output::Direct(_)));
    }

    #[tokio::test]
    async fn a_frame_cut_across_two_reads_is_heard_once_whole() {
        let (mut io, mut far, peek) = receive_pair().await;
        let wire = framed(audiosocket::KIND_SLIN16, &indexed(9));
        far.write_all(&wire[..300]).await.unwrap();
        waiting(&peek, 300).await;
        assert_eq!(io.read_frames(&mut |_| panic!("half a frame is not a frame")), 0);
        far.write_all(&wire[300..]).await.unwrap();
        waiting(&peek, wire.len() - 300).await;
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(f)), 1);
        assert_eq!(got, [indexed(9)]);
        assert_eq!(io.stats.packets_in.load(Relaxed), 1);
        assert!(!io.closed.is_cancelled());
    }

    #[tokio::test]
    async fn a_read_that_fills_the_buffer_reads_again_in_the_same_tick() {
        // Review Focus 1: 12 frames (7,716 bytes) wait, more than the read buffer holds: one tick hears all 12.
        let (mut io, mut far, peek) = receive_pair().await;
        let wire: Vec<u8> = (0..12).flat_map(|i| framed(audiosocket::KIND_SLIN16, &indexed(i))).collect();
        assert!(wire.len() > READ_BUF);
        far.write_all(&wire).await.unwrap();
        waiting(&peek, wire.len()).await;
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(f)), 12);
        assert_eq!(got, (0..12).map(indexed).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn audio_then_hangup_in_one_read_hears_the_audio_then_closes() {
        // Review Focus 2.
        let (mut io, mut far, peek) = receive_pair().await;
        let mut wire = framed(audiosocket::KIND_SLIN16, &indexed(1));
        wire.extend(framed(audiosocket::KIND_SLIN16, &indexed(2)));
        wire.extend(framed(audiosocket::KIND_HANGUP, &[]));
        far.write_all(&wire).await.unwrap();
        waiting(&peek, wire.len()).await;
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(f)), 2);
        assert_eq!(got, [indexed(1), indexed(2)]);
        assert!(io.closed.is_cancelled(), "the hangup frame ends the media");
    }

    #[tokio::test]
    async fn eof_closes_and_a_wrong_size_frame_does_not() {
        let (mut io, mut far, peek) = receive_pair().await;
        let wire = framed(audiosocket::KIND_SLIN16, &[0u8; 100]);
        far.write_all(&wire).await.unwrap();
        waiting(&peek, wire.len()).await;
        assert_eq!(io.read_frames(&mut |_| panic!("a wrong-size frame is not heard")), 0);
        assert_eq!(io.stats.malformed.load(Relaxed), 1);
        assert!(!io.closed.is_cancelled(), "a bad frame doesn't end the call");
        drop(far);
        eof_visible(&peek).await;
        io.read_frames(&mut |_| ());
        assert!(io.closed.is_cancelled(), "the far end's close ends the media on the next read");
    }

    #[tokio::test]
    async fn a_frame_larger_than_the_read_buffer_is_skipped_and_the_next_one_heard() {
        // A control frame may be up to 64 KB; the read buffer is 4 KB: its bytes are skipped, the call carries on.
        let (mut io, mut far, peek) = receive_pair().await;
        let mut wire = framed(0x01, &[7u8; 5000]);
        wire.extend(framed(audiosocket::KIND_SLIN16, &indexed(3)));
        far.write_all(&wire).await.unwrap();
        waiting(&peek, wire.len()).await;
        let mut got = Vec::new();
        assert_eq!(io.read_frames(&mut |f| got.push(f)), 1);
        assert_eq!(got, [indexed(3)]);
        assert!(!io.closed.is_cancelled());
    }

    /// The sink's socket, taking only `first` bytes of the first write (as a full kernel buffer would) and all of the rest.
    struct PartialFirst {
        socket: Shared,
        first: Option<usize>,
    }

    impl std::io::Write for PartialFirst {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = self.first.take().map_or(buf.len(), |n| n.min(buf.len()));
            self.socket.write(&buf[..n])
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_flush_finishes_a_partial_frame_with_a_deregistered_socket() {
        // Receive mode: the socket is out of tokio's epoll. A frame half written on the tick is finished by the flush through
        // a duplicate registered only for it; the far end reads whole frames, in order, and the call lives.
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut far = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (ours, _) = lis.accept().await.unwrap();
        let std = Arc::new(ours.into_std().unwrap());
        let (closed, stats) = (CancellationToken::new(), Arc::new(MediaStats::default()));
        let sink = SocketSink {
            call_id: "t".into(),
            socket: PartialFirst { socket: Shared(std.clone()), first: Some(100) },
            wr: RegisterToFlush(std.clone()),
            flushing: Arc::new(AtomicBool::new(false)),
            closed: closed.clone(),
            stats: stats.clone(),
            scratch: [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE],
            down: None,
        };
        let mut io = MediaIo::new(Input::Queue(mpsc::channel(1).1), Output::Direct(Box::new(sink)), closed, stats, Duration::ZERO);
        io.emit(Some(indexed(0)));
        let mut wire = vec![0u8; 643];
        tokio::time::timeout(Duration::from_secs(1), far.read_exact(&mut wire)).await.unwrap().unwrap();
        for i in 1..=3 {
            tokio::time::sleep(Duration::from_millis(5)).await; // frames sent while the flush runs are dropped
            io.emit(Some(indexed(i)));
        }
        let mut rest = [0u8; 4096];
        while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(100), far.read(&mut rest)).await {
            if n == 0 {
                break;
            }
            wire.extend_from_slice(&rest[..n]);
        }
        assert_eq!(io.stats.partial_writes.load(Relaxed), 1);
        assert!(!io.closed.is_cancelled(), "the flush went out: the call lives");
        let seen = assert_whole_frames_in_order(&wire);
        assert_eq!(seen.first(), Some(&0), "the half-written frame arrived whole first");
    }

    /// 20 ms frames of a 1 kHz tone at `rate` (8000 or 16000), amplitude 8000, continuous across frames.
    fn tone_frames(rate: usize, n: usize) -> Vec<Vec<u8>> {
        let per = rate / 50;
        (0..n)
            .map(|k| {
                (0..per)
                    .flat_map(|i| {
                        let t = (k * per + i) as f64 / rate as f64;
                        ((8000.0 * (2.0 * std::f64::consts::PI * 1000.0 * t).sin()) as i16).to_le_bytes()
                    })
                    .collect()
            })
            .collect()
    }

    #[tokio::test]
    async fn a_narrow_call_hears_8khz_frames_as_16khz_and_sends_8khz() {
        for mode in [MediaMode::Tasks, MediaMode::Direct, MediaMode::Receive] {
            let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut far = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
            let (ours, _) = lis.accept().await.unwrap();
            let mut io = spawn("t".into(), ours, Duration::ZERO, CancellationToken::new(), mode, true);
            let mut wire = Vec::new();
            for f in tone_frames(8000, 10) {
                wire.extend(framed(audiosocket::KIND_SLIN, &f));
            }
            far.write_all(&wire).await.unwrap();
            let mut heard = Vec::new();
            let t = std::time::Instant::now();
            while heard.len() < 10 {
                assert!(t.elapsed() < Duration::from_secs(2), "{mode:?}: heard {} of 10 frames", heard.len());
                io.read_frames(&mut |f| heard.push(f));
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let level = heard[3..].iter().map(|f| crate::rms(f)).sum::<f64>() / 7.0;
            let db = 20.0 * (level / (8000.0 / 2f64.sqrt())).log10();
            assert!(db.abs() < 1.0, "{mode:?}: heard at {db} dB from the 8 kHz tone");

            let tone: Vec<Frame> = tone_frames(16000, 5).into_iter().map(|f| f.try_into().unwrap()).collect();
            for f in &tone {
                assert!(io.emit(Some(*f)), "{mode:?}: frame not sent");
            }
            let mut voiced = 0;
            for _ in 0..50 {
                let mut buf = [0u8; 323];
                far.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf[..3], &[0x10, 0x01, 0x40], "{mode:?}: an 8 kHz slin frame");
                if crate::rms(&buf[3..]) > 1000.0 {
                    voiced += 1;
                }
                if voiced == 5 {
                    break;
                }
            }
            assert_eq!(voiced, 5, "{mode:?}: the agent's 5 frames went out at 8 kHz");
        }
    }

    #[tokio::test]
    async fn narrow_frames_count_as_caller_audio() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (srv, _) = lis.accept().await.unwrap();
        let cancel = CancellationToken::new();
        let io = spawn("t".into(), srv, Duration::from_millis(100), cancel.clone(), MediaMode::Tasks, true);
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
        let t = std::time::Instant::now();
        while t.elapsed() < Duration::from_millis(500) {
            audiosocket::write_frame(&mut client, &mut scratch, audiosocket::KIND_SLIN, &[1u8; 320]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!io.closed.is_cancelled(), "a peer sending 8 kHz audio is alive");
        assert!(io.stats.packets_in.load(Relaxed) >= 15, "{}", io.stats.packets_in.load(Relaxed));
        cancel.cancel();
    }

    #[tokio::test]
    async fn a_narrow_call_still_hears_640_byte_frames() {
        // An Asterisk that ignored `format: "slin"` and sends 16 kHz: heard unchanged, not dropped.
        let (mut io, mut far, peek) = receive_pair_narrow().await;
        far.write_all(&framed(audiosocket::KIND_SLIN16, &indexed(9))).await.unwrap();
        waiting(&peek, 643).await;
        let mut got = vec![];
        io.read_frames(&mut |f| got.push(f));
        assert_eq!(got, vec![indexed(9)]);
        assert_eq!(io.stats.malformed.load(Relaxed), 0);
    }

    async fn receive_pair_narrow() -> (MediaIo, TcpStream, std::net::TcpStream) {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let far = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        let (ours, _) = lis.accept().await.unwrap();
        let std = ours.into_std().unwrap();
        let peek = std.try_clone().unwrap();
        let io = spawn("t".into(), TcpStream::from_std(std).unwrap(), Duration::ZERO, CancellationToken::new(), MediaMode::Receive, true);
        (io, far, peek)
    }

    #[tokio::test]
    async fn a_partial_write_of_a_narrow_frame_flushes_the_rest_of_323_bytes() {
        let (mut io, wire) = scripted_io(vec![Step::Take(323), Step::Take(100)], false, true);
        assert!(io.emit(Some(SILENCE)));
        assert!(io.emit(Some(SILENCE)));
        let t = std::time::Instant::now();
        while wire.lock().unwrap().len() < 2 * 323 {
            assert!(t.elapsed() < Duration::from_secs(1), "the rest of the narrow frame never went out");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let w = wire.lock().unwrap().clone();
        assert_eq!(w.len(), 2 * 323, "the rest is 223 bytes, not a 643-byte frame's");
        assert_eq!(audiosocket::parse(&w, true), Some((audiosocket::Inbound::Audio8([0u8; 320]), 323)));
        assert_eq!(audiosocket::parse(&w[323..], true), Some((audiosocket::Inbound::Audio8([0u8; 320]), 323)));
        assert!(!io.closed.is_cancelled());
    }
}
