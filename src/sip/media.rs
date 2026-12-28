//! A SIP call's RTP media: G.711 over our own UDP socket (the port from the pool, bound before the INVITE names it),
//! turned into the same `MediaIo` the agent reads over AudioSocket. Two tasks per call: a reader and a 20 ms writer.
//! RTP bytes are read only in `Depacketizer::push` and written only in `Packetizer::packet` (where SRTP would go).

use super::arrival::Arrival;
use super::g711::{self, Downsampler, Upsampler};
use crate::media::call::{
    FrameSink, FrameSource, INBOUND_QUEUE, Input, MediaIo, MediaMode, MediaStats, Output, SinkResult, SourceState, new_ticker,
};
use crate::media::{FRAME_INTERVAL, Frame, SILENCE};
use crate::metrics;
use std::net::SocketAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{self, Duration};
use tokio_util::sync::CancellationToken;

/// Agent audio waiting for the writer (as `media::call`'s).
const QUEUE: usize = 5;
/// One 20 ms G.711 packet: 12-byte header + 160 samples.
pub const PACKET: usize = 172;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    Pcmu,
    Pcma,
}

impl Codec {
    pub fn payload_type(self) -> u8 {
        match self {
            Codec::Pcmu => 0,
            Codec::Pcma => 8,
        }
    }
    fn decode(self, b: u8) -> i16 {
        match self {
            Codec::Pcmu => g711::ulaw_decode(b),
            Codec::Pcma => g711::alaw_decode(b),
        }
    }
    fn encode(self, s: i16) -> u8 {
        match self {
            Codec::Pcmu => g711::ulaw_encode(s),
            Codec::Pcma => g711::alaw_encode(s),
        }
    }
}

/// The payload of an RTP packet (version 2; CSRCs, an extension and padding skipped), with its PT and sequence number.
fn parse(rtp: &[u8]) -> Option<(u8, u16, &[u8])> {
    if rtp.len() < 12 || rtp[0] >> 6 != 2 {
        return None;
    }
    let mut start = 12 + 4 * usize::from(rtp[0] & 0x0f);
    if rtp[0] & 0x10 != 0 {
        let words = usize::from(u16::from_be_bytes([*rtp.get(start + 2)?, *rtp.get(start + 3)?]));
        start += 4 + 4 * words;
    }
    let mut end = rtp.len();
    if rtp[0] & 0x20 != 0 {
        let pad = usize::from(rtp[end - 1]);
        if pad == 0 || pad > end {
            return None;
        }
        end -= pad;
    }
    (start <= end).then(|| (rtp[1] & 0x7f, u16::from_be_bytes([rtp[2], rtp[3]]), &rtp[start..end]))
}

/// RTP in → 20 ms slin16 frames, whatever the packets' size.
pub struct Depacketizer {
    codec: Codec,
    carry: [i16; 160],
    carried: usize,
    up: Upsampler,
    last_seq: Option<u16>,
    /// The negotiated telephone-event payload type (SIP_DTMF): its packets are keys, not a wrong payload type.
    events: Option<u8>,
}

impl Depacketizer {
    pub fn new(codec: Codec) -> Self {
        Self { codec, carry: [0; 160], carried: 0, up: Upsampler::new(), last_seq: None, events: None }
    }

    /// Decodes one RTP packet; `out` gets each whole frame. Malformed packets and other payload types are counted and dropped.
    pub fn push(&mut self, rtp: &[u8], stats: &MediaStats, out: &mut impl FnMut(Frame)) {
        let Some((pt, seq, payload)) = parse(rtp) else {
            stats.malformed.fetch_add(1, Relaxed);
            metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].fetch_add(1, Relaxed);
            return;
        };
        // Every RTP payload type shares the sequence (telephone-event, comfort noise); RTCP on the port (RFC 5761) doesn't.
        // A repeated number (an event's end packet is sent three times) is no gap.
        if !(64..=95).contains(&pt) {
            if self.last_seq.is_some_and(|last| seq != last.wrapping_add(1) && seq != last) {
                stats.rtp_gaps.fetch_add(1, Relaxed);
            }
            self.last_seq = Some(seq);
        }
        if Some(pt) == self.events {
            return; // a key (RtpIn logs it): not audio, and not a wrong payload type either
        }
        if pt != self.codec.payload_type() {
            stats.rtp_dropped_pt.fetch_add(1, Relaxed);
            metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].fetch_add(1, Relaxed);
            return;
        }
        stats.packets_in.fetch_add(1, Relaxed);
        metrics::RTP_PACKETS_IN.fetch_add(1, Relaxed);
        for &b in payload {
            self.carry[self.carried] = self.codec.decode(b);
            self.carried += 1;
            if self.carried == 160 {
                self.carried = 0;
                let mut wide = [0i16; 320];
                self.up.process(&self.carry, &mut wide);
                let mut frame = SILENCE;
                for (bytes, s) in frame.chunks_exact_mut(2).zip(wide) {
                    bytes.copy_from_slice(&s.to_le_bytes());
                }
                out(frame);
            }
        }
    }
}

/// 20 ms slin16 frames → RTP packets.
pub struct Packetizer {
    codec: Codec,
    ssrc: u32,
    seq: u16,
    ts: u32,
    down: Downsampler,
}

impl Packetizer {
    pub fn new(codec: Codec, ssrc: u32) -> Self {
        Self { codec, ssrc, seq: rand::random(), ts: rand::random(), down: Downsampler::new() }
    }

    /// Writes one 20 ms packet for `frame` into `buf`; returns its length.
    pub fn packet(&mut self, frame: &Frame, buf: &mut [u8; PACKET]) -> usize {
        buf[0] = 0x80;
        buf[1] = self.codec.payload_type();
        buf[2..4].copy_from_slice(&self.seq.to_be_bytes());
        buf[4..8].copy_from_slice(&self.ts.to_be_bytes());
        buf[8..12].copy_from_slice(&self.ssrc.to_be_bytes());
        let mut wide = [0i16; 320];
        for (s, b) in wide.iter_mut().zip(frame.chunks_exact(2)) {
            *s = i16::from_le_bytes([b[0], b[1]]);
        }
        let mut narrow = [0i16; 160];
        self.down.process(&wide, &mut narrow);
        for (o, s) in buf[12..].iter_mut().zip(narrow) {
            *o = self.codec.encode(s);
        }
        self.seq = self.seq.wrapping_add(1);
        self.ts = self.ts.wrapping_add(160);
        PACKET
    }
}

/// Starts the call's two media tasks on `socket`. RTP goes to `remote` (the SDP's) until the first audio packet of the
/// call's codec arrives, then to that packet's source (symmetric RTP); from then on only that source is heard, other
/// sources are dropped (`vaani_rtp_dropped_total{why="source"}`). No packets is no reason to end the media: a peer with
/// silence suppression sends none while the caller is quiet. Whether the peer is still there is asked over SIP
/// (`call::keepalive`), from the last frame `stats` saw.
///
/// - `Tasks`: a reader task and a 20 ms writer task.
/// - `Direct`: no writer task; the agent's audio goes out through an `RtpSink` on whoever steps the call (a media shard).
/// - `Receive` (Linux): no task at all. The socket leaves tokio's epoll (`into_std`); the shard reads it (`RtpSource`, one
///   `recvmmsg` per tick) and sends on it (`RtpSink`). Elsewhere it runs as `Direct`.
///
/// Per-call RTP options: `measure` (RTP_MEASURE) times each packet's arrival (`sip::arrival`), with the kernel's receive
/// times in shard receive; `dtmf_pt` (SIP_DTMF) is the negotiated telephone-event payload type, whose packets are the
/// caller's key presses (RFC 4733), logged as `dtmf.key`.
#[derive(Clone, Copy, Debug, Default)]
pub struct RtpOpts {
    pub measure: bool,
    pub dtmf_pt: Option<u8>,
}

/// `opts`: see `RtpOpts`.
pub fn spawn(
    call_id: String,
    socket: UdpSocket,
    remote: SocketAddr,
    codec: Codec,
    cancel: CancellationToken,
    mode: MediaMode,
    opts: RtpOpts,
) -> MediaIo {
    let remote = Arc::new(Mutex::new(remote));
    let closed = CancellationToken::new();
    let stats = Arc::new(MediaStats::default());

    #[cfg(target_os = "linux")]
    if mode == MediaMode::Receive {
        let socket = match socket.into_std() {
            Ok(s) => {
                if opts.measure
                    && let Err(e) = stamp_arrivals(&s)
                {
                    tracing::debug!(call_id = %call_id, event = "rtp.no_kernel_times", error = %e,
                        "no kernel receive times: RTP jitter reads up to a tick high");
                }
                Arc::new(s) // still non-blocking
            }
            Err(e) => {
                tracing::error!(call_id = %call_id, event = "media.socket_failed", error = %e,
                    "could not take the RTP socket out of tokio for the shard to read; ending call media");
                closed.cancel();
                return MediaIo::new(Input::Queue(mpsc::channel(1).1), Output::Queue(mpsc::channel(1).0), closed, stats, Duration::ZERO);
            }
        };
        let source = RtpSource::new(socket.clone(), RtpIn::new(call_id, remote.clone(), codec, stats.clone(), opts));
        let sink = RtpSink { socket, remote, packetizer: Packetizer::new(codec, rand::random()), buf: [0u8; PACKET] };
        return MediaIo::new(Input::Direct(Box::new(source)), Output::Direct(Box::new(sink)), closed, stats, Duration::ZERO);
    }

    let (in_tx, in_rx) = mpsc::channel::<Frame>(INBOUND_QUEUE);
    let (socket, sender) = if mode != MediaMode::Tasks {
        match with_sender(socket) {
            Ok((socket, sender)) => (socket, Some(sender)),
            Err(e) => {
                tracing::error!(call_id = %call_id, event = "media.socket_failed", error = %e,
                    "could not clone the RTP socket for direct output; ending call media");
                closed.cancel();
                return MediaIo::new(Input::Queue(in_rx), Output::Queue(mpsc::channel(1).0), closed, stats, Duration::ZERO);
            }
        }
    } else {
        (socket, None)
    };
    let socket = Arc::new(socket);

    let rx = RtpIn::new(call_id, remote.clone(), codec, stats.clone(), opts);
    tokio::spawn(read_loop(socket.clone(), rx, in_tx, cancel.clone(), closed.clone()));

    if let Some(socket) = sender {
        let sink = RtpSink { socket: Arc::new(socket), remote, packetizer: Packetizer::new(codec, rand::random()), buf: [0u8; PACKET] };
        return MediaIo::new(Input::Queue(in_rx), Output::Direct(Box::new(sink)), closed, stats, Duration::ZERO);
    }

    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(QUEUE);
    let (closed_w, stats_w) = (closed.clone(), stats.clone());
    tokio::spawn(async move {
        let mut tick = new_ticker();
        let mut pk = Packetizer::new(codec, rand::random());
        let mut buf = [0u8; PACKET];
        let mut last_tick: Option<time::Instant> = None;
        let mut last_send: Option<std::time::Instant> = None;
        loop {
            let at = tokio::select! {
                _ = cancel.cancelled() => break,
                _ = closed_w.cancelled() => break,
                at = tick.tick() => at,
            };
            if let Some(prev) = last_tick {
                metrics::PACER_DRIFT_MS.observe((at - prev).abs_diff(FRAME_INTERVAL).as_secs_f64() * 1000.0);
            }
            last_tick = Some(at);
            // The real spacing of this call's sends, by the clock (the tick's `at` is its schedule, not when it fired).
            let now = std::time::Instant::now();
            if let Some(prev) = last_send.replace(now) {
                metrics::SEND_SPACING_MS.observe((now - prev).as_secs_f64() * 1000.0);
            }
            let (frame, filler) = match out_rx.try_recv() {
                Ok(f) => (f, false),
                Err(_) => (SILENCE, true),
            };
            let n = pk.packet(&frame, &mut buf);
            let to = *remote.lock().unwrap_or_else(|e| e.into_inner());
            // A lost datagram is a lost 20 ms, not the end of the call (UDP reports the peer's ICMP errors here too).
            if socket.send_to(&buf[..n], to).await.is_ok() {
                stats_w.packets_out.fetch_add(1, Relaxed);
                if filler {
                    stats_w.silence_out.fetch_add(1, Relaxed);
                }
            }
        }
    });

    MediaIo::new(Input::Queue(in_rx), Output::Queue(out_tx), closed, stats, Duration::ZERO)
}

/// The socket for the reader, and a clone of it for sending from a shard's tick. The clone is a plain non-blocking socket:
/// tokio's `try_send_to` reports `WouldBlock` until its reactor has seen the socket writable, which drops a new call's
/// first frames (and frames after any full buffer until the reactor next turns); the kernel's own answer doesn't.
fn with_sender(socket: UdpSocket) -> std::io::Result<(UdpSocket, std::net::UdpSocket)> {
    let std = socket.into_std()?; // still non-blocking, and the clone shares that
    let sender = std.try_clone()?;
    Ok((UdpSocket::from_std(std)?, sender))
}

/// Sends the agent's audio straight from the stepping tick: one datagram per frame, to the address the reader latched
/// (the SDP's until then), never waiting.
struct RtpSink {
    socket: Arc<std::net::UdpSocket>,
    remote: Arc<Mutex<SocketAddr>>,
    packetizer: Packetizer,
    buf: [u8; PACKET],
}

impl FrameSink for RtpSink {
    fn send(&mut self, frame: &Frame) -> SinkResult {
        let n = self.packetizer.packet(frame, &mut self.buf);
        let to = *self.remote.lock().unwrap_or_else(|e| e.into_inner());
        match self.socket.send_to(&self.buf[..n], to) {
            Ok(_) => SinkResult::Sent,
            // The socket's buffer is full: this 20 ms is lost, the call carries on.
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => SinkResult::Dropped,
            // A lost datagram is a lost 20 ms, not the end of the call (UDP reports the peer's ICMP errors here too), as the
            // writer task treats it.
            Err(_) => {
                metrics::RTP_SEND_ERRORS.fetch_add(1, Relaxed);
                SinkResult::Sent
            }
        }
    }
}

/// Consecutive socket receive errors (no good datagram between them) before the media gives up.
const RECV_ERRORS_MAX: u32 = 50;
const RECV_BACKOFF_MAX: Duration = Duration::from_millis(100);

/// The reader's wait after a receive error: 1 ms, doubling to 100 ms, so an error the socket keeps returning can
/// never spin a worker; past `RECV_ERRORS_MAX` in a row (about 4 s of nothing but errors), `None`: give up.
#[derive(Default)]
struct ErrorBackoff {
    consecutive: u32,
}

impl ErrorBackoff {
    fn on_error(&mut self) -> Option<Duration> {
        if self.consecutive >= RECV_ERRORS_MAX {
            return None;
        }
        self.consecutive += 1;
        Some(Duration::from_millis(1 << (self.consecutive - 1).min(7)).min(RECV_BACKOFF_MAX))
    }

    fn on_ok(&mut self) {
        self.consecutive = 0;
    }
}

/// What a call does with each datagram it receives, the reader task and the shard's source alike: the latch (the first
/// audio packet of the call's codec moves `remote` to its source), packets from anywhere else after it dropped and counted,
/// then `Depacketizer::push`; each frame is stamped in `stats` and handed on.
struct RtpIn {
    call_id: String,
    remote: Arc<Mutex<SocketAddr>>,
    codec: Codec,
    latched: Option<SocketAddr>,
    dp: Depacketizer,
    /// `None` with RTP_MEASURE off: no per-packet measuring.
    arrival: Option<Arrival>,
    /// SIP_DTMF: the telephone-event payload type, and the RTP timestamp of the last key logged (an event's packets all
    /// carry its start's timestamp: a new one is a new key).
    dtmf_pt: Option<u8>,
    last_key_ts: Option<u32>,
    stats: Arc<MediaStats>,
}

impl RtpIn {
    fn new(call_id: String, remote: Arc<Mutex<SocketAddr>>, codec: Codec, stats: Arc<MediaStats>, opts: RtpOpts) -> Self {
        let arrival = opts.measure.then(Arrival::default);
        let mut dp = Depacketizer::new(codec);
        dp.events = opts.dtmf_pt;
        Self { call_id, remote, codec, latched: None, dp, arrival, dtmf_pt: opts.dtmf_pt, last_key_ts: None, stats }
    }

    /// An RFC 4733 telephone-event packet: logs its key on the event's first packet (a timestamp not seen before); its
    /// repeats and its end packets carry the same timestamp and are skipped, so a key is logged once, even if the end
    /// packets are lost.
    fn key(&mut self, pkt: &[u8], payload: &[u8]) {
        let ts = u32::from_be_bytes([pkt[4], pkt[5], pkt[6], pkt[7]]);
        if payload.len() < 4 || self.last_key_ts == Some(ts) {
            return;
        }
        self.last_key_ts = Some(ts);
        let digit = match payload[0] {
            c @ 0..=9 => char::from(b'0' + c),
            10 => '*',
            11 => '#',
            c @ 12..=15 => char::from(b'A' + c - 12),
            _ => return, // flash and the rest: not a key
        };
        metrics::KEYPRESSES[metrics::KEY_SOURCE_RTP].fetch_add(1, Relaxed);
        tracing::info!(call_id = %self.call_id, event = "dtmf.key", digit = %digit, source = "rtp", "the caller pressed a key");
    }

    fn measures(&self) -> bool {
        self.arrival.is_some()
    }

    /// One datagram, which arrived `at` (from any epoch fixed for the call: only differences count).
    fn datagram(&mut self, pkt: &[u8], from: SocketAddr, at: Duration, out: &mut dyn FnMut(Frame)) {
        match self.latched {
            // After the latch, only the peer's packets are the call's: anything else is neither heard nor counted as the
            // peer's audio (the keep-alive's clock).
            Some(src) if src != from => {
                self.stats.rtp_dropped_source.fetch_add(1, Relaxed);
                metrics::RTP_DROPPED[metrics::RTP_DROPPED_SOURCE].fetch_add(1, Relaxed);
                return;
            }
            Some(_) => {}
            // Latch on the call's own audio only: an RTCP report or a telephone-event from elsewhere must not move our RTP.
            None if parse(pkt).is_some_and(|(pt, _, _)| pt == self.codec.payload_type()) => {
                self.latched = Some(from);
                let mut r = self.remote.lock().unwrap_or_else(|e| e.into_inner());
                if *r != from {
                    tracing::info!(call_id = %self.call_id, event = "rtp.latched", sdp = %*r, source = %from, "sending RTP to where it comes from");
                    *r = from;
                }
            }
            None => {}
        }
        if let Some(ev) = self.dtmf_pt
            && let Some((pt, _, payload)) = parse(pkt)
            && pt == ev
        {
            self.key(pkt, payload);
        }
        let stats = &self.stats;
        if let Some(arrival) = &mut self.arrival
            && let Some((pt, _, payload)) = parse(pkt)
        {
            arrival.packet(pkt, pt == self.codec.payload_type(), payload.len(), at, stats);
        }
        self.dp.push(pkt, stats, &mut |f| {
            stats.caller_frame();
            out(f);
        });
    }
}

async fn read_loop(socket: Arc<UdpSocket>, mut rx: RtpIn, tx: mpsc::Sender<Frame>, cancel: CancellationToken, closed: CancellationToken) {
    let mut buf = [0u8; 2048];
    let mut errors = ErrorBackoff::default();
    let origin = std::time::Instant::now();
    loop {
        let (n, from) = tokio::select! {
            _ = cancel.cancelled() => break,
            _ = closed.cancelled() => break,
            r = socket.recv_from(&mut buf) => match r {
                Ok(r) => {
                    errors.on_ok();
                    r
                }
                // ICMP port unreachable from an earlier send, on Linux: not ours to end the call over. But an error the
                // socket keeps returning must not spin: back off, and past the limit end the media.
                Err(e) => match errors.on_error() {
                    Some(wait) => {
                        tracing::debug!(call_id = %rx.call_id, error = %e, "rtp receive error");
                        time::sleep(wait).await;
                        continue;
                    }
                    None => {
                        tracing::warn!(call_id = %rx.call_id, event = "media.socket_failed", error = %e, errors = RECV_ERRORS_MAX,
                            "the RTP socket returns nothing but errors; ending call media");
                        break;
                    }
                },
            },
        };
        let stats = rx.stats.clone();
        let at = if rx.measures() { origin.elapsed() } else { Duration::ZERO };
        rx.datagram(&buf[..n], from, at, &mut |f| {
            if tx.try_send(f).is_err() {
                metrics::MEDIA_INBOUND_DROPPED.fetch_add(1, Relaxed);
                stats.inbound_dropped.fetch_add(1, Relaxed); // consumer behind: drop, never block the reader
            }
        });
    }
    rx.stats.media_ended();
    closed.cancel();
}

/// Datagrams a shard's source can take at once: enough for G.711 at 20–40 ms (172–332 bytes) with room for an extension.
const SLOTS: usize = 4;
const SLOT: usize = 512;

/// One received datagram: its length in its slot, its source, whether it was longer than the slot (cut short), and when the
/// kernel received it (since the Unix epoch), if it said.
#[derive(Clone, Copy, Debug)]
struct Datagram {
    len: usize,
    from: SocketAddr,
    truncated: bool,
    at: Option<Duration>,
}

impl Default for Datagram {
    fn default() -> Self {
        Self { len: 0, from: SocketAddr::from(([0, 0, 0, 0], 0)), truncated: false, at: None }
    }
}

/// Takes the datagrams waiting on a socket without blocking, up to `SLOTS` at once: `Ok(0)` never, `WouldBlock` when none.
trait Datagrams: Send {
    fn recv(&mut self, bufs: &mut [[u8; SLOT]; SLOTS], got: &mut [Datagram; SLOTS]) -> std::io::Result<usize>;
}

/// The call's own socket, out of tokio's epoll: one `recvmmsg(MSG_DONTWAIT)` takes what is waiting.
#[cfg(target_os = "linux")]
impl Datagrams for Arc<std::net::UdpSocket> {
    fn recv(&mut self, bufs: &mut [[u8; SLOT]; SLOTS], got: &mut [Datagram; SLOTS]) -> std::io::Result<usize> {
        use std::os::fd::AsRawFd;
        // SAFETY: plain C structs, all-zero is a valid value for each.
        let mut addrs: [libc::sockaddr_storage; SLOTS] = unsafe { std::mem::zeroed() };
        let mut iovs: [libc::iovec; SLOTS] = unsafe { std::mem::zeroed() };
        let mut msgs: [libc::mmsghdr; SLOTS] = unsafe { std::mem::zeroed() };
        // Room for one SCM_TIMESTAMPNS (CMSG_SPACE(16) = 32 bytes on 64-bit Linux), aligned for cmsghdr.
        let mut ctrl = [[0u64; 8]; SLOTS];
        for i in 0..SLOTS {
            iovs[i] = libc::iovec { iov_base: bufs[i].as_mut_ptr().cast(), iov_len: SLOT };
            let h = &mut msgs[i].msg_hdr;
            h.msg_name = (&raw mut addrs[i]).cast();
            h.msg_namelen = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
            h.msg_iov = &raw mut iovs[i];
            h.msg_iovlen = 1;
            h.msg_control = ctrl[i].as_mut_ptr().cast();
            h.msg_controllen = std::mem::size_of_val(&ctrl[i]) as _;
        }
        // SAFETY: every pointer in `msgs` points into the arrays above, which outlive the call.
        let n =
            unsafe { libc::recvmmsg(self.as_raw_fd(), msgs.as_mut_ptr(), SLOTS as libc::c_uint, libc::MSG_DONTWAIT, std::ptr::null_mut()) };
        if n < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let n = n as usize;
        for i in 0..n {
            got[i] = Datagram {
                len: msgs[i].msg_len as usize,
                from: socket_addr(&addrs[i]).unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0))),
                truncated: msgs[i].msg_hdr.msg_flags & libc::MSG_TRUNC != 0,
                at: kernel_time(&msgs[i].msg_hdr),
            };
        }
        Ok(n)
    }
}

/// When the kernel received a datagram (`SO_TIMESTAMPNS`, the realtime clock), from its control messages.
#[cfg(target_os = "linux")]
fn kernel_time(h: &libc::msghdr) -> Option<Duration> {
    // SAFETY: `h` was filled by recvmmsg: its control buffer holds `msg_controllen` bytes of well-formed cmsgs.
    unsafe {
        let mut c = libc::CMSG_FIRSTHDR(h);
        while !c.is_null() {
            if (*c).cmsg_level == libc::SOL_SOCKET && (*c).cmsg_type == libc::SCM_TIMESTAMPNS {
                let t = std::ptr::read_unaligned(libc::CMSG_DATA(c).cast::<libc::timespec>());
                return Some(Duration::new(t.tv_sec as u64, t.tv_nsec as u32));
            }
            c = libc::CMSG_NXTHDR(h, c);
        }
    }
    None
}

/// Asks the kernel to stamp each datagram with when it was received (read by `kernel_time`).
#[cfg(target_os = "linux")]
fn stamp_arrivals(socket: &std::net::UdpSocket) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let on: libc::c_int = 1;
    // SAFETY: a valid fd and a c_int option value of the size given.
    let r = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMPNS,
            (&raw const on).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if r == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

/// A received source address (IPv4 or IPv6).
#[cfg(target_os = "linux")]
fn socket_addr(a: &libc::sockaddr_storage) -> Option<SocketAddr> {
    match i32::from(a.ss_family) {
        libc::AF_INET => {
            // SAFETY: the family says it is a sockaddr_in, which fits in a sockaddr_storage.
            let v4 = unsafe { &*(a as *const libc::sockaddr_storage).cast::<libc::sockaddr_in>() };
            Some(SocketAddr::from((u32::from_be(v4.sin_addr.s_addr).to_be_bytes(), u16::from_be(v4.sin_port))))
        }
        libc::AF_INET6 => {
            // SAFETY: as above, for sockaddr_in6.
            let v6 = unsafe { &*(a as *const libc::sockaddr_storage).cast::<libc::sockaddr_in6>() };
            Some(SocketAddr::from((v6.sin6_addr.s6_addr, u16::from_be(v6.sin6_port))))
        }
        _ => None,
    }
}

/// Reads the caller's RTP straight from the call's socket on the shard's tick, never waiting: what the reader task does per
/// datagram (`RtpIn`), without the task. A datagram longer than its slot is dropped and counted as malformed. A receive
/// error ends this tick's read (the next tick is the pause); `RECV_ERRORS_MAX` + 1 in a row, with no good datagram between,
/// end the media.
struct RtpSource<D> {
    socket: D,
    rx: RtpIn,
    errors: ErrorBackoff,
    bufs: [[u8; SLOT]; SLOTS],
    got: [Datagram; SLOTS],
}

impl<D: Datagrams> RtpSource<D> {
    fn new(socket: D, rx: RtpIn) -> Self {
        Self { socket, rx, errors: ErrorBackoff::default(), bufs: [[0u8; SLOT]; SLOTS], got: [Datagram::default(); SLOTS] }
    }
}

impl<D: Datagrams> FrameSource for RtpSource<D> {
    fn read(&mut self, out: &mut dyn FnMut(Frame)) -> SourceState {
        loop {
            match self.socket.recv(&mut self.bufs, &mut self.got) {
                Ok(n) => {
                    self.errors.on_ok();
                    for (buf, d) in self.bufs.iter().zip(self.got).take(n) {
                        if d.truncated {
                            self.rx.stats.malformed.fetch_add(1, Relaxed);
                            metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].fetch_add(1, Relaxed);
                            continue;
                        }
                        // The kernel's receive time: the tick reads late by up to 20 ms, which would read as jitter.
                        let at = match (self.rx.measures(), d.at) {
                            (false, _) => Duration::ZERO,
                            (true, Some(at)) => {
                                self.rx.stats.rtp_kernel_times.fetch_add(1, Relaxed);
                                at
                            }
                            (true, None) => std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default(),
                        };
                        self.rx.datagram(&buf[..d.len], d.from, at, out);
                    }
                    if n < SLOTS {
                        return SourceState::Open; // drained: every slot filled means more may be waiting
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return SourceState::Open,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                // ICMP port unreachable from an earlier send, on Linux: not ours to end the call over, but a socket that keeps
                // erroring ends the media.
                Err(e) => {
                    if self.errors.on_error().is_some() {
                        tracing::debug!(call_id = %self.rx.call_id, error = %e, "rtp receive error");
                        return SourceState::Open;
                    }
                    tracing::warn!(call_id = %self.rx.call_id, event = "media.socket_failed", error = %e, errors = RECV_ERRORS_MAX,
                        "the RTP socket returns nothing but errors; ending call media");
                    return SourceState::Closed;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A queue-mode call's caller-audio queue.
    fn queue(io: &mut MediaIo) -> &mut mpsc::Receiver<Frame> {
        match &mut io.input {
            Input::Queue(rx) => rx,
            Input::Direct(_) => panic!("expected a queue-mode call"),
        }
    }
    use crate::sip::g711;
    use std::sync::atomic::Ordering::Relaxed;
    use tokio::net::UdpSocket;

    fn rtp(pt: u8, seq: u16, payload: &[u8]) -> Vec<u8> {
        let mut p = vec![0x80, pt, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4];
        p[2..4].copy_from_slice(&seq.to_be_bytes());
        p[4..8].copy_from_slice(&(u32::from(seq) * 160).to_be_bytes());
        p.extend_from_slice(payload);
        p
    }

    fn frames(d: &mut Depacketizer, stats: &MediaStats, packets: &[Vec<u8>]) -> Vec<Frame> {
        let mut out = Vec::new();
        for p in packets {
            d.push(p, stats, &mut |f| out.push(f));
        }
        out
    }

    #[test]
    fn thirty_ms_packets_become_twenty_ms_frames() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcmu);
        let packets: Vec<_> = (0..10).map(|i| rtp(0, i, &[g711::ulaw_encode(1000); 240])).collect();
        let got = frames(&mut d, &stats, &packets);
        assert_eq!(got.len(), 15);
        // a constant level comes out as that level once the filter has settled
        let s = i16::from_le_bytes([got[14][300], got[14][301]]);
        assert!((s - g711::ulaw_decode(g711::ulaw_encode(1000))).abs() < 30, "{s}");
        assert_eq!(stats.rtp_gaps.load(Relaxed), 0);
    }

    #[test]
    fn ptime_less_160_byte_packets_map_one_to_one() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcma);
        let packets: Vec<_> = (0..5).map(|i| rtp(8, i, &[0xd5; 160])).collect();
        assert_eq!(frames(&mut d, &stats, &packets).len(), 5);
    }

    #[test]
    fn telephone_events_are_dropped_not_decoded() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcmu);
        let packets: Vec<_> = (0..7).map(|i| rtp(101, i, &[0; 160])).collect();
        let before = metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].load(Relaxed);
        assert!(frames(&mut d, &stats, &packets).is_empty());
        assert_eq!(stats.rtp_dropped_pt.load(Relaxed), 7);
        assert!(metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].load(Relaxed) >= before + 7, "vaani_rtp_dropped_total{{why=\"pt\"}}");
    }

    #[test]
    fn malformed_rtp_is_dropped_and_counted() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcmu);
        let mut v1 = rtp(0, 1, &[0xff; 160]);
        v1[0] = 0x40;
        let mut padded = rtp(0, 2, &[0xff; 10]);
        padded[0] |= 0x20;
        *padded.last_mut().unwrap() = 200; // padding longer than the payload
        let mut ext = rtp(0, 3, &[]);
        ext[0] |= 0x10; // an extension header that isn't there
        let mut csrc = rtp(0, 4, &[0xff; 4]);
        csrc[0] |= 0x0f; // 15 CSRCs in 4 bytes
        let before = metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].load(Relaxed);
        let got = frames(&mut d, &stats, &[vec![0x80, 0, 0, 1, 2], v1, padded, ext, csrc, vec![]]);
        assert!(got.is_empty());
        assert_eq!(stats.malformed.load(Relaxed), 6);
        assert!(
            metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].load(Relaxed) >= before + 6,
            "vaani_rtp_dropped_total{{why=\"malformed\"}}"
        );
        // an odd payload length is fine: G.711 is a byte a sample
        assert!(frames(&mut d, &stats, &[rtp(0, 5, &[0xff; 161])]).len() == 1);
    }

    #[test]
    fn sequence_gaps_are_counted() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcmu);
        frames(
            &mut d,
            &stats,
            &[rtp(0, 65534, &[0xff; 160]), rtp(0, 65535, &[0xff; 160]), rtp(0, 0, &[0xff; 160]), rtp(0, 3, &[0xff; 160])],
        );
        assert_eq!(stats.rtp_gaps.load(Relaxed), 1, "wraparound isn't a gap");
    }

    #[test]
    fn telephone_events_between_audio_are_not_gaps() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcmu);
        let a = |seq| rtp(0, seq, &[0xff; 160]);
        let e = |seq| rtp(101, seq, &[0; 4]);
        frames(&mut d, &stats, &[a(1), a(2), e(3), e(4), e(5), a(6), a(8)]);
        assert_eq!(stats.rtp_gaps.load(Relaxed), 1, "only the missing 7");
    }

    #[test]
    fn a_repeated_sequence_number_is_not_a_gap() {
        let stats = MediaStats::default();
        let mut d = Depacketizer::new(Codec::Pcmu);
        let a = |seq| rtp(0, seq, &[0xff; 160]);
        let e = |seq| rtp(101, seq, &[0; 4]);
        frames(&mut d, &stats, &[a(1), a(2), e(3), e(3), e(3), a(4)]);
        assert_eq!(stats.rtp_gaps.load(Relaxed), 0, "an event's end packet sent three times");
    }

    /// The digits of the `dtmf.key` lines logged for `call_id`, in order.
    fn keys_logged(call_id: &str) -> String {
        crate::testkit::logs::of(call_id)
            .iter()
            .filter(|l| l.get("event").map(String::as_str) == Some("dtmf.key"))
            .map(|l| l["digit"].clone())
            .collect()
    }

    /// An `RtpIn` with `dtmf` as the negotiated telephone-event payload type, and its stats.
    fn keys_rx(call_id: &str, dtmf: Option<u8>) -> (RtpIn, Arc<MediaStats>) {
        crate::testkit::logs::install();
        let stats = Arc::new(MediaStats::default());
        let remote = Arc::new(Mutex::new(FROM.parse().unwrap()));
        (RtpIn::new(call_id.into(), remote, Codec::Pcmu, stats.clone(), RtpOpts { measure: false, dtmf_pt: dtmf }), stats)
    }

    const FROM: &str = "127.0.0.1:9";
    /// The tests' calls measure their RTP (RTP_MEASURE), without DTMF.
    const MEASURED: RtpOpts = RtpOpts { measure: true, dtmf_pt: None };

    fn feed(rx: &mut RtpIn, packets: &[Vec<u8>]) -> usize {
        let mut frames = 0;
        for p in packets {
            rx.datagram(p, FROM.parse().unwrap(), Duration::ZERO, &mut |_| frames += 1);
        }
        frames
    }

    #[test]
    fn one_key_per_event_however_many_packets() {
        use crate::sip::testpeer::dtmf_packets;
        let (mut rx, _) = keys_rx("cap-dtmf-one", Some(101));
        feed(&mut rx, &dtmf_packets("5", 1, [1, 2, 3, 4])); // the start, two repeats, three end packets
        assert_eq!(keys_logged("cap-dtmf-one"), "5");
        let (mut rx, _) = keys_rx("cap-dtmf-twice", Some(101));
        feed(&mut rx, &dtmf_packets("55", 1, [1, 2, 3, 4]));
        assert_eq!(keys_logged("cap-dtmf-twice"), "55", "two presses of one key are two keys");
        let (mut rx, _) = keys_rx("cap-dtmf-lost-end", Some(101));
        let mut p = dtmf_packets("73", 1, [1, 2, 3, 4]);
        p.drain(3..6); // the 7's end packets lost
        feed(&mut rx, &p);
        assert_eq!(keys_logged("cap-dtmf-lost-end"), "73");
    }

    #[test]
    fn event_packets_are_not_gaps_or_wrong_payload_type() {
        use crate::sip::testpeer::dtmf_packets;
        let (mut rx, stats) = keys_rx("cap-dtmf-gaps", Some(101));
        let mut p = vec![tone(1), tone(2)];
        p.extend(dtmf_packets("9", 3, [1, 2, 3, 4])); // numbers 3, 4, 5, then 6 three times
        p.push(tone(7));
        let frames = feed(&mut rx, &p);
        assert_eq!((stats.rtp_gaps.load(Relaxed), stats.rtp_dropped_pt.load(Relaxed), stats.packets_in.load(Relaxed)), (0, 0, 3));
        assert_eq!(frames, 3, "the caller's frames are the audio's only");
        assert_eq!(keys_logged("cap-dtmf-gaps"), "9");
    }

    #[test]
    fn without_sip_dtmf_events_are_dropped_as_today() {
        use crate::sip::testpeer::dtmf_packets;
        let (mut rx, stats) = keys_rx("cap-dtmf-off", None);
        feed(&mut rx, &dtmf_packets("4", 1, [1, 2, 3, 4]));
        assert_eq!(stats.rtp_dropped_pt.load(Relaxed), 6);
        assert_eq!(keys_logged("cap-dtmf-off"), "");
    }

    #[tokio::test]
    async fn keys_arrive_in_both_receive_modes() {
        use crate::sip::testpeer::dtmf_packets;
        crate::testkit::logs::install();
        for (mode, id) in [(MediaMode::Tasks, "cap-dtmf-tasks"), (MediaMode::Receive, "cap-dtmf-receive")] {
            let (ours, peer) = pair().await;
            let our_addr = ours.local_addr().unwrap();
            let opts = RtpOpts { measure: false, dtmf_pt: Some(101) };
            let mut io = spawn(id.into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), mode, opts);
            for p in dtmf_packets("12#", 1, [1, 2, 3, 4]) {
                peer.send_to(&p, our_addr).await.unwrap();
            }
            poll_until("the keys", || {
                io.read_frames(&mut |_| ()); // a shard's read, in Receive mode
                keys_logged(id) == "12#"
            })
            .await;
            io.closed.cancel();
        }
    }

    #[test]
    fn the_packetizer_steps_seq_and_ts() {
        let mut p = Packetizer::new(Codec::Pcmu, 0xdeadbeef);
        let (mut a, mut b) = ([0u8; 172], [0u8; 172]);
        assert_eq!(p.packet(&SILENCE, &mut a), 172);
        assert_eq!(p.packet(&SILENCE, &mut b), 172);
        assert_eq!((a[0], a[1], b[1]), (0x80, 0, 0), "v2, no marker, PT 0");
        let seq = |x: &[u8]| u16::from_be_bytes([x[2], x[3]]);
        let ts = |x: &[u8]| u32::from_be_bytes([x[4], x[5], x[6], x[7]]);
        assert_eq!(seq(&b), seq(&a).wrapping_add(1));
        assert_eq!(ts(&b), ts(&a).wrapping_add(160));
        assert_eq!(&a[8..12], &0xdeadbeefu32.to_be_bytes());
        assert_eq!(Packetizer::new(Codec::Pcma, 1).packet(&SILENCE, &mut a), 172);
        assert_eq!(a[1], 8);
    }

    async fn pair() -> (UdpSocket, UdpSocket) {
        (UdpSocket::bind("127.0.0.1:0").await.unwrap(), UdpSocket::bind("127.0.0.1:0").await.unwrap())
    }

    async fn poll_until(what: &str, mut f: impl FnMut() -> bool) {
        for _ in 0..200 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    #[tokio::test]
    async fn frames_flow_both_ways_on_loopback() {
        let (ours, peer) = pair().await;
        let remote = peer.local_addr().unwrap();
        let our_addr = ours.local_addr().unwrap();
        let mut io = spawn("t".into(), ours, remote, Codec::Pcmu, CancellationToken::new(), MediaMode::Tasks, MEASURED);
        for i in 0..50u16 {
            let tone: Vec<u8> = (0..160)
                .map(|n| {
                    g711::ulaw_encode(
                        (8000.0 * (2.0 * std::f64::consts::PI * 1000.0 * (i as f64 * 160.0 + n as f64) / 8000.0).sin()) as i16,
                    )
                })
                .collect();
            peer.send_to(&rtp(0, i, &tone), our_addr).await.unwrap();
        }
        let mut got = 0;
        poll_until("caller frames", || {
            while queue(&mut io).try_recv().is_ok() {
                got += 1;
            }
            got >= 45
        })
        .await;
        assert_eq!(io.stats.packets_in.load(Relaxed), 50);

        let spacing0 = metrics::SEND_SPACING_MS.count();
        assert!(io.emit(Some([1u8; 640])));
        let mut buf = [0u8; 2048];
        let mut stamps = Vec::new();
        for _ in 0..5 {
            let (n, from) = tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buf)).await.unwrap().unwrap();
            assert_eq!((n, buf[1] & 0x7f, from), (172, 0, our_addr));
            stamps.push(tokio::time::Instant::now());
        }
        let spread = stamps[4] - stamps[0];
        assert!(spread >= Duration::from_millis(60) && spread <= Duration::from_millis(140), "{spread:?} for 4 intervals");
        assert!(metrics::SEND_SPACING_MS.count() - spacing0 >= 4, "the RTP writer times its real send spacing, by the clock");
        io.closed.cancel();
    }

    #[tokio::test]
    async fn latches_to_the_first_packets_source() {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (sdp_said, actual) = pair().await;
        let io = spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Tasks, MEASURED);
        actual.send_to(&rtp(0, 1, &[0xff; 160]), our_addr).await.unwrap();
        let mut buf = [0u8; 2048];
        // the first packets may still go to the SDP's address; after the latch every one goes to the source
        let mut latched = false;
        for _ in 0..20 {
            if let Ok(Ok((172, _))) = tokio::time::timeout(Duration::from_millis(100), actual.recv_from(&mut buf)).await {
                latched = true;
                break;
            }
        }
        assert!(latched, "our RTP never reached the packet's source");
        while sdp_said.try_recv_from(&mut buf).is_ok() {}
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(sdp_said.try_recv_from(&mut buf).is_err(), "still sending to the SDP's address after the latch");
        io.closed.cancel();
    }

    #[tokio::test]
    async fn after_the_latch_other_sources_are_dropped_and_counted() {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (peer, stray) = pair().await;
        let mut io = spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Tasks, MEASURED);
        peer.send_to(&rtp(0, 1, &[0xff; 160]), our_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), queue(&mut io).recv()).await.expect("the peer's audio is heard");
        let before = metrics::RTP_DROPPED[metrics::RTP_DROPPED_SOURCE].load(Relaxed);
        for seq in 2..12 {
            stray.send_to(&rtp(0, seq, &[0xff; 160]), our_addr).await.unwrap();
        }
        // The peer's next packet comes after all ten: once it is heard, the strays have all been read.
        peer.send_to(&rtp(0, 2, &[0xff; 160]), our_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), queue(&mut io).recv()).await.expect("the peer's second packet");
        assert!(queue(&mut io).try_recv().is_err(), "a stray packet was played");
        assert_eq!(io.stats.rtp_dropped_source.load(Relaxed), 10);
        assert!(
            metrics::RTP_DROPPED[metrics::RTP_DROPPED_SOURCE].load(Relaxed) >= before + 10,
            "vaani_rtp_dropped_total{{why=\"source\"}}"
        );
        io.closed.cancel();
    }

    #[tokio::test]
    async fn stray_packets_after_the_latch_dont_count_as_the_peers_audio() {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (peer, stray) = pair().await;
        let mut io = spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Tasks, MEASURED);
        peer.send_to(&rtp(0, 1, &[0xff; 160]), our_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), queue(&mut io).recv()).await.expect("the peer's audio is heard");
        // The peer goes quiet; something else keeps sending well-formed audio to our port.
        for seq in 2..20 {
            stray.send_to(&rtp(0, seq, &[0xff; 160]), our_addr).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        poll_until("the strays read", || io.stats.rtp_dropped_source.load(Relaxed) == 18).await;
        let gap = io.stats.caller_audio().end_gap_ms;
        assert!(gap >= 300, "stray packets counted as the peer's audio ({gap} ms since): the keep-alive would never ask");
        assert!(!io.closed.is_cancelled(), "a quiet peer is no reason to end the media");
        io.closed.cancel();
    }

    #[tokio::test]
    async fn direct_frames_flow_both_ways_on_loopback() {
        let (ours, peer) = pair().await;
        let our_addr = ours.local_addr().unwrap();
        let mut io =
            spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Direct, MEASURED);
        peer.send_to(&rtp(0, 1, &[0xff; 160]), our_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), queue(&mut io).recv()).await.expect("the caller is heard in direct mode too");
        let mut buf = [0u8; 2048];
        assert!(peer.try_recv_from(&mut buf).is_err(), "no writer task: nothing is sent until the shard emits");
        let mut got = Vec::new();
        for _ in 0..10 {
            assert!(io.emit(Some([1u8; 640])));
            let (n, from) = tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buf)).await.unwrap().unwrap();
            assert_eq!((n, buf[1] & 0x7f, from), (172, 0, our_addr));
            got.push((u16::from_be_bytes([buf[2], buf[3]]), u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]])));
        }
        for w in got.windows(2) {
            assert_eq!(w[1].0, w[0].0.wrapping_add(1), "seq +1");
            assert_eq!(w[1].1, w[0].1.wrapping_add(160), "ts +160");
        }
        assert_eq!(io.stats.packets_out.load(Relaxed), 10);
        io.closed.cancel();
    }

    #[tokio::test]
    async fn direct_sink_follows_the_latch() {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (sdp_said, actual) = pair().await;
        let mut io =
            spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Direct, MEASURED);
        let mut buf = [0u8; 2048];
        io.emit(None);
        let r = tokio::time::timeout(Duration::from_secs(1), sdp_said.recv_from(&mut buf)).await;
        assert!(matches!(r, Ok(Ok((172, _)))), "before the latch: the SDP's address");
        actual.send_to(&rtp(0, 1, &[0xff; 160]), our_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), queue(&mut io).recv()).await.expect("heard, so latched");
        for _ in 0..3 {
            io.emit(None);
            let r = tokio::time::timeout(Duration::from_secs(1), actual.recv_from(&mut buf)).await;
            assert!(matches!(r, Ok(Ok((172, _)))), "after the latch every send goes to the source");
        }
        assert!(sdp_said.try_recv_from(&mut buf).is_err(), "still sending to the SDP's address after the latch");
        io.closed.cancel();
    }

    #[tokio::test]
    async fn sip_media_has_no_dead_check() {
        let (ours, peer) = pair().await;
        let mut io =
            spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Direct, MEASURED);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(io.dead_after, Duration::ZERO, "a quiet SIP peer may be silence-suppressing: the keep-alive asks over SIP");
        assert!(!io.check_dead("t"));
        assert!(!io.closed.is_cancelled());
        io.closed.cancel();
    }

    #[test]
    fn receive_errors_back_off_and_then_give_up() {
        let mut b = ErrorBackoff::default();
        let delays: Vec<_> = (0..RECV_ERRORS_MAX).map(|_| b.on_error().expect("still retrying")).collect();
        assert_eq!(delays[0], Duration::from_millis(1));
        assert!(delays.windows(2).all(|w| w[1] >= w[0]), "never shorter: {delays:?}");
        assert_eq!(*delays.last().unwrap(), RECV_BACKOFF_MAX);
        assert_eq!(b.on_error(), None, "a socket that only errors ends the media");
        b.on_ok();
        assert_eq!(b.on_error(), Some(Duration::from_millis(1)), "a good packet starts over");
    }

    #[tokio::test]
    async fn only_audio_of_the_calls_codec_latches() {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (sdp_said, stray) = pair().await;
        let io = spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Tasks, MEASURED);
        // An RTCP sender report (PT 200) and a telephone-event from elsewhere: neither moves our RTP.
        let mut rtcp = rtp(200, 1, &[0; 16]);
        rtcp[1] = 200;
        stray.send_to(&rtcp, our_addr).await.unwrap();
        stray.send_to(&rtp(101, 2, &[0; 4]), our_addr).await.unwrap();
        let mut buf = [0u8; 2048];
        for _ in 0..5 {
            let r = tokio::time::timeout(Duration::from_millis(200), sdp_said.recv_from(&mut buf)).await;
            assert!(matches!(r, Ok(Ok((172, _)))), "RTP left the SDP's address");
        }
        assert!(stray.try_recv_from(&mut buf).is_err(), "latched to a non-audio packet");
        io.closed.cancel();
    }

    // Receive mode (shard receive): the shard reads the call's RTP socket on its tick; no reader or writer task.

    /// Every caller frame `io` hears within a second, until `n` came: from the queue (Tasks) or by reading (Receive).
    async fn heard(io: &mut MediaIo, n: usize) -> Vec<Frame> {
        let mut got = Vec::new();
        let t = std::time::Instant::now();
        while got.len() < n {
            assert!(t.elapsed() < Duration::from_secs(1), "heard {} of {n} frames", got.len());
            match &mut io.input {
                Input::Queue(rx) => {
                    while let Ok(f) = rx.try_recv() {
                        got.push(f);
                    }
                }
                Input::Direct(_) => {
                    io.read_frames(&mut |f| got.push(f));
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        got
    }

    /// A G.711 packet of a varying tone, so frames from different packets differ.
    fn tone(seq: u16) -> Vec<u8> {
        rtp(0, seq, &(0..160u16).map(|n| g711::ulaw_encode(((seq * 160 + n) % 97) as i16 * 300)).collect::<Vec<_>>())
    }

    /// One scripted sequence through a call in `mode`: the frames heard and the counters.
    async fn through(mode: MediaMode, measure: bool) -> (Vec<Frame>, [u64; 5]) {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (peer, stray) = pair().await;
        let mut io = spawn(
            "t".into(),
            ours,
            peer.local_addr().unwrap(),
            Codec::Pcmu,
            CancellationToken::new(),
            mode,
            RtpOpts { measure, dtmf_pt: None },
        );
        for seq in 1..=5 {
            peer.send_to(&tone(seq), our_addr).await.unwrap();
        }
        peer.send_to(&tone(8), our_addr).await.unwrap(); // a sequence gap
        peer.send_to(&rtp(101, 9, &[0; 4]), our_addr).await.unwrap(); // a telephone-event
        stray.send_to(&tone(10), our_addr).await.unwrap(); // a foreign source after the latch
        peer.send_to(&tone(10), our_addr).await.unwrap(); // after all of them: once heard, they were all read
        let frames = heard(&mut io, 7).await;
        let s = &io.stats;
        let counts = [&s.packets_in, &s.rtp_gaps, &s.rtp_dropped_pt, &s.rtp_dropped_source, &s.rtp_lost].map(|c| c.load(Relaxed));
        io.closed.cancel();
        (frames, counts)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_source_and_the_reader_give_the_same_frames_and_counters() {
        let (task_frames, task_counts) = through(MediaMode::Tasks, true).await;
        let (source_frames, source_counts) = through(MediaMode::Receive, true).await;
        // One gap, 5 -> 8 (6 and 7 lost): the telephone-event 9 shares the sequence, so 8 -> 9 -> 10 is none.
        assert_eq!(task_counts, [7, 1, 1, 1, 2], "packets in, gaps, other payload types, foreign sources, lost");
        assert_eq!(source_counts, task_counts);
        assert!(source_frames == task_frames, "the same frames, in the same order");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_latch_follows_the_first_audio_packet_not_rtcp_or_dtmf() {
        let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let our_addr = ours.local_addr().unwrap();
        let (sdp_said, actual) = pair().await;
        let mut io =
            spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Receive, MEASURED);
        let mut buf = [0u8; 2048];
        // An RTCP sender report (PT 200) and a telephone-event from elsewhere: read, but neither moves our RTP.
        let mut rtcp = rtp(200, 1, &[0; 16]);
        rtcp[1] = 200;
        actual.send_to(&rtcp, our_addr).await.unwrap();
        actual.send_to(&rtp(101, 2, &[0; 4]), our_addr).await.unwrap();
        poll_until("both read", || {
            io.read_frames(&mut |_| ());
            io.stats.rtp_dropped_pt.load(Relaxed) + io.stats.malformed.load(Relaxed) >= 2
        })
        .await;
        io.emit(None);
        let r = tokio::time::timeout(Duration::from_secs(1), sdp_said.recv_from(&mut buf)).await;
        assert!(matches!(r, Ok(Ok((172, _)))), "not latched to a non-audio packet: still the SDP's address");
        actual.send_to(&rtp(0, 3, &[0xff; 160]), our_addr).await.unwrap();
        heard(&mut io, 1).await;
        for _ in 0..3 {
            io.emit(None);
            let r = tokio::time::timeout(Duration::from_secs(1), actual.recv_from(&mut buf)).await;
            assert!(matches!(r, Ok(Ok((172, _)))), "after the latch every send goes to the source");
        }
        assert!(sdp_said.try_recv_from(&mut buf).is_err(), "still sending to the SDP's address after the latch");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_oversized_datagram_is_dropped_and_the_call_carries_on() {
        // Review Focus 4: longer than a receive slot.
        let (ours, peer) = pair().await;
        let our_addr = ours.local_addr().unwrap();
        let mut io =
            spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), MediaMode::Receive, MEASURED);
        let mut big = rtp(0, 1, &[0xff; 1500]);
        big.truncate(1500);
        peer.send_to(&big, our_addr).await.unwrap();
        peer.send_to(&rtp(0, 2, &[0xff; 160]), our_addr).await.unwrap();
        assert_eq!(heard(&mut io, 1).await.len(), 1, "the next audio packet is heard");
        assert_eq!(io.stats.malformed.load(Relaxed), 1);
        assert!(!io.closed.is_cancelled());
    }

    #[tokio::test]
    async fn with_measurement_off_nothing_is_measured() {
        for mode in [MediaMode::Tasks, MediaMode::Receive] {
            let (_, counts) = through(mode, false).await;
            assert_eq!(counts, [7, 1, 1, 1, 0], "{mode:?}: the same audio and counters, no loss counted");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_shards_read_carries_the_kernels_receive_time() {
        let (ours, peer) = pair().await;
        let our_addr = ours.local_addr().unwrap();
        let mut socket = Arc::new(ours.into_std().unwrap());
        stamp_arrivals(&socket).unwrap();
        peer.send_to(&rtp(0, 1, &[0xff; 160]), our_addr).await.unwrap();
        let (mut bufs, mut got) = ([[0u8; SLOT]; SLOTS], [Datagram::default(); SLOTS]);
        let mut n = 0;
        poll_until("the packet read", || {
            n = socket.recv(&mut bufs, &mut got).unwrap_or(0);
            n == 1
        })
        .await;
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
        let at = got[0].at.expect("the kernel's receive time");
        assert!(at <= now && now - at < Duration::from_secs(5), "{at:?} vs {now:?}");
    }

    /// The source's receive, scripted: each `recv` gives the next step (an error, or one good packet).
    struct ScriptedRecv(std::collections::VecDeque<Result<(), ()>>);

    impl Datagrams for ScriptedRecv {
        fn recv(&mut self, bufs: &mut [[u8; SLOT]; SLOTS], got: &mut [Datagram; SLOTS]) -> std::io::Result<usize> {
            match self.0.pop_front() {
                Some(Ok(())) => {
                    let p = rtp(0, 1, &[0xff; 160]);
                    bufs[0][..p.len()].copy_from_slice(&p);
                    got[0] = Datagram { len: p.len(), from: "127.0.0.1:9".parse().unwrap(), truncated: false, at: None };
                    Ok(1)
                }
                Some(Err(())) => Err(std::io::ErrorKind::ConnectionRefused.into()),
                None => Err(std::io::ErrorKind::WouldBlock.into()),
            }
        }
    }

    #[test]
    fn scattered_errors_never_end_the_call_but_a_run_of_them_does() {
        // Review Focus 5: an ICMP report after a send shows up as a receive error; a good packet resets the count.
        let stats = Arc::new(MediaStats::default());
        let remote = Arc::new(Mutex::new("127.0.0.1:9".parse().unwrap()));
        let mut script = std::collections::VecDeque::new();
        for _ in 0..3 {
            script.extend(std::iter::repeat_n(Err(()), RECV_ERRORS_MAX as usize - 1));
            script.push_back(Ok(()));
        }
        script.extend(std::iter::repeat_n(Err(()), RECV_ERRORS_MAX as usize + 1));
        let mut source = RtpSource::new(ScriptedRecv(script), RtpIn::new("t".into(), remote, Codec::Pcmu, stats.clone(), MEASURED));
        for i in 0..3 * RECV_ERRORS_MAX as usize {
            assert_eq!(source.read(&mut |_| ()), SourceState::Open, "read {i}: scattered errors never end the call");
        }
        assert_eq!(stats.packets_in.load(Relaxed), 3, "the good packets were heard");
        for i in 0..RECV_ERRORS_MAX as usize {
            assert_eq!(source.read(&mut |_| ()), SourceState::Open, "error {} in a row", i + 1);
        }
        assert_eq!(source.read(&mut |_| ()), SourceState::Closed, "past RECV_ERRORS_MAX in a row the media ends");
    }
}
