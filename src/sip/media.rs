//! A SIP call's RTP media: G.711 over our own UDP socket (the port from the pool, bound before the INVITE names it),
//! turned into the same `MediaIo` the agent reads over AudioSocket. Two tasks per call: a reader and a 20 ms writer.
//! RTP bytes are read only in `Depacketizer::push` and written only in `Packetizer::packet` (where SRTP would go).

use super::g711::{self, Downsampler, Upsampler};
use crate::media::call::{FrameSink, INBOUND_QUEUE, Input, MediaIo, MediaStats, Output, SinkResult, new_ticker};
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
}

impl Depacketizer {
    pub fn new(codec: Codec) -> Self {
        Self { codec, carry: [0; 160], carried: 0, up: Upsampler::new(), last_seq: None }
    }

    /// Decodes one RTP packet; `out` gets each whole frame. Malformed packets and other payload types are counted and dropped.
    pub fn push(&mut self, rtp: &[u8], stats: &MediaStats, out: &mut impl FnMut(Frame)) {
        let Some((pt, seq, payload)) = parse(rtp) else {
            stats.malformed.fetch_add(1, Relaxed);
            metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].fetch_add(1, Relaxed);
            return;
        };
        if pt != self.codec.payload_type() {
            stats.rtp_dropped_pt.fetch_add(1, Relaxed);
            metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].fetch_add(1, Relaxed);
            return;
        }
        if self.last_seq.is_some_and(|last| seq != last.wrapping_add(1)) {
            stats.rtp_gaps.fetch_add(1, Relaxed);
        }
        self.last_seq = Some(seq);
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
/// `direct`: no writer task; the agent's audio goes out through an `RtpSink` on whoever steps the call (a media shard).
pub fn spawn(call_id: String, socket: UdpSocket, remote: SocketAddr, codec: Codec, cancel: CancellationToken, direct: bool) -> MediaIo {
    let remote = Arc::new(Mutex::new(remote));
    let (in_tx, in_rx) = mpsc::channel::<Frame>(INBOUND_QUEUE);
    let closed = CancellationToken::new();
    let stats = Arc::new(MediaStats::default());

    let (socket, sender) = if direct {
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

    tokio::spawn(read_loop(call_id, socket.clone(), remote.clone(), codec, in_tx, cancel.clone(), closed.clone(), stats.clone()));

    if let Some(socket) = sender {
        let sink = RtpSink { socket, remote, packetizer: Packetizer::new(codec, rand::random()), buf: [0u8; PACKET] };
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
    socket: std::net::UdpSocket,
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

#[allow(clippy::too_many_arguments)]
async fn read_loop(
    call_id: String,
    socket: Arc<UdpSocket>,
    remote: Arc<Mutex<SocketAddr>>,
    codec: Codec,
    tx: mpsc::Sender<Frame>,
    cancel: CancellationToken,
    closed: CancellationToken,
    stats: Arc<MediaStats>,
) {
    let mut dp = Depacketizer::new(codec);
    let mut buf = [0u8; 2048];
    let mut latched: Option<SocketAddr> = None;
    let mut errors = ErrorBackoff::default();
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
                        tracing::debug!(call_id = %call_id, error = %e, "rtp receive error");
                        time::sleep(wait).await;
                        continue;
                    }
                    None => {
                        tracing::warn!(call_id = %call_id, event = "media.socket_failed", error = %e, errors = RECV_ERRORS_MAX,
                            "the RTP socket returns nothing but errors; ending call media");
                        break;
                    }
                },
            },
        };
        match latched {
            // After the latch, only the peer's packets are the call's: anything else is neither heard nor counted as the
            // peer's audio (the keep-alive's clock).
            Some(src) if src != from => {
                stats.rtp_dropped_source.fetch_add(1, Relaxed);
                metrics::RTP_DROPPED[metrics::RTP_DROPPED_SOURCE].fetch_add(1, Relaxed);
                continue;
            }
            Some(_) => {}
            // Latch on the call's own audio only: an RTCP report or a telephone-event from elsewhere must not move our RTP.
            None if parse(&buf[..n]).is_some_and(|(pt, _, _)| pt == codec.payload_type()) => {
                latched = Some(from);
                let mut r = remote.lock().unwrap_or_else(|e| e.into_inner());
                if *r != from {
                    tracing::info!(call_id = %call_id, event = "rtp.latched", sdp = %*r, source = %from, "sending RTP to where it comes from");
                    *r = from;
                }
            }
            None => {}
        }
        dp.push(&buf[..n], &stats, &mut |f| {
            stats.caller_frame();
            if tx.try_send(f).is_err() {
                metrics::MEDIA_INBOUND_DROPPED.fetch_add(1, Relaxed);
                stats.inbound_dropped.fetch_add(1, Relaxed); // consumer behind: drop, never block the reader
            }
        });
    }
    stats.media_ended();
    closed.cancel();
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
        let mut io = spawn("t".into(), ours, remote, Codec::Pcmu, CancellationToken::new(), false);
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
        let io = spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), false);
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
        let mut io = spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), false);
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
        let mut io = spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), false);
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
        let mut io = spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), true);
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
        let mut io = spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), true);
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
        let mut io = spawn("t".into(), ours, peer.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), true);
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
        let io = spawn("t".into(), ours, sdp_said.local_addr().unwrap(), Codec::Pcmu, CancellationToken::new(), false);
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
}
