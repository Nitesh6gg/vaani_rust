//! A scripted SIP peer for tests: plain SIP text over UDP, so each script controls exactly what goes on the wire
//! (a CANCEL answered with only a 481, a 200 just after a CANCEL, retransmitted 200s, total silence) the way the
//! production peers behave, which a full SIP stack would tidy up. Its RTP socket answers `RTP/AVP 0 101`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
pub enum Script {
    /// 100, then 183 with SDP if `early_media` (held 300 ms), then 200 with SDP; the 200 sent `retransmit_200` more times whatever ACKs
    /// come; a BYE `bye_after` the 200.
    Answer { early_media: bool, retransmit_200: u32, bye_after: Option<Duration> },
    /// 100, then this final response.
    Reject(u16),
    /// Never answers anything.
    Silent,
    /// 100, 180, 183 with SDP; on CANCEL: 200 to the CANCEL and this as the INVITE's final response, except
    /// 481 (the CANCEL gets 481, the INVITE nothing) and 200 (the INVITE is answered just after the CANCEL: the race).
    RingThenOnCancel(u16),
    /// 100, 183 with SDP, then a 200 with SDP after this long, whatever CANCEL comes (a 200 crossing our CANCEL).
    AnswerAfter(Duration),
}

/// One call's INVITE, as the peer keeps it to answer and to send in-dialog requests.
#[derive(Clone)]
struct Leg {
    raw: String,
    from: SocketAddr,
    /// Our side's media address from the INVITE's SDP.
    rtp_to: Option<SocketAddr>,
    contact: String,
    tag: String,
}

#[derive(Default)]
struct State {
    invites: Vec<String>,
    invite_times: Vec<Instant>,
    legs: HashMap<String, Leg>,
    last_call: Option<String>,
    acks: usize,
    byes: usize,
    /// BYEs are counted but never answered (a peer that lost them).
    ignore_byes: bool,
    /// In-dialog OPTIONS received, and the answer each gets: `None` never answers (a peer that is gone).
    options: usize,
    options_reply: Option<u16>,
    /// The body of the last 2xx to an in-dialog request we sent (the engine's SDP answer, or nothing).
    last_answer: String,
    cancels: usize,
    rtp: usize,
    /// When the last RTP packet from the engine arrived.
    last_rtp_at: Option<Instant>,
    cseq: u32,
    pending: HashMap<u32, oneshot::Sender<u16>>,
}

pub struct TestPeer {
    pub addr: SocketAddr,
    pub rtp_addr: SocketAddr,
    sip: Arc<UdpSocket>,
    rtp: Arc<UdpSocket>,
    state: Arc<Mutex<State>>,
}

pub(super) fn header<'a>(msg: &'a str, name: &str) -> Option<&'a str> {
    msg.split("\r\n\r\n").next()?.lines().skip(1).find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

fn all_headers<'a>(msg: &'a str, name: &str) -> Vec<&'a str> {
    let head = msg.split("\r\n\r\n").next().unwrap_or("");
    head.lines()
        .skip(1)
        .filter_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
        })
        .collect()
}

pub(super) fn body(msg: &str) -> &str {
    msg.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

/// The media address in an SDP (`c=` and `m=audio`).
pub(super) fn sdp_addr(sdp: &str) -> Option<SocketAddr> {
    let ip = sdp.lines().find_map(|l| l.strip_prefix("c=IN IP4 "))?.trim();
    let port = sdp.lines().find_map(|l| l.strip_prefix("m=audio "))?.split_whitespace().next()?;
    format!("{ip}:{port}").parse().ok()
}

pub(super) fn uri_in(s: &str) -> String {
    s.split_once('<').and_then(|(_, r)| r.split_once('>')).map(|(u, _)| u.to_string()).unwrap_or_else(|| s.to_string())
}

fn reason(code: u16) -> &'static str {
    match code {
        100 => "Trying",
        180 => "Ringing",
        183 => "Session Progress",
        200 => "OK",
        481 => "Call/Transaction Does Not Exist",
        487 => "Request Terminated",
        _ => "Whatever",
    }
}

impl TestPeer {
    pub async fn start(script: Script) -> Self {
        let sip = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let rtp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let peer = TestPeer {
            addr: sip.local_addr().unwrap(),
            rtp_addr: rtp.local_addr().unwrap(),
            sip,
            rtp,
            state: Arc::new(Mutex::new(State { cseq: 100, options_reply: Some(200), ..Default::default() })),
        };
        let (rtp, state) = (peer.rtp.clone(), peer.state.clone());
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            while rtp.recv_from(&mut buf).await.is_ok() {
                let mut st = state.lock().unwrap();
                st.rtp += 1;
                st.last_rtp_at = Some(Instant::now());
            }
        });
        let me = peer.handle();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            while let Ok((n, from)) = me.sip.recv_from(&mut buf).await {
                let msg = String::from_utf8_lossy(&buf[..n]).into_owned();
                me.on_message(script, msg, from).await;
            }
        });
        peer
    }

    fn handle(&self) -> Handle {
        Handle { addr: self.addr, rtp_addr: self.rtp_addr, sip: self.sip.clone(), state: self.state.clone() }
    }

    /// The INVITEs received, the first of each call (retransmissions left out).
    pub fn invites(&self) -> Vec<String> {
        self.state.lock().unwrap().invites.clone()
    }
    pub fn invite_times(&self) -> Vec<Instant> {
        self.state.lock().unwrap().invite_times.clone()
    }
    pub fn acks(&self) -> usize {
        self.state.lock().unwrap().acks
    }
    pub fn last_answer(&self) -> String {
        self.state.lock().unwrap().last_answer.clone()
    }
    pub fn ignore_byes(&self) {
        self.state.lock().unwrap().ignore_byes = true;
    }
    pub fn byes_received(&self) -> usize {
        self.state.lock().unwrap().byes
    }
    /// How the peer answers our in-dialog OPTIONS from now on (200 by default; `None`: never).
    pub fn options_reply(&self, code: Option<u16>) {
        self.state.lock().unwrap().options_reply = code;
    }
    pub fn options_received(&self) -> usize {
        self.state.lock().unwrap().options
    }
    pub fn cancels(&self) -> usize {
        self.state.lock().unwrap().cancels
    }
    pub fn last_rtp_at(&self) -> Option<Instant> {
        self.state.lock().unwrap().last_rtp_at
    }
    pub fn rtp_received(&self) -> usize {
        self.state.lock().unwrap().rtp
    }

    /// Sends `packets` 20 ms PCMU packets of a 1 kHz tone to the last call's media address, paced at 20 ms.
    pub async fn send_rtp_tone(&self, packets: usize) {
        let to = {
            let st = self.state.lock().unwrap();
            st.last_call.as_ref().and_then(|c| st.legs.get(c)).and_then(|l| l.rtp_to)
        };
        let Some(to) = to else { panic!("no call to send RTP to") };
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for i in 0..packets {
            tick.tick().await;
            let mut p = vec![0x80, 0, 0, 0, 0, 0, 0, 0, 9, 9, 9, 9];
            p[2..4].copy_from_slice(&(i as u16).to_be_bytes());
            p[4..8].copy_from_slice(&(i as u32 * 160).to_be_bytes());
            p.extend((0..160).map(|n| {
                let t = (i * 160 + n) as f64 / 8000.0;
                crate::sip::g711::ulaw_encode((8000.0 * (2.0 * std::f64::consts::PI * 1000.0 * t).sin()) as i16)
            }));
            let _ = self.rtp.send_to(&p, to).await;
        }
    }

    /// Sends the RFC 4733 packets of `digits` (`dtmf_packets`) to the last call's media address, paced at 20 ms.
    pub async fn send_rtp_dtmf(&self, digits: &str) {
        let to = {
            let st = self.state.lock().unwrap();
            st.last_call.as_ref().and_then(|c| st.legs.get(c)).and_then(|l| l.rtp_to)
        };
        let Some(to) = to else { panic!("no call to send RTP to") };
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for p in dtmf_packets(digits, 1000, [9, 9, 9, 9]) {
            tick.tick().await;
            let _ = self.rtp.send_to(&p, to).await;
        }
    }

    /// Sends `method` (INVITE, UPDATE, OPTIONS, BYE) inside the last call's dialog; returns the final response code.
    /// An in-dialog request; an INVITE carries an SDP offer, nothing else does.
    pub async fn send_in_dialog(&self, method: &str) -> u16 {
        self.handle().send_in_dialog(method, method == "INVITE").await
    }

    /// An UPDATE carrying an SDP offer (RFC 3311).
    pub async fn send_update_with_offer(&self) -> u16 {
        self.handle().send_in_dialog("UPDATE", true).await
    }
}

#[derive(Clone)]
struct Handle {
    addr: SocketAddr,
    rtp_addr: SocketAddr,
    sip: Arc<UdpSocket>,
    state: Arc<Mutex<State>>,
}

impl Handle {
    fn sdp(&self) -> String {
        let p = self.rtp_addr.port();
        format!(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio {p} RTP/AVP 0 101\r\n\
             a=rtpmap:0 PCMU/8000\r\na=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-16\r\na=sendrecv\r\n"
        )
    }

    /// A response to `req` (its Via, From, Call-ID and CSeq; To with our tag).
    fn response(&self, req: &str, code: u16, tag: &str, sdp: bool) -> String {
        let mut r = format!("SIP/2.0 {code} {}\r\n", reason(code));
        for v in all_headers(req, "Via") {
            r += &format!("Via: {v}\r\n");
        }
        let to = header(req, "To").unwrap_or("");
        let to = if to.contains("tag=") || code == 100 { to.to_string() } else { format!("{to};tag={tag}") };
        r += &format!("From: {}\r\nTo: {to}\r\n", header(req, "From").unwrap_or(""));
        r += &format!("Call-ID: {}\r\nCSeq: {}\r\n", header(req, "Call-ID").unwrap_or(""), header(req, "CSeq").unwrap_or(""));
        if code > 100 {
            r += &format!("Contact: <sip:peer@{}>\r\n", self.addr);
        }
        let b = if sdp { self.sdp() } else { String::new() };
        if sdp {
            r += "Content-Type: application/sdp\r\n";
        }
        r + &format!("Content-Length: {}\r\n\r\n{b}", b.len())
    }

    async fn send(&self, msg: &str, to: SocketAddr) {
        let _ = self.sip.send_to(msg.as_bytes(), to).await;
    }

    async fn on_message(&self, script: Script, msg: String, from: SocketAddr) {
        let first = msg.lines().next().unwrap_or("").to_string();
        if let Some(code) = first.strip_prefix("SIP/2.0 ") {
            // A response to one of our in-dialog requests.
            let code: u16 = code.split_whitespace().next().and_then(|c| c.parse().ok()).unwrap_or(0);
            let cseq: u32 = header(&msg, "CSeq").and_then(|c| c.split_whitespace().next()?.parse().ok()).unwrap_or(0);
            if code >= 200 {
                self.state.lock().unwrap().last_answer = body(&msg).to_string();
                if header(&msg, "CSeq").is_some_and(|c| c.ends_with("INVITE")) {
                    self.ack_reinvite(&msg, from, cseq).await;
                }
                if let Some(tx) = self.state.lock().unwrap().pending.remove(&cseq) {
                    let _ = tx.send(code);
                }
            }
            return;
        }
        let method = first.split_whitespace().next().unwrap_or("").to_string();
        let call_id = header(&msg, "Call-ID").unwrap_or("").to_string();
        match method.as_str() {
            "INVITE" if !header(&msg, "To").unwrap_or("").contains("tag=") => {
                let leg = {
                    let mut st = self.state.lock().unwrap();
                    if st.legs.contains_key(&call_id) {
                        return; // a retransmission
                    }
                    st.invites.push(msg.clone());
                    st.invite_times.push(Instant::now());
                    let leg = Leg {
                        raw: msg.clone(),
                        from,
                        rtp_to: sdp_addr(body(&msg)),
                        contact: uri_in(header(&msg, "Contact").unwrap_or("")),
                        tag: format!("peer{}", rand::random::<u32>()),
                    };
                    st.legs.insert(call_id.clone(), leg.clone());
                    st.last_call = Some(call_id.clone());
                    leg
                };
                self.run_script(script, leg).await;
            }
            "ACK" => self.state.lock().unwrap().acks += 1,
            "BYE" => {
                let ignore = {
                    let mut st = self.state.lock().unwrap();
                    st.byes += 1;
                    st.ignore_byes
                };
                if ignore {
                    return;
                }
                let tag = self.tag_of(&call_id);
                self.send(&self.response(&msg, 200, &tag, false), from).await;
            }
            "CANCEL" => {
                self.state.lock().unwrap().cancels += 1;
                let Script::RingThenOnCancel(code) = script else { return };
                let Some(leg) = self.state.lock().unwrap().legs.get(&call_id).cloned() else { return };
                if code == 481 {
                    self.send(&self.response(&msg, 481, &leg.tag, false), from).await;
                    return;
                }
                self.send(&self.response(&msg, 200, &leg.tag, false), from).await;
                self.send(&self.response(&leg.raw, code, &leg.tag, code == 200), leg.from).await;
            }
            "OPTIONS" => {
                let reply = {
                    let mut st = self.state.lock().unwrap();
                    st.options += 1;
                    st.options_reply
                };
                let Some(code) = reply else { return };
                let tag = self.tag_of(&call_id);
                self.send(&self.response(&msg, code, &tag, false), from).await;
            }
            _ => {
                // In-dialog INVITE/UPDATE from our side, if any: 200.
                let tag = self.tag_of(&call_id);
                self.send(&self.response(&msg, 200, &tag, false), from).await;
            }
        }
    }

    fn tag_of(&self, call_id: &str) -> String {
        self.state.lock().unwrap().legs.get(call_id).map(|l| l.tag.clone()).unwrap_or_default()
    }

    async fn run_script(&self, script: Script, leg: Leg) {
        let send = |code, sdp| self.response(&leg.raw, code, &leg.tag, sdp);
        match script {
            Script::Silent => {}
            Script::Reject(code) => {
                self.send(&send(100, false), leg.from).await;
                self.send(&send(code, false), leg.from).await;
            }
            Script::RingThenOnCancel(_) => {
                self.send(&send(100, false), leg.from).await;
                self.send(&send(180, false), leg.from).await;
                self.send(&send(183, true), leg.from).await;
            }
            Script::AnswerAfter(after) => {
                self.send(&send(100, false), leg.from).await;
                self.send(&send(183, true), leg.from).await;
                let (me, ok) = (self.clone(), send(200, true));
                tokio::spawn(async move {
                    tokio::time::sleep(after).await;
                    me.send(&ok, leg.from).await;
                });
            }
            Script::Answer { early_media, retransmit_200, bye_after } => {
                self.send(&send(100, false), leg.from).await;
                if early_media {
                    self.send(&send(183, true), leg.from).await;
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                let ok = send(200, true);
                self.send(&ok, leg.from).await;
                let me = self.clone();
                tokio::spawn(async move {
                    for _ in 0..retransmit_200 {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        me.send(&ok, leg.from).await;
                    }
                    if let Some(after) = bye_after {
                        tokio::time::sleep(after).await;
                        me.send_in_dialog("BYE", false).await;
                    }
                });
            }
        }
    }

    async fn send_in_dialog(&self, method: &str, offer: bool) -> u16 {
        let (leg, cseq, rx) = {
            let mut st = self.state.lock().unwrap();
            let leg = st.last_call.as_ref().and_then(|c| st.legs.get(c)).cloned().expect("no call");
            st.cseq += 1;
            let cseq = st.cseq;
            let (tx, rx) = oneshot::channel();
            st.pending.insert(cseq, tx);
            (leg, cseq, rx)
        };
        let to = header(&leg.raw, "To").unwrap_or("");
        let b = if offer { self.sdp() } else { String::new() };
        let mut r = format!("{method} {} SIP/2.0\r\n", leg.contact);
        r += &format!("Via: SIP/2.0/UDP {};branch=z9hG4bK{};rport\r\nMax-Forwards: 70\r\n", self.addr, rand::random::<u64>());
        r += &format!("From: {to};tag={}\r\nTo: {}\r\n", leg.tag, header(&leg.raw, "From").unwrap_or(""));
        r += &format!(
            "Call-ID: {}\r\nCSeq: {cseq} {method}\r\nContact: <sip:peer@{}>\r\n",
            header(&leg.raw, "Call-ID").unwrap_or(""),
            self.addr
        );
        if !b.is_empty() {
            r += "Content-Type: application/sdp\r\n";
        }
        r += &format!("Content-Length: {}\r\n\r\n{b}", b.len());
        self.send(&r, leg.from).await;
        tokio::time::timeout(Duration::from_secs(5), rx).await.ok().and_then(Result::ok).unwrap_or(0)
    }

    /// ACKs the 2xx to our re-INVITE.
    async fn ack_reinvite(&self, resp: &str, to: SocketAddr, cseq: u32) {
        let leg = {
            let st = self.state.lock().unwrap();
            st.last_call.as_ref().and_then(|c| st.legs.get(c)).cloned()
        };
        let Some(leg) = leg else { return };
        let mut r = format!("ACK {} SIP/2.0\r\n", leg.contact);
        r += &format!("Via: SIP/2.0/UDP {};branch=z9hG4bK{};rport\r\nMax-Forwards: 70\r\n", self.addr, rand::random::<u64>());
        r += &format!("From: {}\r\nTo: {}\r\n", header(resp, "From").unwrap_or(""), header(resp, "To").unwrap_or(""));
        r += &format!("Call-ID: {}\r\nCSeq: {cseq} ACK\r\nContent-Length: 0\r\n\r\n", header(resp, "Call-ID").unwrap_or(""));
        self.send(&r, to).await;
    }
}

/// RFC 4733 telephone-event packets (payload type 101) for `digits`, as a phone sends them: per key three packets with a
/// growing duration (the first with the marker) and three end packets, all with that key's own RTP timestamp; the end
/// packets repeat one sequence number. Sequence numbers count from `seq`; `ssrc` is the stream's.
pub(super) fn dtmf_packets(digits: &str, seq: u16, ssrc: [u8; 4]) -> Vec<Vec<u8>> {
    let (mut out, mut s) = (vec![], seq);
    for (i, d) in digits.chars().enumerate() {
        let code = match d {
            '0'..='9' => d as u8 - b'0',
            '*' => 10,
            '#' => 11,
            'A'..='D' => 12 + (d as u8 - b'A'),
            _ => panic!("no DTMF key {d:?}"),
        };
        let ts = 100_000 + i as u32 * 8_000;
        for (n, end) in [(1u16, false), (2, false), (3, false), (4, true), (4, true), (4, true)] {
            let mut p = vec![0x80, 101 | if n == 1 { 0x80 } else { 0 }, 0, 0, 0, 0, 0, 0, ssrc[0], ssrc[1], ssrc[2], ssrc[3]];
            p[2..4].copy_from_slice(&s.to_be_bytes());
            p[4..8].copy_from_slice(&ts.to_be_bytes());
            let duration = n * 160;
            p.extend([code, if end { 0x80 | 10 } else { 10 }, (duration >> 8) as u8, duration as u8]);
            out.push(p);
            if !(end && n == 4) || out.len() % 6 == 0 {
                s = s.wrapping_add(1); // the three end packets share one number
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sip::invite::{invite_option, parse_endpoint, sdp_offer};
    use crate::sip::peers::Peers;
    use rsipstack::EndpointBuilder;
    use rsipstack::dialog::dialog_layer::DialogLayer;
    use rsipstack::transport::{TransportLayer, udp::UdpConnection};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn the_test_peer_answers_and_counts_acks() {
        let peer = TestPeer::start(Script::Answer { early_media: true, retransmit_200: 2, bye_after: None }).await;
        let cancel = CancellationToken::new();
        let conn = UdpConnection::create_connection("127.0.0.1:0".parse().unwrap(), None, None).await.unwrap();
        let local = conn.get_addr().get_socketaddr().unwrap();
        let transport = TransportLayer::new(cancel.clone());
        transport.add_transport(conn.into());
        let endpoint = EndpointBuilder::new().with_cancel_token(cancel.clone()).with_transport_layer(transport).build();
        let dialogs = Arc::new(DialogLayer::new(endpoint.inner.clone()));
        let inner = endpoint.inner.clone();
        tokio::spawn(async move { inner.serve().await });

        let json = format!(r#"{{"p": {{"host": "127.0.0.1", "port": {}}}}}"#, peer.addr.port());
        let peers = Peers::from_json(&json, 20).unwrap();
        let target = parse_endpoint("SIP/9876543210@p").unwrap();
        let opt = invite_option(peers.get("p").unwrap().0, &target, "7313744524", local, sdp_offer(local.ip(), 4000, 1)).unwrap();
        let (state_tx, _state_rx) = dialogs.new_dialog_state_channel();
        let (_dialog, resp) = dialogs.do_invite(opt, state_tx).await.unwrap();
        assert_eq!(resp.map(|r| u16::from(r.status_code)), Some(200));
        for _ in 0..100 {
            if peer.acks() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(peer.acks(), 3, "one ACK for the 200 and one per retransmission");
        assert_eq!(peer.invites().len(), 1);
        assert_eq!(sdp_addr(body(&peer.invites()[0])), Some(SocketAddr::new(local.ip(), 4000)));
        cancel.cancel();
    }
}
