//! A scripted SIP caller for tests: one call to the engine in plain SIP text over UDP (as FreeSWITCH or Asterisk would
//! send it), so a test controls every message: a retransmitted INVITE, a forged Via, a CANCEL crossing the 200, no ACK.

use super::media::Codec;
use super::testpeer::{body, dtmf_packets, header, sdp_addr, uri_in};
use crate::config::Config;
use crate::dograh::Store;
use crate::testkit::{CAMPAIGN_SCHEMA, TtsLog, logs, mock_llm, mock_stt, mock_tts, sse};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::{Duration, Instant};

/// What the INVITE offers.
#[derive(Clone, Copy, Debug)]
pub enum Offer {
    Pcmu,
    Pcma,
    /// This `m=audio` payload list (e.g. "18": G.729 only).
    Codecs(&'static str),
    NoSdp,
}

#[derive(Default)]
struct State {
    /// The INVITE as sent (for CANCEL, ACK and retransmission).
    invite: String,
    engine: Option<SocketAddr>,
    via_host: Option<String>,
    skip_ack: bool,
    /// Responses to the INVITE, in order, a repeat of the last one (a retransmission) left out.
    codes: Vec<u16>,
    /// The INVITE's final response.
    last_final: String,
    /// The engine's To tag and Contact, from its final response.
    to: String,
    contact: String,
    cseq: u32,
    pending: std::collections::HashMap<u32, oneshot::Sender<(u16, String)>>,
    byes: usize,
    rtp: usize,
    /// Packets whose payload is not all the codec's silence byte.
    voice: usize,
    payload_types: HashSet<u8>,
    last_rtp_at: Option<Instant>,
}

pub struct TestCaller {
    pub addr: SocketAddr,
    pub rtp_addr: SocketAddr,
    sip: Arc<UdpSocket>,
    rtp: Arc<UdpSocket>,
    state: Arc<Mutex<State>>,
}

impl TestCaller {
    pub async fn start() -> Self {
        let sip = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let rtp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let c = TestCaller {
            addr: sip.local_addr().unwrap(),
            rtp_addr: rtp.local_addr().unwrap(),
            sip,
            rtp,
            state: Arc::new(Mutex::new(State { cseq: 1, ..Default::default() })),
        };
        let (rtp, state) = (c.rtp.clone(), c.state.clone());
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            while let Ok((n, _)) = rtp.recv_from(&mut buf).await {
                if n < 12 {
                    continue;
                }
                let pt = buf[1] & 0x7f;
                let silence = if pt == 8 { 0xd5 } else { 0xff };
                let mut st = state.lock().unwrap();
                st.rtp += 1;
                st.payload_types.insert(pt);
                if buf[12..n].iter().any(|&b| b != silence && b != 0x7f && b != 0x55) {
                    st.voice += 1;
                }
                st.last_rtp_at = Some(Instant::now());
            }
        });
        let me = c.handle();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            while let Ok((n, from)) = me.sip.recv_from(&mut buf).await {
                let msg = String::from_utf8_lossy(&buf[..n]).into_owned();
                me.on_message(msg, from).await;
            }
        });
        c
    }

    fn handle(&self) -> Handle {
        Handle { addr: self.addr, sip: self.sip.clone(), state: self.state.clone() }
    }

    /// The Via's host, forged (the packets still come from 127.0.0.1).
    pub fn via_host(&self, ip: &str) {
        self.state.lock().unwrap().via_host = Some(ip.into());
    }

    /// Final responses are not ACKed.
    pub fn skip_ack(&self) {
        self.state.lock().unwrap().skip_ack = true;
    }

    /// `INVITE sip:08012345678@<engine>` from 9876543210.
    pub async fn invite(&self, engine: SocketAddr, offer: Offer) {
        self.invite_as(engine, offer, "08012345678", "08012345678", "<sip:9876543210@127.0.0.1>").await
    }

    /// An INVITE to `request_user` in the Request-URI, `to_user` in the To, and `from` as the From (without its tag).
    pub async fn invite_as(&self, engine: SocketAddr, offer: Offer, request_user: &str, to_user: &str, from: &str) {
        let via = self.state.lock().unwrap().via_host.clone().unwrap_or_else(|| self.addr.ip().to_string());
        let b = match offer {
            Offer::Pcmu => self.sdp("0 101"),
            Offer::Pcma => self.sdp("8 101"),
            Offer::Codecs(list) => self.sdp(list),
            Offer::NoSdp => String::new(),
        };
        let mut r = format!("INVITE sip:{request_user}@{engine} SIP/2.0\r\n");
        r += &format!("Via: SIP/2.0/UDP {via}:{};branch=z9hG4bK{};rport\r\nMax-Forwards: 70\r\n", self.addr.port(), rand::random::<u64>());
        r += &format!("From: {from};tag=caller{}\r\nTo: <sip:{to_user}@{engine}>\r\n", rand::random::<u32>());
        r += &format!("Call-ID: caller-{}@127.0.0.1\r\nCSeq: 1 INVITE\r\nContact: <sip:caller@{}>\r\n", rand::random::<u64>(), self.addr);
        if !b.is_empty() {
            r += "Content-Type: application/sdp\r\n";
        }
        r += &format!("Content-Length: {}\r\n\r\n{b}", b.len());
        {
            let mut st = self.state.lock().unwrap();
            st.invite = r.clone();
            st.engine = Some(engine);
        }
        let _ = self.sip.send_to(r.as_bytes(), engine).await;
    }

    /// The INVITE's Call-ID.
    pub fn call_id(&self) -> String {
        header(&self.state.lock().unwrap().invite, "Call-ID").unwrap_or("").to_string()
    }

    /// The same INVITE again, byte for byte (a UDP retransmission).
    pub async fn resend_invite(&self) {
        let (r, to) = {
            let st = self.state.lock().unwrap();
            (st.invite.clone(), st.engine.unwrap())
        };
        let _ = self.sip.send_to(r.as_bytes(), to).await;
    }

    fn sdp(&self, payloads: &str) -> String {
        let p = self.rtp_addr.port();
        let mut s = format!("v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio {p} RTP/AVP {payloads}\r\n");
        for pt in payloads.split_whitespace() {
            s += match pt {
                "0" => "a=rtpmap:0 PCMU/8000\r\n",
                "8" => "a=rtpmap:8 PCMA/8000\r\n",
                "18" => "a=rtpmap:18 G729/8000\r\n",
                "101" => "a=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-16\r\n",
                _ => "",
            };
        }
        s + "a=ptime:20\r\na=sendrecv\r\n"
    }

    /// The responses to the INVITE so far, in order.
    pub fn codes(&self) -> Vec<u16> {
        self.state.lock().unwrap().codes.clone()
    }

    /// The INVITE's final response code, once it comes (5 s at most).
    pub async fn final_code(&self) -> u16 {
        for _ in 0..500 {
            if let Some(&c) = self.codes().iter().find(|&&c| c >= 200) {
                return c;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no final response to the INVITE; got {:?}", self.codes());
    }

    /// The SDP of the INVITE's final response.
    pub fn answer_sdp(&self) -> String {
        body(&self.state.lock().unwrap().last_final).to_string()
    }

    /// CANCELs the INVITE (as sent: same Via branch, no To tag).
    pub async fn cancel(&self) {
        let (inv, to) = {
            let st = self.state.lock().unwrap();
            (st.invite.clone(), st.engine.unwrap())
        };
        let ruri = inv.lines().next().unwrap().replacen("INVITE", "CANCEL", 1);
        let mut r = format!("{ruri}\r\n");
        for h in ["Via", "Max-Forwards", "From", "To", "Call-ID"] {
            r += &format!("{h}: {}\r\n", header(&inv, h).unwrap_or(""));
        }
        r += "CSeq: 1 CANCEL\r\nContent-Length: 0\r\n\r\n";
        let _ = self.sip.send_to(r.as_bytes(), to).await;
    }

    /// BYE in the call's dialog; the response code (0: none in 5 s).
    pub async fn bye(&self) -> u16 {
        self.handle().in_dialog("BYE", false).await.0
    }

    /// A re-INVITE offering the same SDP; the response code and its body.
    pub async fn reinvite(&self) -> (u16, String) {
        self.handle().in_dialog("INVITE", true).await
    }

    /// BYEs the engine sent us (each answered 200).
    pub fn byes_received(&self) -> usize {
        self.state.lock().unwrap().byes
    }

    pub fn rtp_received(&self) -> usize {
        self.state.lock().unwrap().rtp
    }

    /// RTP packets carrying sound, not the codec's silence.
    pub fn voice_received(&self) -> usize {
        self.state.lock().unwrap().voice
    }

    pub fn rtp_payload_types(&self) -> HashSet<u8> {
        self.state.lock().unwrap().payload_types.clone()
    }

    pub fn last_rtp_at(&self) -> Option<Instant> {
        self.state.lock().unwrap().last_rtp_at
    }

    /// Sends `packets` 20 ms packets of a 1 kHz tone in `codec` to the engine's media address (from its answer), paced at 20 ms.
    pub async fn send_rtp_tone(&self, packets: usize, codec: Codec) {
        let to = sdp_addr(&self.answer_sdp()).expect("no answer to send RTP to");
        self.send_rtp_tone_to(to, packets, codec).await;
    }

    /// Sends the RFC 4733 packets of `digits` (`dtmf_packets`) to the engine's media address, paced at 20 ms.
    pub async fn send_rtp_dtmf(&self, digits: &str) {
        let to = sdp_addr(&self.answer_sdp()).expect("no answer to send RTP to");
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for p in dtmf_packets(digits, 1000, [7, 7, 7, 7]) {
            tick.tick().await;
            let _ = self.rtp.send_to(&p, to).await;
        }
    }

    /// `send_rtp_tone`, unpaced (as fast as the socket takes them).
    pub async fn send_rtp_burst(&self, packets: usize, codec: Codec) {
        let to = sdp_addr(&self.answer_sdp()).expect("no answer to send RTP to");
        for i in 0..packets {
            let _ = self.rtp.send_to(&tone_packet(i, codec), to).await;
        }
    }

    async fn send_rtp_tone_to(&self, to: SocketAddr, packets: usize, codec: Codec) {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for i in 0..packets {
            tick.tick().await;
            let _ = self.rtp.send_to(&tone_packet(i, codec), to).await;
        }
    }
}

fn tone_packet(i: usize, codec: Codec) -> Vec<u8> {
    let mut p = vec![0x80, codec.payload_type(), 0, 0, 0, 0, 0, 0, 7, 7, 7, 7];
    p[2..4].copy_from_slice(&(i as u16).to_be_bytes());
    p[4..8].copy_from_slice(&(i as u32 * 160).to_be_bytes());
    p.extend((0..160).map(|n| {
        let t = (i * 160 + n) as f64 / 8000.0;
        let s = (8000.0 * (2.0 * std::f64::consts::PI * 1000.0 * t).sin()) as i16;
        match codec {
            Codec::Pcmu => super::g711::ulaw_encode(s),
            Codec::Pcma => super::g711::alaw_encode(s),
        }
    }));
    p
}

#[derive(Clone)]
struct Handle {
    addr: SocketAddr,
    sip: Arc<UdpSocket>,
    state: Arc<Mutex<State>>,
}

impl Handle {
    async fn on_message(&self, msg: String, from: SocketAddr) {
        let first = msg.lines().next().unwrap_or("").to_string();
        if let Some(code) = first.strip_prefix("SIP/2.0 ") {
            let code: u16 = code.split_whitespace().next().and_then(|c| c.parse().ok()).unwrap_or(0);
            let cseq = header(&msg, "CSeq").unwrap_or("").to_string();
            let n: u32 = cseq.split_whitespace().next().and_then(|c| c.parse().ok()).unwrap_or(0);
            if cseq.ends_with("INVITE") && n == 1 {
                let ack = {
                    let mut st = self.state.lock().unwrap();
                    if st.codes.last() != Some(&code) {
                        st.codes.push(code);
                    }
                    if code >= 200 {
                        st.last_final = msg.clone();
                        st.to = header(&msg, "To").unwrap_or("").to_string();
                        if let Some(c) = header(&msg, "Contact") {
                            st.contact = uri_in(c);
                        }
                    }
                    code >= 200 && !st.skip_ack
                };
                if ack {
                    self.ack(&msg, code, from, 1).await;
                }
            } else if code >= 200 {
                if cseq.ends_with("INVITE") {
                    self.ack(&msg, code, from, n).await;
                }
                if let Some(tx) = self.state.lock().unwrap().pending.remove(&n) {
                    let _ = tx.send((code, body(&msg).to_string()));
                }
            }
            return;
        }
        // A request from the engine (its BYE, an OPTIONS): 200.
        if first.starts_with("BYE ") {
            self.state.lock().unwrap().byes += 1;
        }
        if first.starts_with("ACK ") {
            return;
        }
        let mut r = "SIP/2.0 200 OK\r\n".to_string();
        for v in msg.split("\r\n\r\n").next().unwrap_or("").lines().skip(1).filter(|l| l.to_ascii_lowercase().starts_with("via:")) {
            r += &format!("{v}\r\n");
        }
        for h in ["From", "To", "Call-ID", "CSeq"] {
            r += &format!("{h}: {}\r\n", header(&msg, h).unwrap_or(""));
        }
        r += "Content-Length: 0\r\n\r\n";
        let _ = self.sip.send_to(r.as_bytes(), from).await;
    }

    /// ACK for a final response to an INVITE: a non-2xx's in the INVITE's transaction (its Via), a 2xx's a new one to
    /// the Contact.
    async fn ack(&self, resp: &str, code: u16, to: SocketAddr, cseq: u32) {
        let (inv, contact) = {
            let st = self.state.lock().unwrap();
            (st.invite.clone(), st.contact.clone())
        };
        let (ruri, via) = if code < 300 && !contact.is_empty() {
            (contact, format!("SIP/2.0/UDP {};branch=z9hG4bK{};rport", self.addr, rand::random::<u64>()))
        } else {
            (inv.lines().next().unwrap().split_whitespace().nth(1).unwrap_or("").to_string(), header(&inv, "Via").unwrap_or("").to_string())
        };
        let mut r = format!("ACK {ruri} SIP/2.0\r\nVia: {via}\r\nMax-Forwards: 70\r\n");
        r += &format!("From: {}\r\nTo: {}\r\n", header(resp, "From").unwrap_or(""), header(resp, "To").unwrap_or(""));
        r += &format!("Call-ID: {}\r\nCSeq: {cseq} ACK\r\nContent-Length: 0\r\n\r\n", header(resp, "Call-ID").unwrap_or(""));
        let _ = self.sip.send_to(r.as_bytes(), to).await;
    }

    async fn in_dialog(&self, method: &str, offer: bool) -> (u16, String) {
        let (inv, to_hdr, contact, engine, cseq, rx) = {
            let mut st = self.state.lock().unwrap();
            st.cseq += 1;
            let cseq = st.cseq;
            let (tx, rx) = oneshot::channel();
            st.pending.insert(cseq, tx);
            (st.invite.clone(), st.to.clone(), st.contact.clone(), st.engine.unwrap(), cseq, rx)
        };
        let b = if offer { body(&inv).to_string() } else { String::new() };
        let mut r = format!("{method} {contact} SIP/2.0\r\n");
        r += &format!("Via: SIP/2.0/UDP {};branch=z9hG4bK{};rport\r\nMax-Forwards: 70\r\n", self.addr, rand::random::<u64>());
        r += &format!("From: {}\r\nTo: {to_hdr}\r\n", header(&inv, "From").unwrap_or(""));
        r += &format!(
            "Call-ID: {}\r\nCSeq: {cseq} {method}\r\nContact: <sip:caller@{}>\r\n",
            header(&inv, "Call-ID").unwrap_or(""),
            self.addr
        );
        if !b.is_empty() {
            r += "Content-Type: application/sdp\r\n";
        }
        r += &format!("Content-Length: {}\r\n\r\n{b}", b.len());
        let _ = self.sip.send_to(r.as_bytes(), engine).await;
        tokio::time::timeout(Duration::from_secs(5), rx).await.ok().and_then(Result::ok).unwrap_or((0, String::new()))
    }
}

/// Workflow 42 (org 3, user 7) in a Postgres schema of its own, greeting through mock Sarvam STT/TTS and a mock LLM.
/// `None` without DOGRAH_TEST_DB_URL.
pub(super) struct AgentEnv {
    pub store: Store,
    pub db_url: String,
    pub stt_url: String,
    pub tts_url: String,
    pub llm_reqs: Arc<Mutex<Vec<serde_json::Value>>>,
    /// The mock STT's transcript sender, kept so its connection stays served.
    _stt: mpsc::UnboundedSender<String>,
    _tts: Arc<TtsLog>,
}

impl AgentEnv {
    /// Points a config at the env's Postgres and mocks.
    pub fn apply(&self, c: &mut Config) {
        c.dograh_db_url = self.db_url.clone();
        c.stt_ws_url = self.stt_url.clone();
        c.tts_ws_url = self.tts_url.clone();
    }
}

pub(super) async fn agent_env(schema: &str, tts_frames: usize, wf_config: &str) -> Option<AgentEnv> {
    logs::install();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (tts_url, tts) = mock_tts(tts_frames).await;
    let (stt_url, stt, _, _) = mock_stt().await;
    let (llm_url, llm_reqs) = mock_llm(|_| sse("Namaste.")).await;
    let (store, db_url) = Store::for_test(
        schema,
        &format!(
            r#"{CAMPAIGN_SCHEMA}
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{{
              "llm": {{"provider":"speaches","base_url":"{llm_url}","api_key":"k","model":"m"}},
              "stt": {{"provider":"sarvam","api_key":"k"}}, "tts": {{"provider":"sarvam","api_key":"k"}}}}');
            INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);
            INSERT INTO workflow_definitions (workflow_id, workflow_json, workflow_configurations, is_current)
              VALUES (42, '{{"nodes":[{{"id":"1","type":"startCall","data":{{"name":"Start","prompt":"Greet","is_start":true}}}}]}}', '{wf_config}', true);"#
        ),
    )
    .await?;
    Some(AgentEnv { store, db_url, stt_url, tts_url, llm_reqs, _stt: stt, _tts: tts })
}

/// A WebSocket URL that reaches `ws_url`'s server only `delay` after each connection is made (a slow Sarvam handshake;
/// a long delay is one that never opens).
pub(super) async fn slow_ws(ws_url: &str, delay: Duration) -> String {
    let target = ws_url.trim_start_matches("ws://").trim_end_matches("/ws").to_string();
    let slow = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", slow.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut c, _)) = slow.accept().await {
            let to = target.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let mut s = tokio::net::TcpStream::connect(to).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut c, &mut s).await;
            });
        }
    });
    url
}
