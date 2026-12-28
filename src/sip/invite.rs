//! The INVITE we send each peer, built to match what Asterisk (chan_sip) sends it today, and its SDP offer.
//! The SDP is made only here (encryption-ready: an SRTP offer would be one more branch in `sdp_offer`).

use super::media::Codec;
use super::peers::Peer;
use anyhow::{Context, Result, bail};
use rsipstack::dialog::invitation::InviteOption;
use rsipstack::sip::{Header, Transport, Uri};
use rsipstack::transport::SipAddr;
use std::net::{IpAddr, SocketAddr};

/// Who to call and through which peer, from the dialer's endpoint string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub number: String,
    pub peer: String,
}

/// `SIP/<number>@<peer>` or `PJSIP/<number>@<peer>`; the number is used as given.
pub fn parse_endpoint(endpoint: &str) -> Result<Target> {
    let rest = endpoint
        .strip_prefix("SIP/")
        .or_else(|| endpoint.strip_prefix("PJSIP/"))
        .with_context(|| format!("sip: endpoint {endpoint:?} is not SIP/<number>@<peer>"))?;
    match rest.split_once('@') {
        Some((number, peer)) if !number.is_empty() && !peer.is_empty() => Ok(Target { number: number.into(), peer: peer.into() }),
        _ => bail!("sip: endpoint {endpoint:?} is not SIP/<number>@<peer>"),
    }
}

/// The caller ID's last ten digits (`"7313744524" <+917313744524>` → `7313744524`), as the trunks' numbers are written.
pub fn cli10(caller_id: &str) -> String {
    let digits: Vec<char> = caller_id.rsplit('<').next().unwrap_or("").chars().filter(char::is_ascii_digit).collect();
    digits[digits.len().saturating_sub(10)..].iter().collect()
}

/// Our SDP offer: PCMU, PCMA and telephone-event, 20 ms, the RTP port bound for this call.
pub fn sdp_offer(public_ip: IpAddr, rtp_port: u16, session_id: u64) -> String {
    format!(
        "v=0\r\no=Vaani {session_id} {session_id} IN IP4 {public_ip}\r\ns=Vaani\r\nc=IN IP4 {public_ip}\r\nt=0 0\r\n\
         m=audio {rtp_port} RTP/AVP 0 8 101\r\na=rtpmap:0 PCMU/8000\r\na=rtpmap:8 PCMA/8000\r\n\
         a=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-16\r\na=ptime:20\r\na=sendrecv\r\n"
    )
}

/// Our SDP answer to a peer's offer: the codec chosen from it and, with `dtmf_pt` (SIP_DTMF, the offer's telephone-event
/// type), telephone-event for keys 0-15; 20 ms, the RTP port bound for this call. Without it, no telephone-event.
pub fn sdp_answer(public_ip: IpAddr, rtp_port: u16, session_id: u64, codec: Codec, dtmf_pt: Option<u8>) -> String {
    let (pt, name) = match codec {
        Codec::Pcmu => (0, "PCMU"),
        Codec::Pcma => (8, "PCMA"),
    };
    let (ev, ev_map) = match dtmf_pt {
        Some(d) => (format!(" {d}"), format!("a=rtpmap:{d} telephone-event/8000\r\na=fmtp:{d} 0-15\r\n")),
        None => (String::new(), String::new()),
    };
    format!(
        "v=0\r\no=Vaani {session_id} {session_id} IN IP4 {public_ip}\r\ns=Vaani\r\nc=IN IP4 {public_ip}\r\nt=0 0\r\n\
         m=audio {rtp_port} RTP/AVP {pt}{ev}\r\na=rtpmap:{pt} {name}/8000\r\n{ev_map}a=ptime:20\r\na=sendrecv\r\n"
    )
}

/// The peer's media address and our codec from its SDP (an answer to our offer, or its offer): `c=` (the audio stream's own, else the session's) and
/// the `m=audio` port; the codec is the first of PCMU/PCMA the answer lists.
pub fn parse_sdp(sdp: &str) -> Result<(SocketAddr, Codec)> {
    let (mut session_ip, mut media_ip, mut audio): (Option<IpAddr>, Option<IpAddr>, Option<(u16, Codec)>) = (None, None, None);
    for line in sdp.lines().map(str::trim) {
        if let Some(ip) = line.strip_prefix("c=IN IP4 ") {
            let ip = ip.split('/').next().unwrap_or("").parse().ok();
            if audio.is_some() { media_ip = ip } else { session_ip = ip }
        } else if let Some(m) = line.strip_prefix("m=") {
            if audio.is_some() {
                break; // a second stream: not ours
            }
            let mut f = m.split_whitespace();
            if f.next() != Some("audio") {
                continue;
            }
            let port: u16 = f.next().and_then(|p| p.parse().ok()).filter(|&p| p != 0).context("sip: answer: no audio port")?;
            let codec = f.skip(1).find_map(|pt| match pt {
                "0" => Some(Codec::Pcmu),
                "8" => Some(Codec::Pcma),
                _ => None,
            });
            audio = Some((port, codec.context("sip: answer: neither PCMU nor PCMA")?));
        }
    }
    let (port, codec) = audio.context("sip: answer: no audio stream")?;
    let ip = media_ip.or(session_ip).context("sip: answer: no c= address")?;
    Ok((SocketAddr::new(ip, port), codec))
}

/// The payload type the SDP gives telephone-event at 8 kHz (RFC 4733), if it lists it.
pub fn dtmf_pt(sdp: &str) -> Option<u8> {
    sdp.lines().find_map(|line| {
        let (pt, codec) = line.trim().strip_prefix("a=rtpmap:")?.split_once(' ')?;
        codec.trim().eq_ignore_ascii_case("telephone-event/8000").then(|| pt.trim().parse().ok()).flatten()
    })
}

fn uri(s: &str) -> Result<Uri> {
    Uri::try_from(s).map_err(|e| anyhow::anyhow!("sip: bad URI {s:?}: {e}"))
}

/// The INVITE to `peer` for `target`, from caller ID `cli10`, as chan_sip sends it: the From/Contact user is the
/// peer's `from_user`/`contact_user`, else `+91<cli10>`; the From host its `from_host`, else our address.
pub fn invite_option(peer: &Peer, target: &Target, cli10: &str, local: SocketAddr, sdp: String) -> Result<InviteOption> {
    let or = |v: &str, d: &str| if v.is_empty() { d.to_string() } else { v.to_string() };
    let plus91 = format!("+91{cli10}");
    let ip: IpAddr = peer.host.parse().with_context(|| format!("sip: peer host {:?} is not an IP address", peer.host))?;
    Ok(InviteOption {
        caller_display_name: Some(cli10.to_string()),
        caller: uri(&format!("sip:{}@{}", or(&peer.from_user, &plus91), or(&peer.from_host, &local.to_string())))?,
        callee: uri(&format!("sip:{}@{}:{}", target.number, peer.host, peer.port))?,
        destination: Some(SipAddr { r#type: Some(Transport::Udp), ..SipAddr::from(SocketAddr::new(ip, peer.port)) }),
        content_type: Some("application/sdp".into()),
        offer: Some(sdp.into_bytes()),
        contact: uri(&format!("sip:{}@{local}", or(&peer.contact_user, &plus91)))?,
        headers: Some(vec![
            Header::Other("Allow".into(), "INVITE, ACK, CANCEL, OPTIONS, BYE, UPDATE".into()),
            Header::Other("Supported".into(), "replaces, timer".into()),
        ]),
        ..Default::default()
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::sip::peers::Peers;
    use rsipstack::EndpointBuilder;
    use rsipstack::dialog::dialog_layer::DialogLayer;
    use rsipstack::transport::{TransportLayer, udp::UdpConnection};
    use tokio_util::sync::CancellationToken;

    const PEERS: &str = r#"{ "server225": { "host": "192.168.26.225", "port": 50660 },
      "voice_agent_230": { "host": "192.168.26.230", "port": 5080, "from_user": "voice_agent",
                           "from_host": "192.168.26.230:5080", "contact_user": "voice_agent" } }"#;

    #[test]
    fn the_answer_offers_telephone_event_only_when_asked() {
        let a = sdp_answer("10.0.0.1".parse().unwrap(), 40000, 7, Codec::Pcmu, Some(101));
        assert!(a.contains("m=audio 40000 RTP/AVP 0 101\r\n"), "{a}");
        assert!(a.contains("a=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-15\r\n"), "{a}");
        let none = sdp_answer("10.0.0.1".parse().unwrap(), 40000, 7, Codec::Pcmu, None);
        assert_eq!(
            none,
            "v=0\r\no=Vaani 7 7 IN IP4 10.0.0.1\r\ns=Vaani\r\nc=IN IP4 10.0.0.1\r\nt=0 0\r\n\
             m=audio 40000 RTP/AVP 0\r\na=rtpmap:0 PCMU/8000\r\na=ptime:20\r\na=sendrecv\r\n",
            "without DTMF, byte for byte today's answer"
        );
    }

    #[test]
    fn dtmf_pt_reads_the_offered_telephone_event_type() {
        for f in [include_str!("fixtures/server225.invite"), include_str!("fixtures/voice_agent_230.invite")] {
            assert_eq!(dtmf_pt(f), Some(101));
        }
        let offer = |extra: &str| format!("v=0\r\nc=IN IP4 10.0.0.9\r\nm=audio 5000 RTP/AVP 0 96\r\na=rtpmap:0 PCMU/8000\r\n{extra}");
        assert_eq!(dtmf_pt(&offer("a=rtpmap:96 telephone-event/8000\r\n")), Some(96));
        assert_eq!(dtmf_pt(&offer("a=rtpmap:96 TELEPHONE-EVENT/8000\r\n")), Some(96));
        assert_eq!(dtmf_pt(&offer("")), None);
        assert_eq!(dtmf_pt(&offer("a=rtpmap:96 telephone-event/16000\r\n")), None, "not at our 8 kHz");
    }

    #[test]
    fn sdp_answer_names_only_the_chosen_codec() {
        let a = sdp_answer("10.0.0.1".parse().unwrap(), 40000, 7, Codec::Pcma, None);
        assert!(a.contains("m=audio 40000 RTP/AVP 8\r\n") && a.contains("a=rtpmap:8 PCMA/8000") && a.contains("a=ptime:20"), "{a}");
        assert!(a.contains("a=sendrecv") && a.contains("o=Vaani 7 7 IN IP4 10.0.0.1") && a.contains("c=IN IP4 10.0.0.1"), "{a}");
        assert!(!a.contains("101") && !a.contains("PCMU"), "{a}");
        let u = sdp_answer("10.0.0.1".parse().unwrap(), 40000, 7, Codec::Pcmu, None);
        assert!(u.contains("m=audio 40000 RTP/AVP 0\r\n") && u.contains("a=rtpmap:0 PCMU/8000"), "{u}");
    }

    #[test]
    fn parse_sdp_takes_the_offers_first_g711() {
        let offer = |m: &str| format!("v=0\r\nc=IN IP4 10.0.0.9\r\nt=0 0\r\nm=audio 5000 RTP/AVP {m}\r\n");
        assert_eq!(parse_sdp(&offer("8 0 101")).unwrap(), ("10.0.0.9:5000".parse().unwrap(), Codec::Pcma));
        assert_eq!(parse_sdp(&offer("18 0 101")).unwrap().1, Codec::Pcmu);
        assert!(parse_sdp(&offer("18 101")).is_err());
        assert!(parse_sdp("").is_err());
    }

    #[test]
    fn parses_sip_and_pjsip_endpoints() {
        assert_eq!(parse_endpoint("SIP/09876543210@voice_agent_230").unwrap().peer, "voice_agent_230");
        let t = parse_endpoint("PJSIP/9876543210@server225").unwrap();
        assert_eq!((t.number.as_str(), t.peer.as_str()), ("9876543210", "server225"));
        for bad in ["9876543210", "SIP/9876543210", "SIP/@server225", "SIP/98@", "IAX2/98@x"] {
            assert!(parse_endpoint(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_caller_id_gives_its_last_ten_digits() {
        assert_eq!(cli10(r#""7313744524" <+917313744524>"#), "7313744524");
        assert_eq!(cli10("+917313744524"), "7313744524");
        assert_eq!(cli10("07313744524"), "7313744524");
        assert_eq!(cli10("12345"), "12345");
    }

    #[test]
    fn the_answer_gives_the_media_address_and_codec() {
        // server225's answer: no a=ptime, PCMU first.
        let a = "v=0\r\no=root 1 1 IN IP4 192.168.26.225\r\ns=Asterisk\r\nc=IN IP4 192.168.26.225\r\nt=0 0\r\n\
                 m=audio 10018 RTP/AVP 0 101\r\na=rtpmap:0 PCMU/8000\r\na=rtpmap:101 telephone-event/8000\r\n";
        assert_eq!(parse_sdp(a).unwrap(), ("192.168.26.225:10018".parse().unwrap(), Codec::Pcmu));
        let a = a.replace("RTP/AVP 0 101", "RTP/AVP 101 8 0");
        assert_eq!(parse_sdp(&a).unwrap().1, Codec::Pcma, "the first audio codec listed");
        // a session-level c= is overridden by a media-level one
        let a = a.replace("t=0 0\r\nm=audio 10018 RTP/AVP 101 8 0\r\n", "t=0 0\r\nm=audio 10018 RTP/AVP 101 8 0\r\nc=IN IP4 10.0.0.9\r\n");
        assert_eq!(parse_sdp(&a).unwrap().0, "10.0.0.9:10018".parse().unwrap());
        for bad in [
            "",
            "v=0\r\nc=IN IP4 1.2.3.4\r\nm=audio 4000 RTP/AVP 18\r\n",
            "v=0\r\nm=audio 4000 RTP/AVP 0\r\n",
            "c=IN IP4 1.2.3.4\r\nm=audio 0 RTP/AVP 0\r\n",
        ] {
            assert!(parse_sdp(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_sdp_offer_is_pcmu_pcma_and_101_with_no_gsm() {
        let s = sdp_offer("192.168.26.88".parse().unwrap(), 20000, 1);
        assert!(s.contains("m=audio 20000 RTP/AVP 0 8 101\r\n") && s.contains("a=fmtp:101 0-16\r\n"), "{s}");
        assert!(s.contains("a=ptime:20\r\n") && s.contains("a=sendrecv\r\n") && !s.contains("GSM"), "{s}");
        assert!(s.starts_with("v=0\r\no=Vaani 1 1 IN IP4 192.168.26.88\r\n"), "{s}");
    }

    /// Our INVITE to `peer`, rendered and masked, against the fixture: the same request line, the same
    /// header lines and SDP, and none of the headers Asterisk doesn't send.
    async fn assert_golden(peer: &str, number: &str) {
        let cancel = CancellationToken::new();
        let conn = UdpConnection::create_connection("127.0.0.1:0".parse().unwrap(), Some("192.168.26.88:5060".parse().unwrap()), None)
            .await
            .unwrap();
        let transport = TransportLayer::new(cancel.clone());
        transport.add_transport(conn.into());
        let endpoint =
            EndpointBuilder::new().with_cancel_token(cancel.clone()).with_transport_layer(transport).with_user_agent("Vaani").build();
        let dialogs = DialogLayer::new(endpoint.inner.clone());
        let peers = Peers::from_json(PEERS, 20).unwrap();
        let target = parse_endpoint(&format!("SIP/{number}@{peer}")).unwrap();
        let local: SocketAddr = "192.168.26.88:5060".parse().unwrap();
        let sdp = sdp_offer(local.ip(), 20000, 1);
        let opt = invite_option(peers.get(peer).unwrap().0, &target, "7313744524", local, sdp).unwrap();
        let mut req = dialogs.make_invite_request(&opt).unwrap();
        req.body = opt.offer.clone().unwrap(); // as do_invite attaches it
        let wire = req.to_string();
        cancel.cancel();

        let want = std::fs::read_to_string(format!("{}/src/sip/fixtures/{peer}.invite", env!("CARGO_MANIFEST_DIR"))).unwrap();
        assert_same(&mask(&wire), &want);
    }

    /// `wire` with its per-call values (tags, branch, Call-ID, CSeq number, SDP ids) masked as in the fixtures, and no
    /// Content-Length (the transport adds it).
    pub(crate) fn mask(wire: &str) -> String {
        for banned in ["Session-Expires", "P-Asserted-Identity", "Remote-Party-ID", "X-", "Session-ID"] {
            assert!(!wire.lines().any(|l| l.starts_with(banned)), "{banned} in\n{wire}");
        }
        let masks = [
            (r"tag=[^;>\s]+", "tag=*"),
            (r"branch=z9hG4bK[^;\s]+", "branch=z9hG4bK*"),
            (r"(?m)^Call-ID: .*$", "Call-ID: *"),
            (r"(?m)^CSeq: \d+", "CSeq: *"),
            (r"(?m)^o=Vaani \d+ \d+", "o=Vaani * *"),
            (r"(?m)^Content-Length: .*\r?\n", ""),
        ];
        let mut got = wire.to_string();
        for (re, to) in masks {
            got = regex::Regex::new(re).unwrap().replace_all(&got, to).into_owned();
        }
        got
    }

    /// The same request line first, then the same set of lines.
    pub(crate) fn assert_same(got: &str, want: &str) {
        let lines = |s: &str| s.lines().map(|l| l.trim_end_matches('\r')).filter(|l| !l.is_empty()).map(String::from).collect::<Vec<_>>();
        let (mut g, mut w) = (lines(got), lines(want));
        assert_eq!(g.first(), w.first(), "request line\n{got}");
        g.sort();
        w.sort();
        assert_eq!(g, w, "\n--- got ---\n{got}");
    }

    #[tokio::test]
    async fn the_invite_to_server225_matches_asterisks() {
        assert_golden("server225", "9876543210").await;
    }

    #[tokio::test]
    async fn the_invite_to_voice_agent_230_matches_asterisks() {
        assert_golden("voice_agent_230", "09876543210").await;
    }
}
