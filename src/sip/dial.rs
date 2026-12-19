//! The dialer's SIP placer: one outbound call from the INVITE to its outcome (or to the agent, once answered).

use super::SipStack;
use super::invite::{cli10, invite_option, parse_endpoint, sdp_offer};
use super::peers::Peers;
use super::status::{Final, outcome_for};
use crate::ari::outbound::{DialRequest, Done, Outcome};
use crate::callagent::PostCall;
use crate::campaign::runner::CallPlacer;
use crate::config::Config;
use crate::dograh::Store;
use crate::media::ports::PortAllocator;
use anyhow::{Context, Result, bail};
use futures_util::future::BoxFuture;
use rsipstack::dialog::dialog::{DialogState, DialogStateReceiver};
use rsipstack::dialog::invitation::InviteAsyncResult;
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::sip::StatusCodeKind;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio_util::task::TaskTracker;

/// Places Vaani's outbound calls straight to the SIP peers (`TELEPHONY=sip`).
pub struct SipPlacer {
    stack: Arc<SipStack>,
    peers: Peers,
    cfg: Arc<Config>,
    store: Store,
    post: Arc<PostCall>,
    /// RTP ports, as indexes: call `i` uses `RTP_PORT_MIN + 2i` (even ports, so a peer's RTCP to port+1 never lands on
    /// another call's RTP).
    ports: PortAllocator,
    /// Every call from its INVITE to its record written: shutdown waits for these.
    pub tracker: TaskTracker,
}

/// One dialed call, from the INVITE on.
struct SipCall {
    id: String,
    req: DialRequest,
    port_index: u16,
    socket: UdpSocket,
    dialog: InviteDialog,
    states: DialogStateReceiver,
}

impl SipPlacer {
    pub fn new(stack: Arc<SipStack>, peers: Peers, cfg: Arc<Config>, store: Store, post: Arc<PostCall>) -> Arc<Self> {
        let ports = PortAllocator::new(0, (cfg.rtp_port_max.saturating_sub(cfg.rtp_port_min) / 2).max(1));
        Arc::new(Self { stack, peers, cfg, store, post, ports, tracker: TaskTracker::new() })
    }

    fn rtp_port(&self, index: u16) -> u16 {
        self.cfg.rtp_port_min + 2 * index
    }

    /// Sends the INVITE and returns the call's id; the call goes on in its own task and ends with one `done`.
    /// `Err` (and no INVITE, no `done`) for a bad endpoint, an unknown peer or no free RTP port.
    async fn dial(self: &Arc<Self>, mut req: DialRequest) -> Result<String> {
        let target = parse_endpoint(&req.endpoint)?;
        let Some((peer, limiter)) = self.peers.get(&target.peer) else {
            tracing::error!(component = "sip", event = "sip.peer_unknown", peer = %target.peer, endpoint = %req.endpoint, "no such peer in SIP_PEERS");
            bail!("sip: peer {:?} is not in SIP_PEERS", target.peer);
        };
        limiter.acquire().await;
        let port_index = self.ports.alloc().context("sip: no free RTP port")?;
        let port = self.rtp_port(port_index);
        let socket = match UdpSocket::bind(SocketAddr::new(self.cfg.sip_bind.ip(), port)).await {
            Ok(s) => s,
            Err(e) => {
                self.ports.free(port_index);
                return Err(e).with_context(|| format!("sip: binding RTP port {port}"));
            }
        };
        let id = format!("vaani-sip-{:013x}", rand::random::<u64>() >> 12);
        let sdp = sdp_offer(self.stack.local.ip(), port, rand::random::<u32>().into());
        let invite = invite_option(peer, &target, &cli10(&req.caller_id), self.stack.local, sdp)
            .map(|o| rsipstack::dialog::invitation::InviteOption { call_id: Some(id.clone()), ..o });
        let started = invite.and_then(|opt| {
            let (state_tx, states) = self.stack.dialog_layer().new_dialog_state_channel();
            let (dialog, fut) = self.stack.dialog_layer().do_invite_future(opt, state_tx).context("sip: INVITE")?;
            Ok((dialog, fut, states))
        });
        let (dialog, fut, states) = match started {
            Ok(v) => v,
            Err(e) => {
                self.ports.free(port_index);
                return Err(e);
            }
        };
        tracing::info!(call_id = %id, component = "sip", event = "sip.invite", peer = %target.peer, number = %target.number, run_id = req.run_id, rtp_port = port, "INVITE sent");
        let done = std::mem::replace(&mut req.done, Box::new(|_| {}));
        let call = SipCall { id: id.clone(), req, port_index, socket, dialog, states };
        let me = self.clone();
        self.tracker.spawn(async move { me.run(call, fut, done).await });
        Ok(id)
    }

    /// The call from the INVITE to its final response: ring timeout (CANCEL), early media, the outcome.
    async fn run(self: Arc<Self>, mut call: SipCall, invite: impl Future<Output = InviteAsyncResult>, done: Done) {
        let id = call.id.clone();
        let t1x64 = self.stack.t1 * 64;
        tokio::pin!(invite);
        let ring = tokio::time::sleep(call.req.ring_timeout);
        tokio::pin!(ring);
        // After our CANCEL the INVITE gets at most 64·T1 more to end (RFC 3261 9.1), whatever the peer does.
        let give_up = tokio::time::sleep(Duration::from_secs(86400));
        tokio::pin!(give_up);
        let mut cancelled = false;
        let mut early: Option<String> = None;
        let result = loop {
            tokio::select! {
                r = &mut invite => break Some(r),
                _ = &mut ring, if !cancelled => {
                    cancelled = true;
                    tracing::info!(call_id = %id, component = "sip", event = "sip.cancel", ring_timeout_s = call.req.ring_timeout.as_secs(), "ring timeout: CANCEL");
                    let d = call.dialog.clone();
                    tokio::spawn(async move { d.cancel().await });
                    give_up.as_mut().reset(tokio::time::Instant::now() + t1x64);
                }
                _ = &mut give_up, if cancelled => break None,
                Some(st) = call.states.recv() => {
                    if let DialogState::Early(_, resp) = st
                        && early.is_none()
                        && !resp.body.is_empty()
                    {
                        tracing::info!(call_id = %id, component = "sip", event = "sip.early_media", code = u16::from(resp.status_code.clone()), "early media");
                        early = Some(String::from_utf8_lossy(&resp.body).into_owned());
                    }
                }
            }
        };
        if let Some(Err(e)) = &result {
            tracing::debug!(call_id = %id, component = "sip", error = %e, "INVITE ended without a response");
        }
        let outcome = match result {
            Some(Ok((_, Some(resp)))) if resp.status_code.kind() == StatusCodeKind::Successful && !cancelled => {
                let answer = String::from_utf8_lossy(&resp.body).into_owned();
                return self.run_answered(call, &answer, done).await;
            }
            // Timer B (no final response in 64·T1) comes back as a 408 rsipstack makes itself, without the To tag every
            // real final response carries.
            Some(Ok((_, Some(resp)))) if u16::from(resp.status_code.clone()) == 408 && !has_to_tag(&resp) => {
                outcome_for(Final::NoResponse, cancelled)
            }
            Some(Ok((_, Some(resp)))) => outcome_for(Final::Code(resp.status_code.into()), cancelled),
            Some(Ok((_, None))) | Some(Err(_)) | None => outcome_for(Final::NoResponse, cancelled),
        };
        tracing::info!(call_id = %id, component = "sip", event = "sip.failed", sip_code = outcome.sip_code, cause = outcome.cause,
            status = outcome.status, detail = outcome.detail, "call not answered");
        self.ports.free(call.port_index);
        done(outcome);
    }

    /// The callee answered.
    async fn run_answered(self: Arc<Self>, call: SipCall, _answer_sdp: &str, done: Done) {
        // The agent comes in the next change; until then an answered call is hung up as failed.
        let _ = call.dialog.hangup().await;
        self.stack.dialog_layer().remove_dialog(&call.dialog.id());
        self.ports.free(call.port_index);
        let _ = (&self.store, &self.post, &call.socket, &call.req.run_id);
        done(Outcome::unanswered(crate::dograh::outbound::STATUS_FAILED, 0));
    }
}

fn has_to_tag(resp: &rsipstack::sip::Response) -> bool {
    use rsipstack::sip::prelude::HeadersExt;
    resp.to_header().ok().and_then(|t| t.tag().ok().flatten()).is_some()
}

impl CallPlacer for Arc<SipPlacer> {
    fn dial(&self, req: DialRequest) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move { SipPlacer::dial(self, req).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sip::testpeer::{Script, TestPeer};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    struct Rig {
        peer: TestPeer,
        placer: Arc<SipPlacer>,
        outcomes: mpsc::UnboundedReceiver<Outcome>,
        tx: mpsc::UnboundedSender<Outcome>,
    }

    async fn rig(script: Script, tweak: impl FnOnce(&mut Config)) -> Rig {
        let peer = TestPeer::start(script).await;
        let mut cfg = Config::for_test("postgres://unused@127.0.0.1:1/x");
        cfg.telephony = crate::config::Telephony::Sip;
        cfg.sip_bind = "127.0.0.1:0".parse().unwrap();
        cfg.sip_public_ip = Some("127.0.0.1".parse().unwrap());
        cfg.rtp_port_min = 10000 + (rand::random::<u16>() % 300) * 64; // below the AudioSocket tests' ports
        cfg.rtp_port_max = cfg.rtp_port_min + 64;
        tweak(&mut cfg);
        let cfg = Arc::new(cfg);
        let stack = SipStack::start_with_t1(cfg.clone(), Duration::from_millis(20), CancellationToken::new()).await.unwrap();
        let json = format!(r#"{{"p": {{"host": "127.0.0.1", "port": {}}}}}"#, peer.addr.port());
        let peers = Peers::from_json(&json, cfg.sip_peer_invite_rate).unwrap();
        let store = Store::unreachable();
        let post = Arc::new(PostCall::new(cfg.clone(), store.clone()));
        let placer = SipPlacer::new(stack, peers, cfg, store, post);
        let (tx, outcomes) = mpsc::unbounded_channel();
        Rig { peer, placer, outcomes, tx }
    }

    impl Rig {
        fn request(&self, endpoint: &str, ring_timeout: Duration) -> DialRequest {
            let tx = self.tx.clone();
            DialRequest {
                endpoint: endpoint.into(),
                caller_id: r#""7313744524" <+917313744524>"#.into(),
                called: "+919876543210".into(),
                ring_timeout,
                workflow_id: 1,
                run_id: 1,
                variables: Default::default(),
                done: Box::new(move |o| {
                    let _ = tx.send(o);
                }),
            }
        }

        async fn dial(&self, ring_timeout: Duration) -> anyhow::Result<String> {
            self.placer.dial(self.request("SIP/9876543210@p", ring_timeout)).await
        }

        /// The one outcome of the call, and no second one shortly after.
        async fn outcome(&mut self) -> Outcome {
            let o = tokio::time::timeout(Duration::from_secs(5), self.outcomes.recv()).await.expect("no outcome").unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(100), self.outcomes.recv()).await.is_err(), "a second outcome");
            o
        }
    }

    async fn poll_until(what: &str, mut f: impl FnMut() -> bool) {
        for _ in 0..300 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    #[tokio::test]
    async fn each_rejection_reports_its_status_once() {
        for (code, status) in [
            (480, "no-answer"),
            (603, "rejected"),
            (487, "failed"),
            (408, "failed"),
            (503, "failed"),
            (500, "failed"),
            (486, "busy"),
            (404, "failed"),
            (403, "rejected"),
            (401, "rejected"),
        ] {
            let mut r = rig(Script::Reject(code), |_| {}).await;
            let id = r.dial(Duration::from_secs(5)).await.unwrap();
            assert!(id.starts_with("vaani-sip-") && id.len() == "vaani-sip-".len() + 13, "{id}");
            let o = r.outcome().await;
            assert_eq!((o.connected, o.status, o.sip_code, o.detail), (false, status, code, ""), "{code}");
            poll_until("the ACK", || r.peer.acks() == 1).await;
        }
    }

    #[tokio::test]
    async fn ring_timeout_cancels_and_reports_no_answer() {
        for c in [487, 603, 481] {
            let mut r = rig(Script::RingThenOnCancel(c), |_| {}).await;
            r.dial(Duration::from_millis(300)).await.unwrap();
            let o = r.outcome().await;
            assert_eq!((o.status, o.cause, o.detail), ("no-answer", 19, "ring_timeout"), "{c}");
            // A CANCEL refused with 481: the INVITE gets 64·T1 more, then rsipstack's cleanup CANCELs once more.
            assert!(r.peer.cancels() == 1 || (c == 481 && r.peer.cancels() == 2), "{c}: {}", r.peer.cancels());
        }
    }

    #[tokio::test]
    async fn a_200_after_our_cancel_is_acked_then_hung_up() {
        let mut r = rig(Script::RingThenOnCancel(200), |_| {}).await;
        r.dial(Duration::from_millis(300)).await.unwrap();
        let o = r.outcome().await;
        assert_eq!((o.connected, o.status, o.sip_code, o.detail), (false, "no-answer", 200, "ring_timeout"));
        poll_until("ACK and BYE", || r.peer.acks() == 1 && r.peer.byes_received() == 1).await;
    }

    #[tokio::test]
    async fn no_response_fails_after_timer_b() {
        let mut r = rig(Script::Silent, |_| {}).await;
        let started = tokio::time::Instant::now();
        r.dial(Duration::from_secs(10)).await.unwrap();
        let o = r.outcome().await;
        assert_eq!((o.status, o.sip_code, o.detail), ("failed", 0, "no_response"));
        assert!(started.elapsed() < Duration::from_secs(3), "64·T1 is 1.28 s: {:?}", started.elapsed());
    }

    #[tokio::test]
    async fn an_unknown_peer_fails_the_dial_without_an_invite() {
        let mut r = rig(Script::Reject(486), |_| {}).await;
        assert!(r.placer.dial(r.request("SIP/123@nowhere", Duration::from_secs(5))).await.is_err());
        assert!(r.placer.dial(r.request("Local/123@x", Duration::from_secs(5))).await.is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(r.peer.invites().is_empty());
        assert!(r.outcomes.try_recv().is_err(), "done is not called for a call never dialed");
    }

    #[tokio::test]
    async fn no_free_rtp_port_fails_the_dial_without_an_invite() {
        let mut r = rig(Script::Silent, |c| c.rtp_port_max = c.rtp_port_min + 2).await;
        r.dial(Duration::from_secs(10)).await.unwrap();
        let err = r.dial(Duration::from_secs(10)).await.unwrap_err();
        assert!(format!("{err:#}").contains("RTP port"), "{err:#}");
        poll_until("the first INVITE", || r.peer.invites().len() == 1).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(r.peer.invites().len(), 1);
        let _ = r.outcome().await; // the first call's Timer B frees the port
        r.dial(Duration::from_secs(10)).await.expect("the port is free again");
    }

    #[tokio::test]
    async fn invites_to_one_peer_respect_the_cap() {
        let r = rig(Script::Reject(486), |c| c.sip_peer_invite_rate = 5).await;
        for _ in 0..15 {
            r.dial(Duration::from_secs(5)).await.unwrap();
        }
        poll_until("15 INVITEs", || r.peer.invites().len() == 15).await;
        let t = r.peer.invite_times();
        let spread = t[14] - t[0];
        assert!(spread >= Duration::from_millis(1950), "{spread:?}");
        // after the first 5, at most 5 a second
        assert!(t[14] - t[9] >= Duration::from_millis(950), "{:?}", t[14] - t[9]);
    }

    #[tokio::test]
    async fn the_invite_on_the_wire_matches_the_golden_fixture() {
        let mut r = rig(Script::Reject(486), |_| {}).await;
        r.dial(Duration::from_secs(5)).await.unwrap();
        let _ = r.outcome().await;
        let wire = &r.peer.invites()[0];
        let port = r.peer.addr.port();
        // The fixture's addresses, for the rig's loopback ones.
        let want = std::fs::read_to_string(format!("{}/src/sip/fixtures/server225.invite", env!("CARGO_MANIFEST_DIR")))
            .unwrap()
            .replace("192.168.26.225:50660", &format!("127.0.0.1:{port}"));
        let ours = crate::sip::invite::tests::mask(wire);
        let our_addr = regex::Regex::new(r"Via: SIP/2.0/UDP ([0-9.:]+);").unwrap().captures(&ours).unwrap()[1].to_string();
        let rtp = regex::Regex::new(r"m=audio (\d+) ").unwrap().captures(&ours).unwrap()[1].to_string();
        let want = want
            .replace("192.168.26.88:5060", &our_addr)
            .replace("192.168.26.88", "127.0.0.1")
            .replace("m=audio 20000", &format!("m=audio {rtp}"));
        crate::sip::invite::tests::assert_same(&ours, &want);
        assert!(wire.contains("Content-Length: "), "the transport adds it");
        assert!(regex::Regex::new(r"(?m)^Call-ID: vaani-sip-[0-9a-f]{13}\r?$").unwrap().is_match(wire), "{wire}");
    }
}
