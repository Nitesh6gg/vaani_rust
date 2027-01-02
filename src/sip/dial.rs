//! The dialer's SIP placer: one outbound call from the INVITE to its outcome (or to the agent, once answered).

use super::SipStack;
use super::call::{Shared, discard_queued};
use super::invite::{cli10, dtmf_pt, invite_option, parse_endpoint, parse_sdp, sdp_offer};
use super::peers::Peers;
use super::status::{Final, outcome_for};
use crate::ari::outbound::{DialRequest, Done, Outcome};
use crate::callagent::{self, CallInfo, PostCall};
use crate::campaign::runner::{CallPlacer, Probe};
use crate::config::Config;
use crate::dograh::Store;
use crate::dograh::outbound::STATUS_FAILED;
use crate::metrics;
use anyhow::{Context, Result, bail};
use futures_util::future::BoxFuture;
use rsipstack::dialog::dialog::{DialogState, DialogStateReceiver};
use rsipstack::dialog::invitation::InviteAsyncResult;
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::sip::StatusCodeKind;
use std::future::Future;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;
use tokio::net::UdpSocket;

/// Places Vaani's outbound calls straight to the SIP peers (`TELEPHONY=sip`).
pub struct SipPlacer {
    shared: Arc<Shared>,
    /// Swapped whole by `reload_peers`; a dial takes its own `Arc` for the call.
    peers: RwLock<Arc<Peers>>,
}

/// One dialed call, from the INVITE on.
struct SipCall {
    id: String,
    peer: String,
    req: DialRequest,
    port_index: u16,
    socket: UdpSocket,
    dialog: InviteDialog,
    states: DialogStateReceiver,
    /// Our SDP offer, as sent: the answer to an in-dialog re-INVITE (our media never changes mid-call).
    sdp: String,
}

impl SipPlacer {
    pub fn new(stack: Arc<SipStack>, peers: Peers, cfg: Arc<Config>, store: Store, post: Arc<PostCall>) -> Arc<Self> {
        Arc::new(Self { shared: Shared::new(stack, cfg, store, post), peers: RwLock::new(Arc::new(peers)) })
    }

    /// What the peers' calls share with the dialer's (`answer`).
    pub(crate) fn shared(&self) -> Arc<Shared> {
        self.shared.clone()
    }

    /// The CPU guard: while it says overloaded, the peers' new calls are refused (the dialer stops dialing by itself).
    pub fn set_overloaded(&self, f: Probe<bool>) {
        let _ = self.shared.overloaded.set(f);
    }

    /// Re-reads `SIP_PEERS` (SIGHUP): new dials and the peers' INVITEs use the new list; calls already up are untouched.
    /// A bad file is an `Err` and the old list stays.
    // ponytail: each reload refills the peers' INVITE-rate buckets (at most one extra second's burst).
    pub fn reload_peers(&self) -> Result<usize> {
        let cfg = &self.shared.cfg;
        let peers = Peers::load(&cfg.sip_peers_path, cfg.sip_peer_invite_rate)?;
        let (count, ips) = (peers.len(), peers.ips());
        *self.peers.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(peers);
        self.shared.stack.set_invite_peers(ips.clone());
        tracing::info!(event = "sip.peers_reloaded", peers = count, ips = ?ips, "SIP_PEERS reloaded");
        Ok(count)
    }

    /// Stops dialing, CANCELs the ringing calls (each reports failed), hangs up the answered ones, and waits for every
    /// call and its Dograh record, up to `SHUTDOWN_WAIT_SECONDS`.
    pub async fn shutdown(&self) {
        let sh = &self.shared;
        sh.stopping.cancel();
        sh.tracker.close();
        let wait = sh.cfg.shutdown_wait;
        if tokio::time::timeout(wait, sh.tracker.wait()).await.is_err() {
            tracing::warn!(
                event = "shutdown.incomplete",
                waited_s = wait.as_secs(),
                records_running = metrics::POST_CALL_RUNNING.load(Relaxed),
                records_waiting = metrics::POST_CALL_WAITING.load(Relaxed),
                "shutdown: calls and records still being written after the wait; giving up on them"
            );
        }
    }

    /// Sends the INVITE and returns the call's id; the call goes on in its own task and ends with one `done`.
    /// `Err` (and no INVITE, no `done`) for a bad endpoint, an unknown peer or no free RTP port.
    async fn dial(self: &Arc<Self>, mut req: DialRequest) -> Result<String> {
        let sh = &self.shared;
        if sh.stopping.is_cancelled() {
            bail!("sip: shutting down");
        }
        let target = parse_endpoint(&req.endpoint)?;
        let peers = self.peers.read().unwrap_or_else(PoisonError::into_inner).clone();
        let Some((peer, limiter)) = peers.get(&target.peer) else {
            tracing::error!(component = "sip", event = "sip.peer_unknown", peer = %target.peer, endpoint = %req.endpoint, "no such peer in SIP_PEERS");
            bail!("sip: peer {:?} is not in SIP_PEERS", target.peer);
        };
        let waited = std::time::Instant::now();
        limiter.acquire().await;
        metrics::SIP_RATE_WAIT_SECONDS.observe(waited.elapsed().as_secs_f64());
        let (port_index, socket) = sh.bind_rtp().await?;
        let port = sh.rtp_port(port_index);
        let id = format!("vaani-sip-{:013x}", rand::random::<u64>() >> 12);
        let sdp = sdp_offer(sh.stack.local.ip(), port, rand::random::<u32>().into());
        let invite = invite_option(peer, &target, &cli10(&req.caller_id), sh.stack.local, sdp.clone())
            .map(|o| rsipstack::dialog::invitation::InviteOption { call_id: Some(id.clone()), ..o });
        let started = invite.and_then(|opt| {
            let (state_tx, states) = sh.stack.dialog_layer().new_dialog_state_channel();
            let (dialog, fut) = sh.stack.dialog_layer().do_invite_future(opt, state_tx).context("sip: INVITE")?;
            Ok((dialog, fut, states))
        });
        let (dialog, fut, states) = match started {
            Ok(v) => v,
            Err(e) => {
                sh.free_port(port_index);
                return Err(e);
            }
        };
        metrics::sip_invite(&target.peer);
        crate::telemetry::start_call(&id, &[("direction", "outbound".to_string())], Some(req.run_id));
        tracing::info!(call_id = %id, component = "sip", event = "sip.invite", peer = %target.peer, number = %target.number, run_id = req.run_id, rtp_port = port, "INVITE sent");
        let done = std::mem::replace(&mut req.done, Box::new(|_| {}));
        let call = SipCall { id: id.clone(), peer: target.peer.clone(), req, port_index, socket, dialog, states, sdp };
        let me = self.clone();
        sh.tracker.spawn(async move { me.run(call, fut, done).await });
        Ok(id)
    }

    /// The call from the INVITE to its final response: ring timeout (CANCEL), early media, the outcome.
    async fn run(self: Arc<Self>, mut call: SipCall, invite: impl Future<Output = InviteAsyncResult>, done: Done) {
        let id = call.id.clone();
        let sh = self.shared.clone();
        let t1x64 = sh.stack.t1 * 64;
        tokio::pin!(invite);
        let ring = tokio::time::sleep(call.req.ring_timeout);
        tokio::pin!(ring);
        // After our CANCEL the INVITE gets at most 64·T1 more to end (RFC 3261 9.1), whatever the peer does.
        let give_up = tokio::time::sleep(Duration::from_secs(86400));
        tokio::pin!(give_up);
        let mut cancelled = false;
        let mut early_media = false;
        let span = crate::telemetry::dial_span(&id, &call.peer);
        let result = loop {
            tokio::select! {
                // The final response first: a 200 ready together with the ring timer is an answer, not a ring timeout.
                biased;
                r = &mut invite => break Some(r),
                why = async { tokio::select! { _ = &mut ring => "ring_timeout", _ = sh.stopping.cancelled() => "shutdown" } }, if !cancelled => {
                    cancelled = true;
                    tracing::info!(call_id = %id, component = "sip", event = "sip.cancel", why, ring_timeout_s = call.req.ring_timeout.as_secs(), "CANCEL");
                    let d = call.dialog.clone();
                    tokio::spawn(async move { d.cancel().await });
                    give_up.as_mut().reset(tokio::time::Instant::now() + t1x64);
                }
                _ = &mut give_up, if cancelled => break None,
                Some(st) = call.states.recv() => {
                    if let DialogState::Early(_, resp) = st
                        && !early_media
                        && !resp.body.is_empty()
                    {
                        tracing::info!(call_id = %id, component = "sip", event = "sip.early_media", code = u16::from(resp.status_code.clone()), "early media");
                        early_media = true;
                    }
                }
            }
        };
        if let Some(Err(e)) = &result {
            tracing::debug!(call_id = %id, component = "sip", error = %e, "INVITE ended without a response");
        }
        let code = match &result {
            Some(Ok((_, Some(resp)))) if !(u16::from(resp.status_code.clone()) == 408 && !has_to_tag(resp)) => {
                u16::from(resp.status_code.clone()).to_string()
            }
            _ => "timeout".to_string(),
        };
        metrics::sip_response(&call.peer, &code);
        if let Some(sp) = span {
            sp.end(&code);
        }
        let outcome = match result {
            Some(Ok((_, Some(resp)))) if resp.status_code.kind() == StatusCodeKind::Successful && !cancelled => {
                let answer = String::from_utf8_lossy(&resp.body).into_owned();
                return self.run_answered(call, &answer, done).await;
            }
            // A 200 after our CANCEL: rsipstack ACKs and BYEs it itself when the CANCEL went out first (the dialog is then
            // terminated). When the 200 was processed before the CANCEL (which then did nothing), the dialog is up with
            // the callee on the line: hang it up here. Either way the call is a no-answer.
            Some(Ok((_, Some(resp)))) if resp.status_code.kind() == StatusCodeKind::Successful => {
                if !matches!(call.dialog.state(), DialogState::Terminated(..)) {
                    tracing::info!(call_id = %id, component = "sip", event = "sip.bye", who = "vaani", "answered as we cancelled: BYE");
                    let _ = call.dialog.hangup().await;
                }
                sh.stack.dialog_layer().remove_dialog(&call.dialog.id());
                outcome_for(Final::Code(200), true)
            }
            // Timer B (no final response in 64·T1) comes back as a 408 rsipstack makes itself, without the To tag every
            // real final response carries.
            Some(Ok((_, Some(resp)))) if u16::from(resp.status_code.clone()) == 408 && !has_to_tag(&resp) => {
                outcome_for(Final::NoResponse, cancelled)
            }
            Some(Ok((_, Some(resp)))) => outcome_for(Final::Code(resp.status_code.into()), cancelled),
            Some(Ok((_, None))) | Some(Err(_)) | None => outcome_for(Final::NoResponse, cancelled),
        };
        // A call CANCELled at shutdown is a failure (to retry), not the callee's no-answer, as over ARI.
        let outcome = if sh.stopping.is_cancelled() { Outcome::unanswered(STATUS_FAILED, 0) } else { outcome };
        tracing::info!(call_id = %id, component = "sip", event = "sip.failed", sip_code = outcome.sip_code, cause = outcome.cause,
            status = outcome.status, detail = outcome.detail, "call not answered");
        sh.free_port(call.port_index);
        crate::telemetry::end_call(&id);
        crate::telemetry::forget_call(&id);
        done(outcome);
    }

    /// The callee answered: the agent runs the call on the dialer's run, then its record is written.
    async fn run_answered(self: Arc<Self>, call: SipCall, answer_sdp: &str, done: Done) {
        let sh = &self.shared;
        // (`SipCall` isn't `Sync`: its parts are used one by one.)
        let SipCall { id, peer: _, req, port_index, socket, dialog, states, sdp } = call;
        // Early media (the 183's RTP) must never reach the agent: drop what is queued now, at the 200. What the callee
        // says from here on ("Hello?") waits on the socket while the agent is prepared, and is heard.
        let discarded = discard_queued(&socket);
        tracing::info!(call_id = %id, component = "sip", event = "sip.answered", run_id = req.run_id, early_discarded = discarded, "call answered");
        let info = CallInfo {
            id: id.clone(),
            caller_number: req.caller_id.clone(),
            called_number: req.called.clone(),
            direction: "outbound",
            workflow_id: Some(req.workflow_id),
            run_id: Some(req.run_id),
            variables: req.variables,
        };
        let mut live = sh.live(id.clone(), info, port_index, dialog, states, sdp);
        // SIP_DTMF: our offer lists telephone-event (101); the type the peer's answer gives it is the call's.
        live.dtmf_pt = if sh.cfg.sip_dtmf { dtmf_pt(answer_sdp) } else { None };
        let ready = match parse_sdp(answer_sdp) {
            Ok(media) => callagent::prepare(&sh.cfg, &sh.store, &live.info, &live.cancel).await.map(|p| (media, p)),
            Err(e) => Err(e),
        };
        let ((remote, codec), prepared) = match ready {
            Ok(v) if !live.cancel.is_cancelled() => v,
            other => {
                if let Err(e) = other {
                    tracing::error!(call_id = %id, component = "sip", event = "call.setup_failed", error = %format!("{e:#}"), "answered, but the agent can't start; hanging up");
                }
                sh.end(&live).await;
                crate::telemetry::end_call(&id);
                crate::telemetry::forget_call(&id);
                return done(Outcome::unanswered(STATUS_FAILED, 0));
            }
        };
        sh.run_live(live, socket, remote, codec, prepared, move |end| done(Outcome::after(end))).await;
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
        run_id: i64,
    }

    async fn rig(script: Script, tweak: impl FnOnce(&mut Config)) -> Rig {
        rig_on(script, Store::unreachable(), tweak).await
    }

    async fn rig_on(script: Script, store: Store, tweak: impl FnOnce(&mut Config)) -> Rig {
        let peer = TestPeer::start(script).await;
        let mut cfg = Config::for_test("postgres://unused@127.0.0.1:1/x");
        cfg.telephony = crate::config::Telephony::Sip;
        cfg.sip_bind = "127.0.0.1:0".parse().unwrap();
        cfg.sip_public_ip = Some("127.0.0.1".parse().unwrap());
        // Each rig its own range (random ranges collided in the full suite), below the AudioSocket tests' ports.
        static NEXT_RANGE: AtomicUsize = AtomicUsize::new(0);
        cfg.rtp_port_min = 10000 + (NEXT_RANGE.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 300) as u16 * 64;
        cfg.rtp_port_max = cfg.rtp_port_min + 64;
        tweak(&mut cfg);
        let cfg = Arc::new(cfg);
        let stack = SipStack::start_with_t1(cfg.clone(), Duration::from_millis(20), CancellationToken::new()).await.unwrap();
        let json = format!(r#"{{"p": {{"host": "127.0.0.1", "port": {}}}}}"#, peer.addr.port());
        let peers = Peers::from_json(&json, cfg.sip_peer_invite_rate).unwrap();
        let post = Arc::new(PostCall::new(cfg.clone(), store.clone()));
        let placer = SipPlacer::new(stack, peers, cfg, store, post);
        let (tx, outcomes) = mpsc::unbounded_channel();
        Rig { peer, placer, outcomes, tx, run_id: 1 }
    }

    impl Rig {
        fn request(&self, endpoint: &str, ring_timeout: Duration) -> DialRequest {
            let tx = self.tx.clone();
            DialRequest {
                endpoint: endpoint.into(),
                caller_id: r#""7313744524" <+917313744524>"#.into(),
                called: "+919876543210".into(),
                ring_timeout,
                workflow_id: 42,
                run_id: self.run_id,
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

    /// The value of one series in the /metrics page (0 if it isn't there).
    fn series(name: &str) -> f64 {
        let m = metrics::render();
        m.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok()).unwrap_or(0.0)
    }

    #[tokio::test]
    async fn invites_and_responses_are_counted_per_peer() {
        let (invites, busy, waits) = (
            series(r#"vaani_sip_invites_total{peer="p"}"#),
            series(r#"vaani_sip_responses_total{peer="p",code="486"}"#),
            series("vaani_sip_rate_wait_seconds_count"),
        );
        let mut r = rig(Script::Reject(486), |_| {}).await;
        r.dial(Duration::from_secs(5)).await.unwrap();
        r.outcome().await;
        assert!(series(r#"vaani_sip_invites_total{peer="p"}"#) >= invites + 1.0);
        assert!(series(r#"vaani_sip_responses_total{peer="p",code="486"}"#) >= busy + 1.0);
        assert!(series("vaani_sip_rate_wait_seconds_count") >= waits + 1.0);
    }

    #[tokio::test]
    async fn shutdown_cancels_a_ringing_call_and_reports_it_failed() {
        let mut r = rig(Script::RingThenOnCancel(487), |_| {}).await;
        r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the INVITE", || r.peer.invites().len() == 1).await;
        let placer = r.placer.clone();
        let stopped = tokio::spawn(async move { placer.shutdown().await });
        assert_eq!(r.outcome().await, Outcome::unanswered(STATUS_FAILED, 0));
        assert_eq!(r.peer.cancels(), 1);
        assert_released(&r).await;
        tokio::time::timeout(Duration::from_secs(5), stopped).await.expect("shutdown waits only for its calls").unwrap();
        assert!(r.placer.dial(r.request("SIP/9876543210@p", Duration::from_secs(5))).await.is_err(), "no dials after shutdown");
    }

    /// Nothing of a call is left behind once its outcome is in: its RTP port and its dialog.
    async fn assert_released(r: &Rig) {
        poll_until("ports and dialogs released", || r.placer.shared.ports.in_use() == 0 && r.placer.shared.stack.dialog_layer().is_empty())
            .await;
    }

    /// The ring timeout racing the callee's 200: whichever wins, a callee who answered is hung up (every 200 ACKed
    /// gets a BYE), the call reports no-answer, and nothing is left behind.
    #[tokio::test]
    async fn a_200_racing_the_ring_timeout_is_always_hung_up() {
        let mut r = rig(Script::AnswerAfter(Duration::from_millis(50)), |_| {}).await;
        let n = 20;
        for _ in 0..n {
            r.placer.dial(r.request("SIP/9876543210@p", Duration::from_millis(100))).await.unwrap();
        }
        poll_until("the 183s", || r.peer.invites().len() == n).await;
        // Stall the runtime past both the peer's 200 and our ring timeout, so each call wakes to both at once: the
        // order its 200 and its timer are seen in is then up to the scheduler, call by call.
        std::thread::sleep(Duration::from_millis(300));
        // (A 200 that beats the timer is answered; with no Dograh here, its agent can't start and it ends as failed.)
        for _ in 0..n {
            let o = tokio::time::timeout(Duration::from_secs(5), r.outcomes.recv()).await.expect("no outcome").unwrap();
            assert!(["no-answer", "failed"].contains(&o.status), "{o:?}");
        }
        assert_released(&r).await;
        poll_until("a BYE for every 200 ACKed", || r.peer.acks() > 0 && r.peer.byes_received() == r.peer.acks()).await;
    }

    #[tokio::test]
    async fn each_rejection_reports_its_status_once() {
        for (code, status) in [
            (480, "unavailable"),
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
            assert_released(&r).await;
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
            assert_released(&r).await;
        }
    }

    #[tokio::test]
    async fn a_200_after_our_cancel_is_acked_then_hung_up() {
        let mut r = rig(Script::RingThenOnCancel(200), |_| {}).await;
        r.dial(Duration::from_millis(300)).await.unwrap();
        let o = r.outcome().await;
        assert_eq!((o.connected, o.status, o.sip_code, o.detail), (false, "no-answer", 200, "ring_timeout"));
        poll_until("ACK and BYE", || r.peer.acks() == 1 && r.peer.byes_received() == 1).await;
        assert_released(&r).await;
    }

    #[tokio::test]
    async fn no_response_fails_after_timer_b() {
        let mut r = rig(Script::Silent, |_| {}).await;
        let started = tokio::time::Instant::now();
        r.dial(Duration::from_secs(10)).await.unwrap();
        let o = r.outcome().await;
        assert_eq!((o.status, o.sip_code, o.detail), ("failed", 0, "no_response"));
        assert!(started.elapsed() < Duration::from_secs(3), "64·T1 is 1.28 s: {:?}", started.elapsed());
        assert_released(&r).await;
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
    async fn a_reload_adds_peers_and_a_bad_file_keeps_the_old_list() {
        let path = std::env::temp_dir().join(format!("vaani-peers-{}.json", rand::random::<u32>()));
        let p = path.to_string_lossy().into_owned();
        let r = rig(Script::Silent, |c| c.sip_peers_path = p).await;
        assert!(r.placer.dial(r.request("SIP/123@p2", Duration::from_secs(5))).await.is_err(), "p2 is not a peer yet");

        let port = r.peer.addr.port();
        std::fs::write(
            &path,
            format!(r#"{{"p": {{"host": "127.0.0.1", "port": {port}}}, "p2": {{"host": "127.0.0.1", "port": {port}}}}}"#),
        )
        .unwrap();
        assert_eq!(r.placer.reload_peers().unwrap(), 2);
        r.placer.dial(r.request("SIP/123@p2", Duration::from_secs(5))).await.expect("p2 after the reload");
        poll_until("p2's INVITE", || r.peer.invites().len() == 1).await;

        std::fs::write(&path, "{ not json").unwrap();
        assert!(r.placer.reload_peers().is_err());
        r.placer.dial(r.request("SIP/124@p2", Duration::from_secs(5))).await.expect("a bad file keeps p2");
        poll_until("the second INVITE", || r.peer.invites().len() == 2).await;
        let _ = std::fs::remove_file(&path);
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

    // ---- An answered call (Task 10) ----

    use crate::dograh::campaign::{Campaign, QueuedRun};
    use crate::sip::testcaller::{AgentEnv, agent_env};
    use crate::testkit::logs;
    use std::sync::atomic::AtomicUsize;

    struct Answered {
        r: Rig,
        store: Store,
        run: i64,
        _env: AgentEnv,
        llm_reqs: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    }

    /// Workflow 42 (org 3) greeting through the mock LLM and Sarvam, its run created as the dialer does, and a rig whose
    /// calls use them. `None` without DOGRAH_TEST_DB_URL.
    async fn answered(schema: &str, script: Script, tts_frames: usize, wf_config: &str) -> Option<Answered> {
        answered_with(schema, script, tts_frames, wf_config, |_| {}).await
    }

    async fn answered_with(
        schema: &str,
        script: Script,
        tts_frames: usize,
        wf_config: &str,
        tweak: impl FnOnce(&mut Config),
    ) -> Option<Answered> {
        let env = agent_env(schema, tts_frames, wf_config).await?;
        let store = env.store.clone();
        let run = store
            .create_outbound_run(&Campaign { workflow_id: 42, ..Default::default() }, &QueuedRun::default(), "+919876543210", "7313744524")
            .await
            .unwrap();
        let mut r = rig_on(script, store.clone(), |c| {
            env.apply(c);
            tweak(c);
        })
        .await;
        r.run_id = run;
        let llm_reqs = env.llm_reqs.clone();
        Some(Answered { r, store, run, _env: env, llm_reqs })
    }

    impl Answered {
        async fn run_row(&self) -> (String, bool) {
            let db = self.store.db().await.unwrap();
            let row =
                db.query_one("SELECT state, COALESCE(is_completed, false) FROM workflow_runs WHERE id = $1", &[&self.run]).await.unwrap();
            (row.get(0), row.get(1))
        }

        async fn wait_completed(&self) {
            for _ in 0..200 {
                if self.run_row().await.1 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("the run was never completed");
        }
    }

    const ANSWER: Script = Script::Answer { early_media: false, retransmit_200: 0, bye_after: None };

    #[tokio::test]
    async fn an_answered_call_hears_the_agent_and_is_recorded() {
        let Some(mut a) = answered("t_sip_answered", ANSWER, 10, "{}").await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        poll_until("the agent's RTP", || a.r.peer.rtp_received() > 10).await;
        poll_until("the greeting", || !a.llm_reqs.lock().unwrap().is_empty()).await;
        assert_eq!(a.run_row().await.0, "running", "the dialer's run, not a new one");
        assert!(metrics::CALLS_ACTIVE.load(std::sync::atomic::Ordering::Relaxed) >= 1, "vaani_calls_active");
        assert!(metrics::MEDIA_PORTS_IN_USE.load(std::sync::atomic::Ordering::Relaxed) >= 1, "vaani_media_ports_in_use");
        let read_before = metrics::RTP_PACKETS_IN.load(std::sync::atomic::Ordering::Relaxed);
        a.r.peer.send_rtp_tone(25).await;
        // The BYE only once the engine has read the tone (RTP and SIP are separate sockets: a BYE sent at once could be
        // handled first). Other tests' calls also count here, so this can only let the BYE go early, never hang.
        poll_until("the tone read", || metrics::RTP_PACKETS_IN.load(std::sync::atomic::Ordering::Relaxed) >= read_before + 25).await;
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        assert_eq!(a.r.outcome().await, Outcome::connected());
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "peer");
        let summary = logs::wait_for(&id, "call.summary").await;
        assert!(summary["packets_in"].parse::<u64>().unwrap() >= 20, "{summary:?}");
        let rtp = logs::wait_for(&id, "rtp.summary").await;
        let counts = [&rtp["gaps"], &rtp["dropped_pt"], &rtp["malformed"], &rtp["dropped_source"]].map(String::as_str);
        assert_eq!(counts, ["0"; 4], "{rtp:?}");
        a.wait_completed().await;
        assert_released(&a.r).await;
    }

    #[tokio::test]
    async fn the_peers_bye_ends_the_call_within_a_tick() {
        // 500 frames: the agent is mid-reply (10 s of speech) when the BYE comes.
        let Some(mut a) = answered("t_sip_bye_mid_reply", ANSWER, 500, "{}").await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the agent speaking", || a.r.peer.rtp_received() > 25).await;
        // Our RTP never stops while the call is up (agent audio or silence, every 20 ms), so the last packet the peer gets
        // marks the end of the call's media, to the packet.
        let bye_sent = tokio::time::Instant::now();
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "peer");
        assert_eq!(a.r.outcome().await, Outcome::connected());
        let rtp_after_bye = a.r.peer.last_rtp_at().unwrap().saturating_duration_since(bye_sent);
        assert!(rtp_after_bye <= Duration::from_millis(40), "our RTP went on {rtp_after_bye:?} after the BYE (one tick is 20 ms)");
        logs::wait_for(&id, "call.summary").await;
        a.wait_completed().await;
    }

    #[tokio::test]
    async fn the_agents_hangup_sends_bye() {
        // The workflow's 2 s limit: the agent ends the call itself.
        let Some(mut a) = answered("t_sip_agent_hangup", ANSWER, 10, r#"{"max_call_duration": 2}"#).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        for _ in 0..800 {
            if a.r.peer.byes_received() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(a.r.peer.byes_received(), 1);
        assert_eq!(a.r.outcome().await, Outcome::connected());
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "agent");
        a.wait_completed().await;
    }

    #[tokio::test]
    async fn a_sip_call_runs_through_shards_and_sends_rtp() {
        let Some(mut a) = answered_with("t_sip_shards", ANSWER, 10, "{}", |c| c.media_shards = 2).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let shard_ticks = metrics::SHARD_TICK_MS.count();
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the agent's RTP", || a.r.peer.rtp_received() > 10).await;
        poll_until("the greeting", || !a.llm_reqs.lock().unwrap().is_empty()).await;
        // A shard's tick sends every 20 ms, agent audio or silence: about 20 packets in 400 ms.
        let before = a.r.peer.rtp_received();
        tokio::time::sleep(Duration::from_millis(400)).await;
        let n = a.r.peer.rtp_received() - before;
        assert!((14..=26).contains(&n), "{n} RTP packets in 400 ms through a shard");
        assert!(metrics::SHARD_TICK_MS.count() > shard_ticks, "the call was stepped by a shard (MEDIA_SHARDS=2)");
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        assert_eq!(a.r.outcome().await, Outcome::connected());
        let summary = logs::wait_for(&id, "call.summary").await;
        assert_eq!(summary["disposition"], "user_hangup", "{summary:?}");
        a.wait_completed().await;
        assert_released(&a.r).await;
    }

    #[tokio::test]
    async fn a_panicking_sip_call_still_sends_bye_and_frees_its_port() {
        let Some(mut a) = answered_with("t_sip_shard_panic", ANSWER, 10, "{}", |c| c.media_shards = 2).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the agent's RTP", || a.r.peer.rtp_received() > 5).await;
        *crate::agent::handler::PANIC_CALL.lock().unwrap() = Some(id.clone());
        poll_until("our BYE", || a.r.peer.byes_received() == 1).await;
        assert_eq!(a.r.outcome().await, Outcome::connected());
        let summary = logs::wait_for(&id, "call.summary").await;
        assert_eq!(summary["disposition"], "agent_error", "{summary:?}");
        let panic =
            logs::of(&id).into_iter().find(|l| l.get("event").map(String::as_str) == Some("agent.panic")).expect("agent.panic logged");
        assert!(panic.contains_key("shard"), "the shard caught it, not a task of the call's own: {panic:?}");
        a.wait_completed().await;
        assert_released(&a.r).await;
    }

    #[tokio::test]
    async fn early_media_never_reaches_the_agent() {
        let script = Script::Answer { early_media: true, retransmit_200: 0, bye_after: Some(Duration::from_secs(1)) };
        let Some(mut a) = answered("t_sip_early_media", script, 10, "{}").await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the INVITE", || a.r.peer.invites().len() == 1).await;
        a.r.peer.send_rtp_tone(5).await; // during the 183, before the 200
        assert_eq!(a.r.outcome().await, Outcome::connected());
        let summary = logs::wait_for(&id, "call.summary").await;
        assert_eq!(summary["packets_in"], "0", "the caller's early audio reached the agent: {summary:?}");
        assert!(logs::of(&id).iter().any(|l| l.get("event").map(String::as_str) == Some("sip.early_media")));
    }

    /// What the callee says right after answering ("Hello?"), while the agent is still being prepared, is heard:
    /// only audio from before the 200 is early media.
    #[tokio::test]
    async fn the_callees_first_words_after_the_200_are_heard() {
        // The STT opens 300 ms after it is asked (a real Sarvam handshake is about that): the callee's "Hello?" lands then.
        let slow = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_url = format!("ws://{}/ws", slow.local_addr().unwrap());
        let target = Arc::new(std::sync::Mutex::new(String::new()));
        let t = target.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = slow.accept().await {
                let to = t.lock().unwrap().clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    let mut s = tokio::net::TcpStream::connect(to).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut c, &mut s).await;
                });
            }
        });
        let script = Script::Answer { early_media: false, retransmit_200: 0, bye_after: Some(Duration::from_secs(1)) };
        let Some(mut a) = answered_with("t_sip_first_words", script, 10, "{}", |c| {
            *target.lock().unwrap() = c.stt_ws_url.trim_start_matches("ws://").trim_end_matches("/ws").to_string();
            c.stt_ws_url = slow_url;
        })
        .await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        a.r.peer.send_rtp_tone(25).await;
        assert_eq!(a.r.outcome().await, Outcome::connected());
        let summary = logs::wait_for(&id, "call.summary").await;
        assert_eq!(summary["packets_in"], "25", "the callee's first words were dropped: {summary:?}");
    }

    #[tokio::test]
    async fn every_retransmitted_200_is_acked() {
        // No database: the agent can't start, so the call is hung up as failed; the 200s are ACKed all the same.
        let mut r = rig(Script::Answer { early_media: false, retransmit_200: 5, bye_after: None }, |_| {}).await;
        r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("six ACKs", || r.peer.acks() == 6).await;
        let o = r.outcome().await;
        assert_eq!((o.connected, o.status), (false, "failed"), "the agent never started");
        poll_until("our BYE", || r.peer.byes_received() == 1).await;
        assert_released(&r).await;
    }

    /// MAX_CALL_DURATION_SECONDS bounds a SIP call even when its BYE is lost: the call ends at the limit, as over
    /// ARI, and the BYE is retried rather than given up.
    #[tokio::test]
    async fn max_call_duration_ends_the_call_even_when_the_bye_is_lost() {
        let Some(mut a) = answered_with("t_sip_max_duration", ANSWER, 10, "{}", |c| c.max_call_duration = Duration::from_secs(1)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        a.r.peer.ignore_byes();
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        let answered = tokio::time::Instant::now();
        let o = tokio::time::timeout(Duration::from_secs(10), a.r.outcomes.recv()).await.expect("no outcome").unwrap();
        assert_eq!(o, Outcome::connected());
        let took = answered.elapsed();
        assert!(took < Duration::from_millis(1800), "the call outlived MAX_CALL_DURATION_SECONDS=1 by {took:?}");
        poll_until("the BYE retried", || a.r.peer.byes_received() >= 2).await;
        a.wait_completed().await;
    }

    #[tokio::test]
    async fn in_dialog_requests_get_200() {
        let Some(mut a) = answered("t_sip_in_dialog", ANSWER, 10, "{}").await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        // Our media hasn't changed: an offer (a re-INVITE, an UPDATE with SDP) is answered with our offer as it was, o= line
        // (session id, version) and all (RFC 3264 8); an UPDATE or OPTIONS without one gets a bare 200 (RFC 3311).
        let offer = a.r.peer.invites()[0].split("\r\n\r\n").nth(1).unwrap().to_string();
        assert_eq!(a.r.peer.send_in_dialog("INVITE").await, 200);
        assert_eq!(a.r.peer.last_answer(), offer, "re-INVITE");
        assert_eq!(a.r.peer.send_update_with_offer().await, 200);
        assert_eq!(a.r.peer.last_answer(), offer, "UPDATE with an offer");
        for m in ["UPDATE", "OPTIONS"] {
            assert_eq!(a.r.peer.send_in_dialog(m).await, 200, "{m}");
            assert_eq!(a.r.peer.last_answer(), "", "{m} without an offer");
        }
        assert!(a.r.outcomes.try_recv().is_err(), "the call goes on");
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        assert_eq!(a.r.outcome().await, Outcome::connected());
    }

    /// A peer that sends no RTP while the caller is quiet (silence suppression, as .230 does) but answers our OPTIONS
    /// keeps its call: no packets for MEDIA_DEAD_TIMEOUT_SECONDS only asks the peer, it never hangs up by itself.
    #[tokio::test]
    async fn a_quiet_peer_that_answers_options_keeps_its_call() {
        let Some(mut a) = answered_with("t_sip_quiet_alive", ANSWER, 10, "{}", |c| c.media_dead_timeout = Duration::from_millis(500)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        poll_until("three OPTIONS", || a.r.peer.options_received() >= 3).await;
        assert!(a.r.outcomes.try_recv().is_err(), "the call ended while the peer was answering");
        assert_eq!(a.r.peer.byes_received(), 0);
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        assert_eq!(a.r.outcome().await, Outcome::connected());
    }

    /// A peer that stops answering (crashed, cut off) is gone: its call ends after one unanswered OPTIONS.
    #[tokio::test]
    async fn a_quiet_peer_that_never_answers_options_is_hung_up() {
        let Some(mut a) = answered_with("t_sip_quiet_gone", ANSWER, 10, "{}", |c| c.media_dead_timeout = Duration::from_millis(500)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        a.r.peer.options_reply(None);
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        let o = tokio::time::timeout(Duration::from_secs(10), a.r.outcomes.recv()).await.expect("the call never ended").unwrap();
        assert_eq!(o, Outcome::connected());
        // rsipstack's own 408 when its retransmissions went unanswered, or ours ("none") when the wait ran out first.
        let answer = logs::wait_for(&id, "sip.peer_gone").await["answer"].clone();
        assert!(answer == "408" || answer == "none", "{answer}");
        a.wait_completed().await;
    }

    /// 481 to our OPTIONS: the peer no longer has the call (it lost our dialog). Ends at once.
    #[tokio::test]
    async fn a_481_to_our_options_ends_the_call() {
        let Some(mut a) = answered_with("t_sip_quiet_481", ANSWER, 10, "{}", |c| c.media_dead_timeout = Duration::from_millis(500)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        a.r.peer.options_reply(Some(481));
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        let o = tokio::time::timeout(Duration::from_secs(5), a.r.outcomes.recv()).await.expect("the call never ended").unwrap();
        assert_eq!(o, Outcome::connected());
        assert_eq!(logs::wait_for(&id, "sip.peer_gone").await["answer"], "481");
    }

    /// A callee whose audio never reaches us (no RTP at all, the peer still answering for the call) is dead air: the agent
    /// ends the call, and the outcome says so for the dialer to retry the contact.
    #[tokio::test]
    async fn a_dead_air_call_reports_its_end_reason() {
        let Some(mut a) = answered_with("t_sip_dead_air", ANSWER, 10, "{}", |c| c.no_caller_audio = Duration::from_millis(300)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        logs::wait_for(&id, "sip.answered").await;
        let o = tokio::time::timeout(Duration::from_secs(5), a.r.outcomes.recv()).await.expect("the call never ended").unwrap();
        assert_eq!(o, Outcome { status: "no_caller_audio", ..Outcome::connected() });
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "agent");
    }

    /// AMD on, and the workflow's Dograh "Voicemail Detection" on: a carrier's announcement ends the call (BYE from
    /// the agent), reported with its status for the dialer to retry as unanswered.
    #[tokio::test]
    async fn a_carrier_announcement_ends_the_call_with_its_status() {
        use crate::agent::amd::{Amd, AmdMode};
        let amd = Amd { mode: AmdMode::On, window: Duration::from_secs(12), act: false, llm: None };
        let Some(mut a) =
            answered_with("t_sip_amd", ANSWER, 10, r#"{"voicemail_detection": {"enabled": true}}"#, |c| c.amd = Some(amd)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the agent's first reply", || !a.llm_reqs.lock().unwrap().is_empty()).await;
        a._env.stt.send(r#"{"type":"data","data":{"transcript":"आप जिस नंबर पर कॉल कर रहे हैं वह अभी बंद है"}}"#.into()).unwrap();
        let o = tokio::time::timeout(Duration::from_secs(5), a.r.outcomes.recv()).await.expect("the call never ended").unwrap();
        assert_eq!(o, Outcome { status: "carrier_announcement", ..Outcome::connected() });
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "agent");
        assert_eq!(logs::wait_for(&id, "amd.verdict").await["kind"], "announcement");
    }

    #[tokio::test]
    async fn keys_pressed_on_a_dialled_call_are_logged() {
        let Some(a) = answered_with("t_sip_dtmf", ANSWER, 10, "{}", |c| c.sip_dtmf = true).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the agent's RTP", || a.r.peer.rtp_received() > 10).await;
        a.r.peer.send_rtp_dtmf("42").await;
        let keys = || -> String {
            logs::of(&id).iter().filter(|l| l.get("event").map(String::as_str) == Some("dtmf.key")).map(|l| l["digit"].clone()).collect()
        };
        poll_until("the keys", || keys() == "42").await;
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        a.wait_completed().await;
        assert_released(&a.r).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_sip_call_runs_with_shard_receive() {
        let Some(mut a) = answered_with("t_sip_receive", ANSWER, 10, "{}", |c| {
            c.media_shards = 2;
            c.shard_receive = true;
            c.rtp_measure = true;
        })
        .await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let id = a.r.dial(Duration::from_secs(30)).await.unwrap();
        poll_until("the agent's RTP", || a.r.peer.rtp_received() > 10).await;
        poll_until("the greeting", || !a.llm_reqs.lock().unwrap().is_empty()).await;
        let before = a.r.peer.rtp_received();
        tokio::time::sleep(Duration::from_millis(400)).await;
        let n = a.r.peer.rtp_received() - before;
        assert!((14..=26).contains(&n), "{n} RTP packets in 400 ms with shard receive");
        // RTP both ways: the shard reads the peer's tone from the socket.
        let read_before = metrics::RTP_PACKETS_IN.load(std::sync::atomic::Ordering::Relaxed);
        a.r.peer.send_rtp_tone(25).await;
        poll_until("the tone read", || metrics::RTP_PACKETS_IN.load(std::sync::atomic::Ordering::Relaxed) >= read_before + 25).await;
        assert_eq!(a.r.peer.send_in_dialog("BYE").await, 200);
        assert_eq!(a.r.outcome().await, Outcome::connected());
        let summary = logs::wait_for(&id, "call.summary").await;
        assert_eq!(summary["disposition"], "user_hangup", "{summary:?}");
        let rtp = logs::wait_for(&id, "rtp.summary").await;
        assert_eq!(rtp.get("times").map(String::as_str), Some("kernel"), "the kernel's receive times: {rtp:?}");
        a.wait_completed().await;
        assert_released(&a.r).await;
    }
}
