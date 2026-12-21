//! The dialer's SIP placer: one outbound call from the INVITE to its outcome (or to the agent, once answered).

use super::SipStack;
use super::invite::{cli10, invite_option, parse_answer, parse_endpoint, sdp_offer};
use super::media;
use super::peers::Peers;
use super::status::{Final, outcome_for};
use crate::agent::handler;
use crate::ari::outbound::{DialRequest, Done, Outcome};
use crate::callagent::{self, CallEnd, CallInfo, PostCall, log_summary};
use crate::campaign::runner::CallPlacer;
use crate::config::Config;
use crate::dograh::Store;
use crate::dograh::outbound::STATUS_FAILED;
use crate::media::ports::PortAllocator;
use crate::metrics;
use anyhow::{Context, Result, bail};
use futures_util::future::BoxFuture;
use rsipstack::dialog::dialog::{DialogState, DialogStateReceiver, TerminatedReason};
use rsipstack::dialog::invitation::InviteAsyncResult;
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::sip::StatusCodeKind;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// After the workflow's max duration, how long the agent's own goodbye may take before the call is torn down (as ARI's).
const BACKSTOP_GRACE: Duration = Duration::from_secs(60);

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
    /// Cancelled by `shutdown`: no new dials, ringing calls are CANCELled, answered ones hung up.
    stopping: CancellationToken,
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
        let ports = PortAllocator::new(0, (cfg.rtp_port_max.saturating_sub(cfg.rtp_port_min) / 2).max(1));
        Arc::new(Self { stack, peers, cfg, store, post, ports, tracker: TaskTracker::new(), stopping: CancellationToken::new() })
    }

    /// Stops dialing, CANCELs the ringing calls (each reports failed), hangs up the answered ones, and waits for every
    /// call and its Dograh record, up to `SHUTDOWN_WAIT_SECONDS`.
    pub async fn shutdown(&self) {
        self.stopping.cancel();
        self.tracker.close();
        let wait = self.cfg.shutdown_wait;
        if tokio::time::timeout(wait, self.tracker.wait()).await.is_err() {
            tracing::warn!(
                event = "shutdown.incomplete",
                waited_s = wait.as_secs(),
                records_running = metrics::POST_CALL_RUNNING.load(Relaxed),
                records_waiting = metrics::POST_CALL_WAITING.load(Relaxed),
                "shutdown: calls and records still being written after the wait; giving up on them"
            );
        }
    }

    fn free_port(&self, index: u16) {
        self.ports.free(index);
        metrics::MEDIA_PORTS_IN_USE.fetch_sub(1, Relaxed);
    }

    fn rtp_port(&self, index: u16) -> u16 {
        self.cfg.rtp_port_min + 2 * index
    }

    /// Sends the INVITE and returns the call's id; the call goes on in its own task and ends with one `done`.
    /// `Err` (and no INVITE, no `done`) for a bad endpoint, an unknown peer or no free RTP port.
    async fn dial(self: &Arc<Self>, mut req: DialRequest) -> Result<String> {
        if self.stopping.is_cancelled() {
            bail!("sip: shutting down");
        }
        let target = parse_endpoint(&req.endpoint)?;
        let Some((peer, limiter)) = self.peers.get(&target.peer) else {
            tracing::error!(component = "sip", event = "sip.peer_unknown", peer = %target.peer, endpoint = %req.endpoint, "no such peer in SIP_PEERS");
            bail!("sip: peer {:?} is not in SIP_PEERS", target.peer);
        };
        let waited = std::time::Instant::now();
        limiter.acquire().await;
        metrics::SIP_RATE_WAIT_SECONDS.observe(waited.elapsed().as_secs_f64());
        let port_index = self.ports.alloc().context("sip: no free RTP port")?;
        metrics::MEDIA_PORTS_IN_USE.fetch_add(1, Relaxed);
        let port = self.rtp_port(port_index);
        let socket = match UdpSocket::bind(SocketAddr::new(self.cfg.sip_bind.ip(), port)).await {
            Ok(s) => s,
            Err(e) => {
                self.free_port(port_index);
                return Err(e).with_context(|| format!("sip: binding RTP port {port}"));
            }
        };
        let id = format!("vaani-sip-{:013x}", rand::random::<u64>() >> 12);
        let sdp = sdp_offer(self.stack.local.ip(), port, rand::random::<u32>().into());
        let invite = invite_option(peer, &target, &cli10(&req.caller_id), self.stack.local, sdp.clone())
            .map(|o| rsipstack::dialog::invitation::InviteOption { call_id: Some(id.clone()), ..o });
        let started = invite.and_then(|opt| {
            let (state_tx, states) = self.stack.dialog_layer().new_dialog_state_channel();
            let (dialog, fut) = self.stack.dialog_layer().do_invite_future(opt, state_tx).context("sip: INVITE")?;
            Ok((dialog, fut, states))
        });
        let (dialog, fut, states) = match started {
            Ok(v) => v,
            Err(e) => {
                self.free_port(port_index);
                return Err(e);
            }
        };
        metrics::sip_invite(&target.peer);
        crate::telemetry::start_call(&id, &[("direction", "outbound".to_string())], Some(req.run_id));
        tracing::info!(call_id = %id, component = "sip", event = "sip.invite", peer = %target.peer, number = %target.number, run_id = req.run_id, rtp_port = port, "INVITE sent");
        let done = std::mem::replace(&mut req.done, Box::new(|_| {}));
        let call = SipCall { id: id.clone(), peer: target.peer.clone(), req, port_index, socket, dialog, states, sdp };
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
        let mut early_media = false;
        let span = crate::telemetry::dial_span(&id, &call.peer);
        let result = loop {
            tokio::select! {
                // The final response first: a 200 ready together with the ring timer is an answer, not a ring timeout.
                biased;
                r = &mut invite => break Some(r),
                why = async { tokio::select! { _ = &mut ring => "ring_timeout", _ = self.stopping.cancelled() => "shutdown" } }, if !cancelled => {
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
                self.stack.dialog_layer().remove_dialog(&call.dialog.id());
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
        let outcome = if self.stopping.is_cancelled() { Outcome::unanswered(STATUS_FAILED, 0) } else { outcome };
        tracing::info!(call_id = %id, component = "sip", event = "sip.failed", sip_code = outcome.sip_code, cause = outcome.cause,
            status = outcome.status, detail = outcome.detail, "call not answered");
        self.free_port(call.port_index);
        crate::telemetry::end_call(&id);
        crate::telemetry::forget_call(&id);
        done(outcome);
    }

    /// The callee answered: the agent runs the call on the dialer's run, then its record is written.
    async fn run_answered(self: Arc<Self>, call: SipCall, answer_sdp: &str, done: Done) {
        // (`SipCall` isn't `Sync`: its parts are used one by one.)
        let SipCall { id, peer: _, req, port_index, socket, dialog, states, sdp } = call;
        // Early media (the 183's RTP) must never reach the agent: drop what is queued now, at the 200. What the callee
        // says from here on ("Hello?") waits on the socket while the agent is prepared, and is heard.
        let discarded = discard_queued(&socket);
        // Shutdown hangs the answered call up too.
        let cancel = self.stopping.child_token();
        tracing::info!(call_id = %id, component = "sip", event = "sip.answered", run_id = req.run_id, "call answered");
        // The peer's BYE (Terminated) ends the call at once; in-dialog re-INVITE/UPDATE/OPTIONS get 200.
        // `bye`: a BYE has been sent or received, so `end` sends none.
        let bye = Arc::new(AtomicBool::new(false));
        let states = tokio::spawn(serve_dialog(id.clone(), states, sdp, cancel.clone(), bye.clone()));

        let info = CallInfo {
            id: id.clone(),
            caller_number: req.caller_id.clone(),
            called_number: req.called.clone(),
            direction: "outbound",
            workflow_id: Some(req.workflow_id),
            run_id: Some(req.run_id),
            variables: req.variables,
        };
        let ready = match parse_answer(answer_sdp) {
            Ok(media) => callagent::prepare(&self.cfg, &self.store, &info, &cancel).await.map(|p| (media, p)),
            Err(e) => Err(e),
        };
        let ((remote, codec), prepared) = match ready {
            Ok(v) if !cancel.is_cancelled() => v,
            other => {
                if let Err(e) = other {
                    tracing::error!(call_id = %id, component = "sip", event = "call.setup_failed", error = %format!("{e:#}"), "answered, but the agent can't start; hanging up");
                }
                self.end(&id, &dialog, port_index, &cancel, &bye, states).await;
                crate::telemetry::end_call(&id);
                crate::telemetry::forget_call(&id);
                return done(Outcome::unanswered(STATUS_FAILED, 0));
            }
        };
        metrics::call_started("outbound");
        let _active = metrics::Counted::new(&metrics::CALLS_ACTIVE);

        // The backstop, as over ARI: MAX_CALL_DURATION_SECONDS when set, else the workflow's own limit plus a grace for the
        // goodbye. The agent ends the call at its limit; this ends it if that hangup never took (a BYE lost, a peer that
        // never answers it). `end` then sends the BYE again.
        let backstop = if self.cfg.max_call_duration > Duration::ZERO {
            Some(self.cfg.max_call_duration)
        } else {
            (prepared.max_duration() > Duration::ZERO).then(|| prepared.max_duration() + BACKSTOP_GRACE)
        };
        if let Some(after) = backstop {
            let (c, call_id) = (cancel.clone(), id.clone());
            self.tracker.spawn(async move {
                tokio::select! {
                    _ = c.cancelled() => {}
                    _ = tokio::time::sleep(after) => {
                        tracing::warn!(call_id = %call_id, event = "call.max_duration_backstop", after_s = after.as_secs(), "max call duration reached; hanging up");
                        c.cancel();
                    }
                }
            });
        }

        let meta = prepared.run_meta();
        let (store, run_id) = (self.store.clone(), req.run_id);
        let run = tokio::spawn(async move { store.mark_run_running(run_id).await.map(|()| run_id) });

        let media = media::spawn(id.clone(), socket, remote, codec, self.cfg.media_dead_timeout, cancel.child_token());
        tracing::info!(call_id = %id, component = "media", event = "media.started", remote = %remote, codec = ?codec, early_discarded = discarded, "RTP media running");
        let stats = media.stats.clone();

        let (d, c, b, hang_id) = (dialog.clone(), cancel.clone(), bye.clone(), id.clone());
        let hangup: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let (d, c, b, hang_id) = (d.clone(), c.clone(), b.clone(), hang_id.clone());
            tokio::spawn(async move {
                if b.load(Relaxed) {
                    return; // the dialog is over already
                }
                tracing::info!(call_id = %hang_id, component = "sip", event = "sip.bye", who = "agent", "agent hung up: BYE");
                // Asked again (the agent's max duration with its first hangup still not taken), it sends the BYE again.
                if d.hangup().await.is_err() && d.hangup().await.is_err() {
                    tracing::warn!(call_id = %hang_id, event = "call.hangup_failed", "the BYE failed twice; the max duration backstop ends the call");
                    return;
                }
                b.store(true, Relaxed);
                c.cancel();
            });
        });
        let (agent_cfg, io) = prepared.into_agent(&self.cfg, &id, media, hangup, None);
        let started = std::time::Instant::now();
        let (summary, finisher) = handler::run(agent_cfg, io, cancel.clone()).await;
        let duration = started.elapsed();
        self.end(&id, &dialog, port_index, &cancel, &bye, states).await;
        crate::telemetry::end_call(&id);
        log_summary(&id, duration, &summary, &stats);
        // Per-call RTP health (no jitter buffer: gaps are lost or reordered packets).
        tracing::info!(call_id = %id, component = "media", event = "rtp.summary", packets_in = stats.packets_in.load(Relaxed),
            gaps = stats.rtp_gaps.load(Relaxed), dropped_pt = stats.rtp_dropped_pt.load(Relaxed), malformed = stats.malformed.load(Relaxed),
            dropped_source = stats.rtp_dropped_source.load(Relaxed),
            "RTP received");
        done(Outcome::connected());
        self.post.record(&id, CallEnd { meta, run, summary, finisher, duration }).await;
        crate::telemetry::forget_call(&id);
    }

    /// The answered call is over: release it all, and BYE unless the dialog already ended (a BYE of ours that was
    /// answered, or the peer's).
    /// (`SipCall` isn't `Sync`, so its parts are borrowed one by one.)
    async fn end(
        &self,
        id: &str,
        dialog: &InviteDialog,
        port_index: u16,
        cancel: &CancellationToken,
        bye: &AtomicBool,
        states: tokio::task::JoinHandle<()>,
    ) {
        cancel.cancel();
        states.abort();
        self.free_port(port_index);
        let (dialogs, dialog) = (self.stack.dialog_layer().clone(), dialog.clone());
        if bye.load(Relaxed) {
            return dialogs.remove_dialog(&dialog.id());
        }
        // In the background (shutdown waits for it): the call's outcome doesn't wait on a peer that won't answer a BYE.
        tracing::info!(call_id = %id, component = "sip", event = "sip.bye", who = "vaani", "call over: BYE");
        self.tracker.spawn(async move {
            let _ = dialog.hangup().await;
            dialogs.remove_dialog(&dialog.id());
        });
    }
}

/// The answered dialog's events: Terminated (the peer's BYE, or ours completing) ends the call at once; re-INVITE
/// and UPDATE get 200, with our offer as sent when they carry an offer (same o= session id and version, RFC 3264 8),
/// OPTIONS 200.
async fn serve_dialog(id: String, mut states: DialogStateReceiver, sdp: String, cancel: CancellationToken, bye: Arc<AtomicBool>) {
    use rsipstack::sip::{Header, Method, StatusCode};
    while let Some(st) = states.recv().await {
        match st {
            DialogState::Terminated(_, reason) => {
                bye.store(true, Relaxed);
                if matches!(reason, TerminatedReason::UasBye) {
                    tracing::info!(call_id = %id, component = "sip", event = "sip.bye", who = "peer", reason = ?reason, "the peer hung up");
                }
                cancel.cancel();
                return;
            }
            DialogState::Updated(_, req, h) => {
                // An offer gets our SDP as the answer: a re-INVITE always (one without SDP asks us for an offer), an
                // UPDATE when it carries one (RFC 3311).
                let (headers, body) = if req.method == Method::Invite || !req.body.is_empty() {
                    (Some(vec![Header::ContentType("application/sdp".into())]), Some(sdp.clone().into_bytes()))
                } else {
                    (None, None)
                };
                let _ = h.respond(StatusCode::OK, headers, body).await;
            }
            DialogState::Options(_, _, h) => {
                let _ = h.reply(StatusCode::OK).await;
            }
            DialogState::Info(_, _, h) | DialogState::Notify(_, _, h) | DialogState::Message(_, _, h) => {
                let _ = h.reply(StatusCode::OK).await;
            }
            DialogState::Refer(_, _, h) | DialogState::Publish(_, _, h) => {
                let _ = h.reply(StatusCode::NotImplemented).await;
            }
            _ => {}
        }
    }
}

/// Drops every datagram waiting on `socket`; returns how many.
fn discard_queued(socket: &UdpSocket) -> usize {
    let mut buf = [0u8; 2048];
    let mut n = 0;
    while socket.try_recv_from(&mut buf).is_ok() {
        n += 1;
    }
    n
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
        poll_until("ports and dialogs released", || r.placer.ports.in_use() == 0 && r.placer.stack.dialog_layer().is_empty()).await;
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
    use crate::testkit::{CAMPAIGN_SCHEMA, logs, mock_llm, mock_stt, mock_tts, sse};
    use std::sync::atomic::AtomicUsize;

    struct Answered {
        r: Rig,
        store: Store,
        run: i64,
        _stt: mpsc::UnboundedSender<String>,
        _stt_audio: Arc<AtomicUsize>,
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
        logs::install();
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (tts_url, _tts) = mock_tts(tts_frames).await;
        let (stt_url, stt, stt_audio, _) = mock_stt().await;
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
        let run = store
            .create_outbound_run(&Campaign { workflow_id: 42, ..Default::default() }, &QueuedRun::default(), "+919876543210", "7313744524")
            .await
            .unwrap();
        let mut r = rig_on(script, store.clone(), |c| {
            c.dograh_db_url = db_url;
            c.stt_ws_url = stt_url;
            c.tts_ws_url = tts_url;
            tweak(c);
        })
        .await;
        r.run_id = run;
        Some(Answered { r, store, run, _stt: stt, _stt_audio: stt_audio, llm_reqs })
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
}
