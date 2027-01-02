//! The peers' calls (`TELEPHONY=sip` with `DOGRAH_WORKFLOW_ID` set): an INVITE from a peer in `SIP_PEERS` rings while
//! the agent gets ready, is answered 200 once it is, and then runs as any answered call (`call::Shared::run_live`).

use super::call::Shared;
use super::invite::{dtmf_pt, parse_sdp, sdp_answer};
use crate::callagent::{self, CallInfo, Prepared};
use crate::metrics;
use rsipstack::dialog::dialog::{DialogState, DialogStateReceiver, TerminatedReason};
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::sip::prelude::HeadersExt;
use rsipstack::sip::{Header, Request, StatusCode};
use rsipstack::transaction::transaction::Transaction;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Answers the INVITEs the SIP stack routes here (`SipStack::route_invites`), each on the shared tracker.
pub(super) fn start(shared: Arc<Shared>, mut invites: mpsc::UnboundedReceiver<Transaction>) {
    tokio::spawn(async move {
        while let Some(tx) = invites.recv().await {
            shared.tracker.spawn(answer(shared.clone(), tx));
        }
    });
}

/// One peer's call, from its INVITE.
async fn answer(sh: Arc<Shared>, mut tx: Transaction) {
    let layer = sh.stack.dialog_layer().clone();
    let arrived = tokio::time::Instant::now();
    let (state_tx, mut states) = layer.new_dialog_state_channel();
    let dialog = match layer.get_or_create_server_invite(&tx, state_tx, None, None) {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(component = "sip", event = "sip.invite_bad", error = %e, "INVITE with no dialog to make of it");
            let _ = tx.reply(StatusCode::BadRequest).await;
            return;
        }
    };
    let id = format!("vaani-sip-in-{:013x}", rand::random::<u64>() >> 12);
    let req = tx.original.clone();
    // 100 at once (the peer stops retransmitting), then the INVITE's transaction, driven for its whole life: it sends our
    // responses and answers a CANCEL (487).
    let _ = tx.send_trying().await;
    let mut d = dialog.clone();
    tokio::spawn(async move { d.handle(&mut tx).await });
    let (caller, called) = numbers(&req);
    let sip_call_id = req.call_id_header().map(|c| c.value().to_string()).unwrap_or_default();
    tracing::info!(call_id = %id, component = "sip", event = "sip.invite_in", caller = %caller, called = %called, sip_call_id = %sip_call_id,
        "INVITE from a peer");

    if sh.stopping.is_cancelled() {
        return refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "shutdown");
    }
    if sh.overloaded.get().is_some_and(|f| f()) {
        return refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "cpu");
    }
    let offer = String::from_utf8_lossy(&req.body).into_owned();
    // SIP_DTMF: telephone-event as the caller offered it (its payload type), else none, as before.
    let dtmf = if sh.cfg.sip_dtmf { dtmf_pt(&offer) } else { None };
    let (remote, codec) = match parse_sdp(&offer) {
        Ok(v) => v,
        Err(e) => {
            tracing::info!(call_id = %id, component = "sip", error = %format!("{e:#}"), "the offer has no PCMU or PCMA");
            return refuse(&sh, &dialog, &id, StatusCode::NotAcceptableHere, "no_codec");
        }
    };
    // Bound before the 200 names it (invariant 9): what the caller sends the instant it is answered waits on the socket.
    let (port_index, socket) = match sh.bind_rtp().await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(call_id = %id, component = "sip", error = %format!("{e:#}"), "no RTP port for the call");
            return refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "no_port");
        }
    };
    let _ = dialog.ringing(None, None);
    tracing::info!(call_id = %id, component = "sip", event = "sip.ringing", rtp_port = sh.rtp_port(port_index), "ringing while the agent gets ready");

    // The agent is made ready while the caller rings (workflow loaded, STT open), within ANSWER_WAIT_SECONDS of the
    // INVITE. The caller hanging up (CANCEL) or shutdown stops it.
    let info = CallInfo {
        id: id.clone(),
        caller_number: caller,
        called_number: called,
        direction: "inbound",
        workflow_id: None,
        run_id: None,
        variables: Default::default(),
    };
    let preparing = sh.stopping.child_token();
    let wait = sh.cfg.answer_wait;
    let deadline = (!wait.is_zero()).then(|| arrived + wait);
    let prepare = async {
        let _turn = sh.prepare_sem.acquire().await?;
        callagent::prepare(&sh.cfg, &sh.store, &info, &preparing).await
    };
    // Biased: a CANCEL (or shutdown) that is already in wins over a prepare that finished in the same poll.
    let ready = tokio::select! {
        biased;
        _ = caller_gone(&mut states) => Ready::Cancelled,
        _ = sh.stopping.cancelled() => Ready::Shutdown,
        r = async {
            match deadline {
                Some(d) => tokio::time::timeout_at(d, prepare).await.ok(),
                None => Some(prepare.await),
            }
        } => Ready::Done(r),
    };
    let given_up = || {
        preparing.cancel();
        sh.free_port(port_index);
    };
    let cancelled = || {
        given_up();
        sh.stack.dialog_layer().remove_dialog(&dialog.id());
        tracing::info!(call_id = %id, component = "sip", event = "sip.cancel", who = "caller", "the caller hung up while ringing");
    };
    let prepared = match ready {
        Ready::Done(Some(Ok(p))) => p,
        Ready::Cancelled => return cancelled(),
        Ready::Shutdown => {
            given_up();
            return refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "shutdown");
        }
        Ready::Done(None) => {
            given_up();
            tracing::warn!(call_id = %id, event = "call.answer_wait_expired", after_s = wait.as_secs(),
                "caller not answered within the answer wait; refusing as congestion");
            return refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "answer_wait");
        }
        Ready::Done(Some(Err(e))) => {
            given_up();
            tracing::error!(call_id = %id, event = "call.setup_failed", error = %format!("{e:#}"), "call setup failed; refusing the caller");
            return refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "setup_failed");
        }
    };

    let sdp = sdp_answer(sh.stack.local.ip(), sh.rtp_port(port_index), rand::random::<u32>().into(), codec, dtmf);
    let content_type = vec![Header::ContentType("application/sdp".into())];
    if let Err(e) = dialog.accept(Some(content_type), Some(sdp.clone().into_bytes())) {
        tracing::warn!(call_id = %id, component = "sip", error = %e, "the 200 could not be sent");
        sh.free_port(port_index);
        sh.stack.dialog_layer().remove_dialog(&dialog.id());
        return;
    }
    // The call starts at the caller's ACK. Until then a CANCEL can still win inside rsipstack (it answers 487 and the 200
    // we queued is never sent, or `accept` was already a no-op), and with no ACK within 64·T1 there is no call.
    if let Err(reason) = acked(&mut states).await {
        if matches!(reason, Some(TerminatedReason::UacCancel)) {
            return cancelled();
        }
        given_up();
        sh.stack.dialog_layer().remove_dialog(&dialog.id());
        return tracing::warn!(call_id = %id, component = "sip", event = "sip.no_ack", reason = ?reason, "no ACK for our 200; the call never started");
    }
    crate::telemetry::start_call(&id, &[("direction", "inbound".to_string())], None);
    tracing::info!(call_id = %id, component = "sip", event = "sip.answered", remote = %remote, codec = ?codec, "call answered");
    let mut live = sh.live(id, info, port_index, dialog, states, sdp);
    live.dtmf_pt = dtmf;
    sh.run_live(live, socket, remote, codec, prepared, |_| {}).await;
}

#[allow(clippy::large_enum_variant)] // one per call, briefly
enum Ready {
    /// Prepared, failed, or (`None`) past the answer wait.
    Done(Option<anyhow::Result<Prepared>>),
    Cancelled,
    Shutdown,
}

/// Waits for the ACK to our 200: `Err` with the reason when the dialog ends first.
async fn acked(states: &mut DialogStateReceiver) -> Result<(), Option<TerminatedReason>> {
    while let Some(st) = states.recv().await {
        match st {
            DialogState::Confirmed(..) => return Ok(()),
            DialogState::Terminated(_, reason) => return Err(Some(reason)),
            _ => {}
        }
    }
    Err(None)
}

/// Returns once the dialog has ended before it was answered: the caller's CANCEL (or its transaction gone).
async fn caller_gone(states: &mut DialogStateReceiver) {
    while let Some(st) = states.recv().await {
        if matches!(st, DialogState::Terminated(..)) {
            return;
        }
    }
    std::future::pending::<()>().await
}

/// The caller's number (the From's user) and the number they called (the Request-URI's user, else the To's).
fn numbers(req: &Request) -> (String, String) {
    let user = |u: Option<rsipstack::sip::Uri>| u.and_then(|u| u.user().map(str::to_string)).unwrap_or_default();
    let caller = user(req.from_header().ok().and_then(|f| f.uri().ok()));
    let called = req.uri.user().map(str::to_string).filter(|u| !u.is_empty());
    (caller, called.unwrap_or_else(|| user(req.to_header().ok().and_then(|t| t.uri().ok()))))
}

/// Refuses the call with `code` before it was answered (the dialog's transaction sends it), counted as `reason`.
fn refuse(sh: &Shared, dialog: &InviteDialog, id: &str, code: StatusCode, reason: &'static str) {
    let _ = dialog.reject(Some(code.clone()), None);
    // A rejected dialog is terminated but stays in the layer.
    sh.stack.dialog_layer().remove_dialog(&dialog.id());
    metrics::call_rejected(reason, "inbound");
    tracing::info!(call_id = %id, component = "sip", event = "sip.refused", code = u16::from(code), reason, "call refused");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::dograh::Store;
    use crate::metrics;
    use crate::sip::dial::SipPlacer;
    use crate::sip::peers::Peers;
    use crate::sip::testcaller::{AgentEnv, Offer, TestCaller, agent_env, slow_ws};
    use crate::sip::{SipStack, open_inbound};
    use crate::testkit::logs;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    pub(super) struct InRig {
        pub caller: TestCaller,
        pub placer: Arc<SipPlacer>,
        pub engine: SocketAddr,
    }

    /// An engine whose one peer is `peer_host` (the test caller is 127.0.0.1) and whose inbound calls run workflow 42
    /// from `store`.
    pub(super) async fn inbound_on(peer_host: &str, store: Store, tweak: impl FnOnce(&mut Config)) -> InRig {
        inbound_at(peer_host, 5999, store, tweak).await
    }

    /// `inbound_on` with the peer's SIP port given (for calls the engine places to it).
    async fn inbound_at(peer_host: &str, peer_port: u16, store: Store, tweak: impl FnOnce(&mut Config)) -> InRig {
        logs::install();
        let mut cfg = Config::for_test("postgres://unused@127.0.0.1:1/x");
        cfg.telephony = crate::config::Telephony::Sip;
        cfg.sip_bind = "127.0.0.1:0".parse().unwrap();
        cfg.sip_public_ip = Some("127.0.0.1".parse().unwrap());
        cfg.dograh_workflow_id = 42;
        // Each rig its own range, above the dialer tests' (10000 + 300·64) and below the AudioSocket tests'.
        static NEXT_RANGE: AtomicUsize = AtomicUsize::new(0);
        cfg.rtp_port_min = 29300 + (NEXT_RANGE.fetch_add(1, Relaxed) % 40) as u16 * 64;
        cfg.rtp_port_max = cfg.rtp_port_min + 64;
        tweak(&mut cfg);
        let cfg = Arc::new(cfg);
        let stack = SipStack::start_with_t1(cfg.clone(), Duration::from_millis(20), CancellationToken::new()).await.unwrap();
        let peers =
            Peers::from_json(&format!(r#"{{"p": {{"host": "{peer_host}", "port": {peer_port}}}}}"#), cfg.sip_peer_invite_rate).unwrap();
        let ips = peers.ips();
        let post = Arc::new(crate::callagent::PostCall::new(cfg.clone(), store.clone()));
        let placer = SipPlacer::new(stack.clone(), peers, cfg.clone(), store, post);
        open_inbound(&cfg, &stack, &placer, ips);
        InRig { caller: TestCaller::start().await, placer, engine: stack.local }
    }

    async fn inbound(peer_host: &str, tweak: impl FnOnce(&mut Config)) -> InRig {
        inbound_on(peer_host, Store::unreachable(), tweak).await
    }

    pub(super) fn rejected(reason: &str) -> f64 {
        let want = format!("vaani_calls_rejected_total{{reason=\"{reason}\",direction=\"inbound\"}} ");
        metrics::render().lines().find_map(|l| l.strip_prefix(want.as_str())?.parse().ok()).unwrap_or(0.0)
    }

    pub(super) async fn poll_until(what: &str, mut f: impl FnMut() -> bool) {
        for _ in 0..400 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    impl InRig {
        /// No RTP port held and no dialog left.
        pub(super) async fn assert_released(&self) {
            let sh = self.placer.shared();
            poll_until("ports and dialogs released", || sh.ports.in_use() == 0 && sh.stack.dialog_layer().is_empty()).await;
        }

        /// The call was refused with `code`, counted as `reason`, and left nothing behind.
        async fn assert_refused(&self, before: f64, code: u16, reason: &str) {
            assert_eq!(self.caller.final_code().await, code, "{:?}", self.caller.codes());
            poll_until("the refusal counted", || rejected(reason) > before).await;
            assert!(self.caller.codes().iter().all(|&c| c == 100 || c == code), "{:?}", self.caller.codes());
            self.assert_released().await;
        }
    }

    #[tokio::test]
    async fn an_invite_from_an_unknown_ip_gets_403() {
        let r = inbound("127.0.0.2", |_| {}).await;
        let before = rejected("not_a_peer");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        r.assert_refused(before, 403, "not_a_peer").await;
    }

    #[tokio::test]
    async fn a_reload_opens_and_closes_the_door_to_a_peer() {
        let path = std::env::temp_dir().join(format!("vaani-peers-{}.json", rand::random::<u32>()));
        let p = path.to_string_lossy().into_owned();
        let r = inbound("127.0.0.2", |c| c.sip_peers_path = p).await;
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 403, "127.0.0.1 is not a peer yet");

        std::fs::write(&path, r#"{"p": {"host": "127.0.0.1", "port": 5999}}"#).unwrap();
        r.placer.reload_peers().unwrap();
        let c = TestCaller::start().await;
        c.invite(r.engine, Offer::Pcmu).await;
        poll_until("ringing after the reload", || c.codes().contains(&180)).await;
        c.final_code().await; // 503: the rig has no Dograh

        std::fs::write(&path, r#"{"p": {"host": "127.0.0.2", "port": 5999}}"#).unwrap();
        r.placer.reload_peers().unwrap();
        let c = TestCaller::start().await;
        c.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(c.final_code().await, 403, "removed by the reload");
        r.assert_released().await;
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_forged_via_host_is_not_trusted() {
        // The Via names the peer, but the packets come from 127.0.0.1.
        let r = inbound("127.0.0.2", |_| {}).await;
        r.caller.via_host("127.0.0.2");
        let before = rejected("not_a_peer");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        r.assert_refused(before, 403, "not_a_peer").await;
    }

    #[tokio::test]
    async fn inbound_is_off_without_a_workflow() {
        let r = inbound("127.0.0.1", |c| c.dograh_workflow_id = 0).await;
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 403);
        r.assert_released().await;
        assert_eq!(logs::with("sip.inbound_off", "port", &r.engine.port().to_string()).len(), 1);
    }

    #[tokio::test]
    async fn an_offer_without_g711_gets_488() {
        let r = inbound("127.0.0.1", |_| {}).await;
        let before = rejected("no_codec");
        r.caller.invite(r.engine, Offer::Codecs("18 101")).await;
        r.assert_refused(before, 488, "no_codec").await;
    }

    #[tokio::test]
    async fn an_invite_without_sdp_gets_488() {
        let r = inbound("127.0.0.1", |_| {}).await;
        let before = rejected("no_codec");
        r.caller.invite(r.engine, Offer::NoSdp).await;
        r.assert_refused(before, 488, "no_codec").await;
    }

    #[tokio::test]
    async fn over_the_cpu_limit_the_caller_gets_503() {
        let r = inbound("127.0.0.1", |_| {}).await;
        r.placer.set_overloaded(Arc::new(|| true));
        let before = rejected("cpu");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        r.assert_refused(before, 503, "cpu").await;
    }

    #[tokio::test]
    async fn while_shutting_down_a_new_caller_gets_503() {
        let r = inbound("127.0.0.1", |_| {}).await;
        r.placer.shared().stopping.cancel();
        let before = rejected("shutdown");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        r.assert_refused(before, 503, "shutdown").await;
    }

    #[tokio::test]
    async fn a_retransmitted_invite_is_one_call() {
        let r = inbound("127.0.0.1", |_| {}).await;
        r.placer.set_overloaded(Arc::new(|| true));
        let before = rejected("cpu");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        r.caller.resend_invite().await;
        r.caller.resend_invite().await;
        assert_eq!(r.caller.final_code().await, 503);
        r.assert_released().await;
        poll_until("the refusal counted", || rejected("cpu") > before).await;
        // The retransmissions reached the engine after the first INVITE, and were absorbed by its transaction.
        let calls = logs::with("sip.invite_in", "sip_call_id", &r.caller.call_id());
        assert_eq!(calls.len(), 1, "one call, refused once: {calls:?}");
        assert_eq!(logs::with("sip.refused", "call_id", &calls[0]["call_id"]).len(), 1);
    }

    // ---- Answered calls (Postgres) ----

    /// An engine whose inbound calls run workflow 42 on the env's mocks, its STT opening `stt_delay` late when given.
    /// `None` without DOGRAH_TEST_DB_URL.
    async fn with_agent(
        schema: &str,
        tts_frames: usize,
        stt_delay: Option<Duration>,
        tweak: impl FnOnce(&mut Config),
    ) -> Option<(InRig, AgentEnv)> {
        with_workflow(schema, tts_frames, "{}", stt_delay, "127.0.0.1", 5999, tweak).await
    }

    /// `with_agent` with the workflow's configuration and the one peer's address given.
    async fn with_workflow(
        schema: &str,
        tts_frames: usize,
        wf_config: &str,
        stt_delay: Option<Duration>,
        peer_host: &str,
        peer_port: u16,
        tweak: impl FnOnce(&mut Config),
    ) -> Option<(InRig, AgentEnv)> {
        let env = agent_env(schema, tts_frames, wf_config).await?;
        let slow = match stt_delay {
            Some(d) => Some(slow_ws(&env.stt_url, d).await),
            None => None,
        };
        let r = inbound_at(peer_host, peer_port, env.store.clone(), |c| {
            env.apply(c);
            if let Some(url) = slow {
                c.stt_ws_url = url;
            }
            tweak(c);
        })
        .await;
        Some((r, env))
    }

    /// Every Dograh run: state, completed, initial context.
    async fn runs(store: &Store) -> Vec<(String, bool, serde_json::Value)> {
        let db = store.db().await.unwrap();
        let rows = db
            .query("SELECT state, COALESCE(is_completed, false), initial_context::text FROM workflow_runs ORDER BY id", &[])
            .await
            .unwrap();
        rows.iter().map(|r| (r.get(0), r.get(1), serde_json::from_str(r.get::<_, &str>(2)).unwrap())).collect()
    }

    async fn wait_completed(store: &Store) -> serde_json::Value {
        for _ in 0..200 {
            if let [(_, true, ctx)] = &runs(store).await[..] {
                return ctx.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("no completed run: {:?}", runs(store).await);
    }

    /// The engine's id for the caller's call.
    async fn call_id(c: &TestCaller) -> String {
        let cid = c.call_id();
        poll_until("sip.invite_in", || !logs::with("sip.invite_in", "sip_call_id", &cid).is_empty()).await;
        logs::with("sip.invite_in", "sip_call_id", &cid)[0]["call_id"].clone()
    }

    fn events(id: &str) -> Vec<String> {
        logs::of(id).iter().filter_map(|l| l.get("event").cloned()).collect()
    }

    #[tokio::test]
    async fn a_peers_call_is_answered_once_the_agent_is_ready() {
        let Some((r, env)) = with_agent("t_in_answered", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        assert_eq!(r.caller.codes(), [100, 180, 200]);
        let id = call_id(&r.caller).await;
        let ev = events(&id);
        let at = |e: &str| ev.iter().position(|x| x == e).unwrap_or_else(|| panic!("no {e} in {ev:?}"));
        assert!(at("sip.ringing") < at("workflow.loaded") && at("workflow.loaded") < at("sip.answered"), "{ev:?}");
        poll_until("the greeting", || r.caller.voice_received() > 10).await;
        assert_eq!(r.caller.bye().await, 200);
        let ctx = wait_completed(&env.store).await;
        assert_eq!(
            (ctx["direction"].as_str(), ctx["called_number"].as_str(), ctx["caller_number"].as_str()),
            (Some("inbound"), Some("08012345678"), Some("9876543210")),
            "{ctx}"
        );
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "peer");
        r.assert_released().await;
    }

    #[tokio::test]
    async fn keys_pressed_on_an_inbound_call_are_logged_once_each() {
        let Some((r, _env)) = with_agent("t_in_dtmf", 10, None, |c| c.sip_dtmf = true).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Codecs("0 101")).await;
        assert_eq!(r.caller.final_code().await, 200);
        let sdp = r.caller.answer_sdp();
        assert!(sdp.contains(" RTP/AVP 0 101\r\n") && sdp.contains("a=fmtp:101 0-15\r\n"), "{sdp}");
        let id = call_id(&r.caller).await;
        r.caller.send_rtp_dtmf("19#").await;
        let keys = || -> String {
            logs::of(&id).iter().filter(|l| l.get("event").map(String::as_str) == Some("dtmf.key")).map(|l| l["digit"].clone()).collect()
        };
        poll_until("the keys", || keys() == "19#").await;
        assert_eq!(r.caller.bye().await, 200);
        r.assert_released().await;
    }

    #[tokio::test]
    async fn without_sip_dtmf_the_answer_refuses_telephone_event() {
        let Some((r, _env)) = with_agent("t_in_no_dtmf", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Codecs("0 101")).await;
        assert_eq!(r.caller.final_code().await, 200);
        // Not a bare "101": the o= line's random session id can contain it (CI, Dec 30: o=Vaani 101201637 ...).
        let sdp = r.caller.answer_sdp();
        assert!(
            sdp.contains(" RTP/AVP 0\r\n") && !sdp.contains("rtpmap:101") && !sdp.contains("fmtp:101") && !sdp.contains("telephone-event"),
            "{sdp}"
        );
        assert_eq!(r.caller.bye().await, 200);
        r.assert_released().await;
    }

    #[tokio::test]
    async fn a_pcma_offer_is_answered_in_pcma() {
        let Some((r, _env)) = with_agent("t_in_pcma", 10, None, |c| c.rtp_measure = true).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcma).await;
        assert_eq!(r.caller.final_code().await, 200);
        assert!(
            r.caller.answer_sdp().contains("m=audio ") && r.caller.answer_sdp().contains(" RTP/AVP 8\r\n"),
            "{}",
            r.caller.answer_sdp()
        );
        poll_until("the agent's RTP", || r.caller.rtp_received() > 10).await;
        assert_eq!(r.caller.rtp_payload_types(), [8].into());
        let id = call_id(&r.caller).await;
        let read = metrics::RTP_PACKETS_IN.load(Relaxed);
        r.caller.send_rtp_tone(25, crate::sip::media::Codec::Pcma).await;
        poll_until("the tone read", || metrics::RTP_PACKETS_IN.load(Relaxed) >= read + 25).await;
        assert_eq!(r.caller.bye().await, 200);
        let rtp = logs::wait_for(&id, "rtp.summary").await;
        assert_eq!((rtp["packets_in"].as_str(), rtp["dropped_pt"].as_str()), ("25", "0"), "{rtp:?}");
        // How the packets arrived (the test caller sends them back to back: none lost or out of order).
        for field in ["lost", "reordered", "duplicates"] {
            assert_eq!(rtp.get(field).map(String::as_str), Some("0"), "{field}: {rtp:?}");
        }
        for field in ["jitter_ms", "jitter_max_ms", "late_20", "late_40", "late_80", "pauses"] {
            assert!(rtp.contains_key(field), "{field} missing: {rtp:?}");
        }
        assert_eq!(rtp.get("times").map(String::as_str), Some("reader"), "a reader task's times: {rtp:?}");
        r.assert_released().await;
    }

    #[tokio::test]
    async fn the_rtp_port_is_bound_before_the_200() {
        let Some((r, _env)) = with_agent("t_in_bound", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        // The instant the 200 names the port, before anything of ours could open it late.
        let read = metrics::RTP_PACKETS_IN.load(Relaxed);
        r.caller.send_rtp_burst(25, crate::sip::media::Codec::Pcmu).await;
        let id = call_id(&r.caller).await;
        poll_until("the burst read", || metrics::RTP_PACKETS_IN.load(Relaxed) >= read + 25).await;
        assert_eq!(r.caller.bye().await, 200);
        assert_eq!(logs::wait_for(&id, "rtp.summary").await["packets_in"], "25");
        r.assert_released().await;
    }

    #[tokio::test]
    async fn not_ready_within_the_answer_wait_gets_503() {
        let Some((r, env)) = with_agent("t_in_wait", 10, Some(Duration::from_secs(30)), |c| c.answer_wait = Duration::from_secs(1)).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let before = rejected("answer_wait");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 503);
        assert_eq!(r.caller.codes(), [100, 180, 503]);
        poll_until("the refusal counted", || rejected("answer_wait") > before).await;
        r.assert_released().await;
        assert!(runs(&env.store).await.is_empty(), "a caller never answered has no run");
    }

    #[tokio::test]
    async fn a_failed_setup_gets_503() {
        // No Postgres: the workflow can't load.
        let r = inbound("127.0.0.1", |_| {}).await;
        let before = rejected("setup_failed");
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 503);
        assert_eq!(r.caller.codes(), [100, 180, 503]);
        poll_until("the refusal counted", || rejected("setup_failed") > before).await;
        logs::wait_for(&call_id(&r.caller).await, "call.setup_failed").await;
        r.assert_released().await;
    }

    #[tokio::test]
    async fn a_cancel_while_ringing_stops_everything() {
        let Some((r, env)) = with_agent("t_in_cancel", 10, Some(Duration::from_secs(5)), |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        poll_until("ringing", || r.caller.codes().contains(&180)).await;
        r.caller.cancel().await;
        assert_eq!(r.caller.final_code().await, 487);
        let id = call_id(&r.caller).await;
        assert_eq!(logs::wait_for(&id, "sip.cancel").await["who"], "caller");
        r.assert_released().await;
        assert!(runs(&env.store).await.is_empty());
        assert!(!events(&id).iter().any(|e| e == "sip.answered"), "{:?}", events(&id));
    }

    #[tokio::test]
    async fn a_cancel_crossing_the_200_leaves_nothing_behind() {
        let Some((r, env)) = with_agent("t_in_cancel_200", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        poll_until("ringing", || r.caller.codes().contains(&180)).await;
        // The CANCEL goes out as the 200 comes (it can't be ordered exactly); then the caller hangs up anyway.
        while !r.caller.codes().iter().any(|&c| c >= 200) {
            tokio::task::yield_now().await;
        }
        r.caller.cancel().await;
        let _ = r.caller.bye().await;
        r.assert_released().await;
        assert!(runs(&env.store).await.len() <= 1);
    }

    /// A CANCEL that lands as the agent becomes ready: each call is either answered (200, then its run) or cancelled
    /// (487, never `sip.answered`, no run), never both. 20 callers, their CANCELs spread over the moment the STT opens.
    #[tokio::test]
    async fn a_cancel_as_the_agent_becomes_ready_is_answered_or_cancelled_never_both() {
        let Some((r, env)) = with_agent("t_in_cancel_race", 10, Some(Duration::from_millis(200)), |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let engine = r.engine;
        let calls = (0..20u64).map(|i| {
            tokio::spawn(async move {
                let c = TestCaller::start().await;
                c.invite(engine, Offer::Pcmu).await;
                poll_until("ringing", || c.codes().contains(&180)).await;
                tokio::time::sleep(Duration::from_millis(215 + 2 * i)).await;
                c.cancel().await;
                let code = c.final_code().await;
                if code == 200 {
                    assert_eq!(c.bye().await, 200);
                }
                (code, call_id(&c).await)
            })
        });
        let mut answered = 0;
        for call in calls.collect::<Vec<_>>() {
            let (code, id) = call.await.unwrap();
            let ev = events(&id);
            match code {
                200 => answered += 1,
                487 => assert!(!ev.iter().any(|e| e == "sip.answered"), "cancelled (487) but run as answered: {ev:?}"),
                other => panic!("final response {other}"),
            }
        }
        r.assert_released().await;
        for _ in 0..200 {
            let rows = runs(&env.store).await;
            if rows.len() == answered && rows.iter().all(|r| r.1) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("{answered} calls answered, but the runs are {:?}", runs(&env.store).await);
    }

    #[tokio::test]
    async fn with_no_free_port_the_caller_gets_503() {
        let Some((r, _env)) = with_agent("t_in_no_port", 10, Some(Duration::from_secs(5)), |c| c.rtp_port_max = c.rtp_port_min + 2).await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        poll_until("the first call ringing", || r.caller.codes().contains(&180)).await;
        let second = TestCaller::start().await;
        let before = rejected("no_port");
        second.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(second.final_code().await, 503);
        poll_until("the refusal counted", || rejected("no_port") > before).await;
        assert_eq!(r.caller.codes(), [100, 180], "the first call is unaffected");
        r.caller.cancel().await;
        assert_eq!(r.caller.final_code().await, 487);
        r.assert_released().await;
    }

    #[tokio::test]
    async fn the_caller_and_called_numbers_come_from_from_and_the_request_uri() {
        let Some((r, env)) = with_agent("t_in_numbers", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite_as(r.engine, Offer::Pcmu, "08012345678", "999", r#""Anonymous" <sip:anonymous@10.1.1.1>"#).await;
        assert_eq!(r.caller.final_code().await, 200);
        assert_eq!(r.caller.bye().await, 200);
        let ctx = wait_completed(&env.store).await;
        assert_eq!((ctx["caller_number"].as_str(), ctx["called_number"].as_str()), (Some("anonymous"), Some("08012345678")), "{ctx}");
        r.assert_released().await;
    }

    // ---- Endings, shutdown, both directions ----

    #[tokio::test]
    async fn the_callers_bye_ends_the_call_within_a_tick() {
        // 500 frames: the agent is mid-reply (10 s of speech) when the BYE comes.
        let Some((r, env)) = with_agent("t_in_bye_tick", 500, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        let id = call_id(&r.caller).await;
        poll_until("the agent speaking", || r.caller.voice_received() > 25).await;
        // Our RTP never stops while the call is up (agent audio or silence, every 20 ms): the last packet the caller
        // gets marks the end of the call's media.
        let bye_sent = tokio::time::Instant::now();
        assert_eq!(r.caller.bye().await, 200);
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "peer");
        logs::wait_for(&id, "call.summary").await;
        let after = r.caller.last_rtp_at().unwrap().saturating_duration_since(bye_sent);
        assert!(after <= Duration::from_millis(40), "our RTP went on {after:?} after the BYE (one tick is 20 ms)");
        wait_completed(&env.store).await;
        r.assert_released().await;
    }

    #[tokio::test]
    async fn the_agents_hangup_sends_bye() {
        // The workflow's 2 s limit: the agent ends the call itself.
        let wf = r#"{"max_call_duration": 2}"#;
        let Some((r, env)) = with_workflow("t_in_agent_bye", 10, wf, None, "127.0.0.1", 5999, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        let id = call_id(&r.caller).await;
        assert_eq!(logs::wait_for(&id, "sip.bye").await["who"], "agent");
        poll_until("the agent's BYE", || r.caller.byes_received() == 1).await;
        wait_completed(&env.store).await;
        r.assert_released().await;
    }

    #[tokio::test]
    async fn a_missing_ack_means_the_call_never_starts() {
        let Some((r, env)) = with_agent("t_in_no_ack", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.skip_ack();
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        let id = call_id(&r.caller).await;
        // 64·T1 (T1 = 20 ms in tests) without the ACK ends the dialog before the call starts.
        logs::wait_for(&id, "sip.no_ack").await;
        r.assert_released().await;
        let ev = events(&id);
        assert!(!ev.iter().any(|e| e == "sip.answered" || e == "call.summary"), "{ev:?}");
        assert!(runs(&env.store).await.is_empty());
    }

    #[tokio::test]
    async fn a_reinvite_gets_our_answer_unchanged() {
        let Some((r, _env)) = with_agent("t_in_reinvite", 10, None, |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        let answer = r.caller.answer_sdp();
        assert_eq!(r.caller.reinvite().await, (200, answer));
        assert_eq!(r.caller.bye().await, 200);
        r.assert_released().await;
    }

    #[tokio::test]
    async fn shutdown_refuses_ringing_callers_and_hangs_up_answered_ones() {
        // Every STT opens 1 s late: B is answered first, then A rings when shutdown comes.
        let Some((r, env)) = with_agent("t_in_shutdown", 10, Some(Duration::from_secs(1)), |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let b = &r.caller;
        b.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(b.final_code().await, 200);
        let a = TestCaller::start().await;
        a.invite(r.engine, Offer::Pcmu).await;
        poll_until("A ringing", || a.codes().contains(&180)).await;
        let before = rejected("shutdown");
        r.placer.shutdown().await;
        assert_eq!(a.final_code().await, 503);
        assert!(rejected("shutdown") > before);
        assert_eq!(b.byes_received(), 1, "the answered call is hung up");
        // Shutdown returned only once B's record was written.
        assert!(matches!(&runs(&env.store).await[..], [(_, true, _)]), "{:?}", runs(&env.store).await);
        r.assert_released().await;
    }

    #[tokio::test]
    async fn inbound_and_outbound_calls_share_the_ports() {
        use crate::ari::outbound::{DialRequest, Outcome};
        use crate::campaign::runner::CallPlacer;
        use crate::dograh::campaign::{Campaign, QueuedRun};
        use crate::sip::testpeer::{Script, TestPeer, body, sdp_addr};
        let peer = TestPeer::start(Script::Answer { early_media: false, retransmit_200: 0, bye_after: None }).await;
        let Some((r, env)) = with_workflow("t_in_both", 10, "{}", None, "127.0.0.1", peer.addr.port(), |_| {}).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let campaign = Campaign { workflow_id: 42, ..Default::default() };
        let run = env.store.create_outbound_run(&campaign, &QueuedRun::default(), "+919876543210", "7313744524").await.unwrap();
        let (tx, mut outcomes) = mpsc::unbounded_channel();
        let req = DialRequest {
            endpoint: "SIP/9876543210@p".into(),
            caller_id: "7313744524".into(),
            called: "+919876543210".into(),
            ring_timeout: Duration::from_secs(30),
            workflow_id: 42,
            run_id: run,
            variables: Default::default(),
            done: Box::new(move |o| {
                let _ = tx.send(o);
            }),
        };
        CallPlacer::dial(&r.placer, req).await.unwrap();
        r.caller.invite(r.engine, Offer::Pcmu).await;
        assert_eq!(r.caller.final_code().await, 200);
        poll_until("both calls' media", || peer.rtp_received() > 5 && r.caller.rtp_received() > 5).await;
        assert_eq!(r.placer.shared().ports.in_use(), 2);
        let out_port = sdp_addr(body(&peer.invites()[0])).unwrap().port();
        let in_port = sdp_addr(&r.caller.answer_sdp()).unwrap().port();
        assert_ne!(out_port, in_port);
        assert_eq!(r.caller.bye().await, 200);
        assert_eq!(peer.send_in_dialog("BYE").await, 200);
        assert_eq!(outcomes.recv().await, Some(Outcome::connected()));
        r.assert_released().await;
    }
}
