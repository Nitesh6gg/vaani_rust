//! The peers' calls (`TELEPHONY=sip` with `DOGRAH_WORKFLOW_ID` set): an INVITE from a peer in `SIP_PEERS` rings while
//! the agent gets ready, is answered 200 once it is, and then runs as any answered call (`call::Shared::run_live`).

use super::call::Shared;
use super::invite::parse_sdp;
use crate::metrics;
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::sip::prelude::HeadersExt;
use rsipstack::sip::{Request, StatusCode};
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
    let (state_tx, _states) = layer.new_dialog_state_channel();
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
    // The INVITE's transaction, driven for its whole life: it sends the 100, our responses, and answers a CANCEL (487).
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
    if let Err(e) = parse_sdp(&String::from_utf8_lossy(&req.body)) {
        tracing::info!(call_id = %id, component = "sip", error = %format!("{e:#}"), "the offer has no PCMU or PCMA");
        return refuse(&sh, &dialog, &id, StatusCode::NotAcceptableHere, "no_codec");
    }
    refuse(&sh, &dialog, &id, StatusCode::ServiceUnavailable, "setup_failed")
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
    use crate::sip::testcaller::{Offer, TestCaller};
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
        let peers = Peers::from_json(&format!(r#"{{"p": {{"host": "{peer_host}", "port": 5999}}}}"#), cfg.sip_peer_invite_rate).unwrap();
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
}
