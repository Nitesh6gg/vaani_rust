//! Direct SIP calling (`TELEPHONY=sip`): Vaani's outbound calls go straight to the SIP peers, no Asterisk.

#[cfg(test)]
mod bench;
mod call;
pub mod dial;
pub mod g711;
pub mod invite;
pub mod media;
pub mod peers;
pub mod status;
#[cfg(test)]
mod testpeer;

use crate::config::Config;
use crate::dograh::Store;
use anyhow::{Context, Result};
use rsipstack::EndpointBuilder;
use rsipstack::dialog::dialog_layer::DialogLayer;
use rsipstack::sip::{self as rsip, prelude::HeadersExt};
use rsipstack::transaction::TransactionReceiver;
use rsipstack::transaction::endpoint::EndpointOption;
use rsipstack::transport::{TransportLayer, udp::UdpConnection};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The SIP backend from the settings: the endpoint on `SIP_BIND`, the peers of `SIP_PEERS`, and the placer the
/// dialer and `OUTBOUND_TEST_CALL` dial through. Nothing here talks to Asterisk. The endpoint lives as long as the
/// process: the placer's shutdown still sends CANCELs and BYEs after the rest has stopped.
pub async fn start(cfg: Arc<Config>, store: Store) -> Result<Arc<dial::SipPlacer>> {
    let peers = peers::Peers::load(&cfg.sip_peers_path, cfg.sip_peer_invite_rate)?;
    let stack = SipStack::start(cfg.clone(), CancellationToken::new()).await?;
    let post = Arc::new(crate::callagent::PostCall::new(cfg.clone(), store.clone()));
    Ok(dial::SipPlacer::new(stack, peers, cfg, store, post))
}

/// The process's one SIP endpoint (UDP on `SIP_BIND`) and its dialog layer. The transport is created only here
/// (encryption-ready: a TLS listener would be added here).
pub struct SipStack {
    dialogs: Arc<DialogLayer>,
    /// Our address as the peers see it (`SIP_PUBLIC_IP` and the bound port): Via, Contact and the SDP.
    pub local: SocketAddr,
    pub t1: Duration,
}

impl SipStack {
    pub async fn start(cfg: Arc<Config>, cancel: CancellationToken) -> Result<Arc<Self>> {
        Self::start_with_t1(cfg, Duration::from_millis(500), cancel).await
    }

    /// `start` with another T1 (tests: 20 ms, so Timer B is 1.28 s).
    pub async fn start_with_t1(cfg: Arc<Config>, t1: Duration, cancel: CancellationToken) -> Result<Arc<Self>> {
        let public = cfg.sip_public_ip.context("sip: SIP_PUBLIC_IP is not set")?;
        let external = (cfg.sip_bind.port() != 0).then(|| SocketAddr::new(public, cfg.sip_bind.port()));
        let conn = UdpConnection::create_connection(cfg.sip_bind, external, Some(cancel.child_token()))
            .await
            .with_context(|| format!("sip: binding {}", cfg.sip_bind))?;
        let port = conn.get_addr().get_socketaddr().context("sip: bound address")?.port();
        let transport = TransportLayer::new(cancel.clone());
        transport.add_transport(conn.into());
        let option = EndpointOption { t1, t1x64: t1 * 64, ..Default::default() };
        let endpoint = EndpointBuilder::new()
            .with_cancel_token(cancel.clone())
            .with_transport_layer(transport)
            .with_option(option)
            .with_user_agent("Vaani")
            .build();
        let incoming = endpoint.incoming_transactions().context("sip: incoming transactions")?;
        let dialogs = Arc::new(DialogLayer::new(endpoint.inner.clone()));
        let inner = endpoint.inner.clone();
        tokio::spawn(async move { inner.serve().await });
        tokio::spawn(serve_requests(dialogs.clone(), incoming));
        tracing::info!(event = "sip.started", bind = %cfg.sip_bind, public = %public, port, "SIP endpoint listening");
        Ok(Arc::new(Self { dialogs, local: SocketAddr::new(public, port), t1 }))
    }

    pub fn dialog_layer(&self) -> &Arc<DialogLayer> {
        &self.dialogs
    }
}

/// Requests the peers send us: in-dialog ones go to their dialog (BYE, re-INVITE, UPDATE, OPTIONS: the call's state
/// loop answers them); an out-of-dialog OPTIONS (a keepalive) gets 200; anything else, an INVITE included (inbound
/// calls stay on Asterisk), 403.
async fn serve_requests(dialogs: Arc<DialogLayer>, mut incoming: TransactionReceiver) {
    while let Some(mut tx) = incoming.recv().await {
        let in_dialog = tx.original.to_header().ok().and_then(|t| t.tag().ok().flatten()).is_some();
        if in_dialog {
            match dialogs.match_dialog(&tx) {
                Some(mut d) => {
                    tokio::spawn(async move { d.handle(&mut tx).await });
                }
                None => {
                    let _ = tx.reply(rsip::StatusCode::CallTransactionDoesNotExist).await;
                }
            }
            continue;
        }
        let status = match tx.original.method {
            rsip::Method::Options => rsip::StatusCode::OK,
            rsip::Method::Ack => continue,
            _ => rsip::StatusCode::Forbidden,
        };
        tracing::debug!(event = "sip.request", method = %tx.original.method, status = %status, "out-of-dialog request");
        tokio::spawn(async move { tx.reply(status).await });
    }
}

#[cfg(test)]
mod tests {
    use super::testpeer::{Script, TestPeer};
    use crate::campaign::testcall;
    use crate::config::{Config, Telephony};
    use crate::dograh::Store;
    use crate::testkit::CAMPAIGN_SCHEMA;
    use std::sync::Arc;
    use std::time::Duration;

    /// `TELEPHONY=sip`: the SIP backend is built from the settings alone (Asterisk unreachable), and
    /// `OUTBOUND_TEST_CALL` dials through it to the peer.
    #[tokio::test]
    async fn sip_mode_starts_without_asterisk() {
        let peer = TestPeer::start(Script::Reject(486)).await;
        let Some((store, db_url)) = Store::for_test(
            "t_sip_mode",
            &format!(
                r#"{CAMPAIGN_SCHEMA}
                INSERT INTO organization_configurations (organization_id, key, value)
                  VALUES (3, 'TELEPHONY_CONFIGURATION', '{{"provider":"ari","sip_technology":"SIP","outbound_trunk":"p"}}');
                INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);"#
            ),
        )
        .await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let peers = std::env::temp_dir().join(format!("vaani-peers-{}.json", rand::random::<u32>()));
        std::fs::write(&peers, format!(r#"{{"p": {{"host": "127.0.0.1", "port": {}}}}}"#, peer.addr.port())).unwrap();
        let mut cfg = Config::for_test(&db_url);
        cfg.telephony = Telephony::Sip;
        cfg.ari_url = "http://127.0.0.1:1".into();
        cfg.sip_bind = "127.0.0.1:0".parse().unwrap();
        cfg.sip_public_ip = Some("127.0.0.1".parse().unwrap());
        cfg.sip_peers_path = peers.to_string_lossy().into_owned();
        cfg.rtp_port_min = 31000;
        cfg.rtp_port_max = 31064;

        let placer = super::start(Arc::new(cfg), store.clone()).await.unwrap();
        let tc = testcall::TestCall { number: "9876543210".into(), org_id: 3, workflow_id: 42 };
        testcall::run(store, Arc::new(placer.clone()), tc, Duration::from_secs(30)).await.unwrap();
        for _ in 0..200 {
            if peer.invites().len() == 1 {
                let _ = std::fs::remove_file(&peers);
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the peer never got the INVITE");
    }
}
