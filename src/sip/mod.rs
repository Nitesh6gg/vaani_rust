// The module is wired into main in Task 11 (TELEPHONY=sip); until then most of it is unused by the binary.
#![allow(dead_code)]

pub mod dial;
pub mod g711;
pub mod invite;
pub mod media;
pub mod peers;
pub mod status;
#[cfg(test)]
mod testpeer;

use crate::config::Config;
use anyhow::{Context, Result};
use rsipstack::EndpointBuilder;
use rsipstack::dialog::dialog_layer::DialogLayer;
use rsipstack::sip::{self as rsip, prelude::HeadersExt};
use rsipstack::transaction::TransactionReceiver;
use rsipstack::transaction::endpoint::{EndpointInnerRef, EndpointOption};
use rsipstack::transport::{TransportLayer, udp::UdpConnection};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The process's one SIP endpoint (UDP on `SIP_BIND`) and its dialog layer. The transport is created only here
/// (encryption-ready: a TLS listener would be added here).
pub struct SipStack {
    endpoint: EndpointInnerRef,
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
        Ok(Arc::new(Self { endpoint: endpoint.inner.clone(), dialogs, local: SocketAddr::new(public, port), t1 }))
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
