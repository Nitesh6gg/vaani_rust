//! Direct-SIP spike A: rsipstack (SIP) + rustrtc (RTP). Answers every INVITE with G.711, turns the
//! caller's audio into 16 kHz frames, and sends frames back on a 20 ms ticker (an echo "agent").
//! Usage: spike-rsip <sip-port>

#[path = "../../common/media.rs"]
mod media;

use media::*;
use rsipstack::dialog::dialog::{Dialog, DialogState, DialogStateReceiver, DialogStateSender};
use rsipstack::dialog::dialog_layer::DialogLayer;
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::sip as rsip;
use rsipstack::transaction::TransactionReceiver;
use rsipstack::transport::{TransportLayer, udp::UdpConnection};
use rsipstack::EndpointBuilder;
use rustrtc::config::{AudioCapability, MediaCapabilities, RtcConfiguration, RtcpMuxPolicy};
use rustrtc::media::frame::{AudioFrame, MediaSample};
use rustrtc::media::track::{MediaStreamTrack, sample_track};
use rustrtc::media::MediaKind;
use rustrtc::peer_connection::{PeerConnection, RtpCodecParameters, RtpSenderBuilder, TransceiverDirection};
use rustrtc::sdp::{SdpType, SessionDescription};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Each live call's token, cancelled when its dialog terminates (BYE) -- the dialog's own
/// cancel_token fires only once the dialog is torn down, ~20 s later.
static LIVE: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, CancellationToken>>> =
    std::sync::LazyLock::new(Default::default);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let port: u16 = std::env::args().nth(1).and_then(|p| p.parse().ok()).unwrap_or(5060);
    let token = CancellationToken::new();
    let transport = TransportLayer::new(token.clone());
    let conn = UdpConnection::create_connection(format!("127.0.0.1:{port}").parse()?, None, Some(token.child_token())).await?;
    transport.add_transport(conn.into());
    let endpoint = EndpointBuilder::new().with_cancel_token(token.clone()).with_transport_layer(transport).build();
    let incoming = endpoint.incoming_transactions()?;
    let dialogs = Arc::new(DialogLayer::new(endpoint.inner.clone()));
    let (state_tx, state_rx) = dialogs.new_dialog_state_channel();
    let contact = rsip::Uri::try_from(format!("sip:spike@127.0.0.1:{port}"))?;
    spawn_reporter();
    println!("spike-rsip listening on 127.0.0.1:{port}");
    tokio::select! {
        _ = endpoint.serve() => {}
        r = serve_requests(dialogs.clone(), incoming, state_tx, contact) => r?,
        _ = serve_dialogs(dialogs.clone(), state_rx) => {}
    }
    Ok(())
}

async fn serve_requests(dialogs: Arc<DialogLayer>, mut incoming: TransactionReceiver, state_tx: DialogStateSender, contact: rsip::Uri) -> anyhow::Result<()> {
    use rsip::prelude::HeadersExt;
    while let Some(mut tx) = incoming.recv().await {
        if tx.original.to_header()?.tag()?.is_some() {
            match dialogs.match_dialog(&tx) {
                Some(mut d) => {
                    tokio::spawn(async move { d.handle(&mut tx).await });
                }
                None => tx.reply(rsip::StatusCode::CallTransactionDoesNotExist).await?,
            }
            continue;
        }
        match tx.original.method {
            rsip::Method::Invite | rsip::Method::Ack => match dialogs.get_or_create_server_invite(&tx, state_tx.clone(), None, Some(contact.clone())) {
                Ok(mut d) => {
                    tokio::spawn(async move { d.handle(&mut tx).await });
                }
                Err(_) => tx.reply(rsip::StatusCode::CallTransactionDoesNotExist).await?,
            },
            _ => tx.reply(rsip::StatusCode::OK).await?,
        }
    }
    Ok(())
}

async fn serve_dialogs(dialogs: Arc<DialogLayer>, mut states: DialogStateReceiver) {
    while let Some(state) = states.recv().await {
        match state {
            DialogState::Calling(id) => {
                if let Some(Dialog::Invite(d)) = dialogs.get_dialog(&id) {
                    let call = d.cancel_token().child_token();
                    LIVE.lock().unwrap().insert(id.call_id.clone(), call.clone());
                    tokio::spawn(async move {
                        if let Err(e) = answer(d, call).await {
                            eprintln!("call failed: {e:#}");
                        }
                    });
                }
            }
            DialogState::Terminated(id, _) => {
                if let Some(t) = LIVE.lock().unwrap().remove(&id.call_id) {
                    t.cancel();
                }
                dialogs.remove_dialog(&id);
            }
            _ => {}
        }
    }
}

async fn answer(d: InviteDialog, call: CancellationToken) -> anyhow::Result<()> {
    let offer = String::from_utf8_lossy(d.initial_request().body()).to_string();
    let alaw = offer.contains("PCMA") && !offer.contains("PCMU/8000");
    let mut cfg = RtcConfiguration::sip();
    cfg.bind_ips = vec!["127.0.0.1".parse()?];
    cfg.rtp_start_port = Some(20000);
    cfg.rtp_end_port = Some(40000);
    cfg.rtcp_mux_policy = RtcpMuxPolicy::Negotiate;
    let cap = if alaw { AudioCapability::pcma() } else { AudioCapability::pcmu() };
    let params = RtpCodecParameters { payload_type: cap.payload_type, name: cap.codec_name.clone(), clock_rate: 8000, channels: 1 };
    cfg.media_capabilities = Some(MediaCapabilities { audio: vec![cap], video: vec![], application: None, ..Default::default() });
    let pc = Arc::new(PeerConnection::new(cfg));
    let (source, track, _fb) = sample_track(MediaKind::Audio, 100);
    pc.set_remote_description(SessionDescription::parse(SdpType::Offer, &offer)?).await?;
    let t = pc.get_transceivers().into_iter().next().ok_or_else(|| anyhow::anyhow!("no audio in offer"))?;
    t.set_sender(Some(RtpSenderBuilder::new(track.clone(), rand_ssrc()).params(params.clone()).build()));
    t.set_direction(TransceiverDirection::SendRecv);
    pc.wait_for_gathering_complete().await;
    let ans = pc.create_answer().await?;
    pc.set_local_description(ans)?;
    let sdp = pc.local_description().map(|s| s.to_sdp_string()).unwrap_or_default();
    d.accept(Some(vec![rsip::Header::ContentType("application/sdp".into())]), Some(sdp.into_bytes()))?;

    ACTIVE.fetch_add(1, Relaxed);
    CALLS.fetch_add(1, Relaxed);
    let (in_tx, mut in_rx) = mpsc::channel::<Frame>(50);

    // Reader: caller RTP → 16 kHz frames → the agent's bounded inbox.
    let receiver = t.receiver().ok_or_else(|| anyhow::anyhow!("no receiver"))?;
    let rtrack = receiver.track();
    let rd_cancel = call.clone();
    let pc_events = pc.clone();
    tokio::spawn(async move {
        let mut f: Frame = [0; 640];
        loop {
            tokio::select! {
                _ = rd_cancel.cancelled() => break,
                _ = pc_events.recv() => {} // drain PeerConnection events
                s = rtrack.recv() => match s {
                    Ok(MediaSample::Audio(a)) if a.data.len() == 160 => {
                        g711_to_frame(&a.data, alaw, &mut f);
                        RX.fetch_add(1, Relaxed);
                        if in_tx.try_send(f).is_err() { RX_DROPPED.fetch_add(1, Relaxed); }
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        }
    });

    // Writer: the 20 ms pacer; echoes the newest frame heard (or silence) back as G.711.
    let mut tick = ticker();
    let mut out = [0u8; 160];
    let mut ts: u32 = 0;
    let mut last = tokio::time::Instant::now();
    let mut reply: Frame = [0; 640];
    loop {
        tokio::select! {
            _ = call.cancelled() => break,
            at = tick.tick() => {
                if at.duration_since(last) > std::time::Duration::from_millis(30) { LATE_TICKS.fetch_add(1, Relaxed); }
                last = at;
                while let Ok(f) = in_rx.try_recv() { reply = f; }
                frame_to_g711(&reply, alaw, &mut out);
                ts = ts.wrapping_add(160);
                let frame = AudioFrame { rtp_timestamp: ts, clock_rate: 8000, data: bytes::Bytes::copy_from_slice(&out), payload_type: Some(params.payload_type), ..Default::default() };
                if source.send_audio(frame).is_ok() { TX.fetch_add(1, Relaxed); }
            }
        }
    }
    pc.close();
    ACTIVE.fetch_sub(1, Relaxed);
    Ok(())
}

fn rand_ssrc() -> u32 {
    rustrtc::transports::ice::stun::random_u32()
}
