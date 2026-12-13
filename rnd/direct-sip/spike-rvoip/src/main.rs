//! Direct-SIP spike B: rvoip-sip (SIP + RTP + G.711 inside). Answers every INVITE, turns the
//! caller's decoded audio into 16 kHz frames, and sends frames back on a 20 ms ticker (an echo
//! "agent") -- the same per-call work as spike A.
//! Usage: spike-rvoip <sip-port>

#[path = "../../common/media.rs"]
mod media;

use media::*;
use rvoip_media_core::types::AudioFrame;
use rvoip_sip::{CallHandlerDecision, CallbackPeer, Config};
use std::sync::atomic::Ordering::Relaxed;
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let port: u16 = std::env::args().nth(1).and_then(|p| p.parse().ok()).unwrap_or(5060);
    spawn_reporter();
    let peer = CallbackPeer::builder(Config::local("spike", port).with_media_ports(20000, 40000))
        .on_incoming(|_call| async { CallHandlerDecision::Accept })
        .on_established(|handle| async move {
            let audio = handle.audio().await?;
            let (sender, mut receiver) = audio.split();
            ACTIVE.fetch_add(1, Relaxed);
            CALLS.fetch_add(1, Relaxed);
            let (in_tx, mut in_rx) = mpsc::channel::<Frame>(50);
            // Reader: decoded 8 kHz PCM → 16 kHz frames → the agent's bounded inbox. Ends when the call does.
            let reader = tokio::spawn(async move {
                let mut f: Frame = [0; 640];
                while let Some(a) = receiver.recv().await {
                    pcm8k_to_frame(&a.samples, &mut f);
                    RX.fetch_add(1, Relaxed);
                    if in_tx.try_send(f).is_err() {
                        RX_DROPPED.fetch_add(1, Relaxed);
                    }
                }
            });
            // Writer: the 20 ms pacer; echoes the newest frame heard (or silence) back.
            tokio::spawn(async move {
                let mut tick = ticker();
                let (mut reply, mut out): (Frame, [i16; 160]) = ([0; 640], [0; 160]);
                let (mut ts, mut last) = (0u32, tokio::time::Instant::now());
                loop {
                    let at = tick.tick().await;
                    if reader.is_finished() || !sender.is_open() {
                        break;
                    }
                    if at.duration_since(last) > std::time::Duration::from_millis(30) {
                        LATE_TICKS.fetch_add(1, Relaxed);
                    }
                    last = at;
                    while let Ok(f) = in_rx.try_recv() {
                        reply = f;
                    }
                    frame_to_pcm8k(&reply, &mut out);
                    ts = ts.wrapping_add(160);
                    if sender.send(AudioFrame::new(out.to_vec(), 8000, 1, ts)).await.is_ok() {
                        TX.fetch_add(1, Relaxed);
                    }
                }
                ACTIVE.fetch_sub(1, Relaxed);
            });
            Ok(())
        })
        .build()
        .await?;
    println!("spike-rvoip listening on 127.0.0.1:{port}");
    peer.run().await?;
    Ok(())
}
