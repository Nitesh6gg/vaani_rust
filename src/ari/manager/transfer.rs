//! Transfer to a person: dial the destination, wait for its answer, swap it into the bridge in place of the agent.

use super::*;

impl Manager {
    /// Dials `destination` for `call` and waits until it answers, fails, or times
    /// out. On answer it returns the function that swaps the destination into the
    /// bridge in place of the agent's media leg and stops the agent. Mirrors
    /// Dograh's ARI transfer: originate into the same Stasis app with
    /// "transfer,<id>" args, then swap the bridge on answer.
    pub(super) async fn transfer(self: &Arc<Self>, call: &Arc<Call>, destination: &str, timeout: Duration) -> anyhow::Result<ConnectFn> {
        use anyhow::Context;
        let dest_id = format!("vaani-xfer-{}", &uuid_v4()[..13]);
        let (tx, mut rx) = mpsc::channel(2);
        self.transfers.lock().unwrap().insert(dest_id.clone(), tx);
        let forget = |m: &Self| {
            m.transfers.lock().unwrap().remove(&dest_id);
        };

        let app_args = format!("{TRANSFER_APP_ARG},{}", call.info.id);
        if let Err(e) = self.ari.originate(destination, &app_args, timeout.as_secs(), &dest_id, &call.info.caller_number).await {
            forget(self);
            return Err(e).with_context(|| format!("could not dial {destination}"));
        }
        tracing::info!(call_id = %call.info.id, transfer_channel = %dest_id, destination, "transfer leg dialing");

        let outcome = tokio::select! {
            s = rx.recv() => s,
            _ = tokio::time::sleep(timeout + TRANSFER_ANSWER_SLACK) => None,
            _ = call.cancel.cancelled() => None,
        };
        forget(self);
        match outcome {
            Some(TransferSignal::Answered) => {
                let (m, c) = (self.clone(), call.clone());
                Ok(Box::new(move || Box::pin(async move { m.connect_transfer(&c, &dest_id).await })))
            }
            Some(TransferSignal::Failed(cause)) => anyhow::bail!("transfer destination did not answer ({cause})"),
            None => {
                let _ = self.ari.hangup(&dest_id).await; // gave up, or the caller hung up while it rang
                if call.cancel.is_cancelled() {
                    anyhow::bail!("the call ended while the transfer rang")
                } else {
                    anyhow::bail!("transfer destination did not answer in time")
                }
            }
        }
    }

    /// Puts the answered destination into the call's bridge, takes the agent's
    /// externalMedia leg out, and stops the agent. From here the call is caller <->
    /// destination; teardown ends both together.
    async fn connect_transfer(self: &Arc<Self>, call: &Arc<Call>, dest_id: &str) -> anyhow::Result<()> {
        let bridge = {
            let r = call.res.lock().unwrap();
            if r.ended { None } else { r.bridge.clone() }
        };
        let Some(bridge) = bridge else {
            let _ = self.ari.hangup(dest_id).await;
            anyhow::bail!("call ended before the transfer could connect");
        };
        // Add the destination before removing the agent, so the caller never sits in a bridge alone.
        if let Err(e) = self.ari.add_to_bridge(&bridge, &[dest_id]).await {
            let _ = self.ari.hangup(dest_id).await;
            return Err(e.context("could not connect the transfer"));
        }
        // The caller can hang up during add_to_bridge's round trip: re-check under the
        // lock teardown reads `transferred` with, so either this sees the teardown and
        // hangs the destination up itself, or teardown's cleanup sees it and does.
        let ended = {
            let mut r = call.res.lock().unwrap();
            if !r.ended {
                r.transferred = Some(dest_id.to_string());
                r.external_requested = false; // hung up on purpose below
                let mut calls = self.calls.lock().unwrap();
                calls.insert(dest_id.to_string(), call.clone());
                // The agent's leg is about to be hung up on purpose; its StasisEnd must not tear the call down.
                calls.remove(&call.external_id);
            }
            r.ended
        };
        if ended {
            let _ = self.ari.hangup(dest_id).await;
            anyhow::bail!("call ended while the transfer was connecting");
        }
        if let Err(e) = self.ari.remove_from_bridge(&bridge, &call.external_id).await {
            tracing::debug!(call_id = %call.info.id, error = %e, "removing the agent leg from the bridge failed");
        }
        call.media_cancel.cancel(); // stops the media plane and the agent (STT/TTS connections close)
        let _ = self.ari.hangup(&call.external_id).await;
        Ok(())
    }

    /// A transfer destination answered (it only enters Stasis once answered).
    pub(super) fn on_transfer_answered(&self, channel_id: &str) {
        let tx = self.transfers.lock().unwrap().get(channel_id).cloned();
        match tx {
            Some(tx) => {
                let _ = tx.try_send(TransferSignal::Answered);
            }
            // Answered after we gave up (timeout, caller hung up): nobody is waiting
            // for it, so don't leave it connected to nothing.
            None => {
                tracing::warn!(channel_id, "transfer leg answered but no transfer is waiting; hanging it up");
                let (ari, id) = (self.ari.clone(), channel_id.to_string());
                self.tracker.spawn(async move {
                    let _ = ari.hangup(&id).await;
                });
            }
        }
    }
}
