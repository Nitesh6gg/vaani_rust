//! Ending a call: everything it holds released exactly once, and every call at shutdown.

use super::*;

impl Manager {
    /// Idempotent: cancels the call and releases what it holds, each resource
    /// taken exactly once, so a second StasisEnd (the other leg) or a racing
    /// setup can't double-free a port or delete a bridge twice.
    pub(super) fn teardown(self: &Arc<Self>, call: &Arc<Call>) {
        call.cancel.cancel();
        let (port, bridge, ext, active, first, transferred) = {
            let mut r = call.res.lock().unwrap();
            let first = !r.ended;
            r.ended = true;
            r.listener = None; // closes the socket if the media plane never took it
            (
                r.port.take(),
                r.bridge.take(),
                std::mem::take(&mut r.external_requested),
                std::mem::take(&mut r.counted_active),
                first,
                r.transferred.take(),
            )
        };
        {
            let mut calls = self.calls.lock().unwrap();
            calls.remove(&call.info.id);
            calls.remove(&call.external_id);
            if let Some(t) = &transferred {
                calls.remove(t);
            }
        }
        if let Some(p) = port {
            self.ports.free(p);
            metrics::MEDIA_PORTS_IN_USE.store(self.ports.in_use() as u64, Relaxed);
        }
        if active {
            metrics::CALLS_ACTIVE.fetch_sub(1, Relaxed);
            metrics::CALL_DURATION_SECONDS.observe(call.started.elapsed().as_secs_f64());
        }
        if first {
            crate::telemetry::end_call(&call.info.id);
            if !active {
                crate::telemetry::forget_call(&call.info.id); // never bridged: no run to record after it
            }
            tracing::debug!(call_id = %call.info.id, event = "call.teardown", "tearing down call");
            if let Some(out) = &call.out {
                self.finish_outbound(&call.info.id, out);
            }
        }
        if bridge.is_none() && !ext && !first && transferred.is_none() {
            return;
        }
        let (m, call) = (self.clone(), call.clone());
        self.tracker.spawn(async move {
            // Hangups are routine 404s when the far end beat us to it: debug-level.
            // A bridge that survives holds Asterisk resources with no event that
            // would ever clean it up: that one warns.
            if let Some(b) = bridge
                && let Err(e) = m.ari.delete_bridge(&b).await
            {
                tracing::warn!(call_id = %call.info.id, error = %e, "failed to delete bridge");
            }
            // Retried: usually a quick 404 (the caller hung up), but when it's Vaani ending the call (the backstop,
            // a dead media plane) a lost request leaves the caller on the line.
            if let Err(e) = m.ari.hangup_until_gone(&call.info.id).await {
                tracing::warn!(call_id = %call.info.id, event = "call.hangup_failed", error = %format!("{e:#}"), "teardown: hanging up the caller failed");
            }
            if ext && let Err(e) = m.ari.hangup(&call.external_id).await {
                tracing::debug!(call_id = %call.info.id, error = %e, "hangup of externalMedia channel failed");
            }
            if let Some(t) = transferred
                && let Err(e) = m.ari.hangup(&t).await
            {
                tracing::debug!(call_id = %call.info.id, error = %e, "hangup of the transfer destination failed");
            }
        });
    }

    pub(super) fn teardown_all(self: &Arc<Self>) {
        let calls: Vec<_> = {
            let mut seen = std::collections::HashSet::new();
            self.calls.lock().unwrap().values().filter(|c| seen.insert(c.info.id.clone())).cloned().collect()
        };
        for c in calls {
            self.teardown(&c);
        }
    }
}
