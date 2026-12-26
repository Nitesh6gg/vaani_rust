//! The live call: the media channel's arrival bridges the pair, the agent runs on the AudioSocket, the backstop.

use super::*;

impl Manager {
    /// The externalMedia channel entered Stasis: bridge the pair and run the call.
    pub(super) async fn complete_bridge(self: Arc<Self>, call: Arc<Call>) {
        let id = &call.info.id;
        let bridge = format!("vaani-br-{}", &uuid_v4()[..13]);
        let res = async {
            use anyhow::Context;
            let _permit = self.setup_sem.acquire().await.context("setup limiter closed")?;
            self.ari.create_bridge(&bridge).await.context("create bridge")?;
            call.res.lock().unwrap().bridge = Some(bridge.clone());
            self.ari.add_to_bridge(&bridge, &[id, &call.external_id]).await.context("add channels to bridge")
        }
        .await;
        if let Err(e) = res {
            tracing::error!(call_id = %id, event = "call.setup_failed", step = "bridge", error = %format!("{e:#}"), "call setup failed");
            return self.teardown(&call);
        }
        {
            let mut r = call.res.lock().unwrap();
            if r.ended {
                return; // torn down meanwhile; teardown cleaned the bridge it knew of
            }
            r.counted_active = true;
        }
        metrics::CALLS_ACTIVE.fetch_add(1, Relaxed);
        metrics::call_started(call.info.direction);
        tracing::info!(call_id = %id, event = "call.bridged", external_id = %call.external_id, bridge = %bridge, "call bridged");

        let ended = self.run_media(&call).await;
        // After a transfer the call carries on without the agent: caller <-> destination,
        // ended by either hanging up (StasisEnd). Anything else ends the call with the agent.
        if call.res.lock().unwrap().transferred.is_none() {
            self.teardown(&call);
        }
        if let Some(end) = ended {
            self.post.record(id, end).await;
        }
        crate::telemetry::forget_call(id);
    }

    pub(super) async fn run_media(self: &Arc<Self>, call: &Arc<Call>) -> Option<CallEnd> {
        let id = call.info.id.clone();
        let listener = call.res.lock().unwrap().listener.take()?;

        // An inbound call was prepared before it was answered. A call we placed is already answered: accept
        // Asterisk's connection WHILE loading its workflow and opening the STT, so the two overlap.
        let ready = call.res.lock().unwrap().prepared.take();
        let (conn, prepared) = tokio::join!(async { tokio::time::timeout(ACCEPT_TIMEOUT, listener.accept()).await }, async {
            match ready {
                Some(p) => Ok(p),
                None => callagent::prepare(&self.cfg, &self.store, &call.info, &call.cancel).await,
            }
        },);
        drop(listener); // one connection is all a call needs
        let stream = match conn {
            Ok(Ok((s, _))) => s,
            other => {
                let why = match other {
                    Ok(Err(e)) => e.to_string(),
                    _ => "timed out".into(),
                };
                tracing::warn!(call_id = %id, component = "media", event = "media.no_connection", error = %why, "audiosocket connection never arrived");
                return None;
            }
        };
        let prepared = match prepared {
            Ok(p) => p,
            // Without its workflow the agent has no prompt and nothing to say.
            Err(e) => {
                tracing::error!(call_id = %id, component = "dograh", event = "workflow.load_failed", error = %format!("{e:#}"), "agent: loading the dograh workflow failed; hanging up");
                return None;
            }
        };
        if call.cancel.is_cancelled() {
            return None;
        }

        // Without MAX_CALL_DURATION_SECONDS, the workflow's own limit (+ a grace for the goodbye) is the backstop:
        // the agent ends the call at its limit, and this tears it down if that hangup never took.
        if self.cfg.max_call_duration.is_zero() && prepared.max_duration() > Duration::ZERO {
            self.backstop(call, prepared.max_duration() + BACKSTOP_GRACE);
        }

        // The call's place in Dograh's history, created while the agent runs.
        let meta = prepared.run_meta();
        let run = if let Some(run_id) = call.info.run_id {
            // An outbound call's run exists already (the dialer made it before dialing, so even an
            // unanswered call is recorded): it starts now.
            let store = self.store.clone();
            tokio::spawn(async move { store.mark_run_running(run_id).await.map(|()| run_id) })
        } else {
            let (store, meta, rc) = (
                self.store.clone(),
                meta.clone(),
                RunCall {
                    call_id: id.clone(),
                    caller_number: call.info.caller_number.clone(),
                    called_number: call.info.called_number.clone(),
                },
            );
            tokio::spawn(async move { store.start_run(&meta, &rc).await })
        };

        if let Some(out) = &call.out {
            out.agent_started(); // from here its Dograh run is completed by the agent's own record
        }
        let media = media_call::spawn(
            id.clone(),
            stream,
            self.cfg.media_dead_timeout,
            call.media_cancel.child_token(),
            if self.runner.direct_media() { media_call::MediaMode::Direct } else { media_call::MediaMode::Tasks },
        );
        tracing::info!(call_id = %id, component = "media", event = "media.started", "audiosocket connected, media plane running");
        let stats = media.stats.clone();

        let (ari, hang_id) = (self.ari.clone(), id.clone());
        let hangup: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let (ari, hang_id) = (ari.clone(), hang_id.clone());
            tokio::spawn(async move {
                if let Err(e) = ari.hangup_until_gone(&hang_id).await {
                    tracing::warn!(call_id = %hang_id, event = "call.hangup_failed", error = %format!("{e:#}"),
                        "the agent's hangup never reached asterisk; the call stays up until max duration or the caller hangs up");
                }
            });
        });
        let transfer: TransferFn = {
            let (m, c) = (self.clone(), call.clone());
            Arc::new(move |destination, timeout| {
                let (m, c) = (m.clone(), c.clone());
                Box::pin(async move { m.transfer(&c, &destination, timeout).await })
            })
        };
        let (agent_cfg, io) = prepared.into_agent(&self.cfg, &id, media, hangup, Some(transfer));
        let started = std::time::Instant::now();
        let (summary, finisher) = self.runner.run(agent_cfg, io, call.media_cancel.clone()).await;
        let duration = started.elapsed();
        if let Some(out) = &call.out {
            out.agent_done(summary.end_reason);
        }

        log_summary(&id, duration, &summary, &stats);
        Some(CallEnd { meta, run, summary, finisher, duration })
    }

    /// A backstop against a wedged call burning billable telephony time: tears it down `after` from now.
    pub(super) fn backstop(self: &Arc<Self>, call: &Arc<Call>, after: Duration) {
        let (m, c) = (self.clone(), call.clone());
        self.tracker.spawn(async move {
            tokio::select! {
                _ = c.cancel.cancelled() => {}
                _ = tokio::time::sleep(after) => {
                    tracing::warn!(call_id = %c.info.id, event = "call.max_duration_backstop", after_s = after.as_secs(), "max call duration reached; hanging up");
                    m.teardown(&c);
                }
            }
        });
    }
}
