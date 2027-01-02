//! Ringing to answered: the agent prepared while the caller rings, the answer-wait limit, the media port bound
//! BEFORE Asterisk hears of it (invariant #9), the externalMedia channel, and the setup timer.

use super::*;

/// `f`, or `AnswerWaitExpired` if `deadline` (when there is one) comes first.
pub(super) async fn within<T>(deadline: Option<tokio::time::Instant>, f: impl Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    match deadline {
        Some(d) => tokio::time::timeout_at(d, f).await.map_err(|_| anyhow::Error::new(AnswerWaitExpired))?,
        None => f.await,
    }
}

impl Manager {
    pub(in crate::ari) fn start_call(self: &Arc<Self>, channel: crate::ari::Channel) {
        // A call we dialed is already answered (it only enters Stasis on answer).
        let out = self.outbound_for(&channel.id);
        // Over the CPU limit, a new caller is refused before it is answered, as congestion (SIP 503): the
        // trunk can try another server, and the calls already up keep their CPU. Calls we placed ourselves
        // are not refused here (the dialer stops placing them while overloaded).
        if out.is_none() && self.overloaded.get().is_some_and(|f| f()) {
            metrics::call_rejected("cpu", "inbound");
            tracing::warn!(call_id = %channel.id, event = "call.rejected", reason = "cpu", "call refused: cpu over the limit");
            let (m, id) = (self.clone(), channel.id);
            self.tracker.spawn(async move {
                if let Err(e) = m.ari.hangup_reason(&id, "congestion").await {
                    tracing::debug!(call_id = %id, error = %e, "hangup failed");
                }
            });
            return;
        }
        let external_id = format!("vaani-ext-{}", &uuid_v4()[..13]);
        let cancel = CancellationToken::new();
        let call = Arc::new(Call {
            info: match &out {
                // The caller ID we showed, and the number we dialed.
                Some(o) => CallInfo {
                    id: channel.id.clone(),
                    caller_number: o.caller_id.clone(),
                    called_number: o.called.clone(),
                    direction: "outbound",
                    workflow_id: Some(o.workflow_id),
                    run_id: Some(o.run_id),
                    variables: o.variables.clone(),
                },
                None => CallInfo {
                    id: channel.id.clone(),
                    caller_number: channel.caller_number(),
                    called_number: channel.called_number(),
                    direction: "inbound",
                    workflow_id: None,
                    run_id: None,
                    variables: Default::default(),
                },
            },
            out,
            external_id: external_id.clone(),
            media_cancel: cancel.child_token(),
            cancel,
            arrived: CancellationToken::new(),
            started: std::time::Instant::now(),
            res: Mutex::new(Res::default()),
        });
        {
            // Registered under both ids before anything else runs, so a hangup
            // during setup can always find (and clean up) the call.
            let mut calls = self.calls.lock().unwrap();
            calls.insert(channel.id.clone(), call.clone());
            calls.insert(external_id, call.clone());
        }

        if self.cfg.max_call_duration > Duration::ZERO {
            self.backstop(&call, self.cfg.max_call_duration);
        }

        // The call's trace (a no-op unless OTLP export is on): every line about it carries its trace id.
        crate::telemetry::start_call(&call.info.id, &[("direction", call.info.direction.to_string())], call.info.run_id);

        // A call we placed is answered already: its setup clock starts now. An inbound caller's starts at its answer (in `setup`),
        // not while it rings: the time spent getting ready is `ANSWER_WAIT_SECONDS`' to bound, and must not eat the media channel's.
        if call.out.is_some() {
            self.arm_setup_timer(&call);
        }

        let m = self.clone();
        self.tracker.spawn(async move {
            if let Err(e) = m.setup(&call).await {
                if e.is::<AnswerWaitExpired>() {
                    metrics::call_rejected("answer_wait", "inbound");
                    tracing::warn!(call_id = %call.info.id, event = "call.answer_wait_expired", after_s = m.cfg.answer_wait.as_secs(),
                        "caller not answered within the answer wait; hanging up as congestion");
                } else if !call.cancel.is_cancelled() {
                    tracing::error!(call_id = %call.info.id, event = "call.setup_failed", error = %format!("{e:#}"), "call setup failed");
                }
                // A caller never answered is refused as congestion (SIP 503): the trunk can try another server.
                if call.out.is_none() && !call.res.lock().unwrap().answered {
                    let _ = m.ari.hangup_reason(&call.info.id, "congestion").await;
                }
                m.teardown(&call);
            } else if call.cancel.is_cancelled() {
                m.teardown(&call); // hung up while we were setting up: free what setup created since
            }
        });
    }

    /// If the media channel never enters Stasis (its event lost, Asterisk wedged) nothing else would ever end the call:
    /// hang it up after the setup timeout.
    fn arm_setup_timer(self: &Arc<Self>, call: &Arc<Call>) {
        let (m, c) = (self.clone(), call.clone());
        self.tracker.spawn(async move {
            tokio::select! {
                _ = c.cancel.cancelled() => {}
                _ = c.arrived.cancelled() => {}
                _ = tokio::time::sleep(m.cfg.setup_timeout) => {
                    tracing::warn!(call_id = %c.info.id, external_id = %c.external_id, event = "call.setup_timeout", after_s = m.cfg.setup_timeout.as_secs(),
                        "call setup timed out: its media channel never entered Stasis; hanging it up");
                    metrics::CALLS_SETUP_TIMEOUT.fetch_add(1, Relaxed);
                    m.teardown(&c);
                }
            }
        });
    }

    pub(super) async fn setup(self: &Arc<Self>, call: &Arc<Call>) -> anyhow::Result<()> {
        use anyhow::Context;
        let id = &call.info.id;
        // An inbound caller is answered only once the agent is ready to talk (workflow loaded, STT open), so
        // they hear the greeting, not silence; they ring meanwhile. How long they wait is bounded.
        let deadline = (call.out.is_none() && !self.cfg.answer_wait.is_zero())
            .then(|| tokio::time::Instant::from_std(call.started + self.cfg.answer_wait));
        if call.out.is_none() {
            let prepared = within(deadline, async {
                let _turn = self.prepare_sem.acquire().await.context("prepare limiter closed")?;
                callagent::prepare(&self.cfg, &self.store, &call.info, &call.cancel).await
            })
            .await?;
            call.res.lock().unwrap().prepared = Some(prepared);
        }
        // Only so many setups run against Asterisk at once; a burst waits here.
        let _permit = within(deadline, async { self.setup_sem.acquire().await.context("setup limiter closed") }).await?;
        if call.out.is_none() {
            self.ari.answer(id).await.context("answer")?;
            call.res.lock().unwrap().answered = true;
            self.arm_setup_timer(call);
        }

        // Listen BEFORE telling Asterisk where to connect (invariant #9). A port whose previous call is
        // still closing it is busy: put it back at the end of the line and take the next one.
        let (port, listener) = {
            let mut tries = 0;
            loop {
                let port = self.ports.alloc().context("no free media port")?;
                metrics::MEDIA_PORTS_IN_USE.store(self.ports.in_use() as u64, Relaxed);
                match TcpListener::bind(("0.0.0.0", port)).await {
                    Ok(l) => break (port, l),
                    Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && tries < 2 => {
                        tries += 1;
                        tracing::warn!(call_id = %id, port, event = "media.port_busy", "media port still in use; trying the next one");
                        self.ports.free(port);
                    }
                    Err(e) => {
                        call.res.lock().unwrap().port = Some(port); // teardown frees it
                        return Err(e).with_context(|| format!("bind media port {port}"));
                    }
                }
            }
        };
        call.res.lock().unwrap().port = Some(port);
        call.res.lock().unwrap().listener = Some(listener);

        call.res.lock().unwrap().external_requested = true;
        self.ari
            .external_media_audiosocket(
                &call.external_id,
                &format!("{}:{port}", self.cfg.media_ip),
                &uuid_v4(),
                self.cfg.narrowband.asterisk,
            )
            .await
            .context("externalMedia")?;

        tracing::info!(call_id = %id, event = "call.answered", external_id = %call.external_id, port,
            caller_number = %call.info.caller_number, called_number = %call.info.called_number, direction = call.info.direction,
            "call answered, media socket listening, externalMedia staged");
        Ok(())
    }
}
