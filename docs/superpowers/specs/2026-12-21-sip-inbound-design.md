# Direct SIP inbound calls — design

Status: for approval · Branch: `sip` (builds on `2026-12-19-sip-direct-calling-design.md`, the outbound half)

## 1. Intent

Today a box with `TELEPHONY=sip` places Vaani's outbound calls straight to the SIP peers, but it cannot take a call:
an INVITE that is not part of a call we placed gets **403** (`serve_requests` in `src/sip/mod.rs`), and such a box has
no Asterisk connection, so inbound calls only work on a box still running `TELEPHONY=ari`.

This adds the other direction: **FreeSWITCH, Asterisk or a SIP provider sends an INVITE straight to the engine, and the
agent answers it**, with no Asterisk in between. It is what the user did earlier with FreeSWITCH sending INVITEs to a
LiveKit SIP server.

Example: FreeSWITCH at 192.168.26.230 gets a call for 08012345678 and sends `INVITE sip:08012345678@192.168.26.88`.
The engine checks .230 is a known peer, rings while it loads the workflow and opens Sarvam STT, then answers 200 OK; the
caller hears the agent's greeting; whoever hangs up sends BYE; the call is saved in Dograh as an inbound call, with its
recording and transcript.

## 2. Goals, non-goals, anti-goals

**Goals**
- A SIP-mode box answers INVITEs from the peers in `SIP_PEERS`, and keeps placing outbound calls, on the same SIP port.
- **Every inbound call runs one workflow, `DOGRAH_WORKFLOW_ID`** (the user's choice: option A), exactly as an inbound
  call through Asterisk does today. The dialled and calling numbers reach the workflow as `called_number` /
  `caller_number`, as today.
- The caller is answered **only when the agent is ready** (workflow loaded, STT open), as over ARI; until then they ring.
  Not ready within `ANSWER_WAIT_SECONDS` → refused with 503 (the sender can try another server), never answered late.
- The call's Dograh run, call history, recording, transcript, cost and QA are the same as for an inbound ARI call.
- Same refusal rules as ARI: CPU over `LOAD_SHED_CPU_PERCENT` → 503 before anything is prepared; shutdown → 503 for
  new and ringing calls, BYE for answered ones. (`main.rs` gives the CPU guard only to the ARI manager today: SIP mode
  gets it too.)
- `TELEPHONY=ari` unchanged; SIP outbound unchanged.

**Non-goals (now)**
- Choosing the workflow by dialled number (Dograh's `number_workflow_map`) or by peer: option A was chosen. Adding the
  map later only changes where the workflow id comes from (section 5.3).
- Transfer (REFER or a second call), DTMF to the agent, encryption (TLS/SRTP), digest authentication of callers,
  REGISTER (the engine still never registers anywhere), late-offer INVITEs (no SDP in the INVITE), session timers.
- Providers reaching the engine over the internet: possible later if they send from fixed IPs (IP trust, as the
  peers), but one box has one `SIP_PUBLIC_IP`, and the firewall/NAT work is not part of this.

**Anti-goals (a failure even if calls connect)**
- Answering anything not from a known peer IP (port 5060 gets scanned).
- A caller answered into silence (answered before the agent is ready), or kept ringing past `ANSWER_WAIT_SECONDS`
  (default 10; 0 means no limit, as over ARI: an operator's explicit choice, and the caller's own side still gives up).
- A port, dialog or task left behind by any ending: CANCEL while ringing, refused call, BYE either way, missing ACK,
  shutdown.
- Inbound and outbound calls fighting over RTP ports.
- Breaking an engine invariant (`CLAUDE.md`): 20 ms pacer, `Frame` by value, two tasks per call, bounded queues, and
  **the RTP port bound before the SDP that names it is sent** (invariant 9).

## 3. Constraints

- The outbound SIP code (`src/sip/`) and its conventions: rsipstack 0.8.13 dialogs; trust by source IP; our own RTP
  module (`media.rs`: G.711, latching, dead-media timeout, error backoff); `assert_released` in tests.
- rsipstack's server side: `DialogLayer::get_or_create_server_invite(&tx, state_sender, None, contact)` returns the same
  `InviteDialog` type outbound uses (role Server), with `ringing`, `accept`, `reject`, `hangup`; the INVITE transaction
  must be driven with `dialog.handle(&mut tx)`; a caller's CANCEL is answered 487 by rsipstack and ends the dialog as
  `DialogState::Terminated`; no ACK in 64·T1 ends it as `Timeout`. (Builder: confirm the exact `TerminatedReason`s.)
- The peers send early offers (SDP in the INVITE), PCMU first, telephone-event 101 (Homer captures, outbound design 3).
- Same tests rules as the rest: mocks speaking real SIP/RTP, Postgres tests gated on `DOGRAH_TEST_DB_URL`, poll never
  sleep, fmt + clippy clean.

## 4. Approaches

**Workflow choice** (the user's decision): A — one workflow for all, `DOGRAH_WORKFLOW_ID`, **chosen**: simplest, same as
ARI today. B — by dialled number from Dograh's `number_workflow_map` (new numbers need no engine change; more code). C —
per peer in the peers file (coarse; a second place for settings).

**Where it lives:**
1. **Inside the SIP module, sharing the one SIP endpoint, port pool, media code and call-running code with outbound**
   — **chosen**. One SIP port per box, so the peers send both directions to the same address, and an answered call is
   the same thing whichever side started it.
2. A second SIP listener or process for inbound: rejected; it duplicates the endpoint, the port pool and the call code,
   and needs a second port.
3. Keep Asterisk in front for inbound (today): works, but it is what this replaces.

## 5. The design

### 5.1 Who may call

An out-of-dialog INVITE is accepted only when its **source IP** (the UDP packet's address, not a header) is the `host`
of a peer in `SIP_PEERS`. Anything else gets 403, as today, counted in `vaani_calls_rejected_total{reason="not_a_peer",
direction="inbound"}`, logged at DEBUG (scans would flood INFO).

**On/off:** inbound is on when `DOGRAH_WORKFLOW_ID` is set (non-zero) in SIP mode. When it isn't, every INVITE keeps
getting 403 and startup logs once that inbound SIP is off and why. *(My call: no new setting; the workflow id is what
inbound needs anyway. The peers only send INVITEs to the engine once someone configures them to.)*

### 5.2 The call, step by step

1. **INVITE arrives** from a peer. `serve_requests` hands it to the inbound handler (new, `src/sip/answer.rs`) instead
   of answering 403. The handler creates the server dialog (`get_or_create_server_invite`) and keeps
   `dialog.handle(&mut tx)` running for the INVITE's whole life: rsipstack answers a CANCEL (487) only inside it.
   It sends **100 Trying**.
2. **Quick refusals** (no port, nothing prepared):
   - shutting down → 503;
   - CPU over the limit → 503 (`call_rejected("cpu","inbound")`, as ARI);
   - no SDP, or the offer has neither PCMU nor PCMA → 488 Not Acceptable Here;
   - no free RTP port → 503.
3. **Ringing**: bind the RTP port from the shared pool, then send **180 Ringing** (no SDP: the caller's side plays its
   own ringback). Then prepare the agent (`callagent::prepare`: workflow + STT) under a `PREPARE_CONCURRENCY` limit,
   with the whole wait from the INVITE bounded by `ANSWER_WAIT_SECONDS`, as `Manager::setup` does.
4. **Not ready** (timeout, prepare failed): **503**, port freed, no Dograh run (as an ARI caller refused before its
   answer). Every refusal (`reject`) is followed by `remove_dialog`: rsipstack terminates a rejected dialog but leaves it
   in the layer. `call.answer_wait_expired` / `call.setup_failed` logged as ARI does.
5. **Caller hung up while ringing** (CANCEL): rsipstack answers 487; preparing stops (its cancel token), the port is
   freed, nothing recorded. Logged as `sip.cancel` with `who="caller"`.
6. **Answer**: 200 OK with our SDP answer (5.4) on the already-bound port, then wait for the caller's ACK. From the ACK
   it is **the same answered call as outbound**: media, agent, backstop, `serve_dialog` for BYE/re-INVITE/UPDATE/OPTIONS,
   `end`, post-call record. A CANCEL that crosses the 200 (caller gets 487) ends it before the ACK as `sip.cancel`; no
   ACK within 64·T1 → `sip.no_ack`, port freed, nothing recorded (the call never started).
7. **Record**: a new Dograh run is created while the agent runs (as ARI inbound: `RunCall`, `direction: "inbound"`),
   completed after the call with the recording and transcript.

### 5.3 Call identity and numbers

- Our `call_id`: `vaani-sip-in-<13 hex>` (outbound uses `vaani-sip-`), on every log line; the SIP `Call-ID` is logged
  once as `sip_call_id` on `sip.invite_in`, to find the call in Homer.
- `called_number`: the Request-URI user part (fallback: the To user). `caller_number`: the From user part. Used as given:
  no prefix rewriting.
- Workflow: `DOGRAH_WORKFLOW_ID` (`CallInfo { workflow_id: None, run_id: None, direction: "inbound", .. }`, which
  `prepare` already resolves to it). A later per-number choice changes only this line.
- The run's initial context keeps `"provider": "ari"`, as ARI inbound runs and SIP outbound runs already say *(my call:
  Dograh's own UI and jobs may read it, and every Vaani run already says "ari"; no change to `RunCall`)*.

### 5.4 SDP

- Parse the offer with the existing `parse_answer` (rename to `parse_sdp`: it already reads `c=`, the audio `m=` port,
  and the first of PCMU/PCMA in the offer's order).
- Our answer: the offer's chosen codec only, 20 ms, `sendrecv`, our public IP and the bound port, a random session id
  kept for the call (re-INVITE/UPDATE answers reuse it unchanged, as outbound does). *(My call: no telephone-event in
  the answer — we don't take DTMF, and echoing the offer's event payload number is a detail for when we do.)*
- RTP goes to the offer's address; the media module's latch then follows where the peer actually sends from (as
  outbound).

### 5.5 Shared code (the refactor)

- **Port pool** moves from `SipPlacer` to something both directions share (e.g. `SipStack` or an `Arc<PortAllocator>`
  passed to both), with the same `MEDIA_PORTS_IN_USE` accounting.
- **The answered-call code** in `SipPlacer::run_answered` (media start, hangup closure, backstop, `handler::run`, `end`,
  `rtp.summary`, post-call) becomes one function both directions call, taking the `InviteDialog` (one type for both
  roles; `hangup` sends the BYE either way), the run to use (existing for outbound, created for inbound), and what to
  report when it ends (outbound's `done(outcome)`; nothing for inbound).
- **`serve_dialog`** is used as is.
- **One task tracker and one stopping token** for both directions, so `shutdown` waits for inbound calls and their
  records too, and cancels ringing inbound calls (503) as it CANCELs ringing outbound ones.

### 5.6 Logs and metrics

INFO tells the story, as outbound: `sip.invite_in` (peer, caller, called, `sip_call_id`), `sip.ringing`,
`sip.answered`, `sip.cancel` / `sip.refused` (code, reason), `sip.bye` (who), then the usual `call.summary`,
`rtp.summary`, `run.completed`. Metrics: `call_started("inbound")`, `CALLS_ACTIVE`, `call_rejected(reason, "inbound")`
with reasons `not_a_peer`, `cpu`, `answer_wait`, `setup_failed`, `no_codec`, `no_port`, `shutdown`.

### 5.7 Docs

`docs/operations/RUNBOOK.md` SIP section: how to point a peer at the engine (FreeSWITCH gateway / Asterisk peer example, our IP and
port, PCMU), the on/off rule, the refusal codes, and inbound steps on the real-calls checklist. README status line.

## 6. Tests (each fails if its behaviour breaks)

The test peer (`src/sip/testpeer.rs`) learns to **call** the engine: send an INVITE with an offer (PCMU or PCMA, or
none), record the provisional and final responses, ACK, send/receive RTP, CANCEL, BYE, or skip the ACK.

1. A peer's INVITE is answered only after the agent is ready (180 first, 200 after `prepare`), and the caller hears
   the greeting (non-silent RTP); with Postgres, the run is created and completed as `inbound` with its recording.
2. An INVITE from an IP not in `SIP_PEERS` → 403; nothing bound, no dialog.
3. `DOGRAH_WORKFLOW_ID` unset → 403 (inbound off).
4. Offer without PCMU/PCMA, and INVITE without SDP → 488.
5. A PCMA offer gets a PCMA answer, and audio round-trips in A-law.
6. Not ready within `ANSWER_WAIT_SECONDS` (slow STT mock) → 503, everything released.
7. CANCEL while ringing → 487, preparing stopped, released, no run.
8. CPU over the limit → 503 before any port is taken.
9. The caller's BYE ends the call within a tick (RTP stops); the agent's hangup sends BYE.
10. No ACK after the 200 → the call ends and is released.
11. Shutdown: a ringing inbound call gets 503, an answered one a BYE; shutdown waits for its record.
12. Inbound and outbound calls at once share the port pool with no port used twice.
13. The RTP port is bound before the 200 that names it (the peer sends RTP the instant it gets the 200 and it is
    heard).

Every exit path ends with `assert_released` (no port in use, no dialog left).

## 7. Left to the builder

The exact shape of the shared answered-call function and how it abstracts the two dialog types; file split inside
`src/sip/`; log field names beyond those above; the test peer's API.
