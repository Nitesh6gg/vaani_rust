# Direct SIP Inbound Calls Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `TELEPHONY=sip` box answers INVITEs from its `SIP_PEERS` with the agent (workflow `DOGRAH_WORKFLOW_ID`), on
the same SIP port and code its outbound calls use.

**Architecture:** The answered-call code in `src/sip/dial.rs` moves to a shared `src/sip/call.rs` (port pool, task
tracker, stopping token, media + agent + BYE + post-call). `serve_requests` routes out-of-dialog INVITEs from peer IPs
to a new `src/sip/answer.rs`, which refuses, rings, prepares the agent, answers 200 and hands the call to the shared
code. A new scripted SIP caller (`src/sip/testcaller.rs`) drives the tests.

**Tech Stack:** Rust 2024, tokio, rsipstack 0.8.13, our G.711/RTP module, tokio-postgres (Dograh).

**Spec:** `docs/superpowers/specs/2026-12-21-sip-inbound-design.md`

## Global Constraints

- Engine invariants (`CLAUDE.md`): 20 ms `new_ticker()` with `Skip`; `Frame = [u8; 640]` by value; two tasks per call,
  bounded channels; **the RTP port is bound before the SDP naming it is sent**; never `sleep(20ms)` loops.
- `anyhow` + `.context()`, no panic on a call path; `tracing` with `call_id` and `event` on every call line, INFO tells
  the call's story.
- Tests: real SIP/RTP on 127.0.0.1, mocks from `testkit`; Postgres tests skip without `DOGRAH_TEST_DB_URL` (fail with
  `REQUIRE_TEST_SERVICES=1`); wait by polling, never a fixed sleep; every exit path ends with `assert_released`
  (`ports.in_use() == 0 && dialog_layer().is_empty()`).
- `cargo fmt` (140 cols) and `cargo clippy --all-targets` clean before every commit; commit messages end with the
  session's attribution lines.
- Inbound on ⇔ `TELEPHONY=sip` and `DOGRAH_WORKFLOW_ID != 0`. Off: INVITEs get 403 as today; one INFO line
  `sip.inbound_off` at startup.
- Every inbound call runs `DOGRAH_WORKFLOW_ID` (`CallInfo.workflow_id = None`); the Dograh run keeps
  `"provider": "ari"` (`start_run` unchanged).
- Refusals: not a peer → 403; inbound off → 403; no SDP or neither PCMU nor PCMA → 488; shutdown, CPU over
  `LOAD_SHED_CPU_PERCENT`, no free RTP port, prepare failed, not ready within `ANSWER_WAIT_SECONDS` (0 = no limit) → 503.
  A rejected dialog is followed by `remove_dialog`.
- Metric reasons (`call_rejected(reason, "inbound")`): `not_a_peer`, `cpu`, `answer_wait`, `setup_failed`, `no_codec`,
  `no_port`, `shutdown`.
- Our inbound `call_id`: `vaani-sip-in-<13 hex>`. Events: `sip.invite_in` (peer, caller, called, `sip_call_id`),
  `sip.ringing`, `sip.answered`, `sip.cancel` (`who="caller"`), `sip.refused` (code, reason), `sip.bye` (who).

## Review Focus

1. **INVITE retransmitted over UDP** before our 100 → exactly one call, one port. Test in Task 2.
2. **Forged Via host** (a peer's IP in the Via, the packet from elsewhere) → 403: trust the packet's source, which
   rsipstack writes as the Via's `received=`. Test in Task 2.
3. **CANCEL crossing our 200** → the call is either fully up (then BYE ends it) or fully released, never a leaked port
   or dialog. Test in Task 3.
4. **A From with no number** (`"Anonymous" <sip:anonymous@host>`) and a To that differs from the Request-URI → the call
   still runs; `caller_number = "anonymous"`, `called_number` from the Request-URI. Test in Task 3.
5. **Re-INVITE on an inbound call** (FreeSWITCH hold or refresh) → 200 with our SDP answer unchanged. Test in Task 4.

---

### Task 1: Shared answered-call core

A pure move: outbound behaves exactly as before; the full existing suite is the gate.

**Files:**
- Create: `src/sip/call.rs`
- Modify: `src/sip/dial.rs`, `src/sip/mod.rs` (`mod call;`)

**Interfaces:**
- Produces (all `pub(super)` in `src/sip/call.rs`):
  - `struct Shared { stack: Arc<SipStack>, cfg: Arc<Config>, store: Store, post: Arc<PostCall>, ports: PortAllocator,
    tracker: TaskTracker, stopping: CancellationToken, overloaded: OnceLock<Probe<bool>>, prepare_sem: Semaphore }`
    (`prepare_sem` sized `cfg.prepare_concurrency`; `Probe` = `crate::campaign::runner::Probe`)
  - `fn Shared::new(stack: Arc<SipStack>, cfg: Arc<Config>, store: Store, post: Arc<PostCall>) -> Arc<Shared>`
  - `async fn Shared::bind_rtp(&self) -> Result<(u16 /*index*/, UdpSocket)>` (alloc + bind + `MEDIA_PORTS_IN_USE`;
    frees the index on a bind error) · `fn free_port(&self, index: u16)` · `fn rtp_port(&self, index: u16) -> u16`
  - `struct Live { id: String, info: CallInfo, port_index: u16, socket: UdpSocket, dialog: InviteDialog,
    cancel: CancellationToken, bye: Arc<AtomicBool>, states: JoinHandle<()> }`
  - `fn Shared::live(&self, id: String, info: CallInfo, port_index: u16, socket: UdpSocket, dialog: InviteDialog,
    states: DialogStateReceiver, sdp: String) -> Live` — `cancel = stopping.child_token()`, spawns `serve_dialog`
  - `async fn Shared::end(&self, live: &Live)` — today's `SipPlacer::end`
  - `async fn Shared::run_live(self: &Arc<Self>, live: Live, remote: SocketAddr, codec: Codec, prepared: Prepared,
    on_end: impl FnOnce() + Send)` — today's `run_answered` from `metrics::call_started` on, with
    `call_started(info.direction)`; the run: `info.run_id` Some → `mark_run_running`, None → `start_run(&meta,
    &RunCall { call_id, caller_number, called_number })` (as `ari/manager.rs` does); `on_end()` where `done(connected)`
    is called today (after `end`, before the post-call record)
  - `fn discard_queued(socket: &UdpSocket) -> usize`, `async fn serve_dialog(..)` (moved unchanged)
- `SipPlacer` keeps its public API (`new`, `shutdown`, `tracker` via `shared`, `CallPlacer`) and gains
  `pub fn shared(&self) -> Arc<Shared>` (crate-visible) and `pub fn set_overloaded(&self, f: Probe<bool>)`.

- [ ] **Step 1: Run the SIP tests before the move and note the count**

Run: `cargo test sip:: 2>&1 | grep "test result"` (with Postgres env set)
Expected: all pass; note N.

- [ ] **Step 2: Move the code** as the Interfaces say. `SipPlacer::run_answered` keeps the outbound-only part: discard
  early media, `live(..)`, `parse_sdp`+`prepare`, the setup-failed path (`end`, `done(unanswered FAILED)`), then
  `run_live(live, remote, codec, prepared, move || done(Outcome::connected()))`. The tests' `assert_released` reads
  `placer.shared().ports.in_use()`.

- [ ] **Step 3: Run the whole suite twice**

Run: `cargo test 2>&1 | grep -E "test result|FAILED"`
Expected: same pass count as before the move (277 passed, 3 ignored at plan time), twice.

- [ ] **Step 4: fmt, clippy, commit** — `git commit -m "SIP: the answered-call code shared by both directions"`

---

### Task 2: Routing INVITEs and the quick refusals

**Files:**
- Create: `src/sip/answer.rs`, `src/sip/testcaller.rs` (`#[cfg(test)]`)
- Modify: `src/sip/mod.rs` (routing, `start`), `src/sip/invite.rs` (`parse_answer` → `parse_sdp`, `sdp_answer`),
  `src/sip/peers.rs` (`ips`), `src/main.rs` (CPU guard to the placer)

**Interfaces:**
- Consumes: Task 1's `Shared`, `bind_rtp`, `free_port`, `overloaded`, `stopping`, `tracker`.
- Produces:
  - `invite::parse_sdp(sdp: &str) -> Result<(SocketAddr, Codec)>` (rename; all callers) and
    `invite::sdp_answer(public_ip: IpAddr, rtp_port: u16, session_id: u64, codec: Codec) -> String`
  - `Peers::ips(&self) -> HashSet<IpAddr>`
  - `SipStack::route_invites(&self, from: HashSet<IpAddr>) -> mpsc::UnboundedReceiver<Transaction>` (sets a
    `OnceLock`; `serve_requests` forwards an out-of-dialog INVITE whose source IP is in the set, else 403, counting
    `not_a_peer` only when a route is set)
  - `fn source_ip(req: &rsip::Request) -> Option<IpAddr>` in `mod.rs`: the top Via's `received` param, else its host
  - `answer::start(shared: Arc<Shared>, invites: mpsc::UnboundedReceiver<Transaction>)` — one task reading INVITEs,
    each handled on `shared.tracker`
  - `sip::start` calls `route_invites(peers.ips())` + `answer::start` when `cfg.dograh_workflow_id != 0`, else logs
    `sip.inbound_off` (INFO, "inbound SIP calls are off: DOGRAH_WORKFLOW_ID is not set")
  - `TestCaller` (`testcaller.rs`), plain SIP text over UDP like `testpeer.rs` (reuse its `header`/`body` helpers):
    - `async fn start() -> TestCaller` (SIP + RTP sockets on 127.0.0.1)
    - `fn via_host(&self, ip: &str)` (forge the Via host) · `fn skip_ack(&self)`
    - `async fn invite(&self, engine: SocketAddr, offer: Offer)` — `INVITE sip:08012345678@<engine>`, `To:
      <sip:08012345678@..>`, `From: <sip:9876543210@127.0.0.1>;tag=..`; `async fn invite_as(&self, engine, offer,
      request_user: &str, to_user: &str, from: &str)` for Review Focus 4; `async fn resend_invite(&self)` (same bytes)
    - `enum Offer { Pcmu, Pcma, Codecs(&'static str) /* the m= payload list, e.g. "18" */, NoSdp }`
    - `fn codes(&self) -> Vec<u16>` (responses to the INVITE in order, retransmissions dropped) ·
      `async fn final_code(&self) -> u16` (polls) · `fn answer_sdp(&self) -> String`
    - ACKs every final response itself (non-2xx: same branch; 2xx: new branch to the Contact) unless `skip_ack`
    - `async fn cancel(&self)` · `async fn bye(&self) -> u16` · `async fn reinvite(&self) -> (u16, String)` ·
      `fn byes_received(&self) -> usize` (answers 200)
    - RTP: `fn rtp_received() -> usize`, `fn last_rtp_at() -> Option<Instant>`, `fn rtp_payload_types() ->
      HashSet<u8>`, `async fn send_rtp_tone(&self, packets: usize, codec: Codec)` to the address in the answer
  - Test rig in `answer.rs` tests: `async fn inbound(tweak: impl FnOnce(&mut Config)) -> InRig` (Store::unreachable,
    `dograh_workflow_id = 42`, peers file `{"p": {"host": "127.0.0.1", "port": 5999}}`, T1 = 20 ms, own RTP range as
    `dial::tests::rig_on` does) with `caller: TestCaller`, `placer: Arc<SipPlacer>`, `engine: SocketAddr`

- [ ] **Step 1: Write the failing tests** (in `invite.rs` and `answer.rs`)

```rust
#[test] fn sdp_answer_names_only_the_chosen_codec() {
    let a = sdp_answer("10.0.0.1".parse().unwrap(), 40000, 7, Codec::Pcma);
    assert!(a.contains("m=audio 40000 RTP/AVP 8\r\n") && a.contains("a=rtpmap:8 PCMA/8000") && a.contains("a=ptime:20"));
    assert!(a.contains("a=sendrecv") && a.contains("o=Vaani 7 7 IN IP4 10.0.0.1") && !a.contains("101"));
}
#[test] fn parse_sdp_takes_the_offers_first_g711() { /* "m=audio 5000 RTP/AVP 8 0 101" → Pcma; "RTP/AVP 18" → Err */ }

async fn assert_refused(r: &InRig, code: u16, reason: &str)  // final_code == code, a metric bump of
// vaani_calls_rejected_total{reason, direction="inbound"}, ports.in_use()==0, dialog_layer().is_empty(), no RTP port bound

#[tokio::test] async fn an_invite_from_an_unknown_ip_gets_403()          // peers file lists 127.0.0.2 → 403, "not_a_peer"
#[tokio::test] async fn a_forged_via_host_is_not_trusted()               // peers 127.0.0.2, caller.via_host("127.0.0.2") → 403
#[tokio::test] async fn inbound_is_off_without_a_workflow()              // dograh_workflow_id = 0 → 403, log sip.inbound_off
#[tokio::test] async fn an_offer_without_g711_or_sdp_gets_488()          // Offer::Codecs("18") → 488 "no_codec"; Offer::NoSdp → 488
#[tokio::test] async fn over_the_cpu_limit_the_caller_gets_503()         // set_overloaded(|| true) → 503 "cpu", before any port
#[tokio::test] async fn while_shutting_down_a_new_caller_gets_503()      // shared.stopping.cancel() → 503 "shutdown"
#[tokio::test] async fn a_retransmitted_invite_is_one_call()             // invite + resend_invite → one sip.invite_in, one refusal
//   (with set_overloaded(|| true): a single 503, and codes() has one final response)
```

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test sip:: 2>&1 | grep -E "FAILED|panicked|error\["`
Expected: compile errors for `sdp_answer`, `route_invites`, `TestCaller`, then (once stubs exist) the refusal tests
failing with 403 where 488/503 is expected.

- [ ] **Step 3: Implement** the Interfaces. `answer.rs` per INVITE, in this order: `get_or_create_server_invite(&tx,
  state_sender, None, None)`, spawn `dialog.handle(&mut tx)` kept alive for the INVITE's life, send 100 (rsipstack may
  already: don't send two), log `sip.invite_in`; refuse on shutdown → CPU → `parse_sdp` error (488) with
  `dialog.reject(Some(code), None)` + `remove_dialog` + `sip.refused` + metric. What follows a passed check is Task 3
  (for now: reject 503 `setup_failed`). `main.rs`: in SIP mode `sip_placer.set_overloaded(f)` beside `m.set_overloaded(f)`.

- [ ] **Step 4: Run the SIP tests and the whole suite**

Run: `cargo test 2>&1 | grep -E "test result|FAILED"`
Expected: all pass.

- [ ] **Step 5: fmt, clippy, commit** — `"SIP inbound: INVITEs from the peers routed, refusals (403/488/503)"`

---

### Task 3: Ringing, preparing, answering

**Files:**
- Modify: `src/sip/answer.rs`; `src/sip/dial.rs` tests (move the store + mocks setup of `answered_with` into
  `testcaller.rs` as `pub(super) async fn agent_env(schema: &str, tts_frames: usize, wf_config: &str) ->
  Option<AgentEnv>` with `store`, `db_url`, `stt_url`, `tts_url`, `llm_reqs`, the STT sender and the mocks kept alive;
  `answered_with` then uses it)

**Interfaces:**
- Consumes: `Shared::{bind_rtp, live, run_live, prepare_sem, free_port}`, `sdp_answer`, `callagent::prepare`.
- Produces: `answer::InRig::with_agent(schema, tts_frames, wf_config, tweak) -> Option<InRig>` (Postgres; workflow 42),
  and `InRig::run_row(&self) -> (String /*state*/, bool /*completed*/, serde_json::Value /*initial_context*/)` reading
  the newest `workflow_runs` row.

- [ ] **Step 1: Write the failing tests** (Postgres-gated unless noted)

```rust
#[tokio::test] async fn a_peers_call_is_answered_once_the_agent_is_ready()
// codes() starts [100, 180] and 200 comes only after the mock STT accepted the connection (log "workflow.loaded"
// before "sip.answered"); the caller gets non-silent RTP (the greeting); after caller.bye() == 200: run_row() ==
// ("completed", true, ctx) with ctx["direction"]=="inbound", ctx["called_number"]=="08012345678",
// ctx["caller_number"]=="9876543210"; assert_released.
#[tokio::test] async fn a_pcma_offer_is_answered_in_pcma()
// answer_sdp() has "RTP/AVP 8"; rtp_payload_types() == {8}; a PCMA tone from the caller is read (RTP_PACKETS_IN delta >= 25).
#[tokio::test] async fn the_rtp_port_is_bound_before_the_200()
// the caller sends 25 packets the instant the 200 arrives; RTP_PACKETS_IN delta reaches 25 (none were refused by the OS).
#[tokio::test] async fn not_ready_within_the_answer_wait_gets_503()
// answer_wait = 1 s, STT mock that never accepts → codes() == [100, 180, 503], "answer_wait", no run row, released.
#[tokio::test] async fn a_failed_setup_gets_503()                         // no Postgres needed: Store::unreachable → 503 "setup_failed"
#[tokio::test] async fn a_cancel_while_ringing_stops_everything()
// slow STT; caller.cancel() after 180 → 487, sip.cancel who=caller, no run row, released.
#[tokio::test] async fn a_cancel_crossing_the_200_leaves_nothing_behind() // Review Focus 3
// caller.cancel() the instant the 200 arrives, then caller.bye(): whichever won, released within 2 s and at most one run.
#[tokio::test] async fn with_no_free_port_the_caller_gets_503()
// a 1-port RTP range, first call ringing on slow STT, a second caller → 503 "no_port"; the first call unaffected.
#[tokio::test] async fn the_caller_and_called_numbers_come_from_from_and_the_request_uri()   // Review Focus 4
// invite_as(engine, Pcmu, "08012345678", "999", r#""Anonymous" <sip:anonymous@10.1.1.1>;tag=a"#) → answered;
// ctx["caller_number"]=="anonymous", ctx["called_number"]=="08012345678".
```

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test sip::answer 2>&1 | grep -E "FAILED|panicked"`
Expected: each new test fails (503 `setup_failed` from Task 2's placeholder).

- [ ] **Step 3: Implement** after the Task 2 checks: `bind_rtp` (error → 503 `no_port`); `dialog.ringing(None, None)`
  + `sip.ringing`; with deadline = INVITE arrival + `answer_wait` (none when 0), take a `prepare_sem` permit and
  `callagent::prepare(&cfg, &store, &info, &cancel)` where `info = CallInfo { id, caller_number: From user,
  called_number: Request-URI user (else To user), direction: "inbound", workflow_id: None, run_id: None, variables:
  empty }`, raced against the dialog's states (`Terminated` = CANCEL → cancel the prepare, free the port,
  `remove_dialog`, `sip.cancel`). Timeout → 503 `answer_wait` (log `call.answer_wait_expired`); error → 503
  `setup_failed` (log `call.setup_failed`). Ready → `sdp = sdp_answer(..)`, `dialog.accept(Some(vec![Content-Type
  application/sdp]), Some(sdp))`, `sip.answered`, `live(..)` with the same `sdp`, `run_live(live, remote, codec,
  prepared, || {})`.

- [ ] **Step 4: Run the SIP tests and the whole suite**, twice

Run: `cargo test 2>&1 | grep -E "test result|FAILED"`
Expected: all pass, both runs.

- [ ] **Step 5: fmt, clippy, commit** — `"SIP inbound: ring, prepare the agent, answer"`

---

### Task 4: Endings, shutdown, both directions at once, docs

These behaviours come from Task 1's shared code, so a test may pass on first run. For each test that passes at once,
break the behaviour on purpose (as noted) and see it fail, then restore.

**Files:**
- Modify: `src/sip/answer.rs` (tests; shutdown of ringing calls if missing), `docs/operations/RUNBOOK.md`, `README.md`

**Interfaces:**
- Consumes: everything above; `SipPlacer::shutdown`.

- [ ] **Step 1: Write the tests** (Postgres-gated)

```rust
#[tokio::test] async fn the_callers_bye_ends_the_call_within_a_tick()
// mid-reply (500 TTS frames); bye_sent = now; caller.bye()==200; sip.bye who="peer";
// last_rtp_at() - bye_sent <= 40 ms; run completed.            Mutation: delay in serve_dialog's Terminated arm.
#[tokio::test] async fn the_agents_hangup_sends_bye()
// a workflow that ends the call (as dial.rs's the_agents_hangup_sends_bye) → byes_received()==1, sip.bye who="agent".
#[tokio::test] async fn a_missing_ack_ends_the_call()
// caller.skip_ack() → the call ends within 64·T1 (+1 s) and is released.
#[tokio::test] async fn a_reinvite_gets_our_answer_unchanged()            // Review Focus 5
// reinvite() == (200, answer_sdp()).
#[tokio::test] async fn shutdown_refuses_ringing_callers_and_hangs_up_answered_ones()
// caller A ringing (slow STT), caller B answered; placer.shutdown() → A gets 503 "shutdown", B a BYE;
// shutdown returns only after B's run is completed.             Mutation: skip the stopping check while preparing.
#[tokio::test] async fn inbound_and_outbound_calls_share_the_ports()
// an outbound call (rig's TestPeer, Script::Answer) and an inbound call up together: two different RTP ports from
// one pool, ports.in_use()==2, both run, both released.
```

- [ ] **Step 2: Run them**, and for each that passes at once apply its mutation and see it fail

Run: `cargo test sip::answer 2>&1 | grep -E "test result|FAILED"`
Expected: failures only where Task 3 left a gap (shutdown of ringing calls: implement — `stopping` cancelled while
preparing → 503 `shutdown`); every mutation makes its test fail.

- [ ] **Step 3: Docs.** `docs/operations/RUNBOOK.md` SIP section: "Inbound calls" — on/off rule, pointing a peer at the engine
  (a FreeSWITCH gateway and an Asterisk `sip.conf` peer example: our `SIP_PUBLIC_IP` and `SIP_BIND` port, PCMU/PCMA,
  no registration), the refusal table (code, reason, metric), the log events; add "inbound call from .230 and .225" to
  the real-calls checklist. `README.md`: status line for SIP inbound.

- [ ] **Step 4: Whole suite twice, fmt, clippy**

Run: `cargo test 2>&1 | grep -E "test result|FAILED"`
Expected: all pass, both runs.

- [ ] **Step 5: Commit and push to `sip`** — `"SIP inbound: endings, shutdown, shared ports, runbook"`
  (`sip` stays off `main`.)
