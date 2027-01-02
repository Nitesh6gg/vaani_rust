# Direct SIP Calling (Path C) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** With `TELEPHONY=sip`, Vaani's outbound calls go from the engine straight to the two chan_sip peers over SIP/RTP, with the same Dograh results as over ARI.

**Architecture:** A new `src/sip/` module beside `src/ari/`: one rsipstack endpoint per process, a `SipPlacer` that implements the dialer's existing `CallPlacer`, and a per-call RTP media plane (rustrtc) that produces the same `MediaIo` the agent already consumes. The agent, `callagent`, the post-call pool and the dialer are reused unchanged; ARI code is only touched to move the post-call code into `callagent.rs` so both backends share it.

**Tech Stack:** Rust 2024, tokio, rsipstack `=0.8.13`, rustrtc `=0.6.17`, serde_json; tests with tokio::test, the existing `testkit`, SIPp for load.

**Spec:** `docs/superpowers/specs/2026-12-19-sip-direct-calling-design.md` (round 2). Read it first; section numbers below refer to it.

## Global Constraints

- `TELEPHONY` defaults to `ari`; with `ari`, behaviour is byte-for-byte today's.
- The engine never sends REGISTER. No digest auth: a 401/407 is a dial failure (`sip.failed`, status from the table).
- Invariants (`CLAUDE.md`): 20 ms `media::call::new_ticker()` with `Skip`; `Frame = [u8; 640]` by value; two tasks per call; caller audio channel cap 50, agent audio cap 5; RTP port bound before the INVITE that names it.
- SDP offer exactly: `m=audio <port> RTP/AVP 0 8 101`, rtpmap 0 PCMU/8000, 8 PCMA/8000, 101 telephone-event/8000, `a=fmtp:101 0-16`, `a=ptime:20`, `a=sendrecv`. No GSM.
- INVITE headers exactly as spec 5.4: one Via with `;rport`, `Max-Forwards: 70`, `Allow`, `Supported: replaces, timer`; no Session-Expires, P-Asserted-Identity, Remote-Party-ID, `X-`.
- rsipstack T1 = 500 ms in production (`EndpointOption::t1`); tests may shorten it.
- Ring timeout = `cfg.outbound_ring_timeout` (`OUTBOUND_RING_TIMEOUT_SECONDS`, 30), carried in `DialRequest::ring_timeout`.
- Per-peer INVITE cap `SIP_PEER_INVITE_RATE` (default 20/s), overridable per peer.
- Every new client/provider WebSocket rule in `CLAUDE.md` still applies; SIP's User-Agent is `Vaani`.
- `cargo fmt` (140 cols) and `cargo clippy --all-targets` clean before each commit. Postgres tests gated on `DOGRAH_TEST_DB_URL`; wait by polling, never fixed sleeps.
- Encryption-ready (spec 5.9): the SIP transport is created only in `SipStack::start`, the SDP only in `invite::sdp_offer`, and RTP bytes are read and written only in `media::Depacketizer::push` / `Packetizer::packet`. No TLS/SRTP setting is added now.
- Commit messages end with the session's attribution lines.

## Review Focus

1. **The peer's BYE while the agent is mid-reply** — the call must end within one tick and its Dograh record still be written (Task 10 test `the_peers_bye_ends_the_call_within_a_tick`).
2. **A 200 that arrives after we sent CANCEL** (the ring-timeout race) — we must ACK it and BYE at once, and report no-answer, never run the agent (Task 9 test `a_200_after_our_cancel_is_acked_then_hung_up`).
3. **RTP from an address/port other than the SDP's** (NAT, a peer media server) — latch to the first packet's source (Task 6 test `latches_to_the_first_packets_source`).
4. **A dial while the RTP port pool is empty** — `dial` returns `Err` (contact requeued), no INVITE sent (Task 9 test `no_free_rtp_port_fails_the_dial_without_an_invite`).
5. **Malformed or truncated RTP** (short header, odd payload length, unknown PT) — dropped and counted, never a panic (Task 6 test `malformed_rtp_is_dropped_and_counted`).

---

## File Structure

| File | Responsibility |
|---|---|
| `src/sip/mod.rs` | `pub mod` list; `SipStack::start` (endpoint + dialog layer + request loop), shutdown |
| `src/sip/g711.rs` | µ-law/A-law encode/decode; `Upsampler`/`Downsampler` (half-band FIR, state across frames) |
| `src/sip/status.rs` | `sip_to_cause` (chan_sip table), `outcome_for` (after-CANCEL rule) |
| `src/sip/peers.rs` | `Peers` loaded from the JSON file; `Peer`; per-peer `RateLimiter` |
| `src/sip/invite.rs` | endpoint parsing, SDP offer, `InviteOption` per peer (pure; golden fixtures) |
| `src/sip/media.rs` | `Depacketizer`/`Packetizer` (pure) and `spawn` (two tasks → `MediaIo`) |
| `src/sip/dial.rs` | `SipPlacer`: the call from dial to teardown |
| `src/sip/testpeer.rs` (`#[cfg(test)]`) | scripted mock peer on rsipstack |
| `src/callagent.rs` | + `PostCall` and `CallEnd` moved from `src/ari/manager.rs` |
| `src/config.rs`, `src/main.rs`, `README.md`, `docs/operations/RUNBOOK.md`, `docs/performance/BENCHMARK.md` | settings, wiring, docs |

---

### Task 1: G.711 and the 8 ↔ 16 kHz filter

**Files:** Create `src/sip/mod.rs` (just `pub mod g711;` for now), `src/sip/g711.rs`; Modify `src/main.rs` (`mod sip;`), `Cargo.toml` (add `rsipstack = "=0.8.13"`, `rustrtc = "=0.6.17"`, `bytes = "1"`).

**Interfaces — Produces:**
- `pub fn ulaw_decode(b: u8) -> i16`, `pub fn ulaw_encode(s: i16) -> u8`, `pub fn alaw_decode(b: u8) -> i16`, `pub fn alaw_encode(s: i16) -> u8` (decode via 256-entry `const` tables).
- `pub struct Upsampler` with `pub fn new() -> Self` and `pub fn process(&mut self, input: &[i16; 160], out: &mut [i16; 320])`.
- `pub struct Downsampler` with `pub fn new() -> Self` and `pub fn process(&mut self, input: &[i16; 320], out: &mut [i16; 160])`.
- Both: a half-band FIR of 31 taps (designed with a Kaiser window, β ≈ 8, cutoff 4 kHz at 16 kHz), coefficients as a `const [f32; 31]`, history in a fixed array. No allocation.

- [ ] **Step 1: Write the failing tests** in `g711.rs`:

```rust
#[test] fn g711_round_trips_within_quantization() { for s in (-32000i16..32000).step_by(97) {
    assert!((ulaw_decode(ulaw_encode(s)) as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 8);
    assert!((alaw_decode(alaw_encode(s)) as i32 - s as i32).abs() <= (s as i32).abs() / 16 + 16); } }
#[test] fn a_1khz_tone_survives_up_and_down_within_half_a_db() { /* 1 s of 1 kHz at 8 kHz, amplitude 8000, 160-sample
    blocks through Upsampler then Downsampler; RMS of the last 0.5 s vs input RMS: |20·log10(out/in)| < 0.5 */ }
#[test] fn a_6khz_tone_is_cut_by_40db_going_down() { /* 1 s of 6 kHz at 16 kHz, amplitude 8000, 320-sample blocks
    through Downsampler; RMS of the last 0.5 s at least 40 dB below the input's */ }
#[test] fn filters_carry_state_across_frames() { /* a 1 kHz tone processed as 50 blocks equals (±1) the same tone
    processed by a fresh filter fed the blocks in one run of the same calls: no click at block edges — max |Δ| between
    consecutive output samples < 2× the max seen inside a block */ }
```

- [ ] **Step 2:** `cargo test sip::g711` → FAIL (functions not defined).
- [ ] **Step 3:** Implement as the Interfaces block says. µ-law/A-law encode per ITU-T G.711 (the R&D's `rnd/direct-sip/common/media.rs` on branch `claude/rnd-direct-sip` has working encoders to port).
- [ ] **Step 4:** `cargo test sip::g711` → PASS; `cargo clippy --all-targets` clean.
- [ ] **Step 5:** Commit `SIP: G.711 and a half-band 8<->16 kHz filter`.

### Task 2: Settings and peers

**Files:** Create `src/sip/peers.rs`; Modify `src/sip/mod.rs`, `src/config.rs`, `README.md` (settings table).

**Interfaces — Produces:**
- In `Config`: `pub telephony: Telephony` (`#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Telephony { Ari, Sip }`, `FromStr` from `"ari"`/`"sip"`), `pub sip_bind: SocketAddr` (`SIP_BIND`, `0.0.0.0:5060`), `pub sip_public_ip: Option<IpAddr>` (`SIP_PUBLIC_IP`), `pub rtp_port_min: u16` (`RTP_PORT_MIN`, 20000), `pub rtp_port_max: u16` (`RTP_PORT_MAX`, 40000), `pub sip_peers_path: String` (`SIP_PEERS`), `pub sip_peer_invite_rate: u32` (`SIP_PEER_INVITE_RATE`, 20). Validation: with `Sip`, `SIP_PUBLIC_IP` and `SIP_PEERS` are required, `rtp_port_min < rtp_port_max`, rate ≥ 1; errors via `bail!("config: …")` like the existing checks.
- `peers.rs`: `#[derive(Deserialize)] pub struct Peer { pub host: String, pub port: u16, #[serde(default)] pub from_user: String, #[serde(default)] pub from_host: String, #[serde(default)] pub contact_user: String, #[serde(default)] pub invite_rate: Option<u32> }`; `pub struct Peers` with `pub fn load(path: &str, default_rate: u32) -> Result<Self>`, `pub fn from_json(json: &str, default_rate: u32) -> Result<Self>`, `pub fn get(&self, name: &str) -> Option<(&Peer, &RateLimiter)>`.
- `pub struct RateLimiter` with `pub fn new(per_second: u32) -> Self` and `pub async fn acquire(&self)`: a token bucket (capacity = rate, refill continuous), one `tokio::sync::Mutex` per peer; `acquire` sleeps until a token is free.

- [ ] **Step 1: Write the failing tests:**

```rust
#[test] fn peers_load_the_spec_example() { let p = Peers::from_json(SPEC_EXAMPLE_JSON, 20).unwrap();
    let (s, _) = p.get("server225").unwrap(); assert_eq!((s.host.as_str(), s.port, s.from_user.as_str()), ("192.168.26.225", 50660, ""));
    let (v, _) = p.get("voice_agent_230").unwrap(); assert_eq!((v.from_user.as_str(), v.from_host.as_str(), v.contact_user.as_str()),
        ("voice_agent", "192.168.26.230:5080", "voice_agent")); assert!(p.get("nope").is_none()); }
#[test] fn a_bad_peers_file_is_a_startup_error() { assert!(Peers::from_json(r#"{"x":{"port":1}}"#, 20).is_err()); }
#[tokio::test(start_paused = true)] async fn the_limiter_admits_the_rate_per_second() { /* RateLimiter::new(20): 60
    acquire() calls complete at virtual times; at most 20 within any 1 s window after the first burst of 20, and the 60th
    completes at ≥ 2.0 s */ }
#[tokio::test(start_paused = true)] async fn two_peers_do_not_share_a_cap() { /* 20 acquires on each of two peers'
    limiters all complete at t = 0 */ }
// config.rs:
#[test] fn sip_needs_a_public_ip_and_peers() { /* TELEPHONY=sip without SIP_PUBLIC_IP → Err mentioning SIP_PUBLIC_IP;
    with both set → Ok and telephony == Telephony::Sip; TELEPHONY unset → Telephony::Ari */ }
```
(`SPEC_EXAMPLE_JSON` = the JSON block in spec 5.1.)

- [ ] **Step 2:** `cargo test sip::peers config` → FAIL.
- [ ] **Step 3:** Implement per the Interfaces block. Config tests follow the existing env-driven test pattern in `config.rs`.
- [ ] **Step 4:** Tests PASS; clippy clean.
- [ ] **Step 5:** Commit `SIP: settings, the peers file and a per-peer INVITE rate cap`.

### Task 3: Keep the exact SIP result with the call

**Files:** Modify `src/ari/outbound.rs` (`Outcome`), `src/campaign/runner.rs` (`finish_call`), `src/dograh/outbound.rs` (`mark_not_connected`).

**Interfaces — Produces:**
- `Outcome` gains `pub sip_code: u16` (0 = none) and `pub detail: &'static str` (set by Task 4's `outcome_for` on the SIP path) (`""`, `"ring_timeout"`, `"no_response"`); still `Copy`. Every existing constructor in the ARI path sets `sip_code: 0, detail: ""`.
- `Store::mark_not_connected(&self, run: i64, org: i32, out: &Outcome) -> Result<()>` (was `status: &str`): also merges `"telephony": {"sip_code": <n or null>, "q850_cause": <n or null>, "detail": <s or null>}` into `gathered_context` (0 and `""` written as `null`); `call_tags`, `call_disposition`, `mapped_call_disposition` exactly as today.
- `finish_call`'s `campaign.not_connected` line adds `sip_code` and `detail`.

- [ ] **Step 1: Write the failing tests** (Postgres-gated, beside the existing `mark_not_connected` tests in `src/dograh/outbound.rs`):

```rust
#[tokio::test] async fn a_not_connected_run_keeps_the_sip_result() { /* Outcome{status:"no-answer", cause:19, sip_code:480, detail:""}
    → gathered_context.telephony == {"sip_code":480,"q850_cause":19,"detail":null}; call_tags ⊇ ["not_connected","telephony_no-answer"]; call_disposition "NO_ANSWER" */ }
#[tokio::test] async fn a_ring_timeout_and_no_response_are_told_apart() { /* {487,19,"ring_timeout"} and {0,0,"no_response"} →
    {"sip_code":487,"q850_cause":19,"detail":"ring_timeout"} and {"sip_code":null,"q850_cause":null,"detail":"no_response"} */ }
#[tokio::test] async fn an_ari_call_writes_its_cause_only() { /* {status:"busy", cause:17, sip_code:0, detail:""} → {"sip_code":null,"q850_cause":17,"detail":null} */ }
```

- [ ] **Step 2:** `cargo test dograh::outbound` with `DOGRAH_TEST_DB_URL` → FAIL.
- [ ] **Step 3:** Implement; the runner passes `&out`. The existing runner tests (statuses, retries, breaker) must pass unchanged.
- [ ] **Step 4:** `cargo test` (with and without the DB) PASS; clippy clean.
- [ ] **Step 5:** Commit `Keep each unanswered call's SIP code, Q.850 cause and detail in its Dograh record`.

### Task 4: SIP outcome → Dograh status (chan_sip parity)

**Files:** Create `src/sip/status.rs`; Modify `src/sip/mod.rs`.

**Interfaces — Produces:**
- `pub fn sip_to_cause(code: u16) -> i64` — exactly chan_sip's `hangup_sip2cause` (spec 5.5 step 6 lists every case and the default rule: other 4xx/6xx → 127, other 5xx → 34, anything else → 16).
- `pub enum Final { Code(u16), NoResponse }` and `pub fn outcome_for(f: Final, after_cancel: bool) -> crate::ari::outbound::Outcome`: `after_cancel` → `status: STATUS_NO_ANSWER, cause: 19, detail: "ring_timeout"`, `sip_code` = the code if any; `NoResponse` → `STATUS_FAILED`, cause 0, `sip_code: 0`, `detail: "no_response"`; else `status_for_cause(sip_to_cause(code))`, that cause, `sip_code: code`, `detail: ""`. Uses the `Outcome` fields added in Task 3.

- [ ] **Step 1: Write the failing tests:**

```rust
#[test] fn codes_seen_in_production_map_as_asterisk_does() { for (code, cause, status) in [
    (480, 19, "no-answer"), (603, 21, "rejected"), (487, 127, "failed"), (408, 18, "failed"), (503, 34, "failed"),
    (500, 38, "failed"), (486, 17, "busy"), (404, 1, "failed"), (403, 21, "rejected")] {
    let o = outcome_for(Final::Code(code), false); assert_eq!((o.cause, o.status, o.connected), (cause, status, false), "{code}"); } }
#[test] fn the_whole_chan_sip_table() { /* every row of spec 5.5 step 6, plus 499→127, 599→34, 699→127, 302→16 */ }
#[test] fn any_final_after_our_cancel_is_no_answer() { for c in [487, 603, 481, 486, 200] { let o = outcome_for(Final::Code(c), true);
    assert_eq!((o.status, o.sip_code, o.detail), ("no-answer", c, "ring_timeout")); } }
#[test] fn no_response_is_failed() { let o = outcome_for(Final::NoResponse, false); assert_eq!((o.status, o.sip_code, o.detail), ("failed", 0, "no_response")); }
#[test] fn a_plain_rejection_keeps_its_code() { let o = outcome_for(Final::Code(480), false); assert_eq!((o.sip_code, o.detail), (480, "")); }
```

- [ ] **Step 2:** `cargo test sip::status` → FAIL. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `SIP: final response to Dograh status, as chan_sip maps it`.

### Task 5: The INVITE per peer (golden fixtures)

**Files:** Create `src/sip/invite.rs`, `src/sip/fixtures/server225.invite`, `src/sip/fixtures/voice_agent_230.invite`; Modify `src/sip/mod.rs`.

**Interfaces — Consumes:** `Peer` (Task 2). **Produces:**
- `pub struct Target { pub number: String, pub peer: String }`; `pub fn parse_endpoint(endpoint: &str) -> Result<Target>` — accepts `SIP/<number>@<peer>` and `PJSIP/<number>@<peer>`; the number is taken as is.
- `pub fn cli10(caller_id: &str) -> String` — the last ten digits of the caller ID's number (`"7313744524" <+917313744524>` → `7313744524`).
- `pub fn sdp_offer(public_ip: IpAddr, rtp_port: u16, session_id: u64) -> String` — spec 5.4's SDP (`o=Vaani <id> <id> IN IP4 <ip>`, `s=Vaani`, `c=IN IP4 <ip>`, `t=0 0`).
- `pub fn invite_option(peer: &Peer, target: &Target, cli10: &str, local: SocketAddr, sdp: String) -> rsipstack::dialog::invitation::InviteOption` — callee `sip:<number>@host:port`; caller `sip:<from_user or +91cli10>@<from_host or local>`; `caller_display_name = Some(cli10)`; contact `sip:<contact_user or +91cli10>@<local>`; `destination` = the peer's address; headers `Allow: INVITE, ACK, CANCEL, OPTIONS, BYE, UPDATE` and `Supported: replaces, timer`; `content_type = Some("application/sdp")`.

- [ ] **Step 1: Write the fixtures** (spec 5.4 verbatim, with `<cli10>` = 7313744524, number `9876543210` / `09876543210`, local `192.168.26.88:5060`, RTP port 20000) **and the failing tests:**

```rust
#[test] fn parses_sip_and_pjsip_endpoints() { assert_eq!(parse_endpoint("SIP/09876543210@voice_agent_230").unwrap().peer, "voice_agent_230");
    assert_eq!(parse_endpoint("PJSIP/9876543210@server225").unwrap().number, "9876543210"); assert!(parse_endpoint("9876543210").is_err()); }
#[tokio::test] async fn the_invite_to_server225_matches_asterisks() { assert_golden("server225", "9876543210").await; }
#[tokio::test] async fn the_invite_to_voice_agent_230_matches_asterisks() { assert_golden("voice_agent_230", "09876543210").await; }
#[test] fn the_sdp_offer_is_pcmu_pcma_and_101_with_no_gsm() { let s = sdp_offer("192.168.26.88".parse().unwrap(), 20000, 1);
    assert!(s.contains("m=audio 20000 RTP/AVP 0 8 101\r\n") && s.contains("a=fmtp:101 0-16\r\n") && s.contains("a=ptime:20\r\n") && !s.contains("GSM")); }
```
`assert_golden` builds the request with `DialogLayer::make_invite_request(&invite_option(..))` (public in rsipstack 0.8.13) on an endpoint bound to 127.0.0.1:0, renders it, masks `tag=`, `branch=`, `Call-ID:`, `CSeq:` numbers and the SDP `o=` ids, and compares line sets with the fixture: same request line, same headers, and none of Session-Expires, P-Asserted-Identity, Remote-Party-ID, `X-`.

- [ ] **Step 2:** `cargo test sip::invite` → FAIL.
- [ ] **Step 3:** Implement. If rsipstack adds a header the fixture lacks (e.g. Session-ID), turn it off via `InviteOption` (`session_id: None`) rather than editing the fixture; the fixture changes only if Asterisk's real INVITE has the header.
- [ ] **Step 4:** PASS. **Step 5:** Commit `SIP: the INVITE and SDP offer per peer, with golden fixtures from Asterisk's`.

### Task 6: RTP media plane

**Files:** Create `src/sip/media.rs`; Modify `src/sip/mod.rs`, `src/media/call.rs` (add counters to `MediaStats`: `pub rtp_dropped_pt: AtomicU64`, `pub rtp_malformed: AtomicU64`, `pub rtp_gaps: AtomicU64`).

**Interfaces — Consumes:** Task 1 codecs. **Produces:**
- `#[derive(Clone, Copy)] pub enum Codec { Pcmu, Pcma }` with `pub fn payload_type(self) -> u8` (0 / 8).
- `pub struct Depacketizer` — `pub fn new(codec: Codec) -> Self`; `pub fn push(&mut self, rtp: &[u8], stats: &MediaStats, out: &mut impl FnMut(Frame))`: parse the 12-byte header (+CSRC, extension, padding), drop and count malformed packets and any PT ≠ the codec's, count sequence gaps, decode, carry samples until 160 are ready, upsample to 320, emit a `Frame`.
- `pub struct Packetizer` — `pub fn new(codec: Codec, ssrc: u32) -> Self`; `pub fn packet(&mut self, frame: &Frame, buf: &mut [u8; 172]) -> usize` (seq +1, ts +160 per call; returns 172).
- `pub fn spawn(call_id: String, socket: tokio::net::UdpSocket, remote: SocketAddr, codec: Codec, dead_after: Duration, cancel: CancellationToken) -> MediaIo` — reader task: `recv_from` → latch `remote` to the first packet's source → `Depacketizer` → `inbound.try_send` (full: count drop, as `media/call.rs`); writer task: `new_ticker()`, frame from `outbound` or `SILENCE`, `Packetizer`, one `send_to`. Dead media: no packet for `dead_after` cancels `closed`. `packets_in`/`packets_out` mean what they mean in `media/call.rs`.
- RTP is sent and received on our own bound `UdpSocket` (the port from the pool, bound in Task 9 before the INVITE); rustrtc's SDP parser (`rustrtc::sdp`) reads the answer in Task 9. Using rustrtc's RTP transport instead is the spec's first choice; if its `PeerConnection` can't take a pre-bound socket from our pool (invariant 9) or adds tasks per call beyond two, keep this plain socket and note it in the commit — that is the spec's "own RTP module" with the same seam.

- [ ] **Step 1: Write the failing tests** (pure ones on `Depacketizer`/`Packetizer`, socket ones on loopback):

```rust
#[test] fn thirty_ms_packets_become_twenty_ms_frames() { /* 10 PCMU packets of 240 bytes → 15 frames, samples in order */ }
#[test] fn ptime_less_160_byte_packets_map_one_to_one() { /* 5 packets of 160 bytes → 5 frames */ }
#[test] fn telephone_events_are_dropped_not_decoded() { /* PT 101 packets → 0 frames, rtp_dropped_pt == n */ }
#[test] fn malformed_rtp_is_dropped_and_counted() { /* 5-byte packet, version 1, padding longer than payload → 0 frames, rtp_malformed == 3, no panic */ }
#[test] fn the_packetizer_steps_seq_and_ts() { /* two packets: seq +1, ts +160, PT 0, 172 bytes, marker 0 */ }
#[tokio::test] async fn frames_flow_both_ways_on_loopback() { /* a UDP "peer" sends 50 PCMU packets of a 1 kHz tone; ≥ 45
    frames arrive on MediaIo.inbound; frames written to outbound arrive at the peer as 172-byte PT 0 packets every ~20 ms */ }
#[tokio::test] async fn latches_to_the_first_packets_source() { /* spawn with remote = port A; the peer sends from port B;
    our packets arrive at B, not A */ }
#[tokio::test(start_paused = true)] async fn no_rtp_for_the_dead_timeout_closes_the_call() { /* closed is cancelled after dead_after */ }
```

- [ ] **Step 2:** `cargo test sip::media` → FAIL. **Step 3:** Implement. **Step 4:** PASS; check `cargo clippy`.
- [ ] **Step 5:** Commit `SIP: RTP media plane into MediaIo (two tasks, PT filter, repacketizing, latching)`.

### Task 7: Share the post-call code

**Files:** Modify `src/callagent.rs`, `src/ari/manager.rs`.

**Interfaces — Produces:** in `callagent.rs`: `pub struct CallEnd { pub meta: RunMeta, pub run: tokio::task::JoinHandle<anyhow::Result<i64>>, pub summary: calllog::Summary, pub finisher: extract::Finisher, pub duration: Duration }` (moved, fields as today); `pub fn log_summary(id: &str, duration: Duration, s: &calllog::Summary, stats: &MediaStats)` (moved); `pub struct PostCall { .. }` with `pub fn new(cfg: Arc<Config>, store: Store) -> Self` (owns the `POST_CALL_WORKERS` semaphore) and `pub async fn record(&self, id: &str, end: CallEnd)` (today's `record_run` + `record_run_now`, unchanged in behaviour). `ari::Manager` holds a `PostCall` and calls `record`; its shutdown wait uses the same semaphore as today.

- [ ] **Step 1:** Move the code; no behaviour change.
- [ ] **Step 2:** `cargo test ari::manager` with `DOGRAH_TEST_DB_URL` set (or `REQUIRE_TEST_SERVICES` in CI): `post_call_work_is_bounded_and_all_of_it_gets_done`, `shutdown_waits_for_the_records_being_written`, `shutdown_gives_up_after_the_configured_wait` and the rest PASS unchanged.
- [ ] **Step 3:** Commit `Move the post-call record into callagent so the SIP backend shares it`.

### Task 8: A scripted mock peer

**Files:** Create `src/sip/testpeer.rs` (`#[cfg(test)] mod testpeer;` in `src/sip/mod.rs`).

**Interfaces — Produces:**
- `pub enum Script { Answer { early_media: bool, retransmit_200: u32, bye_after: Option<Duration> }, Reject(u16), Silent, RingThenOnCancel(u16) }` (`RingThenOnCancel(c)`: 180 then 183, and on CANCEL send `c` as the INVITE's final response; `c = 481` means "answer the CANCEL with 481 and send nothing else"; `c = 200` answers just after the CANCEL, for the race).
- `pub struct TestPeer { pub addr: SocketAddr, .. }` with `pub async fn start(script: Script) -> Self`, `pub fn invites(&self) -> Vec<String>` (raw INVITEs received), `pub fn acks(&self) -> usize`, `pub fn byes_received(&self) -> usize`, `pub fn rtp_received(&self) -> usize`, `pub async fn send_rtp_tone(&self, packets: usize)`, `pub async fn send_in_dialog(&self, method: &str) -> u16` (re-INVITE/UPDATE/OPTIONS, returns our response code).
- Built on rsipstack's server side, as `rnd/direct-sip/spike-rsip` (branch `claude/rnd-direct-sip`), with its own UDP RTP socket answering `RTP/AVP 0 101`.

- [ ] **Step 1:** Implement; one self-test `the_test_peer_answers_and_counts_acks` driving it with a bare rsipstack client.
- [ ] **Step 2:** `cargo test sip::testpeer` PASS. **Step 3:** Commit `SIP: a scripted mock peer for tests`.

### Task 9: The dialer's SIP placer (outcomes, rate cap, CANCEL races)

**Files:** Create `src/sip/dial.rs`; Modify `src/sip/mod.rs` (`SipStack`).

**Interfaces — Consumes:** Tasks 2–6, 8; `CallPlacer`, `DialRequest`, `Outcome` (`src/campaign/runner.rs`, `src/ari/outbound.rs`); `PortAllocator` (`src/media/ports.rs`). **Produces:**
- `pub struct SipStack { .. }`: `pub async fn start(cfg: Arc<Config>, cancel: CancellationToken) -> Result<Arc<Self>>` (Endpoint on `cfg.sip_bind` with `EndpointOption { t1: 500 ms, .. }` and user agent `Vaani`, a `DialogLayer`, the request loop answering in-dialog re-INVITE/UPDATE with 200 + our SDP and OPTIONS with 200, and the dialog-state loop); `pub fn dialog_layer(&self) -> &DialogLayer`; test-only `start_with_t1(cfg, t1, cancel)`.
- `pub struct SipPlacer { .. }`: `pub fn new(stack: Arc<SipStack>, peers: Peers, cfg: Arc<Config>, store: Store, post: Arc<PostCall>) -> Arc<Self>`; `impl CallPlacer for SipPlacer` (`dial` returns the call id `vaani-sip-<13 hex>` once the INVITE is sent; `Err` and no INVITE for an unknown peer (`sip.peer_unknown`), a bad endpoint, or no free RTP port). `done` is called exactly once per call that was dialed.
- Call task: rate `acquire` (inside `dial`, before the port), bind `UdpSocket` on `SIP_PUBLIC_IP`'s interface / `0.0.0.0:<port>`, `do_invite` with Task 5's option, watch `DialogState` on our own receiver: `Early` → note media address; `Confirmed` → ACK is rsipstack's (`auto_ack_2xx`), go to Task 10's `run_answered`; a final error → `outcome_for(Code)`; ring timeout → `dialog.cancel()` then `outcome_for(.., after_cancel = true)` whatever follows; no final response within 64·T1 → `outcome_for(NoResponse)`. A 200 after our CANCEL: ACK, BYE, no-answer. Every `DialogState::Terminated` → cancel the call token at once; never wait on the dialog's own token. Free the port and `remove_dialog` at the end.

- [ ] **Step 1: Write the failing tests** (TestPeer + `start_with_t1(.., 20 ms, ..)`; `done` captured into a `oneshot`):

```rust
#[tokio::test] async fn each_rejection_reports_its_status_once() { for (code, status) in [(480,"no-answer"),(603,"rejected"),(487,"failed"),
    (408,"failed"),(503,"failed"),(500,"failed"),(486,"busy"),(404,"failed"),(403,"rejected"),(401,"rejected")] { /* one outcome, that status */ } }
#[tokio::test] async fn ring_timeout_cancels_and_reports_no_answer() { for c in [487, 603, 481] { /* RingThenOnCancel(c), ring_timeout 300 ms → CANCEL sent, outcome no-answer, once */ } }
#[tokio::test] async fn a_200_after_our_cancel_is_acked_then_hung_up() { /* RingThenOnCancel(200) → peer.acks() == 1, peer.byes_received() == 1, no-answer, agent never started */ }
#[tokio::test] async fn no_response_fails_after_timer_b() { /* Silent → "failed" within 64·T1 + slack */ }
#[tokio::test] async fn an_unknown_peer_fails_the_dial_without_an_invite() { /* endpoint "SIP/123@nowhere" → dial() is Err, peer.invites() empty, done not called */ }
#[tokio::test] async fn no_free_rtp_port_fails_the_dial_without_an_invite() { /* port range of 1, two dials → second Err, one INVITE */ }
#[tokio::test(start_paused = true)] async fn invites_to_one_peer_respect_the_cap() { /* rate 5, 15 dials → INVITE times spread ≥ 2 s */ }
#[tokio::test] async fn the_invite_on_the_wire_matches_the_golden_fixture() { /* peer.invites()[0] passes Task 5's masked comparison */ }
```

- [ ] **Step 2:** `cargo test sip::dial` → FAIL. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `SIP: the dialer's placer: outcomes, ring timeout and CANCEL races, per-peer cap`.

### Task 10: An answered call runs the agent

**Files:** Modify `src/sip/dial.rs`.

**Interfaces — Consumes:** `callagent::prepare`/`into_agent`, `handler::run`, `PostCall::record`, `log_summary`, Task 6 `spawn`. **Produces:** `async fn run_answered(&self, call: SipCall, answer_sdp: &str)` in `dial.rs`: parse the answer with `rustrtc::sdp` (codec from the first of PT 0/8 it accepts, remote media address), `mark_run_running(run_id)`, discard every RTP packet already queued on the call's socket (early media must never reach the agent), `spawn` media, `into_agent(.., hangup, None)` where `hangup` sends BYE (retry once, then rely on the backstop as ARI does), `handler::run`, `log_summary`, then `PostCall::record` and `done(Outcome { connected: true, .. })`; `done(failed)` if anything fails before the agent starts. Preparation (`callagent::prepare`) starts when the INVITE is sent so it overlaps the ringing; it is dropped if the call isn't answered. The workflow's max duration backstop as in `ari::Manager::backstop`.

- [ ] **Step 1: Write the failing tests** (gated on `DOGRAH_TEST_DB_URL`, workflow and mock Sarvam/LLM set up as `ari::manager`'s `an_answered_outbound_call_runs_the_agent_on_the_dialers_run`):

```rust
#[tokio::test] async fn an_answered_call_hears_the_agent_and_is_recorded() { /* Answer{early_media: true, ..}: peer.rtp_received() > 0 within 5 s;
    the agent's turn.user arrives after send_rtp_tone (mock STT); peer sends BYE → outcome connected, run completed in Dograh */ }
#[tokio::test] async fn the_peers_bye_ends_the_call_within_a_tick() { /* BYE while the agent speaks → call token cancelled < 100 ms after the BYE (testkit log wait on sip.bye then call end) */ }
#[tokio::test] async fn the_agents_hangup_sends_bye() { /* the agent's end-call tool → peer.byes_received() == 1 */ }
#[tokio::test] async fn early_media_never_reaches_the_agent() { /* Answer{early_media: true, ..} with the peer sending a tone during 183: no STT audio before the 200 (mock STT receives nothing until then) */ }
#[tokio::test] async fn every_retransmitted_200_is_acked() { /* Answer{retransmit_200: 5, ..} → peer.acks() == 6 */ }
#[tokio::test] async fn in_dialog_requests_get_200() { /* send_in_dialog("INVITE"|"UPDATE"|"OPTIONS") → 200 each, call continues */ }
```

- [ ] **Step 2:** FAIL. **Step 3:** Implement. **Step 4:** PASS (with the DB), and `cargo test` without it skips them. **Step 5:** Commit `SIP: an answered call runs the agent and is recorded in Dograh`.

### Task 11: Wire `TELEPHONY=sip` (milestones 1–2 done)

**Files:** Modify `src/main.rs`, `src/sip/mod.rs` (metrics and shutdown), `src/metrics.rs`, `README.md`, `docs/operations/RUNBOOK.md`.

**Interfaces — Consumes:** everything above.
- `main.rs`: with `Telephony::Sip`, do not start `ari::run_events` or `ari::manager::Manager`; build `SipStack` + `SipPlacer` and pass the placer to `Runner::new` and `testcall::run` where the ARI manager is passed today. Shutdown: stop dialing, CANCEL ringing calls (each reports `failed`, as `hangup_ringing_outbound`), wait for live calls up to `SHUTDOWN_WAIT_SECONDS`, then the post-call pool.
- Metrics (spec 5.7): `vaani_sip_invites_total{peer}`, `vaani_sip_responses_total{peer,code}`, `vaani_sip_rate_wait_seconds`, `vaani_rtp_dropped_total{why}` (`pt`, `malformed`); an `sip.dial` child span of the call span from INVITE to final response.
- `README.md`: the settings table rows of spec 5.1. `docs/operations/RUNBOOK.md`: "Running Vaani's outbound over SIP" — the peers file, the allow-list, a HEP agent (heplify) on .88 pointing at Homer, how to switch back (`TELEPHONY=ari`).

- [ ] **Step 1:** Write the failing test `sip_mode_starts_without_asterisk` in `main.rs`' test module (or `sip/mod.rs`): with `TELEPHONY=sip`, a peers file and a TestPeer, `OUTBOUND_TEST_CALL` places one call through the SIP placer and the TestPeer receives an INVITE; no connection to an ARI URL is attempted (unset/unreachable `ARI_URL` doesn't matter).
- [ ] **Step 2:** FAIL. **Step 3:** Implement. **Step 4:** full `cargo test` PASS; `cargo fmt --check`; `cargo clippy --all-targets` clean; with `TELEPHONY` unset, every ARI test still passes.
- [ ] **Step 5:** Commit `TELEPHONY=sip: Vaani's outbound calls over SIP, ARI untouched`.

### Task 12: Load and audio check (milestone 3)

**Files:** Create `rnd/direct-sip/sipp/uas_pcmu.xml` (SIPp UAS: 100, 183 with SDP PCMU+101, 200, RTP stream of `speech.ulaw`, waits for BYE) and `src/sip/bench.rs` (`#[cfg(test)]`, `#[ignore]`); Modify `docs/performance/BENCHMARK.md`.

- `bench_sip_calls` (`BENCH_CALLS=1000 cargo test --release bench_sip_calls -- --ignored --nocapture`): dials N calls through `SipPlacer` with the agent replaced by an echo of the newest frame (the R&D's per-call work) against SIPp UAS on loopback at 20 calls/s, measures process CPU and RSS over a 30 s steady window, prints `core_per_call`, dropped frames, late ticks, `rtp_dropped_total`.
- Audio check: 20 Dec 11 recordings converted to µ-law and streamed by SIPp into a call through the SIP path with the real STT, and the same through Asterisk; transcripts side by side in `docs/performance/BENCHMARK.md`.

- [ ] **Step 1:** Run `bench_sip_calls` at 200, 500, 1,000. *Pass:* ≤ 0.002 core per call at 1,000, 0 dropped frames, late ticks only if the box is saturated.
- [ ] **Step 2:** If RustRTC's RTP path is in use and the profile (`perf record`) shows its per-frame `Bytes` above ~10% of the SIP media cost, open the "own RTP module" follow-up (spec milestone 5); otherwise note "not needed".
- [ ] **Step 3:** Run the audio check. *Pass:* transcripts no worse than Asterisk's on the same recordings.
- [ ] **Step 4:** Record both in `docs/performance/BENCHMARK.md`; commit `SIP load and audio check`.

### Task 13: Real calls (milestone 4, needs the allow-list)

No code. A checklist in `docs/operations/RUNBOOK.md` and the results in `docs/performance/BENCHMARK.md`:
- [ ] The peers allow 192.168.26.88 for SIP and RTP; heplify on .88 shows our SIP in Homer.
- [ ] 10–20 test calls to voice_agent_230 (`OUTBOUND_TEST_CALL`), then server225: INVITEs in Homer match the fixtures; audio both ways; the peer's BYE ends calls at once; Dograh records complete.
- [ ] One small campaign with `TELEPHONY=sip`; its statuses, pause lengths and CPU next to an ARI campaign's.
