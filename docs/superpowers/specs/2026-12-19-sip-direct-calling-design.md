# Direct SIP calling (Path C) — design

Status: round 2, for approval · Branch: `sip` · Based on the R&D in `rnd/direct-sip/` (branch `claude/rnd-direct-sip`)
and round-2 facts from Asterisk's config, CDRs (Nov 19–Dec 18) and Homer SIP captures (Dec 10–18) on 26.249.

## 1. Intent

Today Vaani's outbound calls go engine ⇄ Asterisk (192.168.26.249, chan_sip) ⇄ two peers. Asterisk is Vaani's capacity
limit: ~700 talking calls at 75% of its 4 vCPU (0.0040 core per call), against ~3,100 for the engine box (.88). The R&D
showed the engine can speak SIP and RTP itself for ~0.0015 core per call.

This moves **only Vaani's outbound calls** to SIP spoken by the engine, as a second backend, `TELEPHONY=sip`.
**Asterisk stays** for Dograh's organizations and their inbound registration, and for Vaani's rare inbound calls and
transfers. The agent, Dograh records, recordings, call history and the campaign dialer don't change.

## 2. Goals, non-goals, anti-goals

**Goals**
- Vaani's outbound campaign and test calls placed directly to the two peers, with the same Dograh statuses and
  dispositions as today (busy, no-answer, rejected, failed), call history, recording, transcript and cost.
- Each peer receives an INVITE matching Asterisk's for that peer (section 5.4), checked by golden fixtures.
- No peer is sent INVITEs faster than its cap (default 20/s).
- **Every call's exact SIP result is kept** (section 5.8): the SIP code, the Q.850 cause and how it ended, in the
  call's Dograh record and its logs, beside the unchanged status. Asterisk never gave us this.
- **Encryption can be switched on later** without a rewrite (section 5.9).
- SIP + RTP at most ~0.002 core per call at 1,000 calls (the R&D measured 0.0013–0.0018).
- `TELEPHONY=ari` (the default) keeps today's behaviour, unchanged.

**Non-goals (now)**
- Inbound calls and transfer: they stay on ARI (about 1 inbound call and 0 transfers in 30 days). Future work.
- Registration of any kind. **The engine never sends REGISTER**, least of all as `voice_agent`: Asterisk's
  registration carries Dograh's inbound organizations.
- Digest authentication: neither peer has challenged an INVITE (0 of 5,246). A 401/407 is a dial failure with a clear log.
- Session timers (the 30 s dead-media check already ends a dead call faster), re-INVITE/UPDATE initiated by us,
  Opus, DTMF collection, GSM.
- Turning encryption on now: the peers would need certificates, and their onward legs are plain anyway (5.9).
- Our own RTP module: only if profiling shows RustRTC's per-frame `Bytes` matters (milestone 5).

**Anti-goals (a failure even if calls connect)**
- Worse audio than through Asterisk: the STT hears less clearly, or TTS sounds harsh (bad 8↔16 kHz conversion).
- A call stays "live" after the peer's BYE (the peer hangs up first ~76% of the time; the rsipstack late-cancel gotcha).
- A status that differs from what ARI would have reported for the same SIP outcome (campaign retries and reports depend on it).
- Overloading a peer: both choked in the Dec 10 burst (server225 at ~55 INVITEs/s, voice_agent_230 503s at ~45/s).
- A contact lost or double-dialed when a dial fails.
- Breaking an engine invariant in `CLAUDE.md` (pacer, frames, two tasks per call, bounded queues, bind before offer).

## 3. Constraints

- **Invariants** (`CLAUDE.md`): 20 ms `new_ticker()` pacer with `Skip`; `Frame = [u8; 640]` slin16 moved by value;
  two tasks per call joined by bounded channels (caller audio cap 50, agent audio cap 5); one shared HTTP client; the
  RTP port bound **before** the INVITE that names it (invariant 9).
- **Conventions**: `anyhow` + `.context()`, never panic on a call path; `tracing` with `call_id` and `event`, INFO tells
  the call's story; tests against mocks speaking the real protocol; `cargo fmt` (140 cols), clippy clean.
- **The peers** (from Asterisk's `sip.conf` and Homer): server225 is Asterisk 16.14 at 192.168.26.225:50660;
  voice_agent_230 is FreeSWITCH 1.11.4 at 192.168.26.230:5080. Both trust by source IP. Their media IP equals their
  signalling IP; RTP ports .225 10018–49998, .230 16384–32766. Both always answer PCMU + telephone-event 101, send 183
  with SDP for every call, and send the same SDP in the 200.
- **Numbers**: the dialer's endpoint string already carries each peer's number format (`dial_prefix`, via
  `src/dograh/trunks.rs`). The SIP layer never rewrites numbers.
- **Network** (blocks real calls only): the peers allow-list 192.168.26.88 for SIP and RTP (being arranged).
- **Libraries**: rsipstack `0.8.x` for SIP, rustrtc `0.6.x` for SDP/RTP, exact versions pinned.

## 4. Approaches

**Libraries.** Decided by the R&D (`rnd/direct-sip/README.md`): rsipstack + RustRTC over rvoip (same CPU; rvoip has one
maintainer and rejected a malformed ACK that rsipstack handled). Our own RTP module stays the fallback.

**How it fits in** (picked: A):

| | A. A second call manager, `src/sip/` (picked) | B. One manager over a transport trait | C. A separate SIP gateway process |
|---|---|---|---|
| What | New module beside `src/ari/`, sharing `callagent`, `MediaIo`, the post-call pool and the dialer's `CallPlacer` | Refactor `ari::Manager` into one of two implementations | A process speaking SIP to the peers and AudioSocket to the engine |
| Risk to today's calls | None: ARI code untouched | High: the 1,800-line ARI manager is rewritten | None |
| Cost | Some duplication of the call lifecycle | Least duplication, most churn | A hop and a second process again |
| Precedent | The Go repo's `TELEPHONY=freeswitch` | — | — |

**Status mapping** (picked: parity): chan_sip's `hangup_sip2cause()` (Asterisk 20.19), not RFC 3398, because it is what
produces today's statuses. RFC 3398 differs on several codes (408, 487, 5xx), which would change campaign results
between the two backends.

## 5. Design

### 5.1 Configuration

| Setting | Default | Meaning |
|---|---|---|
| `TELEPHONY` | `ari` | `sip`: Vaani's outbound calls go over SIP (no ARI WebSocket; inbound stays on Asterisk) |
| `SIP_BIND` | `0.0.0.0:5060` | UDP address the endpoint listens on |
| `SIP_PUBLIC_IP` | required with `sip` | our address in Via, From/Contact defaults and SDP (192.168.26.88) |
| `RTP_PORT_MIN` / `RTP_PORT_MAX` | `20000` / `40000` | media ports, one per call, from the existing port pool (`media/ports.rs`) |
| `SIP_PEERS` | required with `sip` | path to a JSON file of peers (below; JSON because serde_json is already a dependency) |
| `SIP_PEER_INVITE_RATE` | `20` | INVITEs per second per peer, at most (a peer entry may override it) |

`SIP_PEERS`, one table per peer, named as the dialer names it (`sip_trunks.asterisk_peer`, the org's `outbound_trunk`):

```json
{
  "server225":       { "host": "192.168.26.225", "port": 50660 },
  "voice_agent_230": { "host": "192.168.26.230", "port": 5080, "from_user": "voice_agent",
                       "from_host": "192.168.26.230:5080", "contact_user": "voice_agent" }
}
```
`from_user` / `contact_user` empty or absent: `+91<cli10>`; `from_host` absent: `SIP_PUBLIC_IP:port`; an optional
`invite_rate` overrides `SIP_PEER_INVITE_RATE` for that peer.

A peer the dialer names but the file lacks fails the dial with `sip.peer_unknown`, and the contact is requeued like
an ARI refusal.

### 5.2 Modules

```
src/sip/
  mod.rs       — start(): one rsipstack Endpoint + DialogLayer per process, its request/dialog loops; shutdown
  dial.rs      — the CallPlacer: peer lookup, rate cap, INVITE build, ring timeout/CANCEL, outcome; runs the call
  invite.rs    — builds the INVITE and SDP offer exactly as section 5.4 (pure functions: the golden fixtures test these)
  media.rs     — one call's RTP: rustrtc → MediaIo (two tasks), packet ⇄ frame
  g711.rs      — µ-law/A-law tables and the 8 kHz ⇄ 16 kHz half-band filter (fixed buffers, no allocation)
  status.rs    — chan_sip's hangup_sip2cause table + the after-CANCEL rule → status_for_cause
  peers.rs     — SIP_PEERS loading, lookup, per-peer rate limiter
```

`main.rs` picks the backend from `TELEPHONY`: with `sip`, the dialer (`src/campaign/runner.rs`) and the test call
(`src/campaign/testcall.rs`) get the SIP placer as their `CallPlacer`, and no ARI manager runs. `DialRequest` is reused
as is: the placer parses `endpoint` (`SIP/<number>@<peer>` or `PJSIP/<number>@<peer>`, already in the peer's number
format) into number and peer, and reads `caller_id` (already `"<cli10>" <+91<cli10>>`) for the display name and
`<cli10>`. The runner doesn't change. The organization's provider check (`"ari"`) is unchanged.

### 5.3 Media (per call)

```
RTP in → rustrtc track → reader task: drop non-audio PT → G.711 decode → 8→16 kHz → [u8;640] frames → inbound (cap 50) → agent
agent → outbound (cap 5) → writer task, own new_ticker(): frame (or silence) → 16→8 kHz → G.711 → RTP out, 20 ms
```

- Exactly two tasks per call, as `media/call.rs`; the agent sees the same `MediaIo` (inbound, outbound, closed, stats).
- **Payload types:** only packets with the negotiated audio PT (normally 0, PCMU) are decoded. PT 101 (telephone-event)
  and anything else are dropped and counted, never decoded as audio.
- **PCMU and PCMA both first-class;** the peers always answer PCMU.
- **Early RTP:** media starts at the 183's SDP if it comes. Caller audio before the 200 is dropped (the agent starts at
  the answer), but RTP arriving early is not an error, and latching uses it.
- **Repacketizing:** the reader keeps a carry buffer and emits a 640-byte frame per 320 samples whatever the packet
  size (server225's answer has no `a=ptime`). Outbound is always 20 ms.
- **8 ↔ 16 kHz:** a fixed half-band FIR (~31 taps) with state across frames, not the R&D's sample averaging.
- **No jitter buffer at first:** decode in arrival order; count sequence gaps and reorders in `MediaStats`; add one only
  if those counts say so.
- **Dead media:** no RTP for `MEDIA_DEAD_TIMEOUT_SECONDS` cancels the call, as today.
- **Symmetric RTP:** send to where the peer's packets come from (RustRTC latching). The peers' media IP is their
  signalling IP; the SDP's port is used until the first packet.

### 5.4 The INVITE, per peer (golden fixtures)

Offer SDP for both: `m=audio <port> RTP/AVP 0 8 101`, `a=rtpmap:0 PCMU/8000`, `a=rtpmap:8 PCMA/8000`,
`a=rtpmap:101 telephone-event/8000`, `a=fmtp:101 0-16`, `a=ptime:20`, `a=sendrecv`. No GSM.

server225 (from_user, from_host, contact_user empty):
```
INVITE sip:<10 digits>@192.168.26.225:50660 SIP/2.0
Via: SIP/2.0/UDP <SIP_PUBLIC_IP>:<port>;branch=z9hG4bK…;rport
From: "<cli10>" <sip:+91<cli10>@<SIP_PUBLIC_IP>:<port>>;tag=…
To: <sip:<10 digits>@192.168.26.225:50660>
Contact: <sip:+91<cli10>@<SIP_PUBLIC_IP>:<port>>
```
voice_agent_230:
```
INVITE sip:0<10 digits>@192.168.26.230:5080 SIP/2.0
From: "<cli10>" <sip:voice_agent@192.168.26.230:5080>;tag=…
To: <sip:0<10 digits>@192.168.26.230:5080>
Contact: <sip:voice_agent@<SIP_PUBLIC_IP>:<port>>
```
Both: one Via with `;rport`, `Max-Forwards: 70`, an `Allow` list, `Supported: replaces, timer`; **no** Session-Expires,
P-Asserted-Identity, Remote-Party-ID or `X-` headers. The number in the Request-URI and To is the endpoint's, unchanged.
The fixtures compare our INVITE to these with the tag, branch, Call-ID, CSeq and SDP session ids masked.

### 5.5 Outbound call flow

1. Parse the endpoint, look up the peer (else `sip.peer_unknown`, dial fails), wait for the peer's rate limiter.
2. Take an RTP port, **bind it**, build the INVITE (5.4), send it. rsipstack's default T1 = 500 ms (not Asterisk's 100 ms).
3. While it rings, prepare the agent (workflow, STT) as the ARI path does once answered. 183: start latching only.
4. 200 OK: ACK, start media, run the agent on the dialer's run, `Outcome { connected: true }`. **Every retransmitted
   200 is ACKed again** (Asterisk failed this under load on Dec 10; the peer resent 200 up to 55 times).
5. Ring timeout (`OUTBOUND_RING_TIMEOUT_SECONDS`, 30 s, as ARI's originate today): CANCEL.
6. Outcome, called exactly once:
   - **Any final response after our CANCEL** (487, 603, or a 481 to the CANCEL) → no-answer. server225 answers a CANCEL
     with 603 in 247 of 405 cases.
   - Otherwise the code → chan_sip's `hangup_sip2cause` → the existing `status_for_cause` (17 busy, 19 no-answer,
     21 rejected, else failed). The Reason header is ignored. Table (Asterisk 20.19): 401/403/407/603 → 21; 404/485/604
     → 1; 408 → 18; 409 → 41; 410 → 22; 420 → 3; 480/483 → 19; 484 → 28; 486/600 → 17; 488/606 → 58; 500 → 38;
     501 → 29; 502 → 27; 503 → 34; 504 → 102; 405/411/413–415/481/482/487/491/493/505 → 127; other 4xx/6xx → 127;
     other 5xx → 34.
   - **No response at all** (Timer B, 32 s): failed.
7. In-dialog re-INVITE or UPDATE from the peer: 200 with the same SDP; OPTIONS: 200. No session timers.
8. Hangup: the agent's end-call sends BYE. The peer's BYE, or `DialogState::Terminated` for any reason, cancels the call
   token at once. **Never rely on the dialog's own cancel token** (it fired ~20 s late in the R&D).
9. Shutdown: no new dials, CANCEL ringing calls, let live calls finish or end at `SHUTDOWN_WAIT_SECONDS`.

### 5.6 What stays the same

`callagent::prepare`/`into_agent`, the agent and its barge-in, recordings, the post-call worker pool (`record_run`),
the dialer (org rate and concurrency limits, retries, breaker, routing by CLI), the load guard, metrics and the OTLP
`call` span. Inbound and transfer: Asterisk, unchanged.

### 5.7 Logs, metrics, traces

- Events: `sip.invite` (peer, number, SIP Call-ID), `sip.early_media`, `sip.answered`, `sip.failed` (sip_code,
  cause, status, detail), `sip.cancel`, `sip.bye` (who), `sip.peer_unknown`, `sip.rate_wait` (DEBUG), `rtp.first_packet`,
  `rtp.dropped_pt`, `rtp.gaps`.
- Metrics: `vaani_sip_responses_total{peer,code}`, `vaani_sip_invites_total{peer}`, `vaani_sip_rate_wait_seconds`,
  `vaani_rtp_dropped_total{why}`; the existing call and media metrics keep their names.
- Traces: an `sip.dial` child span of the call span (INVITE → final response), so ring time shows in the trace.
- Homer: the engine's SIP is captured on .88 by a HEP agent (heplify, no code), so it appears in the same Homer 11 as
  Asterisk's today.

### 5.8 The exact SIP result, kept with every call

Today's status stays the one the dialer and Dograh use (`busy`, `no-answer`, …). Beside it, every SIP call keeps what
actually happened:

- `Outcome` (`src/ari/outbound.rs`) gains `sip_code: u16` (0 = none: the ARI path, or no response) and
  `detail: &'static str` (`""`, `"ring_timeout"` when we CANCELed, `"no_response"` after Timer B). It stays `Copy`.
- The dialer's `campaign.not_connected` log line adds `sip_code` and `detail`.
- `mark_not_connected` (`src/dograh/outbound.rs`) adds one key to the run's `gathered_context`:
  `"telephony": {"sip_code": 480, "q850_cause": 19, "detail": "ring_timeout"}`. Absent values are `null`: over ARI it
  is `{"sip_code": null, "q850_cause": <Asterisk's cause>, "detail": null}`, so both backends can be compared. The
  existing `call_tags` and `call_disposition` are unchanged.
- A connected call logs the 200 on `sip.answered` and who sent the BYE on `sip.bye` (`by = "peer" | "agent"`).
- `vaani_sip_responses_total{peer,code}` counts every final response.

Example: a no-answer that today is just `NO_ANSWER` now also says whether the peer sent 480 or we gave up at 30 s,
so "nobody picked up" can be told apart from "the peer refused to try".

### 5.9 Encryption, ready for later

Plain UDP SIP and RTP now (both peers are on the local network; their onward legs are unencrypted). Both libraries
support encryption (rsipstack: SIP over TLS; rustrtc: SRTP), and the code keeps the places that would change to four:

| Turning on | Where | What changes |
|---|---|---|
| SIP over TLS | `SipStack::start` (the transport) and the peer entry (`"transport": "tls"`) | a TLS listener/connection instead of UDP |
| SRTP | `invite::sdp_offer` (`RTP/SAVP` + `a=crypto`), `media::Depacketizer::push` / `Packetizer::packet` | decrypt after receive, encrypt before send |

No setting is added until a peer can do it (a switch with one possible value is dead code). When one can: add
`transport` and `srtp` to that peer's entry, implement the four places, and test against the peer with TLS/SRTP on.

## 6. Testing

- **Unit:** G.711 round-trip; the FIR (a 1 kHz tone through 8→16→8 within 0.5 dB; a 6 kHz tone cut ≥ 40 dB going
  16→8); repacketizing (30 ms and ptime-less packets into 20 ms frames); PT 101 dropped; the status table for every
  code above and the after-CANCEL rule.
- **SIP result kept:** a not-connected run's `gathered_context.telephony` holds the code, cause and detail (480 →
  `{480, 19, null}`, ring timeout → `{487, 19, "ring_timeout"}`, no response → `{null, null, "no_response"}`), and over
  ARI `{null, <cause>, null}`; `call_tags`/`call_disposition` unchanged.
- **Golden fixtures:** the two INVITEs of 5.4, built by `invite.rs`, compared byte for byte after masking.
- **Protocol (testkit):** an in-process mock peer on rsipstack, for: answered → talked to → hung up by each side (the
  peer's BYE ends the call within one tick); 183 + early RTP then 200; each of 480, 603, 487, 408, 503, 500, 486, 404,
  403 reporting its status once; ring timeout → CANCEL → 487, → 603 (the race), → 481; no response → failed after
  Timer B; a retransmitted 200 ACKed each time; re-INVITE/UPDATE/OPTIONS answered 200; 401 → failed with its log line.
- **Rate cap:** 100 dials queued for one peer go out at ≤ the cap per second; two peers don't share a cap.
- **Load:** the R&D's SIPp harness as the peer, against the real engine (mock STT/TTS/LLM from `loadgen`), at
  200/500/1,000 calls: cost per call, no dropped frames, no late ticks, RSS.
- **Audio quality (anti-goal):** 20 Dec 11 recordings played into the engine via SIPp and into Asterisk; transcripts
  compared; TTS listened to on a phone.
- **Real calls:** voice_agent_230 first, then server225, 10–20 calls each, then one small campaign.

## 7. Milestones (each with its "done" signal)

1. **Skeleton + media (mock peer):** `TELEPHONY=sip` starts the endpoint; a call to the mock peer hears the agent and
   the agent hears the peer. *Done:* the answered-call protocol test passes; frames both ways; invariants hold.
2. **Outbound + statuses + fixtures + rate cap:** the dialer places calls over SIP; every outcome maps to its status
   once and its SIP result is kept (5.8); both golden INVITEs match; the cap holds. *Done:* those tests pass, plus the runner tests with the SIP placer.
3. **Load + audio check:** 1,000 calls at ≤ 0.002 core per call for SIP + RTP; transcripts no worse than Asterisk's.
   *Done:* numbers in `docs/performance/BENCHMARK.md`.
4. **Real calls:** voice_agent_230, then server225, then one campaign. *Done:* a campaign's numbers next to an ARI
   campaign's. Needs the allow-list.
5. **Only if profiling at 3 or 4 shows RustRTC's per-frame `Bytes` matters:** our own RTP module behind `media.rs`.

## 8. Future

Inbound over SIP (answer-when-ready, 503 refusal); transfer (REFER or engine bridge); TLS/SRTP per peer (5.9); overload back-off on a peer's 503
(pause that peer briefly); our own RTP module.

## 9. Left to the builder

Code layout inside `src/sip/`; the FIR taps (meeting section 6's numbers); the limiter's shape (a token bucket per peer);
metric buckets; the mock peer's structure; extracting lifecycle code shared with ARI only where identical.
