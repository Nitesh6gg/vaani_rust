# Direct SIP calling (Path C) — design

Status: draft for approval · Branch: `sip` · Based on the R&D in `rnd/direct-sip/` (branch `claude/rnd-direct-sip`).

## 1. Intent

Today every call goes engine ⇄ Asterisk (192.168.26.249) ⇄ the trunk peers. Asterisk is the capacity limit: ~700 talking
calls at 75% of its 4 vCPU (0.0040 core per call), while the engine box (.88, 32 cores) projects ~3,100. The R&D showed
the engine can speak SIP and RTP itself for ~0.0015 core per call, so .88 alone could carry ~2,600 talking calls, with no
second machine and one fewer hop.

This adds a second telephony backend, `TELEPHONY=sip`, beside the ARI one. The agent, Dograh, recordings, call
history and the campaign dialer stay as they are; only the part that talks to the phone network changes.

## 2. Goals, non-goals, anti-goals

**Goals**
- Outbound campaign calls placed directly to the trunk peers, with the same Dograh records, statuses and dispositions
  as over ARI (busy, no-answer, rejected, failed; call history, recording, transcript, cost).
- Inbound calls answered directly, under the same rule as today: answered only once the agent is ready, refused with
  "busy/congestion" when it can't be ready in `ANSWER_WAIT_SECONDS`.
- Transfer to a phone number.
- Per-call cost at most ~0.002 core for SIP + RTP at 1,000 calls (the R&D measured 0.0013–0.0018).
- Switching back is one setting: `TELEPHONY=ari` (the default) keeps today's behaviour, unchanged.

**Non-goals (this project)**
- Encrypted audio (SRTP), TLS signalling, Opus, WebRTC, video.
- DTMF collection (the engine has none today).
- Running ARI and SIP in the same process at once (one backend per process).
- Our own RTP module: only if profiling shows RustRTC's per-frame `Bytes` matters (section 7).

**Anti-goals (a failure even if calls connect)**
- Worse audio than through Asterisk: the STT hears less clearly, or TTS sounds harsh (bad 8↔16 kHz conversion).
- A call stays "live" after the far end hung up (the rsipstack late-cancel gotcha found in the R&D).
- A campaign contact is lost or double-dialed when a dial fails.
- Breaking any engine invariant in `CLAUDE.md` (pacer, frames, two tasks per call, bounded queues, bind before offer).

## 3. Constraints

- **Invariants** (`CLAUDE.md`): 20 ms `new_ticker()` pacer with `Skip`; `Frame = [u8; 640]` slin16 moved by value; two
  tasks per call joined by bounded channels (caller audio cap 50, agent audio cap 5); one shared HTTP client; the media
  socket bound **before** its address goes into SDP (invariant 9: the RTP port is bound before the INVITE or 200 OK that
  names it).
- **Conventions**: `anyhow` + `.context()`, never panic on a call path; `tracing` with `call_id` and `event` on every
  line, INFO tells the call's story; tests against mocks speaking the real protocol; `cargo fmt`, clippy clean.
- **The trunk peers are FreeSWITCH boxes behind Asterisk** (`src/dograh/trunks.rs`). A call must go to the peer that
  owns its caller ID, with the callee as `dial_prefix` + last ten digits and the caller ID's ten digits as the From
  display name (`"7313744524" <sip:FROMUSER@…>`): the peer routes on that name, and Asterisk's `from_user` overwrites
  the From user. Dograh's `sip_trunks` only names the Asterisk peer (`asterisk_peer`); the peer's address, `from_user`
  and any credentials live in Asterisk's `pjsip.conf` today, so SIP needs them in its own config (section 5.1).
- **Network**: the peers must accept INVITEs and RTP from .88 instead of .249 (allow-list), and .88 must accept SIP
  on its SIP port and RTP on its media port range.
- **Libraries** (from the R&D): rsipstack `0.8.x` for SIP, rustrtc `0.6.x` for SDP/RTP, pinned exact versions.

## 4. Approaches

**Libraries.** Decided by the R&D (`rnd/direct-sip/README.md`): rsipstack + RustRTC over rvoip (same CPU; rvoip has
one maintainer, no trunk registration and rejected a malformed ACK that rsipstack handled). Our own RTP module was the
third option; it stays the fallback for when profiling says so.

**How it fits into the engine** (picked: A):

| | A. A second call manager, `src/sip/` (picked) | B. One manager over a transport trait | C. A separate SIP gateway process |
|---|---|---|---|
| What | New module beside `src/ari/`, sharing `callagent`, `MediaIo`, `record_run`, the dialer's `CallPlacer` | Refactor `ari::Manager` so ARI and SIP are two implementations of one trait | A small process that speaks SIP to the peers and AudioSocket to the engine |
| Risk to today's calls | None: ARI code untouched | High: the 1,800-line ARI manager is rewritten | None |
| Cost | Some duplication of the call lifecycle (answer, teardown, backstop) | Least duplication, most churn | A hop and a second process again (the thing Path C removes) |
| Precedent | The Go repo's `TELEPHONY=freeswitch` | — | — |

A keeps ARI production safe while SIP is proven; shared pieces are reused by calling them, not by restructuring.
Duplication that turns out to be identical can be pulled out later, once both work.

## 5. Design

### 5.1 Configuration

| Setting | Default | Meaning |
|---|---|---|
| `TELEPHONY` | `ari` | `sip` runs the SIP backend instead of ARI (no ARI WebSocket is opened) |
| `SIP_BIND` | `0.0.0.0:5060` | UDP address the SIP endpoint listens on |
| `SIP_PUBLIC_IP` | the bind address | the address written in Contact/Via and SDP (the address peers reach .88 at) |
| `RTP_PORT_MIN` / `RTP_PORT_MAX` | `20000` / `40000` | media ports, one per call from the existing port pool (`media/ports.rs`) |
| `SIP_PEERS` | none | path to a TOML file: one entry per `asterisk_peer` name (below) |
| `SIP_CODECS` | `PCMA,PCMU` | offered/accepted in this order |

`SIP_PEERS` file, one table per peer named as in `sip_trunks.asterisk_peer` (and the organization's `outbound_trunk`):

```toml
[peers.fs-group-1]
host = "10.0.0.11"          # where INVITEs go
port = 5060
from_user = "vaani"         # Asterisk's from_user for this peer
# username = "…"            # only if the peer challenges (401/407); password from SIP_PEER_<NAME>_PASSWORD
```

A peer the table names but the file lacks is a dial failure with a clear log line (`sip.peer_unknown`), and the
contact is requeued like an ARI refusal. **The values come from Asterisk's `pjsip.conf`** (open item 1).

### 5.2 Modules

```
src/sip/
  mod.rs       — start(): one rsipstack Endpoint + DialogLayer per process (like the one ARI WebSocket), its loops
  manager.rs   — per-call lifecycle: inbound answer-when-ready, outbound dial, hangup, teardown, backstop, transfer
  media.rs     — one call's RTP: rustrtc PeerConnection → MediaIo (two tasks), packet ⇄ frame
  g711.rs      — A-law/µ-law tables and the 8 kHz ⇄ 16 kHz conversion (fixed buffers, no allocation)
  status.rs    — SIP final response → Q.850 cause → the existing status_for_cause
  peers.rs     — SIP_PEERS loading and lookup
```

`main.rs` picks the backend from `TELEPHONY`. The dialer gets the SIP manager as its `CallPlacer`
(`src/campaign/runner.rs`) and `DialRequest` is reused as is: the SIP manager parses its `endpoint`
(`PJSIP/<number>@<peer>`, already prefixed and stripped by the dialer's trunk routing) into the number and the peer
name, and takes the display name from `caller_id` (already `"<ten digits>" <+91…>`). So the runner doesn't change.
The organization's `provider` check (`"ari"`) accepts `"ari"` under either backend, so Dograh needs no change.

### 5.3 Media (per call)

```
RTP in → rustrtc track → reader task: G.711 decode → 8→16 kHz → [u8;640] frames → inbound (cap 50) → agent tick
agent → outbound (cap 5) → writer task, own new_ticker(): frame (or silence) → 16→8 kHz → G.711 → RTP out
```

- Exactly two tasks per call, as `media/call.rs`; the agent sees the same `MediaIo` (inbound, outbound, closed, stats).
- **Repacketizing:** a peer may send 30 ms packets (the R&D's SIPp did). The reader keeps a carry buffer and emits a
  640-byte frame per 320 samples, whatever the packet size; outbound is always 20 ms (`ptime:20`).
- **8 ↔ 16 kHz:** a fixed half-band FIR (about 31 taps), up and down, with state carried across frames. Not the R&D's
  sample-averaging, which images and aliases. The anti-goal check is in section 6.
- **No jitter buffer at first:** packets are decoded in arrival order (Asterisk passed AudioSocket frames the same
  way). Sequence gaps and reorders are counted (`MediaStats`), and a jitter buffer is added only if those counts say so.
- **Dead media:** no RTP for `MEDIA_DEAD_TIMEOUT_SECONDS` cancels the call, as today.
- **Symmetric RTP:** send to where the peer's packets come from once the first arrives (RustRTC latching), so a NAT on
  the path doesn't lose our audio.
- The `stats` fields keep their meaning, so `call.summary`'s `packets_in`/`packets_out` read the same.

### 5.4 Call flows

**Outbound (campaign or test call).**
1. Look up the peer, take an RTP port, **bind it**, build the SDP offer (PCMA, PCMU, `ptime:20`).
2. INVITE `sip:<dial_prefix+last10>@host:port`, From `"<cli ten digits>" <sip:from_user@SIP_PUBLIC_IP>`.
3. While it rings, prepare the agent (workflow, STT) as the ARI path does once answered. Early media (183) is ignored.
4. 200 OK: ACK, set the remote SDP, start media, run the agent on the dialer's run. `Outcome { connected: true }`.
5. A final error, or ring timeout (CANCEL): `Outcome { connected: false, status }` from `status.rs`. RFC 3398 maps the
   SIP code to Q.850 (486→17 busy, 480/408/487-after-our-CANCEL→19 no answer, 603→21 rejected, 404→3, 503→34…), then
   the existing `status_for_cause`. `done` is called exactly once (the ARI test for this is mirrored).
6. A 401/407 challenge is answered once with the peer's credentials; a second challenge is a failure.

**Inbound.** The call's `CallInfo` comes from the INVITE: the called number from the Request-URI user (what
Asterisk's dialplan `exten` carries today), the caller from the From user and display name. INVITE → 100 Trying, then 180 Ringing while the agent is prepared (bounded by `MAX_CONCURRENT_SETUPS` and
`ANSWER_WAIT_SECONDS`, and refused while overloaded, as `Manager::setup`). Ready: bind the RTP port, 200 OK with the
answer SDP. Not ready in time, or any failure first: `503 Service Unavailable` (the SIP form of today's "congestion").
Never answered late.

**Hangup.** The agent's end-call: BYE. The far end's BYE, or `DialogState::Terminated` for any reason: cancel the call
token at once and tear down. **Never rely on the dialog's own cancel token** (the R&D saw it fire ~20 s late).

**Transfer** (the agent's `TransferFn`, unchanged).
- First choice: REFER to the destination, if the peers accept it. A NOTIFY with 200 ends our leg; a failure is
  reported to the agent as today.
- If the peers don't take REFER: the engine places a second INVITE to the destination through the same peer, plays the
  existing hold audio to the caller while it rings, then relays RTP between the two legs (no agent, no STT). That is a
  third task for that call only while bridged.
- Which one is open item 3.

**Shutdown.** Stop accepting INVITEs (503), hang up ringing outbound calls, let live calls finish or end at
`SHUTDOWN_WAIT_SECONDS`, as the ARI manager does.

### 5.5 What stays the same

`callagent::prepare`/`into_agent`, the agent and its barge-in, recordings (the recorder works on frames),
`record_run` and the post-call worker pool, the dialer (limits, retries, breaker, trunk routing by CLI), the load guard
(refuse new calls over `LOAD_SHED_CPU_PERCENT`), metrics and OTLP spans (a `call` span per call).
`ari/sweep.rs` has no SIP counterpart: a call with no live dialog is torn down by the dialog state itself.

### 5.6 Logs and metrics

Every call line has `call_id`, plus the SIP `Call-ID` once on `sip.dialog` (INFO) to find it in a packet capture.
New events: `sip.invite` (in/out), `sip.ringing`, `sip.answered`, `sip.failed` (code, reason, cause), `sip.bye`
(who), `sip.peer_unknown`, `rtp.first_packet`, `rtp.gaps`. New metrics: `vaani_sip_responses_total{code}`,
`vaani_rtp_gaps_total`, and the existing call and media metrics under the same names.

## 6. Testing

- **Unit:** G.711 round-trip; the FIR: a 1 kHz tone survives 8→16→8 within 0.5 dB, and a 6 kHz tone is cut by
  ≥ 40 dB going 16→8 (the "no harsh TTS" check); repacketizing 30 ms packets into 20 ms frames; the SIP → status table.
- **Protocol (testkit):** a mock peer built on rsipstack in-process (like the Sarvam mocks), for: an outbound call
  answered, talked to and hung up by each side; busy/no-answer/rejected each reporting its status once; ring timeout
  → CANCEL; a 407 challenge answered; inbound answered only when ready and refused with 503 when not; the far end's BYE
  ends the call within one tick, not 20 s; transfer (REFER or bridge).
- **Load:** the R&D's SIPp harness against the real engine (mock STT/TTS/LLM from `loadgen`) at 200/500/1,000 calls:
  cost per call, no dropped frames, no late ticks, RSS.
- **Audio quality (anti-goal):** 20 Dec 11 recordings played through SIPp into the SIP engine and into Asterisk; the
  STT transcripts compared, and TTS output listened to on a phone.
- **Real calls:** 10–20 calls through one peer with `TELEPHONY=sip` on a test box, then one small campaign.

## 7. Milestones (each with its "done" signal)

1. **Skeleton + media:** `TELEPHONY=sip` starts the endpoint; the mock peer's call hears the agent's greeting and the
   agent hears the peer's audio. *Done:* the protocol test passes, frames both ways, invariants hold.
2. **Outbound + statuses:** the dialer places calls over SIP; every failure maps to its Dograh status once.
   *Done:* the runner tests pass against the SIP placer with the mock peer.
3. **Inbound:** answer-when-ready and 503 refusal. *Done:* the three inbound tests pass.
4. **Transfer.** *Done:* the transfer test passes for the chosen method.
5. **Load + audio check:** 1,000 calls at ≤ 0.002 core per call for SIP + RTP; transcripts no worse than Asterisk's.
   *Done:* numbers recorded in `docs/BENCHMARK.md`.
6. **Real carrier:** 10–20 calls, then one campaign. *Done:* a campaign's numbers next to an ARI campaign's.
7. **Only if profiling at 5 shows RustRTC's per-frame `Bytes` matters:** our own RTP module behind the same `media.rs`
   seam.

## 8. Open items

Theirs (they change what gets built):
1. Each trunk peer's address, port, `from_user`, and whether it authenticates by IP or challenges with a password
   (the peer sections of Asterisk's `pjsip.conf`, passwords removed).
2. Do inbound calls exist in production, and where do they come from (the same peers)?
3. Do the FreeSWITCH peers accept REFER for transfer, and is transfer used in production campaigns?
4. Can .88 be allow-listed on the peers (or the network path) for SIP and RTP?

Left to the builder: code layout inside `src/sip/`, the exact FIR taps (meeting the section 6 numbers), metric
bucket choices, how the mock peer is structured, and whether shared lifecycle code is extracted (only where identical).
