# Runbook: running the Rust engine

Everything here is read from the code and the existing docs; "not built" marks what an operator might expect and does not
exist yet. Settings are in the `README.md` environment table, measured numbers in `docs/performance/BENCHMARK.md`.

## Start, health, stop

- **Start:** `./target/release/vaani` with the environment from `README.md`. It needs ffmpeg on `PATH`, `ca-certificates` (HTTPS is verified against the system trust store), Dograh's Postgres
  (`DOGRAH_DB_URL`), MinIO settings, Sarvam keys through Dograh, and Redis only if campaigns are enabled. One process connects one ARI
  WebSocket under `ARI_APP`; **no two engines may share an app name** (Asterisk sends a Stasis app's events only to the most
  recently connected client).
- **Health:** `GET :9091/healthz` is 200 only while the ARI WebSocket is connected (503 `ari disconnected` otherwise;
  with `TELEPHONY=sip`, 200 while the process is up).
  `GET :9091/metrics` is Prometheus text. The address is `METRICS_ADDR`.
- **Stop (SIGTERM or Ctrl-C):** **every call in progress is hung up at once** (there is no drain mode: not built), then the
  process waits up to `SHUTDOWN_WAIT_SECONDS` (60) for ended calls to finish writing their Dograh records and exits as soon as
  they are done. Records still unwritten after that are lost (the recordings live in memory). Restart outside call hours or after
  taking the box out of the trunk's rotation.
- **Open files:** about 3 per call. At start the engine raises its own soft limit to the hard one (as Go does) and logs
  `fd_limit` (or `fd_limit.low` below 4,096: about limit/3 calls). The hard limit must allow it: `LimitNOFILE=65536` under
  systemd, or `ulimit -Hn`. `process_max_fds` is the limit in force; `process_open_fds` near it means calls are about to fail.
- **Runtime settings (`TOKIO_WORKER_THREADS`, `TOKIO_ALT_TIMER`):** read before the runtime starts, from the environment or
  `.env`. A systemd drop-in (`Environment=...`) still wins over `.env`. The start line `runtime.started` shows the worker
  count and whether the alternative timer is on.

## What it does when busy

An inbound caller rings while the engine loads its workflow and opens its STT, then waits for a setup turn
(`SETUP_CONCURRENCY`, 16), then is answered. The caller is refused as congestion (SIP 503) instead of being answered late when
that takes over `ANSWER_WAIT_SECONDS` (10), when the CPU guard is on (`LOAD_SHED_CPU_PERCENT`, 90; calls up are never dropped), or
when any step before the answer fails. A staged call whose media channel never enters Stasis is hung up after
`SETUP_TIMEOUT_SECONDS` (15). Calls in progress are not affected by any of these.

## Reading it

| Question | Look at |
|---|---|
| Is Asterisk connected? | `vaani_ari_connected`, `/healthz`, `vaani_ari_reconnects_total` (a reconnect hangs up every call: events in the gap were lost) |
| How many calls? | `vaani_calls_active`, `vaani_calls_setting_up` (answered, not yet bridged), `vaani_media_ports_in_use` |
| Are callers being refused? | `vaani_calls_rejected_total{reason="cpu"\|"answer_wait"\|"setup", direction}`, `vaani_overloaded`, `vaani_cpu_load_ratio`; log events `call.rejected`, `call.answer_wait_expired`, `load.overloaded` / `load.recovered` |
| Did setup fail or stall? | `vaani_calls_setup_timeout_total`; log events `call.setup_failed`, `call.setup_timeout`, `media.no_connection`, `media.port_busy` |
| Is audio late? | `vaani_pacer_drift_ms`, `vaani_media_queue_dropped_total`, `vaani_media_inbound_dropped_total`, `vaani_media_inbound_late_total`, `vaani_media_watchdog_timeouts_total` |
| Post-call work backing up? | `vaani_post_call_running`, `vaani_post_call_waiting`, `vaani_recording_bytes` (memory held by recordings) |
| Postgres pool? | `vaani_db_pool_in_use`, `_waiting`, `_timeouts_total` (waiting or timeouts mean the pool or a slow dependency) |
| How long do callers wait for a reply? | `vaani_caller_wait_ms` (a histogram: the caller's last speech to the first reply audio the engine produces, flush wait included; add about 100 ms for the playout queue, plus Asterisk and the phone network), `caller_wait_p50_ms` / `caller_wait_p95_ms` in `call.summary`, and one `turn.timing` line per reply: `vad_end_to_flush_ms`, `flush_to_transcript_ms`, `transcript_to_audio_ms`, `tts_cold` (true when the turn had to open its TTS socket). `reply_latency_*` starts at Sarvam's end-of-speech and leaves the flush wait out |
| Providers slow? | By provider and model: `vaani_llm_ttft_ms`, `vaani_stt_endpoint_ms`, `vaani_tts_synthesis_ms` (the TTS alone); `vaani_tts_ttfa_ms{source}` (reply's first audio, TTS or recording), `vaani_llm_retries_total`, `vaani_llm_fallback_total` |
| Recordings? | `vaani_recording_load_ms{cache}` (a `download` is MinIO + ffmpeg, and delays the call's start), `vaani_recording_missing_total` (the LLM named a recording that doesn't exist: fix the prompt) |
| Leaked channels? | `vaani_orphan_channels_hung_up_total` (the sweep, every `ORPHAN_SWEEP_SECONDS`), log events `channel.orphan`, `call.media_orphan` |
| Is the audio tracked by the kernel's conntrack? | On the first AudioSocket call after each start, one log line: `media.conntrack_tracked` (warning: add the rule in "Connection tracking for audio") or `media.conntrack_untracked` (fine). Direct SIP's UDP audio can't be checked this way |
| Campaigns | `vaani_campaign_*`, `vaani_redis_errors_total`; log events `campaign.paused`, `campaign.redis_slow`, `campaign.recovered` |

Every call line carries `call_id` and `event`; with OTLP on, the call's `trace_id` is on its lines. `call.summary` is the
story of one call.

## Situations

- **Callers get busy/503 during a burst:** check `vaani_calls_rejected_total` by reason. `cpu` means the machine (Asterisk included)
  is over the limit: add capacity, do not raise the limit. `answer_wait` means the workflow load, the STT handshake or the
  setup turns take over 10 s: check `vaani_db_pool_waiting`, Sarvam STT latency and Asterisk's ARI response time before raising
  `ANSWER_WAIT_SECONDS`.
- **`/healthz` 503 / reconnect loop:** Asterisk's ARI is down or the credentials or `ARI_APP` are wrong. The engine retries with
  backoff up to 30 s and, on reconnect, hangs up the calls it had.
- **`vaani_media_ports_in_use` stays up with no calls:** a leak; `call.teardown` lines show whether teardown ran. Restart is the
  fix; report the lines.
- **`vaani_post_call_waiting` keeps growing:** MinIO or Postgres is slower than calls end. Recordings queue in memory
  (`vaani_recording_bytes`); raise `POST_CALL_WORKERS` only if the dependency can take it, and avoid a restart until it drains.
- **Dograh pool waiting/timeouts:** a connection is held across a slow call, or the pool (`DOGRAH_DB_MAX_CONNS`, 40) is too small
  for the burst; `DOGRAH_DB_WAIT_MS` bounds the wait.
- **A campaign is paused:** the circuit breaker tripped (failure rate), Redis was unreachable, or the org limit was hit:
  `campaign.paused` states which. Restart recovery requeues contacts that were never dialed and marks dialed ones processed
  (`campaign.recovered`).
- **The agent stops too easily (interruptions feel too sensitive):** read `agent.barge_in.detected` against
  `agent.barge_in.confirmed` and the `paused_ms` field (a long `paused_ms` is dead air). Raise `BARGE_IN_MIN_SPEECH_MS`
  (200 default; 500 asks for half a second of caller speech), `BARGE_IN_GUARD_MS` (300; how long after the agent starts
  talking it cannot be paused) and `VAD_THRESHOLD` (0.5; Earshot speech probability, 0.65 is stricter). The pause, resume and confirmed lines carry `speech_db` (the loudest
  speech hop that paused it) and `background_db` (the line's background), both dBFS: compare them on false vs confirmed
  pauses before setting `VAD_MIN_SNR_DB` (a gap over the background) or `VAD_MIN_DBFS` (a floor); `VAD_MODEL=earshot12`
  selects the older VAD. Try either first in `tools/vadlab`. In Dograh, turn
  `allow_interrupt` off on a node the caller must hear whole (greeting, goodbye). An acknowledgement ("जी", "ok") over a
  paused reply plays it on, and with no transcript it resumes after 1.2 s of caller silence.
- **`llm.fallback` / `llm.error` rising, `llm.request` warnings with status 429:** the LLM provider is rate-limiting. The
  engine retries and then speaks a canned line. Check the key and limit in Bifrost and at Sarvam; it is not an engine fault.
- **`campaign.redis_slow` logs:** a Redis step took over its threshold (the `ms` and `op` fields say how long and which
  step). On Nov 15 they came from the engine being at another site (18.5 ms through firewalls); with the engine on the
  data server's network there were none (`ASTERISK.md` section 8). If they return, check where the engine runs first,
  then capture Redis latency and the shared box's load (`ASTERISK.md` section 6).
- **Callers say the agent does not hear them:** in `call.summary`, compare `packets_in` with `packets_out` (both count the
  same connection; the agent sends every 20 ms). `packets_in` far below `packets_out` means caller audio did not reach the
  engine. With `inbound_dropped` at 0 the loss is before the engine: check that call's channel in `sip show channelstats`
  on Asterisk (`ASTERISK.md` section 6). Nov 17: 8.4% of calls under half (`docs/reports/CAMPAIGN_26_REPORT.md`).
  `call.summary` also says *how* the caller audio arrived: `caller_audio` is `none` (no frame ever: a silent caller, or audio
  that never came), `late_start` (the first frame after 2 s; see `first_caller_frame_ms`), `gaps` (a wait of 1 s or more inside
  the call; `max_caller_gap_ms`), `stopped` (nothing for the last 5 s; `caller_audio_end_gap_ms`) or `ok`. Count the calls by
  `caller_audio` to separate silent callers from broken audio before looking at Asterisk; for `none` calls, group by
  destination number prefix and trunk gateway.
- **Dead air and one-way audio** (Dograh dispositions `no_caller_audio` and `caller_cannot_hear`; campaigns retry both under
  their no-answer setting):
  - **The caller's audio never reaches us:** after the agent's first reply, `NO_CALLER_AUDIO_SECONDS` (10) without one audible
    frame from the caller (above -80 dBFS: a live line's background noise counts, digital silence and missing RTP don't) ends
    the call (`caller.no_audio`) with no "are you there?" turns. A caller heard even once gets the normal idle prompts.
  - **The caller can't hear us:** once the agent has been audible for 2 s, "hello" three times in a row, or a complaint
    ("आवाज़ नहीं आ रही", "sunai nahi de raha", "can't hear you"), ends the call at once (`caller.cannot_hear`, with `why` and
    the text). The words are in `crates/agent/src/hearing.rs`.
  - **Our own audio went missing:** `agent.audio_missing` (an error, counted in `errors`) is a reply that ran to its end with
    text sent to the TTS but not one audible frame sent out: our bug, not the line's. `turn.agent` lines carry `audible_ms`.
  - **SIP: a quiet peer.** No RTP for `MEDIA_DEAD_TIMEOUT_SECONDS` sends an in-dialog OPTIONS; the call ends only when the peer
    stops answering for it (`sip.peer_gone`, `answer` none/408/481). `sip.keepalive` (debug) is a quiet peer that answered.
- **Long silences after a pause:** a `false interruption; resuming the reply` line with `paused_ms` near 10000 is a pause on
  line noise that ran to the 10 s cap (`docs/architecture/TECH_DEBT.md` #23).
- **Asterisk looks busy:** read per-thread CPU, not the `htop` process row (which sums all threads); the monitor script
  and what to read in it are in `ASTERISK.md` section 6.

## Running Vaani over SIP

`TELEPHONY=sip` sends the engine's outbound (campaign and `OUTBOUND_TEST_CALL`) calls straight to the SIP peers, and
answers the peers' INVITEs (below): no ARI WebSocket, no Asterisk in the call. Transfers stay on an ARI engine.

- **Settings:** `SIP_BIND` (UDP, `0.0.0.0:5060`), `SIP_PUBLIC_IP` (our address in Via, Contact and SDP: 192.168.26.88),
  `RTP_PORT_MIN`/`RTP_PORT_MAX` (one even port per call), `SIP_PEERS`, `SIP_PEER_INVITE_RATE` (README table).
- **RTP ports stay below 32768** (default 20000–32766, ~6,380 calls): Linux hands ports from 32768 up
  (`net.ipv4.ip_local_port_range`) to outgoing connections and DNS lookups, and an audio port taken there fails its call.
  Vaani refuses to start on an overlap and names both ranges. Need more ports: move Linux's range up (e.g.
  `sysctl net.ipv4.ip_local_port_range="40000 60999"`, and in `/etc/sysctl.d/`), then raise `RTP_PORT_MAX` below it.
- **The peers file** (`SIP_PEERS`), one entry per peer, named as the dialer names it (`sip_trunks.asterisk_peer`, the
  org's `outbound_trunk`); `host` must be an IP:
  ```json
  {
    "server225":       { "host": "192.168.26.225", "port": 50660 },
    "voice_agent_230": { "host": "192.168.26.230", "port": 5080, "from_user": "voice_agent",
                         "from_host": "192.168.26.230:5080", "contact_user": "voice_agent" }
  }
  ```
- **Changing the peers file without a restart:** edit it, then `kill -HUP <vaani pid>` (systemd: `systemctl kill -s HUP
  vaani`). New dials and the peers' INVITEs use the new list at once; calls already up keep going, even to a removed peer.
  Logs `sip.peers_reloaded` (`peers`, `ips`); a bad file logs `sip.peers_reload_failed` and the old list stays. Only the
  file reloads: `SIP_PEER_INVITE_RATE` and the other settings still need a restart.
  A peer the dialer names but the file lacks fails the dial (`sip.peer_unknown`) and the contact is requeued.
- **The allow-list:** the peers trust by source IP and never see a REGISTER from us (the engine never sends one); each peer
  must allow .88 for SIP (its SIP port) and RTP (`RTP_PORT_MIN..MAX`, UDP).
- **Homer:** run a HEP agent on .88 (`heplify -i any -hs <homer>:9060 -m SIP`), so the engine's SIP shows in Homer 11
  beside Asterisk's.
- **Health:** in SIP mode `/healthz` is 200 while the process is up (there is no ARI connection to watch); read
  `vaani_sip_responses_total{peer,code}` (a peer answering only `timeout` is unreachable or not allowing us),
  `vaani_sip_invites_total{peer}`, `vaani_sip_rate_wait_seconds`, `vaani_rtp_dropped_total{why}` (`pt`, `malformed`, and `source`:
  RTP from an address other than the one the call latched to, never played and never keeping the call alive). Each call
  ends with an `rtp.summary` line (packets_in, gaps, dropped_pt, malformed, dropped_source, and, with `RTP_MEASURE=1` (default
  0), how the RTP arrived, measured by `src/sip/arrival.rs`: `lost`, `reordered`, `duplicates`, `pauses` (the sender stopped in silence: not loss), `jitter_ms` /
  `jitter_max_ms` (RFC 3550), `late_20`/`late_40`/`late_80` (audio packets that many ms behind the call's fastest: what a jitter
  buffer that deep would have saved; there is none). Across calls: `vaani_rtp_lost_total`, `vaani_rtp_late_total{over_ms}`,
  `vaani_rtp_jitter_ms` (each call's final jitter). `times` says whose clock timed the packets: `kernel` (shard receive,
  `SO_TIMESTAMPNS`) or `reader` (a reader task's, which adds its own wake-up delay under load: don't size a buffer from
  those). Lateness starts again at each talkspurt; a clock step, or timestamps moved without a marker, reads late for
  4 s at most. A carrier whose calls show `late_20` or `lost` above a fraction of a percent of `packets_in` needs the jitter buffer
  (`docs/superpowers/specs`, measure first). `media.socket_failed` means its
  RTP socket returned nothing but errors (about 4 s, backing off) and the call's media was ended.
- **Logs:** `sip.invite` → `sip.early_media` → `sip.answered` → `sip.bye` (`who`: peer, agent, vaani), or `sip.cancel` /
  `sip.failed` (`sip_code`, `cause`, `status`). Dograh's run keeps `telephony.sip_code`/`q850_cause` for calls that did not connect.
- **Stop:** no new dials; ringing calls are CANCELled (each reported `failed`, retried as over ARI), answered calls are hung
  up (BYE) and their records written, within `SHUTDOWN_WAIT_SECONDS`.
- **Switch back:** `TELEPHONY=ari` (or unset) and restart; nothing else changes.

### Inbound calls: a peer sends the INVITE

On when `DOGRAH_WORKFLOW_ID` is set (startup logs `sip.inbound_on` with the peers); unset, every INVITE gets 403 as before
(`sip.inbound_off`). Every inbound call runs that workflow; the dialled number reaches it as `called_number`, the caller's
as `caller_number`, and the call is saved in Dograh as an inbound run.

- **Who may call:** only the `host` addresses in `SIP_PEERS`, by the packet's source address (a forged Via doesn't count);
  anything else gets 403 (`vaani_calls_rejected_total{reason="not_a_peer"}`). No registration either way.
- **Pointing a peer at the engine:** send the call to `SIP_PUBLIC_IP` on the `SIP_BIND` port over UDP, offering PCMU or
  PCMA (SDP in the INVITE). FreeSWITCH (.230), an external profile gateway without registration:
  ```xml
  <gateway name="vaani"><param name="proxy" value="192.168.26.88:5060"/><param name="register" value="false"/></gateway>
  <!-- dialplan: <action application="bridge" data="sofia/gateway/vaani/${destination_number}"/> -->
  ```
  Asterisk 16 (.225), `sip.conf` (then `Dial(SIP/vaani/${EXTEN})`):
  ```ini
  [vaani]
  type=peer
  host=192.168.26.88
  port=5060
  insecure=invite,port
  disallow=all
  allow=ulaw
  ```
  The peer must also allow RTP from .88 (`RTP_PORT_MIN..MAX`).
- **What the caller gets:** 100, then 180 (their side plays the ringback) while the workflow loads and the STT opens,
  then 200 once the agent is ready; the greeting follows their ACK at once (no ACK: `sip.no_ack`, no call).
- **Refusals** (`sip.refused` with `code` and `reason`; `vaani_calls_rejected_total{reason,direction="inbound"}`):

  | Code | `reason` | When |
  |---|---|---|
  | 403 | `not_a_peer` | the INVITE's source is not in `SIP_PEERS` (or inbound is off) |
  | 488 | `no_codec` | no SDP, or neither PCMU nor PCMA offered |
  | 503 | `cpu` | over `LOAD_SHED_CPU_PERCENT` |
  | 503 | `no_port` | every RTP port in use |
  | 503 | `answer_wait` | not ready within `ANSWER_WAIT_SECONDS` |
  | 503 | `setup_failed` | the workflow didn't load or the STT didn't open |
  | 503 | `shutdown` | the engine is stopping (new and ringing calls) |

  A 503 lets the peer try another server. A caller who hangs up while ringing (CANCEL) gets 487 and nothing is recorded.
- **Logs:** `sip.invite_in` (caller, called, `sip_call_id` to find it in Homer) → `sip.ringing` → `sip.answered` →
  `sip.bye` (`who`: peer, agent, vaani), or `sip.refused` / `sip.cancel` (`who=caller`) / `sip.no_ack`. The call's id is `vaani-sip-in-…`.

### Before the first SIP campaign: the real-calls checklist

Tick these on .88, in order; write what you measured in `docs/performance/BENCHMARK.md` ("Direct SIP calls").
- [ ] Both peers allow 192.168.26.88 for SIP and RTP; heplify on .88 shows our SIP in Homer. Dec 23: voice_agent_230
  does (a call connected, run 37915); server225 answers 603 Declined (Dec 22).
- [ ] 10–20 test calls to voice_agent_230 (`OUTBOUND_TEST_CALL`), then to server225: the INVITEs in Homer match
  `src/sip/fixtures/*.invite`; audio both ways; the peer's BYE ends the call at once; each Dograh run completes
  (recording, transcript, `telephony` for the ones that did not connect).
- [ ] The audio check: 20 Dec 11 recordings converted to µ-law and played into calls over the SIP path, and the same
  over Asterisk, with the real STT; transcripts side by side. Pass: the SIP path's no worse.
- [ ] Inbound: 5–10 calls from voice_agent_230, then from server225, to the engine (`DOGRAH_WORKFLOW_ID` set): ringback,
  then the greeting; audio both ways; either side's hangup ends the call; each shows in Dograh as inbound with its
  recording. One call cancelled while ringing leaves no run.
- [ ] One small campaign with `TELEPHONY=sip`: its statuses (busy / no-answer / rejected / failed), pause lengths and
  CPU next to an ARI campaign's.

## Connection tracking for audio (C3)

When the kernel's connection tracking (conntrack) is in use, it looks up every audio packet in its table: **2.4% of the
engine's CPU** in the Dec 26 profile (`docs/performance/BENCHMARK.md`). On .88 it is in use because Docker's rules need it.
A `NOTRACK` rule on the engine's media ports stops that for the audio only; Docker and everything else stay tracked. The
engine can't set this (it needs root and Docker owns the same firewall), so it is set once on the server, by an admin.

**When:** production has no live calls (`vaani_calls_active` 0), with one test call right after. **Undo** is instant
(step 6), with no restart.

1. **The ports, from the engine's `.env`** (the defaults apply when a line is missing):

   ```sh
   ENV=/path/to/engine/.env      # the engine's own .env
   get() { v=$(grep -E "^$1=" "$ENV" | tail -1 | cut -d= -f2- | tr -d "\"' "); echo "${v:-$2}"; }
   BASE=$(get MEDIA_PORT_BASE 20000); COUNT=$(get MEDIA_PORT_COUNT 256)
   AS="$BASE:$((BASE + COUNT - 1))"                                          # Asterisk audio (AudioSocket, TCP)
   RTP="$(get RTP_PORT_MIN 20000):$(get RTP_PORT_MAX 32766)"                 # direct SIP audio (UDP), if TELEPHONY=sip
   echo "AudioSocket TCP $AS   SIP RTP UDP $RTP"
   ```

2. **Read the firewall first** (as root): `iptables-save`, `nft list ruleset`, and `docker ps --format '{{.Ports}}'`.
   - No Docker published port may fall inside `$AS` or `$RTP`. If one does, stop: the rules would cover it.
   - Note whether `INPUT` drops by default and accepts only `--ctstate ESTABLISHED,RELATED`. Untracked packets have the
     state `UNTRACKED`, so they would be dropped and calls would go silent. Step 4 handles that.

3. **The rules** (the `raw` table, before conntrack sees the packet; both directions; the `OUTPUT --dport` rule matters
   when Asterisk runs on the same machine):

   ```sh
   iptables -t raw -I PREROUTING -p tcp --dport "$AS" -j CT --notrack
   iptables -t raw -I OUTPUT     -p tcp --sport "$AS" -j CT --notrack
   iptables -t raw -I OUTPUT     -p tcp --dport "$AS" -j CT --notrack
   # Only where the engine runs TELEPHONY=sip:
   iptables -t raw -I PREROUTING -p udp --dport "$RTP" -j CT --notrack
   iptables -t raw -I OUTPUT     -p udp --sport "$RTP" -j CT --notrack
   ```

4. **Only if step 2 found the "established only" pattern**, accept the media ports explicitly:
   `iptables -I INPUT -p tcp --dport "$AS" -j ACCEPT` (and `-p udp --dport "$RTP"` for SIP). These are the ports the
   engine already serves; no new exposure.

5. **Check it:**
   - Restart the engine and make one test call. Its first call logs `media.conntrack_untracked` (before the rule:
     `media.conntrack_tracked`), and the caller hears the agent and is heard.
   - With calls up, `cat /proc/sys/net/netfilter/nf_conntrack_count` is lower by about one per call than before the rule.

6. **Undo:** the same commands with `-D` in place of `-I` (steps 3 and 4).

7. **Keep it across reboots** without saving Docker's own rules (Docker recreates them at start; restoring a saved copy
   can conflict): a small unit, `/etc/systemd/system/vaani-notrack.service`, with the port ranges written in:

   ```ini
   [Unit]
   Description=No conntrack for Vaani's audio ports
   After=network-pre.target docker.service
   Before=vaani.service

   [Service]
   Type=oneshot
   RemainAfterExit=yes
   # One line per rule of step 3 (and 4), each written as "check, else insert": e.g.
   ExecStart=/bin/sh -c 'iptables -t raw -C PREROUTING -p tcp --dport 20000:20255 -j CT --notrack || iptables -t raw -I PREROUTING -p tcp --dport 20000:20255 -j CT --notrack'

   [Install]
   WantedBy=multi-user.target
   ```

   Then `systemctl daemon-reload && systemctl enable --now vaani-notrack`. After a reinstall, the engine's
   `media.conntrack_tracked` warning on the first call says the rule is gone.

## Narrowband legs (`NARROWBAND`)
`NARROWBAND=asterisk,tts` carries 8 kHz instead of 16 kHz on two network legs (the callers are 8 kHz G.711 anyway; design
`docs/superpowers/specs/2026-12-29-narrowband-design.md`). Default empty: off.
- `asterisk`: the externalMedia request asks `format: "slin"`; each AudioSocket frame is 3 + 320 bytes (kind 0x10) instead
  of 3 + 640, resampled to and from 16 kHz at the edge. ARI only (direct SIP is already G.711 on the wire).
- `tts`: Sarvam TTS is asked for `speech_sample_rate=8000`, `output_audio_codec=mulaw` (a quarter of the bytes) and
  upsampled to 16 kHz before the agent.
- The engine inside (VAD, talker gate, recorder, clips) is unchanged. `stt` is Stage 2 and refused at start.

Checking a running engine: the `media.mode` line at start says `narrowband="asterisk,tts"`; on the box,
`tcpdump -i any -c 5 -nn tcp port <a media port>` shows 323-byte AudioSocket payloads (643 when off);
`vaani_audiosocket_bytes_in_total` grows half as fast per call. Turning it off: unset it and restart.
Before it goes on in production: Stage 0's facts on .88 (what Asterisk sends for `slin`, and that Sarvam accepts 8 kHz
μ-law for the bulbul models in use), Gate B (load) and Gate C (20 real calls listened to), per the design.
Gate C so far: `tts`, 3 real calls over direct SIP on Dec 30, the owner heard no difference (`BENCHMARK.md`, "Direct SIP
calls: 480, DTMF, narrowband TTS"); `asterisk` not yet on a real call.

## Key presses (`ARI_DTMF`, `SIP_DTMF`)
Default 0. With `ARI_DTMF=1` the Asterisk bridges are `mixing,dtmf_events`; with `SIP_DTMF=1` a direct-SIP call accepts
RFC 4733 telephone-event. Either way each key the caller presses is logged as `dtmf.key` (`digit`, `source`); the agent
doesn't act on keys yet. `SIP_DTMF` verified on real calls (Dec 30: 7 of 7 keys via voice_agent_230); `ARI_DTMF` not yet.

## Talker gate (`BARGE_IN_TALKER_GATE`)
`off` (default), `shadow` or `on`. It learns the caller's own speech level from their answers and judges speech over the
agent against it: below the caller's level minus `BARGE_IN_TALKER_DB` (12), clamped to `BARGE_IN_TALKER_FLOOR_DBFS` (−38)
… `BARGE_IN_TALKER_CEILING_DBFS` (−22), is background. `shadow` only logs `talker_gate` (`pass`, `block`,
`no_ref`) on `agent.barge_in.detected` and `stt.transcript`. Real calls, shadow, Dec 26–30: it never blocked the
caller's voice (21 lines) and would have stopped 6 of 9 background lines (`tools/vadlab/RESULTS.md`, "Talker gate, real
calls"). Not ready for `on`: it can't judge speech before the caller's first answer, and it can learn a background line
as the caller's level.

## Known limits (see `docs/architecture/TECH_DEBT.md`, `docs/architecture/SYSTEM_DESIGN.md`)

- No drain mode; a stop drops live calls.
- Not safe to run several engines against the same campaigns yet: the startup recovery and the capacity counter assume one
  engine.
- Post-call records not written within the shutdown wait are lost.
- An LLM that calls a recorded clip's id as a tool instead of writing it in its reply (`sarvam-105b-conversations`,
  Dec 30: `tool.unknown tool=pio0efzp` / `play_recording`) plays no clips; the line is spoken by TTS instead.
- A confirmed interruption keeps the agent silent until the STT's final transcript of the caller's sentence: about 3 s
  on real calls, 7.3 s once on a long sentence (Dec 30).
