# Switching production (.88) to direct SIP

Plan for moving the production engine from `TELEPHONY=ari` (Asterisk 26.249 places and carries the calls) to
`TELEPHONY=sip` (the engine sends INVITEs straight to the SIP peers). Root steps are run by the server's admin.
The settings, logs and metrics of SIP mode are in `RUNBOOK.md`, "Running Vaani over SIP".

## What production looks like today (Dec 30, read-only checks)

- **One org uses Vaani:** org 7 (`MEDIA_ENGINE=vaani`). Its `TELEPHONY_CONFIGURATION` has **no `outbound_trunk`**, and
  its 4 `from_numbers` belong to no `sip_trunks` row.
- **The caller IDs its campaigns used (last 60 days):**

  | Caller IDs | Peer in `sip_trunks` | Campaigns | In SIP mode |
  |---|---|---:|---|
  | 2, on G2M-IND-V7 | `voice_agent_230` | 8 | works (test calls Dec 23 run 37915, Dec 30 runs 37930/37931) |
  | 5, in no `sip_trunks` row | none | 30 | **every dial fails** (`sip.peer_unknown`, contact requeued) |
  | none set (org `from_numbers`) | none | 6 | **every dial fails** the same way |

- **Other peers in `sip_trunks`:** `server225` answered our INVITE with 603 Declined (Dec 22: it doesn't allow .88 yet);
  `voice_agent_241` and `voice_agent` were never tried, and their addresses aren't in any peers file.
- **What SIP mode turns off:** the ARI connection. A call Asterisk 26.249 sends to the `vaani` Stasis app finds no engine,
  and there is no transfer. Org 7 has 0 transfer tools and 0 inbound runs in 30 days, so neither is in use today.
- **The Dec 30 attempt:** `.env` got `TELEPHONY=sip` alone; the engine refused to start (`TELEPHONY=sip needs
  SIP_PUBLIC_IP`) and production was down 15:58:37–16:02:48 IST until the line was commented out.

## Test calls over direct SIP (Dec 30, test engine on .88, production untouched)

A second engine on .88 (`~/amdcall.sh`: `TELEPHONY=sip`, peers file `voice_agent_230` only, campaigns off, neon
`f10f40d`, AMD shadow) dialled the owner's phones through `voice_agent_230`, workflow 27 (org 7).

| Run | Phone | What happened | Result |
|---|---|---|---|
| 37932 | iPhone, answered | 183 at +1.9 s, answered at +12.2 s; 2 caller turns, 1 barge-in; the caller's BYE ended it (21 s) | audio both ways, 1,040 packets, 0 gaps; AMD `human` (`human_first`, 5.4 s); caller wait 1,139 / 1,539 ms (TTS cold); recording in MinIO |
| 37933 | iPhone, not answered | the network forwarded it to voicemail, which answered at +13.3 s | AMD `voicemail` (phrase, 8.6 s, `acted=false`); the LLM went to End Call, so Dograh says **`user_qualified`** (workflow 27's End Call disposition) |
| 37934 | switched off | 183 at +0.5 s, then the network's 480 at +25.6 s | `UNAVAILABLE`, tags `not_connected`, `telephony_unavailable`, `sip_code` 480, cause 19 (run 37931, the same phone on the earlier build: `NO_ANSWER`) |
| 37935 | iPhone, declined | 183 at +2.0 s, then the network's 480 at +17.7 s | `UNAVAILABLE`, the same as switched off |

Six more calls the same evening (runs 37936–37941: talker gate, `SIP_DTMF`, `NARROWBAND=tts`) all connected through
`voice_agent_230` with audio both ways and 0 lost packets (`docs/performance/BENCHMARK.md`, "Direct SIP calls: 480, DTMF,
narrowband TTS"). One attempt on workflow 56, which has no caller ID of its own, failed before dialing: the org's default
number routes to `server225` (Gate 0, item 1).

**`UNAVAILABLE` covers switched off, out of coverage and declined:** the network sends the same 480 (cause 19) for each,
and neither the code nor the timing (17.7 s declined, 15 and 25.6 s switched off) nor a 180 Ringing (none of these calls
had one) tells them apart. A call left ringing went to the voicemail instead (37933). None of the calls gave BUSY (486).
Every run logged `run.usage_cycle_missing` (org 7 has no current Dograh usage cycle; a billing setting, not SIP).

## Gate 0: decide before the switch

1. **Caller IDs.** Campaigns may use only caller IDs whose `sip_trunks` row names a peer in the peers file. Either run
   campaigns from the `voice_agent_230` numbers only, or give the 5 unmapped numbers (and the org's `from_numbers`) their
   `sip_trunks` rows. First find out how those numbers dial over Asterisk today: the route lives in 26.249's dialplan,
   and the same route has to exist as a peer.
2. **Inbound.** Confirm that no number routed to 26.249's `vaani` Stasis app is in use.
3. **Peers.** Start with `voice_agent_230` only. Add a peer to the file only after it passes 5 test calls
   (`~/amdcall.sh` on .88, a test engine, production untouched).

## Steps

**1. The peers file (root, no restart):**
```bash
install -m 644 /home/claude/peers230.json /root/vaani_rust/sip-peers.json
cat /root/vaani_rust/sip-peers.json   # {"voice_agent_230": {"host": "192.168.26.230", "port": 5080, ...}}
```

**2. Switch, at a quiet moment (root):**
```bash
cd /root/vaani_rust
curl -s localhost:9092/metrics | grep '^vaani_calls_active'          # must be 0
cp .env .env.pre-sip
sed -i 's/^#TELEPHONY=sip/TELEPHONY=sip/' .env
grep -q '^SIP_PUBLIC_IP=' .env || echo 'SIP_PUBLIC_IP=192.168.26.88' >> .env
grep -q '^SIP_PEERS=' .env     || echo 'SIP_PEERS=/root/vaani_rust/sip-peers.json' >> .env
grep -E '^(TELEPHONY|SIP_PUBLIC_IP|SIP_PEERS)=' .env                  # all three, once each
systemctl restart vaani; sleep 5
systemctl is-active vaani                                             # "active", not "activating"
journalctl -u vaani -n 15 --no-pager -o cat | grep -iE 'error|ready|sip\.'
ss -lun | grep ':5060 '                                               # the engine listens for SIP
curl -s -o /dev/null -w '%{http_code}\n' localhost:9092/healthz       # 200
```
Read `is-active` after the `sleep`: right after a restart it says active even when the engine exits a moment later.
On any `Error:` line, roll back (below) at once.

**3. First calls:** one small campaign of 5–10 contacts from a `voice_agent_230` caller ID. Watch, in SigNoz:
- `sip.invite` → `sip.answered` → `sip.bye`. There should be no `sip.peer_unknown`, and no peer answering only 403/603/timeout
  (`vaani_sip_responses_total{peer,code}`).
- Audio both ways in the Dograh recordings, and `rtp.summary` with `gaps` near 0.
- Dispositions: BUSY / NO_ANSWER / **UNAVAILABLE** (480 from the network) / REJECTED / FAILED, each with `telephony.sip_code`.
- `call.summary` latency against the ARI baseline (reply p50 823 ms, caller wait p50 1,240 ms, thin: 9 calls).
- AMD still in shadow: `amd.verdict acted=false` only.

**4. After:** tick the "real-calls checklist" in `RUNBOOK.md` and record the campaign in `docs/performance/BENCHMARK.md`
("Direct SIP calls").

## Roll back (about 10 seconds)

When: the engine doesn't start, any `sip.peer_unknown`, a peer refusing every call, one-way audio, latency worse by
more than ~50 ms, or any panic.
```bash
cd /root/vaani_rust
sed -i 's/^TELEPHONY=sip/#TELEPHONY=sip/' .env
systemctl restart vaani; sleep 5; systemctl is-active vaani
journalctl -u vaani -n 5 --no-pager -o cat | grep 'vaani ready'      # ready, with ari=http://192.168.26.249:8088/ari
```
`SIP_PUBLIC_IP` and `SIP_PEERS` can stay in `.env`: ARI mode ignores them.
