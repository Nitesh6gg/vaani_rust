# Outbound campaigns

Vaani dials Dograh's campaigns itself (Asterisk ARI + AudioSocket only). Dograh stays the
control panel: campaigns are created, started, paused and resumed in its UI, and their contacts,
progress and reports stay in its database. This is the Rust port of the Go server's dialer; the
behaviour, keys and Dograh tables are the same, so the two engines can share an organization's limits.

## Who dials

An organization's **media engine** decides. A superadmin sets it per organization in Dograh
(Admin > Organizations > Engine, stored as the `MEDIA_ENGINE` organization configuration:
`pipecat`, the default, or `vaani`).

- `pipecat`: Dograh's own dispatcher dials, as always.
- `vaani`: Dograh's orchestrator skips the organization's campaigns; Vaani dials them. Dograh's
  sheet sync still runs, so rows land in `queued_runs` as usual.

## Turning it on

| Setting | Default | Meaning |
|---|---|---|
| `CAMPAIGNS_ENABLED` | 0 | Start the dialer. Needs `REDIS_URL` and `DOGRAH_DB_URL`. |
| `REDIS_URL` | | **Dograh's** Redis. The organizations' rate and concurrency counters live there, so limits hold across both engines. |
| `OUTBOUND_MAX_CALLS` | 20 | Campaign calls this Vaani may have up at once (own key `vaani_capacity:calls`). 0 = org limits only. |
| `OUTBOUND_DEFAULT_ORG_CONCURRENCY` | 2 | Limit of an organization with none set (Dograh's default). |
| `CAMPAIGN_POLL_SECONDS` | 5 | How often Dograh's database is scanned. A call ending wakes the scan at once. |
| `CAMPAIGN_DIAL_WORKERS` | 10 | Contacts of one campaign dialed at the same time (see "How fast it dials"). 1 = one at a time. |
| `REDIS_POOL_SIZE` | 4 | Redis connections of the dialer (1-64); commands are spread over them so one stalled reply doesn't hold up every dial worker. |
| `OUTBOUND_MAX_SETUP` | 30 | The dialer places no call while this many answered calls are still being set up (staged, not yet bridged). 0 = no cap. |
| `OUTBOUND_RING_TIMEOUT_SECONDS` | 30 | Ring time before a call counts as unanswered (5-300). |
| `OUTBOUND_TEST_CALL` | | `"<number>,<org id>,<workflow id>"`: dial once at startup, outside any campaign. |

The organization's Dograh telephony configuration must be provider `ari`; its `outbound_trunk`,
`sip_technology`, `strip_number_prefix`, `from_numbers` and `number_workflow_map` give the dial
string and caller ID (Vaani uses its own ARI connection from `.env`, never the config's ARI password):
`<tech>/<number minus prefix>@<trunk>`, caller ID = the number mapped to the workflow, else the first of `from_numbers`.

### Several caller IDs (DIDs) for one campaign

A campaign can select some of the organization's `from_numbers` in Dograh's campaign form. They are stored in the
campaign's `orchestrator_metadata`: `caller_ids` (the numbers) and `caller_id_strategy`. The selection **wins over**
the number mapped to the workflow; without one, nothing changes.

| Strategy | The call goes out on |
|---|---|
| `round_robin` (default) | the next selected number in turn (Redis counter `caller_id_rr:<campaign>`, advanced by Dograh's backend too) |
| `random` | a random selected number |
| `sticky` | always the same number for the same contact (FNV-1a hash of the dialed number, the same function as Dograh's backend) |

A retry of a call that was not answered (busy, no answer, voicemail) goes out on a number **not tried yet** for that
contact: the numbers its attempts used are kept in the queued run's variables (`tried_caller_ids`, oldest first).
When every selected number was tried, the one tried longest ago is used again. If none of the selected numbers is in
`from_numbers` any more (someone removed it), the campaign is **paused** (`campaign.paused`, reason "none of the
campaign's selected caller IDs…") instead of dialing from a number nobody chose. A changed selection applies within
`CAMPAIGN_POLL_SECONDS`. The `campaign.dialed` log line carries `caller_id`; Homer shows it as the call's From number.
The Stasis app must be the one Vaani is connected as (`ARI_APP`): a dialed channel enters it on answer.

## How fast it dials

`DIAL_RATE_LIMIT_PER_SECOND` is a **maximum**, not a target. Dialing one contact is ~10 sequential round
trips (Postgres, Redis, Asterisk), so one dial worker tops out near 5 calls a second whatever the limit.
Each campaign therefore has up to `CAMPAIGN_DIAL_WORKERS` workers (default 10): a scan starts one, and
every worker that dials a contact starts the next, so a campaign with no room (concurrency full) costs one
attempt per scan, not ten. At most twice that many run in all campaigns. What they share is atomic:
`FOR UPDATE SKIP LOCKED` hands each contact to one worker, and the rate and slot counters are Redis scripts.

Round trips per dial are cut as well: the campaign's state, the organization's limits, wallet and
telephony settings come in **one** query (`Store::dial_check`, read fresh every dial so a Pause takes
effect at the next contact) together with the breaker check; the provider is checked *before* a contact
is claimed; a contact's final state and the campaign's counter are one statement; and every Dograh query
runs as a cached prepared statement (`dograh::store::Cached`: tokio-postgres otherwise prepares then runs
every `query(&str)`, two round trips).

The dialer also **follows the setup backlog**: it places no call while `OUTBOUND_MAX_SETUP` answered calls
are staged and not yet bridged, and none while the CPU guard says the machine is overloaded.

The real limits are, in order: the organization's concurrency limit, `OUTBOUND_MAX_CALLS`, the dial rate,
and **your SIP trunk's calls-per-second limit** (ask the provider). On the Go server a dial rate of 100
produced bursts of hangup cause 34 ("no circuit/channel available") from the trunk, and the breaker
paused the campaign. **Ramp up**: set the organization's dial rate to 10, then 15, then 20, and stop one
step below where cause 34 appears.

## One call

1. The dialer finds a `running` campaign of a `vaani` organization (each scan starts one dial worker, which starts more as it dials).
2. Checks, in order: campaign still running, inside its schedule window
   (`orchestrator_metadata.schedule_config`; none = always), circuit breaker closed, wallet not empty, telephony provider `ari`.
3. Takes a rate token and a concurrency slot (Redis), **then** claims one contact (`queued_runs`,
   scheduled retries first, `FOR UPDATE SKIP LOCKED`). A contact is never held while waiting for a slot.
   Concurrency and dial rate are both Dograh's superadmin → Organizations → **Concurrency** dialog
   (org keys `CONCURRENT_CALL_LIMIT` and `DIAL_RATE_LIMIT_PER_SECOND`); the dial rate overrides the
   campaign's own `rate_limit_per_second`; the campaign's `max_concurrency` can only lower the limit.
   Both are read on every dial, so a change applies to a running campaign without pause/resume.
4. Creates the Dograh run (`WR-CAMPAIGN-<campaign>-<row>`, outbound, `initialized`) so even an
   unanswered call is recorded, then dials: `POST /channels` into the Stasis app with args
   `outbound,<run id>`. A dialed channel enters Stasis only when answered.
5. **Answered**: the usual call path (media socket bound before Asterisk is told its address,
   externalMedia, bridge) with direction `outbound`, the campaign's workflow and the contact's
   variables. The run goes `running`, and the agent completes it as for inbound.
6. **Not answered**: the hangup cause maps to a status as Dograh does: 17 busy, 19 no-answer,
   21 rejected, anything else failed. The run is completed as not connected (tags `not_connected`,
   `telephony_<status>`, disposition BUSY / NO_ANSWER / ..., through the organization's mapping).
   A direct SIP dial (`TELEPHONY=sip`) that gets a 480 from the network (phone switched off, out of coverage, or the
   callee declined: the network sends 480 for each) is
   `unavailable` (disposition UNAVAILABLE, tag `telephony_unavailable`); over ARI a 480 is cause 19, no-answer.
   If Asterisk never reports, a watchdog (ring timeout + 5s) hangs the channel up and calls it no-answer.
7. Busy, no-answer and unavailable (as no-answer) are retried (new row `<source>_retry_<n>`, due after `retry_delay_seconds`)
   up to `max_retries`; when they are used up `failed_rows` goes up. Only failed and rejected
   count against the circuit breaker.
8. **Connected, but no conversation**: dead air (`no_caller_audio`, `caller_cannot_hear`) and a carrier's
   announcement (`carrier_announcement`, from `AMD`) are retried as no-answer; a voicemail (`voicemail_detected`,
   from `AMD` or the LLM's own `end_call` with a voicemail reason) under `retry_on_voicemail`. `campaign.finished`
   logs it as `end_status`.

## Trunk routing by caller ID

Each FreeSWITCH group accepts only the CLIs in its own ranges (any other gets 404, Q.850 cause 3), and
an organization has one `outbound_trunk`. So the dialer picks the trunk by the call's caller ID, from the
company's `sip_trunks` table in Dograh's Postgres:

- The row whose `callerid_start`..`callerid_end` holds the caller ID (its last 10 digits, so `0`, `+91`
  and quotes don't matter) sends the call through its `asterisk_peer`: `SIP/<number>@<asterisk_peer>`.
  Where ranges overlap, the narrowest wins.
- A disabled row (`is_disabled`) still owns its range: a CLI in it is **not** dialed (it would only be
  refused downstream). A campaign with selected caller IDs sets that number aside (`trunk.blocked`, rate
  limited) and dials from another; when none is left it pauses (`campaign.paused`, reason "disabled
  sip_trunks row"). Rows without an `asterisk_peer` or a valid range are ignored.
- A caller ID no row owns goes out on the organization's `outbound_trunk`, as before, with a
  `trunk.no_route` warning (once per number per 10 minutes). With no `sip_trunks` table, or an empty one,
  nothing changes.
- The table is read at most once a minute; a failed read keeps the last copy (`trunk.load_failed`). Before
  the first successful read nothing is dialed (the contact stays queued; a read is retried every 5 s), so
  a database hiccup at startup cannot send calls out on the wrong trunk. An edit applies within a minute.
- A routed call is written the way its trunk takes it:
  - the callee as `dial_prefix` + its last 10 digits (`0` for the FreeSWITCH trunks:
    `SIP/08448805135@voice_agent_230`), however the contact was entered. A row with no `dial_prefix`
    dials the number as the organization's settings make it;
  - the caller ID with its 10 digits as the display name (`"7313744524" <+917313744524>`). The peers'
    `fromuser=voice_agent` overwrites the From user, so without the name FreeSWITCH never sees the CLI and
    answers 404. A caller ID already written with a name (quotes or `<`) is sent as it is.
  Dograh's run keeps the numbers as configured. Calls on the organization's own trunk are unchanged.
- `campaign.dialed` names the `trunk` used (`org` for the organization's own).
- Campaign calls and `OUTBOUND_TEST_CALL` both route this way. Dograh's own dialer (the Python ARI
  provider) does not.

Only the routing is read: the table's `cps` and `max_chanal` are not enforced; the organization's
concurrency and dial rate are. Keep those at or under the trunk's.

## Pausing, resuming, finishing

- **Pause / Resume** in Dograh's UI: checked before every call. Resume resets the breaker (Dograh does it, on the same Redis keys).
- **Vaani pauses a campaign** when the breaker trips (default: half of at least 5 calls failed within
  2 minutes), the wallet is empty, or the organization's telephony provider is not `ari`
  (the contact it had claimed goes back to the queue). Look for `campaign.paused` and its reason.
- **A dial Asterisk refuses** (ARI error, the engine out of sockets) is our side, not the contact's: that attempt's
  Dograh run is completed as failed (`campaign.dial_failed`), the contact goes back to the queue for the next scan, and
  the breaker counts it, so a dialer that keeps failing pauses the campaign instead of burning the list. (Before, the
  contact was failed for good: 1,021 on Dec 2.)
- **Completion**: when nothing is queued (a retry due later counts), none is being handled and no
  call is in flight. (Dograh completes as soon as nothing is queued, with calls still ringing.)

## After a restart

Once at startup (assuming no other Vaani dials the same campaigns): contacts left `processing` with
no Dograh run go back to the queue; ones with a run stay processed and are never redialed; runs of
calls the restart cut off are completed (`interrupted`). Every minute, runs that never reached the
agent are completed as not connected. Slots of crashed calls expire from Redis after 20 minutes
(Dograh's rule), so a campaign may dial a little under its limit meanwhile.

## Limits to know

- One Vaani instance per set of campaigns.
- Answering-machine detection (`AMD`, README) reads transcripts only: no beep detection, and a voicemail whose greeting
  says nothing recognisable is answered like a person (with `AMD_LLM=on`, the classifier may still catch it).
- Vaani does not debit Dograh's wallet; the wallet check only stops a campaign whose wallet is already empty.
- A call longer than 20 minutes stops counting toward its organization's limit (Dograh's stale-slot
  rule); consider `MAX_CALL_DURATION_SECONDS`.
- Dograh's `campaign_completed` Redis event is not published.

## Metrics

`vaani_campaign_dials_total`, `vaani_campaign_outcomes_total{status}` (connected, busy, no-answer, unavailable,
rejected, failed), `vaani_campaign_retries_total`, `vaani_campaign_pauses_total{reason}` (breaker,
wallet, provider), `vaani_campaigns_completed_total`, `vaani_campaign_calls_in_flight`. Logs carry
`campaign_id`, `queued_run_id` and `run_id` with the events `campaign.dialed`, `campaign.finished`,
`campaign.not_connected`, `campaign.paused`, `campaign.completed`, `campaign.recovered`,
`campaign.swept`, `outbound.dialing`, `outbound.answered`, `outbound.unanswered`.

## Code

- `src/campaign/runner.rs` — the dialer; `limiter.rs` — Redis counters (Dograh's keys and Lua scripts); `testcall.rs` — `OUTBOUND_TEST_CALL`.
- `src/ari/outbound.rs` — `Manager::dial` and the outcomes.
- `src/dograh/campaign.rs`, `outbound.rs` — Dograh's tables: campaigns, contacts, runs, dial settings.
- `src/dograh/trunks.rs` — `sip_trunks`: the trunk that owns a caller ID (`Store::route`).
- Tests: `DOGRAH_TEST_DB_URL` (a Postgres the tests may create schemas in) and `REDIS_TEST_URL`
  (a Redis; the tests use random organization and campaign ids and flush nothing). They skip without them.
