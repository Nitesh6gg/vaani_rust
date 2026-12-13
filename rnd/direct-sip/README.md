# R&D: Direct SIP — rsipstack + RustRTC vs rvoip

Item #5 of the Dec 11 plan ("Path C"): could the engine answer SIP calls itself, without Asterisk,
and if so, on which Rust library? Two spikes do **the same per-call work**, so only the library differs:

```
caller (SIPp, G.711 A-law, 20 ms) ──RTP──▶ decode → 16 kHz [u8; 640] frame → bounded mpsc(50)
                                                                       │
caller ◀──RTP── encode ◀── 20 ms ticker (Skip) takes the newest frame ◀┘   ("echo agent")
```

| | Spike A `spike-rsip/` | Spike B `spike-rvoip/` |
|---|---|---|
| Libraries | rsipstack 0.8.13 (SIP) + rustrtc 0.6.17 (RTP/SDP) | rvoip-sip 0.5.6 (SIP + RTP + G.711 all in one) |
| Our code | 182 lines | 70 lines |

`common/media.rs` (G.711, frame conversion, the ticker, the CPU/RSS reporter) is shared by both.

## How to run

```
sudo apt install sip-tester            # SIPp 3.7
(cd spike-rsip && cargo build --release); (cd spike-rvoip && cargo build --release)
ulimit -n 20000
./run.sh ./spike-rsip/target/release/spike-rsip 500     # 500 concurrent calls, 20 calls/s
```

`run.sh` starts the spike on 127.0.0.1:5060, has SIPp place N long calls that stream real speech
(`sipp/speech.alaw`), waits for ramp-up + 15 s, then averages the spike's own `stats` lines over 30 s.

## Results (Dec 13; test box has 4 cores, 15 GB, and SIPp runs on the same box)

Steady state with all calls talking, averaged over 30 s. `core/call` = CPU cores used ÷ live calls.

| Calls | rsip core/call | rvoip core/call | rsip RSS | rvoip RSS | dropped frames | late 20 ms ticks (rsip / rvoip) |
|---:|---:|---:|---:|---:|---:|---:|
| 200 | 0.0018 | 0.0023 | 60 MB | 78 MB | 0 / 0 | 0 / 0 |
| 500 | 0.0017 | 0.0017 | 131 MB | 135 MB | 0 / 0 | 0 / 0 |
| 1,000 | 0.0013 | 0.0015 | 248 MB | 223 MB | 0 / 0 | 125 / 737 |
| 2,000 | 0.0014 | 0.0013 | 482 MB | 394 MB | 0 / 0 | 66k / 8.7k |

- At 2,000 calls the 4-core box is full (spike ~2.8 cores + SIPp), so the late ticks there are the box, not the library.
  Up to 1,000 calls both are clean.
- SIPp can't keep a real-time 20 ms stream above ~100 calls on 4 cores (it delivers ~75% of the audio), and it
  runs out of RTP ports at ~100 calls per instance (`run.sh` uses instances of ≤ 90). Both spikes get the same input.
- For scale: the whole engine costs **0.0077 core per talking call** (Dec 11), and Asterisk **0.0040** on its own box.
  SIP + RTP done in-process adds **~0.0015**, about a third of what Asterisk costs, without a second machine.

## Everything else

| | rsipstack + RustRTC | rvoip |
|---|---|---|
| CPU / memory per call | tie (above) | tie |
| Our code for the same job | 182 lines | **70 lines** |
| Crates pulled in | **288** | 386 |
| Clean release build (4 cores) | **1 min 45 s** | 10 min 49 s |
| Binary (with debug info) | **123 MB** | 367 MB |
| `unsafe` blocks in the library | **47** | 95 |
| Who maintains it | **43 contributors**, a company (miuda.ai) shipping RustPBX and Active Call on it | ~95% one author, v0.5 |
| Interop with odd peers | **Lenient**: accepted SIPp's broken ACK (empty Request-URI) | Strict: rejected it, call failed |
| Carrier features | REGISTER + digest, REFER, re-INVITE, PRACK, CANCEL, early media | digest, blind transfer, session timers; **no trunk registration** (its own CARRIERS.md), no attended transfer |
| Per-frame allocation | RustRTC: one `Bytes` per sent frame | a `Vec<i16>` per frame both ways |
| Gotchas found | the dialog's cancel token fires ~20 s after BYE: end the call on `DialogState::Terminated` instead | none in the spike, but the high-level API hides the RTP socket |

## Decision: rsipstack + RustRTC

Performance is a tie, so the choice is about risk. rsipstack + RustRTC builds 6× faster, pulls fewer crates,
is maintained by a team that runs it in its own products, and talks to imperfect SIP peers (real carriers are
imperfect). rvoip's shorter code doesn't make up for one maintainer, missing trunk registration, and rejecting
a call that rsipstack handled.

If we ever build Path C: rsipstack for SIP; RustRTC for SDP/RTP at first, replaced by our own small RTP module
(fixed `[u8; 640]` frames, no allocation per frame) if profiling shows its per-frame `Bytes` matters.

**Not decided here:** whether to build Path C at all. Asterisk's limit is ~700 talking calls today;
a bigger Asterisk VM (Path A) is cheaper to try first.

