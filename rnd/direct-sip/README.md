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

RESULTS_GO_HERE
