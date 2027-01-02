# Network: what a call moves, and what limits it

The engine's network, not its CPU, stopped the load ladder on Dec 28. This page records that finding, what each call
carries on each leg, the sizing for 10,000 calls, and what has been built since. Per-run numbers live in
[BENCHMARK.md](BENCHMARK.md); the cell layout in [SYSTEM_DESIGN.md](../architecture/SYSTEM_DESIGN.md).

## The finding (Dec 28, load ladder, .88 engine + .131 loadgen)

The ladder's first step, 3,500 calls with loadgen moved from .82 to .131, collapsed: 1,909 calls stayed up, 9,457 setup
failures, 308k dropped frames. The same 3,500 calls from .82 had been clean that morning. The engine used 4.5 cores and
loadgen 14% of .131: neither was the limit. Every connection between the two boxes stalled (STT, TTS, uploads, ARI).

Throughput, 5 s single-stream tests (a Python sender and counter; `iperf3` exists only on .131):

| Path | Throughput |
|---|---:|
| .82 ↔ .88 (same VM host) | 14–15 Gbit/s |
| .88 → .131 | 0.56 Gbit/s |
| .131 → .88 | 0.94 Gbit/s |

A test call moves about 0.6 Mbit/s each way between the engine and loadgen (fake Asterisk, mock STT and TTS), so 3,500
calls need ~2 Gbit/s each way. .131's ~1 Gbit path carries ~1,000–1,500 calls, which is why the 500-call smoke test
passed. **A load box must share a VM host with the engine, or have a 10 Gbit path to it.**

## What one call carries

The caller's line is 8 kHz G.711 (~64 kbit/s); both trunks offer only PCMU/PCMA. Today Asterisk widens it to 16 kHz for us,
we send that to Sarvam, and Asterisk narrows our 16 kHz reply back to 8 kHz. The upper half of the band is empty both ways.

| Leg | Today (16 kHz) | `NARROWBAND=asterisk,tts` | Measured |
|---|---:|---:|---|
| Engine ↔ Asterisk (AudioSocket), each way | 0.28 Mbit/s | 0.16 | Gate B: 71.0 → 39.2 KB/s both ways together, 55% (TCP headers and ACKs don't halve) |
| Sarvam TTS → engine, while speaking | ~0.37 Mbit/s | ~0.09 | Gate B: 31% of today, pooled |
| Engine → Sarvam STT, averaged (`STT_SPEECH_ONLY=1`) | ~0.18 Mbit/s | ~0.18 (Stage 2: ~0.09) | not yet: `stt` leg not built |
| Recording upload to MinIO, per call-second | 32 KB | 16 KB with `RECORDING_SAMPLE_RATE=8000` | at the call's end, in one burst |
| Direct SIP (`TELEPHONY=sip`), RTP each way | ~0.09 Mbit/s | n/a: no Asterisk leg | |

Gate B's whole NIC per call (every leg, recordings included): 147–174 KB/s today against 95–109 with `NARROWBAND`, 64–65%.

## At 10,000 calls

| | Today | Stage 1 (`asterisk,tts`) | + Stage 2 (`all`) |
|---|---:|---:|---:|
| Engines ↔ Asterisk, each way | ~2.8 Gbit/s | ~1.5 | ~1.5 |
| Upload to Sarvam (STT) | ~1.8 Gbit/s (~3.7 without the speech gate) | ~1.8 | ~0.9 |
| Download from Sarvam (TTS) while agents speak | ~1.5 Gbit/s | ~0.4 | ~0.4 |

The Sarvam rows cross the internet uplink; the Asterisk row stays inside the site and has to stay inside one host or one
10 Gbit network.

## How large systems handle it, in order

1. **Carry the call's real size.** Twilio Media Streams give AI apps 8 kHz μ-law. Sarvam takes 8 kHz STT and returns
   8 kHz μ-law TTS (its documented telephony setting); Asterisk's AudioSocket has an 8 kHz kind (0x10). This is
   `NARROWBAND` ([design](../superpowers/specs/2026-12-29-narrowband-design.md)). Inside, the engine stays at 16 kHz:
   Earshot VAD accepts only 16 kHz, and it is built for upsampled G.711.
2. **Keep the media hop short.** Media servers sit beside the switch that feeds them. Direct SIP removes the Asterisk leg
   entirely: the carrier's G.711 goes straight to the engine.
3. **Grow in cells, not one big box.** A cell is one engine plus its Asterisk on one host (or a direct-SIP engine),
   ~1,500–2,500 calls, with Kamailio spreading new calls across cells ([SYSTEM_DESIGN.md](../architecture/SYSTEM_DESIGN.md)).
   One operator report puts an rtpengine box at ~2,500 calls. Use 10 Gbit cards with multi-queue (RSS) on, because packets
   per second limit a box before raw bandwidth does.
4. **At very large scale, bring the models in.** Sarvam offers self-hosted deployment. STT and TTS on GPUs in your own
   datacenter remove the internet upload. Only worth it at thousands of calls.

## Status (Dec 29)

| Item | State |
|---|---|
| `NARROWBAND=asterisk,tts` (Stage 1) | built, on `neon`, off by default. Gate B: bytes pass; CPU failed (+76–80%, the resampler). Resampler rewritten in whole numbers (4.1× faster); **Gate B rerun pending**, then Gate C (20 real calls) |
| `NARROWBAND` `stt` / `all` (Stage 2) | not built; gated on a transcript A/B test (the same recordings at 8 and 16 kHz) |
| `RECORDING_SAMPLE_RATE=8000` | built, on `neon`, off by default; needs a playback check in Dograh and one campaign. Opus later, as a separate job |
| .131 on .88's VM host, or more CPUs for .82 | the owner's decision, with whoever manages the VMs |
| Cells and Kamailio | design only ([SYSTEM_DESIGN.md](../architecture/SYSTEM_DESIGN.md)) |
| Internet uplink for Sarvam | at 10,000 calls: ~2.2 Gbit/s with Stage 1 (1.8 up, 0.4 down), ~1.3 with Stage 2 (0.9 up, 0.4 down) |
