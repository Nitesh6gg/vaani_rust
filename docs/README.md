# Docs

Each folder holds one kind of doc; put a new one where it fits.

## architecture/ — how the engine is built
- [SYSTEM_DESIGN.md](architecture/SYSTEM_DESIGN.md) — 1,000+ concurrent talking calls: cells, and what limits a box
- [AUDIO_PATH.html](architecture/AUDIO_PATH.html) — one call's audio path: every task, queue, socket, timer and frame shape (open in a browser)
- [OUTBOUND.md](architecture/OUTBOUND.md) — outbound campaigns: the dialer, Redis limits, retries
- [TECH_DEBT.md](architecture/TECH_DEBT.md) — known debt, scored, with status

## operations/ — running it in production
- [RUNBOOK.md](operations/RUNBOOK.md) — starting, watching and fixing the engine, ARI and direct SIP
- [ASTERISK.md](operations/ASTERISK.md) — the Asterisk box: what we found and how to diagnose it

## performance/ — speed, CPU, capacity
- [BENCHMARK.md](performance/BENCHMARK.md) — the method and every measured run (add new results here)
- [LOADTEST.md](performance/LOADTEST.md) — load-testing without Asterisk, a trunk or providers (`loadgen`)
- [GO_VS_RUST.md](performance/GO_VS_RUST.md) — Go vs Rust: resource use, scalability, readiness
- [NETWORK.md](performance/NETWORK.md) — what a call moves on each leg, the Dec 28 link limit, sizing for 10,000 calls
- [OPTIMIZATION_RND.md](performance/OPTIMIZATION_RND.md) — research: ways to much less CPU per call (nothing built yet)

## reports/ — one per real campaign
- [CAMPAIGN_25_REPORT.md](reports/CAMPAIGN_25_REPORT.md) — the first sustained real campaign on the Rust engine
- [CAMPAIGN_26_REPORT.md](reports/CAMPAIGN_26_REPORT.md) — the first campaign with the engine next to Asterisk

## superpowers/ — design specs and build plans
- `specs/` and `plans/`, one pair per feature, named by date
