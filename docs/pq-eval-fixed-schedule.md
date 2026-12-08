# Quantum Cadence: the fixed schedule, evaluated against the baseline on a global WAN

The node-level evaluation suite (`monad-pq-node/tests/eval`, see its README)
run on the **fixed-schedule runtime** (`FixedScheduleRuntime`,
`docs/pq-fixed-schedule.md`) and on the **baseline** of
`docs/pq-eval-baseline.md` (the classic `CadenceRuntime` with a stand-in
conductor: 100-slot windows, the unsigned `CapAdvance` jump, the Finalized
repeater), on the same network, seeds and scenarios. Both runtimes carry the
same shared fixes (`docs/pq-issues.md` I-1, I-4, I-8: own looped-back votes
not verified, per-slot retransmission backoff, a cap advance needs f + 1
plausible announcements). Findings FS-n of the proposal are in
`docs/pq-fixed-schedule-findings.md`, general issues I-n in
`docs/pq-issues.md`. Network model, parameters and the definition of every
column: `docs/pq-eval-baseline.md`. Raw records:
`docs/pq-eval-data/fixed-schedule/` (this runtime) next to
`docs/pq-eval-data/baseline/`.

Every run is on the global WAN (ten public-internet regions, stake 45 % EU,
40 % NA, 15 % at the edge; Δ = 200 ms, τ = 100 ms, seal lead L = Δ; n = 8 to
190). Fixed-schedule defaults: lead = max(Δ, L + skew) = 400 ms (skew
bound defaults to Δ; FS-25), the gate width at its proven bound B = ⌈(lead + Λ)/τ⌉ with Λ = 9Δ + ((5 + 4)(f + 1) + 5)Δ:
**B = 86 / 230 / 1 184 at n = 8 / 32 / 190**; serve window W = max(2B,
1 024); finalized retention max(W, 4 096) slots. "fixed" rows run these
defaults; "B = <b>" rows set the gate width by hand (`EVAL_B`). The
configuration rule B·τ ≥ lead + Δ (FS-18) holds from B = 6 on.

**Labels.** **G**: general (the per-slot protocol, Coda, the halting gadget,
DA, the planner, signatures, the network) — the same on both runtimes and
under any conductor. **F**: specific to the fixed schedule. **B**: specific
to the baseline's stand-in conductor (windows, `CapAdvance` jump, repeater).
Severity: **catastrophic** (safety, permanent loss of liveness or of
ledger data) or **degraded** (latency, traffic, memory, lost proposals).

## Headline

Seed 1, stub signatures unless marked.

| | n | baseline | fixed schedule | label |
|---|---|---|---|---|
| S1 finalization after the deadline p50 / p99 | 8 | -60 / -35 ms | -60 / -35 ms | G |
| S1 fast path | 8 | 100.0 % | 100.0 % | G |
| S1 Mbit/s per node, stub / ML-DSA | 8 | 3.6 / 6.3 | 3.1 / 5.8 | B (repeater) |
| S1 messages/s per node | 8 | 947 | 453 | B (repeater) |
| S1 finalization after the deadline p50 / p99 | 32 | 2 / 106 ms | 2 / 106 ms | G |
| S1 fast path | 32 | 100.0 % | 100.0 % | G |
| S1 Mbit/s per node, stub / ML-DSA | 32 | 7.1 / 19.9 | 4.8 / 17.6 | B (repeater) |
| S1 messages/s per node | 32 | 3 487 | 1 289 | B (repeater) |
| S1 finalization after the deadline p50 / p99 | 190 | 5 / 111 ms | 5 / 111 ms | G |
| S1 fast path | 190 | 100.0 % | 100.0 % | G |
| S1 Mbit/s per node, stub / ML-DSA | 190 | 23.3 / 102.5 | 12.4 / 91.6 | B (repeater) |
| S1 messages/s per node | 190 | 18 935 | 6 501 | B (repeater) |
| S1 signature CPU per node and slot, ML-DSA-44 | 190 | 18.9 ms | 18.9 ms | G |
| S1 max open instances | 190 | 120 | 6 | B / F |
| S4 K = 300: payload recovery, on the grid / 50 ms off | 32 | 2.20 / 2.38 s | 1.59 / 0.54 s | F vs B |
| S4 K = 300: first slot after the heal final | 32 | 2.20 s | 0.24 s | F vs B |
| S4 K = 300: stall traffic per node, stub / ML-DSA | 32 | 3.6 / 74.8 Mbit/s | 0.9 / 16.7 | F |
| S4 K = 300: payload recovery | 190 | 2.22 s | 1.58 s | F vs B |
| S4 K = 10 000 / 36 000: recovery | 32 | 17.2 s / 58.1 s | 2.5 s / 5.2 s | F vs B |
| S5 cut-off K = 50 / 300 / 2 000: gap slots per cut-off node | 32 | 48 / 299 / 1 999 (never filled) | 0 / 0 / 0 | **B, catastrophic for those ledgers** |
| S5 cut-off: recovery of every payload | 32 | never | 0.52 / 0.33 / 0.78 s | F vs B |
| S8 restart / late join: gap slots of the rebooted node | 32 | 29 / 99 | 0 / 0 | B |
| S6 mute (f), lanes of correct proposers lost | 190 | 298 of 374 | 297 of 374 | G (I-16) |
| S6 mute leader: worst Coda decision | 8 / 32 | 4.0 / 7.7–10.6 s | 4.0 / 7.7–10.6 s | G |
| simulator peak memory, S1 (all nodes) | 190 | 13.4 GB | 24.1 GB (12.8 GB with W = retention = 16) | F |


Summary:

- **Steady state is identical in latency and paths (G)** at every n:
  the slot protocol is the same and the network sets the latency. The
  fixed schedule sends less because it has no repeater: 12.4 against 23.3
  Mbit/s per node at n = 190 (−47 %), 91.6 against 102.5 with ML-DSA
  (−11 %). This difference is the baseline's stand-in (B), not the
  proposal: a real conductor would not repeat 50 certificates every 800 ms
  to everyone.
- **No ledger gaps (F against B).** A minority cut off for K slots, a
  restart and a late join leave holes of K − 1 slots, 28–29 slots and 99
  slots in the baseline's ledger for good (cap jump, no state sync); the
  fixed schedule fills them through served `Finalized` and DA in 0.07–0.5 s.
  For the affected baseline nodes this is catastrophic (ledger loss); the
  fixed schedule has no such failure in any run.
- **Faster recovery after a stall (F).** n = 32, K = 300: payload recovery
  1.6 s on the slot grid and 0.54 s off it, against 2.2 / 2.4 s; the first
  slot after the heal is final 0.24 s after it, against 2.2 s. Long stalls:
  2.5 s after K = 10 000 and 5.2 s after K = 36 000; the baseline
  walks its windows at ≈ 580–620 slots/s and needs 17.2 s and 58.1 s (re-run with 600 and 1 200 slots after the heal; no gaps).
- **A stall costs O(1) in B and in its length (F).** Every all-⊥
  message cast at or after a deadline travels in range messages (FS-17),
  so a stall costs one range vote per deadline plus the per-slot
  retransmission of the few slots that had proposals when it began. n = 32:
  0.9 Mbit/s per node with stub signatures and 16.7 with ML-DSA, against
  the baseline's 3.6 / 74.8 (stub: 0.9 from K = 300 to K = 36 000). n = 190:
  4.1 against 20.8 Mbit/s (stub), 96.7 Mbit/s with ML-DSA (K = 150).
  Traffic and recovery are the same for every B from 8 to the proven value.
- **Memory (F, degraded).** The fixed runtime keeps every finalized slot
  up to the retention (4 096 slots) for serving: ≈ 0.5 MB per node per slot
  at n = 190 in this simulation (small payloads), against a bounded window
  on the baseline. See "Memory" below.

## Steady state (S1)

| n | sig | runtime | lat p50 / p90 / p99 / max ms | fast / coda / gadget % | lanes committed / occupied | Mbit/s per node | msgs/s per node | Mbit/s votes / DA / finalized / control | sign / verify per node per slot | sig CPU per node per slot (ML-DSA) | max open | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | stub | baseline | -60 / -44 / -35 / -33 | 100.0 / 0 / 0 | 1236 / 1236 | 3.6 | 947 | 0.2 / 2.8 / 0.6 / 0.0 | 2.00 / 13.4 | 1.5 ms | 120 | 3 / 0.1 |
| 8 | stub | fixed | -60 / -44 / -35 / -33 | 100.0 / 0 / 0 | 1236 / 1236 | 3.1 | 453 | 0.2 / 2.8 / 0.1 / 0 | 2.00 / 13.4 | 1.5 ms | 5 | 3 / 0.2 |
| 8 | ML-DSA | baseline | -59 / -43 / -34 / -32 | 100.0 / 0 / 0 | 1236 / 1236 | 6.3 | 1 087 | 2.9 / 2.8 / 0.6 / 0.0 | 2.00 / 13.4 | 1.5 ms | 120 | 8 / 0.1 |
| 8 | ML-DSA | fixed | -59 / -43 / -33 / -32 | 100.0 / 0 / 0 | 1236 / 1236 | 5.8 | 593 | 2.9 / 2.8 / 0.1 / 0 | 2.00 / 13.4 | 1.5 ms | 5 | 8 / 0.2 |
| 16 | stub | baseline | -23 / 31 / 76 / 78 | 100.0 / 0 / 0 | 1236 / 1236 | 5.0 | 1 815 | 0.5 / 3.2 / 1.3 / 0.0 | 2.00 / 27.2 | 2.2 ms | 120 | 8 / 0.1 |
| 16 | stub | fixed | -23 / 31 / 76 / 78 | 100.0 / 0 / 0 | 1236 / 1236 | 3.9 | 750 | 0.5 / 3.2 / 0.2 / 0 | 2.00 / 27.2 | 2.2 ms | 6 | 8 / 0.6 |
| 16 | ML-DSA | baseline | -22 / 32 / 78 / 79 | 100.0 / 0 / 0 | 1236 / 1236 | 11.1 | 2 134 | 6.6 / 3.2 / 1.3 / 0.0 | 2.00 / 27.2 | 2.3 ms | 120 | 22 / 0.2 |
| 16 | ML-DSA | fixed | -22 / 33 / 77 / 80 | 100.0 / 0 / 0 | 1236 / 1236 | 10.0 | 1 069 | 6.6 / 3.2 / 0.2 / 0 | 2.00 / 27.2 | 2.3 ms | 6 | 22 / 0.6 |
| 32 | stub | baseline | 2 / 44 / 106 / 107 | 100.0 / 0 / 0 | 1236 / 1236 | 7.1 | 3 487 | 1.0 / 3.4 / 2.7 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 17 / 0.5 |
| 32 | stub | fixed | 2 / 44 / 106 / 107 | 100.0 / 0 / 0 | 1236 / 1236 | 4.8 | 1 289 | 1.0 / 3.4 / 0.4 / 0 | 2.00 / 54.8 | 3.7 ms | 6 | 13 / 2.2 |
| 32 | ML-DSA | baseline | 4 / 46 / 108 / 109 | 100.0 / 0 / 0 | 1236 / 1236 | 19.9 | 4 150 | 13.8 / 3.4 / 2.7 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 50 / 0.5 |
| 32 | ML-DSA | fixed | 4 / 46 / 108 / 110 | 100.0 / 0 / 0 | 1236 / 1236 | 17.6 | 1 953 | 13.8 / 3.4 / 0.4 / 0 | 2.00 / 54.8 | 3.7 ms | 6 | 37 / 2.2 |
| 64 | stub | baseline | -20 / 44 / 106 / 110 | 100.0 / 0 / 0 | 1236 / 1236 | 11.1 | 6 781 | 2.1 / 3.5 / 5.4 / 0.0 | 2.00 / 111.5 | 6.7 ms | 120 | 51 / 1.8 |
| 64 | stub | fixed | -20 / 44 / 106 / 111 | 100.0 / 0 / 0 | 1236 / 1236 | 6.5 | 2 319 | 2.1 / 3.5 / 0.8 / 0 | 2.00 / 111.5 | 6.7 ms | 6 | 40 / 8.2 |
| 64 | ML-DSA | baseline | -16 / 47 / 109 / 113 | 100.0 / 0 / 0 | 1236 / 1236 | 37.0 | 8 137 | 28.0 / 3.5 / 5.4 / 0.0 | 2.00 / 111.6 | 6.7 ms | 120 | 146 / 1.9 |
| 64 | ML-DSA | fixed | -16 / 47 / 109 / 113 | 100.0 / 0 / 0 | 1236 / 1236 | 32.4 | 3 666 | 28.0 / 3.5 / 0.8 / 0 | 2.00 / 111.6 | 6.7 ms | 6 | 133 / 8.4 |
| 100 | stub | baseline | 12 / 48 / 101 / 111 | 100.0 / 0 / 0 | 800 / 800 | 15.1 | 10 430 | 3.4 / 3.6 / 8.1 / 0.1 | 2.00 / 177.8 | 10.3 ms | 120 | 90 / 4.1 |
| 100 | stub | fixed | 12 / 48 / 101 / 112 | 100.0 / 0 / 0 | 800 / 800 | 8.2 | 3 561 | 3.4 / 3.6 / 1.3 / 0 | 2.00 / 177.8 | 10.3 ms | 6 | 63 / 13.2 |
| 100 | ML-DSA | baseline | 16 / 52 / 106 / 115 | 100.0 / 0 / 0 | 800 / 800 | 56.9 | 12 533 | 45.3 / 3.5 / 8.0 / 0.1 | 2.00 / 177.9 | 10.3 ms | 120 | 237 / 4.3 |
| 100 | ML-DSA | fixed | 16 / 52 / 106 / 115 | 100.0 / 0 / 0 | 800 / 800 | 50.2 | 5 741 | 45.3 / 3.5 / 1.3 / 0 | 2.00 / 177.9 | 10.3 ms | 6 | 211 / 13.6 |
| 190 | stub | baseline | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 23.3 | 18 935 | 6.2 / 3.7 / 13.2 / 0.1 | 2.01 / 339.2 | 18.9 ms | 120 | 136 / 13.4 |
| 190 | stub | fixed | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 12.4 | 6 501 | 6.2 / 3.7 / 2.4 / 0 | 2.01 / 339.2 | 18.9 ms | 6 | 88 / 24.1 |
| 190 | ML-DSA | baseline | 14 / 67 / 118 / 120 | 100.0 / 0 / 0 | 361 / 361 | 102.5 | 23 007 | 85.6 / 3.6 / 13.2 / 0.1 | 2.01 / 338.9 | 18.9 ms | 120 | 380 / 14.4 |
| 190 | ML-DSA | fixed | 14 / 67 / 118 / 121 | 100.0 / 0 / 0 | 361 / 361 | 91.6 | 10 591 | 85.6 / 3.6 / 2.4 / 0 | 2.01 / 338.9 | 18.9 ms | 6 | 349 / 25.2 |
| 32 | stub | baseline tuned | 2 / 44 / 106 / 108 | 100.0 / 0 / 0 | 1236 / 1236 | 5.6 | 2 230 | 1.0 / 3.4 / 1.2 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 16 / 0.5 |
| 32 | ML-DSA | baseline tuned | 4 / 46 / 108 / 109 | 100.0 / 0 / 0 | 1236 / 1236 | 18.4 | 2 894 | 13.8 / 3.4 / 1.2 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 44 / 0.5 |
| 190 | stub | baseline tuned | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 16.8 | 12 235 | 6.2 / 3.7 / 6.8 / 0.1 | 2.01 / 339.2 | 18.9 ms | 120 | 131 / 13.1 |
| 190 | ML-DSA | baseline tuned | 14 / 67 / 118 / 120 | 100.0 / 0 / 0 | 361 / 361 | 96.0 | 16 311 | 85.6 / 3.6 / 6.8 / 0.1 | 2.01 / 338.9 | 18.9 ms | 120 | 299 / 14.2 |
| 8 mcp_testnet | stub | baseline | 56 / 106 / 118 / 122 | 99.6 / 0 / 0.4 | 1236 / 1236 | 4.2 | 1 406 | 0.4 / 2.8 / 1.0 / 0.0 | 2.00 / 13.3 | 1.5 ms | 120 | 4 / 0.1 |
| 8 mcp_testnet | stub | fixed | 57 / 106 / 118 / 122 | 99.6 / 0 / 0.4 | 1236 / 1236 | 3.4 | 652 | 0.4 / 2.8 / 0.2 / 0 | 2.00 / 13.3 | 1.5 ms | 5 | 4 / 0.2 |
| 8 mcp_testnet | ML-DSA | baseline | 59 / 107 / 119 / 122 | 99.5 / 0 / 0.5 | 1236 / 1236 | 9.6 | 1 685 | 5.8 / 2.8 / 1.0 / 0.0 | 2.00 / 13.3 | 1.5 ms | 120 | 8 / 0.1 |
| 8 mcp_testnet | ML-DSA | fixed | 58 / 107 / 119 / 122 | 99.5 / 0 / 0.5 | 1236 / 1236 | 8.8 | 931 | 5.8 / 2.8 / 0.2 / 0 | 2.00 / 13.3 | 1.5 ms | 5 | 8 / 0.2 |

Seeds 1–3:

| n | sig | runtime | seeds | p50 | p99 | max | fast % | Mbit/s per node |
|---|---|---|---|---|---|---|---|---|
| 8 | stub | baseline | 3 | -64–-60 | -39–-35 | -37–-33 | 100.0 | 3.62–3.64 |
| 8 | stub | fixed | 3 | -64–-60 | -39–-35 | -38–-33 | 100.0 | 3.11–3.13 |
| 8 | ml-dsa-44 | baseline | 3 | -63–-59 | -38–-34 | -37–-32 | 100.0 | 6.31–6.34 |
| 8 | ml-dsa-44 | fixed | 3 | -63–-59 | -38–-33 | -37–-32 | 100.0 | 5.80–5.82 |
| 16 | stub | baseline | 3 | -23–-21 | 72–78 | 75–80 | 100.0 | 4.97–4.98 |
| 16 | stub | fixed | 3 | -23–-21 | 72–78 | 75–80 | 100.0 | 3.86–3.88 |
| 16 | ml-dsa-44 | baseline | 3 | -22–-19 | 74–79 | 76–81 | 100.0 | 11.08–11.09 |
| 16 | ml-dsa-44 | fixed | 3 | -22–-19 | 74–79 | 76–81 | 100.0 | 9.97–9.98 |
| 32 | stub | baseline | 3 | -26–2 | 102–106 | 107–115 | 100.0 | 7.11–7.13 |
| 32 | stub | fixed | 3 | -26–2 | 102–106 | 107–116 | 100.0 | 4.81–4.85 |
| 32 | ml-dsa-44 | baseline | 3 | -24–4 | 105–108 | 109–118 | 100.0 | 19.63–19.93 |
| 32 | ml-dsa-44 | fixed | 3 | -24–4 | 104–108 | 110–118 | 100.0 | 17.34–17.64 |

Latency, paths and signature counts are equal to the row (G). Traffic:
votes, path votes and DA are equal; the difference is the baseline's
repeater (2.7 / 13.2 Mbit/s at n = 32 / 190, B) against the fixed
schedule's own post-halt `Finalized` (0.4 / 2.4 Mbit/s, F). Messages per
second fall by 63–66 % for the same reason. Max open instances: 5–6 on the
fixed schedule (slots open 400 ms before the deadline and halt ≈ 0.1 s
after it), 120 on the baseline (its whole window, B).

## Loss (S3)

| n | loss | sig | runtime | fast / coda / gadget % | lat p50 / p90 / p99 / max ms | finalized / non-empty | lanes committed / occupied | Mbit/s per node | msgs/s per node | max open / Coda |
|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 0.1 % | stub | baseline | 100.0 / 0 / 0 | 2 / 44 / 106 / 108 | 300/300 / 300 | 1236 / 1236 | 6.8 | 3 392 | 120 / 0 |
| 32 | 0.1 % | stub | fixed | 100.0 / 0 / 0 | 2 / 44 / 106 / 108 | 300/300 / 300 | 1236 / 1236 | 4.7 | 1 278 | 6 / 0 |
| 32 | 1 % | stub | baseline | 99.9 / 0 / 0.1 | 2 / 45 / 106 / 108 | 300/300 / 300 | 1236 / 1236 | 6.8 | 3 392 | 120 / 0 |
| 32 | 1 % | stub | fixed | 99.9 / 0 / 0.1 | 2 / 44 / 106 / 108 | 300/300 / 300 | 1236 / 1236 | 4.7 | 1 279 | 6 / 0 |
| 32 | 10 % | stub | baseline | 91.7 / 0 / 8.3 | 30 / 82 / 113 / 158 | 300/300 / 300 | 1236 / 1236 | 7.5 | 3 800 | 120 / 0 |
| 32 | 10 % | stub | fixed | 91.0 / 0 / 9.0 | 31 / 79 / 114 / 160 | 300/300 / 300 | 1236 / 1236 | 5.3 | 1 690 | 7 / 1 |
| 32 | 1 % | ML-DSA | baseline | 99.5 / 0 / 0.5 | 5 / 47 / 108 / 110 | 300/300 / 300 | 1236 / 1236 | 19.6 | 4 059 | 120 / 0 |
| 32 | 1 % | ML-DSA | fixed | 99.5 / 0 / 0.5 | 5 / 47 / 108 / 110 | 300/300 / 300 | 1236 / 1236 | 17.5 | 1 945 | 6 / 0 |
| 190 | 0.1 % | stub | baseline | 100.0 / 0 / 0 | 5 / 61 / 111 / 113 | 100/100 / 100 | 361 / 361 | 21.2 | 17 775 | 120 / 0 |
| 190 | 0.1 % | stub | fixed | 100.0 / 0 / 0 | 5 / 61 / 111 / 113 | 100/100 / 100 | 361 / 361 | 11.1 | 6 393 | 6 / 0 |
| 190 | 1 % | stub | baseline | 100.0 / 0 / 0 | 6 / 61 / 111 / 114 | 100/100 / 100 | 361 / 361 | 21.3 | 17 778 | 120 / 0 |
| 190 | 1 % | stub | fixed | 100.0 / 0 / 0 | 6 / 61 / 112 / 113 | 100/100 / 100 | 361 / 361 | 11.1 | 6 391 | 6 / 0 |
| 190 | 10 % | stub | baseline | 90.7 / 0 / 9.3 | 33 / 73 / 116 / 125 | 100/100 / 100 | 361 / 361 | 23.8 | 19 391 | 120 / 0 |
| 190 | 10 % | stub | fixed | 90.9 / 0 / 9.1 | 33 / 72 / 117 / 123 | 100/100 / 100 | 361 / 361 | 13.7 | 8 038 | 7 / 0 |

Equal paths and latency (G); traffic lower by the repeater (B). At 10 %
loss 8–9 % of the node-slots finalize through the halting gadget on both
runtimes (a lost vote is replaced by f + 1 `Finalized`).

## Faults: mute validators, a mute Coda leader, equivocation (S6, S7)

| n | scenario | runtime | fast / coda / gadget % | Coda views (node-slots) | lat p50 / p90 / p99 / max ms | coda lat p50 / max ms | non-empty / on time / slots | lanes committed / occupied (correct) | Mbit/s per node | max open / Coda | evidence |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | S6 proposers | baseline | 100.0 / 0 / 0 | – | 91 / 126 / 129 / 130 | – | 287 / 300 / 300 | 909 / 909 | 2.8 | 120 / 0 | – |
| 8 | S6 proposers | fixed | 100.0 / 0 / 0 | – | 91 / 126 / 129 / 130 | – | 287 / 300 / 300 | 909 / 909 | 2.4 | 6 / 0 | – |
| 8 | S6 mute | baseline | 100.0 / 0 / 0 | – | 123 / 160 / 162 / 163 | – | 287 / 300 / 300 | 909 / 909 | 2.2 | 120 / 0 | – |
| 8 | S6 mute | fixed | 100.0 / 0 / 0 | – | 124 / 160 / 163 / 163 | – | 287 / 300 / 300 | 909 / 909 | 1.9 | 7 / 0 | – |
| 8 | S6 coda-mute-leader | baseline | 90.0 / 10.0 / 0 | 2: 132, 3: 24, 4: 24 | 146 / 1 137 / 3 979 / 4 015 | 1 724 / 4 015 | 110 / 266 / 300 | 394 / 916 | 1.4 | 120 / 0 | FallbackQuorum 180, PartialDissemination 60, VoteDump 180 |
| 8 | S6 coda-mute-leader | fixed | 90.0 / 10.0 / 0 | 2: 132, 3: 24, 4: 24 | 145 / 156 / 3 979 / 4 015 | 1 725 / 4 015 | 113 / 270 / 300 | 403 / 916 | 1.3 | 12 / 5 | FallbackQuorum 180, PartialDissemination 60, VoteDump 180 |
| 32 | S6 proposers | baseline | 100.0 / 0 / 0 | – | 102 / 162 / 187 / 189 | – | 287 / 300 / 300 | 831 / 831 | 5.0 | 120 / 0 | – |
| 32 | S6 proposers | fixed | 100.0 / 0 / 0 | – | 102 / 162 / 187 / 189 | – | 287 / 300 / 300 | 831 / 831 | 3.5 | 7 / 0 | – |
| 32 | S6 mute | baseline | 96.4 / 0 / 3.6 | – | 286 / 302 / 304 / 305 | – | 287 / 300 / 300 | 831 / 831 | 4.6 | 120 / 0 | – |
| 32 | S6 mute | fixed | 96.5 / 0 / 3.5 | – | 286 / 302 / 304 / 305 | – | 287 / 300 / 300 | 831 / 831 | 3.6 | 9 / 1 | – |
| 32 | S6 coda-mute-leader | baseline | 89.5 / 6.1 / 4.4 | 2: 324, 3: 19, 4: 19, 5: 20, 6: 20 | 294 / 383 / 3 562 / 7 682 | 2 088 / 7 657 | 115 / 278 / 300 | 232 / 846 | 2.7 | 120 / 0 | FallbackQuorum 440, PartialDissemination 200, VoteDump 440 |
| 32 | S6 coda-mute-leader | fixed | 89.6 / 6.0 / 4.4 | 2: 320, 3: 19, 4: 19, 5: 19, 6: 18 | 294 / 382 / 3 556 / 7 684 | 2 087 / 7 657 | 121 / 280 / 300 | 251 / 846 | 2.1 | 15 / 7 | FallbackQuorum 440, PartialDissemination 200, VoteDump 440 |
| 32 | S7 | baseline | 96.7 / 3.3 / 0 | 1: 310 | 2 / 101 / 502 / 588 | 501 / 588 | 280 / 300 / 300 | 1134 / 1161 | 6.5 | 120 / 0 | EquivocatingHeaders 310 |
| 32 | S7 | fixed | 96.7 / 3.3 / 0 | 1: 310 | 3 / 101 / 502 / 588 | 501 / 588 | 280 / 300 / 300 | 1134 / 1161 | 4.5 | 8 / 1 | EquivocatingHeaders 310 |
| 190 | S6 proposers | baseline | 100.0 / 0 / 0 | – | 101 / 164 / 189 / 190 | – | 137 / 150 / 150 | 374 / 374 | 16.4 | 120 / 0 | – |
| 190 | S6 proposers | fixed | 100.0 / 0 / 0 | – | 101 / 164 / 189 / 190 | – | 137 / 150 / 150 | 374 / 374 | 8.5 | 7 / 0 | – |
| 190 | S6 mute | baseline | 100.0 / 0 / 0 | – | 316 / 366 / 388 / 389 | – | 72 / 150 / 150 | 76 / 374 | 7.2 | 120 / 0 | – |
| 190 | S6 mute | fixed | 100.0 / 0 / 0 | – | 316 / 365 / 388 / 389 | – | 72 / 150 / 150 | 77 / 374 | 4.5 | 10 / 2 | – |
| 190 | S6 coda-mute-leader | baseline | 90.1 / 9.3 / 0.6 | 1: 1016, 2: 752 | 309 / 386 / 2 119 / 2 204 | 737 / 2 204 | 95 / 144 / 150 | 295 / 540 | 16.9 | 120 / 0 | FallbackQuorum 762, PartialDissemination 630, VoteDump 762 |
| 190 | S6 coda-mute-leader | fixed | 90.3 / 9.2 / 0.5 | 1: 1016, 2: 739 | 310 / 386 / 2 121 / 2 210 | 717 / 2 204 | 96 / 144 / 150 | 281 / 540 | 11.9 | 15 / 7 | FallbackQuorum 762, PartialDissemination 630, VoteDump 762 |
| 190 | S7 | baseline | 97.3 / 2.7 / 0 | 1: 756 | -4 / 95 / 501 / 590 | 501 / 590 | 142 / 150 / 150 | 539 / 540 | 21.9 | 120 / 0 | EquivocatingHeaders 756 |
| 190 | S7 | fixed | 97.3 / 2.7 / 0 | 1: 756 | -4 / 95 / 502 / 590 | 501 / 590 | 142 / 150 / 150 | 539 / 540 | 11.3 | 8 / 1 | EquivocatingHeaders 756 |

Equal on both runtimes (G) except traffic and the max open column.

### (a) f mute validators at n = 32

Two effects matter when validators 0..9 are mute (`EVAL_S6_FAULTY=low`,
records `investigate/s6-low`):

1. **The lead (F, FS-25).** A slot must be open at every validator before
   any proposer seals for it; otherwise a proposer whose clock runs ahead
   (offsets N(0, 4 ms)) delivers its DA chunks to a peer that has not
   opened the slot, the peer votes ⊥ on the lane, and with f mute
   validators the fast path needs every correct vote. The default lead
   max(Δ, L + skew) = 400 ms covers it: seeds 1–3, fixed 90.6 / 98.8 /
   99.2 % fast, p99 385 / 379 / 379 ms, 312 / 237 / 283 lanes lost;
   baseline 90.7 / 99.0 / 99.4 %, 385 / 379 / 379 ms, 308 / 263 / 267
   lost. Equal within run-to-run noise; every slot finalized on time.
   Regression test
   `scenarios::wan::a_proposer_whose_clock_runs_ahead_keeps_its_lanes`.
2. **General (G), on both runtimes: the chaining gate (I-16).** The
   proposal planner seals slot r only once slot r − 5 is final locally, by
   L − 10 ms before r's deadline: a budget of 310 ms after the deadline of
   r − 5. With f mute validators a slot needs every correct vote and
   finalizes 0.3–0.39 s after its deadline, so many proposals are
   withheld: 237–312 of 770 lanes with validators 0..9 mute, 0 / 181 / 508
   of 831 with the mute set spread (seeds 1–3), 298 of 374 at n = 190 on
   either runtime. The fast-path share below 100 % in these runs is the
   halting gadget winning the race against the slowest correct votes
   (f + 1 `Finalized` from validators near the quorum arrive first), not a
   fallback. Degraded throughput, not consensus.

### (c) The mute Coda leader decides in view 4, 4.0 s after the deadline (n = 8)

Expected view arithmetic, general (G), identical on both runtimes. Coda's
leader of view v in slot s is `validators[(s + v) mod n]`; view 1 is
leaderless and cannot lock in this scenario by construction; a view change
waits for the 5Δ = 1 s timer and an echo exchange. With validators 0
(selective) and 7 (mute) faulty, view 4 is reached exactly when the leaders
of views 2 and 3 are 7 and 0, i.e. slot ≡ 5 (mod 8). Measured: view-2
decisions 1.72 s after the deadline (p50), view-4 decisions 3.98–4.02 s,
+1.13–1.15 s per failed view (1.0 s timer + ≈ 0.14 s view change). At
n = 32 (ten consecutive faulty leaders) views 6–9 decide 7.7–10.6 s late on
both runtimes. The worst case is ≈ f × 1.15 s (≈ 72 s at n = 190, not
exercised). Degraded latency of the affected slots; every slot finalizes.
On the fixed schedule a slot held in Coda also holds one of the B open
slots, so f consecutive faulty leaders need B ≥ (lead + Λ)/τ, which is what
the proven B covers (F).

### S7: equivocation

Every slot of the equivocator goes to Coda view 1 and decides 0.5–0.6 s
after the deadline with `EquivocatingHeaders` evidence, on both runtimes
(G).

## Stall and recovery (S4)

| n | K | heal | sig | runtime | stall Mbit/s / msgs/s per node | stall sign / verify per node per s | recovery (payload) / header / resume ms | 1st on-time ms | catch-up: MB sent (DA) / sign / verify per node | non-empty / slots | lost ≤ 200 after heal (slots) | fast / coda / gadget % | Coda views | max open / Coda | gaps / payload-less | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | 50 | on grid | stub | baseline | 0.9 / 1 078 | 9.7 / 30 | 1 752 / 1 752 / 1 750 | 2 014 | 4 (1) / 56 / 497 | 337 / 400 | 86 (20) | 98.8 / 1.3 / 0 | 2: 40 | 120 / 0 | 0 / 0 | 3 / 0.1 |
| 8 | 50 | on grid | stub | fixed | 0.4 / 255 | 9.8 / 30 | 1 549 / 1 549 / 117 | 1 764 | 3 (1) / 36 / 270 | 338 / 400 | 79 (18) | 98.8 / 1.3 / 0 | 2: 40 | 55 / 44 | 0 / 0 | 3 / 0.2 |
| 8 | 300 | on grid | stub | baseline | 0.8 / 1 298 | 1.6 / 5 | 2 014 / 2 014 / 2 011 | 2 316 | 5 (1) / 589 / 4 176 | 334 / 650 | 97 (23) | 99.2 / 0.8 / 0.1 | 2: 40 | 120 / 0 | 0 / 0 | 4 / 0.1 |
| 8 | 300 | on grid | stub | fixed | 0.2 / 234 | 10.0 / 30 | 1 561 / 1 561 / 118 | 1 915 | 3 (1) / 37 / 272 | 339 / 650 | 81 (19) | 99.2 / 0.8 / 0.1 | 1: 8, 2: 32 | 86 / 82 | 0 / 0 | 3 / 0.2 |
| 8 testnet | 50 | on grid | stub | baseline | 1.4 / 1 617 | 9.9 / 31 | 641 / 641 / 640 | 917 | 2 (1) / 52 / 464 | 348 / 400 | 35 (8) | 98.1 / 1.0 / 0.9 | 1: 32 | 120 / 0 | 0 / 0 | 4 / 0.1 |
| 8 testnet | 50 | on grid | stub | fixed | 0.5 / 407 | 9.9 / 31 | 433 / 433 / 187 | 716 | 2 (1) / 14 / 111 | 350 / 400 | 27 (6) | 98.6 / 1.0 / 0.4 | 1: 32 | 56 / 48 | 0 / 0 | 3 / 0.2 |
| 8 testnet | 300 | on grid | stub | baseline | 1.3 / 1 925 | 1.6 / 5 | 1 107 / 1 107 / 1 071 | 1 357 | 6 (1) / 572 / 3 903 | 344 / 650 | 55 (13) | 99.0 / 0.6 / 0.4 | 1: 32 | 120 / 0 | 0 / 0 | 4 / 0.1 |
| 8 testnet | 300 | on grid | stub | fixed | 0.4 / 374 | 10.0 / 30 | 431 / 431 / 185 | 757 | 2 (1) / 14 / 114 | 350 / 650 | 28 (7) | 99.2 / 0.6 / 0.2 | 1: 32 | 65 / 61 | 0 / 0 | 4 / 0.2 |
| 32 | 50 | on grid | stub | baseline | 3.5 / 4 753 | 9.8 / 150 | 1 909 / 1 909 / 1 908 | 2 206 | 51 (17) / 74 / 2 378 | 336 / 400 | 93 (21) | 98.8 / 1.3 / 0 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 24 / 0.5 |
| 32 | 50 | on grid | stub | fixed | 1.2 / 1 099 | 9.9 / 150 | 511 / 511 / 240 | 742 | 27 (16) / 16 / 542 | 350 / 400 | 31 (7) | 98.7 / 1.3 / 0.0 | 1: 160 | 56 / 44 | 0 / 0 | 16 / 2.6 |
| 32 | 50 | +50ms | stub | baseline | 3.5 / 4 750 | 9.7 / 149 | 1 858 / 1 858 / 1 858 | 2 155 | 51 (16) / 87 / 3 040 | 336 / 400 | 89 (20) | 98.8 / 1.3 / 0 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 19 / 0.5 |
| 32 | 50 | +50ms | stub | fixed | 1.2 / 1 096 | 9.9 / 151 | 1 488 / 1 488 / 236 | 1 755 | 31 (17) / 35 / 1 133 | 340 / 400 | 70 (16) | 98.8 / 1.3 / 0 | 1: 128, 2: 32 | 56 / 44 | 0 / 0 | 15 / 2.5 |
| 32 | 300 | on grid | stub | baseline | 3.6 / 5 744 | 1.6 / 25 | 2 201 / 2 201 / 2 200 | 2 505 | 84 (16) / 593 / 16 714 | 333 / 650 | 105 (24) | 99.2 / 0.8 / 0.1 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 30 / 0.6 |
| 32 | 300 | on grid | stub | fixed | 0.9 / 1 033 | 10.0 / 150 | 1 589 / 1 589 / 241 | 1 986 | 41 (16) / 37 / 1 205 | 339 / 650 | 81 (19) | 99.2 / 0.8 / 0.1 | 1: 128, 2: 32 | 230 / 226 | 0 / 0 | 24 / 2.7 |
| 32 | 300 | +50ms | stub | baseline | 3.6 / 5 742 | 1.6 / 25 | 2 382 / 2 382 / 2 380 | 2 737 | 88 (16) / 598 / 16 856 | 331 / 650 | 111 (26) | 99.2 / 0.8 / 0.1 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 26 / 0.6 |
| 32 | 300 | +50ms | stub | fixed | 0.9 / 1 033 | 10.0 / 150 | 542 / 542 / 236 | 792 | 37 (18) / 19 / 602 | 349 / 650 | 30 (7) | 99.2 / 0.8 / 0.1 | 1: 160 | 230 / 225 | 0 / 0 | 24 / 2.7 |
| 32 | 2000 | on grid | stub | baseline | 3.7 / 5 921 | 0.2 / 4 | 4 859 / 4 859 / 4 857 | 5 148 | 317 (16) / 4046 / 111 324 | 306 / 2350 | 222 (51) | 99.8 / 0.2 / 0.0 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 99 / 0.7 |
| 32 | 2000 | on grid | stub | fixed | 0.9 / 1 021 | 10.0 / 150 | 1 690 / 1 690 / 1 689 | 2 087 | 51 (16) / 29 / 937 | 338 / 2350 | 83 (20) | 99.8 / 0.2 / 0.0 | 1: 128, 2: 32 | 230 / 230 | 0 / 0 | 60 / 2.8 |
| 32 | 2000 | +50ms | stub | baseline | 3.7 / 5 921 | 0.2 / 4 | 4 629 / 4 629 / 4 627 | 4 797 | 314 (17) / 4043 / 111 262 | 309 / 2350 | 206 (47) | 99.8 / 0.2 / 0 | 1: 128, 2: 32 | 120 / 0 | 0 / 0 | 61 / 0.7 |
| 32 | 2000 | +50ms | stub | fixed | 0.9 / 1 021 | 10.0 / 150 | 642 / 642 / 641 | 1 037 | 46 (16) / 18 / 562 | 348 / 2350 | 36 (9) | 99.8 / 0.2 / 0.0 | 1: 160 | 230 / 230 | 0 / 0 | 61 / 2.7 |
| 32 | 300 | on grid | ML-DSA | baseline | 74.8 / 9 433 | 1.6 / 25 | 2 373 / 2 373 / 2 372 | 2 688 | 2508 (16) / 596 / 17 723 | 332 / 650 | 112 (26) | 99.2 / 0.8 / 0.1 | 1: 128, 2: 32 | 120 / 0 | 0 / 0 | 98 / 1.1 |
| 32 | 300 | on grid | ML-DSA | fixed | 16.7 / 1 855 | 10.0 / 150 | 1 591 / 1 591 / 243 | 1 989 | 217 (16) / 37 / 1 204 | 339 / 650 | 81 (19) | 99.2 / 0.8 / 0.1 | 1: 128, 2: 32 | 230 / 226 | 0 / 0 | 63 / 2.9 |
| 190 | 300 | on grid | stub | baseline | 20.8 / 34 150 | 1.6 / 158 | 2 223 / 2 223 / 2 222 | 2 490 | 3005 (397) / 593 / 102 907 | 133 / 450 | 104 (24) | 99.0 / 0.9 / 0.1 | 1: 190, 2: 570 | 120 / 0 | 0 / 0 | 536 / 16.6 |
| 190 | 300 | on grid | stub | fixed | 4.1 / 5 233 | 10.0 / 941 | 1 576 / 1 576 / 218 | 1 890 | 1364 (392) / 36 / 7 117 | 139 / 450 | 76 (18) | 99.1 / 0.9 / 0 | 1: 570, 2: 190 | 306 / 294 | 0 / 0 | 112 / 37.5 |
| 190 | 300 | +50ms | stub | baseline | 20.8 / 34 134 | 1.6 / 158 | 2 174 / 2 174 / 2 174 | 2 432 | 2952 (413) / 593 / 103 229 | 132 / 450 | 100 (23) | 99.0 / 0.9 / 0.1 | 1: 380, 2: 380 | 120 / 0 | 0 / 0 | 412 / 16.8 |
| 190 | 300 | +50ms | stub | fixed B = 8 | 4.1 / 5 231 | 10.0 / 942 | 1 488 / 1 488 / 239 | 1 840 | 782 (393) / 34 / 6 688 | 139 / 450 | 71 (17) | 99.1 / 0.9 / 0 | 1: 570, 2: 190 | 8 / 4 | 0 / 0 | 76 / 33.1 |
| 190 | 150 | on grid | ML-DSA | fixed | 96.7 / 10 073 | 10.0 / 942 | 1 505 / 1 505 / 226 | 1 796 | 6836 (395) / 35 / 6 922 | 140 / 300 | 72 (17) | 98.7 / 1.3 / 0 | 1: 570, 2: 190 | 156 / 144 | 0 / 0 | 151 / 42.4 |
| 190 | 50 | on grid | ML-DSA | baseline | 337.6 / 44 450 | 9.8 / 947 | 1 726 / 1 726 / 1 726 | 2 098 | 24632 (1438) / 62 / 13 713 | 137 / 200 | 86 (20) | 98.0 / 2.0 / 0 | 1: 380, 2: 380 | 120 / 0 | 0 / 0 | 618 / 24.8 |

- **Resume** (first slot after the heal final everywhere): 0.22–0.24 s on
  the fixed schedule, ≈ the stall length's backlog time on the baseline
  (1.9–2.4 s at K ≤ 300), because the fixed schedule opens the slots after
  the heal at once while the baseline first finishes the backlog window by
  window (F vs B).
- **Payload recovery** (every node has every stalled slot): on the fixed
  schedule 0.51 s (K = 50) but 1.59 s (K = 300) and 1.69 s (K = 2 000) when
  the heal falls exactly on a slot deadline, against 1.49 / 0.54 / 0.64 s
  50 ms off the grid. The on-grid case is the backoff phase: every
  stalled slot's retransmission chain fires in phase at every node, so a
  heal on the grid is seen only at the next firing (D27, FS-17). Not
  investigated further here; the baseline is slower in every case
  (1.9–4.9 s).
- **Stall traffic** is one `RangeVote` per deadline to every peer (304
  msgs/s per node at n = 32) plus the per-slot messages of the slots that
  had proposals when the stall began (votes 437, path votes 81, `Finalized`
  53, Coda 79, `Status` 77 msgs/s), at any K (FS-17).

**The gate width B.** Stall traffic, recovery, paths and non-empty slots
are the same for every B from 8 to the proven value (records
`stall/n32-b<B>`, `n190/stall-b<B>`; heal on the slot grid):

| n | K | sig | B | stall Mbit/s / msgs/s per node | recovery (payload) ms | non-empty / slots |
|---|---|---|---|---|---|---|
| 32 | 300 | stub | 8 / 16 / 32 / 230 | 0.9 / 1 033 | 1 588–1 590 | 339 / 650 |
| 32 | 300 | ML-DSA | 8 / 230 | 16.7 / 1 855 | 1 593 / 1 591 | 339 / 650 |
| 190 | 300 | stub | 8 / 16 / 1 184 | 4.1 / 5 233 | 1 575–1 576 | 139 / 450 |
| 190 | 150 | ML-DSA | 8 / 1 184 | 96.7 / 10 073 | 1 502 / 1 505 | 139–140 / 300 |

Only the open instances and the memory they hold depend on B. B = 4 is
below the configuration rule B·τ ≥ lead + Δ at these parameters and loses
more proposals after a heal (FS-18).

### (b) The halting-gadget share in stall recovery

On both runtimes ≤ 0.1 % of node-slots finalize through the gadget in
S4 recovery at K ≤ 300 (one slot per node, the first after the heal).
The larger shares are fixed-schedule-specific (F) and have two sources:

1. **S5 cut-off (by design).** The cut-off nodes did not open the K
   slots they missed; they finalize them from served `Finalized` (f + 1
   matching: the gadget), then pull the payloads. So the gadget share is
   f/n × K/(slots measured): 3.8 % at K = 50 and 14.5 % at K = 300 (n = 32),
   13.3 % at n = 190, K = 100. On the baseline the same node-slots are not
   in the ledger at all (the gaps of (d)), so its 0 % gadget share is the
   absence of the slots, not a better path.
2. **S4 recovery.** At K ≤ 10 000 no node finalizes more than one slot
   through the gadget (0.0 %). At K = 36 000 with B = 8 one node finalizes
   816 backlog slots through it (0.1 %): a node finalizes a slot through
   the gadget when f + 1 matching `Finalized` reach it before n − f
   matching votes, and for the declined backlog both arrive in the burst
   after the heal. These slots are empty and there are no gaps.

Neither is catastrophic or a performance loss.

### Long stalls (n = 32)

| K | runtime | stall Mbit/s / msgs/s per node | stall sign / verify per node per s | recovery (payload) / header / resume ms | 1st on-time ms | catch-up: MB sent (DA) / sign / verify per node | non-empty / slots | lost ≤ 200 after heal (slots) | fast / coda / gadget % | Coda views | max open / Coda | gaps / payload-less | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 300 | baseline | 3.6 / 5 744 | 1.6 / 25 | 2 201 / 2 201 / 2 200 | 2 505 | 84 (16) / 593 / 16 714 | 333 / 650 | 105 (24) | 99.2 / 0.8 / 0.1 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 30 / 0.6 |
| 300 | fixed | 0.9 / 1 033 | 10.0 / 150 | 1 589 / 1 589 / 241 | 1 986 | 41 (16) / 37 / 1 205 | 339 / 650 | 81 (19) | 99.2 / 0.8 / 0.1 | 1: 128, 2: 32 | 230 / 226 | 0 / 0 | 24 / 2.7 |
| 2000 | baseline | 3.7 / 5 921 | 0.2 / 4 | 4 859 / 4 859 / 4 857 | 5 148 | 317 (16) / 4046 / 111 324 | 306 / 2350 | 222 (51) | 99.8 / 0.2 / 0.0 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 99 / 0.7 |
| 2000 | fixed | 0.9 / 1 021 | 10.0 / 150 | 1 690 / 1 690 / 1 689 | 2 087 | 51 (16) / 29 / 937 | 338 / 2350 | 83 (20) | 99.8 / 0.2 / 0.0 | 1: 128, 2: 32 | 230 / 230 | 0 / 0 | 60 / 2.8 |
| 10000 | baseline | 3.7 / 5 943 | 0.0 / 1 | – / – / – | – | 766 (16) / 10867 / 297 403 | 57 / 10150 | 0 (0) | 66.7 / 0.0 / 0.0 | 1: 128, 2: 32 | 113 / 0 | 8 / 0 | 278 / 0.6 |
| 10000 | baseline, 600 slots after the heal | 3.7 / 5 943 | 0.0 / 1 | 17 247 / 17 247 / 17 246 | 17 745 | 766 (16) / 10867 / 297 403 | 480 / 10650 | 774 (177) | 100.0 / 0.0 / 0.0 | 1: 128, 2: 32 | 120 / 0 | 0 / 0 | 256 / 0.9 |
| 10000 | fixed | 0.9 / 1 020 | 10.0 / 150 | 2 525 / 2 525 / 2 524 | 2 744 | 150 (16) / 53 / 1 428 | 130 / 10150 | 118 (28) | 99.9 / 0.0 / 0.0 | 1: 128, 2: 32 | 230 / 230 | 0 / 0 | 156 / 1.2 |
| 36000 | baseline | 3.7 / 5 947 | 0.0 / 0 | – / – / – | – | 758 (16) / 10723 / 292 846 | 57 / 36150 | 0 (0) | 18.5 / 0.0 / 0.0 | 1: 96, 2: 64 | 110 / 0 | 0 / 0 | 513 / 0.6 |
| 36000 | baseline, 1 200 slots after the heal | 3.7 / 5 947 | 0.0 / 0 | 58 074 / 58 074 / 58 073 | 59 386 | 758 (16) / 10723 / 292 846 | 665 / 37250 | 875 (200) | 100.0 / 0.0 / 0.0 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 770 / 1.3 |
| 36000 | fixed | 0.9 / 1 019 | 10.0 / 150 | 5 242 / 5 242 / 5 242 | 5 586 | 466 (16) / 133 / 2 545 | 103 / 36150 | 238 (55) | 100.0 / 0.0 / 0.0 | 1: 128, 2: 32 | 230 / 230 | 0 / 0 | 501 / 1.3 |

## A minority cut off (S5): (d) the baseline's cap-jump gaps

| n | K | heal | sig | runtime | cut-off Mbit/s / msgs/s per node (all nodes) | recovery (payload) / header ms | resume / 1st on-time ms | backlog (node, slot) missing (header-only) | gaps max / payload-less | catch-up: MB sent (DA) / time | cap jumps max | fast / coda / gadget % | max open / Coda | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 50 | on grid | stub | baseline | 4.8 / 3 698 | never / never | 243 / 243 | 480 (0) | 48 / 0 | 286 (140) / heal+5s 5 000 ms | 1 | 96.1 / 0 / 0.2 | 120 / 0 | 24 / 0.5 |
| 32 | 50 | on grid | stub | fixed (W default) | 2.7 / 1 053 | 520 / 520 | 196 / 196 | 0 (0) | 0 / 0 | 62 (55) / caught-up 780 ms | 0 | 96.2 / 0 / 3.8 | 55 / 0 | 16 / 2.8 |
| 32 | 50 | on grid | stub | fixed W = 512 | 2.7 / 1 053 | 520 / 520 | 196 / 196 | 0 (0) | 0 / 0 | 62 (55) / caught-up 780 ms | 0 | 96.2 / 0 / 3.8 | 55 / 0 | 15 / 2.8 |
| 32 | 50 | +50ms | stub | baseline | 4.8 / 3 689 | never / never | 239 / 239 | 490 (0) | 49 / 0 | 286 (139) / heal+5s 5 000 ms | 1 | 96.1 / 0 / 0.1 | 120 / 0 | 27 / 0.5 |
| 32 | 50 | +50ms | stub | fixed (W default) | 2.7 / 1 055 | 470 / 470 | 238 / 238 | 0 (0) | 0 / 0 | 62 (55) / caught-up 740 ms | 0 | 96.1 / 0 / 3.9 | 56 / 0 | 21 / 2.8 |
| 32 | 300 | on grid | stub | baseline | 4.7 / 4 072 | never / never | 244 / 244 | 2990 (0) | 299 / 0 | 287 (139) / heal+5s 5 000 ms | 1 | 85.6 / 0 / 0.0 | 120 / 0 | 33 / 0.6 |
| 32 | 300 | on grid | stub | fixed (W default) | 2.6 / 1 055 | 329 / 329 | 243 / 243 | 0 (0) | 0 / 0 | 331 (307) / caught-up 620 ms | 0 | 85.5 / 0 / 14.5 | 230 / 0 | 31 / 4.3 |
| 32 | 300 | on grid | stub | fixed W = 512 | 2.6 / 1 055 | 329 / 329 | 243 / 243 | 0 (0) | 0 / 0 | 331 (307) / caught-up 620 ms | 0 | 85.5 / 0 / 14.5 | 230 / 0 | 24 / 4.3 |
| 32 | 300 | +50ms | stub | baseline | 4.7 / 4 070 | never / never | 239 / 239 | 2990 (0) | 299 / 0 | 288 (140) / heal+5s 5 000 ms | 1 | 85.6 / 0 / 0.0 | 120 / 0 | 30 / 0.6 |
| 32 | 300 | +50ms | stub | fixed (W default) | 2.6 / 1 055 | 279 / 279 | 294 / 294 | 0 (0) | 0 / 0 | 328 (306) / caught-up 580 ms | 0 | 85.5 / 0 / 14.5 | 230 / 0 | 33 / 4.3 |
| 32 | 2000 | on grid | stub | baseline | 4.7 / 4 150 | never / never | 242 / 242 | 19990 (0) | 1999 / 0 | 284 (140) / heal+5s 5 000 ms | 1 | 73.4 / 0 / 0.0 | 120 / 0 | 86 / 0.6 |
| 32 | 2000 | on grid | stub | fixed (W default) | 2.6 / 1 055 | 782 / 782 | 444 / 778 | 0 (0) | 0 / 0 | 2306 (2159) / caught-up 1 260 ms | 0 | 73.3 / 0 / 26.7 | 230 / 0 | 143 / 13.7 |
| 32 | 2000 | on grid | stub | fixed W = 512 | 2.6 / 1 055 | 2 165 / 2 165 | 1 784 / 2 165 | 0 (0) | 0 / 0 | 2273 (2104) / caught-up 2 300 ms | 0 | 73.1 / 0 / 26.9 | 230 / 0 | 132 / 13.0 |
| 32 | 2000 | +50ms | stub | baseline | 4.7 / 4 150 | never / never | 240 / 240 | 19990 (0) | 1999 / 0 | 283 (139) / heal+5s 5 000 ms | 1 | 73.4 / 0 / 0.0 | 120 / 0 | 86 / 0.6 |
| 32 | 2000 | +50ms | stub | fixed (W default) | 2.6 / 1 055 | 732 / 732 | 394 / 679 | 0 (0) | 0 / 0 | 2325 (2165) / caught-up 1 240 ms | 0 | 73.3 / 0 / 26.7 | 230 / 0 | 136 / 13.7 |
| 32 | 300 | on grid | ML-DSA | baseline | 35.1 / 5 649 | never / never | 244 / 244 | 2990 (0) | 299 / 0 | 811 (138) / heal+5s 5 000 ms | 1 | 85.6 / 0 / 0.0 | 120 / 0 | 78 / 0.6 |
| 32 | 300 | on grid | ML-DSA | fixed (W default) | 15.5 / 1 723 | 328 / 328 | 244 / 244 | 0 (0) | 0 / 0 | 369 (308) / caught-up 620 ms | 0 | 85.5 / 0 / 14.5 | 230 / 0 | 65 / 4.3 |
| 190 | 100 | on grid | stub | baseline | 16.2 / 23 181 | never / never | 249 / 249 | 6237 (0) | 99 / 0 | 6045 (932) / heal+5s 5 000 ms | 1 | 86.7 / 0 / 0.1 | 120 / 0 | 327 / 13.6 |
| 190 | 100 | on grid | stub | fixed (W default) | 5.5 / 5 590 | 336 / 336 | 248 / 248 | 0 (0) | 0 / 0 | 1723 (1459) / caught-up 540 ms | 0 | 86.7 / 0 / 13.3 | 105 / 0 | 57 / 46.6 |

Confirmed: the baseline's 10 cut-off nodes (n = 32) each keep a permanent
hole of 48 of 50, 299 of 300 and 1 999 of 2 000 slots after one cap jump
(on or off the grid, stub or ML-DSA; 99 of 100 for each of 63 nodes at
n = 190): the jump closes every slot below the new cap without finalizing
it, the repeater holds only the last 50 certificates and there is no state
sync (B, I-2; catastrophic for those nodes' ledgers, not for safety). The fixed
schedule has none: 0 gaps, 0 payload-less slots, full recovery 0.33 s
(K = 300) to 0.52 s (K = 50) and 0.78 s (K = 2 000) after the heal, with
W = 512 the same up to K = 300 (2.17 s at K = 2 000, where the backlog
exceeds W). The cut-off phase costs 2.6 Mbit/s per node at any K.
Its price is memory and catch-up traffic (13.3–13.8 GB simulator peak for
the n = 32 K ≤ 2 000 runs against 0.6 GB, F).

## Restart and late join (S8)

| n | scenario | runtime | recovery (payload) / header ms | resume / 1st on-time ms | missing (node, slot) / gaps | catch-up MB (DA) | lost ≤ 200 after boot (slots) | opened late / closed uncompleted / cap jumps (max) | fast / coda / gadget % |
|---|---|---|---|---|---|---|---|---|---|
| 32 | restart | baseline | never / never | 106 / 106 | 29 / 29 | – | 35 (35) | 101 / 130 / 1 | 99.8 / 0 / 0.0 |
| 32 | restart | fixed | 106 / 106 | 106 / 106 | 0 / 0 | – | 0 (0) | 0 / 0 / 0 | 99.7 / 0 / 0.3 |
| 32 | late-join | baseline | never / never | 106 / 348 | 99 / 99 | – | 0 (0) | 101 / 99 / 1 | 99.2 / 0 / 0.0 |
| 32 | late-join | fixed | 73 / 73 | 43 / 43 | 0 / 0 | – | 0 (0) | 0 / 0 / 0 | 99.2 / 0 / 0.8 |
| 32 | restart+50ms | baseline | never / never | 157 / 157 | 28 / 28 | – | 35 (35) | 102 / 129 / 1 | 99.8 / 0 / 0.0 |
| 32 | restart+50ms | fixed | 73 / 73 | 156 / 156 | 0 / 0 | – | 0 (0) | 0 / 0 / 0 | 99.7 / 0 / 0.3 |
| 32 | late-join+50ms | baseline | never / never | 157 / 299 | 100 / 100 | – | 0 (0) | 102 / 100 / 1 | 99.2 / 0 / 0.0 |
| 32 | late-join+50ms | fixed | 73 / 73 | 93 / 93 | 0 / 0 | – | 0 (0) | 0 / 0 / 0 | 99.2 / 0 / 0.8 |
| 190 | restart | baseline | never / never | 128 / 561 | 28 / 28 | – | 0 (0) | 102 / 129 / 1 | 99.9 / 0 / 0.0 |
| 190 | restart | fixed | 72 / 72 | 67 / 67 | 0 / 0 | – | 0 (0) | 0 / 0 / 0 | 99.9 / 0 / 0.1 |
| 190 | late-join | baseline | never / never | 127 / 362 | 99 / 99 | – | 0 (0) | 101 / 99 / 1 | 99.7 / 0 / 0.0 |
| 190 | late-join | fixed | 72 / 72 | 66 / 66 | 0 / 0 | – | 0 (0) | 0 / 0 / 0 | 99.7 / 0 / 0.3 |

The baseline's rebooted node jumps and keeps 28–29 (restart) or 99 (late
join) missing slots (B); the fixed schedule's node treats the slots that
may have started before its boot as passive, learns them from `Finalized`
and is complete 0.07–0.11 s after boot (F).

## Sensitivity (n = 190)

| variant | runtime | lat p50 / p90 / p99 / max ms | fast / coda / gadget % | lanes committed / occupied | Mbit/s per node | msgs/s per node | on time (4Δ) | non-empty |
|---|---|---|---|---|---|---|---|---|
| default (Δ 200, eu_na_heavy, 1 Gbit/s) | baseline | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 23.3 | 18 935 | 100 / 100 | 100 |
| default (Δ 200, eu_na_heavy, 1 Gbit/s) | fixed | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 12.4 | 6 501 | 100 / 100 | 100 |
| Δ = 150 ms | baseline | 55 / 112 / 161 / 164 | 100.0 / 0 / 0 | 361 / 361 | 30.6 | 25 106 | 100 / 100 | 100 |
| Δ = 150 ms | fixed | 55 / 112 / 161 / 164 | 100.0 / 0 / 0 | 361 / 361 | 16.4 | 9 342 | 100 / 100 | 100 |
| illustrative weights (27 % edge) | baseline | 51 / 85 / 111 / 115 | 100.0 / 0 / 0 | 361 / 361 | 27.1 | 21 763 | 100 / 100 | 100 |
| illustrative weights (27 % edge) | fixed | 51 / 85 / 111 / 114 | 100.0 / 0 / 0 | 361 / 361 | 16.2 | 9 280 | 100 / 100 | 100 |
| default, ML-DSA | baseline | 14 / 67 / 118 / 120 | 100.0 / 0 / 0 | 361 / 361 | 102.5 | 23 007 | 100 / 100 | 100 |
| default, ML-DSA | fixed | 14 / 67 / 118 / 121 | 100.0 / 0 / 0 | 361 / 361 | 91.6 | 10 591 | 100 / 100 | 100 |
| uplink 200 Mbit/s, ML-DSA | baseline | 114 / 188 / 270 / 374 | 99.1 / 0 / 0.9 | 361 / 361 | 164.4 | 29 798 | 100 / 100 | 100 |
| uplink 200 Mbit/s, ML-DSA | fixed | 113 / 183 / 253 / 376 | 100.0 / 0 / 0.0 | 360 / 361 | 151.4 | 17 218 | 100 / 100 | 100 |
| uplink 100 Mbit/s, ML-DSA | baseline | no record: exceeded the memory cap (uplink overload) |  |  |  |  |  |  |
| uplink 100 Mbit/s, ML-DSA | fixed | no record: exceeded the memory cap (uplink overload) |  |  |  |  |  |  |

**Narrow uplinks with ML-DSA (G).** Both runtimes behave alike: at 200
Mbit/s per validator the uplinks queue (p99 270 ms baseline, 253 ms fixed,
against 118 / 121 ms at 1 Gbit/s) and traffic rises to 164 / 151 Mbit/s,
because slots that stay open past their deadline retransmit their votes
every Δ. At 100 Mbit/s neither run finished: the offered load (votes and
path votes alone are 85.6 Mbit/s of payload at n = 190) plus headers and
those retransmissions exceeds the link, the queues grow without bound and
the simulation passed its memory cap (24 GiB baseline, 40 GiB fixed)
within 90 s of wall time. The fixed schedule's lower steady-state traffic
(no repeater) does not save it. ML-DSA at n = 190 needs well over 100
Mbit/s of upstream per validator on either runtime.

## Memory

Peak memory of one simulation process (all n nodes plus the simulator;
maximum resident set size for the first, uncapped batch of n = 190 runs
(S1, S3, S5–S8 and the stub S4 runs); the cgroup's `memory.peak` for every later run,
each confined to a cap of 24 GiB by default and up to 48 GiB).

| run | baseline | fixed | why |
|---|---|---|---|
| S1 n = 32, 320 slots | 0.5 GB | 2.2 GB (0.45 GB with B = 8, W = retention = 16) | F: finalized slots kept for serving |
| S1 n = 190, 120 slots | 13.4 GB | 24.1 GB (12.8 GB with W = retention = 16) | F: same |
| S5 n = 32, K = 50/300/2 000 | 0.6 GB | 13.3–13.8 GB | F: the catch-up of 10 nodes × 2 000 slots is retained |
| S5 n = 190, K = 100 | 13.6 GB | 46.7 GB | F |
| S8 n = 190 | 14.0 GB | 53.8 GB | F |
| S4 n = 190, K = 300, stub | 16.6 GB | 37.5 GB | F |
| S4 n = 190, ML-DSA | K = 50: 25.5 GB (K = 150 > 24 GiB) | K = 150: 42.4 GB | G: post-heal retransmission burst (baseline: 120 open instances) |
| S1 n = 190, ML-DSA, 100 Mbit/s uplinks | > 24 GiB | > 40 GiB | G: uplink overload |

The fixed runtime keeps every finalized slot (its `Finalized` set, its
votes' outcome and the DA chunks of its lanes, FS-23) up to
`finalized_retention` = max(W, 4 096) slots, so a peer can catch up through
it. The runs here are shorter than 4 096 slots, so its memory grows
linearly with the slots run: ≈ 0.17 MB per node and slot at n = 32 and
≈ 0.5 MB at n = 190, with this suite's small payloads (5 lanes of at most
2 000 bytes). Extrapolated to the full retention: ≈ 0.7 GB per node at
n = 32 and ≈ 2 GB at n = 190, plus 4.3 × the committed payload per slot
(FS-23: ≈ 1.8 GB at 100 KB per slot). That is a configurable cost of the
proposal (F, degraded, not catastrophic: `finalized_retention` trades
catch-up depth for memory); the baseline holds a 120-slot window and pays
with ledger gaps instead. The per-node growth during a stall is not
different in kind: the B open slots plus the declined backlog (all-⊥ votes,
small) are retained the same way. The ML-DSA peaks after a heal are
simulator-held send queues (≈ 60–130 MB per node), general to both
runtimes and bounded by the number of open instances (120 baseline, B
fixed).

## Where the comparison is unfair

- **The baseline's traffic is inflated** by the Finalized repeater (57 %
  of its steady-state bytes at n = 190, stub). Most of the steady-state
  saving of the fixed schedule is that, not the schedule.
- **Real ACS is not measured.** The baseline has no ACS at all: its
  windows open on a timer. A production Cadence conductor would add ACS
  messages and latency per window; the fixed schedule removes the need for
  it. The comparison therefore understates the baseline's cost and its
  recovery latency after a stall.
- **The baseline's recovery is flattered** where it skips slots (S5, S8)
  and **penalised** where its window cadence limits catch-up (K ≥ 2 000).
- **Simulator memory is not node memory.** Peaks are for all n nodes plus
  the simulator; per-node figures are derived by subtraction.

## Raw data

`docs/pq-eval-data/fixed-schedule/`, laid out like the baseline's
directory (`monad-pq-node/tests/eval/compare.py` diffs the two). Besides
the scenario directories: `stall/n32-b<B>` and `n190/stall-b<B>` (gate
width set by hand; `stall/n32` and `n190/stall` run the proven B),
`cutoff/n32-w512` (serve window 512), `long/n32-b8`, `investigate/s6-low`
(S6 with validators 0..f mute, (a)), `investigate/skew0` (clock offsets 0),
and `investigate/mem-*` (S1 for the memory figures: `mem-default` and
`mem-b8` at n = 32, `mem-ret16` and `mem-ret16-n190` with B = 8 and
W = retention = 16). Runs with no record (the 100 Mbit/s uplink at n = 190)
are listed under Sensitivity. The S1, S3 and S8 records agree field for
field, apart from wall time and memory, with re-runs of the code at the
head (S8 at n = 190 compared over 50 slots after the boot: with 100 it
exceeds a 48 GiB memory cap).

## Not covered

Real ACS; CPU time of signatures as latency (counted, not charged);
downlink capacity; bursty loss and route changes; f consecutive faulty
Coda leaders at n = 190; stall recovery at n = 190 beyond K = 300 (stub) and
K = 150 (ML-DSA).
