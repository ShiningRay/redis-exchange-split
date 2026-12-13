# Failure Matrix Coverage

Maps every row of `docs/failure-matrix.md` to the automated evidence that exists
today. "Covered" means a green RSpec example exercises the behaviour on real Redis
instances (or real disposable `redis-server` processes). It does not claim that a
production failover drill has been performed.

| ID | Evidence | Status |
| --- | --- | --- |
| F01 | `spec/integration/account_spec.rb` reserve replay | Covered |
| F02 | `spec/integration/account_spec.rb`, `limit_matching_spec.rb` B08 | Covered |
| F03 | `spec/integration/epoch_recovery_spec.rb` C01 | Covered |
| F04 | `spec/integration/epoch_recovery_spec.rb` C03, `settlement_worker_spec.rb` D03 | Covered |
| F05 | `spec/integration/account_spec.rb` B02 | Covered |
| F06 | `spec/integration/limit_matching_spec.rb` B06, `failure_injection_spec.rb` C05 | Covered |
| F07 | `spec/integration/settlement_worker_spec.rb` C06, `restart_durability_spec.rb` D04 | Covered |
| F08 | `spec/integration/settlement_worker_spec.rb` D05 | Covered |
| F09 | `spec/integration/settlement_worker_spec.rb` D06/D08 | Covered |
| F10 | `spec/integration/settlement_worker_spec.rb` O05 | Covered |
| F11 | `spec/integration/settlement_worker_spec.rb` O04 | Covered |
| F12 | `spec/integration/cancel_match_race_spec.rb` | Covered |
| F13 | `spec/integration/limit_matching_spec.rb` B12, `settlement_worker_spec.rb` C07 | Covered |
| F14 | `spec/integration/outbox_gc_spec.rb` | Covered |
| F15 | `spec/integration/epoch_recovery_spec.rb` R05 | Covered |
| F16 | `spec/integration/account_spec.rb` payload mismatch | Covered |
| F17 | `spec/integration/reconciliation_spec.rb` pending watermark | Covered |
| F18 | `spec/integration/restart_durability_spec.rb` R01 + `strict_recovery_spec.rb` journal restore | Covered (baseline halt, strict outbox restore) |
| F19 | `spec/integration/restart_durability_spec.rb` R02, `strict_recovery_spec.rb` hold loss | Baseline covered; strict account checkpoint restore is **not implemented** |
| F20 | `spec/integration/strict_recovery_spec.rb` settlement loss | Baseline halt covered; strict replay-after-restore is **not implemented** |
| F21 | `spec/integration/strict_recovery_spec.rb` orphan settlement | Baseline detection covered; strict match rebuild is **not implemented** |
| F22 | `spec/integration/epoch_recovery_spec.rb` R05 | Fencing covered; real dual-primary split brain not drilled |
| F23 | `spec/integration/strict_journal_spec.rb` | Covered |
| F24 | `spec/integration/limit_matching_spec.rb` B04/F25, differential specs | Covered |
| F25 | `spec/integration/limit_matching_spec.rb` F25 | Covered |
| F26 | `spec/integration/limit_matching_spec.rb` B10 | Covered |
| F27 | `spec/integration/limit_matching_spec.rb` B11 | Covered |
| F28 | `spec/integration/market_orders_spec.rb` | Covered |
| F29 | `spec/integration/limit_matching_spec.rb` B04 | Covered |
| F30 | `spec/integration/limit_matching_spec.rb` B06 | Covered |

## Open Items For the Strict Profile

- Account checkpoint capture/restore and replay of journal batches after restore.
- Matching-side book/intent rebuild from journal evidence.
- A real dual-primary split-brain drill.

These are the remaining blockers for the "no open correctness failure" release gate.
