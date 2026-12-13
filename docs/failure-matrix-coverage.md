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
| F19 | `restart_durability_spec.rb` R02, `checkpoint_recovery_spec.rb`, `strict_recovery_spec.rb` hold loss | Covered (strict account checkpoint restore + hold replay) |
| F20 | `checkpoint_recovery_spec.rb`, `strict_recovery_spec.rb` settlement loss | Covered (restore + rewind + replay) |
| F21 | `checkpoint_recovery_spec.rb` F21, `strict_recovery_spec.rb` orphan settlement | Covered (checkpoint restore + ordered journal command replay) |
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

- A live dual-primary split-brain drill. Fencing is covered by automated tests; the
  drill itself is an operational exercise.
- External deposits/withdrawals made after a checkpoint are not journaled and are
  lost by a full checkpoint restore. Quiesce external balance mutations before
  capturing a checkpoint, or re-apply them manually.

No failure-matrix row is open in automated coverage. These two items are deployment
review prerequisites, not protocol bugs.
