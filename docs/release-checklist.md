# Release Checklist

This is the evidence list for the gates in `docs/implementation-plan.md`. A checked
gate means the evidence exists in this repository and runs; it does not mean the
deployment has been reviewed for real funds.

| Gate | Status | Evidence |
| --- | --- | --- |
| No open correctness failure in `docs/failure-matrix.md` | Yes | Every row F01-F30 has automated coverage, including epoch fencing, real process restart/data loss, strict account checkpoint restore, and ordered matching rebuild. A live dual-primary drill and post-checkpoint external wallet mutations remain deployment review items. See `docs/failure-matrix-coverage.md`. |
| Every P0 scenario implemented and green at its milestone | Yes | 121 examples; C02/C05/C06, D02-D10, O01-O08, R01-R07 have explicit green coverage. R08 is P1 and remains manual. |
| No red, skipped, or silently excluded recovery test | Yes | `bundle exec rspec`; no `skip`/`pending` in the suite. |
| No negative balances, duplicate ledger effects, unexplained holds, or unsafe GC in soak | Yes | `spec/differential/soak_spec.rb`, `spec/integration/outbox_gc_spec.rb`. |
| Legacy differential results match for supported behaviour | Yes | `spec/differential/legacy_comparison_spec.rb` (requires sibling checkout). |
| Baseline vs strict limitations documented and enforced | Yes | `docs/runbook.md`, `strict_journal` requires a journal; config raises otherwise. |
| Fresh clone install, test, build, recovery rehearsal | Verified locally | `bundle install --local`, `bundle exec rspec`, `bundle exec rubocop`, `gem build`, `script/reconcile.rb`. |

## Before Any Real-Funds Review

1. Complete the R-series rollback/failover tests and the remaining D-series downtime
   cases with real instance restarts.
2. Run the migration rehearsal against a production-sized snapshot.
3. Run the soak with the production configuration and record the benchmark.
4. Review the failure matrix line by line and attach a test or a documented manual
   procedure to every row.
5. Remove the pre-release version and the README warning only after that review.
