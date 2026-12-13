# Release Checklist

This is the evidence list for the gates in `docs/implementation-plan.md`. A checked
gate means the evidence exists in this repository and runs; it does not mean the
deployment has been reviewed for real funds.

| Gate | Status | Evidence |
| --- | --- | --- |
| No open correctness failure in `docs/failure-matrix.md` | Partial | F01-F10, F12-F16 have automated coverage; F17/F18-F23 remain design/partial coverage. |
| Every P0 scenario implemented and green at its milestone | Partial | 94 examples cover B, C, D, O and R subsets; R01-R08 and some D cases remain. |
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
