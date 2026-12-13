# Repository Guidelines

## Status

This repository is at the design and scaffold stage. Do not use it for real funds until the implementation plan's release gates are complete.

## Architecture Invariants

- Matching and account state live in different Redis instances. Never claim cross-instance atomicity.
- Account balances, holds, ledger entries, fees, and settlement deduplication records share one account-side Lua commit.
- Matching uses simulate -> plan -> commit. The commit phase must not contain business-failure returns.
- Every accepted mutation has a persistent business identifier and request hash. Timeout alone never releases a hold.
- Settlement is at-least-once delivery with exactly-once financial effect. It must process pending entries before new entries.
- Never cap or trim a settlement outbox before durable archival and the relevant acknowledgement watermark.
- Existing single-Redis audit/fix logic must not run against only one side of the split architecture.

## Development Rules

- Document every Redis key in `docs/architecture.md` before adding it to Ruby or Lua.
- Keep all money values as scaled integer strings. No floating-point money math.
- Preserve price-time priority, receive-side fees, and the existing BUY negative-score book convention.
- Use two disposable Redis databases for integration specs. Never default to a production URL.
- Add regression coverage for duplicate delivery, crashes on both sides of settlement/ACK, cancel-vs-match ordering, and failover arbitration.
- When implementing a scenario from `docs/test-scenarios.md`, keep its ID in the spec description and assert the listed post-recovery invariants.
- Keep the original `redis-exchange` repository unchanged. Compatibility is provided by this gem's public API, not by monkey patches.

## Verification

```bash
bundle install
bundle exec rspec
bundle exec rubocop
gem build redis-exchange-split.gemspec
```
