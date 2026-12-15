# redis-exchange-split

`redis-exchange-split` is a Ruby gem for running order matching and account balances in two separate Redis instances without pretending that those instances form one atomic transaction.

The project uses:

- persistent account-side holds before matching;
- a matching-side **simulate -> plan -> commit** pipeline;
- an uncapped settlement outbox with explicit archival and acknowledgement watermarks;
- account-side atomic, idempotent settlement of balances, holds, fees, and ledger entries;
- a dedicated pending-first settlement worker and explicit recovery states.

> **Status:** pre-release. LIMIT and MARKET matching, account holds, atomic settlement, cancellation, the settlement worker, epoch fencing, recovery arbitration, safe outbox GC, strict PostgreSQL journaling, reconciliation, and live legacy-data upgrade tooling are implemented and covered by real two-Redis integration, differential, soak, and process-restart specs. CI runs on Ruby 3.4 and 4.0. Do not use this repository for real funds; the remaining deployment review items are listed in `docs/release-checklist.md`.

## Design Documents

- [Proposal](docs/proposal.md): goals, scope, alternatives, and the decision to create a separate gem.
- [Architecture](docs/architecture.md): component ownership, key schema, protocols, API, and durability model.
- [Implementation Plan](docs/implementation-plan.md): ordered milestones and release gates.
- [Failure Matrix](docs/failure-matrix.md): crash windows, recovery behavior, and required fault-injection tests.
- [Test Scenarios](docs/test-scenarios.md): concrete fixtures and 46 boundary, abort, downtime, rollback, and ordering scenarios for future RSpec code.

## Relationship to redis-exchange

Runtime compatibility with the legacy gem is **not a goal**. The supported upgrade path for existing data is the migration toolchain: `script/export_legacy.rb` reads a quiesced legacy Redis and `script/migrate_legacy.rb` plans, applies, and verifies a multi-symbol snapshot into two empty split Redis databases. See [docs/runbook.md](docs/runbook.md) for the cutover procedure.

The original `redis-exchange` gem remains a single-Redis engine and is not modified. This new gem borrows its public API shape and numeric/fee conventions where safe, but it is not a drop-in replacement:

- old gem versions cannot participate in the split protocol;
- uncapped MARKET BUY orders are rejected in the initial implementation;
- settlement timeouts expose a recoverable pending state;
- hold accounting and settlement visibility differ from the legacy ledger timing.

The original gem is intended for differential/contract testing only, not as a runtime dependency.

## Implemented so far

- `RedisExchange::Split::Client` with separate matching and account connections;
- `declare_intent` -> `reserve_hold` -> `match_order` -> settlement worker protocol;
- simulate -> plan -> commit matching for LIMIT orders, including BUY negative scores,
  FIFO queues, partial fills, receive-side fees, dust release, and resting orders;
- idempotent `reserve_hold.lua` and `settle_event.lua` with payload hashes, per-hold
  sequences, batch progress, and contiguous settled/ACK watermarks;
- MARKET SELL and capped MARKET BUY with all-or-nothing liquidity semantics;
- cancellation serialized against matching;
- epoch fencing, recovery arbitration, and `RECOVERY_REQUIRED` halts;
- outbox GC that requires both the archive and ACK watermarks;
- reconciliation at a declared watermark;
- live legacy export (`script/export_legacy.rb`) and multi-symbol migration with FIFO queues,
  exact holds, user fees, ticker/ledger state, and terminal-order tombstone preservation
  (`script/migrate_legacy.rb`);
- an optional strict PostgreSQL journal with idempotent append, outbox restore, account checkpoint restore, and ordered matching rebuild;
- real-Redis specs covering B01, B02, B04, B05, B06, B07, B08, B09, B10, B11, B12,
  plus duplicate delivery, payload mismatch, and out-of-order rejection.

## Development

Ruby >= 3.2 and Redis >= 6.2 are required. Integration specs use two disposable
Redis databases (default `/14` and `/15`), and strict-journal specs use a local
PostgreSQL database (`SPLIT_TEST_PG_URL`, default `postgres:///redis_exchange_split_test`).

```bash
bundle install
bundle exec rspec
bundle exec rubocop
gem build redis-exchange-split.gemspec
```

Operational procedures live in [docs/runbook.md](docs/runbook.md).

## License

MIT
