# redis-exchange-split

`redis-exchange-split` is a planned Ruby gem for running order matching and account balances in two separate Redis instances without pretending that those instances form one atomic transaction.

The project uses:

- persistent account-side holds before matching;
- a matching-side **simulate -> plan -> commit** pipeline;
- an uncapped settlement outbox with explicit archival and acknowledgement watermarks;
- account-side atomic, idempotent settlement of balances, holds, fees, and ledger entries;
- a dedicated pending-first settlement worker and explicit recovery states.

> **Status:** architecture and gem scaffold only. No matching or settlement implementation is available yet. Do not use this repository for real funds.

## Design Documents

- [Proposal](docs/proposal.md): goals, scope, alternatives, and the decision to create a separate gem.
- [Architecture](docs/architecture.md): component ownership, key schema, protocols, API, and durability model.
- [Implementation Plan](docs/implementation-plan.md): ordered milestones and release gates.
- [Failure Matrix](docs/failure-matrix.md): crash windows, recovery behavior, and required fault-injection tests.
- [Test Scenarios](docs/test-scenarios.md): concrete fixtures and 46 boundary, abort, downtime, rollback, and ordering scenarios for future RSpec code.

## Relationship to redis-exchange

The original `redis-exchange` gem remains a single-Redis engine and is not modified. This new gem borrows its public API shape and numeric/fee conventions where safe, but it is not a drop-in replacement:

- old gem versions cannot participate in the split protocol;
- uncapped MARKET BUY orders are rejected in the initial implementation;
- settlement timeouts expose a recoverable pending state;
- hold accounting and settlement visibility differ from the legacy ledger timing.

The original gem is intended for differential/contract testing only, not as a runtime dependency.

## Development

Ruby >= 3.2 and Redis >= 6.2 are planned targets. The current scaffold has no Redis integration tests yet.

```bash
bundle install
bundle exec rspec
bundle exec rubocop
gem build redis-exchange-split.gemspec
```

## License

MIT
