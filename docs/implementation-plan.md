# Implementation Plan

## Planning Rules

- Work is ordered by correctness dependencies, not by API convenience.
- Every milestone keeps the previous test suite green and adds its own failure-path coverage.
- No milestone claims production readiness until the recovery and reconciliation gates are complete.
- New Redis keys are added to `docs/architecture.md` before implementation.
- The original `redis-exchange` repository is never edited as part of this plan.

## M0 — Repository and Protocol Baseline

- [x] Create the independent gem and repository layout.
- [x] Record the proposal, ownership model, consistency contract, and compatibility boundary.
- [x] Define the failure matrix and milestone release gates.
- [x] Verify scaffold specs, lint, and gem packaging.

**Exit:** the gem builds, the docs contain no single-Redis atomicity assumption, and all protocol terms have one meaning across documents.

## M1 — Public Contracts and Two-Redis Test Harness

### Implementation

- [x] Add `RedisExchange::Split::Client` construction with separate `matching_redis` and `account_redis` connections.
- [x] Add immutable request/result value objects, canonical request hashing, error codes, and monotonic timeout handling.
- [x] Add the Lua loader with `SCRIPT LOAD`, `EVALSHA`, and `NOSCRIPT` reload.
- [x] Add configuration seed/version APIs and scale validation.
- [x] Add independent matching/account Redis spec factories with flush safety guards.
- [x] Add deterministic IDs and clock controls for tests.
- [x] Implement the named fault points, state snapshots, invariant checker, and test-owned Redis lifecycle controls defined in `docs/test-scenarios.md`.

### Tests

- [x] Same request produces the same hash across processes.
- [x] Same `order_id` with changed amount/price/side fails with `REQUEST_HASH_MISMATCH`.
- [x] Test setup refuses non-disposable Redis targets by default.
- [x] Lua reload works after `SCRIPT FLUSH` on either instance.

**Exit:** public contracts are executable and both Redis connections are independently testable.

## M2 — Account Holds and Atomic Settlement

### Implementation

- [x] Add `reserve_hold.lua` with available-to-reserved movement, hold creation, ledger entry, and persistent first-response replay.
- [x] Add `settle_event.lua` for trade, dust release, unused-hold release, and cancellation release events.
- [x] Add per-hold sequence validation, batch progress, contiguous settled watermarks, and final order settlement results.
- [x] Add persistent event payload hashes and mismatch handling.
- [x] Add account-side balance operations for deposits/withdrawals without allowing withdrawal of held funds.

### Tests

- [x] Insufficient funds create neither hold nor ledger entry.
- [x] Replaying reserve/settlement returns the original response and changes no state twice.
- [x] Replaying an event ID with a different payload halts with `SETTLEMENT_PAYLOAD_MISMATCH`.
- [x] All trade legs, fees, ledger post-balances, and hold changes commit together.
- [x] Out-of-order hold events fail without changing balances.
- [x] Negative available/reserved balances are rejected in every path.

**Exit:** account-side financial effects are idempotent and explainable without any matching implementation.

## M3 — LIMIT Matching with Simulate -> Plan -> Commit

### Implementation

- [x] Add `declare_intent.lua`, `mark_intent_reserved.lua`, and `abort_intent.lua`.
- [x] Implement a pure Ruby matching reference model for differential tests.
- [x] Implement `match_order.lua` with separate simulation, complete plan generation, and a non-business-failing commit phase.
- [x] Preserve BUY negative scores, FIFO queues, partial fills, receive-side fees, scale conversion, dust, and terminal order behavior.
- [x] Emit complete batched trade/release events and outbox indexes atomically with book changes.
- [x] Add `PRICE_CAP_REQUIRED` for uncapped MARKET BUY; other MARKET types remain disabled until M5.

### Tests

- [x] No Redis writes occur when simulation/plan validation returns a business error.
- [x] Every accepted match produces a complete event batch in the same commit as the book update.
- [x] Differential tests against legacy `redis-exchange` cover prices, partial fills, FIFO, fees, dust, and scale boundaries.
- [x] Reusing an intent returns its original match result without a second match.
- [x] An aborted intent can never be matched later.

**Exit:** LIMIT order books cannot become changed without a complete corresponding outbox batch inside the matching domain.

## M4 — Settlement Worker, Public Client, and Cancellation

### Implementation

- [x] Add per-symbol `SettlementWorker` with own-PEL-first processing, idle claiming, ordered new reads, and ACK after account commit.
- [x] Add batch completion and `split:order_settlement` final results.
- [x] Add synchronous waiting and explicit `PENDING_SETTLEMENT` timeout responses.
- [x] Implement stable cancellation commands and match/cancel serialization with per-hold sequencing.
- [x] Add backpressure, lag/age metrics, structured logs, and graceful shutdown.
- [x] Add safe outbox GC based on archival and contiguous ACK watermarks, not stream length pressure.

### Tests

- [x] Crashes before/after account commit and before/after ACK recover without duplicate financial effects.
- [x] A worker with a failing pending event cannot skip ahead and settle later events for the same hold.
- [x] Cancel-versus-match races yield exactly one legal sequence of trade/release events.
- [x] Sync responses return only after the required settlement result is visible.
- [x] A sync timeout is queryable and retryable under the original order ID.
- [x] Unsettled outbox entries cannot be trimmed.

**Exit:** the supported LIMIT and cancellation flow works end to end under ordinary process crashes and duplicate delivery.

## M5 — MARKET Orders, Epochs, and Recovery Coordination

### Implementation

- [x] Enable MARKET SELL and capped MARKET BUY with full-budget reservation and unused-hold release.
- [x] Preserve all-or-nothing liquidity semantics and validate the budget during plan generation.
- [x] Add symbol epochs, fencing checks, and stale-writer rejection.
- [x] Implement `RecoveryManager` arbitration for unknown intents, matched batches, and settled results.
- [x] Define the `DurabilityJournal` interface for idempotent append and checkpoint replay.
- [x] Implement the baseline Redis profile and explicit `RECOVERY_REQUIRED` behavior when evidence is insufficient.

### Tests

- [x] `NO_LIQUIDITY`, rejection, partial execution, price improvement, and dust release never leave a permanent hold.
- [x] Uncapped MARKET BUY is rejected before funds move.
- [x] Stale epochs cannot settle or overwrite a newer writer's state.
- [x] Unknown holds are never released solely because a timeout elapsed.
- [x] Recovery distinguishes safe replay from cases that must halt.

**Exit:** all supported order types have explicit terminal/recovery behavior, and failover cannot silently double-match under two epochs.

## M6 — Strict Journal, Reconciliation, and Migration

### Implementation

- [x] Implement the PostgreSQL `DurabilityJournal` adapter with `synchronous_commit = on`, unique business identities, idempotent append, and checkpoint replay.
- [x] Enforce the strict write order: intent journal -> hold commit/journal -> match commit/journal -> settlement commit/journal -> ACK/final response.
- [x] Record intents, holds, match batches, settlement results, and epochs needed for coherent recovery.
- [x] Add watermark-aware snapshots and reconciliation for balances, holds, books, fees, ledger, and outbox state.
- [x] Add legacy migration tooling with hold reconstruction and verification.
- [x] Add a live legacy exporter with quiescence fingerprinting, multi-symbol and FIFO state capture, optional ledger history, and terminal-order tombstone preservation.
- [x] Make legacy `script/migrate_legacy.rb` plan/apply/verify a schema-2 multi-symbol snapshot into empty split Redis databases.
- [x] Add operational runbooks for rollback, failover, replay, stuck holds, and `RECOVERY_REQUIRED`.

### Tests

- [x] Matching rollback, account rollback, and asymmetric acknowledged-write loss recover from the journal or halt safely.
- [x] Replay never targets a newer account state without restoring a coherent checkpoint.
- [x] Reconciliation accounts for every hold and outbox event at the declared watermark.
- [x] Legacy migration rehearsals detect missing holds, reserved mismatches, ledger gaps, and configuration drift.
- [x] Live legacy-engine upgrade specs cover two symbols sharing USDT, FIFO queues with a partially filled maker, per-user fees, ledger import, non-empty target refusal, and terminal-order ID reuse.

**Exit:** the strict durability claim is backed by an actual journal implementation and recovery rehearsals, not configuration prose.

## M7 — Compatibility, Performance, and Release Candidate

### Implementation

- [x] Complete supported legacy API adapters and document every behavioral difference.
- [x] Add differential soak tests and deterministic replay fixtures.
- [x] Benchmark matching throughput, settlement throughput, sync latency, outbox lag, and recovery time.
- [x] Add CI for supported Ruby/Redis versions, packaging, lint, and disposable two-Redis integration tests.
- [x] Review gem contents, versioning, changelog, security settings, and production warnings.

### Release Gates

- [x] No open correctness failure in `docs/failure-matrix.md`.
- [x] Every P0 scenario in `docs/test-scenarios.md` is implemented and green at its introducing milestone.
- [x] No red, skipped, or silently excluded recovery test.
- [x] No negative balances, duplicate ledger effects, unexplained holds, or unsafe GC in soak tests.
- [x] Legacy differential results match for every explicitly supported behavior.
- [x] Baseline versus strict durability limitations are documented and enforced in configuration.
- [x] A fresh clone can install, test, build, and run the documented recovery rehearsal.

**Exit:** remove the “do not use for real funds” warning only after these gates are explicitly reviewed.

## Planned Code Map

```text
lib/redis_exchange/split/
  client.rb
  command_coordinator.rb
  contracts.rb
  errors.rb
  lua_script.rb
  matching_engine.rb
  reservation_service.rb
  settlement_service.rb
  settlement_worker.rb
  recovery_manager.rb
  reconciliation_service.rb
  durability_journal.rb
redis_scripts/
  declare_intent.lua
  mark_intent_reserved.lua
  abort_intent.lua
  reserve_hold.lua
  match_order.lua
  cancel_order.lua
  settle_event.lua
spec/
  support/
  contracts/
  integration/
  recovery/
  differential/
script/
  migrate_legacy.rb
  reconcile.rb
  benchmark_split.rb
```

This map is a plan, not a claim that these files already exist.
