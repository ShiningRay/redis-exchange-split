# Proposal: Separate Two-Redis Matching and Settlement Gem

## Why

`redis-exchange` currently gets its correctness boundary from one Redis Lua execution domain. Order-book changes, both users' balances, fees, orders, trades, and account ledger entries are written by the same script. Moving only matching to another Redis removes that boundary.

The new project must make the distributed failure model explicit instead of hiding it behind remote balance calls, distributed locks, or compensating trades.

## Decision

Create a new repository and gem named `redis-exchange-split`, with module `RedisExchange::Split`.

The original repository and gem remain unchanged. The new gem owns the split protocol and exposes a similar but versioned public API. The original gem is used only as a differential-test oracle in later milestones.

This decision replaces the earlier idea of adding a split engine behind the original gem's `Client`.

## Goals

1. Prevent spending unreserved funds even when processes crash or messages are retried.
2. Give every accepted match and cancellation an eventually applied, exactly-once financial effect under the documented durability assumptions.
3. Commit each trade's balances, holds, fees, account ledger entries, and deduplication record atomically in the account Redis.
4. Make every uncertain result recoverable by stable business identifiers rather than timeout-driven retries or unlocks.
5. Preserve price-time priority, scaled-integer arithmetic, receive-side fees, and the legacy BUY negative-score order-book representation.
6. Provide comparable Ruby method shapes and response fields where doing so does not hide new distributed semantics.

## Non-goals

- Atomic visibility across two independent Redis primaries.
- Exactly-once network delivery.
- Transparent use of the split deployment by old gem versions.
- Redis Cluster or arbitrary sharding in the initial release.
- Automatic release of unknown holds after a TTL.
- Zero data loss from `appendfsync everysec` or asynchronous Redis replication.
- Uncapped MARKET BUY support in the initial release.

## Initial Scope

- One account Redis and one matching Redis, each single-primary with optional replicas.
- One matching writer per symbol, with epoch-based fencing.
- LIMIT orders, synchronous settlement waiting, cancellation, and account balance queries.
- MARKET SELL and capped MARKET BUY after the LIMIT settlement path passes the failure matrix.
- Per-symbol ordered outbox consumption and per-hold sequencing.
- Durable settlement identifiers and payload hashes.
- Recovery, reconciliation, and migration tooling before production use.

## Explicitly Deferred

- Precision migration and legacy force-cancel modes.
- Multi-primary active/active matching.
- Generic drop-in replacement of every legacy maintenance API.
- External durable-log implementations beyond the interface required by the strict durability profile.

## Alternatives Rejected

### Direct remote balance operations from Ruby

Each trade would require multiple dependent writes with no atomic rollback. A crash could leave only some legs applied.

### Distributed locks

Locks serialize some execution but do not make two Redis writes atomic and do not resolve failover or response-loss ambiguity.

### Match first and compensate on settlement failure

Reversing balances cannot undo later matches against already changed book state. Compensation is not equivalent to preserving the original invariant.

### Append an outbox write to the legacy match script

The legacy script has business-error returns after earlier writes. An outbox appended only at the end can be skipped after state has already changed. Matching must be reorganized into simulation, plan generation, and a non-business-failing commit phase.

### Modify the original gem in place

A separate repository avoids destabilizing existing single-Redis users and makes the new API and consistency contract explicit.

## Success Criteria

- The legacy single-Redis repository is untouched.
- All shared numeric, matching, fee, cancellation, and response-contract tests pass for supported operations.
- Duplicate settlement delivery never changes balances or ledger counts twice.
- Every injected crash in the failure matrix reaches a recoverable terminal state without negative available/reserved balances.
- No outbox entry is garbage-collected before its archival and acknowledgement requirements are met.
- Reconciliation can explain every hold and every unsettled trade at a declared watermark.
- Production documentation distinguishes baseline Redis durability from the strict external-log profile.
