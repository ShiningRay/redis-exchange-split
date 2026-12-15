# Architecture

## 1. Consistency Contract

The system has two local atomic domains and no global Redis transaction:

- **Matching domain:** intents, order books, orders, match sequencing, and settlement outbox.
- **Account domain:** balances, holds, ledger sequences, account ledger, fees, settlement deduplication, and settlement results.

A matching-side Lua script atomically changes the book and writes every settlement event for that command. An account-side Lua script atomically applies one settlement event and its deduplication record. Between those commits, the system is explicitly **matched but not yet settled**.

The guarantee is:

> At-least-once event delivery + persistent idempotency = exactly-once financial effect, provided the required journal and recovery profile remains available.

It is not exactly-once delivery and it is not cross-instance atomic visibility.

## 2. Components

| Component | Responsibility |
| --- | --- |
| `RedisExchange::Split::Client` | Public API, request hashing, sync/async result handling |
| `CommandCoordinator` | Drives intent, hold, match, settlement wait, and abort transitions |
| `MatchingEngine` | Simulates matching, validates the complete plan, and commits book changes plus outbox events |
| `ReservationService` | Creates and inspects persistent account-side holds |
| `SettlementWorker` | Pending-first outbox consumption, optional journaling, ordered settlement, ACK, and backpressure |
| `SettlementService` | Executes account-side trade/release settlement and exposes final results |
| `RecoveryManager` | Arbitrates unknown intents/holds, epochs, replay, and recovery watermarks |
| `ReconciliationService` | Checks balance, hold, book, ledger, fee, and outbox invariants at a declared watermark |
| `DurabilityJournal` | Optional strict-profile command/event journal; Redis Streams alone are not a strict cross-instance journal |

The original `redis-exchange` gem is not required at runtime.

## 3. Data Ownership and Key Schema

All monetary values are decimal strings containing scaled integers. New keys are prefixed with `split:`. Legacy-compatible balance and ledger keys remain unchanged where practical.

### 3.1 Matching Redis

| Key | Type | Purpose |
| --- | --- | --- |
| `market:{symbol}` | Hash | Market configuration and status |
| `asset:{asset}` | Hash | Asset scale configuration snapshot |
| `user_fees:{user_id}` | Hash | User fee configuration snapshot |
| `book:{symbol}:BUY/SELL` | Sorted set | Price discovery; BUY keeps negative scores |
| `queue:{symbol}:{side}:{price}` | List | FIFO order IDs at one price |
| `volume:{symbol}:{side}` | Hash | Open quantity per price |
| `order:{order_id}` | Hash | Active order and remaining reserved amount metadata |
| `seq:{symbol}` | String | Matching-side book-change sequence counter |
| `ticker:{symbol}` | Hash | Last trade and top-of-book snapshot (legacy-compatible projection) |
| `user_orders:{user_id}:{symbol}` | Sorted set | Resting order index used by `active_orders` |
| `split:intent:{order_id}` | Hash | Persistent request hash, state, epoch, and final match result |
| `split:epoch:{symbol}` | String | Current matching epoch for fencing |
| `split:batch_seq:{symbol}` | String | Monotonic settlement batch identifier source |
| `split:outbox_seq:{symbol}` | String | Monotonic settlement event sequence |
| `split:settlement_outbox:{symbol}` | Stream | Uncapped settlement events |
| `split:outbox_index:{symbol}` | Hash | `event_seq -> stream entry id` for recovery and safe GC |
| `split:ack_seq:{symbol}` | String | Contiguous outbox entries acknowledged by the settlement worker |
| `split:archived_seq:{symbol}` | String | Contiguous outbox entries durably archived outside Redis |
| `trades:{symbol}` | Stream | Matched-not-necessarily-settled trade projection |
| `orders:{symbol}` | Stream | Matching-side order events |
| `depth:{symbol}` | Stream | Matching-side depth events |

`order_tombstone:{order_id}` may remain a short-lived lookup optimization, but correctness must not depend on its TTL: `split:intent:{order_id}` is the durable identity. `system:maintenance_mode` remains a global matching-side switch.

Scripts access per-price queue keys and per-user balance keys that are not in the KEYS argument. This is supported on a single non-clustered primary, which is the documented deployment for both instances; Redis Cluster is explicitly unsupported because those keys have no common hash slot.

### 3.2 Account Redis

| Key | Type | Purpose |
| --- | --- | --- |
| `balance:{user_id}` | Hash | `{asset}:available` and `{asset}:reserved` integer fields |
| `split:hold:{order_id}` | Hash | Request hash, asset, original amount, remaining amount, state, and last applied hold sequence |
| `split:settlement:{event_id}` | Hash | Persistent payload hash and first settlement result |
| `split:batch:{batch_id}` | Hash | Expected/next event indexes and batch settlement state |
| `split:order_settlement:{order_id}` | Hash | Pending/final settlement status and final public result |
| `split:settled_seq:{symbol}` | String | Contiguous account-applied outbox sequence |
| `split:settled_trades:{symbol}` | Stream | Settled trade projection for downstream consumers |
| `split:account_epoch:{symbol}` | String | Account-side expected matching epoch for settlement fencing |
| `split:market_config:{symbol}` | Hash | Account-side configuration snapshot used to validate settlement payloads |
| `split:wallet_op:{biz_id}` | Hash | Persistent request hash and first result for deposits/withdrawals |
| `split:recovery_required` | Hash | Per-symbol count of halted, alertable settlement states |
| `ledger_seq:{user_id}:{asset}` | String | Per-user-asset ledger sequence |
| `account_ledger` | Stream | Actual balance-affecting entries |
| `fees:{asset}` | Hash | Collected fees in asset balance units |

Settlement and hold records have no arbitrary 24-hour TTL. Hot records may only be removed under a documented archival and maximum-replay retention policy.

The settlement outbox consumer group lives on `split:settlement_outbox:{symbol}` itself; no separate group key is created. `split:ack_seq` is advanced only after the account settlement commit and any configured journal append succeed. `split:archived_seq` is advanced only by the archival job, and outbox GC must wait for both watermarks.

### 3.3 Hold Fields

`split:hold:{order_id}` contains at least:

- `order_id`, `user_id`, `symbol`, `side`, `asset`;
- `request_hash`;
- `original_amount`, `remaining_amount`, in balance units;
- `state`: `HELD`, `CLOSING`, `CLOSED`;
- `last_hold_seq`;
- `created_at`, `updated_at`.

The aggregate `balance:{user_id}` reserved value and the sum of open holds must be reconcilable. During matched-but-unsettled windows, holds include amounts that are no longer represented by an open order.

## 4. Command and Hold State Machines

### 4.1 Matching Intent

```text
DECLARED -> RESERVED -> MATCHED
    |           |
    v           v
ABORTING <- ABORT_IF_NOT_MATCHED
    |
    v
ABORTED
```

- `DECLARED`: the matching side has fenced this `order_id` and stored its `request_hash`.
- `RESERVED`: the account hold succeeded and the coordinator marked the intent ready to match.
- `MATCHED`: book/order changes and the complete outbox batch are committed.
- `ABORTED`: no match can subsequently execute under this intent.

An imported legacy terminal order is stored as an `ABORTED` intent with
`legacy_terminal=1`. `declare_intent.lua` returns `DUPLICATE_ORDER_ID` for that ID
before comparing request hashes, so a client retry cannot recreate a terminal legacy
order under split mode.

Recovery may release a hold only after the matching side confirms `ABORTED`, or after it has confirmed `MATCHED` and all required settlement events are applied. Timeout alone authorizes neither path.

### 4.2 Settlement Result

```text
NOT_STARTED -> PENDING_SETTLEMENT -> SETTLED
                    |
                    +-> RECOVERY_REQUIRED
```

`RECOVERY_REQUIRED` is a halted, alertable state. It must never be silently converted into a new order or automatic balance correction.

### 4.3 Request Identity

The Ruby client computes `request_hash` from a canonical, versioned representation of all order fields. Repeating an `order_id` with a different payload returns `REQUEST_HASH_MISMATCH`; it must not be treated as a successful retry.

## 5. Order Protocol

### 5.1 Submit

1. Validate arguments and compute `request_hash`.
2. Call `declare_intent.lua` in the matching Redis. Existing intents return their current state/result; mismatched payloads fail.
3. Call `reserve_hold.lua` in the account Redis. It atomically checks available funds, moves available to reserved, creates the hold, appends the hold ledger entry, and stores its first result.
4. Call `mark_intent_reserved.lua` in the matching Redis.
5. Call `match_order.lua` in the matching Redis.
6. Wait for the final account settlement result in `sync` mode, or return the pending result in `async` mode.

Every step is idempotent under the same `order_id` and `request_hash`.

### 5.2 Reservation Amounts

- LIMIT BUY: `price_limit * quantity`, converted exactly to quote balance units.
- LIMIT SELL: full base quantity in balance units.
- MARKET SELL: full base quantity.
- MARKET BUY: a positive `price_cap` is required in the initial release; reserve the full capped quote budget.

Uncapped MARKET BUY returns `PRICE_CAP_REQUIRED`. Freezing every available quote unit is not the default compatibility behavior.

The existing all-or-nothing MARKET liquidity rule is evaluated against both book liquidity and the capped budget before commit. Failure releases the complete hold through the same settlement path.

### 5.3 Simulate -> Plan -> Commit

Matching uses one Lua invocation with three logical phases:

1. **Simulate:** read book/order/config state into Lua tables and determine every trade without Redis writes.
2. **Plan:** validate all quantities, scales, precision bounds, fees, hold releases, dust, order transitions, and stream payloads. Produce a complete settlement batch.
3. **Commit:** apply the precomputed plan and write every outbox event. This phase contains no business-error return.

Redis runtime failures still require recovery testing; Lua does not provide general rollback. The design therefore minimizes and validates the commit phase rather than claiming exception rollback.

## 6. Settlement Events

There is one event per trade, dust release, unused-hold release, or cancellation release. Every event contains:

- `schema_version`, `event_type`, `event_id`;
- `symbol`, `epoch`, `event_seq`, `match_seq`, `hold_seq`;
- `batch_id`, `event_index`, `event_count`;
- `order_id`, relevant maker/taker order IDs, and request identity;
- exact balance-unit debit/credit/fee/release legs;
- final hold and order metadata required by the account side;
- `occurred_at` and configuration version.

`event_id` is stable and derived from the durable symbol epoch and `event_seq`. Event IDs never depend on Redis Stream IDs.

The settlement coordinator computes a deterministic SHA-256 payload hash from a versioned canonical field representation. The first account settlement stores this hash. A repeated `event_id` with a different hash halts with `SETTLEMENT_PAYLOAD_MISMATCH` instead of silently acknowledging corrupted data.

Batch metadata lets the account side mark an order `SETTLED` only after its final required event is applied.

## 7. Account Settlement

`settle_event.lua` performs these operations in one account-side invocation:

1. Return the first result if `event_id` and payload hash already exist.
2. Validate event schema, epoch/fencing state, batch index, hold sequence, remaining holds, and all numeric values.
3. Apply all taker and maker balance legs from the correct available/reserved buckets.
4. Update both affected holds and their sequences.
5. Update fees and append all `account_ledger` entries with post-balances and stable business IDs.
6. Append the settled trade projection where applicable.
7. Update the contiguous settled watermark and batch progress.
8. Store `split:settlement:{event_id}` and, when complete, `split:order_settlement:{order_id}`.

All business validation precedes writes. Duplicate delivery returns the original result without changing balances, ledger sequences, fees, or streams.

Ledger entries retain legacy fields where possible and add `event_id`, `event_seq`, and `hold_seq`. Consumers must not assume that split-mode action timing is identical to legacy immediate matching.

## 8. Cancellation

1. The matching Lua serializes cancel versus match. Exactly one side wins.
2. If cancel wins, it removes the resting order and writes a stable cancellation release event in the same commit.
3. The account worker applies that event using the next hold sequence.
4. A synchronous `cancel_order` response waits for the release. A raw matching event alone means only that the book was cancelled.

Retries use a stable cancel command ID, not a newly generated sequence on every invocation.

## 9. Settlement Worker

The worker is partitioned by symbol and processes each partition in order:

1. Read and settle its own PEL first.
2. Claim abandoned pending entries after the configured idle interval.
3. Read new entries only when ordering rules permit.
4. Optionally append the event to the configured `DurabilityJournal`.
5. Execute account settlement.
6. ACK only after the required journal and account commits succeed.
7. Advance contiguous watermarks and perform safe GC separately.

For one hold, trade and release events are strictly sequential. Different symbols may settle concurrently because account-side scripts serialize individual balance updates.

The worker applies backpressure when outbox length, oldest unsettled age, or recovery-required count exceeds configured thresholds. It never solves lag by trimming unsettled entries.

## 10. API Shape

Planned construction:

```ruby
client = RedisExchange::Split::Client.new(
  matching_redis: matching_redis,
  account_redis: account_redis,
  settlement_mode: :sync,
  settlement_timeout_ms: 2_000
)
```

The initial public methods mirror legacy names where safe:

- `place_limit_order`, `place_market_order`, `cancel_order`;
- `balance`, `balances`, `order`, `active_orders`;
- `add_funds`, `sub_funds`, `operate_balance`;
- `order_book`, `ticker`, and stream consumer factories.

`trade_consumer` reads `split:settled_trades:{symbol}` so legacy-style downstream consumers only observe settled trades. The matching-side `trades:{symbol}` stream is operational/intermediate data and requires a separate explicitly named matching consumer.

Order responses retain legacy fields and add:

- `settlement_status`: `NOT_REQUIRED`, `PENDING_SETTLEMENT`, `SETTLED`, `RECOVERY_REQUIRED`;
- `settlement_id` or `batch_id`;
- `epoch` and `event_seq` where relevant.

A sync wait timeout returns `PENDING_SETTLEMENT`, not a definitive order failure. The caller retries the query or original command using the same `order_id` and payload.

New errors include at least:

- `PRICE_CAP_REQUIRED`;
- `REQUEST_HASH_MISMATCH`;
- `SETTLEMENT_PAYLOAD_MISMATCH`;
- `HOLD_SEQUENCE_CONFLICT`;
- `EPOCH_FENCED`;
- `RECOVERY_REQUIRED`.

## 11. Durability Profiles

### Baseline Redis Profile

- `noeviction` on both instances;
- AOF enabled, monitored replicas, and uncapped settlement outbox;
- persistent hold and settlement records;
- safe archival and GC watermarks.

This profile handles ordinary process crashes and duplicate delivery. It does **not** guarantee recovery from every acknowledged-write loss caused by AOF lag, asynchronous failover, or simultaneous independent rollbacks.

### Strict Journal Profile

The initial strict adapter uses PostgreSQL with `synchronous_commit = on` and unique business identities for idempotent append. A production deployment requiring availability beyond a single database failure also needs a synchronously replicated PostgreSQL topology.

The `DurabilityJournal` records order intents, hold reservations, match batches, settlement results, and recovery epochs. The adapter must support idempotent append and replay from a declared checkpoint.

Strict-mode write ordering is:

1. Durably append the order intent before reserving funds.
2. Commit the account hold, then durably append its representation; recovery reconciles a crash between these two writes before continuing.
3. Commit the match and Redis outbox, then durably append the identical match batch before settlement.
4. Commit account settlement, then durably append its result before ACK and before returning a final success response.

No final success is acknowledged before the required journal and account commits. A crash between adjacent writes is resolved from stable IDs and payload hashes. Intermediate matching/trade streams are never treated as final user acknowledgement.

Strict mode restores both sides from a coherent journal checkpoint before accepting new writes. It never replays old events blindly into a newer account balance state.

`appendfsync always`, Redis `WAIT`, or asynchronous replicas alone do not turn two Redis instances into this strict profile.

## 12. Recovery and Reconciliation

Recovery uses stable intent/hold IDs and journal evidence:

- unaccepted intent: fence as `ABORTED`, then release its hold;
- accepted match: replay or reconstruct the same batch, never create a new order ID;
- settled but unacknowledged event: deduplicate and ACK;
- epoch conflict or payload mismatch: halt automatic settlement and require recovery;
- lost state without enough journal evidence: mark `RECOVERY_REQUIRED` rather than guessing.

Reconciliation runs at a declared symbol/event/ledger watermark after stopping new intents and draining or recording in-flight work. It checks:

1. available and reserved balances are non-negative;
2. aggregate reserved balances equal open holds plus explicitly listed unsettled holds;
3. each asset's debits equal credits plus fees for every settlement batch;
4. initial balance snapshot + ledger replay equals the account balance at the same watermark;
5. every outbox event at or below the watermark is settled or explicitly pending;
6. no hold has an applied sequence gap or duplicate event ID.

The legacy single-Redis `audit_user_balances(fix: true)` is forbidden in split mode.

## 13. Migration from redis-exchange

Runtime compatibility with the legacy gem is not a goal. Existing state is moved by an
offline, one-way data migration while the legacy instance is quiesced.

1. Stop new orders and external balance mutations; wait for in-flight legacy commands.
2. `LegacyExporter` reads the complete legacy live state: assets and markets, user fee
   overrides, all balances, active orders, exact book levels and FIFO queues (including
   partially filled makers), sequences, tickers, ledger sequences, fees, optional
   `account_ledger` history, maintenance mode, and recent terminal-order tombstones.
   A before/after state fingerprint refuses an export that raced a writer.
3. Populate two empty split Redis databases. The target domain must not contain prior
   split state; `--apply` refuses unless empty.
4. Reconstruct account holds from each active order's exact `reserved_base` or
   `reserved_quote`, copy balances and ledger sequences, and verify aggregate holds
   against reserved balances. Non-order reserved funds (manual locks) are rejected.
5. Write matching orders, intents, negative-score BUY book levels, and FIFO queues in
   exported order. Verify queue order, book scores, and volume, then verify every
   migrated record against the snapshot.
6. Terminal legacy order-ID protection: legacy terminal tombstones become ABORTED intents with
   `legacy_terminal=1`; `declare_intent.lua` returns `DUPLICATE_ORDER_ID` for those IDs.
7. Start the settlement worker in validation mode before accepting new intents. The
   migrated settlement outbox is empty; active orders already have persistent orders,
   holds, and intents.
8. Enable new writes only after `--plan`, `--apply`, and `--verify` pass and the legacy
   archive is retained.

There is no dual-write migration path for balances. Historical matching projections
and unexported ledger history stay in the legacy Redis archive. Rollback before new
split-mode orders is the legacy instance itself; after that, a reverse settled-watermark
migration would be required and is not automatic.

## 14. Compatibility Boundary

| Area | Compatibility goal |
| --- | --- |
| Ruby method names and common response fields | Preserve for supported operations |
| Scales, price-time priority, receive-side fees | Preserve |
| Balance hash and common ledger fields | Preserve with additive metadata |
| Uncapped MARKET BUY | Reject initially |
| Immediate balance visibility after raw match | Not preserved; use settlement result |
| Ledger action timing and hold entries | Explicitly different |
| Old gem directly using split deployment | Unsupported |
| Legacy maintenance and automatic fix APIs | Replaced by watermark-aware tools |
