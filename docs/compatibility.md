# Compatibility with redis-exchange

The split engine borrows the original gem's public shape, numeric conventions, and
Lua semantics wherever they remain correct across two Redis instances. It is **not**
a drop-in replacement, and the original gem can never be pointed at split state.
Runtime compatibility with the legacy gem is not required; the supported upgrade path
is the one-way data migration described in `docs/runbook.md`.

## Supported API

| API | Status | Notes |
| --- | --- | --- |
| `place_limit_order`, `place_market_order` | Supported | MARKET BUY requires `price_cap`. |
| `cancel_order` | Supported | Waits for the release settlement in sync mode. |
| `balance`, `balances` | Supported | Balance units by default; `auto_scale` for display. |
| `add_funds`, `sub_funds`, `operate_balance` (ADD/SUB) | Supported | Withdrawals can only consume available funds. |
| `order`, `order_result` | Supported | Terminal order hashes are retained (see differences). |
| `active_orders`, `all_orders`, `market_active_orders` | Supported | `all_orders` scans the user index. |
| `cancel_all_orders` | Supported | Cancels each active order on its own idempotent command. |
| `order_book`, `ticker` | Supported | Matching-side projections. |
| `seed_asset`, `seed_market`, `set_market_status`, `set_market_fees` | Supported | Configuration changes bump `config_version`. |
| `set_user_fees` | Supported | Read by matching; fee amounts are settled by the account side. |
| `fees`, `fees_total` | Supported | Account-side `fees:{asset}` accumulator. |
| `trade_consumer`, `order_consumer`, `depth_consumer`, `ledger_consumer` | Supported | `trade_consumer` reads settled trades only. |
| `lock_funds`, `unlock_funds`, `sub_locked_funds` | Rejected | `INVALID_ACTION`: reservations exist only as order holds. |
| `set_balance` | Rejected | `UNSUPPORTED_IN_SPLIT_MODE`; use wallet ops or migration. |
| `audit_user_balances(fix: true)` | Rejected | `UNSUPPORTED_IN_SPLIT_MODE`; use `reconciliation_service`. |
| `clear_books`, force-cancel, precision-rewrite scripts | Not implemented | Offline maintenance must stop all writers and migrate. |
| `maintenance` mode | Partial | `system:maintenance_mode` is honored by `match_order.lua`. |

## Behavioural Differences

1. **Settlement is visible asynchronously.** A raw match event does not mean the
   balance changed. Use `settlement_status`, `split:order_settlement:{order_id}`, or
   `trade_consumer` (settled trades) instead of the matching-side `trades:{symbol}`.
2. **Order responses add fields.** `settlement_status`, `batch_id`, `epoch`, and
   `event_count` are added; legacy fields are preserved.
3. **Sync timeout is not a failure.** `PENDING_SETTLEMENT` means the command was
   accepted but the account side has not acknowledged it yet. Retry with the same
   order id and payload.
4. **Uncapped MARKET BUY is rejected** with `PRICE_CAP_REQUIRED` before funds move.
5. **Holds are per order, not per balance operation.** LOCK/UNLOCK are not exposed;
   a reservation belongs to an order and is released by settlement or recovery.
6. **Terminal order hashes are retained.** The legacy engine deletes a filled or
   market order hash and relies on a TTL tombstone. Split mode keeps the terminal
   hash for queryability; correctness comes from `split:intent:{order_id}`.
7. **Ledger timing differs.** `account_ledger` entries are appended when the
   settlement worker applies the event, with `event_id`, `event_seq`, and stable
   business ids. Do not assume immediate match-time ledger writes.
8. **Fees are charged on the received asset using the same integer floor**, but the
   fee accumulator is account-side and updated atomically with the settlement.
9. **Single-Redis atomicity is gone.** There is no cross-instance transaction;
   matched-but-unsettled is a first-class state.
10. **Redis Cluster is unsupported.** Scripts address derived per-user and
    per-price keys, which have no common hash slot.

## Streams

- `trades:{symbol}` (matching): intermediate, may include matches whose settlement is
  still pending.
- `split:settled_trades:{symbol}` (account): downstream projection, appended only
  when the financial effect committed.
- `orders:{symbol}`, `depth:{symbol}` (matching): order/depth projections; no balance
  claim.
- `account_ledger` (account): balance-affecting entries with post-balances.
