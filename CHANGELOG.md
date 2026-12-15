# Changelog

## 0.1.0.pre.1 — unreleased

- Two-Redis matching and account domains with no claimed cross-instance atomicity.
- Persistent account holds (`reserve_hold.lua`) and atomic idempotent settlement (`settle_event.lua`).
- LIMIT matching with simulate -> plan -> commit, BUY negative scores, FIFO, partial fills,
  receive-side fees, dust release, and a complete settlement outbox per accepted command.
- MARKET SELL and capped MARKET BUY with all-or-nothing liquidity semantics.
- Per-symbol settlement worker: own PEL first, idle claiming, strict ordering, ACK after commit.
- Stable cancellation serialized against matching.
- Safe outbox GC that requires both the archive and ACK watermarks.
- Live legacy-data upgrade tooling: `script/export_legacy.rb` (fingerprint-checked,
  multi-symbol export) and `script/migrate_legacy.rb` (plan/apply/verify with exact
  holds, FIFO queues, user fees, tickers, fees, optional ledger history, and migrated
  terminal-order tombstones).
- Epoch fencing, `RecoveryManager` arbitration, and `RECOVERY_REQUIRED` halts.
- Reconciliation at a declared watermark and legacy migration rehearsal tooling.
- Optional strict PostgreSQL journal with idempotent append and settlement-before-ACK ordering.
- Strict checkpoint restore: account-only restore, and full matching+account rebuild by
  replaying journal order commands in sequence.
