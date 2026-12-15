# Operations Runbook

This runbook covers the split deployment: one matching Redis, one account Redis, a
per-symbol settlement worker, and an optional PostgreSQL strict journal.

Nothing here replaces the release gates in `docs/implementation-plan.md`. The gem is
still a pre-release and must not hold real funds.

## 1. Profiles

| Profile | Requirement | What it survives | What it does not |
| --- | --- | --- | --- |
| Baseline | `noeviction`, AOF, monitored replicas, uncapped outbox, persistent holds | Process crashes, duplicate delivery, ordinary restarts | Acknowledged-write loss from AOF lag or async failover |
| Strict | PostgreSQL journal with `synchronous_commit = on`, unique business ids | Crash between any adjacent journal/Redis commits; recovery from journal evidence | Loss of the journal's own PostgreSQL failure domain |

Strict mode requires `journal:` plus `strict_journal: true` on `Client`. Every append
is durable before the protected action or before the final acknowledgement.

## 2. Health Checks

```ruby
client = RedisExchange::Split::Client.new(matching_redis: m, account_redis: a)
client.metrics('BTCUSDT')
client.reconcile('BTCUSDT')
```

Alert on:

- `oldest_unsettled_age_ms` above target;
- `unsettled_count` growing for longer than one worker cycle;
- `recovery_required > 0` (always pages);
- `settled_seq != outbox_seq` after the worker is idle;
- `ack_seq != outbox_seq` after the worker is idle;
- reconciliation `ok == false`;
- journal append failures in strict mode.

## 3. RECOVERY_REQUIRED

`RECOVERY_REQUIRED` is a halt, never an automatic correction.

1. Stop new intents for the symbol (`place_limit_order` / worker).
2. Run `client.recovery_manager.inspect_order(order_id)`.
3. Inspect `journal.fetch(...)` / `journal.records_after(...)` in strict mode.
4. Run `client.reconcile(symbol)` and record the watermark.
5. Choose exactly one documented action:
   - intent `ABORTED`, hold still `HELD`: `recover_order` releases the orphan hold once;
   - intent `DECLARED`/`RESERVED`, hold intact: resume the same intent;
   - intent `MATCHED`, outbox intact: drain the worker, never create a new order id;
   - evidence missing: leave halted and restore both sides from a coherent checkpoint.
6. Re-run reconciliation and only then re-enable intents.

Do not delete a settlement record, edit a hold by hand, or issue a compensating
ledger entry to make a check pass.

## 4. Stuck Holds

A timeout alone never releases a hold.

1. Read `split:hold:{order_id}` and `split:intent:{order_id}`.
2. If the intent is `ABORTED` and the hold is `HELD`, `recover_order` releases it.
3. If the intent is `MATCHED`, replay the outbox; the hold is released by settlement
   events for the trade/release batch.
4. If the intent is missing, halt: there is no proof that a match cannot still
   commit. Restore matching state first.

## 5. Epoch Failover

1. Stop writers and drain the outbox to the current watermark.
2. Run `client.recovery_manager.fence!(symbol)`; this advances both
   `split:epoch:{symbol}` and `split:account_epoch:{symbol}`.
3. Old-epoch intents can still be aborted; their release events are authored under
   the live epoch.
4. Never point two live writers at the same symbol. A stale writer gets
   `EPOCH_FENCED` from `match_order.lua` and cannot settle.

## 6. Replay

- Replay the matching outbox, not a new business command.
- The worker reads its own PEL first, claims idle entries, then reads new entries.
- A failing event blocks its partition; later events for the same hold must not
  overtake it.
- ACK only after the account commit (and the journal append in strict mode).

## 6a. Journal-Assisted Outbox Restore

When strict mode is on and the matching outbox is lost but the journal holds the
match batch:

1. `client.recovery_manager.inspect_order(order_id)` should report
   `journal_match: true` and `outbox_evidence: false`.
2. `recover_order` restores the recorded events with their original event ids and
   returns `action: :restore_outbox`.
3. Run the settlement worker. The account dedup record makes restore idempotent.
4. If the account watermark is already at or past the batch's first event,
   restore is refused (`replay_targets_newer_account_state`); halt instead.

Before replaying a journal checkpoint over a live account, call
`recovery_manager.replay_decision(symbol, business_id: ...)`. A `false` answer means
the account has advanced past the checkpoint and must be restored coherently first.

## 6b. Strict Account Checkpoint Restore

Use when the account domain lost state while the matching outbox/journal survived.

```ruby
id = client.checkpoint_service.capture('BTCUSDT')          # take while quiescent
client.checkpoint_service.restore_account!('BTCUSDT', id)  # refuses if account is newer
client.run_settlement_worker(symbol: 'BTCUSDT', journal: journal)
```

The restore:

1. deletes the current account keys and writes the captured balances, holds,
   settlement records, fees, watermarks, and epochs;
2. replays journaled hold reservations created after the checkpoint;
3. appends one ledger marker per restored balance so post-balance checks match;
4. rewinds the settlement consumer group to the checkpoint event and replays the
   persistent outbox.

It refuses with `replay_targets_newer_account_state` unless the account is at or
behind the checkpoint (or the operator passes `force: true` after quiescing
writers). A checkpoint covers the whole account domain, not one symbol, and does not
journal external deposits/withdrawals made after it.

## 6c. Strict Full Rebuild (matching and account loss)

When the matching domain may have rolled back and the account retained settlements:

1. Stop all writers.
2. Capture a checkpoint only after a known-good state exists; otherwise use the last
   captured `checkpoint:{symbol}:{settled_seq}`.
3. `checkpoint_service.restore_all_and_replay!(symbol, id, force: true)`.
   - restores matching hashes/book/orders/intents and the account state;
   - deletes projections and transport state, keeping the journal as the source;
   - replays post-checkpoint `intent`, pending `match`, and `cancel_intent` records in
     journal order, settling each command before the next.
4. Run the settlement worker until idle.
5. Reconcile; compare matching book/orders/intents and account balances against the
   state recorded before the loss.

A checkpoint covers both domains and excludes external wallet mutations made after
capture. Quiesce deposits/withdrawals or re-apply them manually.

## 7. Outbox Archival and GC

1. Archive the stream entries outside Redis.
2. `client.outbox_gc(symbol).archive_up_to!(seq)`.
3. `sweep!` removes only entries at or below `min(ack_seq, archived_seq)`.
4. Never trim unsettled entries because the stream is long. Backpressure slows new
   intents instead.

## 8. Strict Journal Outage

- The client refuses to acknowledge a success it could not journal
  (`RECOVERY_REQUIRED`, reason `journal_unavailable`).
- The worker does not ACK after an account commit without the journal record.
- After the journal returns, re-run the worker; the settlement is idempotent and the
  journal append is deduplicated by business id.

## 9. Legacy Migration

Runtime compatibility with the legacy gem is not a goal. The supported upgrade path is
a one-way data migration from a quiesced legacy Redis. The legacy instance is read-only
during export and remains the rollback source until new split orders are accepted.

### 9.1 Tools and snapshot

- `script/export_legacy.rb` reads `market:*`, `asset:*`, `user_fees:*`, `balance:*`,
  active `order:*`, `book:*`, `queue:*`, `volume:*`, `seq:*`, `ticker:*`,
  `order_tombstone:*`, `ledger_seq:*`, `fees:*`, and `system:maintenance_mode`.
  It writes a schema-version-2, multi-symbol JSON snapshot. The state fingerprint is
  computed before and after the export; any change refuses the export.
  `--with-ledger` additionally exports `account_ledger` for continuity verification
  and import. Use it only when the legacy ledger is authoritative; direct legacy
  `set_balance` writes bypass the ledger.
- `script/migrate_legacy.rb --plan|--apply|--verify snapshot.json` validates and writes
  the split state. `--plan` checks enabled market/asset scales, user fees, active
  LIMIT orders, exact `reserved_base`/`reserved_quote` holds against aggregate
  reserved balances, FIFO queues/book/volume, duplicate IDs, and optional ledger
  continuity. `--apply` writes holds, orders, intents, FIFO queues, balances,
  `ledger_seq`, fees, tickers, epochs, and sequence counters. It refuses to run
  unless both target Redis databases are empty. `--force` wipes known target
  domains first and is only for retrying an interrupted migration on dedicated,
  quiesced databases. `--verify` compares every migrated record and queue order
  against the snapshot; run it before accepting new orders.
- The legacy single-symbol snapshot shape is still accepted for rehearsals, but the
  exporter emits schema 2 and handles multiple symbols sharing assets.
- Terminal legacy order IDs are copied from `order_tombstone:*` into ABORTED split
  intents marked `legacy_terminal=1`. Reusing such an ID returns
  `DUPLICATE_ORDER_ID`, matching legacy behavior. Tombstones already expired in the
  legacy instance are not available to copy.

Example:

```bash
LEGACY_REDIS_URL=redis://127.0.0.1:6379/0 \
  bundle exec ruby script/export_legacy.rb --output migration-snapshot.json

SPLIT_MATCHING_URL=redis://127.0.0.1:6379/14 \
SPLIT_ACCOUNT_URL=redis://127.0.0.1:6379/15 \
  bundle exec ruby script/migrate_legacy.rb --plan migration-snapshot.json

# after the plan is clean and both targets are empty:
SPLIT_MATCHING_URL=redis://127.0.0.1:6379/14 \
SPLIT_ACCOUNT_URL=redis://127.0.0.1:6379/15 \
  bundle exec ruby script/migrate_legacy.rb --apply migration-snapshot.json
SPLIT_MATCHING_URL=redis://127.0.0.1:6379/14 \
SPLIT_ACCOUNT_URL=redis://127.0.0.1:6379/15 \
  bundle exec ruby script/migrate_legacy.rb --verify migration-snapshot.json
```

### 9.2 Cutover procedure

1. Stop new orders, deposits/withdrawals, maintenance actions, and any other legacy
   balance mutation. Wait for in-flight legacy commands to finish.
2. Export the snapshot. Review warnings and the exported markets/orders/balances.
3. Provision two empty split Redis databases and point the split configuration at
   them. Do not point split at the legacy database.
4. Run `--plan`, resolve every error, then `--apply` and `--verify`.
5. Start the settlement worker against the split configuration and confirm no
   pending events or `RECOVERY_REQUIRED` state. The migrated outbox is empty:
   migrated active orders are already represented as holds and resting orders.
6. Switch order/balance clients to the split API. Never run the legacy gem against
   split state.
7. Keep the legacy Redis as a read-only archive. Rollback before any new split writes
   is simply keeping clients on legacy Redis. After new split writes, rollback
   requires a reverse migration; no automatic reverse tool is provided.

Historical `trades:*`, `orders:*`, and `depth:*` projections are not copied into the
split streams; they remain in the legacy archive. `account_ledger` history is copied
only when exported with `--with-ledger`. External deposits/withdrawals frozen at
cutover are represented in the exported balances; run reconciliation after the first
split settlements. Checkpoints are whole-domain, not per symbol.

## 10. Deployment Rollback

1. Stop new intents.
2. Drain or preserve pending settlement work to a watermark.
3. Verify the application can read the current schema/event version.
4. Deploy the older application version; never point the old single-Redis gem at
   split state.
5. Re-run reconciliation and resume intents.

## 11. Known Limitations

- Redis Cluster is unsupported: scripts address derived per-user/per-price keys.
- Historical ledger replay is not reconstructed by migration.
- Strict-mode replay restores evidence and halts; it does not automatically rebuild a
  newer balance state from an older checkpoint.
