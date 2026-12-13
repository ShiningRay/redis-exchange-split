# Test Scenario Catalog

This catalog turns `docs/failure-matrix.md` into implementation-ready test scenarios. It is a design artifact for future RSpec code, not a claim that these tests already exist.

## 1. Test Terminology

| Term | Meaning |
| --- | --- |
| Business rejection | Validation fails before matching commit; no book, outbox, or balance mutation is allowed |
| Intent abort | A declared intent is fenced before matching, then its hold may be released |
| Process loss | A client, worker, Redis, or journal stops responding; durable state may still be intact after restart |
| Data rollback | One Redis restores an older AOF/RDB/replica state and loses acknowledged writes |
| Forward recovery | Reconstruct the same intent/hold/batch and settle it once; never hide a committed match with an ad-hoc reverse ledger entry |
| Deployment rollback | Stop new work, drain to a watermark, verify schema compatibility, then deploy an older application version |

There is no general rollback after a match commit. Only pre-commit rejection, pre-match intent abort, coherent checkpoint restoration, and forward recovery are valid strategies.

## 2. Shared Fixtures

### 2.1 Asset and Market Fixture

```text
BTC.balance_scale  = 100_000_000
USDT.balance_scale = 100
market.symbol      = BTCUSDT
price_scale        = 100
quantity_scale     = 100_000_000
maker_fee_bps      = 5
taker_fee_bps      = 10
status             = OPEN
```

All expected money values are integers in the relevant balance units. Test descriptions may use human units for readability, but assertions use scaled integers.

### 2.2 Account Fixture

```text
seller: 10 BTC available, 0 BTC reserved
buyer:  100_000 USDT available, 0 USDT reserved
```

### 2.3 Book Fixture

```text
maker-A: SELL 0.4 BTC @ 29_900 USDT
maker-B: SELL 0.6 BTC @ 30_000 USDT
```

A taker LIMIT BUY for 1 BTC capped at 30_010 USDT reserves 30_010 USDT. Its actual quote debit is 29_960 USDT and, before any rounding-specific variation, its unused budget is 50 USDT. Fees are deducted from received assets.

### 2.4 Required Test Helpers

- `SeedFixture`: creates the market, accounts, holds, and book at explicit versions.
- `FaultInjector`: fires only at named coordinator/worker boundaries; no sleep-only crash simulation.
- `RedisControl`: starts/stops only containers owned by the test run, never a shared local or production Redis.
- `StateSnapshot`: captures relevant keys, hashes, sequences, stream entries, and caller-visible results.
- `InvariantChecker`: checks balances, holds, fees, ledger, event uniqueness, and watermarks.
- `RecoveryHarness`: restarts components and replays pending work without creating new business IDs.
- `JournalFixture`: provides a real PostgreSQL database for strict-profile tests.

## 3. Named Fault Injection Points

```text
INTENT_DECLARED
HOLD_BEFORE_RESERVE
HOLD_RESERVED
INTENT_MARKED_RESERVED
MATCH_BEFORE_COMMIT
MATCH_COMMITTED
OUTBOX_READ
JOURNAL_BEFORE_APPEND
JOURNAL_AFTER_APPEND
SETTLEMENT_BEFORE_CALL
SETTLEMENT_COMMITTED
ACK_BEFORE_CALL
ACK_COMMITTED
RESPONSE_BEFORE_RETURN
```

`MATCH_BEFORE_COMMIT` business rejection must leave a full before/after key diff empty. `MATCH_COMMITTED` process loss must not be described as a business rollback; recovery starts from the committed batch.

## 4. Functional Boundaries (`B`)

| ID | Priority | Given and action | Expected result and assertions |
| --- | --- | --- | --- |
| B01 | P0 | Buyer has exactly 30_000 USDT and rests a 1 BTC BUY at 30_000 | Available becomes zero and reserved equals the full hold; cancellation later restores the exact original balance |
| B02 | P0 | Buyer is one USDT minor unit short for the same order | `INSUFFICIENT_FUNDS`; no hold, ledger entry, intent-ready transition, book, or outbox entry |
| B03 | P1 | Quantity is below `min_qty`, notional is below `min_notional`, and asset/market scales are incompatible, in three variants | Each validation returns its documented error before reserve; no state diff |
| B04 | P0 | Execute the shared book fixture with a 1 BTC taker BUY capped at 30_010 | Quote debit is 29_960; unused budget is 50 absent dust; taker/maker fees use received assets; batch and all ledger legs balance |
| B05 | P1 | Two makers sell 0.5 BTC each at the same price; taker buys 0.75 | Older order fills completely; newer order retains 0.25; queue, volume, trades, and hold releases agree |
| B06 | P0 | Simulate multiple valid trades followed by a conversion/precision overflow in a later trade | Entire command rejects before any Redis write; unlike the legacy script, no earlier trade is committed |
| B07 | P1 | Run one trade with 0 bps fees and another with 10_000 bps fees | Zero-fee trade has no fee mutation; 100% fee leaves zero net received asset and never creates a negative balance |
| B08 | P0 | Retry an identical order ID/request, then retry the same ID with a changed amount | Identical retry returns the first result; changed request returns `REQUEST_HASH_MISMATCH` without changing the original |
| B09 | P0 | Retry a settled order after its legacy-style tombstone expires | Persistent intent still returns the original result; no second hold or match; changed payload still fails |
| B10 | P0 | MARKET order meets empty book or insufficient capped liquidity | Documented `NO_LIQUIDITY` result; full unused hold releases once; no trade leg |
| B11 | P0 | Submit MARKET BUY with `price_cap = 0` | `PRICE_CAP_REQUIRED` before reserve; no intent-ready state, hold, book, or outbox mutation |
| B12 | P1 | Cancel an OPEN, PARTIALLY_FILLED, already FILLED, and unknown order under OPEN/HALTED/CLOSED/MAINTENANCE variants | Supported states release only the remaining hold; terminal/unknown retries are idempotent; MAINTENANCE rejects without mutation |

## 5. Intent Abort and Application Failure (`C`)

| ID | Priority | Fault injection | Expected result and recovery assertions |
| --- | --- | --- | --- |
| C01 | P0 | Stop the caller after `INTENT_DECLARED`, before reserve | No funds move; recovery either resumes the same intent or fences it `ABORTED`; no book/outbox event |
| C02 | P0 | Stop the caller after `HOLD_RESERVED`, before the response | The hold may exist; retry with the same request returns the first hold without another LOCK |
| C03 | P0 | Stop after `HOLD_RESERVED`, before `INTENT_MARKED_RESERVED` | No match is allowed yet; recovery reconciles the hold/intent before resuming or aborting |
| C04 | P0 | Recovery encounters an old hold with unknown intent state | Timeout alone does not unlock; recovery first proves `ABORTED` or finds the accepted match batch |
| C05 | P0 | Raise a plan validation failure at `MATCH_BEFORE_COMMIT` after several simulated trades | No intent `MATCHED`, no book/order/stream/outbox diff; hold follows the documented rejection release path |
| C06 | P0 | Stop after `MATCH_COMMITTED`, before the caller receives a result | Caller sees pending/unknown, not definitive failure; retry returns the same match result and settlement proceeds once |
| C07 | P1 | Stop after cancellation commit, before its response | Stable cancel retry returns the same release result; no second UNLOCK |
| C08 | P1 | Deploy an older application version while settlement is pending | New intents stop first; drain or preserve pending work, verify schema version, then roll back; old gem is never pointed at split state |

## 6. Service Downtime (`D`)

These scenarios assume data survives the restart unless the case explicitly references a data-rollback scenario.

| ID | Priority | Down component and timing | Expected result and recovery assertions |
| --- | --- | --- | --- |
| D01 | P1 | Matching Redis is down before intent declaration | No hold or caller success; retry after recovery uses the same order ID |
| D02 | P0 | Account Redis goes down around `reserve_hold.lua`; commit outcome is initially unknown | No match proceeds without proof of hold; retry returns the first hold or confirms no hold, never both |
| D03 | P0 | Matching Redis goes down after reserve, before match | Hold remains and alerts if aged; no automatic TTL release; recovery resumes or fences the intent |
| D04 | P0 | Matching Redis goes down after match commit, before response/outbox read | If state survives, the same outbox batch is available after restart and settles once; lost state escalates to R01 |
| D05 | P0 | Account Redis is unavailable before settlement Lua executes | Event stays pending with no ACK; balances remain held; recovery resumes pending-first |
| D06 | P0 | Account Redis commits settlement but connection fails before ACK | If state survives, redelivery returns the first result with no new balance/fee/ledger effect; lost state escalates to R03 |
| D07 | P0 | Worker dies after `XREADGROUP`, before settlement | Entry remains in its PEL; restarted worker handles it before any new event |
| D08 | P0 | Worker dies after settlement, before ACK; a second worker claims the entry | Persistent dedup permits one financial effect; ACK/recovery completes safely |
| D09 | P0 | PostgreSQL is unavailable in strict mode before journal append or final response | Strict operation stops before final success; no unjournaled ACK; replay resumes without a new order ID |
| D10 | P1 | Both Redis instances and the worker stop together | New writes stay disabled until a coherent checkpoint, watermarks, epochs, holds, and pending batches pass validation |

## 7. Data Rollback and Failover (`R`)

Each case records whether the caller had received a final success. Baseline mode may legally end in `RECOVERY_REQUIRED`; it must not guess.

| ID | Priority | Rollback/failover | Expected result and recovery assertions |
| --- | --- | --- | --- |
| R01 | P0 | Matching Redis loses committed book/outbox state after a hold exists | Baseline detects mismatch and halts if evidence is insufficient; strict mode reconstructs the same batch from journal |
| R02 | P0 | Account Redis loses a hold after matching accepted the order | Settlement does not invent a replacement hold; strict mode restores a coherent checkpoint and replays reserve + match |
| R03 | P0 | Account Redis loses settlement while matching retained ACK/outbox state | Watermark/dedup mismatch is detected; strict replay occurs only after coherent account restoration |
| R04 | P0 | Account retained settlement while matching rolled back the corresponding book/outbox | Orphan settlement is detected; no sequence reuse or second settlement; journal arbitrates strict recovery |
| R05 | P0 | Old and new primaries accept writes during failover | Stale epoch is fenced and cannot match or settle; new epoch remains authoritative |
| R06 | P0 | Matching and account Redis restore different points in time | New writes remain stopped until both sides share a coherent journal/checkpoint watermark |
| R07 | P0 | Operator attempts to replay an old journal segment into a newer live account state | Replay is rejected; no direct additive replay over newer balances |
| R08 | P1 | Roll back a legacy migration before and after accepting new split orders, as two variants | Before new orders, checkpoint rollback is allowed; afterwards, a settled-watermark reverse migration is required |

## 8. Outbox and Ordering Failures (`O`)

| ID | Priority | Fault or boundary | Expected result and assertions |
| --- | --- | --- | --- |
| O01 | P0 | Deliver the same trade event repeatedly, including different stream IDs | Stable `event_id` produces one financial effect; transport IDs are not the dedup key |
| O02 | P0 | Reuse an `event_id` with a changed amount, fee, or hold sequence | `SETTLEMENT_PAYLOAD_MISMATCH`; no balance, batch progress, or ACK mutation |
| O03 | P0 | Deliver hold sequence 3 before sequence 2 | Account rejects the gap without mutation; later delivery of 2 allows 2 then 3 to settle |
| O04 | P0 | A pending event fails while newer events for the same hold are available | Head-of-line ordering blocks the dependent events; no partial watermark advance |
| O05 | P1 | Two workers concurrently process the same event | Atomic dedup elects one effect; both termination and ACK handling are safe |
| O06 | P0 | A batch reports N events but only N-1 arrive, or an intermediate event is missing | Order does not become `SETTLED`; watermark stops before the gap and recovery is requested |
| O07 | P0 | GC runs with unequal archived, settled, and ACK watermarks | Only the contiguous eligible prefix is removed; entries above the minimum watermark remain replayable |
| O08 | P1 | Outbox exceeds configured length/age backpressure | New intents slow or stop with explicit metrics; unsettled events are never trimmed to restore throughput |

## 9. Invariant Assertions After Every Scenario

```text
available >= 0
reserved >= 0
sum(open holds) + documented unsettled holds == aggregate reserved at the watermark
one event_id -> one financial effect
one intent + request_hash -> one legal command history
per-user-asset ledger sequence has no duplicate committed entry
per-hold applied sequence has no committed gap
each batch's asset debits == credits + fees
post-balance fields in account_ledger equal the balance at the same settlement point
every final success has the required journal and account evidence
```

A scenario that intentionally ends in `RECOVERY_REQUIRED` passes only if it also proves that no unsafe automatic correction occurred.

## 10. Suggested RSpec Shape

```ruby
RSpec.describe 'D06 account commit succeeds before ACK connection loss' do
  it 'replays without a second financial effect' do
    fixture = seed_shared_book
    fault.inject(:settlement_committed) { |ctx| ctx.account_client.raise_connection_lost }

    first = submit_and_wait_for_failure(fixture.buy_order)
    expect(first).to be_pending_or_unknown

    restart_account_redis
    recovery.run_until_idle

    expect(settlement_for(fixture.buy_order).status).to eq('SETTLED')
    expect(ledger_effect_for(fixture.buy_order)).to eq(fixture.expected_ledger_effect)
    expect(invariant_checker).to be_valid_at(recovery.watermark)
  end
end
```

This is illustrative pseudocode. Production test code must use real connection/process failure at the named boundary, not only mock an error return.

## 11. Milestone Mapping

| Milestone | Scenario IDs that must be implemented in that phase |
| --- | --- |
| M1 contracts and harness | B03, B08, fixture safety, fault-point determinism |
| M2 holds and settlement | B01, B02, O01, O02, O03 |
| M3 LIMIT matching | B04, B05, B06, B07, B09, C05, C06 |
| M4 worker and cancellation | B12, C01, C02, C03, C04, C07, C08, D05, D06, D07, D08, O04, O05, O06, O07, O08 |
| M5 MARKET and recovery | B10, B11, D01, D02, D03, D04, D10, R05 |
| M6 journal and migration | D09, R01, R02, R03, R04, R06, R07, R08 |
| M7 release candidate | Every P0, repeated race/soak variants, and all P1 scenarios |

P0 scenarios block the milestone that introduces the corresponding code. P1 scenarios block the release candidate unless explicitly deferred with a documented reason and a non-production default.
