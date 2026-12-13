# Failure Matrix and Correctness Tests

This matrix is a release checklist. A passing happy-path matching suite is not sufficient.

See `docs/test-scenarios.md` for concrete fixtures, named injection points, downtime-versus-data-rollback distinctions, and milestone mapping.

## Global Invariants

Every test asserts the relevant invariants after recovery:

- `available >= 0` and `reserved >= 0` for every user/asset.
- An `event_id` has exactly one financial effect.
- A repeated `order_id` or `event_id` with a different payload is rejected, never silently accepted.
- A hold is never released while a later match under the same intent can still commit.
- Trade and cancellation events for one hold are applied in hold-sequence order.
- For each asset and settlement batch, debits equal credits plus fees.
- No outbox event is removed before its required archive and acknowledgement watermarks.
- An ambiguous state becomes `RECOVERY_REQUIRED`, not a guessed balance adjustment.

## Protocol and Crash Cases

| ID | Injection point or fault | Required behavior | Required verification |
| --- | --- | --- | --- |
| F01 | Same reserve request delivered twice | Return first hold/result; one LOCK effect | Balance, hold, ledger count |
| F02 | Same order ID with changed request | `REQUEST_HASH_MISMATCH`; no state change | Intent/hold absence or unchanged original |
| F03 | Crash after intent declaration, before reserve | No funds move; recovery can abort or resume same intent | No hold, no order-book mutation |
| F04 | Crash after reserve, before match | Hold remains; recovery fences intent before release or resumes match | No timeout-only unlock |
| F05 | Reservation fails | Intent becomes abortable; no match can execute | No hold, no outbox event |
| F06 | Simulation/planning returns business error | No book, order, stream, or balance mutation | Full key comparison before/after |
| F07 | Crash after match commit, before worker reads | Outbox remains; balances stay held until replay | Event eventually settles once |
| F08 | Crash during account settlement before commit | No final result/ACK; pending entry retries | Original holds remain valid |
| F09 | Crash after account commit, before ACK | Redelivery returns first settlement result | Balances, fees, and ledger unchanged on retry |
| F10 | Two workers receive/claim the same event | Atomic settlement record elects one effect; both can safely finish | One financial effect, valid ACK handling |
| F11 | Pending event fails while newer events exist | Worker does not skip ordering dependencies | No later hold sequence is applied |
| F12 | Cancel and match race | Matching domain chooses one order; account applies that sequence | No double release or negative hold |
| F13 | Cancel response lost after book commit | Stable cancel retry returns same state and release result | No second refund |
| F14 | Stream length pressure or manual GC attempt | Unsettled/out-of-watermark entries remain | Oldest pending event still replayable |
| F15 | Stale matching writer after epoch change | `EPOCH_FENCED`; no new match or settlement | New epoch state remains intact |
| F16 | Same settlement ID with altered leg/fee | `SETTLEMENT_PAYLOAD_MISMATCH`; halt | No balance or ACK change |
| F17 | Audit while settlement is pending | Pending holds/events are included, not treated as surplus | No automatic unlock/fix |

## Durability and Failover Cases

| ID | Fault | Baseline Redis profile | Strict journal profile |
| --- | --- | --- | --- |
| F18 | Matching loses recent book/outbox writes | Detect mismatch; halt if no authoritative evidence | Reconstruct/replay the same batch from journal |
| F19 | Account loses a hold after match acceptance | Detect missing hold; do not invent a settlement | Restore coherent checkpoint and replay reserve + match |
| F20 | Account loses settlement after matching retained ACK | Detect watermark/dedup mismatch | Replay from journal after coherent account restore |
| F21 | Account retained settlement while matching rolled back | Detect orphan settlement/epoch conflict; halt | Arbitrate from journal and rebuild matching state |
| F22 | Both primaries accept writers during failover | Baseline configuration must prevent or halt on epoch conflict | Fencing plus journal authority rejects stale epoch |
| F23 | Journal is unavailable | New strict-mode operations stop before final acknowledgement | No unjournaled final response; recovery replays backlog |

For every durability case, the test must state the acknowledged response seen by the caller. Recovery requirements differ depending on whether a final response was acknowledged.

## Order-Type Cases

| ID | Case | Required behavior |
| --- | --- | --- |
| F24 | LIMIT BUY price improvement | Consume actual quote, preserve remaining hold, release dust at terminal state |
| F25 | LIMIT partial fill then cancel | Settle trades in order, then release only the remaining hold |
| F26 | MARKET order has no liquidity | Release the entire hold; no trade legs |
| F27 | MARKET BUY without cap | `PRICE_CAP_REQUIRED` before reserve |
| F28 | MARKET BUY exceeds capped budget/liquidity | Preserve documented all-or-nothing behavior; release correctly |
| F29 | Rounding dust on maker completion | One exact dust release with stable event ID |
| F30 | Precision overflow after several simulated trades | Entire command rejected before any Redis write |

## Fault Injection Mechanics

- Use deterministic test hooks between coordinator steps; do not rely only on random sleeps.
- Run matching and account Redis in independent disposable instances/databases.
- Inject duplicate delivery, out-of-order delivery, stale epochs, and worker crashes at the protocol boundary.
- Use real Redis restart/failover tests for durability claims; mocked connection errors are not durability evidence.
- Compare full relevant key state and ledger sequences after each recovery run.
- Run repeated cancel/match races and settlement replay so ordering assumptions are exercised beyond one scheduling order.

## Required Observability

- oldest unsettled outbox age and unsettled count per symbol;
- PEL size/age and claim/retry counts;
- settlement dedup hits and payload mismatches;
- holds by age/state, with unknown-intent holds highlighted;
- contiguous outbox, account-settled, archived, and ACK watermarks;
- current epoch and fenced-writer rejection count;
- `RECOVERY_REQUIRED` count, which always alerts and blocks automatic fix.
