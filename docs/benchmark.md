# Benchmark

`script/benchmark_split.rb` measures the split engine on disposable Redis instances.

```bash
SPLIT_MATCHING_URL=redis://127.0.0.1:6379/12 \
SPLIT_ACCOUNT_URL=redis://127.0.0.1:6379/11 \
MATCHING_ORDERS=500 bundle exec ruby script/benchmark_split.rb
```

It reports:

- resting/matching order throughput (commands per second);
- settlement events per second (account-side applies);
- sync-style latency for submit-then-drain;
- outbox length, unsettled count, oldest unsettled age, and watermarks;
- reconciliation time and result.

## Sample run

Recorded on a local Apple Silicon Mac with Ruby 4.0.10 and Redis 8.10, 60 resting
orders. Numbers are indicative only; they are not a production capacity claim.

```json
{
  "matching_orders_per_second": 293.72,
  "settlement_events_per_second": 2068.91,
  "crossing_orders_per_second": 1402.64,
  "sync_latency_ms": { "p50": 2.13, "max": 3.57 },
  "outbox": { "outbox_length": 170, "unsettled_count": 0, "oldest_unsettled_age_ms": 340 },
  "recovery_time_ms": 26.1,
  "reconciliation_ok": true
}
```

Treat the first run as a warm-up and compare only same-machine, same-config runs.
