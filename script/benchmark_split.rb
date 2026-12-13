#!/usr/bin/env ruby
# frozen_string_literal: true

# Measures the split engine against a disposable pair of Redis databases.
#
#   SPLIT_MATCHING_URL=redis://127.0.0.1:6379/12 \
#   SPLIT_ACCOUNT_URL=redis://127.0.0.1:6379/11 \
#   MATCHING_ORDERS=500 bundle exec ruby script/benchmark_split.rb
#
# The output is JSON so results can be archived and compared between commits.

require 'json'
require 'redis'
require_relative '../lib/redis_exchange/split'

matching = Redis.new(url: ENV['SPLIT_MATCHING_URL'] || 'redis://127.0.0.1:6379/12')
account = Redis.new(url: ENV['SPLIT_ACCOUNT_URL'] || 'redis://127.0.0.1:6379/11')
matching.flushdb
account.flushdb

orders = (ENV['MATCHING_ORDERS'] || 500).to_i
base_scale = 100_000_000
quote_scale = 100
client = RedisExchange::Split::Client.new(matching_redis: matching, account_redis: account, settlement_mode: :async)

client.seed_asset(asset: 'BTC', balance_scale: base_scale)
client.seed_asset(asset: 'USDT', balance_scale: quote_scale)
client.seed_market(symbol: 'BTCUSDT', base_asset: 'BTC', quote_asset: 'USDT',
                   price_scale: 100, quantity_scale: 100_000_000,
                   maker_fee_bps: 5, taker_fee_bps: 10, min_qty: 1, min_notional: 1)
client.add_funds(user_id: 'seller', asset: 'BTC', amount: orders * base_scale)
client.add_funds(user_id: 'buyer', asset: 'USDT', amount: orders * 3_000_000)

def elapsed
  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  yield
  Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
end

def rate(count, seconds)
  return 0.0 if seconds.zero?

  (count / seconds).round(2)
end

# Resting orders: keep SELL prices above BUY prices so nothing matches.
rest_seconds = elapsed do
  orders.times do |index|
    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: "rest-#{index}",
                             user_id: 'seller', price: 3_100_000 + index, quantity: 1_000_000)
  end
end

settle_seconds = elapsed { client.run_settlement_worker(symbol: 'BTCUSDT', max_batches: (orders * 2) + 10) }

# Crossing orders: each taker consumes part of one resting order.
cross_seconds = elapsed do
  count = [orders, 50].min
  count.times do |index|
    client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: "take-#{index}",
                             user_id: 'buyer', price: 3_100_000 + index, quantity: 500_000)
  end
end
settle_cross_seconds = elapsed { client.run_settlement_worker(symbol: 'BTCUSDT', max_batches: (orders * 2) + 50) }

# Sync-style wait for one command, with the worker drained after the submit.
latency_samples = []
10.times do |index|
  order_id = "latency-#{index}"
  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: order_id,
                           user_id: 'seller', price: 3_500_000 + index, quantity: 1_000_000)
  client.run_settlement_worker(symbol: 'BTCUSDT')
  latency_samples << (Process.clock_gettime(Process::CLOCK_MONOTONIC) - started)
end

recovery_started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
recovery = client.reconcile('BTCUSDT')
recovery_seconds = Process.clock_gettime(Process::CLOCK_MONOTONIC) - recovery_started

report = {
  generated_at: Time.now.utc.iso8601,
  orders: orders,
  matching_orders_per_second: rate(orders, rest_seconds),
  settlement_events_per_second: rate(orders + [orders, 50].min, settle_seconds + settle_cross_seconds),
  crossing_orders_per_second: rate([orders, 50].min, cross_seconds),
  sync_latency_ms: {
    p50: (latency_samples.sort[latency_samples.length / 2] * 1000).round(2),
    max: (latency_samples.max * 1000).round(2)
  },
  outbox: client.metrics('BTCUSDT').slice(:outbox_length, :unsettled_count, :oldest_unsettled_age_ms,
                                          :outbox_seq, :ack_seq, :account_settled_seq),
  recovery_time_ms: (recovery_seconds * 1000).round(2),
  reconciliation_ok: recovery[:ok]
}

puts JSON.pretty_generate(report)
