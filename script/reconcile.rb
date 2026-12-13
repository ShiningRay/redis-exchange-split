#!/usr/bin/env ruby
# frozen_string_literal: true

# Runs watermark-aware reconciliation for one symbol and exits non-zero when the
# two domains do not agree. Intended for cron and post-recovery checks.
#
#   SPLIT_MATCHING_URL=... SPLIT_ACCOUNT_URL=... bundle exec ruby script/reconcile.rb BTCUSDT

require 'json'
require 'redis'
require_relative '../lib/redis_exchange/split'

symbol = ARGV[0] || ENV.fetch('SPLIT_SYMBOL', nil)
abort 'usage: reconcile.rb SYMBOL' if symbol.nil? || symbol.empty?

matching = Redis.new(url: ENV['SPLIT_MATCHING_URL'] || 'redis://127.0.0.1:6379/0')
account = Redis.new(url: ENV['SPLIT_ACCOUNT_URL'] || 'redis://127.0.0.1:6379/1')
client = RedisExchange::Split::Client.new(matching_redis: matching, account_redis: account)

report = client.reconcile(symbol)
puts JSON.pretty_generate(report)
exit(report[:ok] ? 0 : 1)
