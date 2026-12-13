#!/usr/bin/env ruby
# frozen_string_literal: true

# Rehearses or applies a legacy -> split migration from a JSON snapshot.
#
#   bundle exec ruby script/migrate_legacy.rb --plan snapshot.json
#   bundle exec ruby script/migrate_legacy.rb --apply snapshot.json
#   bundle exec ruby script/migrate_legacy.rb --verify snapshot.json
#
# The snapshot format is documented in docs/runbook.md. --apply refuses to run
# unless the plan passes, and never dual-writes balances.

require 'json'
require 'redis'
require_relative '../lib/redis_exchange/split'

mode = ARGV[0]
path = ARGV[1]
abort 'usage: migrate_legacy.rb --plan|--apply|--verify snapshot.json' unless %w[--plan --apply --verify].include?(mode) && path

snapshot = JSON.parse(File.read(path))
matching = Redis.new(url: ENV['SPLIT_MATCHING_URL'] || 'redis://127.0.0.1:6379/0')
account = Redis.new(url: ENV['SPLIT_ACCOUNT_URL'] || 'redis://127.0.0.1:6379/1')
migration = RedisExchange::Split::LegacyMigration.new(matching: matching, account: account)

result = case mode
         when '--plan' then migration.plan(snapshot)
         when '--apply' then migration.apply!(snapshot)
         when '--verify' then migration.verify!(snapshot)
         end
puts JSON.pretty_generate(result)
exit(result[:ok] ? 0 : 1)
