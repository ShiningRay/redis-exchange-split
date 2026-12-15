#!/usr/bin/env ruby
# frozen_string_literal: true

# Rehearses or applies a legacy -> split migration from a snapshot produced by
# script/export_legacy.rb.
#
#   bundle exec ruby script/migrate_legacy.rb --plan snapshot.json
#   bundle exec ruby script/migrate_legacy.rb --apply snapshot.json
#   bundle exec ruby script/migrate_legacy.rb --verify snapshot.json
#
# Target Redis URLs come from SPLIT_MATCHING_URL and SPLIT_ACCOUNT_URL. --apply
# refuses to run unless the plan passes and both target databases are empty.
# --force explicitly wipes the target domains before applying (for retrying an
# interrupted migration on dedicated, quiesced databases only).

require 'json'
require 'redis'
require_relative '../lib/redis_exchange/split'

mode = ARGV.shift
path = nil
force = false
until ARGV.empty?
  arg = ARGV.shift
  if arg == '--force'
    force = true
  else
    path ||= arg
  end
end
abort 'usage: migrate_legacy.rb --plan|--apply|--verify snapshot.json [--force]' unless %w[--plan --apply --verify].include?(mode) && path

snapshot = JSON.parse(File.read(path))
matching = Redis.new(url: ENV['SPLIT_MATCHING_URL'] || 'redis://127.0.0.1:6379/0')
account = Redis.new(url: ENV['SPLIT_ACCOUNT_URL'] || 'redis://127.0.0.1:6379/1')
migration = RedisExchange::Split::LegacyMigration.new(matching: matching, account: account)

begin
  result = case mode
           when '--plan' then migration.plan(snapshot, check_target: true)
           when '--apply' then migration.apply!(snapshot, force: force)
           when '--verify' then migration.verify!(snapshot)
           end
rescue RedisExchange::Split::LegacyMigration::MigrationError => e
  result = { ok: false, errors: [e.message] }
end

puts JSON.pretty_generate(result)
exit(result[:ok] ? 0 : 1)
