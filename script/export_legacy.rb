#!/usr/bin/env ruby
# frozen_string_literal: true

# Exports a quiesced legacy redis-exchange Redis into a versioned migration
# snapshot. The legacy instance is only read.
#
#   LEGACY_REDIS_URL=redis://127.0.0.1:6379/0 \
#     bundle exec ruby script/export_legacy.rb --output migration-snapshot.json
#
# Optional flags:
#   --with-ledger     include account_ledger entries for ledger continuity checks
#   --output PATH     snapshot file (required)

require 'json'
require 'redis'
require_relative '../lib/redis_exchange/split'

output = nil
include_ledger = false
args = ARGV.dup
until args.empty?
  arg = args.shift
  case arg
  when '--output', '-o'
    output = args.shift
  when '--with-ledger'
    include_ledger = true
  else
    abort "unknown argument: #{arg}"
  end
end
abort 'usage: export_legacy.rb --output snapshot.json [--with-ledger]' if output.nil? || output.empty?

redis = Redis.new(url: ENV['LEGACY_REDIS_URL'] || 'redis://127.0.0.1:6379/0')
exporter = RedisExchange::Split::LegacyExporter.new(redis: redis, include_ledger: include_ledger)

begin
  snapshot = exporter.export
rescue RedisExchange::Split::LegacyExporter::ExportError => e
  warn "export refused: #{e.message}"
  exit 1
end

File.write(output, JSON.pretty_generate(snapshot))
File.chmod(0o600, output)

summary = {
  output: output,
  schema_version: snapshot['schema_version'],
  captured_at: snapshot['captured_at'],
  fingerprint: snapshot['fingerprint'],
  markets: snapshot['markets'].keys,
  orders: snapshot['orders'].length,
  balances: snapshot['balances'].keys.length,
  ledger_exported: snapshot.key?('ledger')
}
puts JSON.pretty_generate(summary)
