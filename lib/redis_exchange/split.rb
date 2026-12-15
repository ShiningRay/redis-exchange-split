# frozen_string_literal: true

require_relative 'split/version'
require_relative 'split/errors'
require_relative 'split/contracts'
require_relative 'split/decimal'
require_relative 'split/keys'
require_relative 'split/clock'
require_relative 'split/lua_script'
require_relative 'split/configuration'
require_relative 'split/matching_engine'
require_relative 'split/reservation_service'
require_relative 'split/settlement_service'
require_relative 'split/settlement_worker'
require_relative 'split/recovery_manager'
require_relative 'split/fault_injector'
require_relative 'split/command_coordinator'
require_relative 'split/journal'
require_relative 'split/postgres_journal'
require_relative 'split/stream_consumer'
require_relative 'split/outbox_gc'
require_relative 'split/reconciliation_service'
require_relative 'split/legacy_exporter'
require_relative 'split/legacy_migration'
require_relative 'split/checkpoint_service'
require_relative 'split/reference_matcher'
require_relative 'split/client'

module RedisExchange
  # Two-Redis matching and settlement components.
  module Split
  end
end
