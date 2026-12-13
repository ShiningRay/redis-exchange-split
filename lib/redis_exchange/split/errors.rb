# frozen_string_literal: true

module RedisExchange
  module Split
    # Business error codes shared by the Ruby client, the Lua scripts, and the
    # settlement worker. A business error is a normal, stable, caller-visible
    # rejection; it must never be confused with a transport failure.
    module Errors
      # Matching / account validation
      INVALID_ARGUMENTS = 'INVALID_ARGUMENTS'
      INVALID_ORDER_TYPE = 'INVALID_ORDER_TYPE'
      INVALID_SIDE = 'INVALID_SIDE'
      INVALID_PRICE_OR_QUANTITY = 'INVALID_PRICE_OR_QUANTITY'
      UNKNOWN_MARKET = 'UNKNOWN_MARKET'
      MARKET_MAINTENANCE = 'MARKET_MAINTENANCE'
      MARKET_HALTED = 'MARKET_HALTED'
      MARKET_CLOSED = 'MARKET_CLOSED'
      SYSTEM_MAINTENANCE = 'SYSTEM_MAINTENANCE'
      ASSET_NOT_CONFIGURED = 'ASSET_NOT_CONFIGURED'
      ASSET_SCALE_MISMATCH = 'ASSET_SCALE_MISMATCH'
      MIN_QTY_NOT_SATISFIED = 'MIN_QTY_NOT_SATISFIED'
      MIN_NOTIONAL_NOT_SATISFIED = 'MIN_NOTIONAL_NOT_SATISFIED'
      PRECISION_OVERFLOW = 'PRECISION_OVERFLOW'

      # Balance
      INSUFFICIENT_FUNDS = 'INSUFFICIENT_FUNDS'
      INVALID_AMOUNT = 'INVALID_AMOUNT'
      INVALID_ACTION = 'INVALID_ACTION'
      BALANCE_UNDERFLOW = 'BALANCE_UNDERFLOW'
      WITHDRAWAL_EXCEEDS_AVAILABLE = 'WITHDRAWAL_EXCEEDS_AVAILABLE'

      # Order identity and lifecycle
      DUPLICATE_ORDER_ID = 'DUPLICATE_ORDER_ID'
      REQUEST_HASH_MISMATCH = 'REQUEST_HASH_MISMATCH'
      UNKNOWN_ORDER = 'UNKNOWN_ORDER'
      ORDER_TERMINAL = 'ORDER_TERMINAL'
      NO_LIQUIDITY = 'NO_LIQUIDITY'
      PRICE_CAP_REQUIRED = 'PRICE_CAP_REQUIRED'
      BACKPRESSURE = 'BACKPRESSURE'
      UNSUPPORTED_IN_SPLIT_MODE = 'UNSUPPORTED_IN_SPLIT_MODE'
      MARKET_BUY_UNSUPPORTED = 'MARKET_BUY_UNSUPPORTED'

      # Holds and settlement ordering
      HOLD_NOT_FOUND = 'HOLD_NOT_FOUND'
      HOLD_SEQUENCE_CONFLICT = 'HOLD_SEQUENCE_CONFLICT'
      HOLD_STATE_CONFLICT = 'HOLD_STATE_CONFLICT'
      HOLD_AMOUNT_EXCEEDED = 'HOLD_AMOUNT_EXCEEDED'
      SETTLEMENT_PAYLOAD_MISMATCH = 'SETTLEMENT_PAYLOAD_MISMATCH'
      SETTLEMENT_SCHEMA_ERROR = 'SETTLEMENT_SCHEMA_ERROR'
      BATCH_SEQUENCE_CONFLICT = 'BATCH_SEQUENCE_CONFLICT'
      EVENT_EPOCH_MISMATCH = 'EVENT_EPOCH_MISMATCH'

      # Recovery / fencing
      EPOCH_FENCED = 'EPOCH_FENCED'
      RECOVERY_REQUIRED = 'RECOVERY_REQUIRED'
      INTENT_STATE_CONFLICT = 'INTENT_STATE_CONFLICT'

      ALL = constants.map { |name| const_get(name) }.freeze

      module_function

      def known?(code)
        ALL.include?(code.to_s)
      end
    end

    # Raised for configuration mistakes the caller must fix before any command
    # is accepted. Never used for business rejection: those are returned as
    # result hashes with an `:error` key.
    class ConfigurationError < StandardError; end

    # Raised when a caller-supplied argument is structurally unusable.
    class ArgumentError < ::ArgumentError; end

    # Raised when the settlement wait exceeds its deadline. The order state is
    # NOT a failure; the caller retries with the same order id.
    class SettlementTimeout < StandardError; end
  end
end
