# frozen_string_literal: true

require 'digest'
require 'json'

module RedisExchange
  module Split
    # Immutable, canonical value objects shared by both Redis domains.
    #
    # Money is always a scaled integer rendered as a decimal string. Nothing in
    # this file may produce a float: a single rounding difference between the
    # matching and account sides would break reconciliation.
    module Contracts
      REQUEST_SCHEMA_VERSION = 1
      EVENT_SCHEMA_VERSION = 1

      SIDES = %w[BUY SELL].freeze
      ORDER_TYPES = %w[LIMIT MARKET].freeze

      # Canonical field order for request hashing. A field missing from the
      # request is hashed as the literal string "-" so that an absent and an
      # empty value never collide, and adding a field in a later schema version
      # cannot silently reuse an old hash.
      REQUEST_FIELDS = %w[
        symbol
        side
        order_type
        order_id
        user_id
        price_limit
        price_cap
        quantity
        quote_budget
      ].freeze

      module_function

      # Canonical, process-stable encoding of a request. Only integers,
      # uppercase enums and opaque identifiers are allowed.
      def canonical_request(fields)
        payload = REQUEST_FIELDS.each_with_object({}) do |name, acc|
          value = fields[name.to_sym]
          acc[name] = normalize_scalar(value)
        end
        "v#{REQUEST_SCHEMA_VERSION}:#{JSON.generate(payload)}"
      end

      def request_hash(fields)
        ::Digest::SHA256.hexdigest(canonical_request(fields))
      end

      # Canonical encoding of one settlement event. Field set is fixed and is
      # part of the schema version: the account side stores the hash of the
      # first delivery and rejects a different hash for the same event id.
      EVENT_FIELDS = %w[
        schema_version
        event_type
        event_id
        symbol
        epoch
        event_seq
        match_seq
        hold_seq
        batch_id
        event_index
        event_count
        order_id
        user_id
        side
        counterparty_order_id
        counterparty_user_id
        base_asset
        quote_asset
        price
        quantity
        quote
        base_debit
        quote_debit
        base_credit
        quote_credit
        taker_fee
        maker_fee
        taker_fee_asset
        maker_fee_asset
        release_asset
        release_amount
        hold_state
        order_status
        order_remaining
        terminal
        occurred_at
        config_version
      ].freeze

      def canonical_event(fields)
        payload = EVENT_FIELDS.each_with_object({}) do |name, acc|
          acc[name] = normalize_scalar(fields[name.to_sym] || fields[name])
        end
        "ev#{EVENT_SCHEMA_VERSION}:#{JSON.generate(payload)}"
      end

      def event_hash(fields)
        ::Digest::SHA256.hexdigest(canonical_event(fields))
      end

      def normalize_scalar(value)
        case value
        when nil then '-'
        when Integer then value.to_s
        when String then value
        when Symbol then value.to_s
        when true then '1'
        when false then '0'
        else
          if value.respond_to?(:to_int)
            value.to_int.to_s
          else
            raise ConfigurationError, "non-canonical request value: #{value.inspect}"
          end
        end
      end

      # Parse an integer that must arrive as a decimal string. Returns nil for
      # nil, raises for anything that is not an exact integer representation.
      def integer(value, field)
        return nil if value.nil?

        string = value.to_s
        return string.to_i if string.match?(/\A-?\d+\z/)

        raise ConfigurationError, "#{field} must be an integer string, got #{string.inspect}"
      end
    end

    # One settlement event as written by the matching domain and re-verified by
    # the account domain.
    class SettlementEvent
      attr_reader :fields

      def initialize(fields)
        @fields = fields.each_with_object({}) do |(key, value), acc|
          acc[key.to_sym] = value
        end.freeze
        freeze
      end

      def [](key)
        fields[key.to_sym]
      end

      def event_id = self[:event_id]
      def event_seq = Contracts.integer(self[:event_seq], :event_seq)
      def hold_seq = Contracts.integer(self[:hold_seq], :hold_seq)
      def batch_id = self[:batch_id]
      def event_index = Contracts.integer(self[:event_index], :event_index)
      def event_count = Contracts.integer(self[:event_count], :event_count)
      def epoch = Contracts.integer(self[:epoch], :epoch)

      def payload_hash
        @payload_hash ||= Contracts.event_hash(fields)
      end

      def to_h
        fields.dup
      end
    end

    # Frozen snapshot of one order request. Built once by the client and then
    # passed unchanged through every step of the protocol.
    class OrderRequest
      attr_reader :symbol, :side, :order_type, :order_id, :user_id,
                  :price_limit, :price_cap, :quantity, :timestamp_ms

      def initialize(symbol:, side:, order_type:, order_id:, user_id:, quantity:,
                     price_limit: 0, price_cap: 0, timestamp_ms: nil)
        @symbol = symbol.to_s
        @side = side.to_s.upcase
        @order_type = order_type.to_s.upcase
        @order_id = order_id.to_s
        @user_id = user_id.to_s
        @quantity = quantity.to_i
        @price_limit = price_limit.to_i
        @price_cap = price_cap.to_i
        @timestamp_ms = timestamp_ms&.to_i
        @request_hash = Contracts.request_hash(hash_fields)
        freeze
      end

      def buy?
        side == 'BUY'
      end

      def limit?
        order_type == 'LIMIT'
      end

      def hash_fields
        {
          symbol: symbol,
          side: side,
          order_type: order_type,
          order_id: order_id,
          user_id: user_id,
          price_limit: limit? ? price_limit : 0,
          price_cap: order_type == 'MARKET' ? price_cap : 0,
          quantity: quantity
        }
      end

      def request_hash
        @request_hash
      end

      def to_h
        hash_fields.merge(request_hash: request_hash)
      end
    end
  end
end
