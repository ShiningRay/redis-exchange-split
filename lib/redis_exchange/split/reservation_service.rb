# frozen_string_literal: true

module RedisExchange
  module Split
    # Creates and inspects account-side holds. A hold is the only way funds move
    # from available to reserved; it is created exactly once per order id.
    class ReservationService
      attr_reader :redis, :scripts, :clock

      def initialize(redis:, scripts:, clock:)
        @redis = redis
        @scripts = scripts
        @clock = clock
      end

      def reserve(order_id:, user_id:, symbol:, side:, order_type:, asset:, amount:,
                  request_hash:, config_version: 0, timestamp_ms: nil)
        scripts.fetch('reserve_hold.lua').call_json(
          redis,
          keys: [
            Keys.hold(order_id),
            Keys.balance(user_id),
            Keys.ledger_seq(user_id, asset),
            Keys.account_ledger,
            Keys.order_settlement(order_id)
          ],
          argv: [
            order_id,
            user_id,
            symbol,
            side,
            order_type,
            asset,
            request_hash,
            amount.to_s,
            (timestamp_ms || clock.now_ms).to_s,
            config_version.to_s
          ]
        )
      end

      def hold(order_id)
        raw = redis.hgetall(Keys.hold(order_id))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym).tap do |hold|
          %i[original_amount remaining_amount last_hold_seq].each do |field|
            hold[field] = Integer(hold[field]) if hold[field]&.match?(/\A-?\d+\z/)
          end
        end
      end

      def order_settlement(order_id)
        raw = redis.hgetall(Keys.order_settlement(order_id))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym)
      end

      # Balance snapshot in balance units.
      def balance(user_id, asset)
        available, reserved = redis.hmget(Keys.balance(user_id), "#{asset}:available", "#{asset}:reserved")
        { available: (available || 0).to_i, reserved: (reserved || 0).to_i }
      end

      def balances(user_id)
        raw = redis.hgetall(Keys.balance(user_id))
        raw.each_with_object({}) do |(field, value), acc|
          asset, bucket = field.split(':', 2)
          acc[asset] ||= { available: 0, reserved: 0 }
          acc[asset][bucket.to_sym] = value.to_i if %w[available reserved].include?(bucket)
        end
      end
    end
  end
end
