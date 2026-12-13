# frozen_string_literal: true

require 'digest'

module RedisExchange
  module Split
    # Applies settlement events in the account domain and exposes the resulting
    # watermarks and order settlement states.
    class SettlementService
      attr_reader :redis, :scripts, :clock

      def initialize(redis:, scripts:, clock:)
        @redis = redis
        @scripts = scripts
        @clock = clock
      end

      # @param payload [String] the exact JSON payload stored in the outbox
      # @return [Hash] the account script reply
      def settle(payload, received_at_ms: nil)
        event = JSON.parse(payload)
        symbol = event['symbol']
        event_id = event['event_id']
        batch_id = event['batch_id']
        order_id = event['order_id']
        payload_hash = Digest::SHA256.hexdigest(payload)

        scripts.fetch('settle_event.lua').call_json(
          redis,
          keys: [
            Keys.settlement(event_id),
            Keys.batch(batch_id),
            Keys.order_settlement(order_id),
            Keys.settled_seq(symbol),
            Keys.account_epoch(symbol),
            Keys.settled_trades(symbol),
            Keys.market_config(symbol),
            Keys.account_ledger
          ],
          argv: [payload, payload_hash, (received_at_ms || clock.now_ms).to_s]
        )
      end

      def payload_hash(payload)
        Digest::SHA256.hexdigest(payload)
      end

      def batch(batch_id)
        raw = redis.hgetall(Keys.batch(batch_id))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym)
      end

      def batch_state(batch_id)
        redis.hget(Keys.batch(batch_id), 'state')
      end

      def order_settlement(order_id)
        raw = redis.hgetall(Keys.order_settlement(order_id))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym)
      end

      def settlement(event_id)
        raw = redis.hgetall(Keys.settlement(event_id))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym)
      end

      def settled_seq(symbol)
        (redis.get(Keys.settled_seq(symbol)) || 0).to_i
      end

      def ack_seq(symbol)
        (redis.get(Keys.ack_seq(symbol)) || 0).to_i
      end

      def archived_seq(symbol)
        (redis.get(Keys.archived_seq(symbol)) || 0).to_i
      end

      # Mark settlement as halted for a symbol. Never guessed away automatically.
      def mark_recovery_required(symbol:, reason:, event_id: nil)
        redis.hincrby(Keys.recovery_required, symbol, 1)
        redis.hset(Keys.recovery_required, "#{symbol}:reason", reason.to_s)
        redis.hset(Keys.recovery_required, "#{symbol}:event_id", event_id.to_s) if event_id
        if event_id
          order_id = nil
          order_id = redis.hget(Keys.settlement(event_id), 'order_id')
          redis.hset(Keys.order_settlement(order_id), 'state', 'RECOVERY_REQUIRED') if order_id && order_id != ''
        end
      end

      def recovery_required_count(symbol)
        (redis.hget(Keys.recovery_required, symbol) || 0).to_i
      end
    end
  end
end
