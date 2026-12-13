# frozen_string_literal: true

module RedisExchange
  module Split
    # Thin typed wrapper around the matching-domain Lua scripts. It performs no
    # ordering decisions: CommandCoordinator owns the protocol.
    class MatchingEngine
      SIDES = %w[BUY SELL].freeze

      attr_reader :redis, :scripts, :clock

      def initialize(redis:, scripts:, clock:)
        @redis = redis
        @scripts = scripts
        @clock = clock
      end

      def declare_intent(request, timestamp_ms: nil)
        symbol = request.symbol
        market = redis.hgetall(Keys.market(symbol))
        base_asset = market['base_asset']
        quote_asset = market['quote_asset']
        base_key = base_asset ? Keys.asset(base_asset) : 'split:none'
        quote_key = quote_asset ? Keys.asset(quote_asset) : 'split:none'

        scripts.fetch('declare_intent.lua').call_json(
          redis,
          keys: [
            Keys.intent(request.order_id),
            Keys.epoch(symbol),
            Keys.market(symbol),
            base_key,
            quote_key,
            Keys.user_fees(request.user_id)
          ],
          argv: [
            request.order_id,
            request.user_id,
            symbol,
            request.side,
            request.order_type,
            request.order_type == 'MARKET' ? request.price_cap : request.price_limit,
            request.quantity,
            request.request_hash,
            timestamp_ms || clock.now_ms
          ]
        )
      end

      def mark_reserved(order_id:, symbol:, request_hash:, hold_seq:, reserved_asset:, reserved_amount:, timestamp_ms: nil)
        scripts.fetch('mark_intent_reserved.lua').call_json(
          redis,
          keys: [Keys.intent(order_id), Keys.epoch(symbol)],
          argv: [order_id, request_hash, hold_seq.to_s, (timestamp_ms || clock.now_ms).to_s,
                 reserved_asset, reserved_amount.to_s]
        )
      end

      def abort(order_id:, symbol:, request_hash:, user_id:, reason:, release_asset: nil,
                release_amount: 0, timestamp_ms: nil)
        scripts.fetch('abort_intent.lua').call_json(
          redis,
          keys: [
            Keys.intent(order_id),
            Keys.epoch(symbol),
            Keys.outbox_seq(symbol),
            Keys.settlement_outbox(symbol),
            Keys.outbox_index(symbol),
            Keys.batch_seq(symbol)
          ],
          argv: [
            order_id, request_hash, reason, (timestamp_ms || clock.now_ms).to_s,
            user_id, release_asset.to_s, release_amount.to_s
          ]
        )
      end

      def match(request, timestamp_ms: nil)
        symbol = request.symbol
        scripts.fetch('match_order.lua').call_json(
          redis,
          keys: [
            Keys.market(symbol),
            Keys.sequence(symbol),
            Keys.book(symbol, 'BUY'),
            Keys.book(symbol, 'SELL'),
            Keys.volume(symbol, 'BUY'),
            Keys.volume(symbol, 'SELL'),
            Keys.order(request.order_id),
            Keys.intent(request.order_id),
            Keys.outbox_seq(symbol),
            Keys.settlement_outbox(symbol),
            Keys.outbox_index(symbol),
            Keys.trades(symbol),
            Keys.orders(symbol),
            Keys.depth(symbol),
            Keys.ticker(symbol),
            Keys.batch_seq(symbol),
            Keys.epoch(symbol)
          ],
          argv: [
            request.order_id,
            request.user_id,
            symbol,
            request.side,
            request.order_type,
            request.order_type == 'MARKET' ? request.price_cap : request.price_limit,
            request.quantity,
            request.request_hash,
            (timestamp_ms || clock.now_ms).to_s
          ]
        )
      end

      def cancel(order_id:, user_id:, symbol:, cancel_hash:, timestamp_ms: nil)
        scripts.fetch('cancel_order.lua').call_json(
          redis,
          keys: [
            Keys.order(order_id),
            Keys.intent(order_id),
            Keys.epoch(symbol),
            Keys.outbox_seq(symbol),
            Keys.settlement_outbox(symbol),
            Keys.outbox_index(symbol),
            Keys.batch_seq(symbol),
            Keys.book(symbol, 'BUY'),
            Keys.book(symbol, 'SELL'),
            Keys.volume(symbol, 'BUY'),
            Keys.volume(symbol, 'SELL'),
            Keys.orders(symbol),
            Keys.depth(symbol),
            Keys.sequence(symbol)
          ],
          argv: [order_id, user_id, symbol, cancel_hash, (timestamp_ms || clock.now_ms).to_s]
        )
      end

      def order(order_id)
        raw = redis.hgetall(Keys.order(order_id))
        return nil if raw.empty?

        symbolize_order(raw)
      end

      def intent(order_id)
        raw = redis.hgetall(Keys.intent(order_id))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym)
      end

      # The durable public result for an order id: the live order hash while it
      # rests, otherwise the stored terminal match result.
      def order_result(order_id)
        live = order(order_id)
        return live if live

        stored = redis.hget(Keys.intent(order_id), 'match_result')
        return nil unless stored

        JSON.parse(stored, symbolize_names: true)
      end

      def cancel_result(order_id)
        raw = redis.hgetall(Keys.cancel(order_id))
        return nil if raw.empty?

        stored = raw['result']
        stored ? JSON.parse(stored, symbolize_names: true) : raw.transform_keys(&:to_sym)
      end

      private

      def symbolize_order(raw)
        result = raw.transform_keys(&:to_sym)
        %i[price quantity remaining created_at sequence executed_quote trade_count].each do |field|
          result[field] = Integer(result[field]) if result.key?(field) && result[field].to_s.match?(/\A-?\d+\z/)
        end
        result
      end
    end
  end
end
