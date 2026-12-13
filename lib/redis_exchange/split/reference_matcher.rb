# frozen_string_literal: true

module RedisExchange
  module Split
    # Pure Ruby price-time reference model used by differential tests.
    #
    # It mirrors the matching conventions of match_order.lua without touching
    # Redis: BUY orders consume the lowest ask, SELL orders the highest bid,
    # FIFO within a price, receive-side fees, and the same integer flooring. It
    # is intentionally small and is not used on the order path.
    class ReferenceMatcher
      Trade = Struct.new(
        :maker_order_id, :maker_user_id, :taker_side, :price, :quantity, :quote,
        :taker_fee, :maker_fee, keyword_init: true
      )

      Result = Struct.new(
        :status, :trades, :executed_quantity, :executed_quote,
        :taker_quote_spent, :taker_quote_received, :taker_base_received,
        :taker_base_sold, :taker_fee_paid, :maker_fee_charged, keyword_init: true
      )

      attr_reader :quantity_scale, :price_scale, :base_scale, :quote_scale,
                  :maker_fee_bps, :taker_fee_bps

      def initialize(quantity_scale:, price_scale:, base_scale:, quote_scale:,
                     maker_fee_bps:, taker_fee_bps:)
        @quantity_scale = quantity_scale
        @price_scale = price_scale
        @base_scale = base_scale
        @quote_scale = quote_scale
        @maker_fee_bps = maker_fee_bps
        @taker_fee_bps = taker_fee_bps
      end

      # @param book [Array<Hash>] resting makers in queue order; keys:
      #   order_id, user_id, side, price, quantity, maker_fee_bps (optional)
      # @param taker [Hash] side, price_limit, quantity, taker_fee_bps (optional)
      def match(book:, taker:)
        side = taker.fetch(:side).to_s.upcase
        is_buy = side == 'BUY'
        opposite = is_buy ? 'SELL' : 'BUY'
        limit = taker.fetch(:price_limit).to_i
        remaining = taker.fetch(:quantity).to_i
        effective_taker_bps = taker[:taker_fee_bps] || taker_fee_bps

        makers = book.select { |order| order[:side].to_s.upcase == opposite }
        makers = if is_buy
                   makers.sort_by { |order| [order[:price].to_i, order[:sequence].to_i] }
                 else
                   makers.sort_by { |order| [-order[:price].to_i, order[:sequence].to_i] }
                 end

        trades = []
        executed_quantity = 0
        executed_quote = 0
        taker_quote_spent = 0
        taker_quote_received = 0
        taker_base_received = 0
        taker_base_sold = 0
        taker_fee_paid = 0
        maker_fee_charged = 0

        makers.each do |maker|
          break if remaining.zero?

          maker_price = maker[:price].to_i
          next if limit.positive? && (is_buy ? maker_price > limit : maker_price < limit)

          available = maker[:quantity].to_i
          next if available <= 0

          trade_qty = [remaining, available].min
          trade_quote = (maker_price * trade_qty) / quantity_scale
          base_factor = base_scale / quantity_scale
          quote_factor = quote_scale / price_scale
          trade_qty_balance = trade_qty * base_factor
          trade_quote_balance = trade_quote * quote_factor
          maker_bps = maker.fetch(:maker_fee_bps, maker_fee_bps).to_i

          if is_buy
            taker_fee = fee(trade_qty_balance, effective_taker_bps)
            maker_fee = fee(trade_quote_balance, maker_bps)
            taker_quote_spent += trade_quote
            taker_base_received += trade_qty
          else
            taker_fee = fee(trade_quote_balance, effective_taker_bps)
            maker_fee = fee(trade_qty_balance, maker_bps)
            taker_quote_received += trade_quote
            taker_base_sold += trade_qty
          end

          trades << Trade.new(
            maker_order_id: maker[:order_id],
            maker_user_id: maker[:user_id],
            taker_side: side,
            price: maker_price,
            quantity: trade_qty,
            quote: trade_quote,
            taker_fee: taker_fee,
            maker_fee: maker_fee
          )

          taker_fee_paid += taker_fee
          maker_fee_charged += maker_fee
          executed_quantity += trade_qty
          executed_quote += trade_quote
          remaining -= trade_qty
        end

        status = if remaining.zero? then 'FILLED'
                 elsif executed_quantity.positive? then 'PARTIALLY_FILLED'
                 else 'OPEN'
                 end

        Result.new(
          status: status,
          trades: trades,
          executed_quantity: executed_quantity,
          executed_quote: executed_quote,
          taker_quote_spent: taker_quote_spent,
          taker_quote_received: taker_quote_received,
          taker_base_received: taker_base_received,
          taker_base_sold: taker_base_sold,
          taker_fee_paid: taker_fee_paid,
          maker_fee_charged: maker_fee_charged
        )
      end

      private

      def fee(balance_units, bps)
        return 0 if bps.nil? || bps <= 0 || balance_units <= 0

        (balance_units * bps) / 10_000
      end
    end
  end
end
