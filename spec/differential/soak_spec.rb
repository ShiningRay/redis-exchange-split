# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M7: differential soak against the reference model' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def trade_rows(trades)
    trades.map do |trade|
      {
        maker_order_id: trade[:maker_order_id],
        taker_side: trade[:taker_side],
        price: trade[:price].to_i,
        quantity: trade[:quantity].to_i,
        quote: trade[:quote].to_i,
        taker_fee: trade[:taker_fee].to_i,
        maker_fee: trade[:maker_fee].to_i
      }
    end
  end

  it 'keeps the book, account, and reference model in agreement across a seeded run' do
    rng = Random.new(20_261_213)
    reference = RedisExchange::Split::ReferenceMatcher.new(
      quantity_scale: 100_000_000,
      price_scale: 100,
      base_scale: 100_000_000,
      quote_scale: 100,
      maker_fee_bps: 5,
      taker_fee_bps: 10
    )
    book = []
    order_index = 0

    40.times do |round|
      action = rng.rand
      if action < 0.65 || book.empty?
        side = rng.rand < 0.5 ? 'BUY' : 'SELL'
        user = side == 'BUY' ? 'buyer' : 'seller'
        price = 3_000_000 + ((rng.rand(11) - 5) * 10_000)
        quantity = 1_000_000 * (1 + rng.rand(5))
        price = [price, 1].max
        order_id = "soak-#{round}-#{order_index += 1}"

        expected = reference.match(
          book: book,
          taker: { side: side, price_limit: price, quantity: quantity, taker_fee_bps: 10 }
        )
        result = exchange.place_limit_order(
          symbol: 'BTCUSDT', side: side, order_id: order_id,
          user_id: user, price: price, quantity: quantity
        )
        expect(result[:ok]).to be(true), "round #{round}: #{result.inspect}"

        expect(trade_rows(result[:trades])).to eq(trade_rows(expected.trades.map(&:to_h))),
                                               "round #{round} trade mismatch"
        expect(result[:status]).to eq(expected.status), "round #{round} status"
        expect(result[:executed_quantity]).to eq(expected.executed_quantity)

        expected.trades.each do |trade|
          maker = book.find { |entry| entry[:order_id] == trade.maker_order_id }
          maker[:quantity] -= trade.quantity
          book.delete(maker) if maker[:quantity].zero?
        end
        remaining = quantity - expected.executed_quantity
        if remaining.positive? && %w[OPEN PARTIALLY_FILLED].include?(expected.status)
          book << {
            order_id: order_id, user_id: user, side: side, price: price,
            quantity: remaining, sequence: order_index
          }
        end
      else
        candidate = book.sample(random: rng)
        next unless candidate

        result = exchange.cancel_order(order_id: candidate[:order_id])
        expect(result[:ok]).to be(true), "cancel failed: #{result.inspect}"
        book.delete(candidate)
      end

      expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
      check = SplitSpec::InvariantChecker.check(exchange, 'BTCUSDT')
      expect(check[:ok]).to be(true), "round #{round}: #{check[:errors].inspect}" if (round % 5).zero?
    end

    check = SplitSpec::InvariantChecker.check(exchange, 'BTCUSDT')
    expect(check[:ok]).to be(true), check[:errors].inspect
    expect(exchange.reconcile('BTCUSDT')[:watermark][:settled_seq])
      .to eq(exchange.reconcile('BTCUSDT')[:watermark][:outbox_seq])
  end
end
