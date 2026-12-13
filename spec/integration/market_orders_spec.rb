# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M5: MARKET orders' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  it 'executes a MARKET SELL against resting bids and never rests' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'bid-1',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    result = exchange.place_market_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'ms-1',
                                         user_id: 'seller', quantity: qty(0.5))
    expect(result[:ok]).to be(true)
    expect(result[:status]).to eq('FILLED')
    expect(result[:taker_quote_received]).to eq(usdt(15_000))
    expect(exchange.order('ms-1')[:status]).to eq('FILLED')
    expect(matching_redis.zcard('user_orders:seller:BTCUSDT')).to eq(0)
    expect(matching_redis.zcard('book:BTCUSDT:SELL')).to eq(0)
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    expect(available('seller', 'BTC')).to eq(btc(9.5))
    expect(reserved('seller', 'BTC')).to eq(0)
    expect(available('buyer', 'BTC')).to eq(btc(0.5) - btc(0.00025))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(hold('ms-1')[:state]).to eq('CLOSED')
  end

  it 'executes a capped MARKET BUY and releases the unused budget' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'ask-1',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'ask-2',
                               user_id: 'seller', price: price(31_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    result = exchange.place_market_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'mb-1',
                                         user_id: 'buyer', quantity: qty(1), price_cap: price(31_000))
    expect(result[:status]).to eq('FILLED')
    expect(result[:taker_quote_spent]).to eq(usdt(30_500))
    expect(result[:taker_fee_paid]).to eq(btc(0.001))
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    # Reservation was 31,000; actual spend 30,500; 500 returned to available.
    expect(available('buyer', 'USDT')).to eq(usdt(100_000) - usdt(30_500))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(available('buyer', 'BTC')).to eq(btc(1) - btc(0.001))
    expect(hold('mb-1')[:state]).to eq('CLOSED')
  end

  it 'keeps all-or-nothing semantics when capped liquidity is insufficient' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'thin-ask',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    result = exchange.place_market_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'mb-thin',
                                         user_id: 'buyer', quantity: qty(1), price_cap: price(30_000))
    expect(result[:status]).to eq('NO_LIQUIDITY')
    expect(result[:executed_quantity]).to eq(0)
    expect(result[:trades]).to be_empty
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(hold('mb-thin')[:state]).to eq('CLOSED')
    expect(matching_redis.zcard('book:BTCUSDT:SELL')).to eq(1)
  end
end
