# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M7: legacy compatibility adapters' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  it 'reports market existence' do
    expect(exchange.market_exist?('BTCUSDT')).to be(true)
    expect(exchange.market_exist?('NOPE')).to be(false)
  end

  it 'updates market fees and applies them to new matches' do
    result = exchange.set_market_fees(symbol: 'BTCUSDT', maker_fee_bps: 20, taker_fee_bps: 30)
    expect(result[:ok]).to be(true)
    expect(exchange.market_config('BTCUSDT')[:maker_fee_bps]).to eq(20)

    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'fee-maker',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'fee-taker',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    # 20 bps of 15,000 USDT = 30 USDT = 3,000 quote units.
    expect(exchange.fees_total(asset: 'USDT')).to eq(3_000)
    # 30 bps of 0.5 BTC = 0.0015 BTC = 150,000 base units.
    expect(exchange.fees_total(asset: 'BTC')).to eq(150_000)
  end

  it 'lists active orders across symbols and cancels them all' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'list-1',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.2))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'list-2',
                               user_id: 'seller', price: price(30_100), quantity: qty(0.2))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    expect(exchange.all_orders(user_id: 'seller').map { |order| order[:order_id] })
      .to contain_exactly('list-1', 'list-2')
    expect(exchange.market_active_orders('BTCUSDT').length).to eq(2)

    results = exchange.cancel_all_orders('seller')
    expect(results.length).to eq(2)
    expect(results.map { |result| result[:status] }).to all(eq('CANCELLED'))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(exchange.all_orders(user_id: 'seller')).to be_empty
    expect(available('seller', 'BTC')).to eq(btc(10))
  end

  it 'rejects legacy single-Redis balance mutation and audit APIs' do
    expect(exchange.set_balance(user_id: 'buyer', asset: 'USDT', available: 1)[:error])
      .to eq('UNSUPPORTED_IN_SPLIT_MODE')
    expect(exchange.audit_user_balances(fix: true)[:error]).to eq('UNSUPPORTED_IN_SPLIT_MODE')
  end

  it 'retains terminal order hashes and exposes settlement metadata' do
    result = exchange.place_market_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'terminal-1',
                                         user_id: 'seller', quantity: qty(0.1))
    expect(result[:status]).to eq('NO_LIQUIDITY')
    expect(result[:settlement_status]).to eq('PENDING_SETTLEMENT')
    expect(result[:batch_id]).to be_a(String)
    expect(result[:epoch]).to eq('1')
    expect(exchange.order('terminal-1')[:status]).to eq('NO_LIQUIDITY')
  end

  it 'halts sync waits only on explicit settlement visibility' do
    sync = RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: :sync,
      settlement_timeout_ms: 20,
      poll_interval_ms: 2,
      clock: RedisExchange::Split::Clock.new
    )
    result = sync.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'sync-compat',
                                    user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    expect(result[:settlement_status]).to eq('PENDING_SETTLEMENT')
    expect(result[:status]).to eq('OPEN')
  end
end
