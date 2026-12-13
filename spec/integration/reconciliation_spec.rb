# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M6: reconciliation at a declared watermark' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def check(report, name)
    report[:checks].find { |entry| entry[:name] == name }
  end

  it 'passes on a clean, fully settled book' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'r1',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'r2',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    report = exchange.reconcile('BTCUSDT')
    expect(report[:ok]).to be(true)
    expect(report[:watermark][:outbox_seq]).to eq(report[:watermark][:settled_seq])
    expect(report[:watermark][:settled_seq]).to eq(report[:watermark][:ack_seq])
  end

  it 'reports a reserved balance that no hold explains' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'c1',
                               user_id: 'seller', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    current = reserved('seller', 'BTC')
    account_redis.hset('balance:seller', 'BTC:reserved', (current + 1).to_s)

    report = exchange.reconcile('BTCUSDT')
    expect(report[:ok]).to be(false)
    check = check(report, 'reserved_matches_holds')
    expect(check[:ok]).to be(false)
    expect(check[:details].first[:reserved_balance]).to eq(current + 1)
  end

  it 'rejects a negative balance' do
    account_redis.hset('balance:buyer', 'USDT:available', '-1')
    report = exchange.reconcile('BTCUSDT')
    expect(check(report, 'non_negative_balances')[:ok]).to be(false)
  end

  it 'includes pending outbox work in the watermark report' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'pending-1',
                               user_id: 'seller', price: price(30_000), quantity: qty(1))
    report = exchange.reconcile('BTCUSDT')
    details = check(report, 'watermarks')[:details]
    expect(details[:pending_events]).to eq(1)
    expect(details[:outbox_seq]).to eq(1)
    expect(details[:settled_seq]).to eq(0)

    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(exchange.reconcile('BTCUSDT')[:ok]).to be(true)
  end

  it 'detects a batch that claims completion before all events applied' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'batch-1',
                               user_id: 'seller', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    batch_key = account_redis.keys('split:batch:*').first
    account_redis.hset(batch_key, 'settled_count', '0')

    report = exchange.reconcile('BTCUSDT')
    expect(check(report, 'batch_completeness')[:ok]).to be(false)
  end

  it 'detects a settlement record without its payload hash' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'hash-1',
                               user_id: 'seller', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    settlement_key = account_redis.keys('split:settlement:*').first
    account_redis.hdel(settlement_key, 'payload_hash')

    report = exchange.reconcile('BTCUSDT')
    expect(check(report, 'settlement_uniqueness')[:ok]).to be(false)
  end
end
