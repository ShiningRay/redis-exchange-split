# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M6: live legacy export and multi-symbol upgrade' do
  let(:legacy_redis) { Redis.new(url: 'redis://127.0.0.1:6379/13') }

  before do
    matching_redis.flushdb
    account_redis.flushdb
    legacy_redis.flushdb
    seed_legacy
  end

  after { legacy_redis.close }

  def seed_legacy
    client = SplitSpec::LegacyEngine.client
    client.seed_asset(asset: 'BTC', balance_scale: 100_000_000)
    client.seed_asset(asset: 'ETH', balance_scale: 100_000_000)
    client.seed_asset(asset: 'USDT', balance_scale: 100)
    seed_market(client, 'BTCUSDT', 'BTC')
    seed_market(client, 'ETHUSDT', 'ETH')
    client.set_balance(user_id: 'seller', asset: 'BTC', available: 1_000_000_000)
    client.set_balance(user_id: 'seller', asset: 'ETH', available: 10_000_000_000)
    client.set_balance(user_id: 'buyer', asset: 'USDT', available: 10_000_000)
    client.set_user_fees(user_id: 'seller', maker_fee_bps: 20, taker_fee_bps: 30)

    # FIFO at one BTC level: maker-a is partially filled, maker-b is untouched.
    place(client, symbol: 'BTCUSDT', side: 'SELL', order_id: 'maker-a', user: 'seller',
                  price: 3_000_000, quantity: 50_000_000)
    place(client, symbol: 'BTCUSDT', side: 'SELL', order_id: 'maker-b', user: 'seller',
                  price: 3_000_000, quantity: 50_000_000)
    place(client, symbol: 'BTCUSDT', side: 'BUY', order_id: 'resting-buy', user: 'buyer',
                  price: 2_900_000, quantity: 40_000_000)
    place(client, symbol: 'BTCUSDT', side: 'BUY', order_id: 'partial-taker', user: 'buyer',
                  price: 3_000_000, quantity: 25_000_000)

    # A second symbol sharing USDT.
    place(client, symbol: 'ETHUSDT', side: 'SELL', order_id: 'eth-sell', user: 'seller',
                  price: 200_000, quantity: 100_000_000)
    place(client, symbol: 'ETHUSDT', side: 'BUY', order_id: 'eth-buy', user: 'buyer',
                  price: 190_000, quantity: 50_000_000)
  end

  def seed_market(client, symbol, base_asset)
    client.seed_market(
      symbol: symbol, base_asset: base_asset, quote_asset: 'USDT',
      price_scale: 100, quantity_scale: 100_000_000,
      maker_fee_bps: 5, taker_fee_bps: 10, min_qty: 1, min_notional: 1
    )
  end

  def place(client, symbol:, side:, order_id:, user:, price:, quantity:)
    client.place_limit_order(symbol: symbol, side: side, order_id: order_id,
                             user_id: user, price: price, quantity: quantity)
  end

  def export_snapshot
    RedisExchange::Split::LegacyExporter.new(redis: legacy_redis, clock: clock).export
  end

  it 'exports both symbols, preserves FIFO queues, and migrates without losing reserved funds' do
    snapshot = export_snapshot
    expect(snapshot['schema_version']).to eq(2)
    expect(snapshot['markets'].keys).to contain_exactly('BTCUSDT', 'ETHUSDT')
    expect(snapshot['orders'].map { |order| order['order_id'] })
      .to contain_exactly('maker-a', 'maker-b', 'resting-buy', 'eth-sell', 'eth-buy')
    expect(snapshot.dig('markets', 'BTCUSDT', 'book', 'SELL').first['order_ids'])
      .to eq(%w[maker-a maker-b])
    expect(snapshot['fingerprint']).to match(/\A[0-9a-f]{64}\z/)

    migration = exchange.legacy_migration
    plan = migration.plan(snapshot)
    expect(plan[:ok]).to be(true), plan[:errors].inspect
    expect(plan[:symbols]).to contain_exactly('BTCUSDT', 'ETHUSDT')

    applied = migration.apply!(snapshot)
    expect(applied[:ok]).to be(true)
    expect(applied[:orders]).to eq(5)
    expect(applied[:markets]).to eq(2)

    verification = migration.verify!(snapshot)
    expect(verification[:ok]).to be(true), verification[:errors].inspect
    expect(exchange.epoch('BTCUSDT')).to eq(1)
    expect(exchange.epoch('ETHUSDT')).to eq(1)
    expect(matching_redis.hget('user_fees:seller', 'maker_fee_bps')).to eq('20')
    expect(account_redis.hget('split:hold:maker-a', 'remaining_amount')).to eq(25_000_000.to_s)
    expect(account_redis.hget('split:hold:maker-b', 'remaining_amount')).to eq(50_000_000.to_s)
    expect(matching_redis.lrange('queue:BTCUSDT:SELL:3000000', 0, -1)).to eq(%w[maker-a maker-b])
    expect(matching_redis.lrange('queue:BTCUSDT:BUY:2900000', 0, -1)).to eq(['resting-buy'])
    expect(matching_redis.lrange('queue:ETHUSDT:SELL:200000', 0, -1)).to eq(['eth-sell'])
    expect(matching_redis.lrange('queue:ETHUSDT:BUY:190000', 0, -1)).to eq(['eth-buy'])
    expect(matching_redis.hget('volume:BTCUSDT:SELL', '3000000').to_i).to eq(75_000_000)
    expect(account_redis.hget('balance:buyer', 'USDT:reserved').to_i)
      .to eq(1_160_000 + 95_000)
    expect(account_redis.get('split:settled_seq:BTCUSDT')).to be_nil
  end

  it 'serves a split taker against migrated FIFO makers with per-user maker fees' do
    migration = exchange.legacy_migration
    migration.apply!(export_snapshot)

    result = exchange.place_limit_order(
      symbol: 'BTCUSDT', side: 'BUY', order_id: 'post-upgrade',
      user_id: 'buyer', price: price(30_000), quantity: qty(0.4)
    )
    expect(result[:ok]).to be(true), result.inspect
    expect(result[:status]).to eq('FILLED')
    expect(result[:trades].map { |trade| trade[:maker_order_id] }).to eq(%w[maker-a maker-b])
    expect(result[:trades].map { |trade| trade[:quantity] }).to eq([qty(0.25), qty(0.15)])
    expect(result[:maker_fee_charged]).to eq(2_400)
    expect(result[:taker_fee_paid]).to eq(btc(0.0004))
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    expect(exchange.order('maker-a')).to be_nil
    expect(exchange.order('maker-b')[:remaining]).to eq(qty(0.35))
    expect(matching_redis.lrange('queue:BTCUSDT:SELL:3000000', 0, -1)).to eq(['maker-b'])
    expect(account_redis.hget('split:hold:maker-b', 'remaining_amount')).to eq(35_000_000.to_s)
    expect(account_redis.hget('balance:seller', 'BTC:reserved').to_i).to eq(35_000_000)
    expect(account_redis.hget('balance:seller', 'BTC:available').to_i).to eq(900_000_000)
    expect(account_redis.hget('balance:buyer', 'USDT:reserved').to_i).to eq(1_255_000)
    expect(account_redis.hget('balance:buyer', 'USDT:available').to_i).to eq(6_795_000)
  end

  it 'rejects manual locked funds that no active order backs' do
    legacy_redis.hset('balance:buyer', 'USDT:reserved', '1000')
    snapshot = export_snapshot
    plan = exchange.legacy_migration.plan(snapshot)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(%r{reserved mismatch for buyer/USDT})
  end

  it 'rejects a queue that omits an active order' do
    snapshot = export_snapshot
    snapshot['markets']['BTCUSDT']['book']['SELL'].first['order_ids'].delete('maker-b')
    plan = exchange.legacy_migration.plan(snapshot)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(/order maker-b is not present in the book queue/)
  end

  it 'refuses to apply onto non-empty split Redis databases' do
    snapshot = export_snapshot
    matching_redis.set('market:EXISTING', '1')
    expect { exchange.legacy_migration.apply!(snapshot) }
      .to raise_error(RedisExchange::Split::LegacyMigration::MigrationError, /not empty/)
    expect(matching_redis.get('market:EXISTING')).to eq('1')
  end

  it 'fingerprint changes when legacy state changes' do
    exporter = RedisExchange::Split::LegacyExporter.new(redis: legacy_redis, clock: clock)
    before = exporter.fingerprint
    legacy_redis.hset('balance:buyer', 'USDT:available', '1')
    expect(exporter.fingerprint).not_to eq(before)
  end

  it 'blocks reuse of a legacy terminal order id after migration' do
    snapshot = export_snapshot
    expect(snapshot['order_tombstones']).to include('partial-taker')

    exchange.legacy_migration.apply!(snapshot)
    verification = exchange.legacy_migration.verify!(snapshot)
    expect(verification[:ok]).to be(true), verification[:errors].inspect

    result = exchange.place_limit_order(
      symbol: 'BTCUSDT', side: 'BUY', order_id: 'partial-taker',
      user_id: 'buyer', price: price(30_000), quantity: qty(0.01)
    )
    expect(result[:error]).to eq('DUPLICATE_ORDER_ID')
    expect(account_redis.exists?('split:hold:partial-taker')).to be(false)
  end

  it 'imports legacy ledger history only when it is exported' do
    snapshot = RedisExchange::Split::LegacyExporter.new(
      redis: legacy_redis, clock: clock, include_ledger: true
    ).export
    expect(snapshot['ledger']).not_to be_empty

    exchange.legacy_migration.apply!(snapshot)
    expect(exchange.legacy_migration.verify!(snapshot)[:ok]).to be(true)
    balance_count = snapshot['balances'].sum { |_user, assets| assets.length }
    expect(account_redis.xlen('account_ledger')).to eq(snapshot['ledger'].length + balance_count)
    imported = account_redis.xrange('account_ledger', '-', '+').first(snapshot['ledger'].length)
    expect(imported.map { |_id, fields| fields }).to eq(snapshot['ledger'])
  end
end
