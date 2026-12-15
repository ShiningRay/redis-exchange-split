# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M6: legacy migration and rehearsal' do
  before do
    matching_redis.flushdb
    account_redis.flushdb
  end

  def snapshot(overrides = {})
    {
      'symbol' => 'BTCUSDT',
      'base_asset' => 'BTC',
      'quote_asset' => 'USDT',
      'assets' => {
        'BTC' => { 'balance_scale' => 100_000_000, 'status' => 'ACTIVE' },
        'USDT' => { 'balance_scale' => 100, 'status' => 'ACTIVE' }
      },
      'market' => {
        'price_scale' => 100, 'quantity_scale' => 100_000_000,
        'maker_fee_bps' => 5, 'taker_fee_bps' => 10,
        'min_qty' => 100_000, 'min_notional' => 1_000, 'status' => 'OPEN'
      },
      'balances' => {
        'seller' => { 'BTC' => { 'available' => 960_000_000, 'reserved' => 40_000_000 } },
        'buyer' => { 'USDT' => { 'available' => 9_700_000, 'reserved' => 300_000 } }
      },
      'orders' => [
        {
          'order_id' => 'legacy-sell', 'user_id' => 'seller', 'symbol' => 'BTCUSDT',
          'side' => 'SELL', 'type' => 'LIMIT', 'price' => 3_000_000,
          'quantity' => 40_000_000, 'remaining' => 40_000_000, 'executed_quantity' => 0,
          'reserved_base' => 40_000_000, 'reserved_quote' => 0, 'status' => 'OPEN', 'sequence' => 1
        },
        {
          'order_id' => 'legacy-buy', 'user_id' => 'buyer', 'symbol' => 'BTCUSDT',
          'side' => 'BUY', 'type' => 'LIMIT', 'price' => 3_000_000,
          'quantity' => 10_000_000, 'remaining' => 10_000_000, 'executed_quantity' => 0,
          'reserved_base' => 0, 'reserved_quote' => 300_000, 'status' => 'OPEN', 'sequence' => 2
        }
      ],
      'epoch' => 1,
      'config_version' => 1,
      'sequence' => 2
    }.merge(overrides)
  end

  it 'reconstructs holds, orders, and balances and then serves matching' do
    migration = exchange.legacy_migration
    result = migration.apply!(snapshot)
    expect(result[:ok]).to be(true)
    expect(result[:orders]).to eq(2)

    expect(hold('legacy-sell')[:remaining_amount]).to eq(40_000_000)
    expect(hold('legacy-buy')[:remaining_amount]).to eq(300_000)
    expect(reserved('seller', 'BTC')).to eq(40_000_000)
    expect(reserved('buyer', 'USDT')).to eq(300_000)
    expect(matching_redis.zscore('book:BTCUSDT:SELL', '3000000').to_i).to eq(3_000_000)
    expect(matching_redis.zscore('book:BTCUSDT:BUY', '3000000').to_i).to eq(-3_000_000)
    expect(matching_redis.hget('volume:BTCUSDT:SELL', '3000000').to_i).to eq(40_000_000)

    verification = migration.verify!(snapshot)
    expect(verification[:ok]).to be(true)
    expect(exchange.epoch('BTCUSDT')).to eq(1)
    expect(exchange.account_epoch('BTCUSDT')).to eq(1)
    expect(exchange.reconcile('BTCUSDT')[:ok]).to be(true)

    # A post-migration taker fills the migrated maker hold through the normal path.
    taker = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'post-migration',
                                       user_id: 'buyer', price: price(30_000), quantity: qty(0.4))
    expect(taker[:ok]).to be(true)
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(reserved('seller', 'BTC')).to eq(0)
    expect(available('seller', 'BTC')).to eq(btc(9.6))
    expect(hold('legacy-sell')[:state]).to eq('CLOSED')
    expect(available('buyer', 'BTC')).to eq(btc(0.4) - btc(0.0004))
  end

  it 'rejects a reservation mismatch before touching any state' do
    broken = snapshot('orders' => [
                        snapshot['orders'][0].merge('reserved_base' => 39_999_999)
                      ])
    plan = exchange.legacy_migration.plan(broken)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(/reserved mismatch/)
  end

  it 'rejects an active order with no reserved amount' do
    broken = snapshot('orders' => [snapshot['orders'][0].merge('reserved_base' => 0)])
    plan = exchange.legacy_migration.plan(broken)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(/no reserved_base/)
  end

  it 'rejects incompatible asset scales' do
    broken = snapshot
    broken['assets']['BTC']['balance_scale'] = 99_999_999
    plan = exchange.legacy_migration.plan(broken)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(/not a multiple of quantity_scale/)
  end

  it 'detects account drift after a migration rehearsal' do
    migration = exchange.legacy_migration
    migration.apply!(snapshot)
    account_redis.hset('split:hold:legacy-sell', 'remaining_amount', '1')

    verification = migration.verify!(snapshot)
    expect(verification[:ok]).to be(false)
    expect(verification[:errors].join).to match(/amount mismatch/)
  end

  it 'detects a ledger sequence gap in the migration snapshot' do
    broken = snapshot('ledger' => [
                        { 'user_id' => 'seller', 'asset' => 'BTC', 'sequence' => 1,
                          'new_available' => 960_000_000, 'new_reserved' => 40_000_000 },
                        { 'user_id' => 'seller', 'asset' => 'BTC', 'sequence' => 3,
                          'new_available' => 960_000_000, 'new_reserved' => 40_000_000 }
                      ])
    plan = exchange.legacy_migration.plan(broken)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(/ledger gap/)
  end

  it 'detects a ledger final balance mismatch' do
    broken = snapshot('ledger' => [
                        { 'user_id' => 'seller', 'asset' => 'BTC', 'sequence' => 1,
                          'new_available' => 0, 'new_reserved' => 0 }
                      ])
    plan = exchange.legacy_migration.plan(broken)
    expect(plan[:ok]).to be(false)
    expect(plan[:errors].join).to match(/ledger final balance mismatch/)
  end
end
