# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M4: outbox watermarks and safe GC' do
  before do
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def place_two_orders
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'o1',
                               user_id: 'buyer', price: price(29_000), quantity: qty(0.5))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'o2',
                               user_id: 'buyer', price: price(28_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
  end

  it 'never deletes an entry above either watermark' do
    place_two_orders
    gc = exchange.outbox_gc('BTCUSDT')
    expect(gc.ack_seq).to eq(2)
    expect(gc.archived_seq).to eq(0)

    expect(gc.sweep!).to eq(0)
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to eq(2)

    gc.archive_up_to!(1)
    expect(gc.sweep!).to eq(1)
    entries = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+')
    expect(entries.length).to eq(1)
    expect(JSON.parse(entries.first[1]['payload'])['event_seq']).to eq('2')
    expect(gc.pending_entries).to eq(1)
  end

  it 'requires the archive watermark to advance monotonically' do
    place_two_orders
    gc = exchange.outbox_gc('BTCUSDT')
    gc.archive_up_to!(2)
    expect { gc.archive_up_to!(1) }.to raise_error(RedisExchange::Split::ConfigurationError)
  end

  it 'reports lag, watermarks, and recovery counts' do
    place_two_orders
    metrics = exchange.metrics('BTCUSDT')
    expect(metrics[:outbox_length]).to eq(2)
    expect(metrics[:outbox_seq]).to eq(2)
    expect(metrics[:ack_seq]).to eq(2)
    expect(metrics[:account_settled_seq]).to eq(2)
    expect(metrics[:recovery_required]).to eq(0)
    expect(metrics[:epoch]).to eq(1)
  end
end
