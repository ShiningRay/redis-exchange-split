# frozen_string_literal: true

require 'spec_helper'
require 'json'

RSpec.describe 'M2: account holds and atomic settlement' do
  before do
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(30_000))
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
  end

  it 'B01: reserves the full hold and restores the exact balance on cancel' do
    result = exchange.place_limit_order(
      symbol: 'BTCUSDT', side: 'BUY', order_id: 'b01', user_id: 'buyer',
      price: price(30_000), quantity: qty(1)
    )

    expect(result[:ok]).to be(true)
    expect(result[:status]).to eq('OPEN')
    expect(available('buyer', 'USDT')).to eq(0)
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))
    expect(hold('b01')[:state]).to eq('HELD')
    expect(hold('b01')[:remaining_amount]).to eq(usdt(30_000))

    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(settlement_record('b01')[:state]).to eq('SETTLED')

    cancel = exchange.cancel_order(order_id: 'b01')
    expect(cancel[:ok]).to be(true)
    expect(cancel[:released_amount]).to eq(usdt(30_000))
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    expect(available('buyer', 'USDT')).to eq(usdt(30_000))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(hold('b01')[:state]).to eq('CLOSED')
  end

  it 'B02: rejects a reservation one minor unit short without side effects' do
    # Remove one minor unit so the reservation cannot be met.
    exchange.sub_funds(user_id: 'buyer', asset: 'USDT', amount: 1, biz_id: 'trim')
    ledger_before = account_redis.xlen('account_ledger')
    outbox_before = matching_redis.xlen('split:settlement_outbox:BTCUSDT')

    result = exchange.place_limit_order(
      symbol: 'BTCUSDT', side: 'BUY', order_id: 'b02', user_id: 'buyer',
      price: price(30_000), quantity: qty(1)
    )

    expect(result[:error]).to eq('INSUFFICIENT_FUNDS')
    expect(result[:settlement_status]).to eq('NOT_REQUIRED')
    expect(available('buyer', 'USDT')).to eq(usdt(30_000) - 1)
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(exchange.reservation.hold('b02')).to be_nil
    expect(account_redis.xlen('account_ledger')).to eq(ledger_before)
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to eq(outbox_before)
    expect(matching_redis.hget('split:intent:b02', 'state')).to eq('ABORTED')
    expect(matching_redis.zcard('book:BTCUSDT:BUY')).to eq(0)
  end

  it 'replays a reserve request without a second LOCK' do
    request = RedisExchange::Split::OrderRequest.new(
      symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT', order_id: 'replay-1',
      user_id: 'buyer', quantity: qty(1), price_limit: price(30_000)
    )
    args = {
      order_id: 'replay-1', user_id: 'buyer', symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT',
      asset: 'USDT', amount: usdt(30_000), request_hash: request.request_hash, config_version: 1
    }
    first = exchange.reservation.reserve(**args)
    second = exchange.reservation.reserve(**args)

    expect(first[:ok]).to be(true)
    expect(second[:ok]).to be(true)
    expect(second[:replayed]).to be(true)
    expect(available('buyer', 'USDT')).to eq(0)
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))

    locks = ledger_entries.count { |entry| entry['action'] == 'LOCK' && entry['biz_id'] == 'HOLD_RESERVE:replay-1' }
    expect(locks).to eq(1)
  end

  it 'rejects a reserve retry with a different request hash' do
    request = RedisExchange::Split::OrderRequest.new(
      symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT', order_id: 'replay-2',
      user_id: 'buyer', quantity: qty(1), price_limit: price(30_000)
    )
    exchange.reservation.reserve(
      order_id: 'replay-2', user_id: 'buyer', symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT',
      asset: 'USDT', amount: usdt(30_000), request_hash: request.request_hash
    )
    second = exchange.reservation.reserve(
      order_id: 'replay-2', user_id: 'buyer', symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT',
      asset: 'USDT', amount: usdt(29_999), request_hash: 'bogus'
    )
    expect(second[:error]).to eq('REQUEST_HASH_MISMATCH')
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))
  end

  it 'replays a settlement event without a second financial effect' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'settle-replay',
                               user_id: 'buyer', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    payload = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').first[1]['payload']
    before = SplitSpec::Snapshot.account(account_redis)

    replay = exchange.settlement.settle(payload)
    expect(replay[:ok]).to be(true)
    expect(replay[:replayed]).to be(true)
    expect(SplitSpec::Snapshot.account(account_redis)).to eq(before)
  end

  it 'halts on the same event id with a different payload' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'tamper',
                               user_id: 'buyer', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    payload = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').first[1]['payload']
    tampered = JSON.parse(payload)
    tampered['occurred_at'] = '1'
    before = SplitSpec::Snapshot.account(account_redis)

    result = exchange.settlement.settle(JSON.generate(tampered))
    expect(result[:ok]).to be(false)
    expect(result[:error]).to eq('SETTLEMENT_PAYLOAD_MISMATCH')
    expect(SplitSpec::Snapshot.account(account_redis)).to eq(before)
  end

  it 'refuses an out-of-order event without mutating state' do
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'order-a',
                               user_id: 'buyer', price: price(30_000), quantity: qty(1))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'order-b',
                               user_id: 'buyer', price: price(29_000), quantity: qty(0.5))

    entries = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+')
    second_payload = entries[1][1]['payload']
    before = SplitSpec::Snapshot.account(account_redis)

    out_of_order = exchange.settlement.settle(second_payload)
    expect(out_of_order[:ok]).to be(false)
    expect(out_of_order[:error]).to eq('EVENT_SEQUENCE_GAP')
    expect(SplitSpec::Snapshot.account(account_redis)).to eq(before)

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
  end

  it 'does not allow a withdrawal to consume held funds' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'held',
                               user_id: 'buyer', price: price(30_000), quantity: qty(1))
    result = exchange.sub_funds(user_id: 'buyer', asset: 'USDT', amount: 1)
    expect(result[:error]).to eq('INSUFFICIENT_FUNDS')
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))
  end

  it 'replays a wallet operation by business id' do
    first = exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: 100, biz_id: 'dep-1')
    second = exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: 100, biz_id: 'dep-1')
    expect(first[:replayed]).to be(false)
    expect(second[:replayed]).to be(true)
    expect(available('buyer', 'USDT')).to eq(usdt(30_000) + 100)
  end
end
