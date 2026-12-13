# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M5: epochs, fencing, and recovery arbitration' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def build_request(order_id: 'recover-1', side: 'BUY', price: 30_000, quantity: 0.5, user: 'buyer')
    RedisExchange::Split::OrderRequest.new(
      symbol: 'BTCUSDT', side: side, order_type: 'LIMIT', order_id: order_id,
      user_id: user, quantity: qty(quantity), price_limit: price(price)
    )
  end

  def declare(request)
    exchange.matching_engine.declare_intent(request, timestamp_ms: clock.now_ms)
  end

  def reserve(request, declared)
    exchange.reservation.reserve(
      order_id: request.order_id,
      user_id: request.user_id,
      symbol: request.symbol,
      side: request.side,
      order_type: request.order_type,
      asset: declared[:reserved_asset],
      amount: declared[:reserved_amount],
      request_hash: request.request_hash,
      config_version: 1,
      timestamp_ms: clock.now_ms
    )
  end

  def mark(request, declared, hold)
    exchange.matching_engine.mark_reserved(
      order_id: request.order_id,
      symbol: request.symbol,
      request_hash: request.request_hash,
      hold_seq: hold[:hold_seq] || 0,
      reserved_asset: declared[:reserved_asset],
      reserved_amount: declared[:reserved_amount],
      timestamp_ms: clock.now_ms
    )
  end

  it 'R05: fences a stale writer and releases its hold under the live epoch' do
    request = build_request(order_id: 'stale-1')
    declared = declare(request)
    hold = reserve(request, declared)
    mark(request, declared, hold)

    exchange.bump_epoch('BTCUSDT')
    expect(exchange.epoch('BTCUSDT')).to eq(2)
    expect(exchange.account_epoch('BTCUSDT')).to eq(2)

    fenced = exchange.matching_engine.match(request, timestamp_ms: clock.now_ms)
    expect(fenced[:ok]).to be(false)
    expect(fenced[:error]).to eq('EPOCH_FENCED')

    aborted = exchange.matching_engine.abort(
      order_id: request.order_id,
      symbol: request.symbol,
      request_hash: request.request_hash,
      user_id: request.user_id,
      reason: 'EPOCH_FENCED',
      release_asset: 'USDT',
      release_amount: usdt(15_000),
      timestamp_ms: clock.now_ms
    )
    expect(aborted[:ok]).to be(true)
    expect(aborted[:event_count].to_i).to eq(2)

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(hold('stale-1')[:state]).to eq('CLOSED')
    expect(settlement_record('stale-1')[:state]).to eq('SETTLED')
    event = JSON.parse(matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').last[1]['payload'])
    expect(event['epoch']).to eq('2')
  end

  it 'rejects a settlement event from a stale account epoch without mutating balances' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'stale-event',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    account_redis.set('split:account_epoch:BTCUSDT', '2')
    before = SplitSpec::Snapshot.account(account_redis)[:balances]

    stats = exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:failed]).to eq(1)
    expect(SplitSpec::Snapshot.account(account_redis)[:balances]).to eq(before)
    expect(account_redis.get('split:settled_seq:BTCUSDT')).to be_nil
    expect(account_redis.hget('split:recovery_required', 'BTCUSDT').to_i).to eq(1)
  end

  it 'C01: resumes an intent that was declared but never reserved' do
    request = build_request(order_id: 'c01')
    declare(request)
    expect(exchange.reservation.hold('c01')).to be_nil

    result = exchange.recovery_manager.recover_order('c01')
    expect(result[:ok]).to be(true)
    expect(result[:action]).to eq(:resume_submit)
    expect(result[:result][:ok]).to be(true)

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(exchange.matching_engine.intent('c01')[:state]).to eq('MATCHED')
    expect(settlement_record('c01')[:state]).to eq('SETTLED')
    expect(reserved('buyer', 'USDT')).to eq(usdt(15_000))
  end

  it 'C03: reconciles a hold that exists before the intent was marked reserved' do
    request = build_request(order_id: 'c03')
    declared = declare(request)
    reserve(request, declared)
    expect(exchange.matching_engine.intent('c03')[:state]).to eq('DECLARED')

    result = exchange.recovery_manager.recover_order('c03')
    expect(result[:ok]).to be(true)
    expect(result[:action]).to eq(:resume_match)
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(exchange.matching_engine.intent('c03')[:state]).to eq('MATCHED')
    expect(exchange.order('c03')[:status]).to eq('OPEN')
    expect(reserved('buyer', 'USDT')).to eq(usdt(15_000))
  end

  it 'C04: releases an aborted intent hold only after the matching side proves ABORTED' do
    request = build_request(order_id: 'c04')
    declared = declare(request)
    reserve(request, declared)
    aborted = exchange.matching_engine.abort(
      order_id: 'c04', symbol: 'BTCUSDT', request_hash: request.request_hash,
      user_id: 'buyer', reason: 'TEST_ABORT', release_asset: nil, release_amount: 0,
      timestamp_ms: clock.now_ms
    )
    expect(aborted[:ok]).to be(true)
    expect(hold('c04')[:state]).to eq('HELD')
    expect(reserved('buyer', 'USDT')).to eq(usdt(15_000))

    result = exchange.recovery_manager.recover_order('c04')
    expect(result[:ok]).to be(true)
    expect(result[:action]).to eq(:release_orphan_hold)
    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(hold('c04')[:state]).to eq('CLOSED')
    expect(settlement_record('c04')[:state]).to eq('SETTLED')
    expect(ledger_entries.any? { |entry| entry['biz_id'] == 'RECOVERY_RELEASE:c04' }).to be(true)
  end

  it 'never matches an aborted intent later' do
    request = build_request(order_id: 'aborted-1')
    declared = declare(request)
    reserve(request, declared)
    aborted = exchange.matching_engine.abort(
      order_id: 'aborted-1', symbol: 'BTCUSDT', request_hash: request.request_hash,
      user_id: 'buyer', reason: 'TEST', release_asset: 'USDT', release_amount: usdt(15_000),
      timestamp_ms: clock.now_ms
    )
    expect(aborted[:ok]).to be(true)

    matched = exchange.matching_engine.match(request, timestamp_ms: clock.now_ms)
    expect(matched[:ok]).to be(false)
    expect(matched[:error]).to eq('INTENT_STATE_CONFLICT')
    expect(matching_redis.zcard('book:BTCUSDT:BUY')).to eq(0)
    expect(matching_redis.zcard('book:BTCUSDT:SELL')).to eq(0)
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
  end

  it 'halts instead of releasing a hold with no matching intent' do
    exchange.reservation.reserve(
      order_id: 'orphan-hold', user_id: 'buyer', symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT',
      asset: 'USDT', amount: usdt(1_000), request_hash: 'orphan-hash', config_version: 1
    )

    result = exchange.recovery_manager.recover_order('orphan-hold')
    expect(result[:ok]).to be(false)
    expect(result[:error]).to eq('RECOVERY_REQUIRED')
    expect(result[:reason]).to eq('hold_without_intent')
    expect(hold('orphan-hold')[:state]).to eq('HELD')
    expect(reserved('buyer', 'USDT')).to eq(usdt(1_000))
    expect(account_redis.hget('split:recovery_required', 'BTCUSDT').to_i).to eq(1)
  end

  it 'halts a matched intent that lost its batch evidence' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'lost-batch',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    matching_redis.hdel('split:intent:lost-batch', 'batch_id')

    result = exchange.recovery_manager.recover_order('lost-batch')
    expect(result[:ok]).to be(false)
    expect(result[:reason]).to eq('matched_without_batch_evidence')
  end

  it 'reports coherent watermarks after a drained symbol' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'coherent',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    worker = exchange.settlement_worker(symbol: 'BTCUSDT')
    report = exchange.recovery_manager.recover_symbol('BTCUSDT', worker: worker)
    expect(report[:coherent]).to be(true)
    expect(report[:outbox_seq]).to eq(report[:ack_seq])
    expect(report[:settled_seq]).to eq(report[:outbox_seq])
    expect(report[:epoch]).to eq(report[:account_epoch])
  end

  it 'fences both domains together' do
    result = exchange.recovery_manager.fence!('BTCUSDT')
    expect(result[:epoch]).to eq(2)
    expect(exchange.epoch('BTCUSDT')).to eq(2)
    expect(exchange.account_epoch('BTCUSDT')).to eq(2)
  end
end
