# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M3: LIMIT matching with simulate -> plan -> commit' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def rest_sells
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'maker-a',
                               user_id: 'seller', price: price(29_900), quantity: qty(0.4))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'maker-b',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.6))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
  end

  it 'B04: executes the shared book fixture with exact receive-side fees' do
    rest_sells

    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'taker-1',
                                        user_id: 'buyer', price: price(30_010), quantity: qty(1))
    expect(result[:ok]).to be(true)
    expect(result[:status]).to eq('FILLED')
    expect(result[:taker_quote_spent]).to eq(usdt(29_960))
    expect(result[:taker_fee_paid]).to eq(btc(0.001))
    expect(result[:trades].length).to eq(2)
    expect(result[:trades][0][:maker_order_id]).to eq('maker-a')
    expect(result[:trades][1][:maker_order_id]).to eq('maker-b')

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    # Buyer spent 29,960 of a 30,010 reservation: 50 USDT unused, released.
    expect(available('buyer', 'USDT')).to eq(usdt(100_000) - usdt(29_960))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(available('buyer', 'BTC')).to eq(btc(1) - btc(0.001))
    expect(hold('taker-1')[:state]).to eq('CLOSED')

    # Seller receives net of the maker fee (5 bps) on quote.
    expect(available('seller', 'USDT')).to eq(usdt(29_960) - 1_498)
    expect(available('seller', 'BTC')).to eq(btc(9))
    expect(reserved('seller', 'BTC')).to eq(0)
    expect(hold('maker-a')[:state]).to eq('CLOSED')
    expect(hold('maker-b')[:state]).to eq('CLOSED')

    expect(account_redis.hget('fees:BTC', 'total').to_i).to eq(btc(0.001))
    expect(account_redis.hget('fees:USDT', 'total').to_i).to eq(1_498)
    expect(settlement_record('taker-1')[:state]).to eq('SETTLED')
    expect(batch(result[:batch_id])[:state]).to eq('COMPLETE')
    outbox_seq = matching_redis.get('split:outbox_seq:BTCUSDT').to_i
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to eq(outbox_seq)
    expect(matching_redis.get('split:ack_seq:BTCUSDT').to_i).to eq(outbox_seq)
  end

  it 'B05: fills FIFO at one price level and leaves the newer remainder' do
    exchange.add_funds(user_id: 'maker-c', asset: 'BTC', amount: btc(1))
    exchange.add_funds(user_id: 'maker-d', asset: 'BTC', amount: btc(1))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'c1',
                               user_id: 'maker-c', price: price(30_000), quantity: qty(0.5))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'd1',
                               user_id: 'maker-d', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'taker-fifo',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(0.75))
    expect(result[:trades].map { |t| t[:maker_order_id] }).to eq(%w[c1 d1])
    expect(result[:trades][0][:quantity]).to eq(qty(0.5))
    expect(result[:trades][1][:quantity]).to eq(qty(0.25))

    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    # A fully filled maker's live hash is removed; the intent remains durable.
    expect(exchange.order('c1')).to be_nil
    expect(matching_redis.hget('split:intent:c1', 'state')).to eq('MATCHED')
    expect(exchange.order('d1')[:status]).to eq('PARTIALLY_FILLED')
    expect(exchange.order('d1')[:remaining]).to eq(qty(0.25))
    expect(matching_redis.hget('volume:BTCUSDT:SELL', '3000000').to_i).to eq(qty(0.25))
    expect(matching_redis.lrange('queue:BTCUSDT:SELL:3000000', 0, -1)).to eq(['d1'])
    expect(hold('c1')[:state]).to eq('CLOSED')
    expect(hold('d1')[:remaining_amount]).to eq(btc(0.25))
  end

  it 'B07: handles zero fees and a 100% fee without negative balances' do
    exchange.set_user_fees(user_id: 'buyer', taker_fee_bps: 0)
    exchange.set_user_fees(user_id: 'seller', maker_fee_bps: 0)
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'zero-fee-maker',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'zero-fee-taker',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    expect(result[:taker_fee_paid]).to eq(0)
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(available('buyer', 'BTC')).to eq(btc(0.5))
    expect(account_redis.hget('fees:BTC', 'total')).to be_nil

    exchange.set_user_fees(user_id: 'buyer', taker_fee_bps: 10_000)
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'full-fee-maker',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'full-fee-taker',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    expect(result[:ok]).to be(true)
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(result[:ok]).to be(true)
    expect(available('buyer', 'BTC')).to eq(btc(0.5))
    expect(available('buyer', 'BTC')).to be >= 0
    expect(available('buyer', 'USDT')).to be >= 0
    expect(account_redis.hget('fees:BTC', 'total').to_i).to eq(btc(0.5))
  end

  it 'B08: replays an identical request and rejects a changed one' do
    first = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'idem-1',
                                       user_id: 'buyer', price: price(30_000), quantity: qty(1))
    expect(first[:ok]).to be(true)
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    retried = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'idem-1',
                                         user_id: 'buyer', price: price(30_000), quantity: qty(1))
    expect(retried[:ok]).to be(true)
    expect(retried[:request_hash]).to eq(first[:request_hash])
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))

    changed = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'idem-1',
                                         user_id: 'buyer', price: price(30_000), quantity: qty(2))
    expect(changed[:error]).to eq('REQUEST_HASH_MISMATCH')
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))
  end

  it 'B09: keeps the persistent intent result after the legacy tombstone expires' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'tomb-1',
                               user_id: 'buyer', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    exchange.cancel_order(order_id: 'tomb-1')
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    matching_redis.del('order_tombstone:tomb-1')

    retried = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'tomb-1',
                                         user_id: 'buyer', price: price(30_000), quantity: qty(1))
    expect(retried[:ok]).to be(true)
    expect(retried[:request_hash]).to be_a(String)
    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
    expect(reserved('buyer', 'USDT')).to eq(0)
  end

  it 'B06: rejects a precision overflow before any write' do
    before_book = matching_redis.zrange('book:BTCUSDT:BUY', 0, -1)
    before_outbox = matching_redis.xlen('split:settlement_outbox:BTCUSDT')
    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'overflow',
                                        user_id: 'buyer', price: 9_000_000_000_000_000,
                                        quantity: qty(2))
    expect(result[:error]).to eq('PRECISION_OVERFLOW')
    expect(matching_redis.zrange('book:BTCUSDT:BUY', 0, -1)).to eq(before_book)
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to eq(before_outbox)
    expect(exchange.reservation.hold('overflow')).to be_nil
  end

  it 'B11: rejects an uncapped MARKET BUY before funds move' do
    result = exchange.place_market_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'uncapped',
                                         user_id: 'buyer', quantity: qty(1))
    expect(result[:error]).to eq('PRICE_CAP_REQUIRED')
    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
    expect(exchange.reservation.hold('uncapped')).to be_nil
  end

  it 'B10: a MARKET order without liquidity releases the whole hold once' do
    result = exchange.place_market_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'no-liq',
                                         user_id: 'seller', quantity: qty(1))
    expect(result[:status]).to eq('NO_LIQUIDITY')
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(available('seller', 'BTC')).to eq(btc(10))
    expect(reserved('seller', 'BTC')).to eq(0)
    expect(hold('no-liq')[:state]).to eq('CLOSED')
    expect(settlement_record('no-liq')[:status]).to eq('NO_LIQUIDITY')
  end

  it 'B12: cancels an OPEN order and is idempotent afterwards' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'cancel-open',
                               user_id: 'seller', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    first = exchange.cancel_order(order_id: 'cancel-open')
    expect(first[:status]).to eq('CANCELLED')
    expect(first[:released_amount]).to eq(btc(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(available('seller', 'BTC')).to eq(btc(10))

    second = exchange.cancel_order(order_id: 'cancel-open')
    expect(second[:ok]).to be(true)
    expect(second[:replayed]).to be(true)
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:processed]).to eq(0)
    expect(available('seller', 'BTC')).to eq(btc(10))
  end

  it 'keeps the ledger balanced for every asset in the fixture batch' do
    rest_sells
    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'balance-check',
                                        user_id: 'buyer', price: price(30_010), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    events = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').map do |_id, fields|
      JSON.parse(fields['payload'])
    end
    # Only the taker batch events matter here.
    taker_events = events.select { |event| event['batch_id'] == result[:batch_id] }
    taker_events.each do |event|
      totals = Hash.new(0)
      event['legs'].each do |leg|
        totals[leg['asset']] += leg['reserved'].to_i + leg['available'].to_i
      end
      event['fees'].each { |fee| totals[fee['asset']] += fee['amount'].to_i }
      totals.each { |asset, total| expect(total).to eq(0), "#{event['event_id']} #{asset} unbalanced" }
    end
  end

  it 'F25: cancelling a partially filled order releases only the remaining hold' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'f25-maker',
                               user_id: 'seller', price: price(30_000), quantity: qty(1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'f25-taker',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.4))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    expect(exchange.order('f25-maker')[:remaining]).to eq(qty(0.6))
    expect(hold('f25-maker')[:remaining_amount]).to eq(btc(0.6))

    cancel = exchange.cancel_order(order_id: 'f25-maker')
    expect(cancel[:released_amount]).to eq(btc(0.6))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    expect(available('seller', 'BTC')).to eq(btc(9.6))
    expect(reserved('seller', 'BTC')).to eq(0)
    expect(hold('f25-maker')[:state]).to eq('CLOSED')
    expect(available('buyer', 'BTC')).to eq(btc(0.4) - btc(0.0004))
  end
end
