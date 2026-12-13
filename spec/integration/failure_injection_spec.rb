# frozen_string_literal: true

require 'spec_helper'

# Simulates an account connection that commits reserve_hold and then loses the
# response, which is exactly scenario D02.
class TimeoutAfterWriteRedis
  attr_reader :inner

  def initialize(inner)
    @inner = inner
    @armed = false
    @triggered = false
  end

  def arm!
    @armed = true
    @triggered = false
  end

  def disarm!
    @armed = false
  end

  def evalsha(sha, keys: [], argv: [])
    result = inner.evalsha(sha, keys: keys, argv: argv)
    if @armed && !@triggered
      @triggered = true
      @armed = false
      raise Redis::TimeoutError, 'simulated lost response after account commit'
    end
    result
  end

  def method_missing(name, ...)
    inner.public_send(name, ...)
  end

  def respond_to_missing?(name, include_private = false)
    inner.respond_to?(name, include_private) || super
  end
end

RSpec.describe 'Failure injection: plan rejection and ambiguous reservation' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  it 'C05: a plan validation failure after a simulated trade leaves the book untouched and releases the hold' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'valid-maker',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    # Inject an inconsistent second maker: the simulation will fill the valid
    # maker, then discover that this order's reserved holds cannot cover the fill.
    matching_redis.hset('order:bad-maker',
                        'order_id' => 'bad-maker', 'user_id' => 'seller', 'symbol' => 'BTCUSDT',
                        'side' => 'SELL', 'type' => 'LIMIT', 'price' => price(30_000),
                        'quantity' => qty(0.1), 'remaining' => qty(0.1),
                        'reserved_base' => '-1', 'reserved_quote' => '0',
                        'status' => 'OPEN', 'sequence' => '1')
    matching_redis.rpush('queue:BTCUSDT:SELL:3000000', 'bad-maker')
    matching_redis.hincrby('volume:BTCUSDT:SELL', '3000000', qty(0.1))

    book_before = matching_redis.zrange('book:BTCUSDT:SELL', 0, -1, withscores: true)
    volume_before = matching_redis.hgetall('volume:BTCUSDT:SELL')
    trades_before = matching_redis.xlen('trades:BTCUSDT')

    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'c05-taker',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(0.2))
    expect(result[:error]).to eq('RECOVERY_REQUIRED')
    expect(result[:ambiguous]).to be_nil
    expect(result[:settlement_status]).to eq('PENDING_SETTLEMENT')

    expect(matching_redis.zrange('book:BTCUSDT:SELL', 0, -1, withscores: true)).to eq(book_before)
    expect(matching_redis.hgetall('volume:BTCUSDT:SELL')).to eq(volume_before)
    expect(matching_redis.xlen('trades:BTCUSDT')).to eq(trades_before)
    expect(exchange.order('valid-maker')[:remaining]).to eq(qty(0.1))
    expect(matching_redis.exists?('order:c05-taker')).to be(false)

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(available('buyer', 'USDT')).to eq(usdt(100_000))
    expect(reserved('buyer', 'USDT')).to eq(0)
    expect(hold('c05-taker')[:state]).to eq('CLOSED')
  end

  it 'D02: retries an ambiguous reserve commit without creating a second hold' do
    proxy = TimeoutAfterWriteRedis.new(account_redis)
    client = RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: proxy,
      settlement_mode: :async,
      clock: clock
    )
    client.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
    client.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))

    proxy.arm!
    expect do
      client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'd02',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    end.to raise_error(Redis::TimeoutError)

    # The hold committed even though the caller saw no response.
    expect(account_redis.hget('split:hold:d02', 'state')).to eq('HELD')
    expect(account_redis.hget('split:hold:d02', 'remaining_amount')).to eq(usdt(15_000).to_s)

    retried = client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'd02',
                                       user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    expect(retried[:ok]).to be(true)
    expect(retried[:status]).to eq('OPEN')
    expect(reserved('buyer', 'USDT')).to eq(usdt(15_000))

    locks = ledger_entries.count { |entry| entry['biz_id'] == 'HOLD_RESERVE:d02' && entry['action'] == 'LOCK' }
    expect(locks).to eq(1)
    expect(client.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(settlement_record('d02')[:state]).to eq('SETTLED')
  end
end
