# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M1: two-Redis harness' do
  it 'builds independent matching and account connections' do
    expect(matching_redis).not_to equal(account_redis)
    expect(matching_redis.connection[:db]).to eq(14)
    expect(account_redis.connection[:db]).to eq(15)
  end

  it 'refuses Redis database 0 as a test target' do
    expect do
      SplitSpec::RedisPair.new('redis://127.0.0.1:6379/0', 'redis://127.0.0.1:6379/15')
    end.to raise_error(/refusing Redis database 0/)
  end

  it 'refuses a non-loopback host by default' do
    expect do
      SplitSpec::RedisPair.new('redis://example.com:6379/14', 'redis://example.com:6379/15')
    end.to raise_error(/non-disposable/)
  end

  it 'loads both script sets and replays them after SCRIPT FLUSH on either instance' do
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(30_000))
    matching_redis.script(:flush)
    account_redis.script(:flush)

    result = exchange.place_limit_order(
      symbol: 'BTCUSDT', side: 'BUY', order_id: 'flush-1', user_id: 'buyer',
      price: price(30_000), quantity: qty(1)
    )
    expect(result[:ok]).to be(true)
    expect(result[:status]).to eq('OPEN')

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(settlement_record('flush-1')[:state]).to eq('SETTLED')
  end

  it 'keeps matching state out of the account database and vice versa' do
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(30_000))
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'domain-1',
                               user_id: 'buyer', price: price(30_000), quantity: qty(1))

    expect(matching_redis.exists?('split:intent:domain-1')).to be(true)
    expect(account_redis.exists?('split:intent:domain-1')).to be(false)
    expect(account_redis.exists?('split:hold:domain-1')).to be(true)
    expect(matching_redis.exists?('split:hold:domain-1')).to be(false)
  end
end
