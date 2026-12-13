# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M4: cancel versus match race' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def separate_client
    matching = Redis.new(url: 'redis://127.0.0.1:6379/14')
    account = Redis.new(url: 'redis://127.0.0.1:6379/15')
    client = RedisExchange::Split::Client.new(
      matching_redis: matching,
      account_redis: account,
      settlement_mode: :async,
      clock: clock
    )
    [client, matching, account]
  end

  def total_btc
    sellers = %w[seller buyer].sum do |user|
      balance = exchange.balance(user_id: user, asset: 'BTC', auto_scale: true)
      balance[:available] + balance[:reserved]
    end
    fees = RedisExchange::Split::Decimal.unscale(
      (account_redis.hget('fees:BTC', 'total') || 0).to_i, SplitSpec::Fixture::BASE_SCALE
    )
    sellers + fees
  end

  it 'yields exactly one legal outcome across repeated races' do
    cancel_client, cancel_matching, cancel_account = separate_client
    buy_client, buy_matching, buy_account = separate_client
    initial_btc = total_btc

    6.times do |iteration|
      order_id = "race-#{iteration}"
      exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: order_id,
                                 user_id: 'seller', price: price(30_000), quantity: qty(0.1))
      exchange.run_settlement_worker(symbol: 'BTCUSDT')

      barrier = Queue.new
      cancel_result = nil
      buy_result = nil
      canceller = Thread.new do
        barrier.pop
        cancel_result = cancel_client.cancel_order(order_id: order_id)
      end
      buyer = Thread.new do
        barrier.pop
        buy_result = buy_client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: "buy-#{iteration}",
                                                  user_id: 'buyer', price: price(30_000), quantity: qty(0.1))
      end
      barrier << true
      barrier << true
      canceller.join
      buyer.join

      exchange.run_settlement_worker(symbol: 'BTCUSDT')

      # Clean up whichever side rested, so the next iteration starts from the
      # shared book fixture again.
      buy_client.cancel_order(order_id: "buy-#{iteration}") if %w[OPEN PARTIALLY_FILLED].include?(buy_result[:status])
      exchange.run_settlement_worker(symbol: 'BTCUSDT')

      # The sell order must end in exactly one terminal state: filled by the
      # buyer or released by the cancel. It can never be both.
      intent_state = matching_redis.hget("split:intent:#{order_id}", 'state')
      cancel_status = cancel_result[:cancel_status] || cancel_result[:status]
      filled = cancel_status == 'TERMINAL'
      released = cancel_result[:status] == 'CANCELLED'
      expect(filled ^ released).to be(true),
                                   "iteration #{iteration}: cancel=#{cancel_result.inspect}"
      expect(intent_state).to eq('MATCHED')
      expect(reserved('seller', 'BTC')).to eq(0)
      expect(reserved('buyer', 'USDT')).to eq(0)
      expect(total_btc).to be_within(0.00000001).of(initial_btc)
    end
  ensure
    [cancel_matching, cancel_account, buy_matching, buy_account].compact.each(&:close)
  end
end
