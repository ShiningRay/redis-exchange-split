# frozen_string_literal: true

require 'json'
require_relative 'redis_pair'

module SplitSpec
  # Shared examples' plumbing: a fresh pair of databases, a configured client,
  # deterministic fault injection, and small settlement helpers.
  module Helpers
    SETTLE_POINTS = %i[OUTBOX_READ SETTLEMENT_BEFORE_CALL SETTLEMENT_COMMITTED ACK_BEFORE_CALL ACK_COMMITTED].freeze

    def self.included(base)
      base.let(:pair) { RedisPair.build }
      base.let(:matching_redis) { pair.matching }
      base.let(:account_redis) { pair.account }
      base.let(:clock) { RedisExchange::Split::ManualClock.new }
      base.let(:faults) { RedisExchange::Split::FaultInjector.new }
      base.let(:exchange) do
        RedisExchange::Split::Client.new(
          matching_redis: matching_redis,
          account_redis: account_redis,
          settlement_mode: settlement_mode,
          clock: clock,
          fault_injector: faults
        )
      end
      base.let(:settlement_mode) { :async }

      base.before do
        pair.flush!
        Fixture.seed(exchange)
      end

      base.after { pair.close }
    end

    def btc(amount) = Fixture.btc(amount)
    def usdt(amount) = Fixture.usdt(amount)
    def price(amount) = Fixture.price(amount)
    def qty(amount) = Fixture.qty(amount)

    def available(user, asset)
      exchange.balance(user_id: user, asset: asset)[:available]
    end

    def reserved(user, asset)
      exchange.balance(user_id: user, asset: asset)[:reserved]
    end

    def hold(order_id)
      exchange.reservation.hold(order_id)
    end

    def settlement_record(order_id)
      exchange.settlement.order_settlement(order_id)
    end

    def batch(batch_id)
      exchange.settlement.batch(batch_id)
    end

    def settle(symbol: Fixture::SYMBOL, worker: nil, max_batches: 100)
      (worker || exchange.settlement_worker(symbol: symbol)).run_until_idle(max_batches: max_batches)
    end

    def seed_book(symbol: Fixture::SYMBOL)
      exchange.add_funds(user_id: 'seller', asset: Fixture::BASE, amount: btc(10))
      exchange.add_funds(user_id: 'buyer', asset: Fixture::QUOTE, amount: usdt(100_000))
      exchange.add_funds(user_id: 'maker-a', asset: Fixture::BASE, amount: btc(1))
      exchange.add_funds(user_id: 'maker-b', asset: Fixture::BASE, amount: btc(1))
    end

    # Place a resting maker order and settle its (empty) match batch.
    def rest_order(user:, side:, price:, quantity:, order_id:, symbol: Fixture::SYMBOL)
      result = if side.to_s.upcase == 'BUY'
                 exchange.place_limit_order(symbol: symbol, side: side, order_id: order_id, user_id: user,
                                            price: price, quantity: quantity)
               else
                 exchange.place_limit_order(symbol: symbol, side: side, order_id: order_id, user_id: user,
                                            price: price, quantity: quantity)
               end
      settle(symbol: symbol)
      result
    end

    def ledger_entries
      account_redis.xrange(RedisExchange::Split::Keys.account_ledger, '-', '+').map do |_id, fields|
        fields
      end
    end
  end

  # Point-in-time capture of every key relevant to asserting "no state changed".
  module Snapshot
    module_function

    def matching(redis)
      {
        market: redis.hgetall('market:BTCUSDT'),
        epoch: redis.get('split:epoch:BTCUSDT'),
        outbox_seq: redis.get('split:outbox_seq:BTCUSDT'),
        batch_seq: redis.get('split:batch_seq:BTCUSDT'),
        book_buy: redis.zrange('book:BTCUSDT:BUY', 0, -1, withscores: true),
        book_sell: redis.zrange('book:BTCUSDT:SELL', 0, -1, withscores: true),
        volume_buy: redis.hgetall('volume:BTCUSDT:BUY'),
        volume_sell: redis.hgetall('volume:BTCUSDT:SELL'),
        outbox_len: redis.xlen('split:settlement_outbox:BTCUSDT'),
        trades_len: redis.xlen('trades:BTCUSDT'),
        orders_len: redis.xlen('orders:BTCUSDT')
      }
    end

    def account(redis)
      {
        balances: scan_hash(redis, 'balance:*'),
        holds: scan_hash(redis, 'split:hold:*'),
        settlements: redis.keys('split:settlement:*').sort,
        batches: redis.keys('split:batch:*').sort,
        settled_seq: redis.get('split:settled_seq:BTCUSDT'),
        settled_trades_len: redis.xlen('split:settled_trades:BTCUSDT'),
        ledger_len: redis.xlen('account_ledger'),
        fees: scan_hash(redis, 'fees:*')
      }
    end

    def scan_hash(redis, pattern)
      redis.keys(pattern).sort.to_h { |key| [key, redis.hgetall(key)] }
    end
  end
end
