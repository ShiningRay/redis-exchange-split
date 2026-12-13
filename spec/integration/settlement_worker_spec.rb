# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M4: settlement worker, crash windows, and synchronous waiting' do
  before do
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  def rest_sell(order_id: 'rest-1', quantity: 0.5, price: 30_000)
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: order_id,
                               user_id: 'seller', price: price(price), quantity: qty(quantity))
  end

  def outbox_payloads
    matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').map { |_id, fields| fields['payload'] }
  end

  it 'D08: replays a committed event after a lost ACK with one financial effect' do
    rest_sell
    payload = outbox_payloads.first
    first = exchange.settlement.settle(payload)
    expect(first[:ok]).to be(true)

    ledger_before = account_redis.xlen('account_ledger')
    balances_before = SplitSpec::Snapshot.account(account_redis)[:balances]

    stats = exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:processed]).to eq(1)
    expect(stats[:failed]).to eq(0)
    expect(account_redis.xlen('account_ledger')).to eq(ledger_before)
    expect(SplitSpec::Snapshot.account(account_redis)[:balances]).to eq(balances_before)
    expect(settlement_record('rest-1')[:state]).to eq('SETTLED')
  end

  it 'D07: claims an entry abandoned in another consumer PEL before reading new work' do
    rest_sell
    stream = 'split:settlement_outbox:BTCUSDT'
    matching_redis.xgroup(:create, stream, 'split-settlement', '0')
    abandoned = matching_redis.xreadgroup('split-settlement', 'dead-consumer', [stream], ['>'])
    expect(abandoned[stream].length).to eq(1)

    worker = exchange.settlement_worker(symbol: 'BTCUSDT', consumer: 'live-consumer', claim_idle_ms: 0)
    stats = worker.run_until_idle
    expect(stats[:processed]).to eq(1)
    expect(settlement_record('rest-1')[:state]).to eq('SETTLED')
    expect(matching_redis.xpending(stream, 'split-settlement')['size']).to eq(0)
  end

  it 'D05: leaves the event pending when the settlement call crashes, then settles once' do
    rest_sell
    crashes = RedisExchange::Split::FaultInjector.new
    crashes.on(:SETTLEMENT_BEFORE_CALL) { raise RedisExchange::Split::SimulatedCrash, 'account unavailable' }

    worker = exchange.settlement_worker(symbol: 'BTCUSDT', fault_injector: crashes)
    expect { worker.run_until_idle }.to raise_error(RedisExchange::Split::SimulatedCrash)

    expect(account_redis.get('split:settled_seq:BTCUSDT')).to be_nil
    expect(settlement_record('rest-1')[:state]).to eq('PENDING_SETTLEMENT')

    crashes.off(:SETTLEMENT_BEFORE_CALL)
    stats = worker.run_until_idle
    expect(stats[:processed]).to eq(1)
    expect(settlement_record('rest-1')[:state]).to eq('SETTLED')
    expect(available('seller', 'BTC')).to eq(btc(9.5))
  end

  it 'D06: redelivers after a crash between account commit and ACK without double effects' do
    rest_sell
    crashes = RedisExchange::Split::FaultInjector.new
    crashes.on(:ACK_BEFORE_CALL) { raise RedisExchange::Split::SimulatedCrash, 'ack lost' }

    worker = exchange.settlement_worker(symbol: 'BTCUSDT', fault_injector: crashes)
    expect { worker.run_until_idle }.to raise_error(RedisExchange::Split::SimulatedCrash)

    # The account commit happened; the ACK did not.
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to eq(1)
    expect(matching_redis.get('split:ack_seq:BTCUSDT')).to be_nil
    balances_after_commit = SplitSpec::Snapshot.account(account_redis)[:balances]

    crashes.off(:ACK_BEFORE_CALL)
    stats = worker.run_until_idle
    expect(stats[:processed]).to eq(1)
    expect(SplitSpec::Snapshot.account(account_redis)[:balances]).to eq(balances_after_commit)
    expect(matching_redis.get('split:ack_seq:BTCUSDT').to_i).to eq(1)
  end

  it 'O04: a failing pending event blocks later events for the same symbol' do
    rest_sell(order_id: 'head-1')
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    account_redis.del('split:hold:head-1')

    crossing = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'head-taker',
                                          user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    expect(crossing[:ok]).to be(true)

    stats = exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:processed]).to eq(0)
    expect(stats[:failed]).to eq(1)
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to eq(1)
    expect(settlement_record('head-taker')[:state]).to eq('PENDING_SETTLEMENT')
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to be > 2
  end

  it 'O05: two workers cannot apply the same event twice' do
    rest_sell
    worker_a = exchange.settlement_worker(symbol: 'BTCUSDT', consumer: 'a')
    worker_b = exchange.settlement_worker(symbol: 'BTCUSDT', consumer: 'b')
    stats_a = worker_a.run_until_idle
    stats_b = worker_b.run_until_idle
    expect(stats_a[:processed] + stats_b[:processed]).to eq(1)
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to eq(1)
    expect(account_redis.xlen('account_ledger')).to eq(3) # two deposits + one hold
  end

  it 'C07: cancelling a resting order and then crossing it produces no trade' do
    rest_sell(order_id: 'cancel-race')
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    exchange.cancel_order(order_id: 'cancel-race')
    exchange.run_settlement_worker(symbol: 'BTCUSDT')

    result = exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'late-buy',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    expect(result[:status]).to eq('OPEN')
    expect(result[:trades]).to be_empty
    expect(result[:executed_quantity]).to eq(0)
  end

  it 'C07: cancelling an already filled order reports the terminal match without a second release' do
    rest_sell(order_id: 'filled-1', quantity: 0.5)
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'take-1',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    outbox_before = matching_redis.xlen('split:settlement_outbox:BTCUSDT')

    cancel = exchange.cancel_order(order_id: 'filled-1')
    expect(cancel[:cancel_status]).to eq('TERMINAL')
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to eq(outbox_before)
    expect(available('seller', 'BTC')).to eq(btc(9.5))
  end

  it 'O08: applies configured outbox backpressure without trimming pending work' do
    limited = RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: :async,
      clock: clock,
      max_unsettled_outbox_length: 1
    )
    limited.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    limited.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))

    first = limited.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'bp-1',
                                      user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    expect(first[:ok]).to be(true)
    second = limited.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'bp-2',
                                       user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    expect(second[:ok]).to be(true)
    expect(limited.send(:backpressure?, 'BTCUSDT')).to be(true)

    third = limited.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'bp-3',
                                      user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    expect(third[:error]).to eq('BACKPRESSURE')
    expect(third[:reason]).to eq('outbox_length')
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to eq(2)

    limited.run_settlement_worker(symbol: 'BTCUSDT')
    fourth = limited.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'bp-4',
                                       user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    expect(fourth[:ok]).to be(true)
  end

  it 'journals every settled event when a journal is configured' do
    journal = RedisExchange::Split::MemoryJournal.new(clock: clock)
    rest_sell
    stats = exchange.settlement_worker(symbol: 'BTCUSDT', journal: journal).run_until_idle
    expect(stats[:processed]).to eq(1)
    expect(journal.size).to eq(1)
    expect(journal.records.first.kind).to eq('settlement')
    expect(journal.records.first.business_id).to eq('BTCUSDT:1:1')
  end

  it 'returns PENDING_SETTLEMENT on a sync timeout and resolves on retry after settlement' do
    sync = RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: :sync,
      settlement_timeout_ms: 25,
      poll_interval_ms: 2,
      clock: RedisExchange::Split::Clock.new
    )
    sync.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))

    first = sync.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'sync-1',
                                   user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    expect(first[:ok]).to be(true)
    expect(first[:settlement_status]).to eq('PENDING_SETTLEMENT')

    settle

    retried = sync.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'sync-1',
                                     user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    expect(retried[:settlement_status]).to eq('SETTLED')
  end

  it 'D10: a sync submit returns SETTLED when a worker drains concurrently' do
    stop = false
    worker_matching = Redis.new(url: 'redis://127.0.0.1:6379/14')
    worker_account = Redis.new(url: 'redis://127.0.0.1:6379/15')
    worker = RedisExchange::Split::SettlementWorker.new(
      account: worker_account,
      matching: worker_matching,
      symbol: 'BTCUSDT',
      clock: RedisExchange::Split::Clock.new
    )
    thread = Thread.new do
      until stop
        worker.run_until_idle(max_batches: 10)
        sleep 0.002
      end
    end

    sync = RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: :sync,
      settlement_timeout_ms: 2_000,
      poll_interval_ms: 2,
      clock: RedisExchange::Split::Clock.new
    )
    sync.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    result = sync.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'sync-live',
                                    user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    expect(result[:settlement_status]).to eq('SETTLED')
    expect(sync.settlement_status('sync-live')[:settlement_status]).to eq('SETTLED')
  ensure
    stop = true
    thread&.join(2)
    worker_matching&.close
    worker_account&.close
  end

  it 'C02: a retry after a crash before the response returns the first hold' do
    crashes = RedisExchange::Split::FaultInjector.new
    crashes.on(:HOLD_RESERVED) { raise RedisExchange::Split::SimulatedCrash, 'caller died' }
    limited = RedisExchange::Split::Client.new(
      matching_redis: matching_redis, account_redis: account_redis,
      settlement_mode: :async, clock: clock, fault_injector: crashes
    )

    expect do
      limited.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'c02',
                                user_id: 'buyer', price: price(30_000), quantity: qty(1))
    end.to raise_error(RedisExchange::Split::SimulatedCrash)

    crashes.off(:HOLD_RESERVED)
    retried = limited.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'c02',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(1))
    expect(retried[:ok]).to be(true)
    expect(retried[:status]).to eq('OPEN')

    locks = ledger_entries.count { |entry| entry['biz_id'] == 'HOLD_RESERVE:c02' && entry['action'] == 'LOCK' }
    expect(locks).to eq(1)
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))
  end

  it 'C06: a retry after MATCH_COMMITTED returns the same match and settles once' do
    rest_sell(order_id: 'c06-maker')
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    crashes = RedisExchange::Split::FaultInjector.new
    crashes.on(:MATCH_COMMITTED) { raise RedisExchange::Split::SimulatedCrash, 'response lost' }
    limited = RedisExchange::Split::Client.new(
      matching_redis: matching_redis, account_redis: account_redis,
      settlement_mode: :async, clock: clock, fault_injector: crashes
    )

    expect do
      limited.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'c06',
                                user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    end.to raise_error(RedisExchange::Split::SimulatedCrash)

    crashes.off(:MATCH_COMMITTED)
    retried = limited.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'c06',
                                        user_id: 'buyer', price: price(30_000), quantity: qty(0.5))
    expect(retried[:ok]).to be(true)
    expect(retried[:status]).to eq('FILLED')
    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)

    trades = matching_redis.xrange('trades:BTCUSDT', '-', '+')
    expect(trades.length).to eq(1)
    expect(available('buyer', 'BTC')).to eq(btc(0.5) - btc(0.0005))
    expect(hold('c06')[:state]).to eq('CLOSED')
  end

  it 'D03: resumes matching after the matching Redis is unavailable before commit' do
    crashes = RedisExchange::Split::FaultInjector.new
    crashes.on(:MATCH_BEFORE_COMMIT) { raise Redis::CommandError, 'matching redis unavailable' }
    limited = RedisExchange::Split::Client.new(
      matching_redis: matching_redis, account_redis: account_redis,
      settlement_mode: :async, clock: clock, fault_injector: crashes
    )

    result = limited.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'd03',
                                       user_id: 'buyer', price: price(30_000), quantity: qty(1))
    expect(result[:error]).to eq('RECOVERY_REQUIRED')
    expect(result[:settlement_status]).to eq('RECOVERY_REQUIRED')
    expect(hold('d03')[:state]).to eq('HELD')

    crashes.off(:MATCH_BEFORE_COMMIT)
    recovered = limited.recovery_manager.recover_order('d03')
    expect(recovered[:ok]).to be(true)
    expect(recovered[:action]).to eq(:resume_match)
    expect(limited.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(exchange.order('d03')[:status]).to eq('OPEN')
    expect(reserved('buyer', 'USDT')).to eq(usdt(30_000))
  end

  it 'O06: a batch missing its final event never becomes SETTLED' do
    rest_sell(order_id: 'o06-source')
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    cancel = exchange.cancel_order(order_id: 'o06-source')
    entries = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+')
    last_id, last_fields = entries.last
    last_seq = JSON.parse(last_fields['payload'])['event_seq']
    matching_redis.xdel('split:settlement_outbox:BTCUSDT', last_id)
    matching_redis.hdel('split:outbox_index:BTCUSDT', last_seq)

    stats = exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:failed]).to eq(0)
    batch = exchange.settlement.batch(cancel[:batch_id])
    expect(batch[:state]).to eq('PENDING')
    expect(batch[:next_index]).to eq('2')
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to be < matching_redis.get('split:outbox_seq:BTCUSDT').to_i
    expect(exchange.reconcile('BTCUSDT')[:checks].find { |check| check[:name] == 'watermarks' }[:details][:pending_events])
      .to be >= 1
  end
end
