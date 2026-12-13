# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M6: strict PostgreSQL journal' do
  before(:all) do
    SplitSpec::PostgresJournalHelper.prepare!
  end

  let(:journal) { SplitSpec::PostgresJournalHelper.journal }

  before do
    journal.truncate!
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  after { journal.close }

  def strict_client(journal:, settlement_mode: :async)
    RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: settlement_mode,
      clock: clock,
      journal: journal,
      strict_journal: true
    )
  end

  it 'sets synchronous_commit and appends idempotently' do
    expect(journal.connection.exec('SHOW synchronous_commit').first['synchronous_commit']).to eq('on')
    first = journal.append(kind: 'intent', business_id: 'same-id', payload: { a: 1 })
    second = journal.append(kind: 'intent', business_id: 'same-id', payload: { a: 2 })
    expect(second.payload).to eq(first.payload)
    expect(journal.count(kind: 'intent')).to eq(1)
  end

  it 'records intent, hold, match, and settlement before acknowledging success' do
    client = strict_client(journal: journal)
    result = client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'strict-1',
                                      user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    expect(result[:ok]).to be(true)

    client.run_settlement_worker(symbol: 'BTCUSDT', journal: journal)

    kinds = journal.records_after(0).map(&:kind)
    expect(kinds).to include('intent', 'hold', 'match', 'settlement_result', 'settlement')
    expect(journal.fetch('intent:strict-1')).not_to be_nil
    expect(journal.fetch('hold:strict-1')).not_to be_nil
    expect(journal.fetch('match:BTCUSDT:1')).not_to be_nil
    expect(journal.fetch('settlement:strict-1:BTCUSDT:1')).not_to be_nil
    expect(journal.checkpoint('BTCUSDT')).not_to be_nil
  end

  it 'refuses to acknowledge a success when the journal is unavailable' do
    failing = SplitSpec::FailingJournal.new(fail_on: :intent, clock: clock)
    client = strict_client(journal: failing)
    result = client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'no-journal',
                                      user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    expect(result[:ok]).to be(false)
    expect(result[:error]).to eq('RECOVERY_REQUIRED')
    expect(result[:reason]).to eq('journal_unavailable')
    expect(exchange.reservation.hold('no-journal')).to be_nil
  end

  it 'keeps the outbox replayable when a crash lands after match commit before the journal append' do
    failing = SplitSpec::FailingJournal.new(fail_on: :match, clock: clock)
    client = strict_client(journal: failing)
    result = client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'crash-journal',
                                      user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    expect(result[:ok]).to be(false)
    expect(result[:error]).to eq('RECOVERY_REQUIRED')

    # The match committed, so the outbox is authoritative for replay.
    expect(exchange.matching_engine.intent('crash-journal')[:state]).to eq('MATCHED')
    expect(matching_redis.xlen('split:settlement_outbox:BTCUSDT')).to be >= 1
    expect(failing.fetch('match:BTCUSDT:1')).to be_nil

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(exchange.reconcile('BTCUSDT')[:ok]).to be(true)
    expect(settlement_record('crash-journal')[:state]).to eq('SETTLED')
  end

  it 'does not ACK when the journal append crashes after the account commit' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'ack-journal',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    crashes = RedisExchange::Split::FaultInjector.new
    crashes.on(:JOURNAL_BEFORE_APPEND) { raise RedisExchange::Split::SimulatedCrash, 'journal down' }

    worker = exchange.settlement_worker(symbol: 'BTCUSDT', journal: journal, fault_injector: crashes)
    expect { worker.run_until_idle }.to raise_error(RedisExchange::Split::SimulatedCrash)
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to eq(1)
    expect(matching_redis.get('split:ack_seq:BTCUSDT')).to be_nil
    expect(journal.count(kind: 'settlement')).to eq(0)

    crashes.off(:JOURNAL_BEFORE_APPEND)
    worker.run_until_idle
    expect(journal.count(kind: 'settlement')).to eq(1)
    expect(matching_redis.get('split:ack_seq:BTCUSDT').to_i).to eq(1)
  end
end
