# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M6: strict journal recovery and replay guards' do
  before(:all) { SplitSpec::PostgresJournalHelper.prepare! }

  let(:journal) { SplitSpec::PostgresJournalHelper.journal }

  before do
    journal.truncate!
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  after { journal.close }

  def strict_client
    RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: :async,
      clock: clock,
      journal: journal,
      strict_journal: true
    )
  end

  it 'restores a lost outbox stream from the journal match batch and settles once' do
    client = strict_client
    result = client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'restore-1',
                                      user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    record = journal.fetch("match:#{result[:batch_id]}")
    expect(record).not_to be_nil
    events = JSON.parse(record.payload)['events']
    expect(events.length).to eq(1)

    stream = RedisExchange::Split::Keys.settlement_outbox('BTCUSDT')
    index = RedisExchange::Split::Keys.outbox_index('BTCUSDT')
    matching_redis.del(stream, index)
    expect(matching_redis.xlen(stream)).to eq(0)

    restored = client.recovery_manager.recover_order('restore-1')
    expect(restored[:ok]).to be(true)
    expect(restored[:action]).to eq(:restore_outbox)
    expect(restored[:restored]).to eq(1)
    expect(matching_redis.xlen(stream)).to eq(1)

    expect(exchange.run_settlement_worker(symbol: 'BTCUSDT')[:failed]).to eq(0)
    expect(settlement_record('restore-1')[:state]).to eq('SETTLED')
    expect(reserved('seller', 'BTC')).to eq(btc(0.5))
  end

  it 'refuses to replay a checkpoint over a newer account state' do
    client = strict_client
    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'guard-1',
                             user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    client.run_settlement_worker(symbol: 'BTCUSDT', journal: journal)
    first_record = journal.records_after(0).find { |record| record.kind == 'settlement' }
    expect(first_record).not_to be_nil

    allowed = client.recovery_manager.replay_decision('BTCUSDT', business_id: first_record.business_id)
    expect(allowed[:ok]).to be(true)

    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'guard-2',
                             user_id: 'seller', price: price(30_000), quantity: qty(0.1))
    client.run_settlement_worker(symbol: 'BTCUSDT', journal: journal)
    refused = client.recovery_manager.replay_decision('BTCUSDT', business_id: first_record.business_id)
    expect(refused[:ok]).to be(false)
    expect(refused[:reason]).to eq('replay_targets_newer_account_state')
    expect(refused[:account_settled_seq]).to be > refused[:checkpoint_event_seq]
  end

  it 'journals an epoch fence' do
    client = strict_client
    result = client.recovery_manager.fence!('BTCUSDT')
    expect(result[:epoch]).to eq(2)
    record = journal.fetch('epoch:BTCUSDT:2')
    expect(record).not_to be_nil
    expect(JSON.parse(record.payload)['epoch']).to eq(2)
  end

  it 'halts a matched intent when both the outbox and the journal evidence are gone' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'lost-all',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    matching_redis.del(RedisExchange::Split::Keys.settlement_outbox('BTCUSDT'))
    matching_redis.del(RedisExchange::Split::Keys.outbox_index('BTCUSDT'))

    result = exchange.recovery_manager.recover_order('lost-all')
    expect(result[:ok]).to be(false)
    expect(result[:error]).to eq('RECOVERY_REQUIRED')
    expect(result[:reason]).to eq('matched_without_outbox_evidence')
    expect(hold('lost-all')[:state]).to eq('HELD')
  end

  it 'detects an account-side hold loss without inventing a replacement' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'hold-loss',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    account_redis.del('split:hold:hold-loss')
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'hold-loss-taker',
                               user_id: 'buyer', price: price(30_000), quantity: qty(0.5))

    stats = exchange.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:failed]).to eq(1)
    expect(account_redis.hget('split:recovery_required', 'BTCUSDT').to_i).to eq(1)
    expect(exchange.reconcile('BTCUSDT')[:ok]).to be(false)
    expect(account_redis.exists?('split:hold:hold-loss')).to be(false)
  end

  it 'halts when a settled event loses its settlement record' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'settle-loss',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    settle
    event_id = JSON.parse(matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').first[1]['payload'])['event_id']
    account_redis.del("split:settlement:#{event_id}")
    balances = SplitSpec::Snapshot.account(account_redis)[:balances]
    payload = matching_redis.xrange('split:settlement_outbox:BTCUSDT', '-', '+').first[1]['payload']

    replay = exchange.settlement.settle(payload)
    expect(replay[:ok]).to be(false)
    expect(replay[:error]).to eq('RECOVERY_REQUIRED')
    expect(SplitSpec::Snapshot.account(account_redis)[:balances]).to eq(balances)
  end

  it 'detects an orphan settlement after a matching-side rollback' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'orphan-settle',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    settle
    # Simulate matching state being restored to before the match.
    matching_redis.del('split:settlement_outbox:BTCUSDT', 'split:outbox_index:BTCUSDT',
                       'split:outbox_seq:BTCUSDT', 'split:ack_seq:BTCUSDT')

    report = exchange.reconcile('BTCUSDT')
    watermark = report[:checks].find { |check| check[:name] == 'watermarks' }
    expect(watermark[:ok]).to be(false)
    expect(report[:ok]).to be(false)
  end

  it 'detects both domains restored to different points' do
    exchange.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'skew',
                               user_id: 'seller', price: price(30_000), quantity: qty(0.5))
    settle
    account_redis.set('split:settled_seq:BTCUSDT', '7')
    report = exchange.reconcile('BTCUSDT')
    details = report[:checks].find { |check| check[:name] == 'watermarks' }[:details]
    expect(details[:settled_seq]).to eq(7)
    expect(report[:ok]).to be(false)
  end

  it 'returns no evidence for a journal record that does not exist' do
    result = exchange.recovery_manager.replay_decision('BTCUSDT', business_id: 'missing')
    expect(result[:ok]).to be(false)
    expect(result[:reason]).to eq('journal_record_missing')
  end
end
