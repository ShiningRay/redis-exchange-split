# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'M6: strict account checkpoint restore' do
  before(:all) { SplitSpec::PostgresJournalHelper.prepare! }

  let(:journal) { SplitSpec::PostgresJournalHelper.journal }

  before do
    journal.truncate!
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: usdt(100_000))
  end

  after { journal.close }

  def strict_client
    @strict_client ||= RedisExchange::Split::Client.new(
      matching_redis: matching_redis,
      account_redis: account_redis,
      settlement_mode: :async,
      clock: clock,
      journal: journal,
      strict_journal: true
    )
  end

  def account_state
    {
      balances: SplitSpec::Snapshot.scan_hash(account_redis, 'balance:*'),
      holds: SplitSpec::Snapshot.scan_hash(account_redis, 'split:hold:*'),
      fees: SplitSpec::Snapshot.scan_hash(account_redis, 'fees:*'),
      settled_seq: account_redis.get('split:settled_seq:BTCUSDT'),
      order_settlements: SplitSpec::Snapshot.scan_hash(account_redis, 'split:order_settlement:*')
    }
  end

  def run_worker!
    strict_client.run_settlement_worker(symbol: 'BTCUSDT', journal: journal)
  end

  it 'F19/F20: restores a coherent account checkpoint and replays later events once' do
    client = strict_client
    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'cp-maker',
                             user_id: 'seller', price: price(30_000), quantity: qty(1))
    run_worker!
    checkpoint_id = client.checkpoint_service.capture('BTCUSDT')
    expect(checkpoint_id).to eq('checkpoint:BTCUSDT:1')

    client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'cp-taker',
                             user_id: 'buyer', price: price(30_000), quantity: qty(0.4))
    run_worker!
    expected = account_state
    expect(expected[:balances]['balance:buyer']['BTC:available'].to_i).to be_positive

    # Lose the whole account domain after the checkpoint.
    account_redis.flushdb
    expect(account_redis.get('split:settled_seq:BTCUSDT')).to be_nil

    restored = client.checkpoint_service.restore_account!('BTCUSDT', checkpoint_id)
    expect(restored[:ok]).to be(true), restored.inspect
    expect(restored[:account_settled_seq]).to eq(1)
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to eq(1)
    expect(account_redis.hget('split:hold:cp-maker', 'remaining_amount')).to eq(btc(1).to_s)
    expect(account_redis.hget('split:hold:cp-taker', 'state')).to eq('HELD')
    expect(account_redis.hget('split:hold:cp-taker', 'remaining_amount')).to eq(usdt(12_000).to_s)

    stats = run_worker!
    expect(stats[:failed]).to eq(0)
    expect(account_state).to eq(expected)
    expect(client.reconcile('BTCUSDT')[:ok]).to be(true)
  end

  it 'refuses to restore over a newer account state without force' do
    client = strict_client
    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'guard-maker',
                             user_id: 'seller', price: price(30_000), quantity: qty(1))
    run_worker!
    checkpoint_id = client.checkpoint_service.capture('BTCUSDT')

    client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'guard-taker',
                             user_id: 'buyer', price: price(30_000), quantity: qty(0.4))
    run_worker!

    refused = client.checkpoint_service.restore_account!('BTCUSDT', checkpoint_id)
    expect(refused[:ok]).to be(false)
    expect(refused[:reason]).to eq('replay_targets_newer_account_state')
    expect(account_redis.get('split:settled_seq:BTCUSDT').to_i).to be > 1
  end

  it 'requires a journal' do
    plain = RedisExchange::Split::Client.new(
      matching_redis: matching_redis, account_redis: account_redis, clock: clock
    )
    expect { plain.checkpoint_service }.to raise_error(RedisExchange::Split::ConfigurationError)
  end

  def matching_state
    {
      book_buy: matching_redis.zrange('book:BTCUSDT:BUY', 0, -1, withscores: true),
      book_sell: matching_redis.zrange('book:BTCUSDT:SELL', 0, -1, withscores: true),
      volume_buy: matching_redis.hgetall('volume:BTCUSDT:BUY'),
      volume_sell: matching_redis.hgetall('volume:BTCUSDT:SELL'),
      orders: SplitSpec::Snapshot.scan_hash(matching_redis, 'order:*'),
      intents: SplitSpec::Snapshot.scan_hash(matching_redis, 'split:intent:*')
                                  .transform_values { |raw| raw.slice('order_id', 'state', 'request_hash', 'batch_id') },
      outbox_seq: matching_redis.get('split:outbox_seq:BTCUSDT'),
      batch_seq: matching_redis.get('split:batch_seq:BTCUSDT'),
      seq: matching_redis.get('seq:BTCUSDT')
    }
  end

  it 'F21: rebuilds matching and account from a checkpoint plus journal command replay' do
    client = strict_client
    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'f21-maker',
                             user_id: 'seller', price: price(30_000), quantity: qty(1))
    run_worker!
    checkpoint_id = client.checkpoint_service.capture('BTCUSDT')

    client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'f21-taker',
                             user_id: 'buyer', price: price(30_000), quantity: qty(0.4))
    run_worker!
    client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'f21-rest',
                             user_id: 'seller', price: price(30_100), quantity: qty(0.5))
    run_worker!
    client.cancel_order(order_id: 'f21-rest')
    run_worker!

    expected_account = account_state
    expected_matching = matching_state
    expect(expected_matching[:orders]['order:f21-maker']['remaining'].to_i).to eq(qty(0.6))

    matching_redis.flushdb
    expect(matching_redis.get('split:outbox_seq:BTCUSDT')).to be_nil

    restored = client.checkpoint_service.restore_all_and_replay!('BTCUSDT', checkpoint_id, force: true)
    expect(restored[:ok]).to be(true), restored.inspect
    expect(restored[:replay][:intents]).to be >= 2
    expect(restored[:replay][:cancels]).to eq(1)

    stats = run_worker!
    expect(stats[:failed]).to eq(0)
    expect(account_state).to eq(expected_account)
    expect(matching_state).to eq(expected_matching)
    expect(client.reconcile('BTCUSDT')[:ok]).to be(true)
  end
end
