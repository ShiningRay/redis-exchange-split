# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'Durability: real process restart and data loss', :aggregate_failures do
  before do
    @matching_server = SplitSpec::RedisProcess.new
    @account_server = SplitSpec::RedisProcess.new
    @matching = @matching_server.redis
    @account = @account_server.redis
    @client = RedisExchange::Split::Client.new(
      matching_redis: @matching,
      account_redis: @account,
      settlement_mode: :async,
      clock: RedisExchange::Split::Clock.new
    )
    @client.seed_asset(asset: 'BTC', balance_scale: 100_000_000)
    @client.seed_asset(asset: 'USDT', balance_scale: 100)
    @client.seed_market(symbol: 'BTCUSDT', base_asset: 'BTC', quote_asset: 'USDT',
                        price_scale: 100, quantity_scale: 100_000_000,
                        maker_fee_bps: 5, taker_fee_bps: 10, min_qty: 100_000, min_notional: 1_000)
    @client.add_funds(user_id: 'seller', asset: 'BTC', amount: 1_000_000_000)
    @client.add_funds(user_id: 'buyer', asset: 'USDT', amount: 10_000_000)
  end

  after do
    @matching&.close
    @account&.close
    @matching_server&.cleanup
    @account_server&.cleanup
  end

  it 'D04: matching process loss after match commit keeps the outbox replayable' do
    result = @client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'restart-matching',
                                       user_id: 'seller', price: 3_000_000, quantity: 50_000_000)
    expect(result[:ok]).to be(true), result.inspect
    expect(@matching_server.redis.xlen('split:settlement_outbox:BTCUSDT')).to be >= 1

    @matching_server.kill!
    @matching_server.start

    stats = @client.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:failed]).to eq(0)
    record = @account.hgetall('split:order_settlement:restart-matching')
    expect(record['state']).to eq('SETTLED')
    expect(@account.hget('split:hold:restart-matching', 'state')).to eq('HELD')
    expect(@account.hget('balance:seller', 'BTC:reserved').to_i).to eq(50_000_000)
  end

  it 'D05: account process loss before settlement leaves the event pending and settles after restart' do
    @client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'restart-account',
                              user_id: 'seller', price: 3_000_000, quantity: 50_000_000)
    @client.run_settlement_worker(symbol: 'BTCUSDT')
    cancel = @client.cancel_order(order_id: 'restart-account')
    expect(cancel[:ok]).to be(true)

    @account_server.kill!
    @account_server.start

    stats = @client.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:failed]).to eq(0)
    expect(@account.hget('split:hold:restart-account', 'state')).to eq('CLOSED')
    expect(@account.hget('balance:seller', 'BTC:available').to_i).to eq(1_000_000_000)
    expect(@account.hget('balance:seller', 'BTC:reserved').to_i).to eq(0)
  end

  it 'R02: losing the account data after matching accepted the order halts instead of inventing a hold' do
    @client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'lost-account',
                              user_id: 'seller', price: 3_000_000, quantity: 50_000_000)
    @client.run_settlement_worker(symbol: 'BTCUSDT')
    @client.place_limit_order(symbol: 'BTCUSDT', side: 'BUY', order_id: 'lost-account-taker',
                              user_id: 'buyer', price: 3_000_000, quantity: 50_000_000)

    @account_server.wipe_and_restart!

    stats = @client.run_settlement_worker(symbol: 'BTCUSDT')
    expect(stats[:failed]).to eq(1)
    expect(@account.hget('split:recovery_required', 'BTCUSDT').to_i).to eq(1)
    expect(@account.exists?('split:hold:lost-account')).to be(false)
  end

  it 'R01: losing the matching data while a hold exists halts with a recovery requirement' do
    @client.place_limit_order(symbol: 'BTCUSDT', side: 'SELL', order_id: 'lost-matching',
                              user_id: 'seller', price: 3_000_000, quantity: 50_000_000)

    @matching_server.wipe_and_restart!

    diagnosis = @client.recovery_manager.inspect_order('lost-matching')
    expect(diagnosis[:intent_state]).to be_nil
    expect(diagnosis[:hold_state]).to eq('HELD')
    expect(diagnosis[:action]).to eq(:halt_with_reason)
    expect(diagnosis[:reason]).to eq('hold_without_intent')

    recovered = @client.recovery_manager.recover_order('lost-matching')
    expect(recovered[:ok]).to be(false)
    expect(recovered[:error]).to eq('RECOVERY_REQUIRED')
    expect(@account.hget('balance:seller', 'BTC:reserved').to_i).to eq(50_000_000)
  end
end
