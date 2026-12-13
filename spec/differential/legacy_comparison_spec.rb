# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'Differential: split engine vs legacy engine vs reference model' do
  def fixed_quantity = 100_000_000
  def fixed_price = 100
  def fixed_base = 100_000_000
  def fixed_quote = 100

  scenarios = [
    {
      name: 'shared book fixture',
      makers: [
        { side: 'SELL', price: 29_900, quantity: 0.4, user: 'seller' },
        { side: 'SELL', price: 30_000, quantity: 0.6, user: 'seller' }
      ],
      taker: { side: 'BUY', price: 30_010, quantity: 1.0, user: 'buyer' }
    },
    {
      name: 'FIFO at one price level',
      makers: [
        { side: 'SELL', price: 30_000, quantity: 0.5, user: 'seller' },
        { side: 'SELL', price: 30_000, quantity: 0.5, user: 'seller' }
      ],
      taker: { side: 'BUY', price: 30_000, quantity: 0.75, user: 'buyer' }
    },
    {
      name: 'price improvement on the taker',
      makers: [{ side: 'SELL', price: 29_000, quantity: 0.4, user: 'seller' }],
      taker: { side: 'BUY', price: 30_000, quantity: 0.4, user: 'buyer' }
    },
    {
      name: 'sell side against bids',
      makers: [
        { side: 'BUY', price: 30_000, quantity: 0.3, user: 'buyer' },
        { side: 'BUY', price: 29_900, quantity: 0.7, user: 'buyer' }
      ],
      taker: { side: 'SELL', price: 29_800, quantity: 0.8, user: 'seller' }
    },
    {
      name: 'zero fees',
      fees: { maker: 0, taker: 0 },
      makers: [{ side: 'SELL', price: 30_000, quantity: 0.5, user: 'seller' }],
      taker: { side: 'BUY', price: 30_000, quantity: 0.5, user: 'buyer' }
    },
    {
      name: 'one hundred percent taker fee',
      fees: { maker: 5, taker: 10 },
      taker_fee_bps: 10_000,
      makers: [{ side: 'SELL', price: 30_000, quantity: 0.5, user: 'seller' }],
      taker: { side: 'BUY', price: 30_000, quantity: 0.5, user: 'buyer' }
    },
    {
      name: 'small quantity and rounding',
      min_qty: 1,
      min_notional: 1,
      makers: [{ side: 'SELL', price: 30_001, quantity: 0.000003, user: 'seller' }],
      taker: { side: 'BUY', price: 30_001, quantity: 0.000003, user: 'buyer' }
    }
  ]

  def scaled_price(value) = SplitSpec::Fixture.price(value)
  def scaled_quantity(value) = SplitSpec::Fixture.qty(value)

  def factors
    [fixed_base / fixed_quantity, fixed_quote / fixed_price]
  end

  def reference_result(scenario)
    fees = scenario[:fees] || { maker: 5, taker: 10 }
    reference = RedisExchange::Split::ReferenceMatcher.new(
      quantity_scale: fixed_quantity,
      price_scale: fixed_price,
      base_scale: fixed_base,
      quote_scale: fixed_quote,
      maker_fee_bps: fees[:maker],
      taker_fee_bps: scenario[:taker_fee_bps] || fees[:taker]
    )
    book = scenario[:makers].each_with_index.map do |maker, index|
      {
        order_id: "maker-#{index}",
        user_id: maker[:user],
        side: maker[:side],
        price: scaled_price(maker[:price]),
        quantity: scaled_quantity(maker[:quantity]),
        sequence: index
      }
    end
    taker = {
      side: scenario[:taker][:side],
      price_limit: scaled_price(scenario[:taker][:price]),
      quantity: scaled_quantity(scenario[:taker][:quantity]),
      taker_fee_bps: scenario[:taker_fee_bps]
    }
    reference.match(book: book, taker: taker)
  end

  def seed_split(scenario)
    fees = scenario[:fees] || { maker: 5, taker: 10 }
    exchange.seed_market(
      symbol: 'BTCUSDT', base_asset: 'BTC', quote_asset: 'USDT',
      price_scale: fixed_price, quantity_scale: fixed_quantity,
      maker_fee_bps: fees[:maker], taker_fee_bps: fees[:taker],
      min_qty: scenario[:min_qty] || 100_000, min_notional: scenario[:min_notional] || 1_000
    )
    exchange.add_funds(user_id: 'seller', asset: 'BTC', amount: SplitSpec::Fixture.btc(10))
    exchange.add_funds(user_id: 'buyer', asset: 'USDT', amount: SplitSpec::Fixture.usdt(100_000))
    return unless scenario[:taker_fee_bps]

    exchange.set_user_fees(user_id: 'buyer', taker_fee_bps: scenario[:taker_fee_bps])
  end

  def run_split(scenario)
    seed_split(scenario)
    scenario[:makers].each_with_index do |maker, index|
      exchange.place_limit_order(
        symbol: 'BTCUSDT', side: maker[:side], order_id: "maker-#{index}",
        user_id: maker[:user], price: scaled_price(maker[:price]),
        quantity: scaled_quantity(maker[:quantity])
      )
    end
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    result = exchange.place_limit_order(
      symbol: 'BTCUSDT', side: scenario[:taker][:side], order_id: 'taker-1',
      user_id: scenario[:taker][:user], price: scaled_price(scenario[:taker][:price]),
      quantity: scaled_quantity(scenario[:taker][:quantity])
    )
    exchange.run_settlement_worker(symbol: 'BTCUSDT')
    result
  end

  def run_legacy(scenario)
    fees = scenario[:fees] || { maker: 5, taker: 10 }
    redis = Redis.new(url: 'redis://127.0.0.1:6379/13')
    redis.flushdb
    client = SplitSpec::LegacyEngine.client
    client.seed_asset(asset: 'BTC', balance_scale: fixed_base)
    client.seed_asset(asset: 'USDT', balance_scale: fixed_quote)
    client.seed_market(
      symbol: 'BTCUSDT', base_asset: 'BTC', quote_asset: 'USDT',
      price_scale: fixed_price, quantity_scale: fixed_quantity,
      maker_fee_bps: fees[:maker], taker_fee_bps: fees[:taker],
      min_qty: scenario[:min_qty] || 100_000, min_notional: scenario[:min_notional] || 1_000
    )
    client.set_balance(user_id: 'seller', asset: 'BTC', available: SplitSpec::Fixture.btc(10))
    client.set_balance(user_id: 'buyer', asset: 'USDT', available: SplitSpec::Fixture.usdt(100_000))
    if scenario[:taker_fee_bps]
      client.set_user_fees(user_id: 'buyer', maker_fee_bps: fees[:maker],
                           taker_fee_bps: scenario[:taker_fee_bps])
    end

    scenario[:makers].each_with_index do |maker, index|
      client.place_limit_order(
        symbol: 'BTCUSDT', side: maker[:side], order_id: "maker-#{index}",
        user_id: maker[:user], price: scaled_price(maker[:price]),
        quantity: scaled_quantity(maker[:quantity])
      )
    end
    result = client.place_limit_order(
      symbol: 'BTCUSDT', side: scenario[:taker][:side], order_id: 'taker-1',
      user_id: scenario[:taker][:user], price: scaled_price(scenario[:taker][:price]),
      quantity: scaled_quantity(scenario[:taker][:quantity])
    )
    [result, redis]
  end

  def normalize_trades(trades)
    trades.map do |trade|
      {
        maker_order_id: trade[:maker_order_id],
        taker_side: trade[:taker_side],
        price: trade[:price].to_i,
        quantity: trade[:quantity].to_i,
        quote: trade[:quote].to_i,
        taker_fee: trade[:taker_fee].to_i,
        maker_fee: trade[:maker_fee].to_i
      }
    end
  end

  def normalize_legacy_trades(trades)
    base_factor, quote_factor = factors
    trades.map do |trade|
      taker_factor = trade[:taker_side] == 'BUY' ? base_factor : quote_factor
      maker_factor = trade[:taker_side] == 'BUY' ? quote_factor : base_factor
      {
        maker_order_id: trade[:maker_order_id],
        taker_side: trade[:taker_side],
        price: trade[:price].to_i,
        quantity: trade[:quantity].to_i,
        quote: trade[:quote].to_i,
        taker_fee: trade[:taker_fee].to_i * taker_factor,
        maker_fee: trade[:maker_fee].to_i * maker_factor
      }
    end
  end

  scenarios.each do |scenario|
    it "matches the reference and legacy engines: #{scenario[:name]}" do
      reference = reference_result(scenario)
      split_result = run_split(scenario)
      legacy_result, legacy_redis = run_legacy(scenario)

      expect(split_result[:ok]).to be(true), "split error: #{split_result[:error]}"
      expect(legacy_result[:error]).to be_nil, "legacy error: #{legacy_result[:error]}"

      expected_trades = normalize_trades(reference.trades.map(&:to_h))
      expect(normalize_trades(split_result[:trades])).to eq(expected_trades)
      expect(normalize_legacy_trades(legacy_result[:trades])).to eq(expected_trades)

      expect(split_result[:status]).to eq(reference.status)
      expect(legacy_result[:status]).to eq(reference.status)
      expect(split_result[:executed_quantity]).to eq(reference.executed_quantity)
      expect(legacy_result[:executed_quantity].to_i).to eq(reference.executed_quantity)
      expect(split_result[:taker_fee_paid]).to eq(reference.taker_fee_paid)
      expect(split_result[:maker_fee_charged]).to eq(reference.maker_fee_charged)
    ensure
      legacy_redis&.close
    end
  end
end
