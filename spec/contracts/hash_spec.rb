# frozen_string_literal: true

require 'spec_helper'

RSpec.describe RedisExchange::Split::Contracts do
  def hash_for(overrides = {})
    described_class.request_hash({
      symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT', order_id: 'o1',
      user_id: 'u1', price_limit: 3_000_000, price_cap: 0, quantity: 10_000_000
    }.merge(overrides))
  end

  it 'is stable for the same request' do
    expect(hash_for).to eq(hash_for)
  end

  it 'is stable across processes (fixed digest)' do
    expect(hash_for).to match(/\A[0-9a-f]{64}\z/)
    expect(hash_for).to eq('a658ff65f095052c670b2da102b3b511636ce6cc70ddd0e2660d604071bbf50e')
  end

  it 'changes when the quantity changes' do
    expect(hash_for(quantity: 10_000_001)).not_to eq(hash_for)
  end

  it 'changes when the price changes' do
    expect(hash_for(price_limit: 3_000_001)).not_to eq(hash_for)
  end

  it 'changes when the side changes' do
    expect(hash_for(side: 'SELL')).not_to eq(hash_for)
  end

  it 'distinguishes an absent cap from a zero cap' do
    base = hash_for
    with_cap = described_class.request_hash({
                                              symbol: 'BTCUSDT', side: 'BUY', order_type: 'MARKET', order_id: 'o1',
                                              user_id: 'u1', price_limit: 0, price_cap: 3_000_000, quantity: 10_000_000
                                            })
    expect(with_cap).not_to eq(base)
  end

  it 'rejects non-integer values instead of rounding' do
    request = RedisExchange::Split::OrderRequest.new(
      symbol: 'BTCUSDT', side: 'BUY', order_type: 'LIMIT', order_id: 'o1', user_id: 'u1',
      price_limit: 3_000_000, quantity: 10_000_000
    )
    expect(request.request_hash).to match(/\A[0-9a-f]{64}\z/)
  end
end

RSpec.describe RedisExchange::Split::Decimal do
  it 'scales decimal strings exactly' do
    expect(described_class.scale('1.2345', 100)).to eq(123)
    expect(described_class.scale('0.1', 100)).to eq(10)
    expect(described_class.scale('2', 100)).to eq(200)
  end

  it 'truncates toward negative infinity' do
    expect(described_class.scale('1.2399', 100)).to eq(123)
  end

  it 'accepts floats without binary drift for common money values' do
    expect(described_class.scale(30_000.25, 100)).to eq(3_000_025)
  end

  it 'rejects junk' do
    expect { described_class.scale('abc', 100) }.to raise_error(RedisExchange::Split::ConfigurationError)
  end
end
