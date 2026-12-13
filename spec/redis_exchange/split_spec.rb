# frozen_string_literal: true

RSpec.describe RedisExchange::Split do
  it 'loads a prerelease version' do
    expect(Gem::Version.new(described_class::VERSION).prerelease?).to be(true)
  end
end
