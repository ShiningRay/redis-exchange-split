# frozen_string_literal: true

require 'redis'
require 'uri'

module SplitSpec
  # Two disposable Redis databases.
  #
  # Safety rules, enforced by default:
  #   * the host must be loopback (127.0.0.1 / localhost / ::1) or a unix socket;
  #   * the database index must be non-zero;
  #   * the two databases must differ.
  #
  # Set SPLIT_TEST_ALLOW_NONDISPOSABLE=1 only when you intentionally point the
  # suite at a throwaway remote instance.
  class RedisPair
    DEFAULT_MATCHING_URL = 'redis://127.0.0.1:6379/14'
    DEFAULT_ACCOUNT_URL = 'redis://127.0.0.1:6379/15'

    attr_reader :matching, :account

    def self.build
      matching_url = ENV['SPLIT_TEST_MATCHING_URL'] || DEFAULT_MATCHING_URL
      account_url = ENV['SPLIT_TEST_ACCOUNT_URL'] || DEFAULT_ACCOUNT_URL
      new(matching_url, account_url)
    end

    def initialize(matching_url, account_url)
      guard!(matching_url)
      guard!(account_url)

      @matching = Redis.new(url: matching_url)
      @account = Redis.new(url: account_url)
      @matching.ping
      @account.ping
      return unless db_for(matching_url) == db_for(account_url)

      raise "matching and account must use different Redis databases (#{matching_url})"
    end

    def flush!
      @matching.flushdb
      @account.flushdb
    end

    def close
      @matching.close if @matching.respond_to?(:close)
      @account.close if @account.respond_to?(:close)
    end

    private

    def guard!(url)
      return if ENV['SPLIT_TEST_ALLOW_NONDISPOSABLE'] == '1'

      uri = URI.parse(url)
      loopback = ['127.0.0.1', 'localhost', '::1', nil].include?(uri.host)
      unix = uri.scheme == 'unix'
      unless loopback || unix
        raise "refusing non-disposable Redis host #{uri.host.inspect}; set SPLIT_TEST_ALLOW_NONDISPOSABLE=1 to override"
      end
      return unless db_for(url).zero?

      raise 'refusing Redis database 0; choose a disposable database (e.g. /14 and /15)'
    end

    def db_for(url)
      uri = URI.parse(url)
      path = uri.path.to_s.sub('/', '')
      path.empty? ? 0 : path.to_i
    end
  end

  # Shared fixture values from docs/test-scenarios.md section 2.
  module Fixture
    SYMBOL = 'BTCUSDT'
    BASE = 'BTC'
    QUOTE = 'USDT'
    BASE_SCALE = 100_000_000
    QUOTE_SCALE = 100
    PRICE_SCALE = 100
    QUANTITY_SCALE = 100_000_000
    MAKER_FEE_BPS = 5
    TAKER_FEE_BPS = 10
    MIN_QTY = 100_000
    MIN_NOTIONAL = 1_000

    module_function

    def seed(client)
      client.seed_asset(asset: BASE, balance_scale: BASE_SCALE)
      client.seed_asset(asset: QUOTE, balance_scale: QUOTE_SCALE)
      client.seed_market(
        symbol: SYMBOL,
        base_asset: BASE,
        quote_asset: QUOTE,
        price_scale: PRICE_SCALE,
        quantity_scale: QUANTITY_SCALE,
        maker_fee_bps: MAKER_FEE_BPS,
        taker_fee_bps: TAKER_FEE_BPS,
        min_qty: MIN_QTY,
        min_notional: MIN_NOTIONAL
      )
    end

    # Human-unit helpers for readable spec values. Decimal.scale parses the
    # decimal text exactly, so 0.6 cannot lose a minor unit to binary rounding.
    def usdt(amount) = RedisExchange::Split::Decimal.scale(amount, QUOTE_SCALE)
    def btc(amount) = RedisExchange::Split::Decimal.scale(amount, BASE_SCALE)
    def price(amount) = RedisExchange::Split::Decimal.scale(amount, PRICE_SCALE)
    def qty(amount) = RedisExchange::Split::Decimal.scale(amount, QUANTITY_SCALE)
  end
end
