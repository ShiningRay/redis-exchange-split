# frozen_string_literal: true

module RedisExchange
  module Split
    # Seeds and reads the configuration both domains need. The matching side
    # owns the authoritative market/asset/fee hashes; the account side receives a
    # deliberately minimal snapshot used to validate settlement payloads.
    class Configuration
      ASSET_STATUSES = %w[ACTIVE HALTED].freeze
      MARKET_STATUSES = %w[OPEN HALTED CLOSED MAINTENANCE].freeze

      attr_reader :matching, :account, :scripts, :clock

      def initialize(matching:, account:, scripts:, clock:)
        @matching = matching
        @account = account
        @scripts = scripts
        @clock = clock
      end

      def seed_asset(asset:, balance_scale:, status: 'ACTIVE')
        balance_scale = Integer(balance_scale)
        raise ConfigurationError, 'balance_scale must be positive' unless balance_scale.positive?

        status = status.to_s.upcase
        raise ConfigurationError, "invalid asset status: #{status}" unless ASSET_STATUSES.include?(status)

        matching.hset(Keys.asset(asset), 'balance_scale', balance_scale, 'status', status)
        { ok: true, asset: asset, balance_scale: balance_scale, status: status }
      end

      def seed_market(symbol:, base_asset:, quote_asset:, price_scale: 1, quantity_scale: 1,
                      maker_fee_bps: 0, taker_fee_bps: 0, min_qty: 0, min_notional: 0,
                      status: 'OPEN', order_tombstone_ttl_sec: 86_400)
        price_scale = Integer(price_scale)
        quantity_scale = Integer(quantity_scale)
        raise ConfigurationError, 'price_scale must be positive' unless price_scale.positive?
        raise ConfigurationError, 'quantity_scale must be positive' unless quantity_scale.positive?

        [maker_fee_bps, taker_fee_bps].each do |bps|
          raise ConfigurationError, 'fee bps must be between 0 and 10000' unless (0..10_000).cover?(Integer(bps))
        end

        status = status.to_s.upcase
        raise ConfigurationError, "invalid market status: #{status}" unless MARKET_STATUSES.include?(status)

        base_scale = matching.hget(Keys.asset(base_asset), 'balance_scale')
        quote_scale = matching.hget(Keys.asset(quote_asset), 'balance_scale')
        raise ConfigurationError, 'seed assets before seeding the market' if base_scale.nil? || quote_scale.nil?
        unless divisible?(Integer(base_scale), quantity_scale) && divisible?(Integer(quote_scale), price_scale)
          raise ConfigurationError, 'asset balance scales must be exact multiples of the market scales'
        end

        version = matching.incr(Keys.config_version(symbol))
        mapping = {
          'symbol' => symbol,
          'base_asset' => base_asset,
          'quote_asset' => quote_asset,
          'price_scale' => price_scale,
          'quantity_scale' => quantity_scale,
          'maker_fee_bps' => Integer(maker_fee_bps),
          'taker_fee_bps' => Integer(taker_fee_bps),
          'min_qty' => Integer(min_qty),
          'min_notional' => Integer(min_notional),
          'status' => status,
          'order_tombstone_ttl_sec' => Integer(order_tombstone_ttl_sec),
          'config_version' => version
        }
        matching.hset(Keys.market(symbol), mapping)

        epoch = matching.get(Keys.epoch(symbol))
        if epoch.nil?
          epoch = '1'
          matching.set(Keys.epoch(symbol), epoch)
        end

        account.hset(Keys.market_config(symbol),
                     'symbol' => symbol,
                     'base_asset' => base_asset,
                     'quote_asset' => quote_asset,
                     'price_scale' => price_scale,
                     'quantity_scale' => quantity_scale,
                     'config_version' => version)
        account.set(Keys.account_epoch(symbol), epoch)

        { ok: true, symbol: symbol, epoch: Integer(epoch), config_version: version }
      end

      def set_user_fees(user_id:, maker_fee_bps: nil, taker_fee_bps: nil)
        mapping = {}
        mapping['maker_fee_bps'] = Integer(maker_fee_bps) if maker_fee_bps
        mapping['taker_fee_bps'] = Integer(taker_fee_bps) if taker_fee_bps
        raise ConfigurationError, 'at least one fee rate is required' if mapping.empty?

        matching.hset(Keys.user_fees(user_id), mapping)
        { ok: true, user_id: user_id }.merge(mapping.transform_keys(&:to_sym))
      end

      def set_market_fees(symbol:, maker_fee_bps:, taker_fee_bps:)
        [maker_fee_bps, taker_fee_bps].each do |bps|
          raise ConfigurationError, 'fee bps must be between 0 and 10000' unless (0..10_000).cover?(Integer(bps))
        end
        version = matching.incr(Keys.config_version(symbol))
        matching.hset(Keys.market(symbol),
                      'maker_fee_bps' => Integer(maker_fee_bps),
                      'taker_fee_bps' => Integer(taker_fee_bps),
                      'config_version' => version)
        account.hset(Keys.market_config(symbol), 'config_version', version)
        { ok: true, symbol: symbol, maker_fee_bps: Integer(maker_fee_bps),
          taker_fee_bps: Integer(taker_fee_bps), config_version: version }
      end

      def set_market_status(symbol:, status:)
        status = status.to_s.upcase
        raise ConfigurationError, "invalid market status: #{status}" unless MARKET_STATUSES.include?(status)

        matching.hset(Keys.market(symbol), 'status', status)
        { ok: true, symbol: symbol, status: status }
      end

      def market_config(symbol)
        raw = matching.hgetall(Keys.market(symbol))
        return nil if raw.empty?

        parsable = %w[price_scale quantity_scale maker_fee_bps taker_fee_bps min_qty min_notional config_version]
        raw.transform_keys(&:to_sym).tap do |config|
          parsable.each do |field|
            config[field.to_sym] = Integer(config[field.to_sym]) if config.key?(field.to_sym)
          end
        end
      end

      def asset_config(asset)
        raw = matching.hgetall(Keys.asset(asset))
        return nil if raw.empty?

        raw.transform_keys(&:to_sym).tap do |config|
          config[:balance_scale] = Integer(config[:balance_scale]) if config[:balance_scale]
        end
      end

      # Advance the symbol epoch on both sides. Used by recovery/arbitration, never
      # by the normal order path.
      def bump_epoch(symbol, epoch: nil)
        current = matching.get(Keys.epoch(symbol)) || '1'
        next_epoch = epoch ? Integer(epoch) : Integer(current) + 1
        raise ConfigurationError, 'epoch must advance' unless next_epoch > Integer(current)

        matching.set(Keys.epoch(symbol), next_epoch)
        account.set(Keys.account_epoch(symbol), next_epoch)
        { ok: true, symbol: symbol, epoch: next_epoch }
      end

      def epoch(symbol)
        Integer(matching.get(Keys.epoch(symbol)) || '0')
      end

      def account_epoch(symbol)
        Integer(account.get(Keys.account_epoch(symbol)) || '0')
      end

      def scale_price(symbol, price)
        scale_price_arg(symbol, price)
      end

      def scale_quantity(symbol, quantity)
        scale_quantity_arg(symbol, quantity)
      end

      def scale_asset_amount(asset, amount)
        config = asset_config(asset)
        raise ConfigurationError, "unknown asset: #{asset}" unless config

        scale(amount, config[:balance_scale])
      end

      def unscale_asset_amount(asset, amount)
        config = asset_config(asset)
        return amount unless config

        Decimal.unscale(amount, config[:balance_scale])
      end

      private

      def divisible?(balance_scale, market_scale)
        market_scale.positive? && balance_scale.positive? && (balance_scale % market_scale).zero?
      end

      def scale(value, scale_factor)
        return value.to_i if value.is_a?(Integer)
        return value.to_i if value.is_a?(String) && value.match?(/\A-?\d+\z/)

        Decimal.scale(value, scale_factor)
      end

      def scale_price_arg(symbol, value)
        config = market_config(symbol)
        raise ConfigurationError, "unknown market: #{symbol}" unless config

        scale(value, config[:price_scale])
      end

      def scale_quantity_arg(symbol, value)
        config = market_config(symbol)
        raise ConfigurationError, "unknown market: #{symbol}" unless config

        scale(value, config[:quantity_scale])
      end
    end
  end
end
