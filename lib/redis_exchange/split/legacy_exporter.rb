# frozen_string_literal: true

require 'digest'

module RedisExchange
  module Split
    # Exports the complete live state of a legacy single-Redis redis-exchange
    # deployment into a versioned snapshot that LegacyMigration can plan, apply,
    # and verify.
    #
    # The exporter only reads legacy Redis. It never writes, expires, or renames
    # legacy keys; the old instance remains the rollback source until new split
    # orders are accepted.
    #
    # Quiescence: the state fingerprint is computed before and after the export.
    # If any relevant key changed, export raises ExportError. Stop all legacy
    # writers (orders, balance mutations, maintenance actions) first.
    class LegacyExporter
      class ExportError < ConfigurationError; end

      STATE_PATTERNS = %w[
        market:*
        asset:*
        user_fees:*
        balance:*
        seq:*
        book:*
        queue:*
        volume:*
        order:*
        order_tombstone:*
        user_orders:*
        ledger_seq:*
        fees:*
        system:maintenance_mode
        trades:*
        orders:*
        depth:*
        account_ledger
      ].freeze

      attr_reader :redis, :clock, :include_ledger

      def initialize(redis:, clock: Clock.new, include_ledger: false)
        @redis = redis
        @clock = clock
        @include_ledger = include_ledger
      end

      def export
        before = fingerprint
        snapshot = build_snapshot
        after = fingerprint
        raise ExportError, 'legacy Redis changed during export; stop all writers and retry' unless before == after

        snapshot['fingerprint'] = before
        snapshot
      end

      # Stable digest of the legacy live state. Tombstone keys are excluded:
      # their TTL expiry is not a state change. Streams contribute their length
      # and last entry id, which is enough to detect new writes cheaply.
      def fingerprint
        digest = ::Digest::SHA256.new
        state_keys.each do |key|
          type = redis.type(key)
          digest << key << "\0" << type << "\0" << fingerprint_value(key, type) << "\n"
        end
        digest.hexdigest
      end

      private

      def build_snapshot
        snapshot = {
          'schema_version' => 2,
          'source' => 'redis-exchange',
          'captured_at' => clock.now_ms,
          'assets' => read_assets,
          'markets' => read_markets,
          'user_fees' => read_user_fees,
          'balances' => read_balances,
          'orders' => read_orders,
          'order_tombstones' => read_order_tombstones,
          'ledger_seq' => read_ledger_seq,
          'fees' => read_fees
        }
        maintenance = redis.get('system:maintenance_mode')
        snapshot['maintenance_mode'] = maintenance unless maintenance.nil?
        snapshot['ledger'] = read_ledger if include_ledger
        snapshot
      end

      def read_assets
        scan_keys('asset:*').sort.each_with_object({}) do |key, acc|
          fields = redis.hgetall(key)
          next if fields.empty?

          acc[key.delete_prefix('asset:')] = fields
        end
      end

      def read_markets
        scan_keys('market:*').sort.each_with_object({}) do |key, acc|
          symbol = key.delete_prefix('market:')
          fields = redis.hgetall(key)
          next if fields.empty?

          market = fields.dup
          ticker = redis.hgetall(Keys.ticker(symbol))
          market['ticker'] = ticker unless ticker.empty?
          market['sequence'] = (redis.get(Keys.sequence(symbol)) || '0').to_s
          market['book'] = read_book(symbol)
          market['volume'] = read_volume(symbol)
          acc[symbol] = market
        end
      end

      def read_book(symbol)
        %w[BUY SELL].each_with_object({}) do |side, acc|
          levels = redis.zrange(Keys.book(symbol, side), 0, -1, withscores: true)
          acc[side] = levels.map do |member, _score|
            {
              'price' => member.to_s,
              'order_ids' => redis.lrange(Keys.queue(symbol, side, member), 0, -1)
            }
          end
        end
      end

      def read_volume(symbol)
        %w[BUY SELL].to_h do |side|
          [side, redis.hgetall(Keys.volume(symbol, side))]
        end
      end

      def read_user_fees
        scan_keys('user_fees:*').sort.each_with_object({}) do |key, acc|
          fields = redis.hgetall(key)
          next if fields.empty?

          acc[key.delete_prefix('user_fees:')] = fields
        end
      end

      def read_balances
        scan_keys('balance:*').sort.each_with_object({}) do |key, acc|
          user_id = key.delete_prefix('balance:')
          fields = redis.hgetall(key)
          next if fields.empty?

          assets = {}
          fields.each do |field, value|
            asset, bucket = field.split(':', 2)
            unless asset && %w[available reserved].include?(bucket)
              raise ExportError, "unexpected legacy balance field #{field.inspect} on #{key}"
            end

            assets[asset] ||= { 'available' => '0', 'reserved' => '0' }
            assets[asset][bucket] = value
          end
          acc[user_id] = assets
        end
      end

      def read_orders
        orders = []
        scan_keys('order:*').sort.each do |key|
          fields = redis.hgetall(key)
          next if fields.empty?

          status = fields['status'].to_s
          next unless %w[OPEN PARTIALLY_FILLED].include?(status) && fields['remaining'].to_i.positive?

          fields['order_id'] ||= key.delete_prefix('order:')
          orders << fields
        end
        orders
      end

      def read_order_tombstones
        scan_keys('order_tombstone:*').sort.to_h do |key|
          [key.delete_prefix('order_tombstone:'), redis.get(key).to_s]
        end
      end

      def read_ledger_seq
        scan_keys('ledger_seq:*').sort.each_with_object({}) do |key, acc|
          rest = key.delete_prefix('ledger_seq:')
          user_id, separator, asset = rest.rpartition(':')
          raise ExportError, "cannot parse legacy ledger sequence key #{key.inspect}" if separator.empty? || user_id.empty? || asset.empty?

          (acc[user_id] ||= {})[asset] = redis.get(key).to_s
        end
      end

      def read_fees
        scan_keys('fees:*').sort.each_with_object({}) do |key, acc|
          fields = redis.hgetall(key)
          acc[key.delete_prefix('fees:')] = fields unless fields.empty?
        end
      end

      def read_ledger
        redis.xrange(Keys.account_ledger, '-', '+').map { |_id, fields| fields }
      end

      def state_keys
        STATE_PATTERNS.flat_map { |pattern| scan_keys(pattern) }.uniq.sort
      end

      def scan_keys(pattern)
        cursor = '0'
        keys = []
        loop do
          cursor, batch = redis.scan(cursor, match: pattern, count: 1_000)
          keys.concat(batch)
          break if cursor.to_s == '0'
        end
        keys
      end

      def fingerprint_value(key, type)
        case type
        when 'string'
          redis.get(key).to_s
        when 'hash'
          redis.hgetall(key).sort.map { |field, value| "#{field}=#{value}" }.join("\x1f")
        when 'list'
          redis.lrange(key, 0, -1).join("\x1f")
        when 'set'
          redis.smembers(key).sort.join("\x1f")
        when 'zset'
          redis.zrange(key, 0, -1, withscores: true).map { |member, score| "#{member}=#{score}" }.join("\x1f")
        when 'stream'
          last = redis.xrevrange(key, '+', '-', count: 1).first
          "#{redis.xlen(key)}:#{last ? last[0] : '-'}"
        else
          ''
        end
      rescue ::Redis::CommandError => e
        raise ExportError, "failed to read legacy key #{key}: #{e.message}"
      end
    end
  end
end
