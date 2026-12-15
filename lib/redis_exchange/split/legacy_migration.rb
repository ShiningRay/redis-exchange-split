# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Offline migration from a legacy single-Redis redis-exchange deployment into
    # split mode.
    #
    # Supported snapshot shapes:
    #   * schema version 2: multi-symbol export produced by LegacyExporter;
    #   * legacy single-symbol shape (symbol/base_asset/quote_asset/market/orders).
    #
    # The migration is deliberately not dual-writing: balances are copied once,
    # account holds are reconstructed from each active order's exact
    # reserved_base/reserved_quote values, FIFO queues are written in exported
    # order, and every aggregate is verified before new orders are accepted.
    class LegacyMigration
      class MigrationError < ConfigurationError; end

      ACTIVE_STATUSES = %w[OPEN PARTIALLY_FILLED].freeze
      MARKET_STATUSES = %w[OPEN HALTED CLOSED MAINTENANCE].freeze
      SIDES = %w[BUY SELL].freeze
      RESERVED_FIELDS = { 'BUY' => 'reserved_quote', 'SELL' => 'reserved_base' }.freeze

      TARGET_PATTERNS = %w[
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
        ticker:*
        trades:*
        orders:*
        depth:*
        ledger_seq:*
        fees:*
        split:*
        account_ledger
        system:maintenance_mode
      ].freeze

      attr_reader :matching, :account, :clock

      def initialize(matching:, account:, clock: Clock.new)
        @matching = matching
        @account = account
        @clock = clock
      end

      def plan(raw_snapshot, check_target: false)
        snapshot = normalize_snapshot(raw_snapshot)
        errors = []
        warnings = []

        assets = validate_assets(snapshot['assets'], errors)
        markets = validate_markets(snapshot, assets, errors)
        orders = validate_orders(snapshot['orders'], markets, errors)
        orders_by_id = orders.to_h { |order| [order['order_id'], order] }
        validate_books!(snapshot, markets, orders_by_id, errors, warnings)
        holds = build_holds(orders, markets, errors)
        tombstones = validate_tombstones(snapshot['order_tombstones'], orders_by_id, errors)
        balances = validate_balances(snapshot['balances'], assets, errors)
        validate_hold_balances!(holds, balances, errors)
        user_fees = validate_user_fees(snapshot['user_fees'], errors)
        fees = validate_fees(snapshot['fees'], errors)
        ledger_seq = validate_ledger_seq(snapshot['ledger_seq'], errors)
        validate_ledger!(snapshot['ledger'], balances, errors, warnings)
        errors.concat(target_presence_errors) if check_target

        symbols = markets.keys
        {
          ok: errors.empty?,
          errors: errors,
          warnings: warnings,
          schema_version: snapshot['schema_version'].to_i,
          assets: assets,
          markets: markets,
          orders: orders,
          holds: holds,
          tombstones: tombstones,
          balances: balances,
          user_fees: user_fees,
          fees: fees,
          ledger: snapshot['ledger'],
          ledger_seq: ledger_seq,
          maintenance_mode: snapshot['maintenance_mode'],
          symbols: symbols,
          symbol: symbols.length == 1 ? symbols.first : nil,
          base_asset: symbols.length == 1 ? markets[symbols.first]['base_asset'] : nil,
          quote_asset: symbols.length == 1 ? markets[symbols.first]['quote_asset'] : nil,
          epoch: symbols.length == 1 ? markets[symbols.first]['epoch'] : nil,
          config_version: symbols.length == 1 ? markets[symbols.first]['config_version'] : nil
        }
      end

      def apply!(raw_snapshot, force: false)
        migration = plan(raw_snapshot, check_target: !force)
        raise MigrationError, migration[:errors].join('; ') unless migration[:ok]

        reset_target! if force
        timestamp = clock.now_ms

        migration[:assets].each do |asset, config|
          matching.hset(Keys.asset(asset), stringify(config).except('asset'))
        end

        migration[:markets].each do |symbol, market|
          write_market(symbol, market, migration)
        end

        migration[:user_fees].each do |user_id, fees|
          matching.hset(Keys.user_fees(user_id), stringify(fees))
        end

        matching.set('system:maintenance_mode', migration[:maintenance_mode].to_s) unless migration[:maintenance_mode].nil?

        if migration[:ledger].is_a?(Array)
          migration[:ledger].each do |entry|
            account.xadd(Keys.account_ledger, stringify(deep_stringify(entry)))
          end
        end

        migration[:balances].each do |user_id, asset_balances|
          asset_balances.each do |asset, buckets|
            write_balance(user_id, asset, buckets, migration[:ledger_seq], timestamp)
          end
        end

        migration[:fees].each do |asset, fields|
          account.hset(Keys.fees(asset), stringify(fields))
        end

        orders_by_id = migration[:orders].to_h { |order| [order['order_id'], order] }
        migration[:holds].each do |hold|
          market = migration[:markets][hold[:symbol]]
          write_hold(hold, market, timestamp)
          write_order_and_intent(hold, market, timestamp)
        end

        migration[:markets].each do |symbol, market|
          write_book(symbol, market, orders_by_id)
        end

        migration[:tombstones].each do |order_id, status|
          write_tombstone(order_id, status, timestamp)
        end

        symbols = migration[:symbols]
        {
          ok: true,
          orders: migration[:holds].length,
          markets: symbols.length,
          symbols: symbols,
          symbol: symbols.length == 1 ? symbols.first : nil,
          epochs: migration[:markets].transform_values { |market| market['epoch'] },
          epoch: symbols.length == 1 ? migration[:markets][symbols.first]['epoch'] : nil,
          warnings: migration[:warnings]
        }
      end

      def verify!(raw_snapshot)
        migration = plan(raw_snapshot)
        return { ok: false, errors: migration[:errors] } unless migration[:ok]

        errors = []
        verify_configs(migration, errors)
        verify_books(migration, errors)
        verify_account_state(migration, errors)
        verify_holds_and_orders(migration, errors)
        { ok: errors.empty?, errors: errors, symbols: migration[:symbols],
          symbol: migration[:symbol] }
      end

      private

      # ------------------------------------------------------------------ input

      def normalize_snapshot(raw)
        snapshot = deep_stringify(raw || {})
        raise MigrationError, 'snapshot must be a JSON object' unless snapshot.is_a?(Hash)

        if snapshot['markets'].is_a?(Hash)
          snapshot['schema_version'] = (snapshot['schema_version'] || 2).to_i
          snapshot['orders'] = Array(snapshot['orders'])
          snapshot
        else
          normalize_v1(snapshot)
        end
      end

      def normalize_v1(snapshot)
        market = snapshot['market'].is_a?(Hash) ? snapshot['market'].dup : {}
        symbol = (snapshot['symbol'] || market['symbol']).to_s
        market['symbol'] = symbol
        market['base_asset'] = snapshot['base_asset'] || market['base_asset']
        market['quote_asset'] = snapshot['quote_asset'] || market['quote_asset']
        market['sequence'] = snapshot['sequence'] if market['sequence'].nil? && snapshot.key?('sequence')
        market['epoch'] = snapshot['epoch'] if market['epoch'].nil? && snapshot.key?('epoch')
        market['config_version'] = snapshot['config_version'] if market['config_version'].nil? &&
                                                                 snapshot.key?('config_version')
        markets = symbol.empty? ? {} : { symbol => market }
        orders = Array(snapshot['orders']).map do |order|
          order.is_a?(Hash) ? order.merge('symbol' => order['symbol'] || symbol) : order
        end
        snapshot.merge('schema_version' => 1, 'markets' => markets, 'orders' => orders)
      end

      def deep_stringify(value)
        case value
        when Hash
          value.each_with_object({}) { |(key, child), acc| acc[key.to_s] = deep_stringify(child) }
        when Array
          value.map { |child| deep_stringify(child) }
        when Symbol
          value.to_s
        else
          value
        end
      end

      # ---------------------------------------------------------------- validate

      def validate_assets(raw_assets, errors)
        (raw_assets || {}).each_with_object({}) do |(asset, raw_config), acc|
          config = deep_stringify(raw_config || {})
          scale = integer_or_error(config['balance_scale'], "asset #{asset} balance_scale", errors)
          errors << "asset #{asset} balance_scale must be positive" unless scale.to_i.positive?
          status = (config['status'] || 'ACTIVE').to_s
          errors << "asset #{asset} has invalid status" unless %w[ACTIVE HALTED].include?(status)
          acc[asset] = config.merge('balance_scale' => scale.to_i, 'status' => status)
        end
      end

      def validate_markets(snapshot, assets, errors)
        raw_markets = snapshot['markets'] || {}
        raw_markets.each_with_object({}) do |(key, raw_market), acc|
          market = deep_stringify(raw_market || {})
          symbol = (market['symbol'] || key).to_s
          errors << 'missing symbol' if symbol.empty?
          base_asset = market['base_asset']
          quote_asset = market['quote_asset']
          errors << "market #{symbol} missing base_asset" if base_asset.to_s.empty?
          errors << "market #{symbol} missing quote_asset" if quote_asset.to_s.empty?
          [base_asset, quote_asset].each do |asset|
            next if asset.to_s.empty?

            errors << "missing asset config for #{asset}" unless assets.key?(asset)
          end

          price_scale = positive_integer(market['price_scale'], "market #{symbol} price_scale", errors)
          quantity_scale = positive_integer(market['quantity_scale'], "market #{symbol} quantity_scale", errors)
          validate_scale_relation(symbol, market, assets, price_scale, quantity_scale, errors)

          maker_fee_bps = integer_or_error(market['maker_fee_bps'], "market #{symbol} maker_fee_bps", errors)
          taker_fee_bps = integer_or_error(market['taker_fee_bps'], "market #{symbol} taker_fee_bps", errors)
          [maker_fee_bps, taker_fee_bps].each do |bps|
            errors << "market #{symbol} fee bps must be between 0 and 10000" unless (0..10_000).cover?(bps)
          end

          status = (market['status'] || 'OPEN').to_s
          errors << "market #{symbol} has invalid status" unless MARKET_STATUSES.include?(status)

          config = {
            'symbol' => symbol,
            'base_asset' => base_asset,
            'quote_asset' => quote_asset,
            'price_scale' => price_scale,
            'quantity_scale' => quantity_scale,
            'maker_fee_bps' => maker_fee_bps,
            'taker_fee_bps' => taker_fee_bps,
            'min_qty' => integer_or_error(market['min_qty'], "market #{symbol} min_qty", errors),
            'min_notional' => integer_or_error(market['min_notional'], "market #{symbol} min_notional", errors),
            'status' => status,
            'sequence' => integer_or_error(market['sequence'] || snapshot['sequence'],
                                           "market #{symbol} sequence", errors),
            'epoch' => integer_or_error(market['epoch'] || snapshot['epoch'],
                                        "market #{symbol} epoch", errors, default: 1),
            'config_version' => integer_or_error(market['config_version'] || snapshot['config_version'],
                                                 "market #{symbol} config_version", errors, default: 1),
            'ticker' => market['ticker'].is_a?(Hash) ? deep_stringify(market['ticker']) : nil
          }
          %w[trades_maxlen orders_maxlen order_tombstone_ttl_sec].each do |field|
            next unless market.key?(field) && !market[field].nil?

            config[field] = integer_or_error(market[field], "market #{symbol} #{field}", errors)
          end
          acc[symbol] = config
        end
      end

      def validate_scale_relation(symbol, market, assets, price_scale, quantity_scale, errors)
        base = market['base_asset']
        quote = market['quote_asset']
        if assets[base] && quantity_scale.positive? &&
           (assets[base]['balance_scale'] % quantity_scale) != 0
          errors << "market #{symbol} base asset balance_scale is not a multiple of quantity_scale"
        end
        return unless assets[quote] && price_scale.positive? &&
                      (assets[quote]['balance_scale'] % price_scale) != 0

        errors << "market #{symbol} quote asset balance_scale is not a multiple of price_scale"
      end

      def validate_orders(raw_orders, markets, errors)
        seen = {}
        Array(raw_orders).each_with_object([]) do |raw_order, acc|
          order = deep_stringify(raw_order || {})
          order_id = order['order_id'].to_s
          errors << 'order has missing order_id' if order_id.empty?
          errors << "duplicate order_id #{order_id}" if seen[order_id]
          seen[order_id] = true

          status = order['status'].to_s
          next unless ACTIVE_STATUSES.include?(status)

          errors << "order #{order_id} has no user_id" if order['user_id'].to_s.empty?
          symbol = order['symbol'].to_s
          market = markets[symbol]
          errors << "order #{order_id} references unknown market #{symbol}" unless market
          side = order['side'].to_s.upcase
          errors << "order #{order_id} has invalid side" unless SIDES.include?(side)
          type = (order['type'] || 'LIMIT').to_s.upcase
          errors << "order #{order_id} is not a resting LIMIT order" unless type == 'LIMIT'
          price = positive_integer(order['price'], "order #{order_id} price", errors)
          quantity = positive_integer(order['quantity'], "order #{order_id} quantity", errors)
          remaining = positive_integer(order['remaining'], "order #{order_id} remaining", errors)
          errors << "order #{order_id} remaining exceeds quantity" if remaining > quantity
          reserved_base = integer_or_error(order['reserved_base'], "order #{order_id} reserved_base", errors)
          reserved_quote = integer_or_error(order['reserved_quote'], "order #{order_id} reserved_quote", errors)
          reserved_field = RESERVED_FIELDS[side] || 'reserved_base'
          if SIDES.include?(side)
            amount = side == 'BUY' ? reserved_quote : reserved_base
            other = side == 'BUY' ? reserved_base : reserved_quote
            errors << "order #{order_id} has no #{reserved_field} to migrate" unless amount.positive?
            errors << "order #{order_id} has unexpected reservation on the other asset" if other.positive?
          end

          normalized = order.merge(
            'order_id' => order_id,
            'symbol' => symbol,
            'user_id' => order['user_id'].to_s,
            'side' => side,
            'type' => type,
            'status' => status,
            'price' => price,
            'quantity' => quantity,
            'remaining' => remaining,
            'reserved_base' => reserved_base,
            'reserved_quote' => reserved_quote,
            'executed_quote' => integer_or_error(order['executed_quote'],
                                                 "order #{order_id} executed_quote", errors),
            'trade_count' => integer_or_error(order['trade_count'],
                                              "order #{order_id} trade_count", errors),
            'sequence' => integer_or_error(order['sequence'], "order #{order_id} sequence", errors)
          )
          normalized['request_hash'] ||= legacy_request_hash(normalized)
          acc << normalized
        end
      end

      def validate_books!(snapshot, markets, orders_by_id, errors, warnings)
        raw_markets = snapshot['markets'] || {}
        schema_version = snapshot['schema_version'].to_i
        markets.each do |symbol, market|
          raw_market = deep_stringify(raw_markets[symbol] || {})
          raw_book = raw_market['book']
          raw_volume = raw_market['volume']

          if raw_book.is_a?(Hash)
            levels = normalize_declared_book(symbol, raw_book, errors)
          else
            errors << "market #{symbol} missing book" if schema_version >= 2
            warnings << "market #{symbol} has no book; queues reconstructed from order input order" if schema_version < 2
            levels = synthesize_book(symbol, orders_by_id, warnings)
          end
          levels.each_value do |side_levels|
            side_levels.each do |level|
              level['volume'] = level['order_ids'].sum { |order_id| orders_by_id.dig(order_id, 'remaining').to_i }
            end
          end
          validate_book_volume!(symbol, raw_volume, levels, schema_version, errors)
          market['book'] = levels
          market['volume'] = levels.each_with_object({}) do |(side, side_levels), acc|
            acc[side] = side_levels.to_h do |level|
              [level['price_member'], level['volume'].to_s]
            end
          end
        end

        seen = {}
        markets.each do |symbol, market|
          SIDES.each do |side|
            market['book'][side].each do |level|
              level['order_ids'].each do |order_id|
                order = orders_by_id[order_id]
                if order.nil?
                  errors << "book for #{symbol} #{side} #{level['price']} references unknown order #{order_id}"
                  next
                end
                unless order['symbol'] == symbol && order['side'] == side && order['price'] == level['price']
                  errors << "book entry for #{symbol} #{side} #{level['price']} does not match order #{order_id}"
                end
                errors << "order #{order_id} appears more than once in the book" if seen[order_id]
                seen[order_id] = true
              end
            end
          end
        end
        orders_by_id.each_key do |order_id|
          errors << "order #{order_id} is not present in the book queue" unless seen[order_id]
        end
      end

      def normalize_declared_book(symbol, raw_book, errors)
        SIDES.each_with_object({}) do |side, acc|
          raw_levels = raw_book[side]
          unless raw_levels.is_a?(Array)
            errors << "market #{symbol} missing book levels for #{side}"
            acc[side] = []
            next
          end
          seen_prices = {}
          acc[side] = raw_levels.map do |raw_level|
            level = deep_stringify(raw_level || {})
            price = positive_integer(level['price'], "market #{symbol} #{side} book price", errors)
            errors << "market #{symbol} #{side} has duplicate price level #{price}" if seen_prices[price]
            seen_prices[price] = true
            order_ids = Array(level['order_ids']).map(&:to_s)
            errors << "market #{symbol} #{side} level #{price} has no queued orders" if order_ids.empty?
            { 'price' => price, 'price_member' => price.to_s, 'order_ids' => order_ids, 'volume' => 0 }
          end
        end
      end

      def synthesize_book(symbol, orders_by_id, _warnings)
        SIDES.each_with_object({}) do |side, acc|
          levels = []
          levels_by_price = {}
          orders_by_id.each_value do |order|
            next unless order['symbol'] == symbol && order['side'] == side

            price = order['price']
            level = levels_by_price[price]
            unless level
              level = { 'price' => price, 'price_member' => price.to_s, 'order_ids' => [], 'volume' => 0 }
              levels_by_price[price] = level
              levels << level
            end
            level['order_ids'] << order['order_id']
          end
          acc[side] = levels
        end
      end

      def validate_book_volume!(symbol, raw_volume, levels, schema_version, errors)
        if raw_volume.is_a?(Hash)
          SIDES.each do |side|
            declared = deep_stringify(raw_volume[side] || {})
            expected = levels[side].to_h do |level|
              [level['price_member'], level['volume']]
            end
            (declared.keys | expected.keys).each do |price_member|
              if !declared.key?(price_member)
                errors << "market #{symbol} missing volume for #{side} #{price_member}"
              elsif !expected.key?(price_member)
                errors << "market #{symbol} unexpected volume level #{side} #{price_member}"
              elsif declared[price_member].to_i != expected[price_member].to_i
                errors << "market #{symbol} volume mismatch for #{side} #{price_member}: " \
                          "declared=#{declared[price_member]} expected=#{expected[price_member]}"
              end
            end
          end
        elsif schema_version >= 2
          errors << "market #{symbol} missing volume"
        end
      end

      def validate_tombstones(raw_tombstones, orders_by_id, errors)
        (raw_tombstones || {}).each_with_object({}) do |(order_id, raw_status), acc|
          order_id = order_id.to_s
          status = raw_status.is_a?(Hash) ? raw_status['status'].to_s : raw_status.to_s
          status = 'DONE' if status.empty?
          errors << "order tombstone #{order_id} conflicts with an active order" if orders_by_id.key?(order_id)
          acc[order_id] = status
        end
      end

      def build_holds(orders, markets, _errors)
        orders.filter_map do |order|
          market = markets[order['symbol']]
          next unless market
          next unless SIDES.include?(order['side'])
          next unless order['remaining'].to_i.positive? && order['price'].to_i.positive?

          side = order['side']
          asset = side == 'BUY' ? market['quote_asset'] : market['base_asset']
          amount = side == 'BUY' ? order['reserved_quote'].to_i : order['reserved_base'].to_i
          next unless amount.positive?

          {
            order: order,
            order_id: order['order_id'],
            symbol: order['symbol'],
            user_id: order['user_id'],
            side: side,
            asset: asset,
            amount: amount,
            price: order['price'],
            remaining: order['remaining'],
            status: order['status'],
            request_hash: order['request_hash'],
            epoch: market['epoch']
          }
        end
      end

      def validate_balances(raw_balances, assets, errors)
        (raw_balances || {}).each_with_object({}) do |(user_id, raw_assets), acc|
          acc[user_id] = {}
          (raw_assets || {}).each do |asset, raw_buckets|
            buckets = deep_stringify(raw_buckets || {})
            available = integer_or_error(buckets['available'], "balance #{user_id}/#{asset} available", errors)
            reserved = integer_or_error(buckets['reserved'], "balance #{user_id}/#{asset} reserved", errors)
            errors << "balance #{user_id}/#{asset} available must not be negative" if available.negative?
            errors << "balance #{user_id}/#{asset} reserved must not be negative" if reserved.negative?
            errors << "balance asset #{asset} has no asset config" unless assets.key?(asset)
            acc[user_id][asset] = { 'available' => available, 'reserved' => reserved }
          end
        end
      end

      def validate_hold_balances!(holds, balances, errors)
        aggregate = Hash.new(0)
        holds.each { |hold| aggregate[[hold[:user_id], hold[:asset]]] += hold[:amount] }
        keys = aggregate.keys | balances.flat_map do |user_id, asset_balances|
          asset_balances.keys.map { |asset| [user_id, asset] }
        end
        keys.each do |(user_id, asset)|
          reserved = balances.dig(user_id, asset, 'reserved').to_i
          amount = aggregate[[user_id, asset]] || 0
          next if reserved == amount

          errors << "reserved mismatch for #{user_id}/#{asset}: balance=#{reserved} holds=#{amount}"
        end
      end

      def validate_user_fees(raw_fees, errors)
        (raw_fees || {}).each_with_object({}) do |(user_id, raw_fields), acc|
          fields = deep_stringify(raw_fields || {})
          %w[maker_fee_bps taker_fee_bps].each do |field|
            next unless fields.key?(field)

            bps = integer_or_error(fields[field], "user #{user_id} #{field}", errors)
            errors << "user #{user_id} #{field} must be between 0 and 10000" unless (0..10_000).cover?(bps)
            fields[field] = bps.to_s
          end
          acc[user_id] = stringify(fields)
        end
      end

      def validate_fees(raw_fees, errors)
        (raw_fees || {}).each_with_object({}) do |(asset, raw_fields), acc|
          fields = deep_stringify(raw_fields || {})
          fields = { 'total' => fields } unless fields.is_a?(Hash)
          total = integer_or_error(fields['total'] || 0, "fees #{asset} total", errors)
          errors << "fees #{asset} total must not be negative" if total.negative?
          acc[asset] = stringify(fields.merge('total' => total))
        end
      end

      def validate_ledger_seq(raw_ledger_seq, errors)
        (raw_ledger_seq || {}).each_with_object({}) do |(user_id, raw_assets), acc|
          acc[user_id] = {}
          (raw_assets || {}).each do |asset, value|
            sequence = integer_or_error(value, "ledger_seq #{user_id}/#{asset}", errors)
            errors << "ledger_seq #{user_id}/#{asset} must not be negative" if sequence.negative?
            acc[user_id][asset] = sequence
          end
        end
      end

      def validate_ledger!(ledger, balances, errors, warnings)
        unless ledger.is_a?(Array) && !ledger.empty?
          warnings << 'snapshot has no ledger history; only account balances and holds are migrated'
          return
        end

        errors.concat(verify_ledger_snapshot(ledger, balances))
      end

      # Replays the legacy ledger snapshot only far enough to prove continuity and
      # that its final post-balances match the copied balances.
      def verify_ledger_snapshot(ledger, balances)
        errors = []
        grouped = ledger.group_by { |entry| [entry['user_id'], entry['asset']] }
        grouped.each do |(user_id, asset), entries|
          sequences = entries.map { |entry| entry['sequence'].to_i }.sort
          sequences.each_cons(2) do |previous, current|
            next if current == previous + 1

            errors << "ledger gap for #{user_id}/#{asset}: #{previous} -> #{current}"
          end
          last = entries.max_by { |entry| entry['sequence'].to_i }
          balance = balances.dig(user_id, asset) || {}
          next unless last

          if last['new_available'].to_i != balance['available'].to_i ||
             last['new_reserved'].to_i != balance['reserved'].to_i
            errors << "ledger final balance mismatch for #{user_id}/#{asset}"
          end
        end
        errors
      end

      # ------------------------------------------------------------------- write

      def write_market(symbol, market, migration)
        market_hash = market_target_hash(market)
        matching.hset(Keys.market(symbol), market_hash)
        matching.hset(Keys.ticker(symbol), market['ticker']) if market['ticker'].is_a?(Hash) &&
                                                                !market['ticker'].empty?
        matching.set(Keys.config_version(symbol), market['config_version'])
        matching.set(Keys.epoch(symbol), market['epoch'])
        matching.set(Keys.sequence(symbol), market['sequence'])
        account.hset(Keys.market_config(symbol), account_market_hash(market))
        account.set(Keys.account_epoch(symbol), market['epoch'])
        migration
      end

      def write_balance(user_id, asset, buckets, ledger_seq, timestamp)
        account.hset(Keys.balance(user_id),
                     "#{asset}:available" => buckets['available'],
                     "#{asset}:reserved" => buckets['reserved'])
        sequence = ledger_seq.dig(user_id, asset) || 1
        account.set(Keys.ledger_seq(user_id, asset), sequence)
        account.xadd(Keys.account_ledger, {
                       'user_id' => user_id,
                       'asset' => asset,
                       'action' => 'MIGRATION',
                       'amount' => '0',
                       'new_available' => buckets['available'].to_s,
                       'new_reserved' => buckets['reserved'].to_s,
                       'reason' => 'MIGRATION',
                       'ts' => timestamp.to_s,
                       'sequence' => sequence.to_s,
                       'biz_id' => "MIGRATION:#{user_id}:#{asset}"
                     })
      end

      def write_hold(hold, market, timestamp)
        account.hset(Keys.hold(hold[:order_id]),
                     'order_id' => hold[:order_id],
                     'user_id' => hold[:user_id],
                     'symbol' => hold[:symbol],
                     'side' => hold[:side],
                     'order_type' => hold[:order]['type'],
                     'asset' => hold[:asset],
                     'request_hash' => hold[:request_hash],
                     'original_amount' => hold[:amount],
                     'remaining_amount' => hold[:amount],
                     'state' => 'HELD',
                     'last_hold_seq' => '0',
                     'created_at' => hold[:order]['created_at'] || timestamp,
                     'updated_at' => timestamp,
                     'config_version' => market['config_version'],
                     'migrated' => '1')
      end

      def write_order_and_intent(hold, market, timestamp)
        order = hold[:order]
        reserved_base = hold[:side] == 'SELL' ? hold[:amount] : 0
        reserved_quote = hold[:side] == 'BUY' ? hold[:amount] : 0
        matching.hset(Keys.order(hold[:order_id]),
                      'order_id' => hold[:order_id],
                      'user_id' => hold[:user_id],
                      'symbol' => hold[:symbol],
                      'side' => hold[:side],
                      'type' => order['type'],
                      'price' => hold[:price],
                      'quantity' => order['quantity'],
                      'remaining' => hold[:remaining],
                      'reserved_base' => reserved_base,
                      'reserved_quote' => reserved_quote,
                      'executed_quote' => order['executed_quote'],
                      'trade_count' => order['trade_count'],
                      'status' => hold[:status],
                      'created_at' => order['created_at'] || timestamp,
                      'sequence' => order['sequence'],
                      'request_hash' => hold[:request_hash],
                      'migrated' => '1')
        matching.hset(Keys.intent(hold[:order_id]),
                      'order_id' => hold[:order_id],
                      'user_id' => hold[:user_id],
                      'symbol' => hold[:symbol],
                      'side' => hold[:side],
                      'order_type' => order['type'],
                      'price' => hold[:price],
                      'quantity' => order['quantity'],
                      'request_hash' => hold[:request_hash],
                      'state' => 'MATCHED',
                      'epoch' => market['epoch'],
                      'reserved_asset' => hold[:asset],
                      'reserved_amount' => hold[:amount],
                      'migrated' => '1',
                      'created_at' => timestamp,
                      'updated_at' => timestamp,
                      'match_result' => JSON.generate(
                        ok: true, order_id: hold[:order_id], status: hold[:status],
                        remaining_quantity: hold[:remaining], migrated: true
                      ))
        matching.zadd(Keys.user_orders(hold[:user_id], hold[:symbol]), order['sequence'], hold[:order_id])
      end

      def write_tombstone(order_id, status, timestamp)
        matching.hset(Keys.intent(order_id),
                      'order_id' => order_id,
                      'state' => 'ABORTED',
                      'legacy_terminal' => '1',
                      'request_hash' => "legacy-terminal:#{order_id}",
                      'abort_reason' => "LEGACY_TERMINAL:#{status}",
                      'updated_at' => timestamp)
      end

      def write_book(symbol, market, orders_by_id)
        SIDES.each do |side|
          market['book'][side].each do |level|
            price_member = level['price_member']
            price = level['price']
            score = side == 'BUY' ? -price : price
            matching.zadd(Keys.book(symbol, side), score, price_member)
            matching.rpush(Keys.queue(symbol, side, price_member), level['order_ids'])
            matching.hset(Keys.volume(symbol, side), price_member, level['volume'])
          end
        end
        orders_by_id # keep parameter meaningful for callers
      end

      # ---------------------------------------------------------------- verify

      def verify_configs(migration, errors)
        migration[:assets].each do |asset, config|
          expected = stringify(config).except('asset')
          errors << "asset config drift for #{asset}" unless matching.hgetall(Keys.asset(asset)) == expected
        end
        migration[:markets].each do |symbol, market|
          errors << "market config drift for #{symbol}" unless matching.hgetall(Keys.market(symbol)) == market_target_hash(market)
          unless account.hgetall(Keys.market_config(symbol)) == account_market_hash(market)
            errors << "market account config drift for #{symbol}"
          end
          errors << "epoch drift for #{symbol}" unless matching.get(Keys.epoch(symbol)).to_i == market['epoch'] &&
                                                       account.get(Keys.account_epoch(symbol)).to_i == market['epoch']
          errors << "sequence drift for #{symbol}" unless matching.get(Keys.sequence(symbol)).to_i == market['sequence']
          errors << "config version drift for #{symbol}" unless matching.get(Keys.config_version(symbol)).to_i == market['config_version']
          if market['ticker'].is_a?(Hash) && !market['ticker'].empty? && matching.hgetall(Keys.ticker(symbol)) != market['ticker']
            errors << "ticker drift for #{symbol}"
          end
        end
        migration[:user_fees].each do |user_id, fees|
          errors << "user fee drift for #{user_id}" unless matching.hgetall(Keys.user_fees(user_id)) == fees
        end
        return if migration[:maintenance_mode].nil?

        errors << 'maintenance mode drift' unless matching.get('system:maintenance_mode').to_s == migration[:maintenance_mode].to_s
      end

      def verify_books(migration, errors)
        migration[:markets].each do |symbol, market|
          SIDES.each do |side|
            levels = market['book'][side]
            expected_members = levels.map { |level| level['price_member'] }
            target_members = matching.zrange(Keys.book(symbol, side), 0, -1)
            errors << "book levels drift for #{symbol} #{side}" unless target_members.sort == expected_members.sort
            levels.each do |level|
              price_member = level['price_member']
              price = level['price']
              expected_score = side == 'BUY' ? -price : price
              unless (matching.zscore(Keys.book(symbol, side), price_member) || 0).to_i == expected_score
                errors << "book score drift for #{symbol} #{side} #{price_member}"
              end
              queue_ids = matching.lrange(Keys.queue(symbol, side, price_member), 0, -1)
              errors << "queue order drift for #{symbol} #{side} #{price_member}" unless queue_ids == level['order_ids']
              volume = matching.hget(Keys.volume(symbol, side), price_member).to_i
              errors << "volume drift for #{symbol} #{side} #{price_member}" unless volume == level['volume']
            end
            expected_volumes = levels.to_h do |level|
              [level['price_member'], level['volume'].to_s]
            end
            errors << "volume hash drift for #{symbol} #{side}" unless matching.hgetall(Keys.volume(symbol, side)) == expected_volumes
          end
        end
      end

      def verify_account_state(migration, errors)
        migration[:balances].each do |user_id, asset_balances|
          asset_balances.each do |asset, buckets|
            target = account.hmget(Keys.balance(user_id), "#{asset}:available", "#{asset}:reserved")
            errors << "balance drift for #{user_id}/#{asset}" unless target.map(&:to_i) == [buckets['available'], buckets['reserved']]
          end
        end
        migration[:fees].each do |asset, fields|
          errors << "fees drift for #{asset}" unless account.hgetall(Keys.fees(asset)) == fields
        end
        migration[:ledger_seq].each do |user_id, asset_sequences|
          asset_sequences.each do |asset, sequence|
            errors << "ledger sequence drift for #{user_id}/#{asset}" unless account.get(Keys.ledger_seq(user_id, asset)).to_i == sequence
          end
        end
      end

      def verify_holds_and_orders(migration, errors)
        migration[:tombstones].each_key do |order_id|
          target = matching.hgetall(Keys.intent(order_id))
          unless target['state'] == 'ABORTED' && target['legacy_terminal'] == '1'
            errors << "legacy terminal tombstone missing for #{order_id}"
          end
        end
        migration[:holds].each do |hold|
          order_id = hold[:order_id]
          target_hold = account.hgetall(Keys.hold(order_id))
          if target_hold.empty?
            errors << "hold #{order_id} missing"
          else
            errors << "hold #{order_id} amount mismatch" unless target_hold['remaining_amount'].to_i == hold[:amount]
            errors << "hold #{order_id} state drift" unless target_hold['state'] == 'HELD'
          end
          target_order = matching.hgetall(Keys.order(order_id)).except('created_at')
          expected_order = expected_order_hash(hold)
          errors << "order #{order_id} drift" unless target_order == expected_order
          target_intent = matching.hgetall(Keys.intent(order_id))
          if target_intent['state'] != 'MATCHED' || target_intent['request_hash'] != hold[:request_hash]
            errors << "intent #{order_id} drift"
          end
        end
      end

      def expected_order_hash(hold)
        order = hold[:order]
        {
          'order_id' => hold[:order_id],
          'user_id' => hold[:user_id],
          'symbol' => hold[:symbol],
          'side' => hold[:side],
          'type' => order['type'],
          'price' => hold[:price].to_s,
          'quantity' => order['quantity'].to_s,
          'remaining' => hold[:remaining].to_s,
          'reserved_base' => (hold[:side] == 'SELL' ? hold[:amount] : 0).to_s,
          'reserved_quote' => (hold[:side] == 'BUY' ? hold[:amount] : 0).to_s,
          'executed_quote' => order['executed_quote'].to_s,
          'trade_count' => order['trade_count'].to_s,
          'status' => hold[:status],
          'sequence' => order['sequence'].to_s,
          'request_hash' => hold[:request_hash],
          'migrated' => '1'
        }
      end

      # ---------------------------------------------------------- target safety

      def target_presence_errors
        errors = []
        matching_keys = matching.keys('*')
        account_keys = account.keys('*')
        errors << "target matching Redis is not empty (found #{matching_keys.length} keys); use fresh databases" unless matching_keys.empty?
        errors << "target account Redis is not empty (found #{account_keys.length} keys); use fresh databases" unless account_keys.empty?
        errors
      end

      def reset_target!
        [matching, account].each do |redis|
          TARGET_PATTERNS.each do |pattern|
            keys = scan_keys(redis, pattern)
            redis.del(*keys) unless keys.empty?
          end
        end
      end

      def scan_keys(redis, pattern)
        cursor = '0'
        keys = []
        loop do
          cursor, batch = redis.scan(cursor, match: pattern, count: 1_000)
          keys.concat(batch)
          break if cursor.to_s == '0'
        end
        keys
      end

      # --------------------------------------------------------------- helpers

      def market_target_hash(market)
        result = {
          'symbol' => market['symbol'],
          'base_asset' => market['base_asset'],
          'quote_asset' => market['quote_asset'],
          'price_scale' => market['price_scale'],
          'quantity_scale' => market['quantity_scale'],
          'maker_fee_bps' => market['maker_fee_bps'],
          'taker_fee_bps' => market['taker_fee_bps'],
          'min_qty' => market['min_qty'],
          'min_notional' => market['min_notional'],
          'status' => market['status'],
          'config_version' => market['config_version']
        }
        %w[trades_maxlen orders_maxlen order_tombstone_ttl_sec].each do |field|
          result[field] = market[field] if market.key?(field)
        end
        stringify(result)
      end

      def account_market_hash(market)
        stringify(
          'symbol' => market['symbol'],
          'base_asset' => market['base_asset'],
          'quote_asset' => market['quote_asset'],
          'price_scale' => market['price_scale'],
          'quantity_scale' => market['quantity_scale'],
          'config_version' => market['config_version']
        )
      end

      def stringify(hash)
        hash.each_with_object({}) { |(key, value), acc| acc[key.to_s] = value.to_s }
      end

      def integer_or_error(value, label, errors, default: 0)
        return default if value.nil? || value == ''

        Integer(value.to_s, 10)
      rescue ArgumentError
        errors << "#{label} must be an integer"
        default
      end

      def positive_integer(value, label, errors)
        parsed = integer_or_error(value, label, errors, default: 0)
        errors << "#{label} must be positive" unless parsed.positive?
        parsed
      end

      def legacy_request_hash(order)
        Contracts.request_hash(
          symbol: order['symbol'] || 'legacy',
          side: order['side'],
          order_type: order['type'] || 'LIMIT',
          order_id: order['order_id'],
          user_id: order['user_id'],
          price_limit: order['price'].to_i,
          price_cap: 0,
          quantity: order['quantity'].to_i
        )
      end
    end
  end
end
