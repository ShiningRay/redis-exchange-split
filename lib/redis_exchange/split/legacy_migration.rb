# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Offline migration from a legacy single-Redis snapshot into split mode.
    #
    # The migration is deliberately not dual-writing: balances are copied once,
    # account holds are reconstructed from each active order's exact
    # reserved_base/reserved_quote values, and the aggregate is verified against
    # the copied reserved balances before new orders are accepted.
    class LegacyMigration
      class MigrationError < ConfigurationError; end

      ACTIVE_STATUSES = %w[OPEN PARTIALLY_FILLED].freeze

      attr_reader :matching, :account, :clock

      def initialize(matching:, account:, clock: Clock.new)
        @matching = matching
        @account = account
        @clock = clock
      end

      def plan(snapshot)
        errors = []
        warnings = []
        market = snapshot['market'] || {}
        symbol = snapshot['symbol'] || market['symbol']
        base_asset = snapshot['base_asset'] || market['base_asset']
        quote_asset = snapshot['quote_asset'] || market['quote_asset']
        errors << 'missing symbol' if symbol.to_s.empty?

        %w[price_scale quantity_scale].each do |field|
          errors << "market #{field} must be positive" unless market[field].to_i.positive?
        end
        assets = snapshot['assets'] || {}
        [base_asset, quote_asset].each do |asset|
          errors << "missing asset config for #{asset}" unless assets[asset]
        end
        if assets[base_asset] && market['quantity_scale'] && !divisible?(assets[base_asset]['balance_scale'].to_i,
                                                                         market['quantity_scale'].to_i)
          errors << 'base asset balance_scale is not a multiple of quantity_scale'
        end
        if assets[quote_asset] && market['price_scale'] && !divisible?(assets[quote_asset]['balance_scale'].to_i,
                                                                       market['price_scale'].to_i)
          errors << 'quote asset balance_scale is not a multiple of price_scale'
        end

        holds = []
        (snapshot['orders'] || []).each do |order|
          status = order['status'].to_s
          next unless ACTIVE_STATUSES.include?(status)

          side = order['side'].to_s.upcase
          errors << "order #{order['order_id']} has invalid side" unless %w[BUY SELL].include?(side)
          reserved_field = side == 'BUY' ? 'reserved_quote' : 'reserved_base'
          asset = side == 'BUY' ? quote_asset : base_asset
          amount = order[reserved_field].to_i
          if amount <= 0
            errors << "order #{order['order_id']} has no #{reserved_field} to migrate"
            next
          end
          if order['remaining'].to_i <= 0
            errors << "order #{order['order_id']} is active but has no remaining quantity"
            next
          end

          holds << {
            order: order,
            order_id: order['order_id'].to_s,
            user_id: order['user_id'].to_s,
            side: side,
            asset: asset,
            amount: amount,
            price: order['price'].to_i,
            remaining: order['remaining'].to_i,
            status: status,
            request_hash: order['request_hash'] || legacy_request_hash(order)
          }
        end

        aggregate = Hash.new(0)
        holds.each { |hold| aggregate[[hold[:user_id], hold[:asset]]] += hold[:amount] }

        balances = snapshot['balances'] || {}
        aggregate.each do |(user_id, asset), amount|
          reserved = balances.dig(user_id, asset, 'reserved').to_i
          errors << "reserved mismatch for #{user_id}/#{asset}: balance=#{reserved} holds=#{amount}" if reserved != amount
        end

        ledger = snapshot['ledger']
        if ledger.is_a?(Array) && !ledger.empty?
          ledger_errors = verify_ledger_snapshot(ledger, snapshot['balances'] || {})
          errors.concat(ledger_errors)
        else
          warnings << 'snapshot has no ledger history; only account balances and holds are migrated'
        end

        {
          ok: errors.empty?,
          errors: errors,
          warnings: warnings,
          symbol: symbol,
          base_asset: base_asset,
          quote_asset: quote_asset,
          holds: holds,
          epoch: (snapshot['epoch'] || 1).to_i,
          config_version: (snapshot['config_version'] || 1).to_i
        }
      end

      def apply!(snapshot)
        migration = plan(snapshot)
        raise MigrationError, migration[:errors].join('; ') unless migration[:ok]

        symbol = migration[:symbol]
        market = snapshot['market'] || {}
        assets = snapshot['assets'] || {}
        version = migration[:config_version]
        epoch = migration[:epoch]
        timestamp = clock.now_ms

        assets.each do |asset, config|
          matching.hset(Keys.asset(asset), 'balance_scale', config['balance_scale'].to_i.to_s,
                        'status', (config['status'] || 'ACTIVE').to_s)
        end
        matching.hset(Keys.market(symbol),
                      'symbol' => symbol,
                      'base_asset' => migration[:base_asset],
                      'quote_asset' => migration[:quote_asset],
                      'price_scale' => market['price_scale'].to_i,
                      'quantity_scale' => market['quantity_scale'].to_i,
                      'maker_fee_bps' => market['maker_fee_bps'].to_i,
                      'taker_fee_bps' => market['taker_fee_bps'].to_i,
                      'min_qty' => market['min_qty'].to_i,
                      'min_notional' => market['min_notional'].to_i,
                      'status' => market['status'] || 'OPEN',
                      'config_version' => version)
        (snapshot['user_fees'] || {}).each do |user_id, fees|
          matching.hset(Keys.user_fees(user_id), fees.transform_keys(&:to_s))
        end
        matching.set(Keys.config_version(symbol), version)
        matching.set(Keys.epoch(symbol), epoch)
        matching.set(Keys.sequence(symbol), (snapshot['sequence'] || 0).to_i)

        account.hset(Keys.market_config(symbol),
                     'symbol' => symbol,
                     'base_asset' => migration[:base_asset],
                     'quote_asset' => migration[:quote_asset],
                     'price_scale' => market['price_scale'].to_i,
                     'quantity_scale' => market['quantity_scale'].to_i,
                     'config_version' => version)
        account.set(Keys.account_epoch(symbol), epoch)

        (snapshot['balances'] || {}).each do |user_id, asset_balances|
          asset_balances.each do |asset, buckets|
            available = buckets['available'].to_i
            reserved = buckets['reserved'].to_i
            account.hset(Keys.balance(user_id),
                         "#{asset}:available" => available, "#{asset}:reserved" => reserved)
            sequence = (snapshot.dig('ledger_seq', user_id, asset) || 1).to_i
            account.set(Keys.ledger_seq(user_id, asset), sequence)
            account.xadd(Keys.account_ledger, {
                           'user_id' => user_id,
                           'asset' => asset,
                           'action' => 'MIGRATION',
                           'amount' => '0',
                           'new_available' => available.to_s,
                           'new_reserved' => reserved.to_s,
                           'reason' => 'MIGRATION',
                           'ts' => timestamp.to_s,
                           'sequence' => sequence.to_s,
                           'biz_id' => "MIGRATION:#{user_id}:#{asset}"
                         })
          end
        end

        migration[:holds].each do |hold|
          write_migrated_hold(hold, symbol, epoch, timestamp)
        end

        { ok: true, symbol: symbol, orders: migration[:holds].length, epoch: epoch, warnings: migration[:warnings] }
      end

      def verify!(snapshot)
        migration = plan(snapshot)
        return { ok: false, errors: migration[:errors] } unless migration[:ok]

        symbol = migration[:symbol]
        errors = []
        totals = Hash.new(0)
        account.keys('split:hold:*').each do |key|
          hold = account.hgetall(key).transform_keys(&:to_sym)
          next unless hold[:state] == 'HELD'

          totals[[hold[:user_id], hold[:asset]]] += hold[:remaining_amount].to_i
        end
        migration[:holds].each do |expected|
          key = [expected[:user_id], expected[:asset]]
          actual = account.hget(Keys.hold(expected[:order_id]), 'remaining_amount').to_i
          errors << "hold #{expected[:order_id]} missing" unless account.exists?(Keys.hold(expected[:order_id]))
          errors << "hold #{expected[:order_id]} amount mismatch" if actual != expected[:amount]
          next if totals[key] >= expected[:amount]

          errors << "aggregate hold underflow for #{key.inspect}"
        end
        balances = snapshot['balances'] || {}
        balances.each do |user_id, asset_balances|
          asset_balances.each do |asset, buckets|
            reserved_now = account.hget(Keys.balance(user_id), "#{asset}:reserved").to_i
            errors << "balance reserved drift for #{user_id}/#{asset}" if reserved_now != buckets['reserved'].to_i
          end
        end
        errors << 'epoch drift' unless matching.get(Keys.epoch(symbol)).to_i == account.get(Keys.account_epoch(symbol)).to_i

        { ok: errors.empty?, errors: errors, symbol: symbol }
      end

      private

      def write_migrated_hold(hold, symbol, epoch, timestamp)
        order = hold[:order]
        reserved_base = hold[:side] == 'SELL' ? hold[:amount] : 0
        reserved_quote = hold[:side] == 'BUY' ? hold[:amount] : 0
        price_member = price_member_for(hold[:price])

        account.hset(Keys.hold(hold[:order_id]),
                     'order_id' => hold[:order_id],
                     'user_id' => hold[:user_id],
                     'symbol' => symbol,
                     'side' => hold[:side],
                     'order_type' => order['type'] || 'LIMIT',
                     'asset' => hold[:asset],
                     'request_hash' => hold[:request_hash],
                     'original_amount' => hold[:amount],
                     'remaining_amount' => hold[:amount],
                     'state' => 'HELD',
                     'last_hold_seq' => '0',
                     'created_at' => (order['created_at'] || timestamp).to_s,
                     'updated_at' => timestamp.to_s,
                     'config_version' => '1',
                     'migrated' => '1')

        matching.hset(Keys.order(hold[:order_id]),
                      'order_id' => hold[:order_id],
                      'user_id' => hold[:user_id],
                      'symbol' => symbol,
                      'side' => hold[:side],
                      'type' => order['type'] || 'LIMIT',
                      'price' => hold[:price],
                      'quantity' => hold[:remaining].to_i + (order['executed_quantity'] || 0).to_i,
                      'remaining' => hold[:remaining],
                      'reserved_base' => reserved_base,
                      'reserved_quote' => reserved_quote,
                      'executed_quote' => order['executed_quote'] || 0,
                      'trade_count' => order['trade_count'] || 0,
                      'status' => hold[:status],
                      'created_at' => (order['created_at'] || timestamp).to_s,
                      'sequence' => (order['sequence'] || 0).to_s,
                      'request_hash' => hold[:request_hash],
                      'migrated' => '1')

        matching.hset(Keys.intent(hold[:order_id]),
                      'order_id' => hold[:order_id],
                      'user_id' => hold[:user_id],
                      'symbol' => symbol,
                      'side' => hold[:side],
                      'order_type' => order['type'] || 'LIMIT',
                      'price' => hold[:price],
                      'quantity' => hold[:remaining].to_i + (order['executed_quantity'] || 0).to_i,
                      'request_hash' => hold[:request_hash],
                      'state' => 'MATCHED',
                      'epoch' => epoch,
                      'reserved_asset' => hold[:asset],
                      'reserved_amount' => hold[:amount],
                      'migrated' => '1',
                      'created_at' => timestamp.to_s,
                      'updated_at' => timestamp.to_s,
                      'match_result' => JSON.generate(
                        ok: true, order_id: hold[:order_id], status: hold[:status],
                        remaining_quantity: hold[:remaining], migrated: true
                      ))

        if hold[:side] == 'BUY'
          matching.zadd(Keys.book(symbol, 'BUY'), -hold[:price], price_member)
        else
          matching.zadd(Keys.book(symbol, 'SELL'), hold[:price], price_member)
        end
        matching.rpush(Keys.queue(symbol, hold[:side], price_member), hold[:order_id])
        matching.hincrby(Keys.volume(symbol, hold[:side]), price_member, hold[:remaining])
        matching.zadd(Keys.user_orders(hold[:user_id], symbol), (order['sequence'] || 0).to_i, hold[:order_id])
      end

      def price_member_for(price)
        price.to_i.to_s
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

      def divisible?(balance_scale, market_scale)
        market_scale.positive? && balance_scale.positive? && (balance_scale % market_scale).zero?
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
