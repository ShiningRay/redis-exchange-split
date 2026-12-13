# frozen_string_literal: true

module RedisExchange
  module Split
    # Public façade for the two-Redis engine.
    #
    # The matching Redis and the account Redis are independent connections. No
    # method in this class assumes a transaction that spans both.
    class Client
      SETTLEMENT_MODES = %i[sync async].freeze

      attr_reader :matching, :account, :clock, :configuration, :matching_engine,
                  :reservation, :settlement, :coordinator, :fault_injector,
                  :settlement_mode, :settlement_timeout_ms

      def initialize(matching_redis:, account_redis:, settlement_mode: :sync,
                     settlement_timeout_ms: 2_000, poll_interval_ms: 10,
                     clock: Clock.new, fault_injector: NullFaultInjector.new,
                     journal: nil, max_unsettled_outbox_length: nil,
                     max_unsettled_age_ms: nil, strict_journal: false)
        @matching = matching_redis
        @account = account_redis
        @matching_scripts = ScriptRegistry.new
        @account_scripts = ScriptRegistry.new
        @clock = clock
        @fault_injector = fault_injector
        @journal = journal
        @strict_journal = strict_journal

        mode = settlement_mode.to_sym
        raise ConfigurationError, "unknown settlement_mode: #{mode}" unless SETTLEMENT_MODES.include?(mode)

        @settlement_mode = mode
        @settlement_timeout_ms = settlement_timeout_ms
        @max_unsettled_outbox_length = max_unsettled_outbox_length
        @max_unsettled_age_ms = max_unsettled_age_ms

        @configuration = Configuration.new(
          matching: @matching, account: @account, scripts: @account_scripts, clock: @clock
        )
        @matching_engine = MatchingEngine.new(redis: @matching, scripts: @matching_scripts, clock: @clock)
        @reservation = ReservationService.new(redis: @account, scripts: @account_scripts, clock: @clock)
        @settlement = SettlementService.new(redis: @account, scripts: @account_scripts, clock: @clock)
        @coordinator = CommandCoordinator.new(
          matching: @matching_engine,
          reservation: @reservation,
          settlement: @settlement,
          configuration: @configuration,
          clock: @clock,
          settlement_mode: @settlement_mode,
          settlement_timeout_ms: @settlement_timeout_ms,
          poll_interval_ms: poll_interval_ms,
          fault_injector: @fault_injector,
          journal: @journal,
          strict_journal: @strict_journal
        )
      end

      # ---------------------------------------------------------------- config

      def seed_asset(asset:, balance_scale:, status: 'ACTIVE')
        configuration.seed_asset(asset: asset, balance_scale: balance_scale, status: status)
      end

      def seed_market(symbol:, base_asset:, quote_asset:, price_scale: 1, quantity_scale: 1,
                      maker_fee_bps: 0, taker_fee_bps: 0, min_qty: 0, min_notional: 0,
                      status: 'OPEN', order_tombstone_ttl_sec: 86_400)
        configuration.seed_market(
          symbol: symbol, base_asset: base_asset, quote_asset: quote_asset,
          price_scale: price_scale, quantity_scale: quantity_scale,
          maker_fee_bps: maker_fee_bps, taker_fee_bps: taker_fee_bps,
          min_qty: min_qty, min_notional: min_notional, status: status,
          order_tombstone_ttl_sec: order_tombstone_ttl_sec
        )
      end

      def set_market_status(symbol:, status:)
        configuration.set_market_status(symbol: symbol, status: status)
      end

      def set_market_fees(symbol:, maker_fee_bps:, taker_fee_bps:)
        configuration.set_market_fees(symbol: symbol, maker_fee_bps: maker_fee_bps,
                                      taker_fee_bps: taker_fee_bps)
      end

      def market_exist?(symbol)
        matching.exists?(Keys.market(symbol))
      end

      def set_user_fees(user_id:, maker_fee_bps: nil, taker_fee_bps: nil)
        configuration.set_user_fees(user_id: user_id, maker_fee_bps: maker_fee_bps, taker_fee_bps: taker_fee_bps)
      end

      def bump_epoch(symbol, epoch: nil)
        configuration.bump_epoch(symbol, epoch: epoch)
      end

      def market_config(symbol)
        configuration.market_config(symbol)
      end

      def asset_config(asset)
        configuration.asset_config(asset)
      end

      def epoch(symbol)
        configuration.epoch(symbol)
      end

      def account_epoch(symbol)
        configuration.account_epoch(symbol)
      end

      # ----------------------------------------------------------------- orders

      def place_limit_order(symbol:, side:, order_id:, user_id:, price:, quantity:,
                            timestamp_ms: nil, auto_scale: false)
        scaled_price = auto_scale ? configuration.scale_price(symbol, price) : price.to_i
        scaled_quantity = auto_scale ? configuration.scale_quantity(symbol, quantity) : quantity.to_i
        return { error: Errors::INVALID_PRICE_OR_QUANTITY } unless scaled_price.positive? && scaled_quantity.positive?

        request = OrderRequest.new(
          symbol: symbol, side: side, order_type: 'LIMIT', order_id: order_id, user_id: user_id,
          quantity: scaled_quantity, price_limit: scaled_price, timestamp_ms: timestamp_ms
        )
        submit(request)
      end

      def place_market_order(symbol:, side:, order_id:, user_id:, quantity:, price_cap: 0,
                             timestamp_ms: nil, auto_scale: false)
        scaled_cap = auto_scale ? configuration.scale_price(symbol, price_cap) : price_cap.to_i
        scaled_quantity = auto_scale ? configuration.scale_quantity(symbol, quantity) : quantity.to_i
        return { error: Errors::INVALID_PRICE_OR_QUANTITY } unless scaled_quantity.positive?
        return { error: Errors::PRICE_CAP_REQUIRED } if side.to_s.upcase == 'BUY' && scaled_cap <= 0

        request = OrderRequest.new(
          symbol: symbol, side: side, order_type: 'MARKET', order_id: order_id, user_id: user_id,
          quantity: scaled_quantity, price_cap: scaled_cap, timestamp_ms: timestamp_ms
        )
        submit(request)
      end

      def submit(request)
        raise ConfigurationError, 'request must be an OrderRequest' unless request.is_a?(OrderRequest)
        raise ConfigurationError, 'side must be BUY or SELL' unless Contracts::SIDES.include?(request.side)
        raise ConfigurationError, 'order_type must be LIMIT or MARKET' unless Contracts::ORDER_TYPES.include?(request.order_type)

        throttled = backpressure_response(request.symbol)
        return throttled if throttled

        coordinator.submit(request)
      end

      def cancel_order(id = nil, order_id: nil, user_id: nil)
        target_id = order_id || id
        return { error: Errors::INVALID_ARGUMENTS } if target_id.nil? || target_id.to_s.empty?

        target_id = target_id.to_s
        intent = matching_engine.intent(target_id)
        order = matching_engine.order(target_id)
        symbol = (order && order[:symbol]) || (intent && intent[:symbol])
        return { error: Errors::UNKNOWN_ORDER } if symbol.nil? || symbol.empty?

        owner = user_id&.to_s
        owner ||= order && order[:user_id]
        owner ||= intent && intent[:user_id]
        return { error: Errors::UNKNOWN_ORDER } if owner.nil? || owner.empty?

        cancel_hash = Contracts.request_hash(
          symbol: symbol, order_type: 'CANCEL', order_id: target_id, user_id: owner, quantity: 1
        )
        coordinator.cancel(order_id: target_id, user_id: owner, symbol: symbol, cancel_hash: cancel_hash)
      end

      def order(order_id)
        matching_engine.order(order_id)
      end

      def order_result(order_id)
        matching_engine.order_result(order_id)
      end

      def active_orders(user_id:, symbol:, page: 1, per_page: 50, direction: :desc)
        index = Keys.user_orders(user_id, symbol)
        total = matching.zcard(index)
        per_page = per_page.to_i.clamp(1, 500)
        page = [page.to_i, 1].max
        offset = (page - 1) * per_page
        ids = if direction.to_sym == :desc
                matching.zrevrange(index, offset, offset + per_page - 1)
              else
                matching.zrange(index, offset, offset + per_page - 1)
              end

        orders = ids.filter_map { |id| matching_engine.order(id) }
        { page: page, per_page: per_page, total: total, orders: orders }
      end

      # Legacy maintenance APIs that cannot be safe in split mode are rejected
      # explicitly instead of silently doing the wrong thing on one side.
      def set_balance(**_kwargs)
        { error: Errors::UNSUPPORTED_IN_SPLIT_MODE,
          details: 'direct balance mutation is unsupported; use add_funds/sub_funds or the migration tool' }
      end

      def audit_user_balances(**_kwargs)
        { error: Errors::UNSUPPORTED_IN_SPLIT_MODE,
          details: 'single-Redis audit/fix is forbidden in split mode; use reconciliation_service' }
      end

      def fees(asset:, auto_scale: false)
        total = (account.hget(Keys.fees(asset), 'total') || 0).to_i
        total = Decimal.unscale(total, configuration.asset_config(asset)[:balance_scale]) if auto_scale
        { asset: asset, total: total }
      end

      def fees_total(asset:, auto_scale: false)
        fees(asset: asset, auto_scale: auto_scale)[:total]
      end

      def all_orders(user_id:)
        order_ids = matching.keys("user_orders:#{user_id}:*").flat_map do |index_key|
          matching.zrange(index_key, 0, -1)
        end
        order_ids.filter_map { |id| matching_engine.order(id) }
      end

      def market_active_orders(symbol)
        ids = %w[BUY SELL].flat_map do |side|
          matching.zrange(Keys.book(symbol, side), 0, -1).flat_map do |price_member|
            matching.lrange(Keys.queue(symbol, side, price_member), 0, -1)
          end
        end
        ids.uniq.filter_map { |id| matching_engine.order(id) }
      end

      def cancel_all_orders(user_id, return_results: true)
        results = all_orders(user_id: user_id).map { |order| cancel_order(order_id: order[:order_id]) }
        return nil unless return_results

        results
      end

      def order_book(symbol, limit: nil, depth: nil)
        limit ||= depth
        bids = fetch_side(symbol, 'BUY', descending: true, limit: limit)
        asks = fetch_side(symbol, 'SELL', descending: false, limit: limit)
        { symbol: symbol, bids: bids, asks: asks }
      end

      def ticker(symbol)
        raw = matching.hgetall(Keys.ticker(symbol))
        return {} if raw.empty?

        result = raw.transform_keys(&:to_sym)
        %i[last_price last_quantity last_quote last_timestamp best_bid_price best_bid_volume
           best_ask_price best_ask_volume].each do |field|
          result[field] = result[field].to_i if result[field]
        end
        result
      end

      # ---------------------------------------------------------------- balances

      def balance(user_id:, asset:, auto_scale: false, include_ledger_seq: false)
        snapshot = reservation.balance(user_id, asset)
        result = {
          user_id: user_id,
          asset: asset,
          available: snapshot[:available],
          reserved: snapshot[:reserved]
        }
        if auto_scale
          result[:available] = configuration.unscale_asset_amount(asset, snapshot[:available])
          result[:reserved] = configuration.unscale_asset_amount(asset, snapshot[:reserved])
        end
        result[:ledger_seq] = (account.get(Keys.ledger_seq(user_id, asset)) || 0).to_i if include_ledger_seq
        result
      end

      def balances(user_id, auto_scale: false)
        reservation.balances(user_id).each_with_object({}) do |(asset, snapshot), acc|
          acc[asset] = if auto_scale
                         {
                           available: configuration.unscale_asset_amount(asset, snapshot[:available]),
                           reserved: configuration.unscale_asset_amount(asset, snapshot[:reserved])
                         }
                       else
                         snapshot
                       end
        end
      end

      def add_funds(user_id:, asset:, amount:, reason: 'DEPOSIT', timestamp_ms: nil, biz_id: nil, auto_scale: false)
        operate_balance(user_id: user_id, asset: asset, action: 'ADD', amount: amount, reason: reason,
                        timestamp_ms: timestamp_ms, biz_id: biz_id, auto_scale: auto_scale)
      end

      def sub_funds(user_id:, asset:, amount:, reason: 'WITHDRAWAL', timestamp_ms: nil, biz_id: nil, auto_scale: false)
        operate_balance(user_id: user_id, asset: asset, action: 'SUB', amount: amount, reason: reason,
                        timestamp_ms: timestamp_ms, biz_id: biz_id, auto_scale: auto_scale)
      end

      def lock_funds(**_kwargs)
        { error: Errors::INVALID_ACTION, details: 'LOCK is only performed through order holds in split mode' }
      end

      def unlock_funds(**_kwargs)
        { error: Errors::INVALID_ACTION, details: 'UNLOCK is only performed through order holds in split mode' }
      end

      def operate_balance(user_id:, asset:, action:, amount:, reason: 'MANUAL', timestamp_ms: nil,
                          biz_id: nil, auto_scale: false)
        action = action.to_s.upcase
        return { error: Errors::INVALID_ACTION } unless %w[ADD SUB].include?(action)

        scaled = auto_scale ? configuration.scale_asset_amount(asset, amount) : amount.to_i
        return { error: Errors::INVALID_AMOUNT } unless scaled.positive?

        biz = biz_id || "#{action}:#{user_id}:#{asset}:#{scaled}:#{timestamp_ms || clock.now_ms}"
        request_hash = Contracts.request_hash(
          symbol: asset, order_type: 'WALLET', order_id: biz, user_id: user_id,
          quantity: scaled, price_limit: 0, price_cap: 0
        )
        @account_scripts.fetch('wallet_op.lua').call_json(
          account,
          keys: [Keys.balance(user_id), Keys.ledger_seq(user_id, asset), Keys.account_ledger, Keys.wallet_op(biz)],
          argv: [user_id, asset, action, scaled.to_s, reason.to_s, biz, (timestamp_ms || clock.now_ms).to_s, request_hash]
        )
      end

      # ------------------------------------------------------------- settlement

      def settlement_status(order_id)
        record = settlement.order_settlement(order_id)
        return { order_id: order_id, settlement_status: 'NOT_STARTED' } unless record

        {
          order_id: order_id,
          settlement_status: record[:state],
          status: record[:status],
          remaining: record[:remaining],
          batch_id: record[:batch_id]
        }
      end

      def settlement_worker(symbol:, group: 'split-settlement', consumer: 'worker-1',
                            batch_size: 32, claim_idle_ms: 30_000, journal: nil, on_error: nil,
                            fault_injector: nil, logger: nil)
        SettlementWorker.new(
          account: account,
          matching: matching,
          symbol: symbol,
          group: group,
          consumer: consumer,
          journal: journal || @journal,
          clock: clock,
          batch_size: batch_size,
          claim_idle_ms: claim_idle_ms,
          on_error: on_error,
          fault_injector: fault_injector || @fault_injector,
          logger: logger
        )
      end

      def run_settlement_worker(symbol:, max_batches: 100, **)
        settlement_worker(symbol: symbol, **).run_until_idle(max_batches: max_batches)
      end

      def outbox_gc(symbol)
        OutboxGC.new(matching: matching, symbol: symbol)
      end

      def recovery_manager
        @recovery_manager ||= RecoveryManager.new(
          matching: matching,
          account: account,
          matching_engine: matching_engine,
          reservation: reservation,
          settlement: settlement,
          configuration: configuration,
          clock: clock,
          journal: @journal
        )
      end

      def metrics(symbol)
        Metrics.new(matching: matching, account: account, clock: clock).snapshot(symbol)
      end

      def reconciliation_service
        ReconciliationService.new(matching: matching, account: account, clock: clock)
      end

      def reconcile(symbol)
        reconciliation_service.run(symbol)
      end

      def legacy_migration
        LegacyMigration.new(matching: matching, account: account, clock: clock)
      end

      def checkpoint_service
        @checkpoint_service ||= CheckpointService.new(
          matching: matching, account: account, journal: @journal, clock: clock
        )
      end

      # --------------------------------------------------------------- consumers

      def trade_consumer(symbol:, group:, consumer:)
        StreamConsumer.new(
          redis: account,
          stream: Keys.settled_trades(symbol),
          group: group,
          consumer: consumer
        )
      end

      def matching_trade_consumer(symbol:, group:, consumer:)
        StreamConsumer.new(
          redis: matching,
          stream: Keys.trades(symbol),
          group: group,
          consumer: consumer
        )
      end

      def order_consumer(symbol:, group:, consumer:)
        StreamConsumer.new(
          redis: matching,
          stream: Keys.orders(symbol),
          group: group,
          consumer: consumer
        )
      end

      def depth_consumer(symbol:, group:, consumer:)
        StreamConsumer.new(
          redis: matching,
          stream: Keys.depth(symbol),
          group: group,
          consumer: consumer
        )
      end

      def ledger_consumer(group:, consumer:, stream_key: Keys.account_ledger)
        StreamConsumer.new(redis: account, stream: stream_key, group: group, consumer: consumer)
      end

      def backpressure?(symbol)
        !backpressure_response(symbol).nil?
      end

      private

      # Outbox pressure slows new intents; it never trims unsettled work.
      def backpressure_response(symbol)
        return nil unless @max_unsettled_outbox_length || @max_unsettled_age_ms

        snapshot = Metrics.new(matching: matching, account: account, clock: clock).snapshot(symbol)
        if @max_unsettled_outbox_length && snapshot[:unsettled_count] > @max_unsettled_outbox_length
          return {
            error: Errors::BACKPRESSURE,
            reason: 'outbox_length',
            outbox_length: snapshot[:unsettled_count],
            limit: @max_unsettled_outbox_length
          }
        end
        if @max_unsettled_age_ms && snapshot[:oldest_unsettled_age_ms] > @max_unsettled_age_ms
          return {
            error: Errors::BACKPRESSURE,
            reason: 'outbox_age',
            oldest_unsettled_age_ms: snapshot[:oldest_unsettled_age_ms],
            limit: @max_unsettled_age_ms
          }
        end
        nil
      end

      def fetch_side(symbol, side, descending:, limit: nil)
        book_key = Keys.book(symbol, side)
        volume_key = Keys.volume(symbol, side)
        members = if limit
                    descending ? matching.zrevrange(book_key, 0, limit - 1) : matching.zrange(book_key, 0, limit - 1)
                  else
                    matching.zrange(book_key, 0, -1)
                  end
        members = members.reverse if descending && !limit
        members.map do |member|
          price = Integer(member)
          {
            price: price,
            quantity: (matching.hget(volume_key, member) || '0').to_i
          }
        end
      end
    end
  end
end
