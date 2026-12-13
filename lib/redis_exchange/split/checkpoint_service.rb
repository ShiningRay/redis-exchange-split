# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Captures and restores coherent checkpoints for the strict profile.
    #
    # Two recovery modes:
    #   restore_account!       account-domain loss; matching outbox stays intact.
    #   restore_all_and_replay! matching-domain loss; both domains are restored from
    #                           the checkpoint and every post-checkpoint order
    #                           command is replayed from the journal in order.
    #
    # A checkpoint covers the whole domain in scope (not one symbol), because
    # balances, holds, books, and intents are shared.
    class CheckpointService
      ACCOUNT_PATTERNS = %w[
        balance:*
        split:hold:*
        split:settlement:*
        split:batch:*
        split:order_settlement:*
        split:settled_seq:*
        split:account_epoch:*
        split:market_config:*
        split:wallet_op:*
        ledger_seq:*
        fees:*
        split:recovery_required
      ].freeze

      MATCHING_PATTERNS = %w[
        market:*
        asset:*
        user_fees:*
        book:*
        queue:*
        volume:*
        order:*
        order_tombstone:*
        seq:*
        ticker:*
        user_orders:*
        split:intent:*
        split:epoch:*
        split:config_version:*
        split:batch_seq:*
        split:outbox_seq:*
        split:ack_seq:*
        split:archived_seq:*
        split:hold_seq:*
        split:cancel:*
      ].freeze

      # Projections and transport state are rebuilt by replay, not restored.
      MATCHING_STREAM_PATTERNS = %w[
        orders:*
        trades:*
        depth:*
        split:settlement_outbox:*
        split:outbox_index:*
      ].freeze

      attr_reader :matching, :account, :journal, :clock, :group

      def initialize(matching:, account:, journal:, clock: Clock.new, group: 'split-settlement')
        raise ConfigurationError, 'checkpointing requires a journal' if journal.nil?

        @matching = matching
        @account = account
        @journal = journal
        @clock = clock
        @group = group
      end

      def capture(symbol, label: nil)
        settled_seq = (account.get(Keys.settled_seq(symbol)) || 0).to_i
        watermark = {
          settled_seq: settled_seq,
          ack_seq: (matching.get(Keys.ack_seq(symbol)) || 0).to_i,
          outbox_seq: (matching.get(Keys.outbox_seq(symbol)) || 0).to_i,
          epoch: (matching.get(Keys.epoch(symbol)) || 0).to_i,
          account_epoch: (account.get(Keys.account_epoch(symbol)) || 0).to_i
        }
        payload = {
          symbol: symbol,
          captured_at: clock.now_ms,
          watermark: watermark,
          journal_position: journal.last_id,
          account_keys: capture_keys(account, ACCOUNT_PATTERNS),
          matching_keys: capture_keys(matching, MATCHING_PATTERNS)
        }
        business_id = label || "checkpoint:#{symbol}:#{settled_seq}"
        journal.append(kind: 'checkpoint', business_id: business_id, payload: payload)
        business_id
      end

      def checkpoint(symbol, business_id)
        record = journal.fetch(business_id)
        return nil unless record
        return nil unless record.kind.to_s == 'checkpoint'
        return nil unless parse(record.payload)['symbol'] == symbol

        parse(record.payload)
      end

      # Account-only restore. The matching side keeps its outbox, so the worker can
      # replay every event after the checkpoint watermark.
      def restore_account!(symbol, business_id, force: false)
        checkpoint = checkpoint(symbol, business_id)
        return { ok: false, reason: 'checkpoint_not_found', business_id: business_id } unless checkpoint

        checkpoint_seq = checkpoint.dig('watermark', 'settled_seq').to_i
        current_seq = (account.get(Keys.settled_seq(symbol)) || 0).to_i
        return newer_state_failure(current_seq, checkpoint_seq) if current_seq > checkpoint_seq && !force

        restore_account_state!(symbol, checkpoint)
        holds = replay_missing_holds
        return { ok: false, reason: 'hold_replay_failed' } if holds.nil?

        rewind_matching_position!(symbol, checkpoint)
        {
          ok: true,
          business_id: business_id,
          account_settled_seq: checkpoint_seq,
          restored_keys: (checkpoint['account_keys'] || {}).length,
          replayed_holds: holds,
          watermark: checkpoint['watermark']
        }
      end

      # Full strict recovery: restore both domains, then replay every order
      # command recorded after the checkpoint. Settlement events are regenerated
      # deterministically and applied by the worker afterwards.
      def restore_all_and_replay!(symbol, business_id, force: false)
        checkpoint = checkpoint(symbol, business_id)
        return { ok: false, reason: 'checkpoint_not_found', business_id: business_id } unless checkpoint

        checkpoint_seq = checkpoint.dig('watermark', 'settled_seq').to_i
        current_seq = (account.get(Keys.settled_seq(symbol)) || 0).to_i
        return newer_state_failure(current_seq, checkpoint_seq) if current_seq > checkpoint_seq && !force

        restore_matching_state!(checkpoint)
        restore_account_state!(symbol, checkpoint)
        clear_matching_transport!(symbol)

        replay = replay_journal(symbol, checkpoint['journal_position'].to_i)
        {
          ok: replay[:errors].empty?,
          business_id: business_id,
          account_settled_seq: checkpoint_seq,
          replay: replay,
          watermark: checkpoint['watermark']
        }
      end

      private

      def newer_state_failure(current_seq, checkpoint_seq)
        {
          ok: false,
          reason: 'replay_targets_newer_account_state',
          account_settled_seq: current_seq,
          checkpoint_event_seq: checkpoint_seq
        }
      end

      def restore_account_state!(symbol, checkpoint)
        delete_keys(account, ACCOUNT_PATTERNS)
        restore_keys(account, checkpoint['account_keys'] || {})
        append_restore_ledger_markers(symbol, checkpoint)
      end

      def restore_matching_state!(checkpoint)
        delete_keys(matching, MATCHING_PATTERNS)
        restore_keys(matching, checkpoint['matching_keys'] || {})
        delete_keys(matching, MATCHING_STREAM_PATTERNS)
      end

      def clear_matching_transport!(symbol)
        stream = Keys.settlement_outbox(symbol)
        begin
          matching.xgroup(:destroy, stream, group)
        rescue ::Redis::CommandError
          nil
        end
        matching.del(stream)
        matching.del(Keys.outbox_index(symbol))
        matching.set(Keys.ack_seq(symbol), account.get(Keys.settled_seq(symbol)) || 0)
      end

      def replay_journal(symbol, position)
        counts = { intents: 0, matches: 0, cancels: 0, errors: [] }
        journal.records_after(position).each do |record|
          case record.kind.to_s
          when 'intent'
            replay_intent(symbol, record, counts)
          when 'match'
            replay_match(symbol, record, counts)
          when 'cancel_intent'
            replay_cancel(symbol, record, counts)
          end
        end
        counts
      end

      def replay_intent(symbol, record, counts)
        order_id = record.business_id.to_s.delete_prefix('intent:')
        return if engine.intent(order_id)

        request = request_from_intent(record)
        if request.nil?
          counts[:errors] << { order_id: order_id, error: 'intent_payload_invalid' }
          return
        end
        result = coordinator.submit(request)
        counts[:intents] += 1
        counts[:errors] << { order_id: order_id, error: result[:error] } if result[:ok] == false && result[:error]
        drain_settlements(symbol, counts)
      rescue StandardError => e
        counts[:errors] << { order_id: order_id, error: e.message }
      end

      def replay_match(symbol, record, counts)
        payload = parse(record.payload)
        order_id = payload['order_id']
        intent = engine.intent(order_id)
        return if intent.nil? || intent[:state] == 'MATCHED'

        result = recovery.recover_order(order_id)
        counts[:matches] += 1
        counts[:errors] << { order_id: order_id, error: result[:reason] || result[:error] } unless result[:ok]
        drain_settlements(symbol, counts)
      rescue StandardError => e
        counts[:errors] << { order_id: order_id, error: e.message }
      end

      def replay_cancel(symbol, record, counts)
        order_id = record.business_id.to_s.delete_prefix('cancel:')
        payload = parse(record.payload)
        return unless engine.intent(order_id)
        return if engine.order(order_id).nil?

        cancel_hash = Contracts.request_hash(
          symbol: payload['symbol'], order_type: 'CANCEL', order_id: order_id,
          user_id: payload['user_id'], quantity: 1
        )
        result = coordinator.cancel(
          order_id: order_id, user_id: payload['user_id'],
          symbol: payload['symbol'], cancel_hash: cancel_hash
        )
        counts[:cancels] += 1
        counts[:errors] << { order_id: order_id, error: result[:error] } if result[:ok] == false && result[:error]
        drain_settlements(symbol, counts)
      rescue StandardError => e
        counts[:errors] << { order_id: order_id, error: e.message }
      end

      def drain_settlements(symbol, counts)
        worker = SettlementWorker.new(
          account: account, matching: matching, symbol: symbol, group: group,
          journal: journal, clock: clock
        )
        stats = worker.run_until_idle(max_batches: 100)
        counts[:errors] << { worker: stats } if stats[:failed].positive?
      end

      def request_from_intent(record)
        payload = parse(record.payload)
        raw = payload['request'] || payload[:request]
        return nil unless raw

        request = OrderRequest.new(
          symbol: raw['symbol'], side: raw['side'], order_type: raw['order_type'],
          order_id: raw['order_id'], user_id: raw['user_id'],
          quantity: raw['quantity'], price_limit: raw['price_limit'], price_cap: raw['price_cap']
        )
        request.request_hash == raw['request_hash'] ? request : nil
      rescue StandardError
        nil
      end

      def engine
        @engine ||= MatchingEngine.new(redis: matching, scripts: matching_scripts, clock: clock)
      end

      def coordinator
        @coordinator ||= CommandCoordinator.new(
          matching: engine,
          reservation: ReservationService.new(redis: account, scripts: account_scripts, clock: clock),
          settlement: SettlementService.new(redis: account, scripts: account_scripts, clock: clock),
          configuration: Configuration.new(matching: matching, account: account, scripts: account_scripts, clock: clock),
          clock: clock,
          settlement_mode: :async,
          journal: journal,
          strict_journal: true
        )
      end

      def recovery
        @recovery ||= RecoveryManager.new(
          matching: matching,
          account: account,
          matching_engine: engine,
          reservation: ReservationService.new(redis: account, scripts: account_scripts, clock: clock),
          settlement: SettlementService.new(redis: account, scripts: account_scripts, clock: clock),
          configuration: Configuration.new(matching: matching, account: account, scripts: account_scripts, clock: clock),
          clock: clock,
          journal: journal
        )
      end

      def matching_scripts
        @matching_scripts ||= ScriptRegistry.new
      end

      def account_scripts
        @account_scripts ||= ScriptRegistry.new
      end

      def capture_keys(redis, patterns)
        patterns.each_with_object({}) do |pattern, acc|
          redis.keys(pattern).sort.each do |key|
            captured = capture_key(redis, key)
            acc[key] = captured if captured
          end
        end
      end

      def capture_key(redis, key)
        case redis.type(key)
        when 'string'
          { 'type' => 'string', 'value' => redis.get(key) }
        when 'hash'
          { 'type' => 'hash', 'value' => redis.hgetall(key) }
        when 'list'
          { 'type' => 'list', 'value' => redis.lrange(key, 0, -1) }
        when 'set'
          { 'type' => 'set', 'value' => redis.smembers(key) }
        when 'zset'
          { 'type' => 'zset', 'value' => redis.zrange(key, 0, -1, withscores: true) }
        end
      end

      def delete_keys(redis, patterns)
        patterns.each do |pattern|
          keys = redis.keys(pattern)
          redis.del(*keys) unless keys.empty?
        end
      end

      def restore_keys(redis, keys)
        keys.each do |key, captured|
          case captured['type']
          when 'string'
            redis.set(key, captured['value'])
          when 'hash'
            redis.hset(key, captured['value']) unless captured['value'].empty?
          when 'list'
            redis.rpush(key, captured['value']) unless captured['value'].empty?
          when 'set'
            redis.sadd(key, captured['value']) unless captured['value'].empty?
          when 'zset'
            redis.zadd(key, captured['value'].map { |member, score| [score, member] }) unless captured['value'].empty?
          end
        end
      end

      # Ledger post-balances must agree with the restored balances. Historical
      # entries are not replayed; one marker per captured balance is enough.
      def append_restore_ledger_markers(symbol, checkpoint)
        keys = checkpoint['account_keys'] || checkpoint['keys'] || {}
        keys.each do |key, captured|
          next unless key.start_with?('balance:') && captured['type'] == 'hash'

          user_id = key.split(':', 2).last
          assets = captured['value'].each_with_object({}) do |(field, value), acc|
            asset, bucket = field.split(':', 2)
            next unless %w[available reserved].include?(bucket)

            acc[asset] ||= { 'available' => 0, 'reserved' => 0 }
            acc[asset][bucket] = value
          end
          assets.each do |asset, buckets|
            sequence = (account.get(Keys.ledger_seq(user_id, asset)) || 0).to_i
            account.xadd(Keys.account_ledger, {
                           'user_id' => user_id,
                           'asset' => asset,
                           'action' => 'CHECKPOINT_RESTORE',
                           'amount' => '0',
                           'new_available' => buckets['available'].to_s,
                           'new_reserved' => buckets['reserved'].to_s,
                           'reason' => 'CHECKPOINT_RESTORE',
                           'ts' => clock.now_ms.to_s,
                           'sequence' => sequence.to_s,
                           'biz_id' => "CHECKPOINT_RESTORE:#{symbol}:#{checkpoint.dig('watermark', 'settled_seq')}:#{user_id}:#{asset}"
                         })
          end
        end
      end

      # Holds created after the checkpoint are account-side commands, not
      # settlement events. Strict mode journals their reservation, so account-only
      # recovery can recreate them before the worker replays settlement events.
      def replay_missing_holds
        replayed = 0
        hold_records.each do |record|
          order_id = record.business_id.to_s.delete_prefix('hold:')
          next if account.exists?(Keys.hold(order_id))

          intent = journal.fetch("intent:#{order_id}")
          next unless intent

          request = parse(intent.payload)['request'] || {}
          hold = parse(record.payload) || {}
          asset = hold['asset']
          amount = hold['reserved_amount']
          next if asset.to_s.empty? || amount.to_i <= 0

          result = account_script.call_json(
            account,
            keys: [
              Keys.hold(order_id),
              Keys.balance(request['user_id']),
              Keys.ledger_seq(request['user_id'], asset),
              Keys.account_ledger,
              Keys.order_settlement(order_id)
            ],
            argv: [
              order_id, request['user_id'], request['symbol'], request['side'], request['order_type'],
              asset, request['request_hash'], amount.to_s, clock.now_ms.to_s,
              account.hget(Keys.market_config(request['symbol']), 'config_version') || '0'
            ]
          )
          return nil unless result[:ok]

          replayed += 1
        end
        replayed
      end

      def hold_records
        all = journal.respond_to?(:records_after) ? journal.records_after(0, limit: 100_000) : journal.records
        all.select { |record| record.kind.to_s == 'hold' }
      end

      def account_script
        @account_script ||= ScriptRegistry.new.fetch('reserve_hold.lua')
      end

      def rewind_matching_position!(symbol, checkpoint)
        seq = checkpoint.dig('watermark', 'settled_seq').to_i
        stream = Keys.settlement_outbox(symbol)
        matching.set(Keys.ack_seq(symbol), seq) if seq.positive?
        stream_id = seq.positive? ? matching.hget(Keys.outbox_index(symbol), seq.to_s) : '0-0'
        return unless stream_id

        begin
          matching.xgroup(:setid, stream, group, stream_id)
        rescue ::Redis::CommandError => e
          raise unless e.message.include?('NOGROUP')

          matching.xgroup(:create, stream, group, stream_id, mkstream: true)
        end
      end

      def parse(payload)
        payload.is_a?(String) ? JSON.parse(payload) : (payload || {})
      rescue JSON::ParserError
        {}
      end
    end
  end
end
