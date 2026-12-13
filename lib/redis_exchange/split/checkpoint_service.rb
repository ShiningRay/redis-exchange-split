# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Captures and restores a coherent account-side checkpoint for the strict
    # profile.
    #
    # Scope: the whole account domain (all symbols), because balances, holds, and
    # settlement records are shared across symbols. Capture is idempotent per
    # (symbol, settled_seq).
    #
    # Restore deletes current account keys matching the captured patterns, writes
    # the checkpoint values, appends one ledger marker per captured balance so
    # post-balance checks remain coherent, and rewinds the matching-side consumer
    # group to the checkpoint event. The worker then replays every later event from
    # the persistent outbox.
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
          keys: capture_keys(account, ACCOUNT_PATTERNS)
        }
        business_id = label || "checkpoint:#{symbol}:#{settled_seq}"
        journal.append(kind: 'checkpoint', business_id: business_id, payload: payload)
        business_id
      end

      def checkpoint(_symbol, business_id)
        record = journal.fetch(business_id)
        return nil unless record
        return nil unless record.kind.to_s == 'checkpoint'

        parse(record.payload)
      end

      # Restore the account checkpoint. Refuses to overwrite a newer account state
      # unless the operator explicitly forces it after quiescing writers.
      def restore_account!(symbol, business_id, force: false)
        checkpoint = checkpoint(symbol, business_id)
        return { ok: false, reason: 'checkpoint_not_found', business_id: business_id } unless checkpoint

        checkpoint_seq = checkpoint.dig('watermark', 'settled_seq').to_i
        current_seq = (account.get(Keys.settled_seq(symbol)) || 0).to_i
        if current_seq > checkpoint_seq && !force
          return {
            ok: false,
            reason: 'replay_targets_newer_account_state',
            account_settled_seq: current_seq,
            checkpoint_event_seq: checkpoint_seq
          }
        end

        delete_keys(account, ACCOUNT_PATTERNS)
        restore_keys(account, checkpoint['keys'] || {})
        append_restore_ledger_markers(symbol, checkpoint)
        holds = replay_missing_holds
        return { ok: false, reason: 'hold_replay_failed' } if holds.nil?

        rewind_matching_position!(symbol, checkpoint)
        {
          ok: true,
          business_id: business_id,
          account_settled_seq: checkpoint_seq,
          restored_keys: (checkpoint['keys'] || {}).length,
          replayed_holds: holds,
          watermark: checkpoint['watermark']
        }
      end

      private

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

      # The account ledger's last post-balance per user/asset must match the
      # restored balances. Historical entries are not replayed; one explicit
      # checkpoint marker per captured balance is enough for the invariant.
      def append_restore_ledger_markers(symbol, checkpoint)
        keys = checkpoint['keys'] || {}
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

      # Holds created after the checkpoint are absent from the snapshot because
      # they are account-side commands, not settlement events. Strict mode journals
      # their intent and reservation, so restore can recreate them before the
      # worker replays the settlement events that consume them.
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
        all = journal.respond_to?(:records_after) ? journal.records_after(0) : journal.records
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
