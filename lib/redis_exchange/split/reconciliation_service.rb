# frozen_string_literal: true

module RedisExchange
  module Split
    # Watermark-aware reconciliation. It never mutates state: it reports checks
    # that an operator can act on, and refuses to call a state coherent while an
    # outbox gap, hold gap, or balance mismatch exists.
    class ReconciliationService
      attr_reader :matching, :account, :clock

      def initialize(matching:, account:, clock:)
        @matching = matching
        @account = account
        @clock = clock
      end

      def run(symbol)
        checks = []
        checks << non_negative_balances
        checks << reserved_matches_holds
        checks << ledger_post_balances
        checks << settlement_uniqueness
        checks << batch_completeness
        checks << non_negative_fees
        checks << watermark_report(symbol)

        {
          symbol: symbol,
          checked_at: clock.now_ms,
          watermark: {
            outbox_seq: (matching.get(Keys.outbox_seq(symbol)) || 0).to_i,
            ack_seq: (matching.get(Keys.ack_seq(symbol)) || 0).to_i,
            archived_seq: (matching.get(Keys.archived_seq(symbol)) || 0).to_i,
            settled_seq: (account.get(Keys.settled_seq(symbol)) || 0).to_i
          },
          ok: checks.all? { |check| check[:ok] },
          checks: checks
        }
      end

      private

      def balance_map
        @balance_map ||= account.keys('balance:*').sort.to_h do |key|
          user_id = key.split(':', 2).last
          raw = account.hgetall(key)
          assets = raw.each_with_object({}) do |(field, value), acc|
            asset, bucket = field.split(':', 2)
            next unless %w[available reserved].include?(bucket)

            acc[asset] ||= { available: 0, reserved: 0 }
            acc[asset][bucket.to_sym] = value.to_i
          end
          [user_id, assets]
        end
      end

      def holds
        @holds ||= account.keys('split:hold:*').map do |key|
          account.hgetall(key).transform_keys(&:to_sym)
        end
      end

      def non_negative_balances
        offenders = balance_map.filter_map do |user_id, assets|
          assets.filter_map do |asset, snapshot|
            next if snapshot[:available] >= 0 && snapshot[:reserved] >= 0

            { user_id: user_id, asset: asset, available: snapshot[:available], reserved: snapshot[:reserved] }
          end
        end.flatten
        { name: 'non_negative_balances', ok: offenders.empty?, details: offenders }
      end

      def reserved_matches_holds
        expected = Hash.new { |hash, key| hash[key] = 0 }
        holds.each do |hold|
          next unless hold[:state] == 'HELD'

          expected[[hold[:user_id], hold[:asset]]] += hold[:remaining_amount].to_i
        end

        entries = []
        balance_map.each do |user_id, assets|
          assets.each do |asset, snapshot|
            expected_reserved = expected[[user_id, asset]] || 0
            next if expected_reserved == snapshot[:reserved]

            entries << {
              user_id: user_id,
              asset: asset,
              reserved_balance: snapshot[:reserved],
              reserved_holds: expected_reserved
            }
          end
        end
        # A held asset whose balance hash has no reserved field.
        expected.each do |(user_id, asset), amount|
          account_reserved = balance_map.dig(user_id, asset, :reserved) || 0
          next if account_reserved == amount

          entries << {
            user_id: user_id,
            asset: asset,
            reserved_balance: account_reserved,
            reserved_holds: amount
          }
        end
        { name: 'reserved_matches_holds', ok: entries.empty?, details: entries.uniq }
      end

      def ledger_post_balances
        entries = account.xrange(Keys.account_ledger, '-', '+')
        last = {}
        entries.each do |entry|
          fields = entry[1]
          key = [fields['user_id'], fields['asset']]
          last[key] = {
            available: fields['new_available'].to_i,
            reserved: fields['new_reserved'].to_i
          }
        end

        mismatches = last.filter_map do |(user_id, asset), snapshot|
          current = balance_map.dig(user_id, asset) || { available: 0, reserved: 0 }
          next if current[:available] == snapshot[:available] && current[:reserved] == snapshot[:reserved]

          {
            user_id: user_id,
            asset: asset,
            ledger_available: snapshot[:available],
            ledger_reserved: snapshot[:reserved],
            current_available: current[:available],
            current_reserved: current[:reserved]
          }
        end
        { name: 'ledger_post_balances', ok: mismatches.empty?, details: mismatches }
      end

      def settlement_uniqueness
        keys = account.keys('split:settlement:*')
        problematic = keys.filter_map do |key|
          record = account.hgetall(key)
          next if record['event_id'] && record['payload_hash']

          { key: key, missing: record['event_id'] ? 'payload_hash' : 'event_id' }
        end
        { name: 'settlement_uniqueness', ok: problematic.empty?, details: problematic, count: keys.length }
      end

      def batch_completeness
        problematic = account.keys('split:batch:*').filter_map do |key|
          record = account.hgetall(key)
          next unless record['state'] == 'COMPLETE'
          next if record['settled_count'].to_i == record['event_count'].to_i

          { key: key, settled_count: record['settled_count'], event_count: record['event_count'] }
        end
        { name: 'batch_completeness', ok: problematic.empty?, details: problematic }
      end

      def non_negative_fees
        problematic = account.keys('fees:*').filter_map do |key|
          total = account.hget(key, 'total').to_i
          next if total >= 0

          { key: key, total: total }
        end
        { name: 'non_negative_fees', ok: problematic.empty?, details: problematic }
      end

      def watermark_report(symbol)
        outbox_seq = (matching.get(Keys.outbox_seq(symbol)) || 0).to_i
        ack_seq = (matching.get(Keys.ack_seq(symbol)) || 0).to_i
        settled_seq = (account.get(Keys.settled_seq(symbol)) || 0).to_i
        recovery = (account.hget(Keys.recovery_required, symbol) || 0).to_i

        pending = outbox_seq - settled_seq
        ok = pending >= 0 && settled_seq <= outbox_seq && ack_seq <= outbox_seq && recovery.zero?
        {
          name: 'watermarks',
          ok: ok,
          details: {
            outbox_seq: outbox_seq,
            ack_seq: ack_seq,
            settled_seq: settled_seq,
            pending_events: pending,
            recovery_required: recovery
          }
        }
      end
    end
  end
end
