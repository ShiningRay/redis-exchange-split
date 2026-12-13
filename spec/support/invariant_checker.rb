# frozen_string_literal: true

module SplitSpec
  # Independently re-checks the invariants from docs/failure-matrix.md rather
  # than trusting the engine's own report.
  module InvariantChecker
    module_function

    def check(client, symbol)
      errors = []
      report = client.reconcile(symbol)
      errors << "reconciliation failed: #{report[:checks].reject { |c| c[:ok] }.map { |c| c[:name] }}" unless report[:ok]

      balances = scan_balances(client.account)
      balances.each do |user_id, assets|
        assets.each do |asset, snapshot|
          if snapshot[:available].negative? || snapshot[:reserved].negative?
            errors << "negative balance #{user_id}/#{asset}: #{snapshot.inspect}"
          end
        end
      end

      hold_totals = Hash.new(0)
      client.account.keys('split:hold:*').each do |key|
        hold = client.account.hgetall(key)
        next unless hold['state'] == 'HELD'

        hold_totals[[hold['user_id'], hold['asset']]] += hold['remaining_amount'].to_i
      end
      hold_totals.each do |(user_id, asset), total|
        reserved = balances.dig(user_id, asset, :reserved) || 0
        errors << "reserved mismatch #{user_id}/#{asset}: balance=#{reserved} holds=#{total}" unless reserved == total
      end

      outbox = client.matching.xrange(RedisExchange::Split::Keys.settlement_outbox(symbol), '-', '+')
      event_ids = outbox.map { |_id, fields| JSON.parse(fields['payload'])['event_id'] }
      unless event_ids.uniq.length == event_ids.length
        errors << "duplicate event ids in outbox: #{event_ids.tally.select do |_k, v|
          v > 1
        end.keys}"
      end
      if outbox.empty? && client.matching.get(RedisExchange::Split::Keys.outbox_seq(symbol)).to_i.positive?
        errors << 'outbox is empty but sequence advanced'
      end

      outbox_seq = client.matching.get(RedisExchange::Split::Keys.outbox_seq(symbol)).to_i
      ack_seq = client.matching.get(RedisExchange::Split::Keys.ack_seq(symbol)).to_i
      settled_seq = client.account.get(RedisExchange::Split::Keys.settled_seq(symbol)).to_i
      errors << "ack #{ack_seq} ahead of outbox #{outbox_seq}" if ack_seq > outbox_seq
      errors << "settled #{settled_seq} ahead of outbox #{outbox_seq}" if settled_seq > outbox_seq

      { ok: errors.empty?, errors: errors, report: report }
    end

    def scan_balances(account)
      account.keys('balance:*').sort.to_h do |key|
        user_id = key.split(':', 2).last
        assets = account.hgetall(key).each_with_object({}) do |(field, value), acc|
          asset, bucket = field.split(':', 2)
          next unless %w[available reserved].include?(bucket)

          acc[asset] ||= { available: 0, reserved: 0 }
          acc[asset][bucket.to_sym] = value.to_i
        end
        [user_id, assets]
      end
    end
  end
end
