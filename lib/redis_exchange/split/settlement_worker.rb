# frozen_string_literal: true

module RedisExchange
  module Split
    # Per-symbol settlement worker.
    #
    # Ordering rules:
    #   1. drain this consumer's own pending entries first;
    #   2. claim entries abandoned by dead consumers;
    #   3. read new entries only when the previous steps left nothing to do.
    #
    # ACK happens only after the account settlement committed (and, when a
    # journal is configured, after its record appended). A failed event is never
    # skipped: it stays pending and blocks the partition, because later events for
    # the same hold must not overtake it.
    class SettlementWorker
      RetryableError = Class.new(StandardError)
      FatalError = Class.new(StandardError)

      ORPHANED_ERRORS = %w[
        SETTLEMENT_PAYLOAD_MISMATCH
        EVENT_EPOCH_MISMATCH
        HOLD_NOT_FOUND
        HOLD_STATE_CONFLICT
        HOLD_AMOUNT_EXCEEDED
        BALANCE_UNDERFLOW
        SETTLEMENT_SCHEMA_ERROR
        RECOVERY_REQUIRED
      ].freeze

      attr_reader :account, :matching, :symbol, :group, :consumer, :journal, :clock,
                  :batch_size, :claim_idle_ms

      def initialize(account:, matching:, symbol:, group: 'split-settlement', consumer: 'worker-1',
                     journal: nil, clock: Clock.new, batch_size: 32,
                     claim_idle_ms: 30_000, on_error: nil)
        @account = account
        @matching = matching
        @symbol = symbol
        @group = group
        @consumer = consumer
        @journal = journal
        @clock = clock
        @batch_size = batch_size
        @claim_idle_ms = claim_idle_ms
        @on_error = on_error
      end

      def stream_key
        Keys.settlement_outbox(symbol)
      end

      def ensure_group!
        matching.xgroup(:create, stream_key, group, '0', mkstream: true)
      rescue ::Redis::CommandError => e
        raise unless e.message.include?('BUSYGROUP')
      end

      # Process available work and return a small statistics hash.
      # @param max_batches [Integer] safety bound for one call
      def run_until_idle(max_batches: 100)
        ensure_group!
        stats = { processed: 0, acked: 0, failed: 0, batches: 0 }
        max_batches.times do
          entries = fetch_own_pending
          entries = claim_abandoned if entries.empty?
          entries = fetch_new if entries.empty?
          break if entries.empty?

          stats[:batches] += 1
          entries.each do |id, fields|
            outcome = process_entry(id, fields)
            case outcome
            when :ok
              stats[:processed] += 1
              stats[:acked] += 1
            when :duplicate
              stats[:processed] += 1
              stats[:acked] += 1
            else
              stats[:failed] += 1
              return stats
            end
          end
        end
        stats
      end

      # Process exactly one delivery. Used by specs to inject a specific event.
      # @return [Symbol] :ok, :duplicate, :retry, :fatal
      def process_entry(entry_id, fields)
        payload = fields['payload']
        raise FatalError, 'outbox entry without payload' if payload.nil? || payload.empty?

        result = settlement_service.settle(payload)
        if result[:ok] == false
          handle_business_error(result, entry_id)
          return result[:error].to_s == 'SETTLEMENT_PAYLOAD_MISMATCH' ? :fatal : :retry
        end

        finalize_commit(entry_id, result, payload)
      rescue ::Redis::CommandError => e
        raise if e.message.include?('BUSYGROUP')

        @on_error&.call(:transport, e.message, entry_id)
        :retry
      end

      def settlement_service
        @settlement_service ||= SettlementService.new(redis: account, scripts: account_scripts, clock: clock)
      end

      private

      def account_scripts
        @account_scripts ||= ScriptRegistry.new
      end

      def fetch_own_pending
        reply = matching.xreadgroup(group, consumer, [stream_key], ['0'], count: batch_size)
        flatten(reply)
      end

      def claim_abandoned
        result = matching.xautoclaim(stream_key, group, consumer, claim_idle_ms, '0-0', count: batch_size)
        entries = result['entries'] || []
        entries.map { |id, fields| [id, fields] }
      rescue ::Redis::CommandError
        # XAUTOCLAIM is unavailable on very old servers; pending-first still works.
        []
      end

      def fetch_new
        reply = matching.xreadgroup(group, consumer, [stream_key], ['>'], count: batch_size)
        flatten(reply)
      end

      def flatten(reply)
        return [] if reply.nil?

        entries = reply[stream_key] || []
        entries.map { |id, fields| [id, fields] }
      end

      def finalize_commit(entry_id, result, payload)
        event_seq = Integer(result[:event_seq])
        persist_journal(entry_id, payload, result)
        matching.xack(stream_key, group, entry_id)
        advance_ack_watermark(event_seq)
        result[:replayed] ? :duplicate : :ok
      end

      def persist_journal(entry_id, payload, result)
        return unless journal

        journal.append(
          kind: 'settlement',
          business_id: result[:event_id],
          stream_id: entry_id,
          payload: payload,
          result: result
        )
      end

      def advance_ack_watermark(event_seq)
        current = (matching.get(Keys.ack_seq(symbol)) || 0).to_i
        matching.set(Keys.ack_seq(symbol), event_seq) if event_seq > current
      end

      def handle_business_error(result, entry_id)
        code = result[:error].to_s
        if ORPHANED_ERRORS.include?(code)
          settlement_service.mark_recovery_required(
            symbol: symbol,
            reason: code,
            event_id: result[:event_id]
          )
        end
        @on_error&.call(code, result, entry_id)
      end
    end
  end
end
