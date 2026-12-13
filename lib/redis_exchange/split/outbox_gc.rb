# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Removes outbox entries only after they are both acknowledged by the account
    # worker and archived outside Redis. Length pressure is never a reason to
    # delete an unsettled entry.
    class OutboxGC
      attr_reader :matching, :symbol

      def initialize(matching:, symbol:)
        @matching = matching
        @symbol = symbol
      end

      def ack_seq
        (matching.get(Keys.ack_seq(symbol)) || 0).to_i
      end

      def archived_seq
        (matching.get(Keys.archived_seq(symbol)) || 0).to_i
      end

      # Declare that entries up to `seq` are durably archived. The watermark is
      # monotonic: it never moves backwards on retry.
      def archive_up_to!(seq)
        seq = Integer(seq)
        current = archived_seq
        raise ConfigurationError, 'archived watermark must advance' if seq < current

        matching.set(Keys.archived_seq(symbol), seq)
        seq
      end

      # Delete entries at or below the minimum of the two watermarks.
      # @return [Integer] number of stream entries removed
      def sweep!
        eligible = [ack_seq, archived_seq].min
        return 0 if eligible <= 0

        removed = 0
        index = matching.hgetall(Keys.outbox_index(symbol))
        index.each do |seq_field, stream_id|
          seq = Integer(seq_field)
          next if seq > eligible

          matching.xdel(Keys.settlement_outbox(symbol), stream_id)
          matching.hdel(Keys.outbox_index(symbol), seq_field)
          removed += 1
        end
        removed
      end

      def pending_entries
        eligible = [ack_seq, archived_seq].min
        index = matching.hgetall(Keys.outbox_index(symbol))
        index.count { |seq_field, _| Integer(seq_field) > eligible }
      end
    end

    # Observability required by docs/failure-matrix.md.
    class Metrics
      attr_reader :matching, :account, :clock

      def initialize(matching:, account:, clock:)
        @matching = matching
        @account = account
        @clock = clock
      end

      def snapshot(symbol)
        outbox = Keys.settlement_outbox(symbol)
        first_entries = matching.xrange(outbox, '-', '+', count: 1)
        oldest_occurred_at = first_entries.dig(0, 1, 'payload')
        oldest_age_ms = oldest_occurred_at ? clock.now_ms - JSON.parse(oldest_occurred_at)['occurred_at'].to_i : 0

        {
          symbol: symbol,
          outbox_length: matching.xlen(outbox),
          oldest_unsettled_age_ms: oldest_age_ms,
          outbox_seq: (matching.get(Keys.outbox_seq(symbol)) || 0).to_i,
          ack_seq: (matching.get(Keys.ack_seq(symbol)) || 0).to_i,
          archived_seq: (matching.get(Keys.archived_seq(symbol)) || 0).to_i,
          account_settled_seq: (account.get(Keys.settled_seq(symbol)) || 0).to_i,
          pending_groups: matching.xpending(outbox, 'split-settlement') || {},
          recovery_required: (account.hget(Keys.recovery_required, symbol) || 0).to_i,
          epoch: (matching.get(Keys.epoch(symbol)) || 0).to_i
        }
      end
    end
  end
end
