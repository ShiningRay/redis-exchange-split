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
        outbox_seq = (matching.get(Keys.outbox_seq(symbol)) || 0).to_i
        ack_seq = (matching.get(Keys.ack_seq(symbol)) || 0).to_i
        oldest_age_ms = oldest_unsettled_age_ms(symbol, outbox, ack_seq)

        {
          symbol: symbol,
          outbox_length: matching.xlen(outbox),
          unsettled_count: [outbox_seq - ack_seq, 0].max,
          oldest_unsettled_age_ms: oldest_age_ms,
          outbox_seq: outbox_seq,
          ack_seq: ack_seq,
          archived_seq: (matching.get(Keys.archived_seq(symbol)) || 0).to_i,
          account_settled_seq: (account.get(Keys.settled_seq(symbol)) || 0).to_i,
          pending_groups: pending_groups(outbox),
          recovery_required: (account.hget(Keys.recovery_required, symbol) || 0).to_i,
          epoch: (matching.get(Keys.epoch(symbol)) || 0).to_i
        }
      end

      private

      # Age is measured from the first entry the account side has not applied,
      # not from the oldest entry still resident in the stream.
      def oldest_unsettled_age_ms(symbol, outbox, ack_seq)
        stream_id = matching.hget(Keys.outbox_index(symbol), (ack_seq + 1).to_s)
        entries = if stream_id
                    matching.xrange(outbox, stream_id, '+', count: 1)
                  else
                    matching.xrange(outbox, '-', '+', count: 1)
                  end
        payload = entries.dig(0, 1, 'payload')
        return 0 if payload.nil?

        occurred_at = JSON.parse(payload)['occurred_at'].to_i
        [clock.now_ms - occurred_at, 0].max
      rescue JSON::ParserError
        0
      end

      def pending_groups(outbox)
        matching.xpending(outbox, 'split-settlement') || {}
      rescue ::Redis::CommandError
        {}
      end
    end
  end
end
