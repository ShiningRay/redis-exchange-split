# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Durable command/event journal interface. Redis Streams alone are not a
    # strict cross-instance journal, so strict mode requires an implementation
    # whose append is durable before the caller acknowledges success.
    class Journal
      Record = Struct.new(:kind, :business_id, :stream_id, :payload, :result, :created_at, :id, keyword_init: true)

      def append(kind:, business_id:, stream_id: nil, payload: nil, result: nil)
        raise NotImplementedError, "#{self.class} must implement #append"
      end

      def fetch(business_id)
        raise NotImplementedError, "#{self.class} must implement #fetch"
      end

      def checkpoint(_symbol)
        raise NotImplementedError, "#{self.class} must implement #checkpoint"
      end
    end

    # In-memory journal for tests and for validating the interface. It is NOT
    # durable and must never be used for the strict profile.
    class MemoryJournal < Journal
      attr_reader :records

      def initialize(clock: Clock.new)
        super()
        @records = []
        @clock = clock
        @by_business_id = {}
      end

      def append(kind:, business_id:, stream_id: nil, payload: nil, result: nil)
        existing = @by_business_id[business_id]
        return existing if existing

        record = Record.new(
          kind: kind,
          business_id: business_id,
          stream_id: stream_id,
          payload: payload,
          result: result,
          created_at: @clock.now_ms,
          id: @records.length + 1
        )
        @records << record
        @by_business_id[business_id] = record
        record
      end

      def fetch(business_id)
        @by_business_id[business_id]
      end

      def checkpoint(symbol)
        @records.select { |record| record.kind.to_s == 'match' && record.business_id.to_s.include?(symbol) }.last
      end

      def size
        @records.length
      end

      def last_id
        @records.length
      end

      def records_after(id = 0, limit: 1_000)
        @records.select { |record| record.id > Integer(id) }.first(limit)
      end

      def clear!
        @records.clear
        @by_business_id.clear
      end
    end

    # No journal configured: baseline Redis-only durability profile.
    class NullJournal < Journal
      def append(**) = nil

      def fetch(_business_id) = nil

      def checkpoint(_symbol) = nil
    end
  end
end
