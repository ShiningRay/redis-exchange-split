# frozen_string_literal: true

module RedisExchange
  module Split
    # Deterministic fault injection at named protocol boundaries. Production code
    # only sees a no-op object; specs register handlers that raise to simulate a
    # process loss at a precise point.
    class FaultInjector
      POINTS = %i[
        INTENT_DECLARED
        HOLD_BEFORE_RESERVE
        HOLD_RESERVED
        INTENT_MARKED_RESERVED
        MATCH_BEFORE_COMMIT
        MATCH_COMMITTED
        OUTBOX_READ
        JOURNAL_BEFORE_APPEND
        JOURNAL_AFTER_APPEND
        SETTLEMENT_BEFORE_CALL
        SETTLEMENT_COMMITTED
        ACK_BEFORE_CALL
        ACK_COMMITTED
        RESPONSE_BEFORE_RETURN
      ].freeze

      def initialize
        @handlers = Hash.new { |hash, key| hash[key] = [] }
      end

      def on(point, &block)
        raise ConfigurationError, "unknown fault point: #{point}" unless POINTS.include?(point.to_sym)

        @handlers[point.to_sym] << block
        self
      end

      def off(point)
        @handlers.delete(point.to_sym)
      end

      def trigger(point, context = {})
        @handlers[point.to_sym].each { |handler| handler.call(context) }
      end

      def armed?(point)
        @handlers[point.to_sym].any?
      end
    end

    # No-op injector used by default.
    class NullFaultInjector
      def trigger(_point, _context = {}); end

      def on(_point, &_block)
        self
      end

      def armed?(_point)
        false
      end
    end

    # Raised by test handlers to emulate a process death at a named boundary.
    class SimulatedCrash < StandardError; end
  end
end
