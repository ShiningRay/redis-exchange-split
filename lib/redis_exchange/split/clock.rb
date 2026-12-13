# frozen_string_literal: true

module RedisExchange
  module Split
    # Wall clock (milliseconds since epoch) plus a monotonic deadline clock.
    # Tests inject a fake to make timestamps and timeouts deterministic.
    class Clock
      def now_ms
        (::Time.now.to_f * 1000).floor
      end

      def monotonic_now
        ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      end

      def deadline_after(timeout_ms)
        monotonic_now + (timeout_ms / 1000.0)
      end

      def expired?(deadline)
        monotonic_now >= deadline
      end
    end

    # Deterministic clock for specs.
    class ManualClock
      attr_reader :monotonic_now

      def initialize(now_ms: 1_700_000_000_000, monotonic_now: 0.0)
        @now_ms = now_ms
        @monotonic_now = monotonic_now
      end

      def now_ms
        @now_ms
      end

      def monotonic_now
        @monotonic_now
      end

      def advance_ms(amount)
        @now_ms += amount
        @monotonic_now += amount / 1000.0
      end

      def deadline_after(timeout_ms)
        @monotonic_now + (timeout_ms / 1000.0)
      end

      def expired?(deadline)
        @monotonic_now >= deadline
      end
    end
  end
end
