# frozen_string_literal: true

module RedisExchange
  module Split
    # Minimal stream consumer factory used by public consumers.
    #
    # `trade_consumer` reads the account-side settled projection so downstream
    # users never observe a match whose financial effect is still pending.
    class StreamConsumer
      attr_reader :redis, :stream, :group, :consumer, :batch_size, :block_ms

      def initialize(redis:, stream:, group:, consumer:, batch_size: 100, block_ms: 1_000)
        @redis = redis
        @stream = stream
        @group = group
        @consumer = consumer
        @batch_size = batch_size
        @block_ms = block_ms
      end

      def ensure_group!(start: '0')
        redis.xgroup(:create, stream, group, start, mkstream: true)
      rescue ::Redis::CommandError => e
        raise unless e.message.include?('BUSYGROUP')
      end

      # Read new entries and yield [id, fields] pairs.
      def each
        ensure_group!
        loop do
          reply = redis.xreadgroup(group, consumer, [stream], ['>'], count: batch_size, block: block_ms)
          break if reply.nil?

          entries = reply[stream] || []
          break if entries.empty?

          entries.each { |id, fields| yield(id, fields) }
        end
      end

      # Read at most `count` entries.
      def read(count: batch_size)
        ensure_group!
        reply = redis.xreadgroup(group, consumer, [stream], ['>'], count: count, block: block_ms)
        return [] if reply.nil?

        reply[stream] || []
      end

      def ack(id)
        redis.xack(stream, group, id)
      end
    end
  end
end
