# frozen_string_literal: true

module SplitSpec
  # Loads the original single-Redis engine from a sibling checkout for
  # differential tests. The sibling is a test-only dependency; the split gem
  # never requires it at runtime.
  module LegacyEngine
    DEFAULT_PATH = File.expand_path('../../../redis-exchange', __dir__)

    module_function

    def path
      ENV['REDIS_EXCHANGE_PATH'] || DEFAULT_PATH
    end

    def available?
      File.file?(File.join(path, 'lib', 'redis_exchange.rb'))
    end

    def load!
      raise "legacy redis-exchange checkout not found at #{path}; set REDIS_EXCHANGE_PATH" unless available?

      lib = File.join(path, 'lib')
      $LOAD_PATH.unshift(lib) unless $LOAD_PATH.include?(lib)
      require 'redis_exchange'
      nil
    end

    def client
      load!
      RedisExchange::Client.new(redis: Redis.new(url: 'redis://127.0.0.1:6379/13'))
    end
  end
end
