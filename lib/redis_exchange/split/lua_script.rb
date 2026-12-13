# frozen_string_literal: true

require 'json'

module RedisExchange
  module Split
    # Loads the Lua scripts with SCRIPT LOAD + EVALSHA and transparently
    # reloads them on NOSCRIPT. Each Redis instance gets its own loader: the
    # matching and account domains never share a script cache.
    class LuaScript
      attr_reader :name, :source

      def initialize(name:, source:)
        @name = name
        @source = source
        @sha = nil
      end

      def sha_for(redis)
        @sha_for ||= redis.script(:load, source)
      end

      # Execute and return the raw Lua reply.
      def call(redis, keys: [], argv: [])
        sha = sha_for(redis)
        redis.evalsha(sha, keys: keys, argv: argv)
      rescue ::Redis::CommandError => e
        raise unless e.message.include?('NOSCRIPT')

        @sha = nil
        retry
      end

      # Structured scripts return a JSON envelope. This helper decodes it and
      # symbolises the top level only; nested trade lists keep string keys.
      def call_json(redis, keys: [], argv: [])
        raw = call(redis, keys: keys, argv: argv)
        return {} if raw.nil?

        JSON.parse(raw, symbolize_names: true)
      end
    end

    # Registry that owns one LuaScript per script file for one Redis instance.
    class ScriptRegistry
      SCRIPT_DIR = File.expand_path('../../../redis_scripts', __dir__)

      SCRIPT_FILES = %w[
        declare_intent.lua
        mark_intent_reserved.lua
        abort_intent.lua
        match_order.lua
        cancel_order.lua
        reserve_hold.lua
        settle_event.lua
        wallet_op.lua
        release_hold.lua
      ].freeze

      def self.script_path(name)
        File.join(SCRIPT_DIR, name)
      end

      def self.read(name)
        path = script_path(name)
        raise ConfigurationError, "missing Lua script: #{path}" unless File.file?(path)

        source = File.read(path)
        return source if name == '_common.lua'

        prelude = File.read(script_path('_common.lua'))
        "#{prelude}\n\n#{source}"
      end

      def initialize
        @scripts = {}
      end

      # @return [LuaScript]
      def fetch(name)
        @scripts[name] ||= LuaScript.new(name: name, source: self.class.read(name))
      end

      def load_all(redis)
        self.class::SCRIPT_FILES.map { |name| fetch(name).sha_for(redis) }
      end
    end
  end
end
