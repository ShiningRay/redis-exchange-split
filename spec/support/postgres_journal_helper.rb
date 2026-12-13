# frozen_string_literal: true

require 'uri'

module SplitSpec
  # Creates the strict-journal test database once per run. The default is a local
  # throwaway database; set SPLIT_TEST_PG_URL to point at a disposable instance.
  module PostgresJournalHelper
    DEFAULT_URL = 'postgres:///redis_exchange_split_test'

    module_function

    def database_url
      ENV['SPLIT_TEST_PG_URL'] || DEFAULT_URL
    end

    def prepare!
      require 'pg'
      PG.connect(database_url).close
    rescue PG::ConnectionBad => e
      raise unless e.message.include?('does not exist') || e.message.include?('database "redis_exchange_split_test" does not exist')

      admin_url = database_url.sub(%r{/[^/]+\z}, '/postgres')
      admin = PG.connect(admin_url)
      admin.exec('CREATE DATABASE redis_exchange_split_test')
    ensure
      admin&.close
    end

    def journal
      RedisExchange::Split::PostgresJournal.new(connection_string: database_url)
    end
  end

  # Journal double that fails a chosen record kind, to rehearse crash windows.
  class FailingJournal < RedisExchange::Split::MemoryJournal
    def initialize(fail_on:, **)
      super(**)
      @fail_on = Array(fail_on).map(&:to_sym)
    end

    def append(kind:, **options)
      raise IOError, 'journal unavailable' if @fail_on.include?(kind.to_sym)

      super
    end
  end
end
