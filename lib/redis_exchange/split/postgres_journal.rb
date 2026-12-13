# frozen_string_literal: true

module RedisExchange
  module Split
    # Strict-profile journal backed by PostgreSQL.
    #
    # The append is durable before it returns: the connection sets
    # synchronous_commit = on and the table has a unique business identity, so a
    # retry after an ambiguous crash cannot create a second record.
    #
    # This adapter is optional. Require the `pg` gem (and add it to your bundle)
    # only when the strict durability profile is enabled.
    class PostgresJournal < Journal
      TABLE = 'split_durability_journal'

      attr_reader :connection

      def initialize(connection_string: ENV['SPLIT_JOURNAL_PG_URL'] || 'postgres:///redis_exchange_split', clock: Clock.new)
        super()
        require 'pg'
        @clock = clock
        @connection = PG.connect(connection_string)
        @connection.exec('SET synchronous_commit = on')
        @connection.exec('SET client_min_messages = warning')
        ensure_schema!
      end

      def append(kind:, business_id:, stream_id: nil, payload: nil, result: nil)
        existing = fetch(business_id)
        return existing if existing

        json_payload = payload.is_a?(String) ? payload : JSON.generate(payload || {})
        json_result = result.is_a?(String) ? result : JSON.generate(result || {})
        connection.exec_params(
          "INSERT INTO #{TABLE} (kind, business_id, stream_id, payload, result, created_at)
           VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6)
           ON CONFLICT (business_id) DO NOTHING",
          [kind.to_s, business_id.to_s, stream_id&.to_s, json_payload, json_result, @clock.now_ms]
        )
        fetch(business_id)
      end

      def fetch(business_id)
        row = connection.exec_params("SELECT * FROM #{TABLE} WHERE business_id = $1", [business_id.to_s]).first
        return nil unless row

        build_record(row)
      end

      def records_after(id = 0, limit: 1_000)
        rows = connection.exec_params(
          "SELECT * FROM #{TABLE} WHERE id > $1 ORDER BY id ASC LIMIT $2", [Integer(id), Integer(limit)]
        )
        rows.map { |row| build_record(row) }
      end

      def last_id
        connection.exec("SELECT COALESCE(MAX(id), 0) AS id FROM #{TABLE}").first['id'].to_i
      end

      def checkpoint(symbol)
        row = connection.exec_params(
          "SELECT * FROM #{TABLE} WHERE kind = 'settlement_result' AND business_id LIKE $1 ORDER BY id DESC LIMIT 1",
          ["%#{symbol}%"]
        ).first
        row && build_record(row)
      end

      def count(kind: nil)
        if kind
          connection.exec_params("SELECT COUNT(*) FROM #{TABLE} WHERE kind = $1", [kind.to_s]).first['count'].to_i
        else
          connection.exec("SELECT COUNT(*) FROM #{TABLE}").first['count'].to_i
        end
      end

      def close
        connection.close
      end

      def truncate!
        connection.exec("TRUNCATE #{TABLE} RESTART IDENTITY")
      end

      private

      def ensure_schema!
        connection.exec(<<~SQL)
          CREATE TABLE IF NOT EXISTS #{TABLE} (
            id BIGSERIAL PRIMARY KEY,
            kind TEXT NOT NULL,
            business_id TEXT NOT NULL UNIQUE,
            stream_id TEXT,
            payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            result JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at BIGINT NOT NULL
          )
        SQL
      end

      def build_record(row)
        Record.new(
          id: row['id'].to_i,
          kind: row['kind'],
          business_id: row['business_id'],
          stream_id: row['stream_id'],
          payload: row['payload'],
          result: row['result'],
          created_at: row['created_at'].to_i
        )
      end
    end
  end
end
