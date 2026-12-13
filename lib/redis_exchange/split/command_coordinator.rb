# frozen_string_literal: true

module RedisExchange
  module Split
    # Drives the submit protocol:
    #
    #   declare intent -> reserve hold -> mark reserved -> match -> settlement wait
    #
    # Every step is idempotent under (order_id, request_hash), so a retry after an
    # ambiguous crash resumes the same intent instead of creating a second order.
    class CommandCoordinator
      NUMERIC_FIELDS = %w[
        requested_quantity executed_quantity remaining_quantity price_limit
        taker_quote_spent taker_quote_received taker_base_received taker_base_sold
        taker_fee_paid maker_fee_charged hold_remaining event_count released_amount
      ].freeze

      attr_reader :matching, :reservation, :settlement, :configuration, :clock,
                  :settlement_mode, :settlement_timeout_ms, :poll_interval_ms, :fault_injector,
                  :journal, :strict_journal

      def initialize(matching:, reservation:, settlement:, configuration:, clock:,
                     settlement_mode: :sync, settlement_timeout_ms: 2_000,
                     poll_interval_ms: 10, fault_injector: NullFaultInjector.new,
                     journal: nil, strict_journal: false)
        @matching = matching
        @reservation = reservation
        @settlement = settlement
        @configuration = configuration
        @clock = clock
        @settlement_mode = settlement_mode
        @settlement_timeout_ms = settlement_timeout_ms
        @poll_interval_ms = poll_interval_ms
        @fault_injector = fault_injector
        @journal = journal
        @strict_journal = strict_journal
        raise ConfigurationError, 'strict journaling requires a journal' if @strict_journal && @journal.nil?
      end

      def submit(request)
        timestamp = clock.now_ms
        declared = matching.declare_intent(request, timestamp_ms: timestamp)
        return normalize_error(declared) if declared[:ok] == false

        return finalize_replay(declared, request) if %w[MATCHED ABORTED].include?(declared[:state].to_s)

        journaled = record_journal(:intent, "intent:#{request.order_id}",
                                   request: request.to_h, declared_state: declared[:state])
        return journal_failure(request) if journaled == :failed

        hold = reserve(declared, request, timestamp)
        return hold[:error] if hold && hold[:error]

        journaled = record_journal(:hold, "hold:#{request.order_id}",
                                   asset: hold[:asset], reserved_amount: hold[:reserved_amount])
        return journal_failure(request) if journaled == :failed

        marked = mark_reserved(declared, request, hold, timestamp)
        return marked if marked.is_a?(Hash) && marked[:error]

        match = match(request, timestamp)
        if match[:ok] == false
          return normalize_error(match).merge(settlement_status: 'RECOVERY_REQUIRED') if match[:ambiguous]

          return abort_after_rejection(match, request, hold, timestamp)
        end

        fault_injector.trigger(:MATCH_COMMITTED, order_id: request.order_id)
        journaled = record_journal(:match, "match:#{match[:batch_id]}",
                                   order_id: request.order_id, batch_id: match[:batch_id],
                                   result: result_payload(match),
                                   events: batch_event_payloads(request.symbol, match))
        return journal_failure(request) if journaled == :failed

        finalize_success(match)
      end

      def cancel(order_id:, user_id:, symbol:, cancel_hash:)
        timestamp = clock.now_ms
        journaled = record_journal(:cancel_intent, "cancel:#{order_id}", user_id: user_id, symbol: symbol)
        return { ok: false, error: Errors::RECOVERY_REQUIRED, reason: 'journal_unavailable', order_id: order_id } if journaled == :failed

        result = matching.cancel(
          order_id: order_id,
          user_id: user_id,
          symbol: symbol,
          cancel_hash: cancel_hash,
          timestamp_ms: timestamp
        )
        return normalize_error(result) if result[:ok] == false

        finalize_success(result)
      end

      private

      def reserve(declared, request, timestamp)
        hold = reservation.hold(request.order_id)
        return existing_hold_result(hold) if hold

        fault_injector.trigger(:HOLD_BEFORE_RESERVE, order_id: request.order_id)
        config = configuration.market_config(request.symbol) || {}
        begin
          result = reservation.reserve(
            order_id: request.order_id,
            user_id: request.user_id,
            symbol: request.symbol,
            side: request.side,
            order_type: request.order_type,
            asset: declared[:reserved_asset],
            amount: declared[:reserved_amount],
            request_hash: request.request_hash,
            config_version: config[:config_version] || 0,
            timestamp_ms: timestamp
          )
        rescue ::Redis::CommandError => e
          return recovery_hold_failure(e, request)
        end

        if result[:ok] == false
          code = result[:error].to_s
          abort_without_release(request, code, timestamp)
          error = normalize_error(result)
          error[:settlement_status] = 'NOT_REQUIRED'
          return { error: error }
        end

        fault_injector.trigger(:HOLD_RESERVED, order_id: request.order_id)
        result.merge(fresh: true, amount: declared[:reserved_amount], asset: declared[:reserved_asset])
      end

      def existing_hold_result(hold)
        {
          ok: true,
          order_id: hold[:order_id],
          asset: hold[:asset],
          reserved_amount: hold[:original_amount].to_s,
          hold_seq: hold[:last_hold_seq],
          remaining_amount: hold[:remaining_amount].to_s,
          fresh: false
        }
      end

      def mark_reserved(declared, request, hold, timestamp)
        return nil if declared[:state].to_s == 'RESERVED'

        result = matching.mark_reserved(
          order_id: request.order_id,
          symbol: request.symbol,
          request_hash: request.request_hash,
          hold_seq: hold[:hold_seq] || 0,
          reserved_asset: declared[:reserved_asset],
          reserved_amount: declared[:reserved_amount],
          timestamp_ms: timestamp
        )
        if result[:ok] == false
          abort_with_release(request, hold, result[:error].to_s, timestamp)
          return normalize_error(result)
        end
        fault_injector.trigger(:INTENT_MARKED_RESERVED, order_id: request.order_id)
        nil
      end

      def match(request, timestamp)
        fault_injector.trigger(:MATCH_BEFORE_COMMIT, order_id: request.order_id)
        matching.match(request, timestamp_ms: timestamp)
      rescue ::Redis::CommandError
        # The match script may or may not have committed. The persistent intent
        # state is the authority on retry, so report an ambiguous error instead of
        # releasing the hold locally.
        { ok: false, error: Errors::RECOVERY_REQUIRED, ambiguous: true, order_id: request.order_id }
      end

      def abort_after_rejection(match, request, hold, timestamp)
        result = matching.abort(
          order_id: request.order_id,
          symbol: request.symbol,
          request_hash: request.request_hash,
          user_id: request.user_id,
          reason: match[:error].to_s,
          release_asset: hold[:asset],
          release_amount: hold[:reserved_amount].to_i,
          timestamp_ms: timestamp
        )
        error = normalize_error(match)
        error[:settlement_status] = result[:ok] && result[:event_count].to_i.positive? ? 'PENDING_SETTLEMENT' : 'NOT_REQUIRED'
        error[:batch_id] = result[:batch_id] if result[:ok]
        error
      end

      def abort_without_release(request, code, timestamp)
        matching.abort(
          order_id: request.order_id,
          symbol: request.symbol,
          request_hash: request.request_hash,
          user_id: request.user_id,
          reason: code,
          release_asset: nil,
          release_amount: 0,
          timestamp_ms: timestamp
        )
      rescue ::Redis::CommandError
        nil
      end

      def abort_with_release(request, hold, code, timestamp)
        matching.abort(
          order_id: request.order_id,
          symbol: request.symbol,
          request_hash: request.request_hash,
          user_id: request.user_id,
          reason: code,
          release_asset: hold[:asset],
          release_amount: hold[:reserved_amount].to_i,
          timestamp_ms: timestamp
        )
      rescue ::Redis::CommandError
        nil
      end

      def finalize_replay(declared, request)
        if declared[:state].to_s == 'ABORTED'
          return {
            ok: false,
            error: declared[:abort_reason].to_s.empty? ? Errors::INTENT_STATE_CONFLICT : declared[:abort_reason].to_s,
            order_id: request.order_id,
            state: 'ABORTED',
            settlement_status: 'NOT_REQUIRED'
          }
        end

        result = declared[:match_result]
        result = result ? JSON.parse(result, symbolize_names: true) : {}
        finalize_success(result)
      end

      def finalize_success(result)
        response = normalize_result(result)
        response[:settlement_status] = await_settlement(response[:batch_id])
        journaled = record_journal(
          :settlement_result,
          "settlement:#{response[:order_id]}:#{response[:batch_id]}",
          settlement_status: response[:settlement_status],
          result: result_payload(response)
        )
        return journal_failure(response) if journaled == :failed

        response
      end

      def await_settlement(batch_id)
        return 'NOT_REQUIRED' if batch_id.nil? || batch_id.to_s.empty?

        return settlement.batch_state(batch_id) == 'COMPLETE' ? 'SETTLED' : 'PENDING_SETTLEMENT' unless settlement_mode == :sync

        deadline = clock.deadline_after(settlement_timeout_ms)
        loop do
          state = settlement.batch_state(batch_id)
          return 'SETTLED' if state == 'COMPLETE'

          recovery = recovery_required_for_batch?(batch_id)
          return 'RECOVERY_REQUIRED' if recovery

          return 'PENDING_SETTLEMENT' if clock.expired?(deadline)

          sleep(poll_interval_ms / 1000.0)
        end
      end

      def recovery_required_for_batch?(batch_id)
        order_id = settlement.redis.hget(Keys.batch(batch_id), 'order_id')
        return false if order_id.nil? || order_id.empty?

        settlement.order_settlement(order_id)&.dig(:state) == 'RECOVERY_REQUIRED'
      end

      def normalize_result(result)
        result = result.transform_keys(&:to_sym)
        NUMERIC_FIELDS.each do |field|
          key = field.to_sym
          value = result[key]
          result[key] = Integer(value) if value.is_a?(String) && value.match?(/\A-?\d+\z/)
        end
        result
      end

      def normalize_error(result)
        result.transform_keys(&:to_sym)
      end

      # Strict profile: a durable journal append precedes the action it protects
      # (intent) and follows the commits it records (hold, match, settlement).
      def record_journal(kind, business_id, payload)
        return :disabled unless strict_journal

        fault_injector.trigger(:JOURNAL_BEFORE_APPEND, kind: kind, business_id: business_id)
        journal.append(kind: kind, business_id: business_id, payload: payload)
        fault_injector.trigger(:JOURNAL_AFTER_APPEND, kind: kind, business_id: business_id)
        :ok
      rescue StandardError
        :failed
      end

      def journal_failure(request)
        order_id = request.is_a?(Hash) ? request[:order_id] : request.order_id
        {
          ok: false,
          error: Errors::RECOVERY_REQUIRED,
          reason: 'journal_unavailable',
          order_id: order_id,
          settlement_status: 'RECOVERY_REQUIRED'
        }
      end

      def result_payload(result)
        result.reject { |_key, value| value.is_a?(Array) }
      end

      # Strict mode journals the complete outbox batch so recovery can restore a
      # lost stream without inventing new events or re-running matching.
      def batch_event_payloads(symbol, match)
        event_count = match[:event_count].to_i
        return [] if event_count <= 0

        last_seq = (matching.redis.get(Keys.outbox_seq(symbol)) || 0).to_i
        ((last_seq - event_count + 1)..last_seq).filter_map do |seq|
          stream_id = matching.redis.hget(Keys.outbox_index(symbol), seq.to_s)
          next unless stream_id

          fields = matching.redis.xrange(Keys.settlement_outbox(symbol), stream_id, stream_id)
          fields.dig(0, 1, 'payload')
        end
      end

      def recovery_hold_failure(error, request)
        {
          error: { ok: false, error: Errors::RECOVERY_REQUIRED, order_id: request.order_id, details: error.message }
        }
      end
    end
  end
end
