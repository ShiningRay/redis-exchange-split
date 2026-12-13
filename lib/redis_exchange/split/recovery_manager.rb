# frozen_string_literal: true

module RedisExchange
  module Split
    # Arbitrates unknown intents, orphaned holds, matched-but-unsent batches, and
    # stale epochs. The rule is always the same: prove the state from persistent
    # evidence, or halt in RECOVERY_REQUIRED. Timeouts alone release nothing.
    class RecoveryManager
      attr_reader :matching, :account, :matching_engine, :reservation, :settlement,
                  :configuration, :clock, :journal

      def initialize(matching:, account:, matching_engine:, reservation:,
                     settlement:, configuration:, clock:, journal: nil)
        @matching = matching
        @account = account
        @matching_engine = matching_engine
        @reservation = reservation
        @settlement = settlement
        @configuration = configuration
        @clock = clock
        @journal = journal
        @account_scripts = ScriptRegistry.new
      end

      # Read-only diagnosis of one order id.
      def inspect_order(order_id)
        intent = matching_engine.intent(order_id)
        hold = reservation.hold(order_id)
        live_order = matching_engine.order(order_id)
        settlement_state = @settlement.order_settlement(order_id)
        batch_id = intent && intent[:batch_id]

        diagnosis = {
          order_id: order_id,
          symbol: (intent && intent[:symbol]) || (hold && hold[:symbol]),
          intent_state: intent && intent[:state],
          hold_state: hold && hold[:state],
          hold_remaining: hold && hold[:remaining_amount],
          order_status: live_order && live_order[:status],
          settlement_state: settlement_state && settlement_state[:state],
          batch_id: batch_id,
          batch: batch_id ? @settlement.batch(batch_id) : nil,
          journal_match: batch_id ? !journal&.fetch("match:#{batch_id}").nil? : false,
          outbox_evidence: batch_id ? outbox_evidence?(symbol: (intent && intent[:symbol]) || (hold && hold[:symbol])) : false
        }
        diagnosis[:action] = decide(diagnosis, intent)
        diagnosis
      end

      # Resume or release one order id, returning the resulting action.
      def recover_order(order_id)
        diagnosis = inspect_order(order_id)
        case diagnosis[:action]
        when :noop
          { ok: true, action: :noop, diagnosis: diagnosis }
        when :release_orphan_hold
          release_orphan_hold(order_id, diagnosis)
        when :resume_match
          resume_match(order_id, diagnosis)
        when :resume_submit
          resume_submit(order_id, diagnosis)
        when :drain_settlement
          { ok: true, action: :drain_settlement, diagnosis: diagnosis }
        when :restore_outbox
          restore_outbox_from_journal(diagnosis)
        else
          halt(diagnosis, diagnosis[:reason] || 'insufficient_evidence')
        end
      end

      # Drain one symbol and report whether the two domains agree.
      def recover_symbol(symbol, worker:)
        stats = worker.respond_to?(:run_until_idle) ? worker.run_until_idle : worker
        report = reconcile_watermarks(symbol)
        report[:worker] = stats
        report
      end

      def reconcile_watermarks(symbol)
        outbox_seq = (matching.get(Keys.outbox_seq(symbol)) || 0).to_i
        ack_seq = (matching.get(Keys.ack_seq(symbol)) || 0).to_i
        settled_seq = settlement.settled_seq(symbol)
        recovery_count = settlement.recovery_required_count(symbol)
        {
          symbol: symbol,
          outbox_seq: outbox_seq,
          ack_seq: ack_seq,
          settled_seq: settled_seq,
          coherent: outbox_seq == ack_seq && outbox_seq == settled_seq && recovery_count.zero?,
          recovery_required: recovery_count,
          epoch: configuration.epoch(symbol),
          account_epoch: configuration.account_epoch(symbol)
        }
      end

      # Fence every writer of the previous epoch. Callers must drain first.
      def fence!(symbol)
        result = configuration.bump_epoch(symbol)
        journal&.append(
          kind: 'epoch',
          business_id: "epoch:#{symbol}:#{result[:epoch]}",
          payload: { symbol: symbol, epoch: result[:epoch] }
        )
        result
      end

      # Refuse to replay an older checkpoint over a newer account state. The
      # caller passes a journal business id; the checkpoint watermark comes from
      # the recorded settlement event or its match batch.
      def replay_decision(symbol, business_id:)
        record = journal&.fetch(business_id)
        return { ok: false, reason: 'journal_record_missing' } unless record

        checkpoint_seq = checkpoint_event_seq(record)
        return { ok: false, reason: 'checkpoint_has_no_watermark' } unless checkpoint_seq

        account_seq = settlement.settled_seq(symbol)
        allowed = account_seq <= checkpoint_seq
        {
          ok: allowed,
          reason: allowed ? nil : 'replay_targets_newer_account_state',
          account_settled_seq: account_seq,
          checkpoint_event_seq: checkpoint_seq
        }
      end

      private

      def decide(diagnosis, intent)
        state = diagnosis[:intent_state]
        hold_state = diagnosis[:hold_state]
        remaining = diagnosis[:hold_remaining]

        if intent.nil?
          return :noop if hold_state.nil?

          diagnosis[:reason] = 'hold_without_intent'
          return :halt_with_reason
        end

        case state
        when 'MATCHED'
          return :drain_settlement if intent[:migrated].to_s == '1'

          unless diagnosis[:batch_id]
            diagnosis[:reason] = 'matched_without_batch_evidence'
            return :halt_with_reason
          end
          if !diagnosis[:outbox_evidence] && !diagnosis[:journal_match]
            diagnosis[:reason] = 'matched_without_outbox_evidence'
            return :halt_with_reason
          end
          return :restore_outbox if !diagnosis[:outbox_evidence] && diagnosis[:journal_match]

          :drain_settlement
        when 'ABORTED'
          return :noop if hold_state.nil? || remaining.to_i.zero?
          return :release_orphan_hold if hold_state == 'HELD'

          diagnosis[:reason] = 'aborted_hold_not_held'
          :halt_with_reason
        when 'DECLARED'
          return :resume_submit if hold_state.nil?
          return :resume_match if hold_state == 'HELD'

          diagnosis[:reason] = 'declared_hold_not_held'
          :halt_with_reason
        when 'RESERVED'
          unless hold_state == 'HELD'
            diagnosis[:reason] = 'reserved_without_hold'
            return :halt_with_reason
          end

          :resume_match
        else
          diagnosis[:reason] = 'unknown_intent_state'
          :halt_with_reason
        end
      end

      def release_orphan_hold(order_id, diagnosis)
        hold = reservation.hold(order_id)
        result = @account_scripts.fetch('release_hold.lua').call_json(
          account,
          keys: [
            Keys.hold(order_id),
            Keys.balance(hold[:user_id]),
            Keys.ledger_seq(hold[:user_id], hold[:asset]),
            Keys.account_ledger,
            Keys.order_settlement(order_id)
          ],
          argv: [order_id, hold[:user_id], hold[:asset], '0', 'ABORTED_ORPHAN', clock.now_ms.to_s]
        )
        return halt(diagnosis, result[:error].to_s) unless result[:ok]

        { ok: true, action: :release_orphan_hold, released_amount: result[:released_amount], diagnosis: diagnosis }
      end

      def resume_match(order_id, diagnosis)
        intent = matching_engine.intent(order_id)
        request = request_from_intent(intent)
        return halt(diagnosis, 'intent_fields_missing') if request.nil?
        return halt(diagnosis, 'request_hash_mismatch') unless request.request_hash == intent[:request_hash]

        hold = reservation.hold(order_id)
        unless intent[:state] == 'RESERVED'
          marked = matching_engine.mark_reserved(
            order_id: order_id,
            symbol: request.symbol,
            request_hash: request.request_hash,
            hold_seq: hold[:last_hold_seq] || 0,
            reserved_asset: hold[:asset],
            reserved_amount: hold[:original_amount],
            timestamp_ms: clock.now_ms
          )
          return halt(diagnosis, marked[:error].to_s) unless marked[:ok]
        end

        result = matching_engine.match(request, timestamp_ms: clock.now_ms)
        return halt(diagnosis, result[:error].to_s) unless result[:ok]

        { ok: true, action: :resume_match, match: result, diagnosis: diagnosis }
      end

      def resume_submit(order_id, diagnosis)
        intent = matching_engine.intent(order_id)
        request = request_from_intent(intent)
        return halt(diagnosis, 'intent_fields_missing') if request.nil?
        return halt(diagnosis, 'request_hash_mismatch') unless request.request_hash == intent[:request_hash]

        coordinator = CommandCoordinator.new(
          matching: matching_engine,
          reservation: reservation,
          settlement: settlement,
          configuration: configuration,
          clock: clock,
          settlement_mode: :async
        )
        { ok: true, action: :resume_submit, result: coordinator.submit(request), diagnosis: diagnosis }
      end

      def request_from_intent(intent)
        return nil unless intent

        order_type = intent[:order_type].to_s
        price = intent[:price].to_i
        OrderRequest.new(
          symbol: intent[:symbol],
          side: intent[:side],
          order_type: order_type,
          order_id: intent[:order_id],
          user_id: intent[:user_id],
          quantity: intent[:quantity].to_i,
          price_limit: order_type == 'LIMIT' ? price : 0,
          price_cap: order_type == 'MARKET' ? price : 0
        )
      rescue StandardError
        nil
      end

      def outbox_evidence?(symbol:)
        return false if symbol.nil? || symbol.empty?

        matching.xlen(Keys.settlement_outbox(symbol)).positive? ||
          matching.hlen(Keys.outbox_index(symbol)).positive?
      end

      # Restore a lost outbox stream from the strict journal. This never invents
      # business identifiers: event ids and payloads come from the journal record.
      def restore_outbox_from_journal(diagnosis)
        symbol = diagnosis[:symbol]
        record = journal&.fetch("match:#{diagnosis[:batch_id]}")
        return halt(diagnosis, 'journal_match_record_missing') unless record

        payload = parse_journal_payload(record.payload)
        raw_events = payload['events'] || payload[:events] || []
        events = raw_events.map { |event| event.is_a?(String) ? JSON.parse(event) : event }
        return halt(diagnosis, 'journal_match_has_no_events') if events.empty?

        first_seq = events.map { |event| event['event_seq'].to_i }.min
        account_seq = settlement.settled_seq(symbol)
        return halt(diagnosis, 'replay_targets_newer_account_state') if account_seq >= first_seq

        restored = 0
        events.each do |event|
          seq = event['event_seq'].to_s
          next if matching.hexists(Keys.outbox_index(symbol), seq)

          stream_id = matching.xadd(Keys.settlement_outbox(symbol), { 'payload' => JSON.generate(event) })
          matching.hset(Keys.outbox_index(symbol), seq, stream_id)
          restored += 1
        end
        max_seq = events.map { |event| event['event_seq'].to_i }.max
        matching.set(Keys.outbox_seq(symbol), max_seq) if max_seq > matching.get(Keys.outbox_seq(symbol)).to_i
        { ok: true, action: :restore_outbox, restored: restored, diagnosis: diagnosis }
      end

      def parse_journal_payload(payload)
        payload.is_a?(String) ? JSON.parse(payload) : (payload || {})
      rescue JSON::ParserError
        {}
      end

      def checkpoint_event_seq(record)
        result = parse_journal_payload(record.result)
        return result['event_seq'].to_i if result['event_seq']
        return result[:event_seq].to_i if result[:event_seq]

        events = parse_journal_payload(record.payload)['events'] ||
                 parse_journal_payload(record.payload)[:events]
        return nil unless events.is_a?(Array) && events.any?

        events.map { |event| event.is_a?(String) ? JSON.parse(event)['event_seq'].to_i : event['event_seq'].to_i }.min
      rescue JSON::ParserError
        nil
      end

      def halt(diagnosis, reason)
        symbol = diagnosis[:symbol]
        settlement.mark_recovery_required(symbol: symbol, reason: reason) if symbol
        {
          ok: false,
          action: :recovery_required,
          error: Errors::RECOVERY_REQUIRED,
          reason: reason,
          diagnosis: diagnosis
        }
      end
    end
  end
end
