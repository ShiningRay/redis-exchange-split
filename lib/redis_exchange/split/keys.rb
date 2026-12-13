# frozen_string_literal: true

module RedisExchange
  module Split
    # Single source of truth for every Redis key used by split mode.
    module Keys
      module_function

      # Matching domain.
      def market(symbol) = "market:#{symbol}"
      def asset(asset) = "asset:#{asset}"
      def user_fees(user_id) = "user_fees:#{user_id}"
      def book(symbol, side) = "book:#{symbol}:#{side}"
      def queue(symbol, side, price) = "queue:#{symbol}:#{side}:#{price}"
      def volume(symbol, side) = "volume:#{symbol}:#{side}"
      def order(order_id) = "order:#{order_id}"
      def order_tombstone(order_id) = "order_tombstone:#{order_id}"
      def sequence(symbol) = "seq:#{symbol}"
      def ticker(symbol) = "ticker:#{symbol}"
      def user_orders(user_id, symbol) = "user_orders:#{user_id}:#{symbol}"
      def trades(symbol) = "trades:#{symbol}"
      def orders(symbol) = "orders:#{symbol}"
      def depth(symbol) = "depth:#{symbol}"
      def intent(order_id) = "split:intent:#{order_id}"
      def epoch(symbol) = "split:epoch:#{symbol}"
      def config_version(symbol) = "split:config_version:#{symbol}"
      def batch_seq(symbol) = "split:batch_seq:#{symbol}"
      def outbox_seq(symbol) = "split:outbox_seq:#{symbol}"
      def settlement_outbox(symbol) = "split:settlement_outbox:#{symbol}"
      def outbox_index(symbol) = "split:outbox_index:#{symbol}"
      def ack_seq(symbol) = "split:ack_seq:#{symbol}"
      def archived_seq(symbol) = "split:archived_seq:#{symbol}"
      def hold_seq(order_id) = "split:hold_seq:#{order_id}"
      def cancel(order_id) = "split:cancel:#{order_id}"

      # Account domain.
      def balance(user_id) = "balance:#{user_id}"
      def hold(order_id) = "split:hold:#{order_id}"
      def settlement(event_id) = "split:settlement:#{event_id}"
      def batch(batch_id) = "split:batch:#{batch_id}"
      def order_settlement(order_id) = "split:order_settlement:#{order_id}"
      def settled_seq(symbol) = "split:settled_seq:#{symbol}"
      def settled_trades(symbol) = "split:settled_trades:#{symbol}"
      def account_epoch(symbol) = "split:account_epoch:#{symbol}"
      def market_config(symbol) = "split:market_config:#{symbol}"
      def wallet_op(biz_id) = "split:wallet_op:#{biz_id}"
      def recovery_required = 'split:recovery_required'
      def ledger_seq(user_id, asset) = "ledger_seq:#{user_id}:#{asset}"
      def account_ledger = 'account_ledger'
      def fees(asset) = "fees:#{asset}"
    end
  end
end
