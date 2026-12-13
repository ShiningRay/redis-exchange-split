--[[
match_order.lua executes one RESERVED intent against the matching Redis.

The script is deliberately split into three logical phases:

  SIMULATE  read book, orders, and configuration into Lua tables and decide
            every trade. No writes.
  PLAN      validate quantities, scales, fees, hold releases, dust, order
            transitions, event ordering, and stream payloads, then build the
            complete settlement batch. No writes.
  COMMIT    apply the precomputed plan, append every outbox event, and return.
            This phase contains no business-error return.

KEYS:
  1. market:{symbol}
  2. seq:{symbol}
  3. book:{symbol}:BUY
  4. book:{symbol}:SELL
  5. volume:{symbol}:BUY
  6. volume:{symbol}:SELL
  7. order:{order_id}
  8. split:intent:{order_id}
  9. split:outbox_seq:{symbol}
 10. split:settlement_outbox:{symbol}
 11. split:outbox_index:{symbol}
 12. trades:{symbol}
 13. orders:{symbol}
 14. depth:{symbol}
 15. ticker:{symbol}
 16. split:batch_seq:{symbol}
 17. split:epoch:{symbol}

Per-hold sequence counters live in split:hold_seq:{order_id} and are addressed by
concatenation: the supported deployment is a single non-clustered primary.

ARGV:
  1. order_id
  2. user_id
  3. symbol
  4. side
  5. order_type
  6. price_limit
  7. quantity
  8. request_hash
  9. timestamp_ms
]]

local cjson = cjson

local market_key = KEYS[1]
local seq_key = KEYS[2]
local book_buy_key = KEYS[3]
local book_sell_key = KEYS[4]
local volume_buy_key = KEYS[5]
local volume_sell_key = KEYS[6]
local order_key = KEYS[7]
local intent_key = KEYS[8]
local outbox_seq_key = KEYS[9]
local outbox_stream_key = KEYS[10]
local outbox_index_key = KEYS[11]
local trades_key = KEYS[12]
local orders_key = KEYS[13]
local depth_key = KEYS[14]
local ticker_key = KEYS[15]
local batch_seq_key = KEYS[16]
local epoch_key = KEYS[17]

local order_id = ARGV[1]
local user_id = ARGV[2]
local symbol = ARGV[3]
local side = ARGV[4]
local order_type = ARGV[5]
local price_limit = tonumber(ARGV[6]) or 0
local quantity = tonumber(ARGV[7])
local request_hash = ARGV[8]
local timestamp = tonumber(ARGV[9]) or 0

-- ---------------------------------------------------------------------------
-- Intent gate. Only a RESERVED intent from the live epoch may match.
-- ---------------------------------------------------------------------------
local intent_hash = redis.call('HGET', intent_key, 'request_hash')
if not intent_hash then
  return fail('UNKNOWN_ORDER')
end
if intent_hash ~= request_hash then
  return fail('REQUEST_HASH_MISMATCH')
end

local intent_state = redis.call('HGET', intent_key, 'state')
local match_result = redis.call('HGET', intent_key, 'match_result')
if intent_state == 'MATCHED' then
  local first = cjson.decode(match_result)
  first.replayed = true
  return cjson.encode(first)
end
if intent_state ~= 'RESERVED' then
  return fail('INTENT_STATE_CONFLICT', { state = intent_state })
end

local current_epoch = redis.call('GET', epoch_key)
local intent_epoch = redis.call('HGET', intent_key, 'epoch')
if current_epoch and intent_epoch and current_epoch ~= intent_epoch then
  return fail('EPOCH_FENCED', { intent_epoch = intent_epoch, current_epoch = current_epoch })
end
intent_epoch = intent_epoch or current_epoch or '1'

-- The reservation is authoritative: it was committed by the account domain
-- before this script could see a RESERVED intent.
local hold_asset = redis.call('HGET', intent_key, 'reserved_asset')
local hold_amount = tonumber(redis.call('HGET', intent_key, 'reserved_amount') or '0') or 0
if not hold_asset or hold_asset == '' or hold_amount <= 0 then
  return fail('RECOVERY_REQUIRED', { reason = 'intent_missing_reservation' })
end

if redis.call('GET', 'system:maintenance_mode') == '1' then
  return fail('SYSTEM_MAINTENANCE')
end

local market_status = redis.call('HGET', market_key, 'status')
if not market_status then
  return fail('UNKNOWN_MARKET')
end
if market_status == 'MAINTENANCE' then
  return fail('MARKET_MAINTENANCE')
end
if market_status ~= 'OPEN' then
  return fail('MARKET_HALTED')
end

if side ~= 'BUY' and side ~= 'SELL' then return fail('INVALID_SIDE') end
if order_type ~= 'LIMIT' and order_type ~= 'MARKET' then return fail('INVALID_ORDER_TYPE') end
if not quantity or quantity <= 0 then return fail('INVALID_PRICE_OR_QUANTITY') end
local is_market = order_type == 'MARKET'
local is_buy = side == 'BUY'
local has_price_limit = price_limit > 0
if not is_market and not has_price_limit then
  return fail('INVALID_PRICE_OR_QUANTITY')
end

-- ---------------------------------------------------------------------------
-- SIMULATE: read configuration and validate the request shape.
-- ---------------------------------------------------------------------------
local market = to_map(redis.call('HGETALL', market_key))
local base_asset = market['base_asset']
local quote_asset = market['quote_asset']
local quantity_scale = tonumber(market['quantity_scale'] or '1')
local price_scale = tonumber(market['price_scale'] or '1')
local min_qty = tonumber(market['min_qty'] or '0')
local min_notional = tonumber(market['min_notional'] or '0')
local maker_fee_bps = tonumber(market['maker_fee_bps'] or '0')
local taker_fee_bps = tonumber(market['taker_fee_bps'] or '0')
local config_version = market['config_version'] or '0'
local trades_maxlen = tonumber(market['trades_maxlen']) or 1000000
local orders_maxlen = tonumber(market['orders_maxlen']) or 1000000

local taker_fee_row = to_map(redis.call('HGETALL', 'user_fees:' .. user_id))
if next(taker_fee_row) ~= nil then
  local configured_taker = tonumber(taker_fee_row['taker_fee_bps'])
  if configured_taker then taker_fee_bps = configured_taker end
end

local base_asset_map = to_map(redis.call('HGETALL', 'asset:' .. base_asset))
local quote_asset_map = to_map(redis.call('HGETALL', 'asset:' .. quote_asset))
if next(base_asset_map) == nil or next(quote_asset_map) == nil then
  return fail('ASSET_NOT_CONFIGURED')
end
local base_factor = compute_factor(tonumber(base_asset_map['balance_scale'] or '0'), quantity_scale)
local quote_factor = compute_factor(tonumber(quote_asset_map['balance_scale'] or '0'), price_scale)
if base_factor == 0 or quote_factor == 0 then
  return fail('ASSET_SCALE_MISMATCH')
end

-- The reservation asset must match the side, otherwise the hold cannot settle.
if is_buy and hold_asset ~= quote_asset then
  return fail('RECOVERY_REQUIRED', { reason = 'reservation_asset_mismatch' })
end
if not is_buy and hold_asset ~= base_asset then
  return fail('RECOVERY_REQUIRED', { reason = 'reservation_asset_mismatch' })
end

if quantity < min_qty then
  return fail('MIN_QTY_NOT_SATISFIED')
end
if price_limit > 0 and would_overflow_mul(price_limit, quantity) then
  return cjson.encode(overflow_payload('price_limit * quantity', price_limit, quantity))
end
if not is_market then
  local notional = math.floor((price_limit * quantity) / quantity_scale)
  if notional < min_notional then
    return fail('MIN_NOTIONAL_NOT_SATISFIED')
  end
end
if is_market and is_buy and not has_price_limit then
  return fail('PRICE_CAP_REQUIRED')
end

-- ---------------------------------------------------------------------------
-- SIMULATE: walk the opposite book. Everything lands in `trade_plan`.
-- ---------------------------------------------------------------------------
local opposite_book_key = is_buy and book_sell_key or book_buy_key
local opposite_volume_key = is_buy and volume_sell_key or volume_buy_key
local opposite_side = is_buy and 'SELL' or 'BUY'
local own_book_key = is_buy and book_buy_key or book_sell_key
local own_volume_key = is_buy and volume_buy_key or volume_sell_key

local trade_plan = {}
local remaining = quantity
local executed_quantity = 0
local executed_quote = 0
local taker_quote_spent = 0
local taker_quote_received = 0
local taker_base_received = 0
local taker_base_sold = 0
local taker_fee_total = 0
local maker_fee_total = 0
local hold_remaining = hold_amount
local stop_reason = nil

if is_market then
  -- Legacy all-or-nothing MARKET semantics: capped liquidity must cover the
  -- whole request, otherwise nothing trades and the hold is released in full.
  local total_liquidity = 0
  local levels = redis.call('ZRANGE', opposite_book_key, 0, -1, 'WITHSCORES')
  for i = 1, #levels, 2 do
    local member = levels[i]
    local level_price = tonumber(levels[i + 1])
    if opposite_side == 'BUY' then level_price = -level_price end
    local within_cap = true
    if has_price_limit then
      if is_buy and level_price > price_limit then within_cap = false end
      if (not is_buy) and level_price < price_limit then within_cap = false end
    end
    if not within_cap then break end
    total_liquidity = total_liquidity + as_number(redis.call('HGET', opposite_volume_key, member))
    if total_liquidity >= quantity then break end
  end
  if total_liquidity < quantity then
    stop_reason = 'NO_LIQUIDITY'
  end
end

local function simulate_price_ok(level_price)
  if not has_price_limit then return true end
  if is_buy then return level_price <= price_limit end
  return level_price >= price_limit
end

-- The book cannot change during a Lua script, but a single command may consume
-- several orders from one price level. Maker remaining quantities and the queue
-- position are therefore tracked in memory; reading them from Redis again would
-- replay the same head order and manufacture phantom fills.
local book_levels = redis.call('ZRANGE', opposite_book_key, 0, -1, 'WITHSCORES')
local level_count = math.floor(#book_levels / 2)
local level_cursor = 1
local queue_skip = {}
local maker_cache = {}

while stop_reason == nil and remaining > 0 and level_cursor <= level_count do
  local price_member = book_levels[(level_cursor - 1) * 2 + 1]
  local level_price = tonumber(book_levels[(level_cursor - 1) * 2 + 2])
  if opposite_side == 'BUY' then level_price = -level_price end
  if not simulate_price_ok(level_price) then break end

  local queue_key = 'queue:' .. symbol .. ':' .. opposite_side .. ':' .. price_member
  local skip = queue_skip[price_member] or 0
  local maker_order_id = redis.call('LINDEX', queue_key, skip)

  if not maker_order_id then
    level_cursor = level_cursor + 1
  else
    local cached = maker_cache[maker_order_id]
    if cached == nil then
      local maker_order = to_map(redis.call('HGETALL', 'order:' .. maker_order_id))
      if next(maker_order) == nil then
        cached = false
      else
        cached = {
          user_id = maker_order['user_id'],
          remaining = tonumber(maker_order['remaining'] or '0'),
          price = tonumber(maker_order['price'] or level_price),
          reserved = tonumber(maker_order[(is_buy and 'reserved_base' or 'reserved_quote')] or '0')
        }
      end
      maker_cache[maker_order_id] = cached
    end

    if cached == false or cached.remaining <= 0 then
      queue_skip[price_member] = skip + 1
    else
      local maker_remaining = cached.remaining
      local trade_qty = remaining
      if maker_remaining < trade_qty then trade_qty = maker_remaining end

      local trade_price = cached.price
      if would_overflow_mul(trade_price, trade_qty) then
        return cjson.encode(overflow_payload('trade_price * trade_qty', trade_price, trade_qty))
      end
      local trade_quote = math.floor((trade_price * trade_qty) / quantity_scale)
      if would_overflow_mul(trade_qty, base_factor) then
        return cjson.encode(overflow_payload('trade_qty * base_factor', trade_qty, base_factor))
      end
      if would_overflow_mul(trade_quote, quote_factor) then
        return cjson.encode(overflow_payload('trade_quote * quote_factor', trade_quote, quote_factor))
      end
      local trade_qty_balance = trade_qty * base_factor
      local trade_quote_balance = trade_quote * quote_factor

      local maker_bps = maker_fee_bps
      local maker_fee_row = to_map(redis.call('HGETALL', 'user_fees:' .. cached.user_id))
      if next(maker_fee_row) ~= nil then
        local configured = tonumber(maker_fee_row['maker_fee_bps'])
        if configured then maker_bps = configured end
      end

      local taker_fee_balance, maker_fee_balance
      local trade_taker_fee_asset, trade_maker_fee_asset
      local taker_pays, taker_receives, maker_consumed
      if is_buy then
        taker_fee_balance = fee_from_balance(trade_qty_balance, taker_fee_bps)
        maker_fee_balance = fee_from_balance(trade_quote_balance, maker_bps)
        trade_taker_fee_asset = base_asset
        trade_maker_fee_asset = quote_asset
        taker_pays = trade_quote_balance
        taker_receives = trade_qty_balance
        maker_consumed = trade_qty_balance
      else
        taker_fee_balance = fee_from_balance(trade_quote_balance, taker_fee_bps)
        maker_fee_balance = fee_from_balance(trade_qty_balance, maker_bps)
        trade_taker_fee_asset = quote_asset
        trade_maker_fee_asset = base_asset
        taker_pays = trade_qty_balance
        taker_receives = trade_quote_balance
        maker_consumed = trade_quote_balance
      end
      if taker_fee_balance == nil or maker_fee_balance == nil then
        return cjson.encode(overflow_payload('fee computation', 0, 0))
      end

      -- A reserve that cannot cover the fill is a planning violation; reject the
      -- whole command rather than partially applying it.
      if taker_pays > hold_remaining then
        return fail('INSUFFICIENT_FUNDS', { asset = hold_asset })
      end
      if taker_fee_balance > taker_receives then
        return fail('INVALID_PRICE_OR_QUANTITY')
      end
      if maker_fee_balance > (is_buy and trade_quote_balance or trade_qty_balance) then
        return fail('INVALID_PRICE_OR_QUANTITY')
      end

      local maker_reserved_after = cached.reserved - maker_consumed
      if maker_reserved_after < 0 then
        return fail('RECOVERY_REQUIRED', { reason = 'maker_hold_underrun', order_id = maker_order_id })
      end

      trade_plan[#trade_plan + 1] = {
        taker_order_id = order_id,
        taker_user_id = user_id,
        taker_side = side,
        maker_order_id = maker_order_id,
        maker_user_id = cached.user_id,
        maker_side = opposite_side,
        price = trade_price,
        quantity = trade_qty,
        quote = trade_quote,
        price_member = price_member,
        taker_fee = taker_fee_balance,
        maker_fee = maker_fee_balance,
        taker_fee_asset = trade_taker_fee_asset,
        maker_fee_asset = trade_maker_fee_asset,
        taker_pays = taker_pays,
        taker_receives = taker_receives,
        maker_consumed = maker_consumed,
        maker_reserved_after = maker_reserved_after,
        maker_remaining_after = maker_remaining - trade_qty,
        trade_qty_balance = trade_qty_balance,
        trade_quote_balance = trade_quote_balance
      }

      cached.remaining = maker_remaining - trade_qty
      cached.reserved = maker_reserved_after
      if cached.remaining == 0 then
        queue_skip[price_member] = skip + 1
      end

      hold_remaining = hold_remaining - taker_pays
      remaining = remaining - trade_qty
      executed_quantity = executed_quantity + trade_qty
      executed_quote = executed_quote + trade_quote
      taker_fee_total = taker_fee_total + taker_fee_balance
      maker_fee_total = maker_fee_total + maker_fee_balance
      if is_buy then
        taker_quote_spent = taker_quote_spent + trade_quote
        taker_base_received = taker_base_received + trade_qty
      else
        taker_quote_received = taker_quote_received + trade_quote
        taker_base_sold = taker_base_sold + trade_qty
      end
    end
  end
end

-- ---------------------------------------------------------------------------
-- PLAN: resting state, releases, dust, and the complete event batch.
-- ---------------------------------------------------------------------------
local order_status
local rests_at = nil
local resting_remaining = 0
local taker_release = 0
local terminal = false

if is_market then
  if stop_reason == 'NO_LIQUIDITY' or executed_quantity == 0 then
    order_status = 'NO_LIQUIDITY'
  elseif remaining > 0 then
    order_status = 'PARTIALLY_FILLED'
  else
    order_status = 'FILLED'
  end
  terminal = true
  taker_release = hold_remaining
  hold_remaining = 0
elseif remaining == 0 then
  order_status = 'FILLED'
  terminal = true
  taker_release = hold_remaining
  hold_remaining = 0
else
  order_status = executed_quantity > 0 and 'PARTIALLY_FILLED' or 'OPEN'
  rests_at = price_limit
  resting_remaining = remaining
  if is_buy then
    if would_overflow_mul(price_limit, remaining) then
      return cjson.encode(overflow_payload('price_limit * remaining', price_limit, remaining))
    end
    local rest_quote = math.floor((price_limit * remaining) / quantity_scale) * quote_factor
    if rest_quote > hold_remaining then
      return fail('INSUFFICIENT_FUNDS', { asset = quote_asset })
    end
    taker_release = hold_remaining - rest_quote
    hold_remaining = rest_quote
  else
    local rest_base = remaining * base_factor
    if rest_base > hold_remaining then
      return fail('INSUFFICIENT_FUNDS', { asset = base_asset })
    end
    taker_release = hold_remaining - rest_base
    hold_remaining = rest_base
  end
end

-- Persisted per-hold sequence cursors. Allocating them in the PLAN phase keeps
-- the COMMIT phase free of read-modify-decisions.
local hold_seq_cursor = {}
local function cursor_for(oid)
  if hold_seq_cursor[oid] == nil then
    hold_seq_cursor[oid] = tonumber(redis.call('GET', 'split:hold_seq:' .. oid) or '0') or 0
  end
  hold_seq_cursor[oid] = hold_seq_cursor[oid] + 1
  return hold_seq_cursor[oid]
end

local starting_market_seq = tonumber(redis.call('GET', seq_key) or '0') or 0
local command_seq = starting_market_seq + 1
local trade_seq_cursor = 0
local function next_trade_seq()
  trade_seq_cursor = trade_seq_cursor + 1
  return command_seq + trade_seq_cursor
end
local final_market_seq = command_seq + #trade_plan

local starting_outbox_seq = tonumber(redis.call('GET', outbox_seq_key) or '0') or 0
local outbox_cursor = starting_outbox_seq
local function next_event_seq()
  outbox_cursor = outbox_cursor + 1
  return outbox_cursor
end

local batch_number = (tonumber(redis.call('GET', batch_seq_key) or '0') or 0) + 1
local batch_id = symbol .. ':' .. fmt(batch_number)

local specs = {}

for _, trade in ipairs(trade_plan) do
  specs[#specs + 1] = { kind = 'TRADE', trade = trade }
  if trade.maker_remaining_after == 0 then
    if trade.maker_reserved_after > 0 then
      specs[#specs + 1] = {
        kind = 'DUST_RELEASE',
        trade = trade,
        amount = trade.maker_reserved_after,
        asset = is_buy and base_asset or quote_asset
      }
    end
  end
end

if taker_release > 0 then
  specs[#specs + 1] = {
    kind = terminal and 'HOLD_RELEASE' or 'HOLD_RELEASE',
    release_amount = taker_release,
    release_asset = hold_asset,
    release_reason = terminal and 'ORDER_RELEASE' or 'UNUSED_BUDGET_RELEASE'
  }
end

specs[#specs + 1] = { kind = 'ORDER_RESULT' }

local event_count = #specs
local events = {}

for index, spec in ipairs(specs) do
  local seq = next_event_seq()
  local event_id = symbol .. ':' .. fmt(tonumber(intent_epoch)) .. ':' .. fmt(seq)
  local payload = {
    schema_version = '1',
    event_type = spec.kind,
    event_id = event_id,
    symbol = symbol,
    epoch = fmt(tonumber(intent_epoch)),
    event_seq = fmt(seq),
    match_seq = fmt(command_seq),
    batch_id = batch_id,
    event_index = fmt(index),
    event_count = fmt(event_count),
    order_id = order_id,
    occurred_at = tostring(timestamp),
    config_version = config_version,
    hold_updates = {},
    legs = {},
    fees = {}
  }

  local hold_updates = {}
  local legs = {}
  local fees = {}

  local function add_leg(oid, leg_user, asset, action, reason, reserved, available)
    if reserved == 0 and available == 0 then return end
    legs[#legs + 1] = {
      order_id = oid,
      user_id = leg_user,
      asset = asset,
      action = action,
      reason = reason,
      reserved = fmt(reserved),
      available = fmt(available)
    }
  end

  if spec.kind == 'TRADE' then
    local trade = spec.trade
    if is_buy then
      add_leg(order_id, user_id, quote_asset, 'SUB_LOCKED', 'TAKER_SPEND', -trade.taker_pays, 0)
      add_leg(order_id, user_id, base_asset, 'ADD', 'TAKER_RECEIVE', 0, trade.taker_receives - trade.taker_fee)
      add_leg(trade.maker_order_id, trade.maker_user_id, base_asset, 'SUB_LOCKED', 'MAKER_RELEASE',
        -trade.trade_qty_balance, 0)
      add_leg(trade.maker_order_id, trade.maker_user_id, quote_asset, 'ADD', 'MAKER_RECEIVE', 0,
        trade.trade_quote_balance - trade.maker_fee)
      if trade.taker_fee > 0 then fees[#fees + 1] = { asset = base_asset, amount = fmt(trade.taker_fee) } end
      if trade.maker_fee > 0 then fees[#fees + 1] = { asset = quote_asset, amount = fmt(trade.maker_fee) } end
    else
      add_leg(order_id, user_id, base_asset, 'SUB_LOCKED', 'TAKER_SPEND', -trade.taker_pays, 0)
      add_leg(order_id, user_id, quote_asset, 'ADD', 'TAKER_RECEIVE', 0, trade.taker_receives - trade.taker_fee)
      add_leg(trade.maker_order_id, trade.maker_user_id, quote_asset, 'SUB_LOCKED', 'MAKER_RELEASE',
        -trade.trade_quote_balance, 0)
      add_leg(trade.maker_order_id, trade.maker_user_id, base_asset, 'ADD', 'MAKER_RECEIVE', 0,
        trade.trade_qty_balance - trade.maker_fee)
      if trade.taker_fee > 0 then fees[#fees + 1] = { asset = quote_asset, amount = fmt(trade.taker_fee) } end
      if trade.maker_fee > 0 then fees[#fees + 1] = { asset = base_asset, amount = fmt(trade.maker_fee) } end
    end
    payload.trade = {
      taker_order_id = order_id,
      taker_user_id = user_id,
      maker_order_id = trade.maker_order_id,
      maker_user_id = trade.maker_user_id,
      buy_order_id = is_buy and order_id or trade.maker_order_id,
      sell_order_id = is_buy and trade.maker_order_id or order_id,
      taker_side = side,
      price = fmt(trade.price),
      quantity = fmt(trade.quantity),
      quote = fmt(trade.quote),
      taker_fee = fmt(trade.taker_fee),
      maker_fee = fmt(trade.maker_fee),
      taker_fee_asset = trade.taker_fee_asset,
      maker_fee_asset = trade.maker_fee_asset,
      timestamp = tostring(timestamp),
      trade_seq = fmt(next_trade_seq())
    }
    hold_updates = {
      { order_id = order_id, hold_seq = fmt(cursor_for(order_id)) },
      { order_id = trade.maker_order_id, hold_seq = fmt(cursor_for(trade.maker_order_id)) }
    }
  elseif spec.kind == 'DUST_RELEASE' then
    add_leg(spec.trade.maker_order_id, spec.trade.maker_user_id, spec.asset, 'UNLOCK', 'DUST_RELEASE',
      -spec.amount, spec.amount)
    hold_updates = {
      { order_id = spec.trade.maker_order_id, hold_seq = fmt(cursor_for(spec.trade.maker_order_id)) }
    }
  elseif spec.kind == 'HOLD_RELEASE' then
    add_leg(order_id, user_id, spec.release_asset, 'UNLOCK', spec.release_reason,
      -spec.release_amount, spec.release_amount)
    hold_updates = {
      { order_id = order_id, hold_seq = fmt(cursor_for(order_id)) }
    }
  else
    payload.event_type = 'ORDER_RESULT'
    payload.order_status = order_status
    payload.order_remaining = fmt(resting_remaining)
    payload.terminal = '1'
    payload.hold_remaining = fmt(hold_remaining)
  end

  payload.legs = legs
  payload.fees = fees
  payload.hold_updates = hold_updates
  if spec.kind == 'ORDER_RESULT' then
    payload.order_status = order_status
    payload.order_remaining = fmt(resting_remaining)
  end
  events[#events + 1] = payload
end

-- ---------------------------------------------------------------------------
-- COMMIT. Everything below is a write; no business error can be returned.
-- ---------------------------------------------------------------------------
redis.call('SET', seq_key, fmt(final_market_seq))

local function publish_depth(depth_side, price_member, delta, final_volume)
  redis.call('XADD', depth_key, 'MAXLEN', '~', 100000, '*',
    'e', 'u',
    's', depth_side,
    'p', price_member,
    'd', fmt(delta),
    'v', fmt(final_volume),
    'ts', tostring(timestamp),
    'seq', fmt(command_seq))
end

for _, trade in ipairs(trade_plan) do
  local maker_order_id = trade.maker_order_id
  local maker_order_key = 'order:' .. maker_order_id
  local queue_key = 'queue:' .. symbol .. ':' .. trade.maker_side .. ':' .. trade.price_member

  redis.call('HSET', maker_order_key,
    'remaining', fmt(trade.maker_remaining_after),
    'trade_count', fmt(as_number(redis.call('HGET', maker_order_key, 'trade_count')) + 1),
    'executed_quote', fmt(as_number(redis.call('HGET', maker_order_key, 'executed_quote')) + trade.quote))
  local maker_reserved_field = is_buy and 'reserved_base' or 'reserved_quote'
  local dust = trade.maker_reserved_after
  redis.call('HSET', maker_order_key, maker_reserved_field,
    fmt(trade.maker_remaining_after == 0 and 0 or trade.maker_reserved_after))

  local new_volume = redis.call('HINCRBY', opposite_volume_key, trade.price_member, fmt(-trade.quantity))
  publish_depth(trade.maker_side, trade.price_member, -trade.quantity, new_volume)

  local maker_executed_quote = as_number(redis.call('HGET', maker_order_key, 'executed_quote'))
  local maker_trade_count = as_number(redis.call('HGET', maker_order_key, 'trade_count'))

  if trade.maker_remaining_after == 0 then
    redis.call('HSET', maker_order_key, 'status', 'FILLED')
    redis.call('LPOP', queue_key)
    local level_volume_left = as_number(redis.call('HGET', opposite_volume_key, trade.price_member))
    local queue_len = redis.call('LLEN', queue_key)
    if queue_len == 0 or level_volume_left <= 0 then
      redis.call('ZREM', opposite_book_key, trade.price_member)
      redis.call('HDEL', opposite_volume_key, trade.price_member)
      redis.call('DEL', queue_key)
    end
    redis.call('ZREM', 'user_orders:' .. trade.maker_user_id .. ':' .. symbol, maker_order_id)
    redis.call('XADD', orders_key, 'MAXLEN', '~', orders_maxlen, '*',
      'order_id', maker_order_id,
      'user_id', trade.maker_user_id,
      'symbol', symbol,
      'side', trade.maker_side,
      'type', 'LIMIT',
      'status', 'FILLED',
      'price', trade.price_member,
      'quantity', redis.call('HGET', maker_order_key, 'quantity') or '0',
      'remaining', '0',
      'executed_quote', fmt(maker_executed_quote),
      'trade_count', fmt(maker_trade_count),
      'ts', tostring(timestamp),
      'sequence', fmt(command_seq))
    if dust and dust > 0 then
      -- terminal dust is released by the planned DUST_RELEASE event, not here
      redis.call('HSET', maker_order_key, maker_reserved_field, '0')
    end
    local tombstone_ttl = tonumber(market['order_tombstone_ttl_sec']) or 86400
    redis.call('SET', 'order_tombstone:' .. maker_order_id, 'FILLED', 'EX', tombstone_ttl)
    redis.call('DEL', maker_order_key)
  else
    redis.call('HSET', maker_order_key, 'status', 'PARTIALLY_FILLED')
    redis.call('XADD', orders_key, 'MAXLEN', '~', orders_maxlen, '*',
      'order_id', maker_order_id,
      'user_id', trade.maker_user_id,
      'symbol', symbol,
      'side', trade.maker_side,
      'type', 'LIMIT',
      'status', 'PARTIALLY_FILLED',
      'price', trade.price_member,
      'quantity', redis.call('HGET', maker_order_key, 'quantity') or '0',
      'remaining', fmt(trade.maker_remaining_after),
      'executed_quote', fmt(maker_executed_quote),
      'trade_count', fmt(maker_trade_count),
      'ts', tostring(timestamp),
      'sequence', fmt(command_seq))
  end

  redis.call('XADD', trades_key, 'MAXLEN', '~', trades_maxlen, '*',
    'taker_order_id', order_id,
    'taker_user_id', user_id,
    'maker_order_id', maker_order_id,
    'maker_user_id', trade.maker_user_id,
    'buy_order_id', is_buy and order_id or maker_order_id,
    'buy_user_id', is_buy and user_id or trade.maker_user_id,
    'sell_order_id', is_buy and maker_order_id or order_id,
    'sell_user_id', is_buy and trade.maker_user_id or user_id,
    'taker_side', side,
    'price', fmt(trade.price),
    'quantity', fmt(trade.quantity),
    'quote', fmt(trade.quote),
    'taker_fee', fmt(trade.taker_fee),
    'maker_fee', fmt(trade.maker_fee),
    'taker_fee_asset', trade.taker_fee_asset,
    'maker_fee_asset', trade.maker_fee_asset,
    'symbol', symbol,
    'ts', tostring(timestamp),
    'sequence', fmt(command_seq))
end

if rests_at then
  local price_member = fmt(rests_at)
  local queue_key = 'queue:' .. symbol .. ':' .. side .. ':' .. price_member
  redis.call('RPUSH', queue_key, order_id)
  if is_buy then
    redis.call('ZADD', own_book_key, -rests_at, price_member)
  else
    redis.call('ZADD', own_book_key, rests_at, price_member)
  end
  local new_volume = redis.call('HINCRBY', own_volume_key, price_member, fmt(resting_remaining))
  publish_depth(side, price_member, resting_remaining, new_volume)
end

local reserved_base_for_order = 0
local reserved_quote_for_order = 0
if rests_at then
  if is_buy then
    reserved_quote_for_order = hold_remaining
  else
    reserved_base_for_order = hold_remaining
  end
end

redis.call('HMSET', order_key,
  'order_id', order_id,
  'user_id', user_id,
  'symbol', symbol,
  'side', side,
  'type', order_type,
  'price', fmt(price_limit),
  'quantity', fmt(quantity),
  'remaining', fmt(resting_remaining),
  'reserved_base', fmt(reserved_base_for_order),
  'reserved_quote', fmt(reserved_quote_for_order),
  'executed_quote', fmt(executed_quote),
  'trade_count', fmt(#trade_plan),
  'status', order_status,
  'created_at', tostring(timestamp),
  'sequence', fmt(command_seq),
  'request_hash', request_hash,
  'batch_id', batch_id)

if rests_at and (order_status == 'OPEN' or order_status == 'PARTIALLY_FILLED') then
  redis.call('ZADD', 'user_orders:' .. user_id .. ':' .. symbol, command_seq, order_id)
end

redis.call('XADD', orders_key, 'MAXLEN', '~', orders_maxlen, '*',
  'order_id', order_id,
  'user_id', user_id,
  'symbol', symbol,
  'side', side,
  'type', order_type,
  'status', order_status,
  'price', fmt(price_limit),
  'quantity', fmt(quantity),
  'remaining', fmt(resting_remaining),
  'executed_quote', fmt(executed_quote),
  'trade_count', fmt(#trade_plan),
  'ts', tostring(timestamp),
  'sequence', fmt(command_seq))

if #trade_plan > 0 then
  local last_trade = trade_plan[#trade_plan]
  redis.call('HSET', ticker_key,
    'last_price', fmt(last_trade.price),
    'last_quantity', fmt(last_trade.quantity),
    'last_quote', fmt(last_trade.quote),
    'last_timestamp', tostring(timestamp))
end
local best_bid = redis.call('ZRANGE', book_buy_key, -1, -1)
if #best_bid > 0 then
  redis.call('HSET', ticker_key,
    'best_bid_price', best_bid[1],
    'best_bid_volume', fmt(as_number(redis.call('HGET', volume_buy_key, best_bid[1]))))
else
  redis.call('HSET', ticker_key, 'best_bid_price', '0', 'best_bid_volume', '0')
end
local best_ask = redis.call('ZRANGE', book_sell_key, 0, 0)
if #best_ask > 0 then
  redis.call('HSET', ticker_key,
    'best_ask_price', best_ask[1],
    'best_ask_volume', fmt(as_number(redis.call('HGET', volume_sell_key, best_ask[1]))))
else
  redis.call('HSET', ticker_key, 'best_ask_price', '0', 'best_ask_volume', '0')
end

for _, payload in ipairs(events) do
  local encoded = cjson.encode(payload)
  local stream_id = redis.call('XADD', outbox_stream_key, '*', 'payload', encoded)
  redis.call('HSET', outbox_index_key, payload.event_seq, stream_id)
end
redis.call('SET', outbox_seq_key, fmt(outbox_cursor))
redis.call('SET', batch_seq_key, fmt(batch_number))
for oid, cursor in pairs(hold_seq_cursor) do
  redis.call('SET', 'split:hold_seq:' .. oid, fmt(cursor))
end


local response = {
  ok = true,
  order_id = order_id,
  order_type = order_type,
  status = order_status,
  requested_quantity = fmt(quantity),
  executed_quantity = fmt(executed_quantity),
  remaining_quantity = fmt(resting_remaining),
  price_limit = fmt(price_limit),
  taker_quote_spent = fmt(taker_quote_spent),
  taker_quote_received = fmt(taker_quote_received),
  taker_base_received = fmt(taker_base_received),
  taker_base_sold = fmt(taker_base_sold),
  taker_fee_paid = fmt(taker_fee_total),
  maker_fee_charged = fmt(maker_fee_total),
  hold_asset = hold_asset,
  hold_remaining = fmt(hold_remaining),
  batch_id = batch_id,
  settlement_status = 'PENDING_SETTLEMENT',
  event_count = fmt(event_count),
  epoch = fmt(tonumber(intent_epoch)),
  request_hash = request_hash,
  trades = {}
}

for _, trade in ipairs(trade_plan) do
  response.trades[#response.trades + 1] = {
    taker_order_id = order_id,
    maker_order_id = trade.maker_order_id,
    buy_order_id = is_buy and order_id or trade.maker_order_id,
    sell_order_id = is_buy and trade.maker_order_id or order_id,
    taker_side = side,
    price = trade.price,
    quantity = trade.quantity,
    quote = trade.quote,
    taker_fee = trade.taker_fee,
    maker_fee = trade.maker_fee,
    timestamp = timestamp
  }
end

local encoded_response = cjson.encode(response)
redis.call('HSET', intent_key,
  'state', 'MATCHED',
  'match_result', encoded_response,
  'batch_id', batch_id,
  'updated_at', tostring(timestamp))

return encoded_response
