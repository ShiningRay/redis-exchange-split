--[[
cancel_order.lua removes a resting order and writes one stable release event.

Cancellation is serialized with matching by Redis' single-threaded script
execution: exactly one of match_order.lua and cancel_order.lua observes the
order as resting, so a fill and a release can never both apply to the same
remaining quantity.

KEYS:
  1. order:{order_id}
  2. split:intent:{order_id}
  3. split:epoch:{symbol}
  4. split:outbox_seq:{symbol}
  5. split:settlement_outbox:{symbol}
  6. split:outbox_index:{symbol}
  7. split:batch_seq:{symbol}
  8. book:{symbol}:BUY
  9. book:{symbol}:SELL
 10. volume:{symbol}:BUY
 11. volume:{symbol}:SELL
 12. orders:{symbol}
 13. depth:{symbol}
 14. seq:{symbol}

ARGV:
  1. order_id
  2. user_id
  3. symbol
  4. cancel_request_hash
  5. timestamp_ms

The cancel command is idempotent under its own request hash: replaying it
returns the first stored result without a second release.
]]

local cjson = cjson

local order_key = KEYS[1]
local intent_key = KEYS[2]
local epoch_key = KEYS[3]
local outbox_seq_key = KEYS[4]
local outbox_stream_key = KEYS[5]
local outbox_index_key = KEYS[6]
local batch_seq_key = KEYS[7]
local book_buy_key = KEYS[8]
local book_sell_key = KEYS[9]
local volume_buy_key = KEYS[10]
local volume_sell_key = KEYS[11]
local orders_key = KEYS[12]
local depth_key = KEYS[13]
local seq_key = KEYS[14]

local order_id = ARGV[1]
local user_id = ARGV[2]
local symbol = ARGV[3]
local cancel_hash = ARGV[4]
local timestamp = tonumber(ARGV[5]) or 0

local cancel_key = 'split:cancel:' .. order_id
local stored_hash = redis.call('HGET', cancel_key, 'request_hash')
local stored_result = redis.call('HGET', cancel_key, 'result')
if stored_hash then
  if stored_hash ~= cancel_hash then
    return fail('REQUEST_HASH_MISMATCH')
  end
  if stored_result then
    local first = cjson.decode(stored_result)
    first.replayed = true
    return cjson.encode(first)
  end
end

local intent_hash = redis.call('HGET', intent_key, 'request_hash')
if not intent_hash then
  return fail('UNKNOWN_ORDER')
end
local intent_state = redis.call('HGET', intent_key, 'state')
if intent_state == 'ABORTED' then
  return fail('INTENT_STATE_CONFLICT', { state = 'ABORTED' })
end
local current_epoch = redis.call('GET', epoch_key)
local intent_epoch = redis.call('HGET', intent_key, 'epoch')
if current_epoch and intent_epoch and current_epoch ~= intent_epoch then
  return fail('EPOCH_FENCED', { intent_epoch = intent_epoch, current_epoch = current_epoch })
end

local order = to_map(redis.call('HGETALL', order_key))
if next(order) == nil then
  local match_result = redis.call('HGET', intent_key, 'match_result')
  if match_result then
    local decoded = cjson.decode(match_result)
    decoded.cancel_status = 'TERMINAL'
    redis.call('HSET', cancel_key, 'request_hash', cancel_hash, 'result', cjson.encode(decoded))
    return cjson.encode(decoded)
  end
  return fail('UNKNOWN_ORDER')
end

if order['user_id'] ~= user_id then
  return fail('UNKNOWN_ORDER')
end

local status = order['status']
if status ~= 'OPEN' and status ~= 'PARTIALLY_FILLED' then
  local match_result = redis.call('HGET', intent_key, 'match_result')
  if match_result then
    local decoded = cjson.decode(match_result)
    decoded.cancel_status = 'TERMINAL'
    return cjson.encode(decoded)
  end
  return fail('ORDER_TERMINAL', { status = status })
end

local side = order['side']
local is_buy = side == 'BUY'
local remaining = tonumber(order['remaining'] or '0') or 0
if remaining <= 0 then
  return fail('ORDER_TERMINAL', { status = status })
end

local release_field = is_buy and 'reserved_quote' or 'reserved_base'
local release_asset = is_buy
  and redis.call('HGET', 'market:' .. symbol, 'quote_asset')
  or redis.call('HGET', 'market:' .. symbol, 'base_asset')
local release_amount = tonumber(order[release_field] or '0') or 0

-- PLAN
local batch_number = (tonumber(redis.call('GET', batch_seq_key) or '0') or 0) + 1
local batch_id = symbol .. ':' .. fmt(batch_number)
local starting_outbox_seq = tonumber(redis.call('GET', outbox_seq_key) or '0') or 0
local current_epoch_value = redis.call('GET', epoch_key) or intent_epoch or '1'
local hold_seq = (tonumber(redis.call('GET', 'split:hold_seq:' .. order_id) or '0') or 0) + 1

local function build_event(index, count, seq, event_type, legs, hold_updates)
  return {
    schema_version = '1',
    event_type = event_type,
    event_id = symbol .. ':' .. fmt(tonumber(current_epoch_value)) .. ':' .. fmt(seq),
    symbol = symbol,
    epoch = fmt(tonumber(current_epoch_value)),
    event_seq = fmt(seq),
    match_seq = fmt(seq),
    batch_id = batch_id,
    event_index = fmt(index),
    event_count = fmt(count),
    order_id = order_id,
    occurred_at = tostring(timestamp),
    config_version = redis.call('HGET', 'market:' .. symbol, 'config_version') or '0',
    hold_updates = hold_updates or {},
    legs = legs or {},
    fees = {}
  }
end

local events = {}
local event_count = 1
local release_seq = starting_outbox_seq + 1
local final_seq = starting_outbox_seq + 2
if release_amount > 0 then
  event_count = 2
  events[1] = build_event(1, 2, release_seq, 'CANCEL_RELEASE', {
    { order_id = order_id, user_id = user_id, asset = release_asset, action = 'UNLOCK',
      reason = 'CANCEL_RELEASE', reserved = fmt(-release_amount), available = fmt(release_amount) }
  }, { { order_id = order_id, hold_seq = fmt(hold_seq) } })
  events[2] = build_event(2, 2, final_seq, 'ORDER_RESULT', {}, {})
  events[2].order_status = 'CANCELLED'
  events[2].order_remaining = '0'
  events[2].terminal = '1'
  events[2].hold_remaining = '0'
else
  event_count = 1
  events[1] = build_event(1, 1, release_seq, 'ORDER_RESULT', {}, {})
  events[1].order_status = 'CANCELLED'
  events[1].order_remaining = '0'
  events[1].terminal = '1'
  events[1].hold_remaining = '0'
end

-- COMMIT
local command_seq = redis.call('INCR', seq_key)
local price_member = order['price']

redis.call('LPOP', 'queue:' .. symbol .. ':' .. side .. ':' .. price_member)
local own_book_key = is_buy and book_buy_key or book_sell_key
local own_volume_key = is_buy and volume_buy_key or volume_sell_key
local new_volume = redis.call('HINCRBY', own_volume_key, price_member, fmt(-remaining))
redis.call('XADD', depth_key, 'MAXLEN', '~', 100000, '*',
  'e', 'u',
  's', side,
  'p', price_member,
  'd', fmt(-remaining),
  'v', fmt(new_volume),
  'ts', tostring(timestamp),
  'seq', fmt(command_seq))
local queue_len = redis.call('LLEN', 'queue:' .. symbol .. ':' .. side .. ':' .. price_member)
if queue_len == 0 or new_volume <= 0 then
  redis.call('ZREM', own_book_key, price_member)
  redis.call('HDEL', own_volume_key, price_member)
  redis.call('DEL', 'queue:' .. symbol .. ':' .. side .. ':' .. price_member)
end

redis.call('ZREM', 'user_orders:' .. user_id .. ':' .. symbol, order_id)
redis.call('HSET', order_key, 'status', 'CANCELLED', 'remaining', '0',
  'reserved_base', '0', 'reserved_quote', '0', 'cancel_seq', fmt(command_seq))

redis.call('XADD', orders_key, 'MAXLEN', '~', 1000000, '*',
  'order_id', order_id,
  'user_id', user_id,
  'symbol', symbol,
  'side', side,
  'type', order['type'] or 'LIMIT',
  'status', 'CANCELLED',
  'price', price_member or '0',
  'quantity', order['quantity'] or '0',
  'remaining', '0',
  'executed_quote', order['executed_quote'] or '0',
  'trade_count', order['trade_count'] or '0',
  'ts', tostring(timestamp),
  'sequence', fmt(command_seq))

for _, payload in ipairs(events) do
  local encoded = cjson.encode(payload)
  local stream_id = redis.call('XADD', outbox_stream_key, '*', 'payload', encoded)
  redis.call('HSET', outbox_index_key, payload.event_seq, stream_id)
end
redis.call('SET', outbox_seq_key, fmt(starting_outbox_seq + event_count))
redis.call('SET', batch_seq_key, fmt(batch_number))
if release_amount > 0 then
  redis.call('SET', 'split:hold_seq:' .. order_id, fmt(hold_seq))
end


local response = {
  ok = true,
  order_id = order_id,
  status = 'CANCELLED',
  released_amount = fmt(release_amount),
  released_asset = release_asset,
  batch_id = batch_id,
  event_count = fmt(event_count),
  settlement_status = 'PENDING_SETTLEMENT',
  request_hash = cancel_hash,
  replayed = false
}

redis.call('HSET', cancel_key,
  'order_id', order_id,
  'user_id', user_id,
  'request_hash', cancel_hash,
  'batch_id', batch_id,
  'result', cjson.encode(response),
  'updated_at', tostring(timestamp))

return cjson.encode(response)
