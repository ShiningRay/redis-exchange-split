--[[
settle_event.lua applies exactly one matching-side settlement event inside the
account Redis.

Every business check runs before the first write. A rejected event leaves
balances, holds, fees, ledger sequences, batch progress, and watermarks
untouched, so the worker can retry it later without cleanup.

KEYS:
  1. split:settlement:{event_id}
  2. split:batch:{batch_id}
  3. split:order_settlement:{order_id}
  4. split:settled_seq:{symbol}
  5. split:account_epoch:{symbol}
  6. split:settled_trades:{symbol}
  7. split:market_config:{symbol}
  8. account_ledger

ARGV:
  1. event JSON (numeric fields are decimal strings)
  2. canonical payload hash (SHA-256)
  3. received_at ms

Ordering: for one symbol, event_seq must be exactly settled_seq + 1. For one
hold, hold_seq must be exactly last_hold_seq + 1. Gaps are refused, never
skipped: a lost event must be recovered, not silently bypassed.
]]

local cjson = cjson

local settlement_key = KEYS[1]
local batch_key = KEYS[2]
local order_settlement_key = KEYS[3]
local settled_seq_key = KEYS[4]
local account_epoch_key = KEYS[5]
local settled_trades_key = KEYS[6]
local market_config_key = KEYS[7]
local ledger_stream = KEYS[8]

local event_json = ARGV[1]
local payload_hash = ARGV[2]
local received_at = tonumber(ARGV[3]) or 0

local function fail(code, extra)
  local envelope = { ok = false, error = code }
  if extra then
    for key, value in pairs(extra) do envelope[key] = value end
  end
  return cjson.encode(envelope)
end

local function fmt(n)
  if n == 0 then return '0' end
  return string.format('%.0f', n)
end

local function integer(value)
  if value == nil or value == '' then return nil end
  local n = tonumber(value)
  if n == nil then return nil end
  return n
end

local function required_integer(value, field)
  local n = integer(value)
  if n == nil then
    error({ schema = true, field = field })
  end
  return n
end

local decoded, event = pcall(cjson.decode, event_json)
if not decoded or type(event) ~= 'table' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'event_json' })
end

-- Guard against malformed numeric fields without leaking a Lua error.
local schema_error = nil
local function guard(fn)
  local ok, result = pcall(fn)
  if not ok then
    schema_error = type(result) == 'table' and result.field or 'event'
    return nil
  end
  return result
end

-- 1. Replay. The first committed delivery owns the payload hash.
local stored_hash = redis.call('HGET', settlement_key, 'payload_hash')
if stored_hash then
  if stored_hash ~= payload_hash then
    return fail('SETTLEMENT_PAYLOAD_MISMATCH', {
      stored = stored_hash,
      received = payload_hash
    })
  end
  local stored_result = redis.call('HGET', settlement_key, 'result')
  if not stored_result then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'result' })
  end
  local first = cjson.decode(stored_result)
  first.replayed = true
  return cjson.encode(first)
end

-- 2. Schema and identity.
if event['schema_version'] ~= '1' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'schema_version' })
end

local allowed_types = {
  TRADE = true,
  DUST_RELEASE = true,
  HOLD_RELEASE = true,
  CANCEL_RELEASE = true,
  ORDER_RESULT = true
}
local event_type = event['event_type']
if not allowed_types[event_type] then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'event_type' })
end

local event_id = event['event_id']
if type(event_id) ~= 'string' or event_id == '' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'event_id' })
end

local symbol = event['symbol']
if type(symbol) ~= 'string' or symbol == '' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'symbol' })
end
if symbol ~= redis.call('HGET', market_config_key, 'symbol') then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'symbol' })
end

local base_asset = redis.call('HGET', market_config_key, 'base_asset')
local quote_asset = redis.call('HGET', market_config_key, 'quote_asset')
if not base_asset or not quote_asset then
  return fail('RECOVERY_REQUIRED', { reason = 'missing_account_market_config' })
end

local epoch = guard(function() return required_integer(event['epoch'], 'epoch') end)
local event_seq = guard(function() return required_integer(event['event_seq'], 'event_seq') end)
local event_index = guard(function() return required_integer(event['event_index'], 'event_index') end)
local event_count = guard(function() return required_integer(event['event_count'], 'event_count') end)
if schema_error then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = schema_error })
end

if event_id ~= symbol .. ':' .. fmt(epoch) .. ':' .. fmt(event_seq) then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'event_id' })
end
if event_index < 1 or event_count < 1 or event_index > event_count then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'event_index' })
end

local batch_id = event['batch_id']
if type(batch_id) ~= 'string' or batch_id == '' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'batch_id' })
end

local order_id = event['order_id']
if type(order_id) ~= 'string' or order_id == '' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'order_id' })
end

-- 3. Epoch fencing. An account side that has not been told the epoch must halt
--    instead of guessing.
local expected_epoch = integer(redis.call('GET', account_epoch_key))
if expected_epoch == nil then
  return fail('RECOVERY_REQUIRED', { reason = 'missing_account_epoch' })
end
if epoch ~= expected_epoch then
  return fail('EVENT_EPOCH_MISMATCH', {
    expected = fmt(expected_epoch),
    received = fmt(epoch)
  })
end

-- 4. Strict contiguous ordering per symbol.
local settled_seq = integer(redis.call('GET', settled_seq_key)) or 0
if event_seq <= settled_seq then
  return fail('RECOVERY_REQUIRED', {
    reason = 'event_seq_behind_watermark',
    settled_seq = fmt(settled_seq),
    event_seq = fmt(event_seq)
  })
end
if event_seq ~= settled_seq + 1 then
  return fail('EVENT_SEQUENCE_GAP', {
    expected = fmt(settled_seq + 1),
    received = fmt(event_seq)
  })
end

-- 5. Batch progress.
local stored_count = integer(redis.call('HGET', batch_key, 'event_count'))
local stored_next = integer(redis.call('HGET', batch_key, 'next_index'))
if stored_count == nil then
  if event_index ~= 1 then
    return fail('BATCH_SEQUENCE_CONFLICT', {
      expected_index = '1',
      received_index = fmt(event_index)
    })
  end
else
  if stored_count ~= event_count then
    return fail('BATCH_SEQUENCE_CONFLICT', {
      field = 'event_count',
      expected = fmt(stored_count),
      received = fmt(event_count)
    })
  end
  local stored_symbol = redis.call('HGET', batch_key, 'symbol')
  if stored_symbol ~= symbol then
    return fail('BATCH_SEQUENCE_CONFLICT', { field = 'symbol' })
  end
  if stored_next == nil or event_index ~= stored_next then
    return fail('BATCH_SEQUENCE_CONFLICT', {
      field = 'next_index',
      expected = stored_next and fmt(stored_next) or '',
      received = fmt(event_index)
    })
  end
end

-- 6. Holds, legs, fees: build the complete plan before writing anything.
local hold_updates = event['hold_updates'] or {}
if type(hold_updates) ~= 'table' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'hold_updates' })
end
if event_type ~= 'ORDER_RESULT' and #hold_updates < 1 then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'hold_updates' })
end

local holds = {}
local hold_order = {}
for _, update in ipairs(hold_updates) do
  local hold_order_id = update['order_id']
  if type(hold_order_id) ~= 'string' or hold_order_id == '' then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'hold_updates.order_id' })
  end
  if holds[hold_order_id] then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'hold_updates.duplicate' })
  end
  local hold_seq = guard(function()
    return required_integer(update['hold_seq'], 'hold_seq')
  end)
  if schema_error then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = schema_error })
  end

  local hold_key = 'split:hold:' .. hold_order_id
  local raw = redis.call('HMGET', hold_key,
    'user_id', 'remaining_amount', 'last_hold_seq', 'state', 'request_hash')
  if not raw[1] then
    return fail('HOLD_NOT_FOUND', { order_id = hold_order_id })
  end
  if raw[4] ~= 'HELD' then
    return fail('HOLD_STATE_CONFLICT', { order_id = hold_order_id, state = raw[4] })
  end
  local last_seq = integer(raw[3]) or 0
  if hold_seq ~= last_seq + 1 then
    return fail('HOLD_SEQUENCE_CONFLICT', {
      order_id = hold_order_id,
      expected = fmt(last_seq + 1),
      received = fmt(hold_seq)
    })
  end

  holds[hold_order_id] = {
    order_id = hold_order_id,
    user_id = raw[1],
    remaining = integer(raw[2]) or 0,
    last_seq = last_seq,
    hold_seq = hold_seq,
    reserved_delta = 0,
    touched = false
  }
  hold_order[#hold_order + 1] = hold_order_id
end

local legs = event['legs'] or {}
if type(legs) ~= 'table' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'legs' })
end

local assets = {}
local function asset_slot(asset)
  if asset ~= base_asset and asset ~= quote_asset then
    return nil
  end
  if not assets[asset] then
    assets[asset] = 0
  end
  return assets[asset]
end
asset_slot(base_asset)
asset_slot(quote_asset)

local balance_plan = {}

local function plan_balance(user_id, asset)
  local key = user_id .. '\0' .. asset
  if not balance_plan[key] then
    local raw = redis.call('HMGET', 'balance:' .. user_id,
      asset .. ':available', asset .. ':reserved')
    balance_plan[key] = {
      user_id = user_id,
      asset = asset,
      available = integer(raw[1]) or 0,
      reserved = integer(raw[2]) or 0,
      original_available = integer(raw[1]) or 0,
      original_reserved = integer(raw[2]) or 0
    }
  end
  return balance_plan[key]
end

for _, leg in ipairs(legs) do
  local leg_order_id = leg['order_id']
  local user_id = leg['user_id']
  local asset = leg['asset']
  local action = leg['action']
  local reason = leg['reason'] or event_type
  if type(leg_order_id) ~= 'string' or type(user_id) ~= 'string' or type(asset) ~= 'string' then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'leg' })
  end
  if asset ~= base_asset and asset ~= quote_asset then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'leg.asset' })
  end
  local hold = holds[leg_order_id]
  if not hold then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'leg.order_id' })
  end
  if hold.user_id ~= user_id then
    return fail('HOLD_STATE_CONFLICT', { order_id = leg_order_id, field = 'user_id' })
  end
  local reserved = guard(function()
    return integer(leg['reserved']) or 0
  end)
  local available = guard(function()
    return integer(leg['available']) or 0
  end)
  if schema_error then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = schema_error })
  end
  if reserved > 0 then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'leg.positive_reserved' })
  end
  if available < 0 then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'leg.negative_available' })
  end
  if reserved == 0 and available == 0 then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'leg.empty' })
  end

  local planned = plan_balance(user_id, asset)
  planned.available = planned.available + available
  planned.reserved = planned.reserved + reserved

  hold.reserved_delta = hold.reserved_delta + reserved
  hold.touched = true
  assets[asset] = assets[asset] + reserved + available
end

local fees = event['fees'] or {}
if type(fees) ~= 'table' then
  return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'fees' })
end
for _, fee in ipairs(fees) do
  local asset = fee['asset']
  if asset ~= base_asset and asset ~= quote_asset then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'fee.asset' })
  end
  local amount = guard(function()
    return required_integer(fee['amount'], 'fee.amount')
  end)
  if schema_error then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = schema_error })
  end
  if amount < 0 then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'fee.amount' })
  end
  assets[asset] = assets[asset] + amount
end

-- Each hold must move by at most what it still reserves.
for _, hold_order_id in ipairs(hold_order) do
  local hold = holds[hold_order_id]
  if hold.reserved_delta > 0 then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'hold.reserved_increase' })
  end
  if -hold.reserved_delta > hold.remaining then
    return fail('HOLD_AMOUNT_EXCEEDED', {
      order_id = hold_order_id,
      remaining = fmt(hold.remaining),
      consumed = fmt(-hold.reserved_delta)
    })
  end
  hold.remaining_after = hold.remaining + hold.reserved_delta
end

-- A touched hold must carry the complete set of its legs in this event.
for _, hold_order_id in ipairs(hold_order) do
  if not holds[hold_order_id].touched then
    return fail('SETTLEMENT_SCHEMA_ERROR', { field = 'hold_updates.unused' })
  end
end

-- Conservation: every asset debit equals credits plus collected fees.
for asset, total in pairs(assets) do
  if total ~= 0 then
    return fail('SETTLEMENT_SCHEMA_ERROR', {
      field = 'unbalanced_legs',
      asset = asset,
      delta = fmt(total)
    })
  end
end

-- Non-negativity for every touched balance.
for _, planned in pairs(balance_plan) do
  if planned.available < 0 or planned.reserved < 0 then
    return fail('BALANCE_UNDERFLOW', {
      user_id = planned.user_id,
      asset = planned.asset,
      available = fmt(planned.available),
      reserved = fmt(planned.reserved)
    })
  end
end

-- 7. Commit. No business-error branch remains below this line.
local function append_ledger(user_id, asset, action, amount, new_available, new_reserved, reason, biz_id)
  if amount == 0 then return end
  local seq = redis.call('INCR', 'ledger_seq:' .. user_id .. ':' .. asset)
  redis.call('XADD', ledger_stream, '*',
    'user_id', user_id,
    'asset', asset,
    'action', action,
    'amount', fmt(amount),
    'new_available', fmt(new_available),
    'new_reserved', fmt(new_reserved),
    'reason', reason,
    'ts', tostring(received_at),
    'sequence', tostring(seq),
    'biz_id', biz_id,
    'event_id', event_id,
    'event_seq', fmt(event_seq))
end

for _, leg in ipairs(legs) do
  local user_id = leg['user_id']
  local asset = leg['asset']
  local action = leg['action']
  local reason = leg['reason'] or event_type
  local leg_order_id = leg['order_id']
  local reserved = integer(leg['reserved']) or 0
  local available = integer(leg['available']) or 0
  local planned = balance_plan[user_id .. '\0' .. asset]
  redis.call('HSET', 'balance:' .. user_id,
    asset .. ':available', fmt(planned.available),
    asset .. ':reserved', fmt(planned.reserved))
  local magnitude = reserved < 0 and reserved or available
  if magnitude < 0 then magnitude = -magnitude end
  append_ledger(user_id, asset, action, magnitude, planned.available, planned.reserved,
    reason, 'SETTLE:' .. event_id .. ':' .. leg_order_id)
end

for _, fee in ipairs(fees) do
  local amount = integer(fee['amount']) or 0
  if amount > 0 then
    redis.call('HINCRBY', 'fees:' .. fee['asset'], 'total', fmt(amount))
  end
end

for _, hold_order_id in ipairs(hold_order) do
  local hold = holds[hold_order_id]
  local state = hold.remaining_after == 0 and 'CLOSED' or 'HELD'
  redis.call('HSET', 'split:hold:' .. hold_order_id,
    'remaining_amount', fmt(hold.remaining_after),
    'last_hold_seq', fmt(hold.hold_seq),
    'state', state,
    'updated_at', tostring(received_at),
    'last_event_id', event_id)
end

-- 8. Batch progress, watermark, trade projection, final result.
if stored_count == nil then
  redis.call('HSET', batch_key,
    'batch_id', batch_id,
    'symbol', symbol,
    'order_id', order_id,
    'event_count', fmt(event_count),
    'next_index', '1',
    'settled_count', '0',
    'state', 'PENDING',
    'epoch', fmt(epoch),
    'created_at', tostring(received_at),
    'updated_at', tostring(received_at))
end

local settled_count = (integer(redis.call('HGET', batch_key, 'settled_count')) or 0) + 1
local next_index = event_index + 1
local batch_state = next_index > event_count and 'COMPLETE' or 'PENDING'
redis.call('HSET', batch_key,
  'next_index', fmt(next_index),
  'settled_count', fmt(settled_count),
  'state', batch_state,
  'last_event_id', event_id,
  'last_event_seq', fmt(event_seq),
  'updated_at', tostring(received_at))

redis.call('SET', settled_seq_key, fmt(event_seq))

local result = {
  ok = true,
  event_id = event_id,
  event_seq = fmt(event_seq),
  batch_id = batch_id,
  event_index = fmt(event_index),
  event_count = fmt(event_count),
  batch_state = batch_state,
  replayed = false
}

if event_type == 'TRADE' then
  local trade = event['trade'] or {}
  redis.call('XADD', settled_trades_key, '*',
    'event_id', event_id,
    'batch_id', batch_id,
    'symbol', symbol,
    'epoch', fmt(epoch),
    'event_seq', fmt(event_seq),
    'match_seq', event['match_seq'] or '',
    'taker_order_id', trade['taker_order_id'] or '',
    'taker_user_id', trade['taker_user_id'] or '',
    'maker_order_id', trade['maker_order_id'] or '',
    'maker_user_id', trade['maker_user_id'] or '',
    'buy_order_id', trade['buy_order_id'] or '',
    'sell_order_id', trade['sell_order_id'] or '',
    'taker_side', trade['taker_side'] or '',
    'price', trade['price'] or '0',
    'quantity', trade['quantity'] or '0',
    'quote', trade['quote'] or '0',
    'taker_fee', trade['taker_fee'] or '0',
    'maker_fee', trade['maker_fee'] or '0',
    'taker_fee_asset', trade['taker_fee_asset'] or '',
    'maker_fee_asset', trade['maker_fee_asset'] or '',
    'ts', trade['timestamp'] or tostring(received_at),
    'sequence', trade['trade_seq'] or '')
end

redis.call('HSET', settlement_key,
  'event_id', event_id,
  'payload_hash', payload_hash,
  'event_seq', fmt(event_seq),
  'batch_id', batch_id,
  'order_id', order_id,
  'symbol', symbol,
  'event_index', fmt(event_index),
  'settled_at', tostring(received_at),
  'result', cjson.encode(result))

if batch_state == 'COMPLETE' then
  local order_status = event['order_status'] or ''
  local order_remaining = event['order_remaining'] or '0'
  local order_result = {
    ok = true,
    order_id = order_id,
    symbol = symbol,
    settlement_status = 'SETTLED',
    status = order_status,
    remaining = order_remaining,
    batch_id = batch_id,
    event_count = fmt(event_count),
    event_seq = fmt(event_seq),
    settled_at = tostring(received_at)
  }
  redis.call('HSET', order_settlement_key,
    'order_id', order_id,
    'symbol', symbol,
    'state', 'SETTLED',
    'status', order_status,
    'remaining', order_remaining,
    'batch_id', batch_id,
    'event_count', fmt(event_count),
    'last_event_seq', fmt(event_seq),
    'settled_at', tostring(received_at),
    'result', cjson.encode(order_result))
end

return cjson.encode(result)
