--[[
reserve_hold.lua creates one persistent account-side hold for an order.

Domain: account Redis only. It never reads or writes matching state.

KEYS:
  1. split:hold:{order_id}
  2. balance:{user_id}
  3. ledger_seq:{user_id}:{asset}
  4. account_ledger (stream)
  5. split:order_settlement:{order_id}

ARGV:
  1. order_id
  2. user_id
  3. symbol
  4. side (BUY|SELL)
  5. order_type (LIMIT|MARKET)
  6. asset (the asset being reserved)
  7. request_hash
  8. amount (scaled integer, > 0)
  9. timestamp_ms
 10. config_version

Returns a JSON envelope. Duplicate delivery of the same request returns the
stored first result and performs no writes. A different request hash for the
same order id is REQUEST_HASH_MISMATCH.

All validation happens before the first write. Insufficient funds create
neither a hold nor a ledger entry.
]]

local cjson = cjson
local hold_key = KEYS[1]
local balance_key = KEYS[2]
local ledger_seq_key = KEYS[3]
local ledger_stream = KEYS[4]
local settlement_key = KEYS[5]

local order_id = ARGV[1]
local user_id = ARGV[2]
local symbol = ARGV[3]
local side = ARGV[4]
local order_type = ARGV[5]
local asset = ARGV[6]
local request_hash = ARGV[7]
local amount = tonumber(ARGV[8])
local timestamp = tonumber(ARGV[9]) or 0
local config_version = ARGV[10] or '0'

local function fail(code)
  return cjson.encode({ ok = false, error = code })
end

local function as_number(value)
  if not value then return 0 end
  return tonumber(value) or 0
end

local function format_int(n)
  if n == 0 then return '0' end
  return string.format('%.0f', n)
end

if not order_id or order_id == '' or not user_id or user_id == '' then
  return fail('INVALID_ARGUMENTS')
end
if side ~= 'BUY' and side ~= 'SELL' then return fail('INVALID_SIDE') end
if order_type ~= 'LIMIT' and order_type ~= 'MARKET' then return fail('INVALID_ORDER_TYPE') end
if not amount or amount <= 0 then return fail('INVALID_AMOUNT') end

-- Replay path: identical request returns the first stored result verbatim.
local existing = redis.call('HMGET', hold_key, 'request_hash', 'result')
if existing[1] then
  if existing[1] ~= request_hash then
    return fail('REQUEST_HASH_MISMATCH')
  end
  if existing[2] then
    local stored = cjson.decode(existing[2])
    stored.replayed = true
    return cjson.encode(stored)
  end
  return fail('HOLD_STATE_CONFLICT')
end

local avail_field = asset .. ':available'
local reserved_field = asset .. ':reserved'
local available = as_number(redis.call('HGET', balance_key, avail_field))
local reserved = as_number(redis.call('HGET', balance_key, reserved_field))

-- Validation-only zone: nothing has been written yet.
if available < amount then
  return cjson.encode({
    ok = false,
    error = 'INSUFFICIENT_FUNDS',
    asset = asset,
    required = format_int(amount),
    available = format_int(available)
  })
end

local new_available = available - amount
local new_reserved = reserved + amount
if new_available < 0 then return fail('BALANCE_UNDERFLOW') end

-- The matching side confirms the intent only after this script reports success,
-- so a settlement record can never describe funds that were never reserved.
local settlement_exists = redis.call('EXISTS', settlement_key)
if settlement_exists == 1 then
  local existing_hash = redis.call('HGET', settlement_key, 'request_hash')
  if existing_hash and existing_hash ~= request_hash then
    return fail('REQUEST_HASH_MISMATCH')
  end
end

-- Commit zone.
redis.call('HSET', balance_key, avail_field, format_int(new_available))
redis.call('HSET', balance_key, reserved_field, format_int(new_reserved))

local seq = redis.call('INCR', ledger_seq_key)
redis.call('XADD', ledger_stream, '*',
  'user_id', user_id,
  'asset', asset,
  'action', 'LOCK',
  'amount', format_int(amount),
  'new_available', format_int(new_available),
  'new_reserved', format_int(new_reserved),
  'reason', 'HOLD_RESERVE',
  'ts', tostring(timestamp),
  'sequence', tostring(seq),
  'biz_id', 'HOLD_RESERVE:' .. order_id,
  'order_id', order_id,
  'hold_seq', '0'
)

local result = {
  ok = true,
  order_id = order_id,
  user_id = user_id,
  symbol = symbol,
  side = side,
  order_type = order_type,
  asset = asset,
  request_hash = request_hash,
  reserved_amount = format_int(amount),
  available = format_int(new_available),
  reserved = format_int(new_reserved),
  hold_seq = 0,
  replayed = false
}

redis.call('HSET', hold_key,
  'order_id', order_id,
  'user_id', user_id,
  'symbol', symbol,
  'side', side,
  'order_type', order_type,
  'asset', asset,
  'request_hash', request_hash,
  'original_amount', format_int(amount),
  'remaining_amount', format_int(amount),
  'state', 'HELD',
  'last_hold_seq', '0',
  'created_at', tostring(timestamp),
  'updated_at', tostring(timestamp),
  'config_version', config_version,
  'result', cjson.encode(result)
)

if settlement_exists == 0 then
  redis.call('HSET', settlement_key,
    'order_id', order_id,
    'symbol', symbol,
    'user_id', user_id,
    'side', side,
    'order_type', order_type,
    'request_hash', request_hash,
    'state', 'PENDING_SETTLEMENT',
    'reserved_amount', format_int(amount),
    'created_at', tostring(timestamp)
  )
end

return cjson.encode(result)
