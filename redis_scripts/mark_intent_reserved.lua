--[[
mark_intent_reserved.lua promotes a declared intent to RESERVED after the
account hold committed. It is the only gate that allows matching to run.

KEYS:
  1. split:intent:{order_id}
  2. split:epoch:{symbol}

ARGV:
  1. order_id
  2. request_hash
  3. hold_seq
  4. timestamp_ms
  5. reserved_asset
  6. reserved_amount
]]

local cjson = cjson

local intent_key = KEYS[1]
local epoch_key = KEYS[2]

local order_id = ARGV[1]
local request_hash = ARGV[2]
local hold_seq = ARGV[3]
local timestamp = tonumber(ARGV[4]) or 0
local reserved_asset = ARGV[5] or ''
local reserved_amount = ARGV[6] or '0'

local function fail(code, extra)
  local envelope = { ok = false, error = code }
  if extra then
    for key, value in pairs(extra) do envelope[key] = value end
  end
  return cjson.encode(envelope)
end

local stored_hash = redis.call('HGET', intent_key, 'request_hash')
if not stored_hash then
  return fail('UNKNOWN_ORDER')
end
if stored_hash ~= request_hash then
  return fail('REQUEST_HASH_MISMATCH')
end

local state = redis.call('HGET', intent_key, 'state')
local intent_epoch = redis.call('HGET', intent_key, 'epoch')
local current_epoch = redis.call('GET', epoch_key)
if current_epoch and intent_epoch and current_epoch ~= intent_epoch then
  return fail('EPOCH_FENCED', { intent_epoch = intent_epoch, current_epoch = current_epoch })
end

if state == 'MATCHED' then
  return cjson.encode({
    ok = true,
    order_id = order_id,
    state = state,
    match_result = redis.call('HGET', intent_key, 'match_result'),
    replayed = true
  })
end

if state == 'RESERVED' then
  return cjson.encode({
    ok = true,
    order_id = order_id,
    state = state,
    replayed = true
  })
end

if state ~= 'DECLARED' then
  return fail('INTENT_STATE_CONFLICT', { state = state })
end

redis.call('HSET', intent_key,
  'state', 'RESERVED',
  'hold_seq', hold_seq,
  'reserved_asset', reserved_asset,
  'reserved_amount', reserved_amount,
  'updated_at', tostring(timestamp))

return cjson.encode({
  ok = true,
  order_id = order_id,
  state = 'RESERVED',
  replayed = false
})
