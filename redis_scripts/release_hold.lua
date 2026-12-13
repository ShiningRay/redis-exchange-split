--[[
release_hold.lua is the recovery-only release path for an orphaned hold.

It may only be called after the matching side has confirmed the intent is
ABORTED, or when a human/operator has explicitly accepted the recovery decision.
The normal order path never calls it; every normal release is a settlement event.

KEYS:
  1. split:hold:{order_id}
  2. balance:{user_id}
  3. ledger_seq:{user_id}:{asset}
  4. account_ledger
  5. split:order_settlement:{order_id}

ARGV:
  1. order_id
  2. user_id
  3. asset
  4. amount ('0' releases the whole remaining hold)
  5. reason
  6. timestamp_ms
]]

local cjson = cjson

local hold_key = KEYS[1]
local balance_key = KEYS[2]
local ledger_seq_key = KEYS[3]
local ledger_stream = KEYS[4]
local settlement_key = KEYS[5]

local order_id = ARGV[1]
local user_id = ARGV[2]
local asset = ARGV[3]
local requested = tonumber(ARGV[4]) or 0
local reason = ARGV[5] or 'RECOVERY_RELEASE'
local timestamp = tonumber(ARGV[6]) or 0

local hold = redis.call('HMGET', hold_key,
  'user_id', 'asset', 'remaining_amount', 'state', 'last_hold_seq', 'request_hash')
if not hold[1] then
  return fail('HOLD_NOT_FOUND', { order_id = order_id })
end
if hold[1] ~= user_id then
  return fail('HOLD_STATE_CONFLICT', { order_id = order_id, field = 'user_id' })
end
if hold[2] ~= asset then
  return fail('HOLD_STATE_CONFLICT', { order_id = order_id, field = 'asset' })
end
if hold[4] ~= 'HELD' then
  return fail('HOLD_STATE_CONFLICT', { order_id = order_id, field = 'state' })
end

local remaining = tonumber(hold[3]) or 0
local release = requested > 0 and requested or remaining
if release <= 0 then
  return fail('HOLD_STATE_CONFLICT', { order_id = order_id, field = 'amount' })
end
if release > remaining then
  return fail('HOLD_AMOUNT_EXCEEDED', {
    order_id = order_id,
    remaining = fmt(remaining),
    requested = fmt(release)
  })
end

local avail_field = asset .. ':available'
local reserved_field = asset .. ':reserved'
local available = as_number(redis.call('HGET', balance_key, avail_field))
local reserved = as_number(redis.call('HGET', balance_key, reserved_field))
if release > reserved then
  return fail('HOLD_AMOUNT_EXCEEDED', {
    order_id = order_id,
    field = 'reserved',
    reserved = fmt(reserved),
    requested = fmt(release)
  })
end

local new_available = available + release
local new_reserved = reserved - release
local remaining_after = remaining - release

-- Commit zone.
redis.call('HSET', balance_key,
  avail_field, fmt(new_available),
  reserved_field, fmt(new_reserved))
local seq = redis.call('INCR', ledger_seq_key)
redis.call('XADD', ledger_stream, '*',
  'user_id', user_id,
  'asset', asset,
  'action', 'UNLOCK',
  'amount', fmt(release),
  'new_available', fmt(new_available),
  'new_reserved', fmt(new_reserved),
  'reason', reason,
  'ts', tostring(timestamp),
  'sequence', tostring(seq),
  'biz_id', 'RECOVERY_RELEASE:' .. order_id,
  'order_id', order_id,
  'hold_seq', hold[5] or '0')

redis.call('HSET', hold_key,
  'remaining_amount', fmt(remaining_after),
  'state', remaining_after == 0 and 'CLOSED' or 'HELD',
  'updated_at', tostring(timestamp),
  'released_by_recovery', '1')

if redis.call('EXISTS', settlement_key) == 1 then
  redis.call('HSET', settlement_key,
    'state', 'SETTLED',
    'status', 'REJECTED',
    'remaining', '0',
    'settled_at', tostring(timestamp),
    'recovery_reason', reason)
end

return cjson.encode({
  ok = true,
  order_id = order_id,
  released_amount = fmt(release),
  remaining_amount = fmt(remaining_after),
  state = remaining_after == 0 and 'CLOSED' or 'HELD',
  reason = reason
})
