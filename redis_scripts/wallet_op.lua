--[[
wallet_op.lua executes one account-side deposit or withdrawal.

Only ADD and SUB reach available balances. LOCK/UNLOCK are deliberately not
exposed: in split mode every reservation belongs to an order hold, and letting a
caller move funds between available and reserved outside a hold would break the
"aggregate reserved equals open holds" invariant.

KEYS:
  1. balance:{user_id}
  2. ledger_seq:{user_id}:{asset}
  3. account_ledger
  4. split:wallet_op:{biz_id}

ARGV:
  1. user_id
  2. asset
  3. action (ADD|SUB)
  4. amount
  5. reason
  6. biz_id
  7. timestamp_ms
  8. request_hash

The business id is the durable identity. Replaying it with the same hash returns
the first result; a different hash is REQUEST_HASH_MISMATCH.
]]

local cjson = cjson

local balance_key = KEYS[1]
local ledger_seq_key = KEYS[2]
local ledger_stream = KEYS[3]
local op_key = KEYS[4]

local user_id = ARGV[1]
local asset = ARGV[2]
local action = ARGV[3]
local amount = tonumber(ARGV[4])
local reason = ARGV[5]
local biz_id = ARGV[6]
local timestamp = tonumber(ARGV[7]) or 0
local request_hash = ARGV[8]

if not user_id or user_id == '' or not asset or asset == '' then
  return fail('INVALID_ARGUMENTS')
end
if action ~= 'ADD' and action ~= 'SUB' then
  return fail('INVALID_ACTION')
end
if not amount or amount <= 0 then
  return fail('INVALID_AMOUNT')
end
if not biz_id or biz_id == '' then
  return fail('INVALID_ARGUMENTS')
end

local stored_hash = redis.call('HGET', op_key, 'request_hash')
if stored_hash then
  if stored_hash ~= request_hash then
    return fail('REQUEST_HASH_MISMATCH')
  end
  local stored_result = redis.call('HGET', op_key, 'result')
  if stored_result then
    local first = cjson.decode(stored_result)
    first.replayed = true
    return cjson.encode(first)
  end
end

local avail_field = asset .. ':available'
local reserved_field = asset .. ':reserved'
local available = as_number(redis.call('HGET', balance_key, avail_field))
local reserved = as_number(redis.call('HGET', balance_key, reserved_field))

local new_available
if action == 'ADD' then
  new_available = available + amount
else
  if amount > available then
    return cjson.encode({
      ok = false,
      error = 'INSUFFICIENT_FUNDS',
      asset = asset,
      required = fmt(amount),
      available = fmt(available)
    })
  end
  new_available = available - amount
end
if new_available < 0 then return fail('BALANCE_UNDERFLOW') end

redis.call('HSET', balance_key, avail_field, fmt(new_available))
local seq = redis.call('INCR', ledger_seq_key)
redis.call('XADD', ledger_stream, '*',
  'user_id', user_id,
  'asset', asset,
  'action', action,
  'amount', fmt(amount),
  'new_available', fmt(new_available),
  'new_reserved', fmt(reserved),
  'reason', reason or 'MANUAL',
  'ts', tostring(timestamp),
  'sequence', tostring(seq),
  'biz_id', biz_id)

local result = {
  ok = true,
  user_id = user_id,
  asset = asset,
  action = action,
  amount = fmt(amount),
  available = fmt(new_available),
  reserved = fmt(reserved),
  biz_id = biz_id,
  replayed = false
}
redis.call('HSET', op_key,
  'biz_id', biz_id,
  'request_hash', request_hash,
  'result', cjson.encode(result),
  'updated_at', tostring(timestamp))

return cjson.encode(result)
