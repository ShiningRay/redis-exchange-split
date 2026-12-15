--[[
declare_intent.lua fences an order id on the matching side, validates the
request, and computes the exact reservation the account side must create.

Doing validation and reservation arithmetic here has two purposes:
  * every rejection in `declare_intent` happens before any funds move;
  * the matching and account domains cannot disagree about the reservation
    because the account side is handed the number this script persisted.

KEYS:
  1. split:intent:{order_id}
  2. split:epoch:{symbol}
  3. market:{symbol}
  4. asset:{base_asset}
  5. asset:{quote_asset}
  6. user_fees:{user_id}

ARGV:
  1. order_id
  2. user_id
  3. symbol
  4. side
  5. order_type
  6. price_limit (limit price, or price cap for MARKET BUY)
  7. quantity
  8. request_hash
  9. timestamp_ms

States: DECLARED -> RESERVED -> MATCHED, with ABORTED reachable before a match
commits. Replaying the same request returns the stored result; a different
request hash for the same order id is REQUEST_HASH_MISMATCH.
]]

local cjson = cjson

local intent_key = KEYS[1]
local epoch_key = KEYS[2]
local market_key = KEYS[3]
local base_asset_key = KEYS[4]
local quote_asset_key = KEYS[5]
local user_fees_key = KEYS[6]

local order_id = ARGV[1]
local user_id = ARGV[2]
local symbol = ARGV[3]
local side = ARGV[4]
local order_type = ARGV[5]
local price_limit = tonumber(ARGV[6]) or 0
local quantity = tonumber(ARGV[7])
local request_hash = ARGV[8]
local timestamp = tonumber(ARGV[9]) or 0

if not order_id or order_id == '' or not request_hash or request_hash == '' then
  return fail('INVALID_ARGUMENTS')
end
if side ~= 'BUY' and side ~= 'SELL' then return fail('INVALID_SIDE') end
if order_type ~= 'LIMIT' and order_type ~= 'MARKET' then return fail('INVALID_ORDER_TYPE') end
if not quantity or quantity <= 0 then return fail('INVALID_PRICE_OR_QUANTITY') end

local existing_hash = redis.call('HGET', intent_key, 'request_hash')
if existing_hash then
  -- A legacy terminal tombstone migrated as an ABORTED intent blocks ID reuse,
  -- matching the legacy DUPLICATE_ORDER_ID semantics.
  if redis.call('HGET', intent_key, 'legacy_terminal') == '1' then
    return fail('DUPLICATE_ORDER_ID')
  end
  if existing_hash ~= request_hash then
    return fail('REQUEST_HASH_MISMATCH')
  end
  local state = redis.call('HGET', intent_key, 'state')
  return cjson.encode({
    ok = true,
    order_id = order_id,
    state = state,
    epoch = redis.call('HGET', intent_key, 'epoch') or '',
    request_hash = request_hash,
    reserved_asset = redis.call('HGET', intent_key, 'reserved_asset') or '',
    reserved_amount = redis.call('HGET', intent_key, 'reserved_amount') or '0',
    match_result = redis.call('HGET', intent_key, 'match_result'),
    abort_reason = redis.call('HGET', intent_key, 'abort_reason') or '',
    replayed = true
  })
end

-- Validation-only zone.
local is_market = order_type == 'MARKET'
local is_buy = side == 'BUY'
local has_price_limit = price_limit > 0

if not is_market and not has_price_limit then
  return fail('INVALID_PRICE_OR_QUANTITY')
end
if is_market and is_buy and not has_price_limit then
  return fail('PRICE_CAP_REQUIRED')
end

local market = to_map(redis.call('HGETALL', market_key))
if next(market) == nil then
  return fail('UNKNOWN_MARKET')
end
local market_status = market['status']
if market_status == 'MAINTENANCE' then
  return fail('MARKET_MAINTENANCE')
end
if market_status ~= 'OPEN' then
  return fail('MARKET_HALTED')
end

local base_asset = market['base_asset']
local quote_asset = market['quote_asset']
local quantity_scale = tonumber(market['quantity_scale'] or '1')
local price_scale = tonumber(market['price_scale'] or '1')
local min_qty = tonumber(market['min_qty'] or '0')
local min_notional = tonumber(market['min_notional'] or '0')

local base_asset_map = to_map(redis.call('HGETALL', base_asset_key))
local quote_asset_map = to_map(redis.call('HGETALL', quote_asset_key))
if next(base_asset_map) == nil or next(quote_asset_map) == nil then
  return fail('ASSET_NOT_CONFIGURED')
end
local base_factor = compute_factor(tonumber(base_asset_map['balance_scale'] or '0'), quantity_scale)
local quote_factor = compute_factor(tonumber(quote_asset_map['balance_scale'] or '0'), price_scale)
if base_factor == 0 or quote_factor == 0 then
  return fail('ASSET_SCALE_MISMATCH')
end

if quantity < min_qty then
  return fail('MIN_QTY_NOT_SATISFIED')
end
if has_price_limit and would_overflow_mul(price_limit, quantity) then
  return cjson.encode(overflow_payload('price_limit * quantity', price_limit, quantity))
end
if not is_market then
  local notional = math.floor((price_limit * quantity) / quantity_scale)
  if notional < min_notional then
    return fail('MIN_NOTIONAL_NOT_SATISFIED')
  end
end

-- Exact reservation, in balance units.
local reserve_asset, reserve_amount
if is_buy then
  reserve_asset = quote_asset
  local quote_units = math.floor((price_limit * quantity) / quantity_scale)
  if would_overflow_mul(quote_units, quote_factor) then
    return cjson.encode(overflow_payload('reserve_quote * quote_factor', quote_units, quote_factor))
  end
  reserve_amount = quote_units * quote_factor
else
  reserve_asset = base_asset
  if would_overflow_mul(quantity, base_factor) then
    return cjson.encode(overflow_payload('quantity * base_factor', quantity, base_factor))
  end
  reserve_amount = quantity * base_factor
end
if reserve_amount <= 0 then
  return fail('INVALID_PRICE_OR_QUANTITY')
end

local epoch = redis.call('GET', epoch_key)
if not epoch then
  epoch = '1'
  redis.call('SET', epoch_key, epoch)
end

redis.call('HSET', intent_key,
  'order_id', order_id,
  'user_id', user_id,
  'symbol', symbol,
  'side', side,
  'order_type', order_type,
  'price', fmt(price_limit),
  'quantity', fmt(quantity),
  'request_hash', request_hash,
  'state', 'DECLARED',
  'epoch', epoch,
  'reserved_asset', reserve_asset,
  'reserved_amount', fmt(reserve_amount),
  'created_at', tostring(timestamp),
  'updated_at', tostring(timestamp))

return cjson.encode({
  ok = true,
  order_id = order_id,
  state = 'DECLARED',
  epoch = epoch,
  request_hash = request_hash,
  reserved_asset = reserve_asset,
  reserved_amount = fmt(reserve_amount),
  replayed = false
})
