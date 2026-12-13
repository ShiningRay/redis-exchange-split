--[[
_common.lua is prepended to every other script by ScriptRegistry.

It contains only pure helpers: no Redis reads or writes, no globals leaking
between scripts. Keeping the numeric helpers in one file is what guarantees the
matching side and the account side format and round money identically.
]]

local cjson = cjson

-- Lua numbers are doubles. Every intermediate stays below this bound so scaled
-- integers remain exactly representable.
local PRECISION_BOUND = 9000000000000000

local function fmt(n)
  if n == nil then return '0' end
  if n == 0 then return '0' end
  return string.format('%.0f', n)
end

local function to_map(array)
  local map = {}
  for i = 1, #array, 2 do
    map[array[i]] = array[i + 1]
  end
  return map
end

local function as_number(value)
  if value == nil then return 0 end
  return tonumber(value) or 0
end

local function would_overflow_mul(a, b)
  if a <= 0 or b <= 0 then return false end
  if a >= PRECISION_BOUND or b >= PRECISION_BOUND then return true end
  return (a * b) > PRECISION_BOUND
end

local function overflow_payload(context, a, b)
  return {
    ok = false,
    error = 'PRECISION_OVERFLOW',
    details = context .. ': ' .. fmt(a) .. ' * ' .. fmt(b)
  }
end

-- balance_scale must be an exact integer multiple of the market scale.
local function compute_factor(balance_scale, market_scale)
  if market_scale <= 0 or balance_scale <= 0 then return 0 end
  local quotient = math.floor(balance_scale / market_scale)
  if quotient <= 0 then return 0 end
  if quotient * market_scale ~= balance_scale then return 0 end
  return quotient
end

-- Fee in balance units, floored once, using an exact decomposition that avoids
-- multiplying a large balance by the bps before dividing.
local function fee_from_balance(amount_balance, fee_bps)
  if amount_balance <= 0 or fee_bps == nil or fee_bps <= 0 then return 0 end
  local whole = math.floor(amount_balance / 10000)
  local remainder = amount_balance - whole * 10000
  if would_overflow_mul(whole, fee_bps) then return nil end
  return (whole * fee_bps) + math.floor((remainder * fee_bps) / 10000)
end

local function encode(envelope)
  return cjson.encode(envelope)
end

local function fail(code, extra)
  local envelope = { ok = false, error = code }
  if extra then
    for key, value in pairs(extra) do envelope[key] = value end
  end
  return cjson.encode(envelope)
end

local function ok(envelope)
  envelope.ok = true
  return cjson.encode(envelope)
end
