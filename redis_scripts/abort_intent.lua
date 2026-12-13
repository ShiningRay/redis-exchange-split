--[[
abort_intent.lua fences an intent that must never match.

When a hold already exists, the abort emits a complete settlement batch (one
release plus one final order result) inside the matching domain. The account
worker then applies it through the same settlement path as every other release,
so a rejected order's funds return exactly once even if the caller crashed.

KEYS:
  1. split:intent:{order_id}
  2. split:epoch:{symbol}
  3. split:outbox_seq:{symbol}
  4. split:settlement_outbox:{symbol}
  5. split:outbox_index:{symbol}
  6. split:batch_seq:{symbol}

ARGV:
  1. order_id
  2. request_hash
  3. reason
  4. timestamp_ms
  5. user_id
  6. release_asset ('' when no hold exists)
  7. release_amount ('0' when no hold exists)
]]

local cjson = cjson

local intent_key = KEYS[1]
local epoch_key = KEYS[2]
local outbox_seq_key = KEYS[3]
local outbox_stream_key = KEYS[4]
local outbox_index_key = KEYS[5]
local batch_seq_key = KEYS[6]

local order_id = ARGV[1]
local request_hash = ARGV[2]
local reason = ARGV[3] or 'ABORTED'
local timestamp = tonumber(ARGV[4]) or 0
local user_id = ARGV[5]
local release_asset = ARGV[6]
local release_amount = tonumber(ARGV[7]) or 0

local stored_hash = redis.call('HGET', intent_key, 'request_hash')
if not stored_hash then
  return fail('UNKNOWN_ORDER')
end
local state = redis.call('HGET', intent_key, 'state')
if state == 'MATCHED' then
  return fail('INTENT_STATE_CONFLICT', { state = state })
end
if stored_hash ~= request_hash then
  return fail('REQUEST_HASH_MISMATCH')
end

local abort_result = redis.call('HGET', intent_key, 'abort_result')
if state == 'ABORTED' and abort_result then
  local first = cjson.decode(abort_result)
  first.replayed = true
  return cjson.encode(first)
end
if state == 'ABORTED' then
  return cjson.encode({ ok = true, order_id = order_id, state = 'ABORTED', replayed = true })
end

local symbol = redis.call('HGET', intent_key, 'symbol')
local intent_epoch = redis.call('HGET', intent_key, 'epoch') or redis.call('GET', epoch_key) or '1'
local current_epoch = redis.call('GET', epoch_key)
-- An unmatched intent may always be aborted, including after an epoch change.
-- Its release event is authored under the live epoch so the account side can
-- apply it; the old epoch can no longer settle or match anything.
if current_epoch and intent_epoch and current_epoch ~= intent_epoch then
  intent_epoch = current_epoch
end
local batch_id = ''
local event_count = 0
local events = {}

if release_amount > 0 then
  if not release_asset or release_asset == '' then
    return fail('RECOVERY_REQUIRED', { reason = 'missing_release_asset' })
  end
  local batch_number = (tonumber(redis.call('GET', batch_seq_key) or '0') or 0) + 1
  batch_id = symbol .. ':' .. fmt(batch_number)
  local starting_outbox_seq = tonumber(redis.call('GET', outbox_seq_key) or '0') or 0
  local hold_seq = (tonumber(redis.call('GET', 'split:hold_seq:' .. order_id) or '0') or 0) + 1

  local function build(index, count, seq, event_type)
    return {
      schema_version = '1',
      event_type = event_type,
      event_id = symbol .. ':' .. fmt(tonumber(intent_epoch)) .. ':' .. fmt(seq),
      symbol = symbol,
      epoch = fmt(tonumber(intent_epoch)),
      event_seq = fmt(seq),
      match_seq = fmt(seq),
      batch_id = batch_id,
      event_index = fmt(index),
      event_count = fmt(count),
      order_id = order_id,
      occurred_at = tostring(timestamp),
      config_version = redis.call('HGET', 'market:' .. symbol, 'config_version') or '0',
      hold_updates = {},
      legs = {},
      fees = {}
    }
  end

  event_count = 2
  local release = build(1, 2, starting_outbox_seq + 1, 'HOLD_RELEASE')
  release.legs = {
    { order_id = order_id, user_id = user_id, asset = release_asset, action = 'UNLOCK',
      reason = 'ABORT_RELEASE', reserved = fmt(-release_amount), available = fmt(release_amount) }
  }
  release.hold_updates = { { order_id = order_id, hold_seq = fmt(hold_seq) } }
  events[1] = release

  local result_event = build(2, 2, starting_outbox_seq + 2, 'ORDER_RESULT')
  result_event.order_status = 'REJECTED'
  result_event.order_remaining = '0'
  result_event.terminal = '1'
  result_event.hold_remaining = '0'
  events[2] = result_event

  -- Commit the outbox before flipping the intent: a crash between the two leaves
  -- a replayable idempotent abort, never a lost release.
  for _, payload in ipairs(events) do
    local encoded = cjson.encode(payload)
    local stream_id = redis.call('XADD', outbox_stream_key, '*', 'payload', encoded)
    redis.call('HSET', outbox_index_key, payload.event_seq, stream_id)
  end
  redis.call('SET', outbox_seq_key, fmt(starting_outbox_seq + event_count))
  redis.call('SET', batch_seq_key, fmt(batch_number))
  redis.call('SET', 'split:hold_seq:' .. order_id, fmt(hold_seq))
end

local response = {
  ok = true,
  order_id = order_id,
  state = 'ABORTED',
  symbol = symbol,
  epoch = fmt(tonumber(intent_epoch)),
  reason = reason,
  batch_id = batch_id,
  event_count = fmt(event_count),
  settlement_status = event_count > 0 and 'PENDING_SETTLEMENT' or 'NOT_REQUIRED',
  replayed = false
}

redis.call('HSET', intent_key,
  'state', 'ABORTED',
  'abort_reason', reason,
  'abort_result', cjson.encode(response),
  'updated_at', tostring(timestamp))

return cjson.encode(response)
