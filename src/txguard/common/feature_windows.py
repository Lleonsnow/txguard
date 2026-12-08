from __future__ import annotations

from dataclasses import dataclass

from redis.asyncio import Redis
from redis.commands.core import AsyncScript

from txguard.domain.features import WindowSnapshot
from txguard.events.transaction import TransactionCreated

# KEYS: tx(1h zset), countries, devices, buckets(hash), snap(hash: member -> result)
# Exact 1m/1h from tx zset; 24h aggregates from hourly hash buckets.
# Redelivery of the same transaction returns the cached snapshot and changes nothing.
UPDATE_WINDOWS = """
local tx_key = KEYS[1]
local countries_key = KEYS[2]
local devices_key = KEYS[3]
local buckets_key = KEYS[4]
local snap_key = KEYS[5]
local ts = tonumber(ARGV[1])
local member = ARGV[2]
local amount = tonumber(ARGV[3])
local country = ARGV[4]
local device = ARGV[5]
local cutoff_1m = ts - 60
local cutoff_1h = ts - 3600
local cutoff_24h = ts - 86400
local cutoff_30d = ts - 2592000
local before_ts = '(' .. ARGV[1]
local hour = math.floor(ts / 3600)

local cached = redis.call('HGET', snap_key, member)
if cached then return cjson.decode(cached) end

-- exact 1m/1h from short zset
local prior = redis.call('ZRANGEBYSCORE', tx_key, cutoff_1h, before_ts, 'WITHSCORES')
local tx_count_1m = 0
local tx_count_1h = 0
local amount_sum_1h = 0.0
for i = 1, #prior, 2 do
  local m = prior[i]
  local score = tonumber(prior[i + 1])
  local sep = string.find(m, ':')
  local amt = 0.0
  if sep then
    amt = tonumber(string.sub(m, sep + 1)) or 0.0
  end
  if score >= cutoff_1m then tx_count_1m = tx_count_1m + 1 end
  tx_count_1h = tx_count_1h + 1
  amount_sum_1h = amount_sum_1h + amt
end

-- 24h from hourly buckets (current hour + 23 previous)
local amount_sum_24h = 0.0
local tx_count_24h = 0
for h = hour - 23, hour do
  local c = redis.call('HGET', buckets_key, 'c:' .. h)
  local s = redis.call('HGET', buckets_key, 's:' .. h)
  if c then tx_count_24h = tx_count_24h + tonumber(c) end
  if s then amount_sum_24h = amount_sum_24h + tonumber(s) end
end

local last_raw = redis.call('HGET', buckets_key, 'last_ts')
local last_ts = nil
if last_raw then last_ts = tonumber(last_raw) end

local countries = redis.call('ZRANGEBYSCORE', countries_key, cutoff_24h, before_ts)
local devices = redis.call('ZRANGEBYSCORE', devices_key, cutoff_24h, before_ts)
local device_seen = redis.call('ZSCORE', devices_key, device)
local is_new_device = 1
if device_seen then is_new_device = 0 end

local country_set = {}
for _, c in ipairs(countries) do country_set[c] = true end
country_set[country] = true
local country_count = 0
for _ in pairs(country_set) do country_count = country_count + 1 end

local device_set = {}
for _, d in ipairs(devices) do device_set[d] = true end
device_set[device] = true
local device_count = 0
for _ in pairs(device_set) do device_count = device_count + 1 end

-- update exact 1h window
redis.call('ZADD', tx_key, ts, member)
local expired = redis.call('ZRANGEBYSCORE', tx_key, '-inf', '(' .. cutoff_1h)
for _, m in ipairs(expired) do redis.call('HDEL', snap_key, m) end
redis.call('ZREMRANGEBYSCORE', tx_key, '-inf', '(' .. cutoff_1h)
redis.call('EXPIRE', tx_key, 3700)

-- update hourly buckets
redis.call('HINCRBY', buckets_key, 'c:' .. hour, 1)
redis.call('HINCRBYFLOAT', buckets_key, 's:' .. hour, amount)
if last_ts == nil or ts > last_ts then redis.call('HSET', buckets_key, 'last_ts', tostring(ts)) end
-- drop buckets older than 24h
for h = hour - 48, hour - 24 do
  redis.call('HDEL', buckets_key, 'c:' .. h, 's:' .. h)
end
redis.call('EXPIRE', buckets_key, 90000)

redis.call('ZADD', countries_key, 'GT', ts, country)
redis.call('ZREMRANGEBYSCORE', countries_key, '-inf', cutoff_24h)
redis.call('EXPIRE', countries_key, 86400)

redis.call('ZADD', devices_key, 'GT', ts, device)
redis.call('ZREMRANGEBYSCORE', devices_key, '-inf', cutoff_30d)
redis.call('EXPIRE', devices_key, 2592000)

local seconds_since = -1
if last_ts and ts - last_ts >= 0 and ts - last_ts <= 86400 then seconds_since = ts - last_ts end

local result = {
  tx_count_1m,
  tx_count_1h,
  tostring(amount_sum_1h),
  tostring(amount_sum_24h),
  tx_count_24h,
  country_count,
  device_count,
  tostring(seconds_since),
  is_new_device
}
redis.call('HSET', snap_key, member, cjson.encode(result))
redis.call('EXPIRE', snap_key, 3700)
return result
"""


@dataclass(frozen=True)
class RedisWindowResult:
    snapshot: WindowSnapshot


_scripts: dict[int, AsyncScript] = {}


async def update_windows(redis: Redis, tx: TransactionCreated) -> WindowSnapshot:
    ts = tx.created_at.timestamp()
    amount = float(tx.amount)
    member = f"{tx.transaction_id}:{amount}"
    account = tx.account_id
    script = _scripts.get(id(redis))
    if script is None:
        script = _scripts[id(redis)] = redis.register_script(UPDATE_WINDOWS)
    result = await script(
        keys=[
            f"feat:{account}:tx",
            f"feat:{account}:countries",
            f"feat:{account}:devices",
            f"feat:{account}:buckets",
            f"feat:{account}:snap",
        ],
        args=[str(ts), member, str(amount), tx.country, tx.device_id],
    )
    seconds_raw = float(result[7])
    return WindowSnapshot(
        tx_count_1m=int(result[0]),
        tx_count_1h=int(result[1]),
        amount_sum_1h=float(result[2]),
        amount_sum_24h=float(result[3]),
        tx_count_24h=int(result[4]),
        distinct_countries_24h=int(result[5]),
        distinct_devices_24h=int(result[6]),
        seconds_since_last_tx=None if seconds_raw < 0 else seconds_raw,
        is_new_device=bool(int(result[8])),
    )
