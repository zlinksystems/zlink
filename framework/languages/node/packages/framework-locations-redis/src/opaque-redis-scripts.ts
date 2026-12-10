import {
  MAX_TIME_MS,
  STORE_COUNTER_MAX,
  STORE_COUNTER_MAX_BYTES,
  ZLINK_PROVIDER_ENCODED_SCAN_ITEM_OVERHEAD_BYTES,
  ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES
} from './framework-internal';
const REDIS_MILLISECONDS_PER_SECOND = 1000;
const REDIS_MICROSECONDS_PER_MILLISECOND = 1000;
const REDIS_CLEANUP_RETRY_DELAY_MS = 1000;
const REDIS_EXPIRED_SNAPSHOT_BATCH_SIZE = 128;
const REDIS_ROW_COMPACTION_ENTRY_LIMIT = 128;
const REDIS_SCAN_MINIMUM_WORK_BUDGET = 128;
const REDIS_SCAN_WORK_BUDGET_MULTIPLIER = 4;
const REDIS_CLEANUP_BATCH_SIZE = 32;
const REDIS_RECORD_RETENTION_MS = 60000;
const REDIS_SCAN_SNAPSHOT_RETENTION_MS = 60000;
const REDIS_MAX_SCAN_SNAPSHOTS = 4096;
const REDIS_UTF8_PREFIX_UPPER_BOUND_BYTE = 0xff;

export const REDIS_RETENTION_RANGE_ERROR = 'ZLINK_RETENTION_RANGE Store expiry exceeds its range.';

export const REDIS_STORE_TOKEN = Object.freeze({
  Conflict: 'conflict',
  Corrupt: 'corrupt',
  Backlog: 'backlog',
  Applied: 'applied',
  Expired: 'expired',
  Capacity: 'capacity',
  Page: 'page',
  AlreadyStored: 'alreadyStored',
  Stored: 'stored',
  Missing: 'missing',
  Value: 'value',
  Version: 'version',
  SumAtMost: 'sumAtMost',
  Put: 'put',
  Add: 'add',
  Delete: 'delete'
} as const);

const PROLOGUE = `
if redis.replicate_commands then redis.replicate_commands() end
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * ${REDIS_MILLISECONDS_PER_SECOND} + math.floor(tonumber(time[2]) / ${REDIS_MICROSECONDS_PER_MILLISECOND})
`;

// Redis scripts use their own TIME for the absolute Store expiry.
const RETENTION_EXPIRY = `
local function storeExpiry(retention)
    local expiry = nowMs + tonumber(retention)
    if expiry <= ${MAX_TIME_MS} then return expiry end
end
local function retentionRangeError()
    return redis.error_reply('${REDIS_RETENTION_RANGE_ERROR}')
end
`;

// Shared decode helper. Every opaque row is a Redis ZSET append-log; the
// member with the highest score (the provider's monotonically increasing
// INCR sequence) is current. Each member is a 1-byte format tag (0x01)
// followed by a cmsgpack array {originalKey, rawBytes, version,
// expiresAtMs, tombstone}. expiresAtMs == 0 means no expiry (unsigned int
// family, never negative). tombstone is a real MessagePack bool.
// Unrecognized format tags fail explicitly rather than guessing how to
// read the value (21-location-runtime.md#2.4, 22-location-store-redis.md#7).
const DECODE_HELPERS = `
local function decodeMember(raw)
    if string.byte(raw, 1) ~= 1 then
        return redis.error_reply('zlink opaque record: unrecognized format tag')
    end
    return cmsgpack.unpack(string.sub(raw, 2))
end

local function liveRecordAt(rowKey, referenceMs)
    local members = redis.call('ZREVRANGE', rowKey, 0, 0)
    if #members == 0 then return nil end
    local record = decodeMember(members[1])
    local expiresAtMs = tonumber(record[4])
    if record[5] == true or (expiresAtMs > 0 and expiresAtMs <= referenceMs) then
        return nil
    end
    return record
end

local function encodeMember(originalKey, bytes, version, expiresAtMs, tombstone)
    return string.char(1) .. cmsgpack.pack({
        originalKey, bytes, version, expiresAtMs, tombstone
    })
end
`;

export const OPAQUE_READ_SCRIPT = Buffer.from(
  PROLOGUE +
    DECODE_HELPERS +
    `
local record = liveRecordAt(KEYS[1], nowMs)
if not record then return {0, nowMs} end
return {1, nowMs, record[1], record[2], record[3], tostring(tonumber(record[4]))}
`
);

// KEYS[1..6] = indexKey, mapKey, cleanupKey, sequenceKey, snapshotExpiryKey,
// snapshotBoundaryKey (private auxiliary keys, not part of the public
// contract). KEYS[7..] = the opaque record row keys referenced by
// conditions/mutations, in the order fixed by ARGV[1]/ARGV[2].
// ARGV[1] = JSON conditions: ['missing', keyIndex, originalKey]
//           | ['version', keyIndex, originalKey, expectedVersion]
//           | ['value', keyIndex, originalKey, expectedBytesArgIndex]
//           | ['sumAtMost', keyIndexes, decimalLimitMinusDelta]
// ARGV[2] = JSON mutation metadata (no raw bytes, JSON must stay text-safe):
//           ['put', keyIndex, originalKey, retentionMsOrFalse]
//           | ['delete', keyIndex, originalKey]
//           | ['add', keyIndex, originalKey, decimalDelta]
// ARGV[3..] = raw expected bytes for 'value' conditions, then raw bytes for
//             'put' mutations, each in request order.
const PRUNE_HISTORY_HELPER = `
local function pruneHistory(rowKey, minimumBoundary)
    if minimumBoundary then
        local anchor = redis.call('ZREVRANGEBYSCORE', rowKey, minimumBoundary, '-inf', 'WITHSCORES', 'LIMIT', 0, 1)
        if #anchor == 2 then
            redis.call('ZREMRANGEBYSCORE', rowKey, '-inf', '(' .. anchor[2])
        end
    else
        redis.call('ZREMRANGEBYRANK', rowKey, 0, -2)
    end
end
`;

const CLEANUP_AND_BOUNDARY =
  PRUNE_HISTORY_HELPER +
  `
local expiredSnapshots = redis.call('ZRANGEBYSCORE', snapshotExpiryKey, '-inf', nowMs, 'LIMIT', 0, ${REDIS_EXPIRED_SNAPSHOT_BATCH_SIZE})
for _, snapshotId in ipairs(expiredSnapshots) do
    redis.call('ZREM', snapshotExpiryKey, snapshotId)
    redis.call('ZREM', snapshotBoundaryKey, snapshotId)
end
local minimumBoundary = nil
local boundaryEntry = redis.call('ZRANGE', snapshotBoundaryKey, 0, 0, 'WITHSCORES')
if #boundaryEntry == 2 then minimumBoundary = tonumber(boundaryEntry[2]) end

local due = redis.call('ZRANGEBYSCORE', cleanupKey, '-inf', nowMs, 'LIMIT', 0, ${REDIS_CLEANUP_BATCH_SIZE})
for _, original in ipairs(due) do
    local rowKey = redis.call('HGET', mapKey, original)
    local members = {}
    if rowKey then
        members = redis.call('ZREVRANGE', rowKey, 0, 0, 'WITHSCORES')
    end
    if #members == 0 then
        redis.call('ZREM', indexKey, original)
        redis.call('HDEL', mapKey, original)
        redis.call('ZREM', cleanupKey, original)
    elseif minimumBoundary then
        pruneHistory(rowKey, minimumBoundary)
        redis.call('ZADD', cleanupKey, nowMs + ${REDIS_CLEANUP_RETRY_DELAY_MS}, original)
    else
        local record = decodeMember(members[1])
        local expiresAtMs = tonumber(record[4])
        if record[5] == true or (expiresAtMs > 0 and expiresAtMs + ${REDIS_RECORD_RETENTION_MS} <= nowMs) then
            redis.call('DEL', rowKey)
            redis.call('ZREM', indexKey, original)
            redis.call('HDEL', mapKey, original)
            redis.call('ZREM', cleanupKey, original)
        else
            pruneHistory(rowKey, minimumBoundary)
            if expiresAtMs > 0 then
                redis.call('ZADD', cleanupKey, math.max(nowMs + ${REDIS_CLEANUP_RETRY_DELAY_MS}, expiresAtMs + ${REDIS_RECORD_RETENTION_MS}), original)
            else
                redis.call('ZREM', cleanupKey, original)
            end
        end
    end
end

`;

// With base 10^9, both limbs of the sum of up to 2,048 counters remain
// exact integers in Redis Lua's doubles. The encoder bounds the operands
// by the attainable results so the same representation covers comparisons.
const COUNTER_HELPERS = `
local base = 1000000000
local maximum = '${STORE_COUNTER_MAX}'

local function limbs(decimal)
    local sign = 1
    if string.sub(decimal, 1, 1) == '-' then
        sign = -1
        decimal = string.sub(decimal, 2)
    end
    return sign * (tonumber(string.sub(decimal, 1, -10)) or 0),
           sign * tonumber(string.sub(decimal, -9))
end

local function counterAt(index)
    local record = liveRecordAt(KEYS[index + 6], nowMs)
    if not record then return 0, 0 end
    local bytes = record[2]
    local length = #bytes
    if length == 0 or length > ${STORE_COUNTER_MAX_BYTES} or
       (length == ${STORE_COUNTER_MAX_BYTES} and bytes > maximum) or
       (length > 1 and string.sub(bytes, 1, 1) == '0') or
       string.find(bytes, '[^0-9]') then
        return nil
    end
    return limbs(bytes)
end

local function normalize(hi, lo)
    local carry = math.floor(lo / base)
    return hi + carry, lo - carry * base
end

local function sumAtMost(indices, threshold)
    local hi, lo = 0, 0
    for _, index in ipairs(indices) do
        local currentHi, currentLo = counterAt(index)
        if not currentHi then return nil end
        hi = hi + currentHi
        lo = lo + currentLo
    end
    hi, lo = normalize(hi, lo)
    local limitHi, limitLo = normalize(limbs(threshold))
    return hi < limitHi or (hi == limitHi and lo <= limitLo)
end

local function addCounter(index, delta)
    local hi, lo = counterAt(index)
    if not hi then return nil end
    local deltaHi, deltaLo = limbs(delta)
    hi, lo = normalize(hi + deltaHi, lo + deltaLo)
    local maxHi, maxLo = limbs(maximum)
    if hi < 0 or hi > maxHi or (hi == maxHi and lo > maxLo) then return nil end
    if hi == 0 then return string.format('%.0f', lo) end
    return string.format('%.0f%09d', hi, lo)
end
`;

export const OPAQUE_WRITE_SCRIPT = Buffer.from(
  PROLOGUE +
    DECODE_HELPERS +
    COUNTER_HELPERS +
    RETENTION_EXPIRY +
    `
local indexKey = KEYS[1]
local mapKey = KEYS[2]
local cleanupKey = KEYS[3]
local sequenceKey = KEYS[4]
local snapshotExpiryKey = KEYS[5]
local snapshotBoundaryKey = KEYS[6]

local conditions = cjson.decode(ARGV[1])
local mutations = cjson.decode(ARGV[2])

for _, mutation in ipairs(mutations) do
    if mutation[1] == '${REDIS_STORE_TOKEN.Put}' and mutation[4] ~= false then
        local expiry = storeExpiry(mutation[4])
        if not expiry then return retentionRangeError() end
        mutation[4] = expiry
    end
end

for _, condition in ipairs(conditions) do
    if condition[1] == '${REDIS_STORE_TOKEN.SumAtMost}' then
        local matched = sumAtMost(condition[2], condition[3])
        if matched == nil then return {'${REDIS_STORE_TOKEN.Corrupt}', nowMs} end
        if not matched then return {'${REDIS_STORE_TOKEN.Conflict}', nowMs} end
    else
        local record = liveRecordAt(KEYS[condition[2] + 6], nowMs)
        local currentVersion = record and record[3] or nil
        if condition[1] == '${REDIS_STORE_TOKEN.Missing}' then
            if currentVersion ~= nil then return {'${REDIS_STORE_TOKEN.Conflict}', nowMs} end
        elseif condition[1] == '${REDIS_STORE_TOKEN.Value}' then
            if not record or record[2] ~= ARGV[condition[4]] then
                return {'${REDIS_STORE_TOKEN.Conflict}', nowMs}
            end
        elseif currentVersion ~= condition[4] then
            return {'${REDIS_STORE_TOKEN.Conflict}', nowMs}
        end
    end
end

local added
for i, mutation in ipairs(mutations) do
    if mutation[1] == '${REDIS_STORE_TOKEN.Add}' then
        local bytes = addCounter(mutation[2], mutation[4])
        if not bytes then return {'${REDIS_STORE_TOKEN.Corrupt}', nowMs} end
        if not added then added = {} end
        added[i] = bytes
    end
end

` +
    CLEANUP_AND_BOUNDARY +
    `
for _, mutation in ipairs(mutations) do
    local rowKey = KEYS[mutation[2] + 6]
    pruneHistory(rowKey, minimumBoundary)
    if redis.call('ZCARD', rowKey) >= ${REDIS_ROW_COMPACTION_ENTRY_LIMIT} then
        return {'${REDIS_STORE_TOKEN.Backlog}', nowMs}
    end
end

local sequence = tostring(redis.call('INCR', sequenceKey))
local byteArg = 3
for _, condition in ipairs(conditions) do
    if condition[1] == '${REDIS_STORE_TOKEN.Value}' then byteArg = byteArg + 1 end
end
local result = {'${REDIS_STORE_TOKEN.Applied}', nowMs}
for i, mutation in ipairs(mutations) do
    local rowKey = KEYS[mutation[2] + 6]
    local originalKey = mutation[3]
    if mutation[1] ~= '${REDIS_STORE_TOKEN.Delete}' then
        local bytes
        local expiresAtMs = 0
        if mutation[1] == '${REDIS_STORE_TOKEN.Put}' then
            bytes = ARGV[byteArg]
            byteArg = byteArg + 1
            expiresAtMs = mutation[4] or 0
        else
            bytes = added[i]
        end
        redis.call('ZADD', rowKey, sequence, encodeMember(originalKey, bytes, sequence, expiresAtMs, false))
        redis.call('ZADD', indexKey, 0, originalKey)
        redis.call('HSET', mapKey, originalKey, rowKey)
        table.insert(result, originalKey)
        table.insert(result, sequence)
    else
        redis.call('ZADD', rowKey, sequence, encodeMember(originalKey, '', sequence, 0, true))
        redis.call('ZADD', indexKey, 0, originalKey)
        redis.call('HSET', mapKey, originalKey, rowKey)
    end
    local dueAt = nowMs + ${REDIS_CLEANUP_RETRY_DELAY_MS}
    local scheduled = redis.call('ZSCORE', cleanupKey, originalKey)
    if not scheduled or tonumber(scheduled) > dueAt then
        redis.call('ZADD', cleanupKey, dueAt, originalKey)
    end
end
return result
`
);

// Shared body for point-in-time paged scanning. KEYS[1]=indexKey,
// KEYS[2]=mapKey, KEYS[3]=snapshotKey, KEYS[4]=cleanupKey,
// KEYS[5]=sequenceKey, KEYS[6]=snapshotExpiryKey, KEYS[7]=snapshotBoundaryKey.
const SCAN_CLEANUP_AND_BOUNDARY =
  DECODE_HELPERS +
  `
local indexKey = KEYS[1]
local mapKey = KEYS[2]
local cleanupKey = KEYS[4]
local snapshotExpiryKey = KEYS[6]
local snapshotBoundaryKey = KEYS[7]
` +
  CLEANUP_AND_BOUNDARY;

const SCAN_PAGE_READ = `
local metadata = redis.call('HMGET', KEYS[3], 'now', 'boundary', 'prefix')
if not metadata[1] or metadata[3] ~= prefix then
    redis.call('ZREM', KEYS[6], snapshotId)
    redis.call('ZREM', KEYS[7], snapshotId)
    return {'${REDIS_STORE_TOKEN.Expired}'}
end
local snapshotNow = tonumber(metadata[1])
local boundary = tonumber(metadata[2])
local lower = '[' .. prefix
local upper = '[' .. prefix .. string.char(${REDIS_UTF8_PREFIX_UPPER_BOUND_BYTE})
if string.len(lastKey) > 0 then lower = '(' .. lastKey end
local workLimit = math.max(limit * ${REDIS_SCAN_WORK_BUDGET_MULTIPLIER}, ${REDIS_SCAN_MINIMUM_WORK_BUDGET})
local originals = redis.call('ZRANGEBYLEX', KEYS[1], lower, upper, 'LIMIT', 0, workLimit + 1)
local emitted = 0
local encodedBytes = 0
local examined = 0
local result = {'${REDIS_STORE_TOKEN.Page}', tostring(snapshotNow), ''}
while examined < #originals and examined < workLimit and emitted < limit do
    local original = originals[examined + 1]
    examined = examined + 1
    local rowKey = redis.call('HGET', KEYS[2], original)
    if rowKey then
        local members = redis.call('ZREVRANGEBYSCORE', rowKey, boundary, '-inf', 'LIMIT', 0, 1)
        if #members > 0 then
            local record = decodeMember(members[1])
            local expiresAtMs = tonumber(record[4])
            if record[1] == original and record[5] ~= true
                and (expiresAtMs == 0 or expiresAtMs > snapshotNow) then
                local value = record[2]
                local itemBytes = string.len(original) + string.len(value) + ${ZLINK_PROVIDER_ENCODED_SCAN_ITEM_OVERHEAD_BYTES}
                if emitted > 0 and encodedBytes + itemBytes > ${ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES} then
                    examined = examined - 1
                    break
                end
                table.insert(result, original)
                table.insert(result, value)
                table.insert(result, record[3])
                table.insert(result, tostring(expiresAtMs))
                encodedBytes = encodedBytes + itemBytes
                emitted = emitted + 1
            end
        end
    end
end

local hasMore = examined < #originals
if not hasMore and #originals > workLimit then hasMore = true end
if hasMore then
    result[3] = originals[examined]
else
    redis.call('DEL', KEYS[3])
    redis.call('ZREM', KEYS[6], snapshotId)
    redis.call('ZREM', KEYS[7], snapshotId)
end
return result
`;

// ARGV = [prefix, limit, snapshotId]
export const OPAQUE_SCAN_START_SCRIPT =
  PROLOGUE +
  SCAN_CLEANUP_AND_BOUNDARY +
  `
local prefix = ARGV[1]
local limit = tonumber(ARGV[2])
local snapshotId = ARGV[3]
local lastKey = ''

if redis.call('ZCARD', KEYS[6]) >= ${REDIS_MAX_SCAN_SNAPSHOTS} then
    return {'${REDIS_STORE_TOKEN.Capacity}'}
end
redis.call('DEL', KEYS[3])
local boundary = tonumber(redis.call('GET', KEYS[5]) or '0')
redis.call('HSET', KEYS[3], 'now', tostring(nowMs), 'boundary', tostring(boundary), 'prefix', prefix)
redis.call('PEXPIRE', KEYS[3], ${REDIS_SCAN_SNAPSHOT_RETENTION_MS})
redis.call('ZADD', KEYS[6], nowMs + ${REDIS_SCAN_SNAPSHOT_RETENTION_MS}, snapshotId)
redis.call('ZADD', KEYS[7], boundary, snapshotId)
` +
  SCAN_PAGE_READ;

// ARGV = [prefix, lastKeyHex, limit, snapshotId]
export const OPAQUE_SCAN_CONTINUE_SCRIPT =
  PROLOGUE +
  SCAN_CLEANUP_AND_BOUNDARY +
  `
local prefix = ARGV[1]
local lastKey = ARGV[2]
local limit = tonumber(ARGV[3])
local snapshotId = ARGV[4]

if redis.call('EXISTS', KEYS[3]) == 0 then
    redis.call('ZREM', KEYS[6], snapshotId)
    redis.call('ZREM', KEYS[7], snapshotId)
    return {'${REDIS_STORE_TOKEN.Expired}'}
end
` +
  SCAN_PAGE_READ;

// Relocation Store: raw-bytes STRING payloads at
// {prefix}:zlink-relocation-v1:blob:{reference}, with absolute Redis expiry
// (23-relocation-store-redis.md#8). KEYS[1] is the blob key -- the reference
// itself is already the key's last segment, so identity on retry is decided
// by comparing the stored bytes against ARGV[1].
const BLOB_EXPIRY =
  PROLOGUE +
  `
local expiresAt = redis.call('PEXPIRETIME', KEYS[1])
local isLive = expiresAt > nowMs
`;
export const BLOB_PUT_SCRIPT =
  BLOB_EXPIRY +
  RETENTION_EXPIRY +
  `
local newExpiry = storeExpiry(ARGV[2])
if not newExpiry then return retentionRangeError() end
if isLive then
    local existing = redis.call('GET', KEYS[1])
    if existing ~= ARGV[1] then
        return {'${REDIS_STORE_TOKEN.Conflict}', nowMs}
    end
    redis.call('PEXPIREAT', KEYS[1], newExpiry)
    return {'${REDIS_STORE_TOKEN.AlreadyStored}', nowMs, tostring(newExpiry)}
end
redis.call('SET', KEYS[1], ARGV[1], 'PXAT', newExpiry)
return {'${REDIS_STORE_TOKEN.Stored}', nowMs, tostring(newExpiry)}
`;

export const BLOB_READ_SCRIPT =
  BLOB_EXPIRY +
  `
if not isLive then return {0, nowMs} end
return {1, nowMs, redis.call('GET', KEYS[1]), tostring(expiresAt)}
`;

export const BLOB_RENEW_SCRIPT =
  BLOB_EXPIRY +
  RETENTION_EXPIRY +
  `
local newExpiry = storeExpiry(ARGV[1])
if not newExpiry then return retentionRangeError() end
if not isLive then return {0, nowMs} end
redis.call('PEXPIREAT', KEYS[1], newExpiry)
return {1, nowMs, tostring(newExpiry)}
`;
