-- Atomic sliding-window blast-radius recorder/reader for multi-pod spring-dlt-deck clusters.
-- KEYS[1] = sorted set key (dltdeck:blastradius:<planId>)
-- KEYS[2] = monotonic sequence key (dltdeck:blastradius:seq:<planId>)
-- ARGV[1] = nowMillis (integer)
-- ARGV[2] = cutoffMillis (integer)
-- ARGV[3] = maxHistory (integer)
-- ARGV[4] = ttlMillis (integer)
-- ARGV[5] = action ("RECORD" | "EVAL")
-- ARGV[6] = isReDlt ("1" | "0", only used for RECORD)
-- Returns ordered list of members ("<seq>:<0|1>") oldest-to-newest within retention window.

local zkey = KEYS[1]
local skey = KEYS[2]
local now_ms = tonumber(ARGV[1])
local cutoff_ms = tonumber(ARGV[2])
local max_history = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])
local action = ARGV[5]
local is_redlt = ARGV[6]

redis.call('ZREMRANGEBYSCORE', zkey, '-inf', cutoff_ms - 1)

if action == 'RECORD' then
    local seq = redis.call('INCR', skey)
    local member = string.format('%016d:%s', seq, is_redlt)
    redis.call('ZADD', zkey, now_ms, member)
    local card = redis.call('ZCARD', zkey)
    if card > max_history then
        redis.call('ZREMRANGEBYRANK', zkey, 0, card - max_history - 1)
    end
    redis.call('PEXPIRE', zkey, ttl_ms)
    redis.call('PEXPIRE', skey, ttl_ms)
end

return redis.call('ZRANGE', zkey, 0, -1)
