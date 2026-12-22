-- Only the untimed pass uses these wrappers. Count the bytes crossing
-- between Lua and Redis for hash values, including repeated accesses.
local reads,writes,got,put = 0,0,0,0
local function get(key,field)
    local value = redis.call('HGET',key,field)
    reads = reads+1
    if value then got = got+#value end
    return value
end
local function set(key,field,value)
    writes,put = writes+1,put+#value
    return redis.call('HSET',key,field,value)
end
local function run()
