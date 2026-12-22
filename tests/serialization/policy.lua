-- Keep the original policy comparison even for unpublished payers.
local function policy(b,name)
    local raw = redis.call('HGET',KEYS[9],name)
    b.cap,b.rate,b.kind,b.period,b.offset = unpack(cmsgpack.unpack(raw))
end
local function storePolicy(b,name)
    if b.fresh or op == 'publish' then
        redis.call('HSET',KEYS[9],name,cmsgpack.pack({b.cap,b.rate,b.kind,b.period,b.offset}))
    end
end
local function strip(b)
    b.fresh,b.cap,b.rate,b.kind,b.period,b.offset = nil,nil,nil,nil,nil,nil
    return b
end
