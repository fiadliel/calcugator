-- Keep exact original request bytes, including during renewal and replay.
local function terms(key)
    return unpack(cmsgpack.unpack(redis.call('HGET',KEYS[9],key)))
end
local function receipt(raw,key)
    local r = cjson.decode(raw)
    r.payload,r.ttl,r.admitted = terms(key)
    r.opened = math.floor(r.admitted/1000)
    return r
end
local function metadata(r)
    r.payload,r.ttl,r.admitted,r.opened = nil,nil,nil,nil
    return cjson.encode(r)
end
