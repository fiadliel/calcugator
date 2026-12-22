-- One hash field per occupied slice, indexed by absolute expiry and payer.
-- Reads and rejected requests must never commit a rotation or a debit.
local edits = {}
local function width(b) return b.period*1000/b.offset end
local function firstAt(b) return b.first and b.first*width(b) or 0 end
local function lastAt(b) return b.last*width(b) end
local function field(name,index) return index..':'..name end
local function read(b,index)
    local raw = redis.call('HGET',KEYS[9],field(edits[b].name,index))
    if raw then return unpack(cmsgpack.unpack(raw)) end
    return 0,0
end
local function remove(name,first,last)
    if not first or first > last then return end
    local fields = {}
    for i=first,last do fields[#fields+1] = field(name,i) end
    redis.call('HDEL',KEYS[9],unpack(fields))
end
local function decodeBucket(raw)
    if string.byte(raw) == 123 then return cjson.decode(raw) end
    return cmsgpack.unpack(raw)
end
local function idleBucket(name)
    local raw = redis.call('HGET',buckets,name)
    if raw then
        local b = decodeBucket(raw)
        remove(name,b.first,b.last)
    end
    redis.call('HDEL',buckets,name)
end
local function encodeBucket(b)
    if b.kind == 'sliding' then return cmsgpack.pack(b) end
    return cjson.encode(b)
end
local function flush(b)
    local e = edits[b]
    if not e then return end
    remove(e.name,e.first,e.through)
    if e.index then
        local key = field(e.name,e.index)
        if e.total == 0 then redis.call('HDEL',KEYS[9],key)
        else redis.call('HSET',KEYS[9],key,cmsgpack.pack({e.total,e.held})) end
    end
end
local function trim(b)
    while b.first <= b.last and read(b,b.first) == 0 do b.first = b.first+1 end
    while b.first <= b.last and read(b,b.last) == 0 do b.last = b.last-1 end
    if b.first > b.last then b.first,b.last = nil,nil end
end
local function rotate(b,name)
    local e = {name=name}
    edits[b] = e
    if not b.first or firstAt(b) > now then return end
    e.first,e.through = b.first,math.min(b.last,math.floor(now/width(b)))
    if e.through == b.last then
        b.spent,b.held,b.first,b.last = 0,0,nil,nil
        return
    end
    for i=e.first,e.through do
        local total,held = read(b,i)
        b.spent,b.held = b.spent-total+held,b.held-held
    end
    b.first = e.through+1
    trim(b)
end
local function debit(b,p)
    local index = expiry(p,now)/width(b)
    local total,held = read(b,index)
    local e = edits[b]
    e.index,e.total,e.held = index,total+p[DEBIT],held+p[DEBIT]
    b.first,b.last = b.first or index,index
    b.held = b.held+p[DEBIT]
end
local function releaseSlice(b,p,admitted,used)
    local at = expiry(p,admitted)
    if at <= now then return end
    local index = at/width(b)
    local total,held = read(b,index)
    if held < p[DEBIT] then error('missing sliding debit') end
    local e = edits[b]
    e.index,e.total,e.held = index,total-p[DEBIT]+used,held-p[DEBIT]
    b.held,b.spent = b.held-p[DEBIT],b.spent+used
    if e.total == 0 then
        if index == b.first then b.first = b.first+1 end
        if index == b.last then b.last = b.last-1 end
        trim(b)
    end
end
local function delay(b,missing)
    for i=b.first,b.last do
        missing = missing-read(b,i)
        if missing <= 0 then return math.ceil((i*width(b)-now)/1000) end
    end
    error('missing sliding counters')
end
