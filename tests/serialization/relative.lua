-- Benchmark-only sparse triples with a base expiry and relative indices.
local function width(b) return b.period*1000/b.offset end
local function firstAt(b)
    return b.slices and b.slices[1] and b.base+b.slices[1][1]*width(b) or 0
end
local function lastAt(b) return b.base+b.slices[#b.slices][1]*width(b) end
local function decodeBucket(raw) return cmsgpack.unpack(raw) end
local function encodeBucket(b) return cmsgpack.pack(b) end
local function rotate(b)
    b.slices = b.slices or {}
    if #b.slices == 0 or firstAt(b) > now then return end
    if lastAt(b) <= now then
        b.slices,b.spent,b.held = {},0,0
        return
    end
    local through = (now-b.base)/width(b)
    local active = {}
    for _,s in ipairs(b.slices) do
        if s[1] <= through then
            b.spent = b.spent-(s[2]-s[3])
            b.held = b.held-s[3]
        else
            active[#active+1] = s
        end
    end
    b.slices = active
end
local function debit(b,p)
    local at = expiry(p,now)
    local last = b.slices[#b.slices]
    if not last then b.base = at end
    local index = (at-b.base)/width(b)
    if index > b.offset then
        local shift = b.slices[1][1]
        for _,s in ipairs(b.slices) do s[1] = s[1]-shift end
        b.base = b.base+shift*width(b)
        index = index-shift
    end
    if last and last[1] == index then
        last[2] = last[2]+p[DEBIT]
        last[3] = last[3]+p[DEBIT]
    else
        b.slices[#b.slices+1] = {index,p[DEBIT],p[DEBIT]}
    end
    b.held = b.held+p[DEBIT]
end
local function releaseSlice(b,p,admitted,used)
    local at = expiry(p,admitted)
    if at <= now then return end
    local index = (at-b.base)/width(b)
    for i,s in ipairs(b.slices) do
        if s[1] == index and s[3] >= p[DEBIT] then
            s[2] = s[2]-p[DEBIT]+used
            s[3] = s[3]-p[DEBIT]
            b.held = b.held-p[DEBIT]
            b.spent = b.spent+used
            if s[2] == 0 then table.remove(b.slices,i) end
            return
        end
    end
    error('missing sliding debit')
end
local function delay(b,missing)
    for _,s in ipairs(b.slices) do
        missing = missing-s[2]
        if missing <= 0 then return math.ceil((b.base+s[1]*width(b)-now)/1000) end
    end
    error('missing sliding counters')
end
