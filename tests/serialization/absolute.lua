-- Each slice contains expiry, total debit and the part still held.
local function rotate(b)
    local active = {}
    for _,slice in ipairs(b.slices or {}) do
        if slice[1] > now then
            active[#active+1] = slice
        else
            b.spent = b.spent - (slice[2] - slice[3])
            b.held = b.held - slice[3]
        end
    end
    b.slices = active
end
local function debit(b,p)
    local at = expiry(p,now)
    local last = b.slices[#b.slices]
    if last and last[1] == at then
        last[2] = last[2] + p[DEBIT]
        last[3] = last[3] + p[DEBIT]
    else
        b.slices[#b.slices+1] = {at,p[DEBIT],p[DEBIT]}
    end
    b.held = b.held + p[DEBIT]
end
local function releaseSlice(b,p,admitted,used)
    local at = expiry(p,admitted)
    if at <= now then return end
    for i,slice in ipairs(b.slices) do
        if slice[1] == at and slice[3] >= p[DEBIT] then
            slice[2] = slice[2] - (p[DEBIT] - used)
            slice[3] = slice[3] - p[DEBIT]
            b.held = b.held - p[DEBIT]
            b.spent = b.spent + used
            if slice[2] == 0 then table.remove(b.slices,i) end
            return
        end
    end
    error('missing sliding debit')
end
local function delay(b,missing)
    for _,slice in ipairs(b.slices) do
        missing = missing - slice[2]
        if missing <= 0 then return math.ceil((slice[1]-now)/1000) end
    end
    error('missing sliding counters')
end
