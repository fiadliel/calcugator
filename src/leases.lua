-- All keys share one hash tag. Only this script owns their contents.
local buckets, records, deadlines, clock, cleanup, configs, refs = unpack(KEYS)
local op, id, issued, ttl, payload, report, window = unpack(ARGV)
-- Only instrumented callers request commit markers. Receipts never depend on this flag.
local observe = ARGV[8] == 'observe'
local t = redis.call('TIME')
local now = math.max(t[1]*1000 + math.floor(t[2]/1000), tonumber(redis.call('GET',clock) or 0))
redis.call('SET',clock,string.format('%.0f',now))
if op == 'time' then return {'time',now,0} end
if op == 'backlog' then
    -- Read only due entries. Future replay cutoffs are normal retained state.
    local function due(index)
        local count = redis.call('ZCOUNT',index,'-inf',now)
        if count == 0 then return 0,0 end
        local first = redis.call('ZRANGEBYSCORE',index,'-inf',now,'WITHSCORES','LIMIT',0,1)
        return count,now-tonumber(first[2])
    end
    local leases,leaseLag = due(deadlines)
    local idle,idleLag = due(cleanup)
    return {'backlog',now,{leases,leaseLag,idle,idleLag}}
end
local second = math.floor(now/1000)
-- Payer rows in docs/reference/redis-protocol.md. Grants use PERIOD for
-- the cutoff in ms. Sliding windows use OFFSET for the slice count.
local KEY, CAPACITY, RATE, DEBIT, KIND, PERIOD, OFFSET, REVISION, CHARGE = 1,2,3,4,5,6,7,8,9
-- Key selects the plan and debit belongs to the request.
local planFields = {CAPACITY, RATE, KIND, PERIOD, OFFSET, REVISION, CHARGE}

local function boundary(p, tick)
    return tick + p[PERIOD] - ((tick - p[OFFSET]) % p[PERIOD])
end
-- Published plans outlive idle balances. Only new admission checks the
-- expected plan. Settlement uses today's refill rate and the original debit.
local function published(p)
    local raw = redis.call('HGET',configs,p[KEY])
    if raw == "!" then return nil,true end
    if raw then
        local plan = cjson.decode(raw)
        if plan.closed then return plan.plan,true,plan.finalizing end
        return plan,false
    end
end
local function matches(p, plan)
    if not plan then return (p[REVISION] or '') == '' end
    for _,i in ipairs(planFields) do
        if p[i] ~= plan[i] then return false end
    end
    return true
end
-- Sliding buckets count each debit once, including open holds. Counters
-- stay ordered by expiry because the namespace clock is monotonic. Width
-- is a positive whole number of milliseconds, validated by RedisStore.
local function expiry(p, admitted)
    local period = p[PERIOD]*1000
    local width = period/p[OFFSET]
    return math.ceil(admitted/width)*width + period
end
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
local function balance(p)
    local raw = redis.call('HGET',buckets,p[KEY])
    local b
    if raw then
        b = cjson.decode(raw)
        if b.cap ~= p[CAPACITY] or b.rate ~= p[RATE] or b.kind ~= p[KIND]
           or b.period ~= p[PERIOD] or b.offset ~= p[OFFSET] then error('bucket policy changed') end
    else
        b = {spent=0, held=0, cap=p[CAPACITY], rate=p[RATE], kind=p[KIND],
             period=p[PERIOD], offset=p[OFFSET], tick=second}
    end
    if b.kind == 'sliding' then
        rotate(b)
    elseif b.kind == 'window' then
        if second >= boundary(p,b.tick) then b.spent = 0; b.held = 0 end
        b.reset = boundary(p,second)
    elseif b.kind == 'token' then
        b.spent = math.max(0, b.spent - (second-b.tick)*b.rate)
    end
    b.tick = second
    return b
end
local function save(changes)
    for name,b in pairs(changes) do
        -- Reservation IDs start with digits. Prefix bucket cleanup entries.
        local idle = 'b:'..name
        if b.kind == 'sliding' and b.held + b.spent > 0 then
            redis.call('ZADD',cleanup,b.slices[#b.slices][1],idle)
        elseif b.kind == 'window' and b.held + b.spent > 0 then
            redis.call('ZADD',cleanup,b.reset*1000,idle)
        elseif b.held == 0 and b.rate > 0 and b.spent > 0 then
            local full = b.tick + math.ceil(b.spent/b.rate)
            redis.call('ZADD',cleanup,full*1000,idle)
        else
            redis.call('ZREM',cleanup,idle)
        end
        if b.held + b.spent == 0 then redis.call('HDEL',buckets,name)
        else redis.call('HSET',buckets,name,cjson.encode(b)) end
    end
end
local function allowance(p)
    return p[KIND] == 'allowance' or p[KIND] == 'grant'
end
-- Called at or after the grant cutoff. A pinned record gets another
-- chance when its last receipt is forgotten, without blocking the queue.
local function retireGrant(name)
    if redis.call('HEXISTS',refs,name) == 1 then return false end
    redis.call('HDEL',buckets,name)
    redis.call('HDEL',configs,name)
    redis.call('ZREM',cleanup,'g:'..name)
    return true
end
if op == 'create_grant' or op == 'finalize_grant' or op == 'close_allowance' or op == 'retire_allowance' then
    local p = cjson.decode(payload)[1]
    local plan, closed, finalizing = published(p)
    if not allowance(p) or (plan and (p[KIND] ~= plan[KIND] or p[PERIOD] ~= plan[PERIOD])) then
        return {'incompatible',0,0}
    end
    if op == 'finalize_grant' then
        if p[KIND] ~= 'grant' then return {'incompatible',0,0} end
        if not plan or (closed and not finalizing) then return {'closed',0,0} end
        local b = balance(plan)
        -- Only ordinary closure schedules a grant for automatic retirement.
        if not closed then
            redis.call('HSET',configs,p[KEY],cjson.encode({closed=true,finalizing=true,plan=plan}))
        end
        return {'balance',b.spent,b.held}
    end
    if op == 'create_grant' then
        if p[KIND] ~= 'grant' then return {'incompatible',0,0} end
        if closed then return {'closed',0,0} end
        if plan then return {'active',0,0} end
        if now >= p[PERIOD] then return {'closed',0,0} end
        redis.call('HSET',configs,p[KEY],cjson.encode(p))
        return {'active',0,0}
    end
    if p[KIND] == 'grant' then
        if op == 'close_allowance' then
            if not closed and (plan or now < p[PERIOD]) then
                redis.call('HSET',configs,p[KEY],cjson.encode({closed=true,plan=plan or p}))
                redis.call('ZADD',cleanup,p[PERIOD],'g:'..p[KEY])
            end
            return {'closed',0,0}
        end
        if plan and not closed then return {'incompatible',0,0} end
        if now < p[PERIOD] or not retireGrant(p[KEY]) then return {'pending',0,0} end
        return {'retired',0,0}
    end
    if op == 'close_allowance' then
        if not closed then
            redis.call('HSET',configs,p[KEY],plan and cjson.encode({closed=true,plan=plan}) or '!')
        end
        return {'closed',0,0}
    end
    if not closed then return {'incompatible',0,0} end
    if redis.call('HEXISTS',refs,p[KEY]) == 1 then return {'pending',0,0} end
    local raw = redis.call('HGET',buckets,p[KEY])
    if raw and cjson.decode(raw).held ~= 0 then return {'pending',0,0} end
    redis.call('HDEL',buckets,p[KEY])
    redis.call('HSET',configs,p[KEY],'!')
    return {'retired',0,0}
end
if op == 'publish' then
    local nextPlan = cjson.decode(payload)[1]
    local old, closed = published(nextPlan)
    if nextPlan[KIND] == 'grant' and not old then return {'closed',0,0} end
    if closed then return {'closed',0,0} end
    if old then
        if matches(nextPlan,old) then return {'published',0,0} end
        if nextPlan[REVISION] <= old[REVISION] then return {'revision',0,0} end
    else
        old = cjson.decode(report)[1]
    end
    if nextPlan[KIND] ~= old[KIND] or nextPlan[PERIOD] ~= old[PERIOD]
       or (old[KIND] == 'sliding' and nextPlan[OFFSET] ~= old[OFFSET])
       or (old[KIND] == 'window' and (nextPlan[OFFSET]-old[OFFSET]) % old[PERIOD] ~= 0) then
        return {'incompatible',0,0}
    end
    local b = balance(old)
    b.cap, b.rate, b.offset = nextPlan[CAPACITY], nextPlan[RATE], nextPlan[OFFSET]
    local encoded = cjson.encode(nextPlan)
    save({[nextPlan[KEY]]=b})
    redis.call('HSET',configs,nextPlan[KEY],encoded)
    return {'published',0,0}
end
local function close(r, usage)
    local payers = cjson.decode(r.payload)
    -- Validate every payer before checking storage limits. Only expiry omits usage.
    if usage then
        if #usage ~= #payers then return false end
        for i,p in ipairs(payers) do
            local used = usage[i]
            local flexible = op == 'settle_actual' and p[DEBIT] > 0 and p[KIND] ~= 'concurrent'
            if type(used) ~= 'number' or used < 0 or used % 1 ~= 0
                or used > (flexible and 4294967295 or p[DEBIT]) then return false end
        end
    end
    local changes = {}
    local tracks = false
    local refunds = 0
    for i,p in ipairs(payers) do
        if allowance(p) then tracks = true end
        -- Admission time, not the cached ID timestamp, determines the window.
        if p[DEBIT] > 0 and (p[KIND] ~= 'window' or second < boundary(p,r.opened)) then
            local b = balance(published(p) or p)
            if b.kind == 'sliding' then
                releaseSlice(b,p,r.admitted,usage and usage[i] or p[DEBIT])
            else
                if b.held < p[DEBIT] then error('missing hold') end
                b.held = b.held - p[DEBIT]
                if b.kind ~= 'concurrent' then b.spent = b.spent + (usage and usage[i] or p[DEBIT]) end
            end
            -- Reserve headroom for every remaining hold, including expiry.
            if b.spent + b.held > 8589934590 then return false,'balance_overflow' end
            if observe and usage and usage[i] < p[DEBIT] and b.kind ~= 'concurrent'
                and (b.kind ~= 'sliding' or expiry(p,r.admitted) > now) then
                refunds = refunds + 1
            end
            changes[p[KEY]] = b
        end
    end
    save(changes)
    return payers,tracks,refunds
end
-- Plain receipts can be deleted without fetching and decoding the record.
local function schedule(key,r,tracks)
    redis.call('ZADD',cleanup,r.cutoff,tracks and ('a:'..key) or key)
end
-- Receipts pin allowances through the replay window, including zero usage.
local function forget(key,payers)
    if payers then
        for _,p in ipairs(payers) do
            if allowance(p) and redis.call('HINCRBY',refs,p[KEY],-1) == 0 then
                redis.call('HDEL',refs,p[KEY])
                if p[KIND] == 'grant' and now >= p[PERIOD] then
                    local _,closed,finalizing = published(p)
                    if closed and not finalizing then retireGrant(p[KEY]) end
                end
            end
        end
    end
    redis.call('HDEL',records,key)
end
if op == 'sweep' then
    -- Reclaim live capacity first. A synchronized reset or a backlog of
    -- terminal receipts must not put idle cleanup ahead of expired leases.
    local limit = tonumber(id)
    local expired = 0
    local due = redis.call('ZRANGEBYSCORE',deadlines,'-inf',now,'LIMIT',0,limit)
    for _,key in ipairs(due) do
        local raw = redis.call('HGET',records,key)
        if raw then
            local r = cjson.decode(raw)
            local payers,tracks = close(r,nil)
            if observe then expired = expired + 1 end
            if now >= r.cutoff then
                forget(key,payers)
            else
                r.phase = 'expired'
                redis.call('HSET',records,key,cjson.encode(r))
                schedule(key,r,tracks)
            end
        end
        -- Missing records must not block later expirations.
        redis.call('ZREM',deadlines,key)
    end
    if #due == limit then return {'swept',#due,expired} end
    local idle = redis.call('ZRANGEBYSCORE',cleanup,'-inf',now,'LIMIT',0,limit-#due)
    for _,key in ipairs(idle) do
        if string.sub(key,1,2) == 'b:' then
            redis.call('HDEL',buckets,string.sub(key,3))
        elseif string.sub(key,1,2) == 'g:' then
            retireGrant(string.sub(key,3))
        elseif string.sub(key,1,2) == 'a:' then
            local receipt = string.sub(key,3)
            local raw = redis.call('HGET',records,receipt)
            forget(receipt,raw and cjson.decode(cjson.decode(raw).payload))
        else
            redis.call('HDEL',records,key)
        end
        redis.call('ZREM',cleanup,key)
    end
    return {'swept',#due+#idle,expired}
end
if op == 'report' then
    local rows = {}
    for i,p in ipairs(cjson.decode(payload)) do
        local plan, closed = published(p)
        if closed or (p[KIND] == 'grant' and not plan) then
            rows[i] = {'blocked',0,0,0,'',-1,0,0}
        else
            local effective = plan or p
            local b = balance(effective)
            local first = b.slices and b.slices[1]
            rows[i] = {'balance', b.cap, b.spent, b.held,
                       effective[REVISION] or '', b.kind == 'token' and b.rate or -1,
                       b.reset and b.reset*1000 or 0, first and first[1] or 0}
        end
    end
    return {'report',now,rows}
end
if op == 'available' or op == 'usage' then
    local p = cjson.decode(payload)[1]
    local plan, closed = published(p)
    if closed or (p[KIND] == 'grant' and not plan) then
        if op == 'usage' then return {'blocked',0,0,0} end
        return {'available',0,0}
    end
    local b = balance(plan or p)
    if op == 'usage' then
        return {'balance',b.cap,b.spent,b.held}
    end
    return {'available',math.max(0,b.cap-b.held-b.spent),0}
end
local lifetime
if op == 'renew' then
    lifetime = tonumber(report)
    if not lifetime or lifetime < 1 or lifetime > 4294967295 or lifetime % 1 ~= 0 then
        return {'invalid_duration',0,0}
    end
end
local cutoff = tonumber(issued) + tonumber(window)
local raw = redis.call('HGET',records,id)
if raw then
    local r = cjson.decode(raw)
    if now >= r.cutoff then return {'stale',0,0} end
    if r.payload ~= payload or r.ttl ~= ttl then return {'conflict',0,0} end
    if r.phase == 'settled' then
        if (op == 'settle' or op == 'settle_actual')
            and (op ~= (r.operation or 'settle') or report ~= r.report) then
            return {'conflict',0,0}
        end
        return {'settled',0,0}
    end
    if now >= r.deadline then return {'expired',0,0} end
    if op == 'renew' and r.admitted + lifetime > r.deadline then
        r.deadline = r.admitted + lifetime
        r.cutoff = math.max(r.cutoff,r.deadline)
        redis.call('HSET',records,id,cjson.encode(r))
        redis.call('ZADD',deadlines,r.deadline,id)
    end
    if op == 'reserve' or op == 'renew' then return {'open',r.deadline-now,0} end
    if op ~= 'settle' and op ~= 'settle_actual' then return {'invalid',0,0} end
    local ok, usage = pcall(cjson.decode,report)
    if not ok or type(usage) ~= 'table' then return {'invalid',0,0} end
    local valid,tracks,refunds = close(r,usage)
    if not valid then return {tracks or 'invalid',0,0} end
    if op == 'settle_actual' then r.operation = op end
    r.phase = 'settled'
    r.report = report
    redis.call('HSET',records,id,cjson.encode(r))
    redis.call('ZREM',deadlines,id)
    schedule(id,r,tracks)
    if observe then return {'committed',refunds,0} end
    return {'settled',0,0}
end
-- Only an existing record extends the first-use window. Never trust a
-- replay's proposed TTL when deciding whether an absent ID is still fresh.
if now < tonumber(issued) or now >= cutoff then return {'stale',0,0} end
if op ~= 'reserve' then return {'unknown',0,0} end
local changes = {}
-- Return the first decisive payer in request order. The third reply
-- element is its one-based index. Zero means no payer is attributable.
local wait, timed = 0, 0
local blocked, depleted = false, false
local payers = cjson.decode(payload)
local stale = false
for i,p in ipairs(payers) do
    local plan, closed = published(p)
    if closed or (p[KIND] == 'grant' and not plan) then return {'closed',0,i} end
    if not matches(p,plan) then stale = stale or i end
end
if stale then return {'revision',0,stale} end
for i,p in ipairs(payers) do
    if p[DEBIT] > p[CAPACITY] then return {'capacity',0,i} end
    if p[DEBIT] > 0 then
        local b = balance(p)
        local free = b.cap - b.held - b.spent
        if free < p[DEBIT] then
            -- Check all payers even after a hold rules out a timed retry.
            local seconds = 0
            if b.kind == 'sliding' then
                seconds = delay(b,p[DEBIT]-free)
            elseif b.rate == 0 and b.kind ~= 'window' and b.cap - b.spent < p[DEBIT] then
                depleted = depleted or i
            elseif b.kind == 'window' then
                seconds = b.reset-second
            elseif b.rate == 0 or p[DEBIT] > b.cap - b.held then
                blocked = blocked or i -- Refill alone cannot cover all payers.
            else
                seconds = math.ceil((p[DEBIT]-free)/b.rate)
            end
            if seconds > wait then wait, timed = seconds, i end
        end
        if b.kind == 'sliding' then debit(b,p)
        else b.held = b.held + p[DEBIT] end
        changes[p[KEY]] = b
    end
end
if depleted then return {'depleted',0,depleted} end
if blocked then return {'quota',0,blocked} end
if wait ~= 0 then return {'quota',wait,timed} end
local deadline = now + tonumber(ttl)
cutoff = math.max(cutoff,deadline)
local encoded = cjson.encode({phase='open',admitted=now,opened=second,payload=payload,ttl=ttl,deadline=deadline,cutoff=cutoff})
save(changes)
for _,p in ipairs(payers) do
    if allowance(p) then redis.call('HINCRBY',refs,p[KEY],1) end
end
redis.call('HSET',records,id,encoded)
redis.call('ZADD',deadlines,deadline,id)
return {observe and 'reserved' or 'open',deadline-now,0}
