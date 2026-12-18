// Package pool keeps its cross-map coordination scripts close to the pool
// admission code. These scripts preserve the rmap notification contract while
// making singleton job admission one atomic Redis operation.
package pool

import (
	redis "github.com/redis/go-redis/v9"
	"goa.design/pulse/internal/rmapwire"
	"goa.design/pulse/internal/streamwire"
)

const (
	dispatchClaimed int64 = iota + 1
	dispatchTerminal
	dispatchAlreadyPending
	dispatchAlreadyRunning
	dispatchCapacityReached
)

// nodeLivenessFenceLua rejects pool mutations from a stale node: the acting
// node must still hold its keep-alive registration and no stale-node cleanup
// fence may be installed. Composing scripts append the node keep-alive content
// key as the last KEYS entry and the node heartbeat field plus node-cleanup
// field as the last two ARGV entries.
// admissionFieldPrefix starts every admission field in the dispatch map's
// content hash. The hash is the map's content, where rmapwire reserves the
// fields "=rev" and "=kind" and pool cleanup increments "=rev" when it
// deletes the map. A job key that starts with "=" (the scheduler does not
// reject one) must not name one of those fields.
const admissionFieldPrefix = "admission:"

// admissionField is the Lua expression prefix that turns a job key into its
// admission field, as in admissionField + "ARGV[1]".
const admissionField = `"` + admissionFieldPrefix + `" .. `

const nodeLivenessFenceLua = `
local node_keepalive = KEYS[#KEYS]
if not redis.call("HGET", node_keepalive, ARGV[#ARGV - 1])
or redis.call("HGET", node_keepalive, ARGV[#ARGV]) then
    return redis.error_reply("NODECLEANUPLOST")
end
`

var (
	// luaDispatchJob atomically resolves an exact dispatch retry or admits one
	// new dispatch by writing its durable record, job-key index, stream event,
	// and the key's admission entry (the event's ID) at one Redis
	// linearization point.
	luaDispatchJob = rmapwire.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[3]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[4] then
    return redis.error_reply("POOLGENERATIONLOST")
end` + nodeLivenessFenceLua + `
local identity = redis.call("HGET", KEYS[5], "identity")
if identity then
    if identity ~= ARGV[9] then
        return redis.error_reply("DISPATCHIDEMPOTENCYCONFLICT")
    end
    local state = redis.call("HGET", KEYS[5], "state")
    local event_id = redis.call("HGET", KEYS[5], "event")
    return {
        state == "terminal" and 2 or 1,
        event_id,
        redis.call("HGET", KEYS[5], "result") or "",
        redis.call("HGET", KEYS[5], "error") or ""
    }
end
local payload = redis.call("HGET", KEYS[2], ARGV[1])
if payload then
   return {4, "", "", ""}
end

local pending = redis.call("HGET", KEYS[3], ARGV[1])
if pending then
   return {3, "", "", ""}
end

local count = 0
for _, key in ipairs(redis.call("HKEYS", KEYS[3])) do
    if string.sub(key, 1, 1) ~= "=" then
        count = count + 1
    end
end
if count >= tonumber(ARGV[5]) then
    return {5, "", "", ""}
end

local stream = redis.call("HGET", KEYS[1], ARGV[8])
if not stream then
    return redis.error_reply("POOLGENERATIONLOST")
end
local event_id = redis.call("XADD", stream, "*", "n", ARGV[6], "p", ARGV[7])
redis.call("HSET", KEYS[5],
    "id", ARGV[2],
    "identity", ARGV[9],
    "key", ARGV[1],
    "event", event_id,
    "state", "pending",
    "result", "",
    "error", "")
redis.call("SADD", KEYS[6], KEYS[5])
redis.call("HSET", KEYS[3], ARGV[1], ARGV[2])
redis.call("HSET", KEYS[7], ` + admissionField + `ARGV[1], event_id)
local rev = publishSet(KEYS[3], KEYS[4], ARGV[1], ARGV[2])
return {1, event_id, "", ""}
`)

	// luaSettleDispatch atomically records the immutable terminal outcome,
	// clears admission, acknowledges the sink event, advances its durable
	// recovery cursor, and deletes the settled event. A dispatch that settles
	// without a saved payload never started or already ended, so the key's
	// admission entry is deleted with it.
	luaSettleDispatch = rmapwire.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[3]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[4] then
    return redis.error_reply("POOLGENERATIONLOST")
end
local identity = redis.call("HGET", KEYS[4], "identity")
if not identity
or redis.call("HGET", KEYS[4], "id") ~= ARGV[2]
or redis.call("HGET", KEYS[4], "key") ~= ARGV[1] then
    return redis.error_reply("DISPATCHLOST")
end
local state = redis.call("HGET", KEYS[4], "state")
if state == "terminal" then
    return {
        redis.call("HGET", KEYS[4], "event"),
        redis.call("HGET", KEYS[4], "result") or "",
        redis.call("HGET", KEYS[4], "error") or ""
    }
end
if redis.call("HGET", KEYS[2], ARGV[1]) ~= ARGV[2] then
    return redis.error_reply("DISPATCHLOST")
end
local event_id = redis.call("HGET", KEYS[4], "event")
local stream = redis.call("HGET", KEYS[1], ARGV[5])
if not stream then
    return redis.error_reply("POOLGENERATIONLOST")
end

redis.call("HSET", KEYS[4],
    "state", "terminal",
    "result", ARGV[6],
    "error", ARGV[7])
redis.call("SREM", KEYS[5], KEYS[4])
redis.call("PEXPIRE", KEYS[4], ARGV[9])
redis.call("HDEL", KEYS[2], ARGV[1])
local rev = publishDel(KEYS[2], KEYS[3], ARGV[1])
if redis.call("HEXISTS", KEYS[6], ARGV[1]) == 0 then
    redis.call("HDEL", KEYS[7], ` + admissionField + `ARGV[1])
end
redis.call("XACK", stream, ARGV[8], event_id)
local pending = redis.call("XPENDING", stream, ARGV[8])
local cursor
if pending[1] == 0 then
    local groups = redis.call("XINFO", "GROUPS", stream)
    for _, group in ipairs(groups) do
        local name
        local delivered
        for i = 1, #group, 2 do
            if group[i] == "name" then
                name = group[i + 1]
            elseif group[i] == "last-delivered-id" then
                delivered = group[i + 1]
            end
        end
        if name == ARGV[8] then
            cursor = delivered
            break
        end
    end
else
    local previous = redis.call("XREVRANGE", stream, "(" .. pending[2], "-", "COUNT", 1)
    cursor = #previous == 0 and "0-0" or previous[1][1]
end
if cursor then
    local recovery = stream .. ":sink-recovery:" .. ARGV[4]
    redis.call("HSET", recovery, ARGV[8], cursor)
end
redis.call("XDEL", stream, event_id)
return {event_id, ARGV[6], ARGV[7]}
`)

	// readDispatchRecordScript authoritatively reads one exact dispatch after
	// verifying the pool generation and event identity. Local notifications are
	// only wake-up hints; callers use this result as the completion truth.
	readDispatchRecordScript = redis.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[1]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[2] then
    return redis.error_reply("POOLGENERATIONLOST")
end
local identity = redis.call("HGET", KEYS[2], "identity")
if not identity then
    return redis.error_reply("DISPATCHRECORDNOTFOUND")
end
if identity ~= ARGV[3] then
    return redis.error_reply("DISPATCHIDEMPOTENCYCONFLICT")
end
local state = redis.call("HGET", KEYS[2], "state")
return {
    state == "terminal" and 2 or 1,
    redis.call("HGET", KEYS[2], "event") or "",
    redis.call("HGET", KEYS[2], "result") or "",
    redis.call("HGET", KEYS[2], "error") or ""
}
`)

	// jobAwaitingOwnerScript atomically checks whether Redis holds either a
	// saved job payload or an unsettled pending dispatch for a job key so
	// routing never observes a false-negative gap while a worker claims and
	// settles an admitted start.
	jobAwaitingOwnerScript = redis.NewScript(`
if redis.call("HEXISTS", KEYS[1], ARGV[1]) == 1
or redis.call("HEXISTS", KEYS[2], ARGV[1]) == 1 then
    return 1
end
return 0
`)

	// routeStopScript appends a stop to its owner's worker stream only while
	// the run the stop targets holds the job key. The pool stream orders
	// every admission and every stop, so that run is the key's current run
	// when its admission entry precedes the stop entry. A key with no saved
	// payload and no pending dispatch has no run. A run admitted by a node
	// that predates admission records has none; its stop is routed by key
	// alone, as before. Checking and appending in one Redis step keeps a
	// later run's start from landing on the worker stream ahead of a stop
	// that was checked against the earlier run.
	routeStopScript = streamwire.NewGuardScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[1]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[2] then
    return redis.error_reply("POOLGENERATIONLOST")
end
local job = ARGV[3]
if redis.call("HEXISTS", KEYS[2], job) == 0
and redis.call("HEXISTS", KEYS[3], job) == 0 then
    return redis.error_reply("STOPNOTCURRENT no run holds the job key")
end
local admitted = redis.call("HGET", KEYS[4], ` + admissionField + `job)
if not admitted then
    return
end
local admitted_ms, admitted_seq = string.match(admitted, "^(%d+)-(%d+)$")
local stop_ms, stop_seq = string.match(ARGV[4], "^(%d+)-(%d+)$")
if not admitted_ms or not stop_ms then
    return redis.error_reply("INVALIDSTREAMID admission " .. admitted .. " stop " .. ARGV[4])
end
-- Stream ID parts are decimal without leading zeros: the longer is larger.
local function after(a, b)
    if #a ~= #b then
        return #a > #b
    end
    return a > b
end
if after(admitted_ms, stop_ms)
or (admitted_ms == stop_ms and after(admitted_seq, stop_seq)) then
    return redis.error_reply("STOPNOTCURRENT the job key's run was admitted after the stop")
end
`)

	// claimRequeuedStartScript claims an existing saved job payload for a
	// Requeued: true start delivery. When stopJob or failed-start cleanup has
	// already deleted the payload (and no new pending dispatch exists), it
	// returns 0 so trailing requeue events acknowledge cleanly instead of
	// resurrecting a stopped job.
	claimRequeuedStartScript = rmapwire.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[2]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[1] then
    return redis.error_reply("POOLGENERATIONLOST")
end` + nodeLivenessFenceLua + `
local worker = ARGV[4]
local job = ARGV[3]
local registration = redis.call("HGET", KEYS[6], worker)
if not registration or registration == "-"
or redis.call("HGET", KEYS[7], worker)
or redis.call("HGET", KEYS[7], ARGV[6]) then
    return redis.error_reply("WORKERCLEANUPLOST")
end
if redis.call("HEXISTS", KEYS[3], job) == 1 then
    return 2
end
local payload = redis.call("HGET", KEYS[2], job)
if not payload then
    return 0
end
if payload ~= ARGV[5] then
    return redis.error_reply("JOBPAYLOADCONFLICT")
end

local own_jobs = {}
local owned = false
local owners = redis.call("HGETALL", KEYS[4])
for i = 1, #owners, 2 do
    local owner = owners[i]
    if string.sub(owner, 1, 1) ~= "=" then
        local ok, jobs = pcall(cjson.decode, owners[i + 1])
        if not ok or type(jobs) ~= "table" then
            return redis.error_reply("INVALIDJOBOWNERSHIP")
        end
        if owner == worker then
            own_jobs = jobs
        end
        for _, key in ipairs(jobs) do
            if key == job then
                if owner ~= worker then
                    return 2
                end
                owned = true
            end
        end
    end
end

if not owned then
    table.insert(own_jobs, job)
    local value = cjson.encode(own_jobs)
    redis.call("HSET", KEYS[4], worker, value)
    local rev = publishSet(KEYS[4], KEYS[5], worker, value)
end
return 1
`)

	// cleanupFailedStartScript atomically verifies pool, node, and worker
	// liveness, confirms no other worker has taken over the job key, removes
	// this worker's ownership, deletes the durable payload, and publishes both
	// rmap updates. Without a pending dispatch the run has ended, so it also
	// deletes the key's admission entry. A worker may publish terminal Start
	// failure or acknowledge Stop only after this idempotent recipe succeeds.
	cleanupFailedStartScript = rmapwire.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[4]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[1] then
    return redis.error_reply("POOLGENERATIONLOST")
end` + nodeLivenessFenceLua + `
local worker = ARGV[2]
local job = ARGV[3]
local registration = redis.call("HGET", KEYS[6], worker)
if not registration or registration == "-"
or redis.call("HGET", KEYS[7], worker)
or redis.call("HGET", KEYS[7], ARGV[5]) then
    return redis.error_reply("WORKERCLEANUPLOST")
end

local own_jobs = nil
local removed = false
local owners = redis.call("HGETALL", KEYS[2])
for i = 1, #owners, 2 do
    local owner = owners[i]
    if string.sub(owner, 1, 1) ~= "=" then
        local ok, values = pcall(cjson.decode, owners[i + 1])
        if not ok or type(values) ~= "table" then
            return redis.error_reply("INVALIDJOBOWNERSHIP")
        end
        if owner == worker then
            local remaining = {}
            for _, value in ipairs(values) do
                if value == job then
                    removed = true
                else
                    table.insert(remaining, value)
                end
            end
            own_jobs = remaining
        else
            for _, value in ipairs(values) do
                if value == job then
                    return redis.error_reply("WORKERCLEANUPLOST")
                end
            end
        end
    end
end

if removed then
    local rev
    if #own_jobs == 0 then
        redis.call("HDEL", KEYS[2], worker)
        rev = publishDel(KEYS[2], KEYS[3], worker)
    else
        local value = cjson.encode(own_jobs)
        redis.call("HSET", KEYS[2], worker, value)
        rev = publishSet(KEYS[2], KEYS[3], worker, value)
    end
end

if redis.call("HDEL", KEYS[4], job) == 1 then
    local rev = publishDel(KEYS[4], KEYS[5], job)
end
if redis.call("HEXISTS", KEYS[8], job) == 0 then
    redis.call("HDEL", KEYS[9], ` + admissionField + `job)
end
return 1
`)

	// releaseCrashedDispatchStartScript removes only the stale worker
	// ownership and payload for an exact dispatch that is still active. It
	// leaves the original dispatch event, ID, admission index, and record
	// untouched so sink recovery reclaims the same dispatch.
	releaseCrashedDispatchStartScript = rmapwire.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[5]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[1] then
    return redis.error_reply("POOLGENERATIONLOST")
end
if ARGV[2] ~= "" then
    local clock = redis.call("TIME")
    local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
    local cleanup = redis.call("HGET", KEYS[8], ARGV[2])
    local owner, fence, lease_until =
        string.match(cleanup or "", "^([^|]+)|([^|]+)|(%d+)$")
    if owner ~= ARGV[6] or fence ~= ARGV[7]
    or tonumber(lease_until or "0") <= now then
        return redis.error_reply("WORKERCLEANUPLOST")
    end
end
if redis.call("HGET", KEYS[2], ARGV[3]) ~= ARGV[4]
or redis.call("HGET", KEYS[3], "id") ~= ARGV[4]
or redis.call("HGET", KEYS[3], "key") ~= ARGV[3]
or redis.call("HGET", KEYS[3], "state") ~= "pending" then
    return 0
end

local worker = ARGV[2]
local job = ARGV[3]
if worker ~= "" then
    local encoded = redis.call("HGET", KEYS[4], worker)
    if encoded then
        local ok, values = pcall(cjson.decode, encoded)
        if not ok or type(values) ~= "table" then
            return redis.error_reply("INVALIDJOBOWNERSHIP")
        end
        local remaining = {}
        local removed = false
        for _, value in ipairs(values) do
            if value == job then
                removed = true
            else
                table.insert(remaining, value)
            end
        end
        if removed then
            local rev
            if #remaining == 0 then
                redis.call("HDEL", KEYS[4], worker)
                rev = publishDel(KEYS[4], KEYS[5], worker)
            else
                local value = cjson.encode(remaining)
                redis.call("HSET", KEYS[4], worker, value)
                rev = publishSet(KEYS[4], KEYS[5], worker, value)
            end
        end
    end
end

if redis.call("HDEL", KEYS[6], job) == 1 then
    local rev = publishDel(KEYS[6], KEYS[7], job)
end
return 1
`)

	// claimWorkerStartScript validates the exact dispatch guard and atomically
	// creates durable worker ownership plus payload before handler execution.
	// The claiming worker must still be registered with no cleanup fence
	// installed: heartbeat runs before the claim, so only this check makes a
	// worker paused past WorkerTTL unable to claim after authoritative takeover.
	// The claimed payload must match the dispatch record's canonical identity,
	// so a worker can never start a job whose bytes diverged from admission.
	claimWorkerStartScript = rmapwire.NewScript(`
if redis.call("HGET", KEYS[1], "state") ~= ARGV[2]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[1] then
    return redis.error_reply("POOLGENERATIONLOST")
end
local registration = redis.call("HGET", KEYS[8], ARGV[5])
if not registration or registration == "-"
or redis.call("HGET", KEYS[9], ARGV[5]) then
    return redis.error_reply("WORKERCLEANUPLOST")
end
local pending = redis.call("HGET", KEYS[2], ARGV[3])
if pending ~= ARGV[4] then
    return redis.error_reply("DISPATCHLOST")
end
if redis.call("HGET", KEYS[3], "id") ~= ARGV[4]
or redis.call("HGET", KEYS[3], "key") ~= ARGV[3]
or redis.call("HGET", KEYS[3], "state") ~= "pending" then
    return redis.error_reply("DISPATCHLOST")
end
if redis.call("HGET", KEYS[3], "identity") ~= ARGV[7] then
    return redis.error_reply("DISPATCHIDENTITYMISMATCH")
end
if redis.call("HEXISTS", KEYS[4], ARGV[3]) == 1 then
    return 0
end
local jobs = {}
local encoded = redis.call("HGET", KEYS[5], ARGV[5])
if encoded then
    local ok, decoded = pcall(cjson.decode, encoded)
    if not ok or type(decoded) ~= "table" then
        return redis.error_reply("INVALIDJOBOWNERSHIP")
    end
    jobs = decoded
end
table.insert(jobs, ARGV[3])
local jobs_value = cjson.encode(jobs)
redis.call("HSET", KEYS[5], ARGV[5], jobs_value)
local jobs_rev = publishSet(KEYS[5], KEYS[6], ARGV[5], jobs_value)

redis.call("HSET", KEYS[4], ARGV[3], ARGV[6])
local payload_rev = publishSet(KEYS[4], KEYS[7], ARGV[3], ARGV[6])
return 1
`)
)
