// Package streamwire owns how Pulse appends one event to a stream in Redis:
// the Lua that checks the stream's lifecycle state, generation, physical key,
// retention configuration and deadline, adds the event, and applies the
// stream's retention, all in one Redis step. Package streaming runs every
// append with it.
//
// A guard makes one append conditional on other Redis state, checked in the
// same step. Package pool uses one when it routes a stop to a worker stream:
// the stop is appended only while the run it targets still holds its job
// key, so no later run's start can be appended between the check and the
// append.
package streamwire

import (
	"context"

	"github.com/redis/go-redis/v9"
)

type (
	// Guard is a precondition for one append: the script that runs the
	// guard's Lua and then the append, and the guard's own keys and
	// arguments. The append's keys and arguments come first; the guard's
	// follow them.
	Guard struct {
		// Script is the guarded append, built once with NewGuardScript.
		Script *redis.Script
		// Keys are the guard's keys, in the order its Lua numbers them.
		Keys []string
		// Args are the guard's arguments, in the order its Lua numbers them.
		Args []any
	}
)

const (
	// addEventLua defines addStreamEvent. Its parameters are named KEYS and
	// ARGV so its body is the append script exactly as package streaming
	// wrote it. It reads KEYS[1] to KEYS[4] and ARGV[1] to ARGV[14]: the
	// stream's lifecycle hash, physical key, recovery cursor and resource
	// registry, then the expected state and generation, the maximum length,
	// the event name and payload, whether the stream must already exist,
	// whether there is a topic, the topic, the time-to-live, whether it
	// slides, the lifecycle field names and the expected retention
	// configuration. It returns {0} when the stream must exist and does not,
	// or {1, id} with the new event's ID.
	addEventLua = `local function addStreamEvent(KEYS, ARGV)
if redis.call("HGET", KEYS[1], "state") ~= ARGV[1]
or redis.call("HGET", KEYS[1], "generation") ~= ARGV[2]
or redis.call("HGET", KEYS[1], ARGV[11]) ~= KEYS[2] then
    return redis.error_reply("STREAMDESTROYED")
end
if redis.call("HGET", KEYS[1], ARGV[13]) ~= ARGV[14] then
    return redis.error_reply("STREAMCONFIGMISMATCH")
end
local deadline = redis.call("HGET", KEYS[1], ARGV[12])
if deadline then
    local now = redis.call("TIME")
    local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
    if now_ms >= tonumber(deadline) then
        return redis.error_reply("DEADLINEELAPSED")
    end
    if tonumber(ARGV[9]) > 0 then
        return redis.error_reply("STREAMDEADLINECONFLICT")
    end
end
if ARGV[6] == "1" and redis.call("EXISTS", KEYS[2]) == 0 then
    return {0}
end

local id
if ARGV[3] == "0" and ARGV[7] == "1" then
    if ARGV[6] == "1" then
        id = redis.call("XADD", KEYS[2], "NOMKSTREAM", "*", "n", ARGV[4], "p", ARGV[5], "t", ARGV[8])
    else
        id = redis.call("XADD", KEYS[2], "*", "n", ARGV[4], "p", ARGV[5], "t", ARGV[8])
    end
elseif ARGV[3] == "0" then
    if ARGV[6] == "1" then
        id = redis.call("XADD", KEYS[2], "NOMKSTREAM", "*", "n", ARGV[4], "p", ARGV[5])
    else
        id = redis.call("XADD", KEYS[2], "*", "n", ARGV[4], "p", ARGV[5])
    end
elseif ARGV[7] == "1" then
    if ARGV[6] == "1" then
        id = redis.call("XADD", KEYS[2], "NOMKSTREAM", "MAXLEN", "=", ARGV[3], "*",
            "n", ARGV[4], "p", ARGV[5], "t", ARGV[8])
    else
        id = redis.call("XADD", KEYS[2], "MAXLEN", "=", ARGV[3], "*",
            "n", ARGV[4], "p", ARGV[5], "t", ARGV[8])
    end
else
    if ARGV[6] == "1" then
        id = redis.call("XADD", KEYS[2], "NOMKSTREAM", "MAXLEN", "=", ARGV[3], "*",
            "n", ARGV[4], "p", ARGV[5])
    else
        id = redis.call("XADD", KEYS[2], "MAXLEN", "=", ARGV[3], "*",
            "n", ARGV[4], "p", ARGV[5])
    end
end

local ttl = tonumber(ARGV[9])
if deadline then
    redis.call("HSET", KEYS[3], "=deadline", deadline)
    redis.call("SADD", KEYS[4], KEYS[3])
    redis.call("PEXPIREAT", KEYS[2], deadline)
    redis.call("PEXPIREAT", KEYS[3], deadline)
    redis.call("PEXPIREAT", KEYS[4], deadline)
elseif ttl > 0 then
    if ARGV[10] == "1" then
        local now = redis.call("TIME")
        local expiry_deadline = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) + ttl
        redis.call("HSET", KEYS[3], "=deadline", expiry_deadline)
        redis.call("SADD", KEYS[4], KEYS[3])
        redis.call("PEXPIRE", KEYS[2], ttl)
        local resources = redis.call("SMEMBERS", KEYS[4])
        for _, resource in ipairs(resources) do
            redis.call("PEXPIRE", resource, ttl)
        end
        redis.call("PEXPIRE", KEYS[4], ttl)
    elseif redis.call("PTTL", KEYS[2]) == -1 then
        redis.call("PEXPIRE", KEYS[2], ttl)
    end
end
return {1, id}
end
`

	// guardedAddLua runs the guard with its own keys and arguments, numbered
	// from 1, and appends only when the guard returns nothing.
	guardedAddLua = `
local refusal = guard({unpack(KEYS, 5)}, {unpack(ARGV, 15)})
if refusal then
    return refusal
end
return addStreamEvent(KEYS, ARGV)
`
)

var (
	// AddScript appends one event with no precondition.
	AddScript = redis.NewScript(addEventLua + "return addStreamEvent(KEYS, ARGV)\n")

	// NoGuard is the append with no precondition.
	NoGuard = Guard{Script: AddScript}

	// GuardedAdd appends one event to stream, which must be a
	// *streaming.Stream, as Stream.Add with WithOnlyIfStreamExists does, but
	// only when guard lets it, in the same Redis step. It returns "" when the
	// stream has no Redis key, and the guard's reply as the error when the
	// guard refuses. Package streaming sets it from its init function, so it
	// is set whenever a caller holds a *streaming.Stream. Stream.Add is
	// unchanged, and no public method is added for this.
	GuardedAdd func(ctx context.Context, stream any, name string, payload []byte, guard Guard) (string, error)
)

// NewGuardScript returns the script that runs guard and then the append.
// guard is the body of a Lua function of (KEYS, ARGV) that sees only the
// guard's own keys and arguments, numbered from 1. It returns nothing to let
// the append happen, or a reply, normally redis.error_reply, that the script
// returns instead of appending.
func NewGuardScript(guard string) *redis.Script {
	return redis.NewScript(
		addEventLua + "local function guard(KEYS, ARGV)\n" + guard + "end\n" + guardedAddLua,
	)
}
