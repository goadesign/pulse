// Selective reads of committed map contents for callers that need no replica.

package rmap

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// ReadFields returns the requested application fields of name in one Redis
// read. It includes writes completed before the call, including writes made
// through other replicas. Missing fields and Pulse's bookkeeping fields are
// omitted, and present fields with empty values are included.
//
// Use ReadFields when the caller only needs those values. It does not join the
// map, refresh a replica, or extend retention. A missing map yields an empty
// result. It returns an error for an invalid map name or a failed Redis read.
func ReadFields(ctx context.Context, name string, rdb *redis.Client, keys ...string) (map[string]string, error) {
	if !isValidRedisKeyName(name) {
		return nil, fmt.Errorf("pulse map: not a valid map name %q", name)
	}
	if rdb == nil {
		return nil, fmt.Errorf("pulse map: %s Redis client cannot be nil", name)
	}
	fields := make([]string, 0, len(keys))
	for _, key := range keys {
		if key != revField && key != kindField {
			fields = append(fields, key)
		}
	}
	result := make(map[string]string, len(fields))
	if len(fields) == 0 {
		return result, nil
	}
	values, err := rdb.HMGet(ctx, mapContentKey(name), fields...).Result()
	if err != nil {
		return nil, fmt.Errorf("pulse map: %s failed to read fields: %w", name, err)
	}
	for i, value := range values {
		switch value := value.(type) {
		case nil:
		case string:
			result[fields[i]] = value
		default:
			return nil, fmt.Errorf("pulse map: %s field %q returned %T, want string", name, fields[i], value)
		}
	}
	return result, nil
}
