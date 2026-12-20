package rmap

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ptesting "goa.design/pulse/testing"
)

// TestReadFields verifies that a completed write is visible without joining a
// second replica and that the response distinguishes empty and absent values.
func TestReadFields(t *testing.T) {
	rdb := ptesting.NewRedisClient(t)
	t.Cleanup(func() {
		assert.NoError(t, rdb.Close())
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const name = "read-fields"
	writer, err := Join(ctx, name, rdb)
	require.NoError(t, err)
	defer writer.Close()
	_, err = writer.Set(ctx, "selected", "before")
	require.NoError(t, err)
	_, err = writer.Set(ctx, "empty", "")
	require.NoError(t, err)
	_, err = writer.Set(ctx, "unrelated", "do not read")
	require.NoError(t, err)
	_, err = writer.Set(ctx, "selected", "after")
	require.NoError(t, err)

	got, err := ReadFields(ctx, name, rdb, "selected", "empty", "missing", revField, kindField)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"selected": "after", "empty": ""}, got)

	_, err = writer.Delete(ctx, "selected")
	require.NoError(t, err)
	got, err = ReadFields(ctx, name, rdb, "selected", "empty")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"empty": ""}, got)

	got, err = ReadFields(ctx, name, rdb)
	require.NoError(t, err)
	assert.Empty(t, got)
	got, err = ReadFields(ctx, "absent-map", rdb, "selected")
	require.NoError(t, err)
	assert.Empty(t, got)

	require.NoError(t, rdb.Set(ctx, mapContentKey("wrong-type"), "not a map", 0).Err())
	_, err = ReadFields(ctx, "wrong-type", rdb, "selected")
	require.ErrorContains(t, err, "WRONGTYPE")
}
