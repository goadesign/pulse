package pool

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/streaming"
	ptesting "goa.design/pulse/testing"
)

type (
	// stopReplay is one node and one worker whose handler counts stops, used
	// to replay a stop the way sink recovery redelivers it: the same pool
	// event, with its original ID, reaching a live node later.
	stopReplay struct {
		ctx        context.Context
		rdb        *redis.Client
		node       *Node
		worker     *Worker
		stops      atomic.Int32
		admissions string
	}
)

// stopReplayKey is the job key every replay case dispatches and stops.
const stopReplayKey = "reused-key"

// TestReplayedStopOnlyStopsItsRun checks that a stop delivered again after
// its routing node disappeared reaches the run it targeted and never a later
// run of the same key, and that routing never settles a stop it could not
// check or deliver.
func TestReplayedStopOnlyStopsItsRun(t *testing.T) {
	t.Run("stop of an ended run does not stop the next run", func(t *testing.T) {
		s := newStopReplay(t)
		first, err := s.node.DispatchJobOnce(s.ctx, "first-dispatch", stopReplayKey, []byte("first"))
		require.NoError(t, err)
		require.NoError(t, s.node.StopJob(s.ctx, stopReplayKey))
		require.Eventually(t, func() bool {
			return s.stops.Load() == 1 && len(s.worker.Jobs()) == 0 && !s.hasRun()
		}, max, delay)
		assert.False(t, s.rdb.HExists(s.ctx, s.admissions, stopReplayKey).Val(),
			"an ended run keeps no admission entry")

		second, err := s.node.DispatchJobOnce(s.ctx, "second-dispatch", stopReplayKey, []byte("second"))
		require.NoError(t, err)
		assert.Equal(t, second, s.rdb.HGet(s.ctx, s.admissions, stopReplayKey).Val())

		// The first stop was published after the first admission and before
		// the second, as is the entry right after the first admission.
		acks, err := s.replay(nextStreamID(t, first))
		require.NoError(t, err)
		assert.Never(t, func() bool { return s.stops.Load() > 1 }, time.Second, delay,
			"the first run's stop stopped the second run")
		assert.Len(t, s.worker.Jobs(), 1, "the second run keeps running")
		assert.EqualValues(t, 1, acks.Load(), "the stale stop is settled")
		require.NoError(t, s.node.Shutdown(s.ctx))
	})

	t.Run("stop that found no run does not stop a later run", func(t *testing.T) {
		s := newStopReplay(t)
		require.NoError(t, s.node.StopJob(s.ctx, stopReplayKey))
		poolStream := generationStreamKey(s.ctx, s.rdb, s.node.poolStream.Name)
		require.Eventually(t, func() bool {
			return s.rdb.XLen(s.ctx, poolStream).Val() == 0
		}, max, delay, "a stop with no run is settled at once")

		admitted, err := s.node.DispatchJobOnce(s.ctx, "dispatch", stopReplayKey, []byte("run"))
		require.NoError(t, err)
		acks, err := s.replay(previousStreamID(t, admitted))
		require.NoError(t, err)
		assert.Never(t, func() bool { return s.stops.Load() > 0 }, time.Second, delay,
			"a stop published before the run stopped it")
		assert.Len(t, s.worker.Jobs(), 1, "the run keeps running")
		assert.EqualValues(t, 1, acks.Load(), "the stale stop is settled")
		require.NoError(t, s.node.Shutdown(s.ctx))
	})

	t.Run("run admitted without an entry is stopped by key as before", func(t *testing.T) {
		s := newStopReplay(t)
		admitted, err := s.node.DispatchJobOnce(s.ctx, "dispatch", stopReplayKey, []byte("run"))
		require.NoError(t, err)
		// A node older than admission entries admits without writing one,
		// and an older worker leaves the entry of a run it stopped.
		require.NoError(t, s.rdb.HDel(s.ctx, s.admissions, stopReplayKey).Err())
		require.NoError(t, s.rdb.HSet(s.ctx, s.admissions, "left-by-older-worker", admitted).Err())

		_, err = s.replay(previousStreamID(t, admitted))
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return s.stops.Load() == 1 && len(s.worker.Jobs()) == 0 && !s.hasRun()
		}, max, delay, "routing fell back to the key alone")
		require.NoError(t, s.node.Shutdown(s.ctx))
		assert.Zero(t, s.rdb.Exists(s.ctx, s.admissions).Val(),
			"pool cleanup deletes every admission entry")
	})

	t.Run("stop whose worker stream is missing stays pending", func(t *testing.T) {
		s := newStopReplay(t)
		admitted, err := s.node.DispatchJobOnce(s.ctx, "dispatch", stopReplayKey, []byte("run"))
		require.NoError(t, err)
		workerStream := generationStreamKey(s.ctx, s.rdb, workerStreamName(s.worker.ID))
		require.NoError(t, s.rdb.Del(s.ctx, workerStream).Err())

		acks, err := s.replay(nextStreamID(t, admitted))
		require.NoError(t, err)
		assert.Never(t, func() bool { return s.stops.Load() > 0 }, time.Second, delay)
		assert.Zero(t, acks.Load(), "the sink must redeliver the stop")
		assert.Zero(t, s.rdb.Exists(s.ctx, workerStream).Val(), "routing does not create the stream")
	})

	t.Run("stop routing error leaves the stop pending", func(t *testing.T) {
		s := newStopReplay(t)
		admitted, err := s.node.DispatchJobOnce(s.ctx, "dispatch", stopReplayKey, []byte("run"))
		require.NoError(t, err)
		require.NoError(t, s.rdb.HSet(s.ctx, s.admissions, stopReplayKey, "not-a-stream-id").Err())

		acks, err := s.replay(nextStreamID(t, admitted))
		require.ErrorContains(t, err, "INVALIDSTREAMID")
		assert.Never(t, func() bool { return s.stops.Load() > 0 }, time.Second, delay)
		assert.Zero(t, acks.Load(), "the sink must redeliver the stop")
		require.NoError(t, s.node.Shutdown(s.ctx))
	})
}

// newStopReplay starts a node and one worker for t.
func newStopReplay(t *testing.T) *stopReplay {
	t.Helper()
	testName := strings.ReplaceAll(t.Name(), "/", "_")
	s := &stopReplay{ctx: ptesting.NewTestContext(t), rdb: ptesting.NewRedisClient(t)}
	t.Cleanup(func() { ptesting.CleanupRedis(t, s.rdb, false, testName) })
	s.node = newTestNode(t, s.ctx, s.rdb, testName)
	s.worker = newTestWorker(t, s.ctx, s.node)
	s.worker.handler.(*mockHandler).stopFunc = func(string) error {
		s.stops.Add(1)
		return nil
	}
	s.admissions = jobAdmissionsKey(s.node.resources.dispatches)
	return s
}

// replay routes a stop for stopReplayKey with pool event ID id, as sink
// recovery redelivers it, and returns how many times routing acknowledged it.
func (s *stopReplay) replay(id string) (*atomic.Int32, error) {
	var acks atomic.Int32
	err := s.node.routeWorkerEvent(&streaming.Event{
		ID:        id,
		EventName: evStopJob,
		Payload:   marshalJobKey(stopReplayKey),
		Acker: &mockAcker{
			XAckFunc: func(ctx context.Context, _, _ string, _ ...string) *redis.IntCmd {
				acks.Add(1)
				return redis.NewIntCmd(ctx, 1)
			},
		},
	})
	return &acks, err
}

// hasRun reports whether Redis holds a saved payload or a pending dispatch
// for stopReplayKey.
func (s *stopReplay) hasRun() bool {
	return s.rdb.HExists(s.ctx, rmapContentKey(s.node.resources.jobPayloads), stopReplayKey).Val() ||
		s.rdb.HExists(s.ctx, rmapContentKey(s.node.resources.jobPending), stopReplayKey).Val()
}

// nextStreamID returns the smallest stream ID after id.
func nextStreamID(t *testing.T, id string) string {
	t.Helper()
	ms, seq := splitStreamID(t, id)
	return fmt.Sprintf("%d-%d", ms, seq+1)
}

// previousStreamID returns a stream ID one millisecond before id.
func previousStreamID(t *testing.T, id string) string {
	t.Helper()
	ms, _ := splitStreamID(t, id)
	return fmt.Sprintf("%d-0", ms-1)
}

// splitStreamID parses a Redis stream ID into its millisecond and sequence
// parts.
func splitStreamID(t *testing.T, id string) (uint64, uint64) {
	t.Helper()
	msText, seqText, ok := strings.Cut(id, "-")
	require.True(t, ok, "stream ID %q", id)
	ms, err := strconv.ParseUint(msText, 10, 64)
	require.NoError(t, err)
	seq, err := strconv.ParseUint(seqText, 10, 64)
	require.NoError(t, err)
	return ms, seq
}
