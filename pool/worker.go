// Workers translate pool deliveries into handler starts and stops. A running
// job keeps its ownership across repeated deliveries until it stops or moves.
// Local shutdown releases accepted handlers before distributed recovery begins;
// saved job records remain available even after the local handlers stop.
package pool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
	redis "github.com/redis/go-redis/v9"
	"goa.design/clue/log"

	"goa.design/pulse/pulse"
	"goa.design/pulse/rmap"
	"goa.design/pulse/streaming"
	"goa.design/pulse/streaming/options"
)

type (
	// Worker is a worker that handles jobs with a given payload type.
	Worker struct {
		// Unique worker ID
		ID string
		// Time worker was created.
		CreatedAt time.Time

		node           *Node
		handler        JobHandler
		stream         *streaming.Stream
		reader         *streaming.Reader
		done           chan struct{}
		jobsMap        *rmap.Map
		jobPayloadsMap *rmap.Map
		keepAliveMap   *rmap.Map
		shutdownMap    *rmap.Map
		workerTTL      time.Duration
		requeueTimeout time.Duration
		logger         pulse.Logger
		wg             sync.WaitGroup
		// jobsLock serializes handler starts, stops, settlement updates and moves.
		// Keep it separate from lock so heartbeat loss can close intake immediately.
		jobsLock sync.Mutex

		jobs        sync.Map // jobs being handled by the worker indexed by job key
		nodeStreams sync.Map

		lock    sync.RWMutex
		stopped bool
		// streamDestroyed records completion of the retryable distributed stop
		// side effect after local worker goroutines have stopped.
		streamDestroyed bool
	}

	// Job is a job that can be added to a worker.
	Job struct {
		// Key is used to identify the worker that handles the job.
		Key string
		// Payload is the job payload.
		Payload []byte
		// CreatedAt is the time the job was created.
		CreatedAt time.Time
		// Requeued indicates that this start event moves or recovers an existing
		// durable job payload rather than admitting a new dispatched job.
		Requeued bool
		// Worker is the worker that handles the job.
		Worker *Worker
		// NodeID is the ID of the node that created the job.
		NodeID string
		// dispatchID correlates an admitted dispatch before its event is
		// published. It is intentionally not part of the public job contract.
		dispatchID string
		// stopped marks a job whose local handler has already stopped while
		// durable stop settlement and map cleanup are completing.
		stopped bool
	}

	// JobHandler starts and stops jobs owned by a worker.
	JobHandler interface {
		// Start accepts a job and returns after the handler has started its work.
		// While that job remains accepted on this worker, repeated recovery
		// deliveries with the same key and payload do not call Start again.
		// Recovery after process loss may call Start on another worker, so
		// external effects must still tolerate a replay.
		// If intake stops before acceptance, Pulse leaves the delivery pending
		// without calling Start. Start errors other than ErrRequeue remain
		// terminal once their saved ownership and payload have been removed.
		Start(job *Job) error
		// Stop releases the accepted job before its key stops or moves. Pulse
		// serializes Start and Stop calls for each worker. Close, RemoveWorker,
		// and Shutdown wait for successful Stops regardless of recovery ownership.
		// A failed Stop leaves the local job available for another stop attempt.
		// A successful Stop is not repeated when saved-job cleanup needs a retry.
		Stop(key string) error
	}

	// NotificationHandler handles notifications for jobs owned by the worker.
	NotificationHandler interface {
		// HandleNotification handles a job-scoped notification.
		HandleNotification(key string, payload []byte) error
	}

	// MessageHandler handles keyed messages that are routed by the pool hash ring
	// without requiring a running job with the same key. Returning ErrRequeue
	// leaves the message pending for redelivery; any other error is terminal.
	MessageHandler interface {
		// HandleMessage handles a keyed message.
		HandleMessage(key string, payload []byte) error
	}

	// ack is a worker event acknowledgement.
	ack struct {
		// EventID is the ID of the event being acknowledged.
		EventID string
		// JobKey is the singleton admission key completed by this ack.
		JobKey string
		// Error is the error that occurred while handling the event if any.
		Error string
	}
)

var (
	errJobNotOwned = errors.New("job not owned by worker")

	// errDispatchIdentityMismatch reports that a start event's payload
	// diverged from the admitted dispatch record. The identity is derived
	// from immutable event bytes, so this is an invariant violation that no
	// retry can repair: the event must be acknowledged with a terminal error.
	errDispatchIdentityMismatch = errors.New("dispatch payload identity mismatch")
)

// newWorker creates a new worker.
func newWorker(ctx context.Context, node *Node, h JobHandler) (*Worker, error) {
	wid := ulid.Make().String()
	createdAt, err := node.rdb.Time(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to read Redis time for worker %q: %w", wid, err)
	}
	stream, err := streaming.NewStream(workerStreamName(wid), node.rdb, options.WithStreamLogger(node.logger))
	if err != nil {
		return nil, fmt.Errorf("failed to create jobs stream for worker %q: %w", wid, err)
	}
	if _, err := stream.Add(ctx, evInit, marshalEnvelope(node.ID, []byte(wid))); err != nil {
		destroyErr := stream.Destroy(context.WithoutCancel(ctx))
		return nil, errors.Join(
			fmt.Errorf("failed to add init event to worker stream %q: %w", workerStreamName(wid), err),
			destroyErr,
		)
	}
	reader, err := stream.NewReader(ctx, options.WithReaderBlockDuration(node.workerTTL/2), options.WithReaderStartAtOldest())
	if err != nil {
		destroyErr := stream.Destroy(context.WithoutCancel(ctx))
		return nil, errors.Join(
			fmt.Errorf("failed to create reader for worker %q: %w", wid, err),
			destroyErr,
		)
	}
	// Save discovery and the first heartbeat together so cleanup cannot
	// observe a newly published worker without a heartbeat.
	if err := node.registerWorker(ctx, wid, createdAt, stream); err != nil {
		reader.Close()
		destroyErr := stream.Destroy(context.WithoutCancel(ctx))
		var removeErr error
		// Retire the stream before deleting discovery. If retirement fails,
		// keep the entry so another node can finish the worker's cleanup.
		if destroyErr == nil {
			removeErr = node.removeWorkerRegistration(context.WithoutCancel(ctx), wid, createdAt, stream)
		}
		return nil, errors.Join(
			fmt.Errorf("failed to register worker %q in pool %q: %w", wid, node.PoolName, err),
			removeErr,
			destroyErr,
		)
	}
	w := &Worker{
		ID:             wid,
		node:           node,
		handler:        h,
		CreatedAt:      createdAt,
		stream:         stream,
		reader:         reader,
		done:           make(chan struct{}),
		jobsMap:        node.jobMap,
		jobPayloadsMap: node.jobPayloadMap,
		keepAliveMap:   node.workerKeepAliveMap,
		shutdownMap:    node.nodeShutdownMap,
		workerTTL:      node.workerTTL,
		requeueTimeout: node.requeueTimeout,
		logger:         node.logger.WithPrefix("worker", wid),
		jobs:           sync.Map{},
		nodeStreams:    sync.Map{},
	}

	w.logger.Info("created",
		"worker_ttl", w.workerTTL,
		"worker_requeue_timeout", w.requeueTimeout)

	w.wg.Add(2)

	// Create new context for the worker so that canceling the original one does
	// not cancel the worker.
	logCtx := context.Background()
	logCtx = log.WithContext(logCtx, ctx)
	events := reader.Subscribe()
	pulse.Go(w.logger, func() { w.handleEvents(logCtx, events) })
	pulse.Go(w.logger, func() { w.keepAlive(logCtx) })

	return w, nil
}

// Jobs returns the jobs handled by the worker.
func (w *Worker) Jobs() []*Job {
	var keys []string
	w.jobs.Range(func(key, _ any) bool {
		keys = append(keys, key.(string))
		return true
	})
	sort.Strings(keys)
	jobs := make([]*Job, 0, len(keys))
	for _, key := range keys {
		j, ok := w.jobs.Load(key)
		if !ok {
			continue
		}
		job := j.(*Job)
		if job.stopped {
			continue
		}
		jobs = append(jobs, &Job{
			Key:       key,
			Payload:   job.Payload,
			CreatedAt: job.CreatedAt,
			Worker:    &Worker{ID: w.ID, node: w.node, CreatedAt: w.CreatedAt},
			NodeID:    job.NodeID,
			Requeued:  job.Requeued,
		})
	}
	return jobs
}

// IsStopped reports whether worker intake has stopped accepting deliveries.
// Accepted handlers may still be stopping or waiting for a failed Stop to retry.
func (w *Worker) IsStopped() bool {
	w.lock.RLock()
	defer w.lock.RUnlock()
	return w.stopped
}

// handleEvents is the worker loop.
func (w *Worker) handleEvents(ctx context.Context, c <-chan *streaming.Event) {
	defer w.wg.Done()

	for {
		select {
		case ev, ok := <-c:
			if !ok {
				return
			}
			if err := w.refreshHeartbeat(ctx); err != nil {
				w.logger.Error(fmt.Errorf("worker intake heartbeat failed: %w", err))
				if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
					return
				}
				continue
			}
			nodeID, payload, err := unmarshalEnvelope(ev.Payload)
			if err != nil {
				w.dropMalformedEvent(ctx, ev, fmt.Errorf("decode worker event envelope: %w", err))
				continue
			}
			var dispatched *Job
			switch ev.EventName {
			case evInit:
				w.logger.Debug("handleEvents: received init", "event", ev.EventName, "id", ev.ID)
				continue
			case evStartJob:
				w.logger.Debug("handleEvents: received start job", "event", ev.EventName, "id", ev.ID)
				dispatched, err = unmarshalJob(payload)
				if err == nil {
					err = w.startJob(ctx, dispatched)
				}
			case evMessage:
				w.logger.Debug("handleEvents: received message", "event", ev.EventName, "id", ev.ID)
				var key string
				key, payload, err = unmarshalKeyedPayload(payload)
				if err == nil {
					err = w.message(key, payload)
				}
			case evStopJob:
				w.logger.Debug("handleEvents: received stop job", "event", ev.EventName, "id", ev.ID)
				var key string
				key, err = unmarshalJobKey(payload)
				if err == nil {
					err = w.stopJob(ctx, key)
				}
			case evNotify:
				w.logger.Debug("handleEvents: received notify", "event", ev.EventName, "id", ev.ID)
				var key string
				key, payload, err = unmarshalKeyedPayload(payload)
				if err == nil {
					err = w.notify(ctx, key, payload)
				}
			default:
				err = fmt.Errorf("unknown worker event %q", ev.EventName)
			}
			if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
				w.stopIntake()
				return
			}
			w.completeEvent(ctx, nodeID, ev, dispatched, err, w.ackPoolEvent, w.node.ownDispatchSettlement)
		case <-w.done:
			w.logger.Debug("handleEvents: done")
			return
		}
	}
}

// completeEvent leaves retryable results pending without acknowledging or
// settling them. Other results go to exact-dispatch settlement when the job
// has a dispatch ID, or ordinary acknowledgement otherwise. The operations
// supplied by the worker loop own those two completion routes.
func (w *Worker) completeEvent(
	ctx context.Context,
	nodeID string,
	event *streaming.Event,
	dispatched *Job,
	resultErr error,
	acknowledge func(context.Context, string, string, error),
	settle func(*Worker, string, string, *Job, error),
) {
	if errors.Is(resultErr, ErrRequeue) {
		w.logger.Info("requeue", "event", event.EventName, "id", event.ID)
		return
	}
	if dispatched != nil && dispatched.dispatchID != "" {
		settle(w, nodeID, event.ID, dispatched, resultErr)
	} else {
		acknowledge(ctx, nodeID, event.ID, resultErr)
	}
	if resultErr != nil {
		w.logger.Error(fmt.Errorf("handler failed: %w", resultErr), "event", event.EventName, "id", event.ID)
	}
}

// dropMalformedEvent logs and removes an envelope that cannot identify its
// sender, so a permanent worker loop never reprocesses the poison entry.
func (w *Worker) dropMalformedEvent(ctx context.Context, event *streaming.Event, decodeErr error) {
	w.logger.Error(decodeErr, "event", event.EventName, "id", event.ID)
	if err := w.stream.Remove(ctx, event.ID); err != nil {
		w.logger.Error(fmt.Errorf("drop malformed worker event %s: %w", event.ID, err))
	}
}

// stop joins worker intake and releases its accepted handlers before destroying
// the worker stream. A failed Stop is returned without forgetting the local job.
func (w *Worker) stop(ctx context.Context) error {
	if err := w.stopLocal(); err != nil {
		return err
	}
	w.lock.RLock()
	destroyed := w.streamDestroyed
	w.lock.RUnlock()
	if destroyed {
		return nil
	}
	if err := w.stream.Destroy(ctx); err != nil {
		return fmt.Errorf("failed to destroy stream for worker: %w", err)
	}
	w.lock.Lock()
	w.streamDestroyed = true
	w.lock.Unlock()
	return nil
}

// stopLocal joins worker intake, then releases every accepted handler without
// changing saved job records. It returns all Stop errors and retains failed
// jobs so another call can retry them after distributed cleanup or recovery.
func (w *Worker) stopLocal() error {
	w.stopIntake()
	w.wg.Wait()

	// Intake can no longer start handlers. Serialize with any remaining move
	// before releasing local jobs, and keep failed jobs for another attempt.
	w.jobsLock.Lock()
	defer w.jobsLock.Unlock()
	var stopErr error
	w.jobs.Range(func(key, value any) bool {
		jobKey := key.(string)
		if value.(*Job).stopped {
			w.jobs.Delete(jobKey)
			return true
		}
		if err := w.handler.Stop(jobKey); err != nil {
			stopErr = errors.Join(stopErr, fmt.Errorf("failed to stop job %q: %w", jobKey, err))
			return true
		}
		w.jobs.Delete(jobKey)
		return true
	})
	return stopErr
}

// stopIntake closes worker-owned input without joining the calling goroutine.
func (w *Worker) stopIntake() {
	w.lock.Lock()
	firstAttempt := !w.stopped
	if firstAttempt {
		w.stopped = true
	}
	w.lock.Unlock()

	if firstAttempt {
		close(w.done)
		w.reader.Close()
	}
}

// startJob accepts one delivery while excluding a concurrent stop or move.
func (w *Worker) startJob(ctx context.Context, job *Job) error {
	w.jobsLock.Lock()
	defer w.jobsLock.Unlock()
	if w.IsStopped() {
		// Intake ended before acceptance. Leave either dispatch format pending
		// so routing can select a worker that still accepts jobs.
		return fmt.Errorf("%w: worker %q stopped before accepting job", ErrRequeue, w.ID)
	}
	if _, running := w.jobs.Load(job.Key); job.Requeued && !running {
		// This delivery may have waited while rebalance moved the job. Leave
		// it pending for routing to the current worker instead of restarting
		// the handler on the worker that just released it. Internal restarts
		// after a failed move call startJobLocked directly to restore ownership.
		workerID, err := w.node.workerForEvent(evStartJob, job.Key)
		if err != nil {
			return errors.Join(ErrRequeue, err)
		}
		if workerID != w.ID {
			return ErrRequeue
		}
	}
	return w.startJobLocked(ctx, job)
}

// startJobLocked starts a new handler or acknowledges its accepted delivery.
// The caller holds jobsLock through ownership writes and failed-start cleanup.
// Internal restarts restore ownership without repeating delivery routing.
func (w *Worker) startJobLocked(ctx context.Context, job *Job) error {
	if w.IsStopped() {
		return fmt.Errorf("%w: worker %q stopped before accepting job", ErrRequeue, w.ID)
	}
	if err := w.refreshHeartbeat(ctx); err != nil {
		return err
	}
	if err := w.node.ensureGenerationActive(ctx); err != nil {
		return err
	}
	if value, ok := w.jobs.Load(job.Key); ok {
		existing := value.(*Job)
		if existing.stopped {
			return ErrRequeue
		}
		return w.acceptRunningJob(ctx, existing, job)
	}
	if job.dispatchID != "" {
		claimed, err := w.claimDispatchedStart(ctx, job)
		if err != nil {
			if errors.Is(err, errDispatchIdentityMismatch) {
				// Invariant violation: fail the event terminally instead of
				// redelivering bytes that can never match their admission.
				return err
			}
			return errors.Join(ErrRequeue, err)
		}
		if !claimed {
			return ErrRequeue
		}
	} else if job.Requeued {
		claimed, err := w.claimRequeuedStart(ctx, job)
		if err != nil {
			return err
		}
		if !claimed {
			return nil
		}
	} else {
		if err := w.node.appendPoolMapValue(ctx, w.node.resources.jobs, w.ID, job.Key); err != nil {
			w.logger.Error(fmt.Errorf("failed to add job %q to jobs map: %w, requeueing", job.Key, err))
			return ErrRequeue
		}
		if err := w.node.setPoolMap(ctx, w.node.resources.jobPayloads, job.Key, string(job.Payload)); err != nil {
			w.logger.Error(fmt.Errorf("failed to add job payload %q to job payloads map: %w, requeueing", job.Key, err))
			if cleanupErr := w.cleanupFailedStart(ctx, job.Key); cleanupErr != nil {
				return errors.Join(
					ErrRequeue,
					fmt.Errorf("persist job payload %q: %w", job.Key, err),
					cleanupErr,
				)
			}
			return ErrRequeue
		}
	}
	return w.startHandler(ctx, job, w.cleanupFailedStart)
}

// startHandler accepts a job whose ownership and payload have been saved.
// Start success records local execution for a later Stop. Start failure is
// terminal only after saved-job cleanup succeeds; otherwise delivery retries.
// The caller holds jobsLock, and cleanup removes the failed job's saved data.
func (w *Worker) startHandler(ctx context.Context, job *Job, cleanup func(context.Context, string) error) error {
	job.Worker = w
	if err := w.handler.Start(job); err != nil {
		w.logger.Debug("handler failed to start job", "job", job.Key, "error", err)
		if cleanupErr := cleanup(ctx, job.Key); cleanupErr != nil {
			return errors.Join(ErrRequeue, err, cleanupErr)
		}
		return err
	}
	w.logger.Info("started job", "job", job.Key)
	w.jobs.Store(job.Key, job)
	return nil
}

// acceptRunningJob checks a repeated delivery without changing the running handler.
// Exact dispatches still prove their original key and bytes against Redis; a
// different pending dispatch or payload cannot replace the accepted handler.
func (w *Worker) acceptRunningJob(ctx context.Context, running, incoming *Job) error {
	if incoming.dispatchID != "" {
		identity, err := dispatchIdentity(incoming.Key, incoming.Payload)
		if err != nil {
			return err
		}
		record, err := w.node.readDispatchRecord(ctx, incoming.dispatchID, identity)
		if err != nil {
			if errors.Is(err, ErrDispatchConflict) {
				return fmt.Errorf("%w: job %q dispatch %q",
					errDispatchIdentityMismatch, incoming.Key, incoming.dispatchID)
			}
			return errors.Join(ErrRequeue, err)
		}
		if record.status == dispatchTerminal {
			return dispatchTerminalError(record)
		}
		if incoming.dispatchID != running.dispatchID {
			return fmt.Errorf("%w: job %q belongs to another dispatch", ErrJobExists, incoming.Key)
		}
	}
	if !bytes.Equal(running.Payload, incoming.Payload) {
		return fmt.Errorf("%w: job %q has a different payload", ErrJobExists, incoming.Key)
	}
	return w.restoreRunningJob(ctx, running)
}

// claimDispatchedStart creates durable ownership exactly once for the pending
// dispatch capability before the handler can run.
func (w *Worker) claimDispatchedStart(ctx context.Context, job *Job) (bool, error) {
	identity, err := dispatchIdentity(job.Key, job.Payload)
	if err != nil {
		return false, fmt.Errorf("claim dispatched start for job %q: %w", job.Key, err)
	}
	result, err := claimWorkerStartScript.Run(
		ctx,
		w.node.rdb,
		[]string{
			fmt.Sprintf("pulse:stream:%s:lifecycle", w.node.poolStream.Name),
			rmapContentKey(w.node.resources.jobPending),
			dispatchRecordKey(w.node.resources.dispatches, job.dispatchID),
			rmapContentKey(w.node.resources.jobPayloads),
			rmapContentKey(w.node.resources.jobs),
			rmapUpdateChannel(w.node.resources.jobs),
			rmapUpdateChannel(w.node.resources.jobPayloads),
			rmapContentKey(w.node.resources.workers),
			rmapContentKey(w.node.resources.workerCleanup),
		},
		w.node.resources.generation,
		"active",
		job.Key,
		job.dispatchID,
		w.ID,
		job.Payload,
		identity,
	).Int64()
	if err != nil {
		if redis.HasErrorPrefix(err, "DISPATCHIDENTITYMISMATCH") {
			return false, fmt.Errorf("%w: job %q dispatch %q", errDispatchIdentityMismatch, job.Key, job.dispatchID)
		}
		return false, fmt.Errorf("claim dispatched start for job %q: %w", job.Key, err)
	}
	return result == 1, nil
}

// claimRequeuedStart atomically binds this worker to an existing saved payload
// for a Requeued: true delivery, returning (false, nil) when the job payload
// was already deleted by stopJob or failed-start cleanup.
func (w *Worker) claimRequeuedStart(ctx context.Context, job *Job) (bool, error) {
	result, err := claimRequeuedStartScript.Run(
		ctx,
		w.node.rdb,
		[]string{
			fmt.Sprintf("pulse:stream:%s:lifecycle", w.node.poolStream.Name),
			rmapContentKey(w.node.resources.jobPayloads),
			rmapContentKey(w.node.resources.jobPending),
			rmapContentKey(w.node.resources.jobs),
			rmapUpdateChannel(w.node.resources.jobs),
			rmapContentKey(w.node.resources.workers),
			rmapContentKey(w.node.resources.workerCleanup),
			rmapContentKey(w.node.resources.nodeKeepAlive),
		},
		w.node.resources.generation,
		"active",
		job.Key,
		w.ID,
		job.Payload,
		workerCleanupFenceField(w.ID),
		w.node.ID,
		nodeCleanupField(w.node.ID),
	).Int64()
	if err != nil {
		if redis.HasErrorPrefix(err, "JOBPAYLOADCONFLICT") {
			return false, fmt.Errorf("%w: job %q has a different payload", ErrJobExists, job.Key)
		}
		if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
			return false, err
		}
		return false, errors.Join(ErrRequeue, fmt.Errorf("claim requeued start for job %q: %w", job.Key, poolBoundaryError(err)))
	}
	if result == 2 {
		return false, ErrRequeue
	}
	return result == 1, nil
}

// cleanupFailedStart atomically removes durable ownership and payload under the
// exact pool, node, and worker liveness fences. Callers must retry the event
// while this recipe fails and may report terminal handler failure or acknowledge
// stop only after it succeeds.
func (w *Worker) cleanupFailedStart(ctx context.Context, key string) error {
	err := cleanupFailedStartScript.Run(
		ctx,
		w.node.rdb,
		[]string{
			fmt.Sprintf("pulse:stream:%s:lifecycle", w.node.poolStream.Name),
			rmapContentKey(w.node.resources.jobs),
			rmapUpdateChannel(w.node.resources.jobs),
			rmapContentKey(w.node.resources.jobPayloads),
			rmapUpdateChannel(w.node.resources.jobPayloads),
			rmapContentKey(w.node.resources.workers),
			rmapContentKey(w.node.resources.workerCleanup),
			rmapContentKey(w.node.resources.jobPending),
			jobAdmissionsKey(w.node.resources.dispatches),
			rmapContentKey(w.node.resources.nodeKeepAlive),
		},
		w.node.resources.generation,
		w.ID,
		key,
		"active",
		workerCleanupFenceField(w.ID),
		w.node.ID,
		nodeCleanupField(w.node.ID),
	).Err()
	if err != nil {
		if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
			return err
		}
		return fmt.Errorf("clean failed start for job %q: %w", key, poolBoundaryError(err))
	}
	return nil
}

// markDispatchSettled makes a successfully started exact-dispatch job eligible
// for ordinary running-job rebalancing only after its original dispatch event
// and durable terminal record have settled atomically.
func (w *Worker) markDispatchSettled(key, dispatchID string) {
	w.jobsLock.Lock()
	defer w.jobsLock.Unlock()
	value, ok := w.jobs.Load(key)
	if !ok {
		return
	}
	job := value.(*Job)
	if job.dispatchID != dispatchID {
		return
	}
	settled := *job
	settled.dispatchID = ""
	w.jobs.Store(key, &settled)
}

// stopJob stops local execution, settles any pending exact-dispatch record so a
// redelivered start cannot re-claim the stopped job, and atomically removes
// durable worker ownership and job payload before acknowledging evStopJob.
func (w *Worker) stopJob(ctx context.Context, key string) error {
	w.jobsLock.Lock()
	defer w.jobsLock.Unlock()

	if w.IsStopped() {
		return fmt.Errorf("%w: worker %q stopped before stopping job %q", ErrRequeue, w.ID, key)
	}
	if err := w.refreshHeartbeat(ctx); err != nil {
		if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
			return err
		}
		return errors.Join(ErrRequeue, err)
	}
	value, ok := w.jobs.Load(key)
	if !ok {
		return ErrRequeue
	}
	running := value.(*Job)
	if err := w.node.ensureGenerationActive(ctx); err != nil {
		return errors.Join(ErrRequeue, err)
	}
	if !running.stopped {
		if err := w.handler.Stop(key); err != nil {
			return errors.Join(ErrRequeue, fmt.Errorf("failed to stop job %q: %w", key, err))
		}
		stopped := *running
		stopped.stopped = true
		w.jobs.Store(key, &stopped)
		running = &stopped
		if err := w.refreshHeartbeat(ctx); err != nil {
			if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
				return err
			}
			return errors.Join(ErrRequeue, err)
		}
	}
	if running.dispatchID != "" {
		if _, err := w.node.settleDispatch(ctx, key, running.dispatchID, nil); err != nil {
			return errors.Join(ErrRequeue, err)
		}
		settled := *running
		settled.dispatchID = ""
		w.jobs.Store(key, &settled)
	}
	if err := w.cleanupFailedStart(ctx, key); err != nil {
		if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
			return err
		}
		return errors.Join(ErrRequeue, err)
	}
	w.jobs.Delete(key)
	w.logger.Info("stopped job", "job", key)
	return nil
}

// releaseJob stops local execution and removes this worker's ownership while
// preserving the shared payload for another worker to claim. The caller holds
// jobsLock so another delivery cannot start or acknowledge this job mid-stop.
func (w *Worker) releaseJob(ctx context.Context, key string) error {
	if _, ok := w.jobs.Load(key); !ok {
		return fmt.Errorf("%w: %s", errJobNotOwned, key)
	}
	if err := w.node.ensureGenerationActive(ctx); err != nil {
		return err
	}
	if err := w.handler.Stop(key); err != nil {
		return fmt.Errorf("failed to stop job %q: %w", key, err)
	}
	w.logger.Debug("stopped job", "job", key)
	w.jobs.Delete(key)
	if err := w.node.removePoolMapValue(ctx, w.node.resources.jobs, w.ID, key); err != nil {
		return fmt.Errorf("failed to release job %q from jobs map: %w", key, err)
	}
	return nil
}

// notify delivers a job-scoped notification after verifying local ownership.
func (w *Worker) notify(_ context.Context, key string, payload []byte) error {
	if w.IsStopped() {
		w.logger.Debug("worker stopped, ignoring notification")
		return nil
	}
	value, ok := w.jobs.Load(key)
	if !ok || value.(*Job).stopped {
		return ErrRequeue
	}
	nh, ok := w.handler.(NotificationHandler)
	if !ok {
		w.logger.Error(fmt.Errorf("worker does not implement NotificationHandler, ignoring notification"), "worker", w.ID)
		return nil
	}
	w.logger.Debug("handled notification", "payload", string(payload))
	return nh.HandleNotification(key, payload)
}

// message handles a keyed message routed by the pool hash ring. Unlike
// notifications, messages are independent of job ownership.
func (w *Worker) message(key string, payload []byte) error {
	if w.IsStopped() {
		return fmt.Errorf("worker %q stopped", w.ID)
	}
	mh, ok := w.handler.(MessageHandler)
	if !ok {
		return fmt.Errorf("worker %q does not implement MessageHandler", w.ID)
	}
	w.logger.Debug("handled message", "payload", string(payload))
	return mh.HandleMessage(key, payload)
}

// ackPoolEvent publishes the worker outcome to the originating node. It retries
// while that node stream exists; a vanished exact generation leaves the
// original pool event to sink recovery, while dispatched starts are already
// durably terminal through settleDispatchedStart.
func (w *Worker) ackPoolEvent(ctx context.Context, nodeID, eventID string, ackerr error) {
	var msg string
	if ackerr != nil {
		msg = ackerr.Error()
	}
	ack := &ack{EventID: eventID, Error: msg}
	payload := marshalEnvelope(w.ID, marshalAck(ack))
	delay := 100 * time.Millisecond
	for {
		stream, err := w.node.getNodeStream(nodeID)
		if err == nil {
			_, err = stream.Add(ctx, evAck, payload, options.WithOnlyIfStreamExists())
		}
		if err == nil {
			return
		}
		if errors.Is(err, streaming.ErrStreamNotFound) ||
			errors.Is(err, streaming.ErrStreamDestroyed) {
			return
		}
		w.logger.Error(
			fmt.Errorf("failed to ack event %q from node %q: %w", eventID, nodeID, err),
			"retry_in",
			delay,
		)
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
			delay = min(delay*2, 5*time.Second)
		case <-ctx.Done():
			timer.Stop()
			return
		case <-w.done:
			timer.Stop()
			return
		}
	}
}

// keepAlive keeps the worker registration up-to-date until ctx is cancelled.
func (w *Worker) keepAlive(ctx context.Context) {
	defer w.wg.Done()

	ticker := time.NewTicker(w.workerTTL / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if w.IsStopped() {
				return // Let's not recreate the map if we just deleted it
			}
			if err := w.refreshHeartbeat(ctx); err != nil {
				w.logger.Error(fmt.Errorf("failed to update worker keep-alive: %w", err))
				if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
					return
				}
			}
		case <-w.done:
			w.logger.Debug("keepAlive: done")
			return
		}
	}
}

// refreshHeartbeat renews the Redis-time worker liveness proof. A cleanup
// fence is terminal and closes intake before further handler or ownership work.
func (w *Worker) refreshHeartbeat(ctx context.Context) error {
	_, err := w.node.updateWorkerHeartbeat(ctx, w.ID)
	if redis.HasErrorPrefix(err, "WORKERCLEANUPLOST") {
		w.stopIntake()
	}
	return err
}

// rebalance rebalances the jobs handled by the worker.
func (w *Worker) rebalance(ctx context.Context, activeWorkers []string) {
	w.jobsLock.Lock()
	defer w.jobsLock.Unlock()

	w.logger.Debug("rebalance")
	rebalanced := make(map[string]*Job)
	w.jobs.Range(func(key, value any) bool {
		job := value.(*Job)
		if job.dispatchID != "" || job.stopped {
			return true
		}
		wid := activeWorkers[w.node.h.Hash(job.Key, int64(len(activeWorkers)))]
		if wid != w.ID {
			rebalanced[job.Key] = job
		}
		return true
	})
	total := len(rebalanced)
	if total == 0 {
		w.logger.Debug("rebalance: no jobs to rebalance")
		return
	}
	for key, job := range rebalanced {
		requeue := *job
		requeue.Requeued = true
		requeue.dispatchID = ""
		if err := w.releaseJob(ctx, key); err != nil {
			w.logger.Error(fmt.Errorf("rebalance: failed to release job: %w", err), "job", key)
			if _, ok := w.jobs.Load(key); !ok {
				if err := w.startJobLocked(ctx, &requeue); err != nil {
					w.logger.Error(fmt.Errorf("rebalance: failed to restart job: %w", err), "job", key)
				}
			}
			continue
		}
		if _, err := w.node.poolStream.Add(ctx, evStartJob, marshalJob(&requeue)); err != nil {
			w.logger.Error(fmt.Errorf("rebalance: failed to requeue job: %w", err), "job", key)
			if err := w.startJobLocked(ctx, &requeue); err != nil {
				w.logger.Error(fmt.Errorf("rebalance: failed to restart job: %w", err), "job", key)
				continue
			}
			continue
		}
		delete(rebalanced, key)
	}
}

// requeueJobs republishes the worker's saved jobs after local handlers stop and
// dispatch outcomes settle. The shared requeue lease selects one publisher.
// When acquisition is refused, saved worker records remain for recovery by
// another cleanup owner. Empty local jobs never imply that recovery completed.
func (w *Worker) requeueJobs(ctx context.Context) error {
	w.jobsLock.Lock()
	defer w.jobsLock.Unlock()

	lease, err := w.node.acquireGracefulRequeue(ctx, w.ID)
	if err != nil {
		return fmt.Errorf("requeueJobs: failed to acquire requeue lease: %w", err)
	}
	if lease == nil {
		w.logger.Debug("requeueJobs: requeue owned elsewhere, skipping")
		return nil
	}
	complete := false
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if err := w.node.releaseWorkerCleanup(releaseCtx, lease, complete); err != nil {
			w.logger.Error(fmt.Errorf("requeueJobs: release lease: %w", err))
		}
	}()

	retryUntil := time.Now().Add(w.requeueTimeout)
	for {
		complete = w.node.requeueWorkerJobs(ctx, lease)
		if complete || !retryUntil.After(time.Now()) {
			break
		}
		if err := w.node.renewWorkerCleanup(ctx, lease); err != nil {
			return fmt.Errorf("requeueJobs: requeue lease lost: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !complete {
		return fmt.Errorf("requeueJobs: failed to requeue worker jobs after retrying for %v", w.requeueTimeout)
	}
	w.logger.Info("requeued worker jobs")
	return nil
}

// workerStreamName returns the name of the stream used to communicate with the
// worker with the given ID.
func workerStreamName(id string) string {
	return "worker:" + id
}
