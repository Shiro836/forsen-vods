package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultPollInterval      = 2 * time.Second
	defaultReapInterval      = 30 * time.Second
	defaultHeartbeatInterval = 30 * time.Second
	defaultShutdownTimeout   = 15 * time.Second
	notifyReconnectDelay     = 2 * time.Second
	progressPublishInterval  = 400 * time.Millisecond
)

// HandlerFunc executes a claimed job. Return nil on success, NewTransientError
// for retryable failures, or NewPermanentError for terminal failures.
type HandlerFunc func(ctx context.Context, job *Job) error

// HeartbeatFunc persists a liveness heartbeat (and optional progress payload)
// for the currently running job and publishes throttled SSE progress events.
type HeartbeatFunc func(progress *JobProgress) error

type heartbeatContextKey struct{}
type attemptInfoContextKey struct{}

// HeartbeatFromContext retrieves the job's HeartbeatFunc injected by Pool.
func HeartbeatFromContext(ctx context.Context) (HeartbeatFunc, bool) {
	if ctx == nil {
		return nil, false
	}
	fn, ok := ctx.Value(heartbeatContextKey{}).(HeartbeatFunc)
	return fn, ok && fn != nil
}

// AttemptInfoFromContext retrieves the attempt and retry budget metadata injected by Pool.
func AttemptInfoFromContext(ctx context.Context) (AttemptInfo, bool) {
	if ctx == nil {
		return AttemptInfo{}, false
	}
	info, ok := ctx.Value(attemptInfoContextKey{}).(AttemptInfo)
	return info, ok
}

// LaneConfig configures an isolated resource lane inside a Pool.
type LaneConfig struct {
	Name     string
	Workers  int
	JobTypes []string
}

// PoolConfig configures worker polling, heartbeat, stale reaping, LISTEN/NOTIFY,
// and shutdown behavior.
type PoolConfig struct {
	PollInterval      time.Duration
	ReapInterval      time.Duration
	HeartbeatInterval time.Duration
	WorkerPrefix      string
	ShutdownTimeout   time.Duration
	// NotifyPool optionally enables PostgreSQL LISTEN jobs_wakeup for instant cross-process wakeups.
	NotifyPool *pgxpool.Pool
	// BackoffFunc overrides BackoffDelay when set (useful in tests).
	BackoffFunc func(attempt int) time.Duration
}

type lane struct {
	cfg  LaneConfig
	wake chan struct{}
}

type activeJob struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
}

// Pool runs resource-isolated worker lanes that claim and execute DAG jobs
// from Repository, promote downstream dependents, handle backoff retries,
// publish progress/status events to events.Bus, and reap stale jobs.
type Pool struct {
	repo   Repository
	bus    *events.Bus
	logger *slog.Logger
	cfg    PoolConfig

	mu       sync.RWMutex
	lanes    []*lane
	handlers map[string]HandlerFunc

	activeMu sync.Mutex
	active   map[uuid.UUID]*activeJob
}

// NewPool creates a new resource-lane-aware worker Pool.
func NewPool(repo Repository, bus *events.Bus, logger *slog.Logger, cfg PoolConfig) *Pool {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = defaultReapInterval
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.WorkerPrefix == "" {
		cfg.WorkerPrefix = "worker"
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = defaultShutdownTimeout
	}
	if cfg.BackoffFunc == nil {
		cfg.BackoffFunc = BackoffDelay
	}
	return &Pool{
		repo:     repo,
		bus:      bus,
		logger:   logger,
		cfg:      cfg,
		handlers: make(map[string]HandlerFunc),
		active:   make(map[uuid.UUID]*activeJob),
	}
}

// AddLane registers a worker lane with the specified concurrency and allowed job types.
// If no jobTypes are provided, the lane may claim any job type.
func (p *Pool) AddLane(name string, workers int, jobTypes ...string) {
	if name == "" {
		name = "default"
	}
	if workers <= 0 {
		workers = 1
	}
	typesCopy := append([]string(nil), jobTypes...)

	p.mu.Lock()
	p.lanes = append(p.lanes, &lane{
		cfg: LaneConfig{
			Name:     name,
			Workers:  workers,
			JobTypes: typesCopy,
		},
		wake: make(chan struct{}, 1),
	})
	p.mu.Unlock()
}

// Handle registers the execution handler for jobType.
func (p *Pool) Handle(jobType string, fn HandlerFunc) {
	p.mu.Lock()
	p.handlers[jobType] = fn
	p.mu.Unlock()
}

func (p *Pool) getHandler(jobType string) (HandlerFunc, bool) {
	p.mu.RLock()
	fn, ok := p.handlers[jobType]
	p.mu.RUnlock()
	return fn, ok
}

// Notify sends a non-blocking wake signal to every registered lane.
func (p *Pool) Notify() {
	p.mu.RLock()
	lanes := p.lanes
	p.mu.RUnlock()

	for _, l := range lanes {
		select {
		case l.wake <- struct{}{}:
		default:
		}
	}
}

// NotifyJobType sends a non-blocking wake signal to lanes that handle jobType
// (or all lanes when jobType is empty).
func (p *Pool) NotifyJobType(jobType string) {
	if jobType == "" {
		p.Notify()
		return
	}
	p.mu.RLock()
	lanes := p.lanes
	p.mu.RUnlock()

	for _, l := range lanes {
		if len(l.cfg.JobTypes) == 0 || slices.Contains(l.cfg.JobTypes, jobType) {
			select {
			case l.wake <- struct{}{}:
			default:
			}
		}
	}
}

// CancelRunning immediately cancels the local context of jobID if it is
// currently executing inside this Pool.
func (p *Pool) CancelRunning(jobID uuid.UUID) {
	p.activeMu.Lock()
	entry, ok := p.active[jobID]
	p.activeMu.Unlock()

	if ok {
		entry.cancelled.Store(true)
		entry.cancel()
	}
}

// Run starts all configured lane workers, the stale-job reaper, and optional
// PostgreSQL LISTEN jobs_wakeup listener, blocking until ctx is cancelled and
// all active workers have finished or gracefully unclaimed their in-flight jobs.
func (p *Pool) Run(ctx context.Context) {
	p.mu.Lock()
	if len(p.lanes) == 0 {
		p.lanes = append(p.lanes, &lane{
			cfg:  LaneConfig{Name: "default", Workers: 1},
			wake: make(chan struct{}, 1),
		})
	}
	lanes := append([]*lane(nil), p.lanes...)
	p.mu.Unlock()

	var wg sync.WaitGroup

	// Start stale job reaper.
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.runReaper(ctx)
	}()

	// Start optional Postgres LISTEN jobs_wakeup listener.
	if p.cfg.NotifyPool != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runNotifyListener(ctx)
		}()
	}

	// Start lane workers.
	for _, l := range lanes {
		for w := 0; w < l.cfg.Workers; w++ {
			workerID := fmt.Sprintf("%s:%s:%d", p.cfg.WorkerPrefix, l.cfg.Name, w+1)
			wg.Add(1)
			go func(ln *lane, wid string) {
				defer wg.Done()
				p.runWorker(ctx, ln, wid)
			}(l, workerID)
		}
	}

	<-ctx.Done()
	wg.Wait()
}

func (p *Pool) runNotifyListener(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := p.cfg.NotifyPool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.logger.Warn("jobs: LISTEN acquire connection failed; falling back to polling", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(notifyReconnectDelay):
			}
			continue
		}

		if _, err := conn.Exec(ctx, `LISTEN jobs_wakeup`); err != nil {
			conn.Release()
			if ctx.Err() != nil {
				return
			}
			p.logger.Warn("jobs: LISTEN jobs_wakeup failed; retrying", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(notifyReconnectDelay):
			}
			continue
		}

		for ctx.Err() == nil {
			notif, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				if ctx.Err() == nil {
					p.logger.Warn("jobs: LISTEN WaitForNotification disconnected; reconnecting", "err", err)
				}
				break
			}
			if notif != nil {
				p.NotifyJobType(notif.Payload)
			}
		}

		conn.Release()
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(notifyReconnectDelay):
		}
	}
}

func (p *Pool) runReaper(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.ReapInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reaped, err := p.repo.ReapStale(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				p.logger.Warn("jobs: reap stale failed", "err", err)
				continue
			}
			if reaped > 0 {
				metrics.JobsReapedStaleTotal.Add(float64(reaped))
				p.logger.Info("jobs: reaped stale running jobs", "count", reaped)
				p.Notify()
			}
		}
	}
}

func (p *Pool) runWorker(ctx context.Context, ln *lane, workerID string) {
	timer := time.NewTimer(p.cfg.PollInterval)
	defer timer.Stop()

	for {
		if ctx.Err() != nil {
			return
		}

		job, err := p.repo.Claim(ctx, workerID, ln.cfg.JobTypes)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.logger.Warn("jobs: claim failed", "worker_id", workerID, "lane", ln.cfg.Name, "err", err)
			p.waitForSignal(ctx, ln.wake, timer)
			continue
		}

		if job == nil {
			p.waitForSignal(ctx, ln.wake, timer)
			continue
		}

		// Wake a sibling worker in this lane in case additional jobs are queued.
		if ln.cfg.Workers > 1 {
			select {
			case ln.wake <- struct{}{}:
			default:
			}
		}

		p.executeJob(ctx, workerID, job)
	}
}

func (p *Pool) waitForSignal(ctx context.Context, wake <-chan struct{}, timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(p.cfg.PollInterval)

	select {
	case <-ctx.Done():
	case <-wake:
	case <-timer.C:
	}
}

func (p *Pool) executeJob(poolCtx context.Context, workerID string, job *Job) {
	start := time.Now()
	if !job.ScheduledAt.IsZero() {
		if waitSec := start.Sub(job.ScheduledAt).Seconds(); waitSec >= 0 {
			metrics.JobQueueWaitSeconds.WithLabelValues(job.JobType).Observe(waitSec)
		}
	}
	recordFinished := func(result string) {
		metrics.JobDurationSeconds.WithLabelValues(job.JobType).Observe(time.Since(start).Seconds())
		metrics.JobsCompletedTotal.WithLabelValues(job.JobType, result).Inc()
	}

	publishJobStatus(p.bus, job)

	handler, ok := p.getHandler(job.JobType)
	if !ok {
		errMsg := fmt.Sprintf("no handler registered for job type %q", job.JobType)
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), p.cfg.ShutdownTimeout)
		defer cleanupCancel()

		cascaded, err := p.repo.Fail(cleanupCtx, job.ID, workerID, job.Attempts, ErrClassPermanent, errMsg)
		if err != nil {
			if !errors.Is(err, ErrLeaseLost) {
				p.logger.Error("jobs: fail missing handler", "job_id", job.ID, "err", err)
			}
		} else {
			recordFinished("failed")
			errClass := ErrClassPermanent
			job.Status = StatusFailed
			job.ErrorClass = &errClass
			job.Error = &errMsg
			publishJobStatus(p.bus, job)
			for _, cj := range cascaded {
				publishJobStatus(p.bus, cj)
			}
			if job.BatchID != nil {
				publishBatchUpdated(p.bus, *job.BatchID, job.ArchiveID, "job_failed")
			}
		}
		return
	}

	jobCtx, jobCancel := context.WithCancel(poolCtx)
	entry := &activeJob{cancel: jobCancel}

	p.activeMu.Lock()
	p.active[job.ID] = entry
	p.activeMu.Unlock()

	defer func() {
		p.activeMu.Lock()
		delete(p.active, job.ID)
		p.activeMu.Unlock()
		jobCancel()
	}()

	var runCtx context.Context
	var runCancel context.CancelFunc
	if job.TimeoutSeconds > 0 {
		runCtx, runCancel = context.WithTimeout(jobCtx, time.Duration(job.TimeoutSeconds)*time.Second)
	} else {
		runCtx, runCancel = jobCtx, func() {}
	}
	defer runCancel()

	var leaseLost atomic.Bool
	onLeaseLost := func() {
		if leaseLost.CompareAndSwap(false, true) {
			p.logger.Warn("jobs: lease lost during execution; cancelling handler",
				"job_id", job.ID,
				"worker_id", workerID,
				"attempts", job.Attempts,
			)
			jobCancel()
		}
	}

	hbFn := p.makeHeartbeatFunc(runCtx, workerID, job, onLeaseLost)
	runCtx = context.WithValue(runCtx, heartbeatContextKey{}, hbFn)
	runCtx = context.WithValue(runCtx, attemptInfoContextKey{}, AttemptInfo{
		Attempt:    job.Attempts,
		MaxRetries: job.MaxRetries,
	})

	// Background auto-heartbeat loop keeps the lease alive for handlers that do not
	// report progress frequently, and aborts the handler promptly if the lease is lost.
	hbLoopCtx, hbLoopCancel := context.WithCancel(runCtx)
	var hbWg sync.WaitGroup
	hbWg.Add(1)
	go func() {
		defer hbWg.Done()
		ticker := time.NewTicker(p.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbLoopCtx.Done():
				return
			case <-ticker.C:
				tickCtx, tickCancel := context.WithTimeout(hbLoopCtx, 5*time.Second)
				err := p.repo.Heartbeat(tickCtx, job.ID, workerID, job.Attempts, nil)
				tickCancel()
				if err != nil {
					if errors.Is(err, ErrLeaseLost) {
						onLeaseLost()
						return
					}
					if hbLoopCtx.Err() == nil {
						p.logger.Warn("jobs: background heartbeat failed",
							"job_id", job.ID,
							"worker_id", workerID,
							"err", err,
						)
					}
				}
			}
		}
	}()

	runErr := p.invokeSafe(runCtx, handler, job)
	hbLoopCancel()
	hbWg.Wait()

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), p.cfg.ShutdownTimeout)
	defer cleanupCancel()

	// Check explicit cancellation first so cancelled jobs are never overwritten.
	if entry.cancelled.Load() {
		recordFinished("cancelled")
		p.logger.Info("jobs: job cancelled during execution", "job_id", job.ID, "worker_id", workerID)
		return
	}

	// Lease lost (reaped or cancelled concurrently): do not overwrite DB state.
	if leaseLost.Load() {
		if status, err := p.repo.GetJobStatus(cleanupCtx, job.ID); err == nil && status == StatusCancelled {
			recordFinished("cancelled")
		}
		return
	}

	// Graceful pool shutdown: return unfinished job to pending without burning a retry.
	if poolCtx.Err() != nil && runErr != nil {
		if status, err := p.repo.GetJobStatus(cleanupCtx, job.ID); err == nil && status == StatusCancelled {
			recordFinished("cancelled")
			return
		}
		if err := p.repo.Unclaim(cleanupCtx, job.ID, workerID, job.Attempts); err != nil {
			if !errors.Is(err, ErrLeaseLost) {
				p.logger.Error("jobs: unclaim on shutdown failed", "job_id", job.ID, "err", err)
			}
			return
		}
		job.Status = StatusPending
		if job.Attempts > 0 {
			job.Attempts--
		}
		publishJobStatus(p.bus, job)
		return
	}

	if runErr == nil {
		completed, promoted, err := p.repo.Complete(cleanupCtx, job.ID, workerID, job.Attempts)
		if err != nil {
			if errors.Is(err, ErrLeaseLost) {
				if status, sErr := p.repo.GetJobStatus(cleanupCtx, job.ID); sErr == nil && status == StatusCancelled {
					recordFinished("cancelled")
					return
				}
				p.logger.Warn("jobs: complete rejected due to lost lease", "job_id", job.ID, "worker_id", workerID)
				return
			}
			p.logger.Error("jobs: complete failed", "job_id", job.ID, "err", err)
			return
		}
		if !completed {
			recordFinished("cancelled")
			return
		}
		recordFinished("completed")
		job.Status = StatusCompleted
		publishJobStatus(p.bus, job)
		for _, pj := range promoted {
			publishJobStatus(p.bus, pj)
		}
		if len(promoted) > 0 {
			p.Notify()
		}
		if job.BatchID != nil {
			publishBatchUpdated(p.bus, *job.BatchID, job.ArchiveID, "job_completed")
		}
		return
	}

	// If job was cancelled in DB concurrently while handler returned an error, leave it cancelled.
	if status, err := p.repo.GetJobStatus(cleanupCtx, job.ID); err == nil && status == StatusCancelled {
		recordFinished("cancelled")
		return
	}

	// Permanent error: fail immediately without retrying.
	if IsPermanent(runErr) {
		errMsg := runErr.Error()
		cascaded, err := p.repo.Fail(cleanupCtx, job.ID, workerID, job.Attempts, ErrClassPermanent, errMsg)
		if err != nil {
			if !errors.Is(err, ErrLeaseLost) {
				p.logger.Error("jobs: fail permanent error", "job_id", job.ID, "err", err)
			}
			return
		}
		recordFinished("failed")
		errClass := ErrClassPermanent
		job.Status = StatusFailed
		job.ErrorClass = &errClass
		job.Error = &errMsg
		publishJobStatus(p.bus, job)
		for _, cj := range cascaded {
			publishJobStatus(p.bus, cj)
		}
		if job.BatchID != nil {
			publishBatchUpdated(p.bus, *job.BatchID, job.ArchiveID, "job_failed")
		}
		return
	}

	// Transient (or unclassified / timeout) error: retry with backoff while attempts < max_retries.
	if job.Attempts < job.MaxRetries {
		delay := p.cfg.BackoffFunc(job.Attempts)
		retryAt := time.Now().UTC().Add(delay)
		errMsg := runErr.Error()
		if err := p.repo.RetryScheduled(cleanupCtx, job.ID, workerID, job.Attempts, errMsg, retryAt); err != nil {
			if !errors.Is(err, ErrLeaseLost) {
				p.logger.Error("jobs: schedule transient retry failed", "job_id", job.ID, "err", err)
			}
			return
		}
		metrics.JobsRetriedTotal.WithLabelValues(job.JobType).Inc()
		errClass := ErrClassTransient
		job.Status = StatusPending
		job.ScheduledAt = retryAt
		job.ErrorClass = &errClass
		job.Error = &errMsg
		publishJobStatus(p.bus, job)
		if delay <= p.cfg.PollInterval {
			time.AfterFunc(delay, p.Notify)
		}
		return
	}

	// Retries exhausted: mark job failed with transient error class.
	errMsg := runErr.Error()
	cascaded, err := p.repo.Fail(cleanupCtx, job.ID, workerID, job.Attempts, ErrClassTransient, errMsg)
	if err != nil {
		if !errors.Is(err, ErrLeaseLost) {
			p.logger.Error("jobs: fail exhausted retries", "job_id", job.ID, "err", err)
		}
		return
	}
	recordFinished("failed")
	errClass := ErrClassTransient
	job.Status = StatusFailed
	job.ErrorClass = &errClass
	job.Error = &errMsg
	publishJobStatus(p.bus, job)
	for _, cj := range cascaded {
		publishJobStatus(p.bus, cj)
	}
	if job.BatchID != nil {
		publishBatchUpdated(p.bus, *job.BatchID, job.ArchiveID, "job_failed")
	}
}

func (p *Pool) invokeSafe(ctx context.Context, handler HandlerFunc, job *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = NewPermanentError(fmt.Errorf("job panic: %v", r))
		}
	}()
	return handler(ctx, job)
}

func (p *Pool) makeHeartbeatFunc(jobCtx context.Context, workerID string, job *Job, onLeaseLost func()) HeartbeatFunc {
	var (
		mu            sync.Mutex
		hasPublished  bool
		lastPublished time.Time
		lastMessage   string
	)
	return func(progress *JobProgress) error {
		hbCtx, cancel := context.WithTimeout(jobCtx, 5*time.Second)
		defer cancel()

		if err := p.repo.Heartbeat(hbCtx, job.ID, workerID, job.Attempts, progress); err != nil {
			if errors.Is(err, ErrLeaseLost) && onLeaseLost != nil {
				onLeaseLost()
			}
			return err
		}

		if p.bus == nil || progress == nil {
			return nil
		}

		now := time.Now()
		mu.Lock()
		shouldPublish := !hasPublished ||
			now.Sub(lastPublished) >= progressPublishInterval ||
			progress.Pct >= 100 ||
			(progress.Message != "" && progress.Message != lastMessage)
		if shouldPublish {
			hasPublished = true
			lastPublished = now
			lastMessage = progress.Message
		}
		mu.Unlock()

		if shouldPublish {
			progCopy := *progress
			data := map[string]any{
				"job_id":   job.ID,
				"job_type": job.JobType,
				"progress": &progCopy,
			}
			if job.BatchID != nil {
				data["batch_id"] = *job.BatchID
			}
			if job.ArchiveID != nil {
				data["archive_id"] = *job.ArchiveID
			}
			p.bus.Publish(events.TopicJobs, events.Event{
				Type:  events.JobProgress,
				Scope: jobScope(job),
				Data:  data,
			})
		}
		return nil
	}
}

// BackoffDelay returns the retry delay for a failed attempt:
// attempt 1 -> 5s, attempt 2 -> 30s, attempt 3 -> 2m30s, attempt 4+ -> 10m (cap).
func BackoffDelay(attempt int) time.Duration {
	switch {
	case attempt <= 1:
		return 5 * time.Second
	case attempt == 2:
		return 30 * time.Second
	case attempt == 3:
		return 2*time.Minute + 30*time.Second
	default:
		return 10 * time.Minute
	}
}
