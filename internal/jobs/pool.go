package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultPollInterval     = 2 * time.Second
	defaultReapInterval     = 30 * time.Second
	defaultShutdownTimeout  = 15 * time.Second
	progressPublishInterval = 400 * time.Millisecond
)

// HandlerFunc executes a claimed job. Return nil on success, NewTransientError
// for retryable failures, or NewPermanentError for terminal failures.
type HandlerFunc func(ctx context.Context, job *Job) error

// HeartbeatFunc persists a liveness heartbeat (and optional progress payload)
// for the currently running job and publishes throttled SSE progress events.
type HeartbeatFunc func(progress *JobProgress) error

type heartbeatContextKey struct{}

// HeartbeatFromContext retrieves the job's HeartbeatFunc injected by Pool.
func HeartbeatFromContext(ctx context.Context) (HeartbeatFunc, bool) {
	if ctx == nil {
		return nil, false
	}
	fn, ok := ctx.Value(heartbeatContextKey{}).(HeartbeatFunc)
	return fn, ok && fn != nil
}

// LaneConfig configures an isolated resource lane inside a Pool.
type LaneConfig struct {
	Name     string
	Workers  int
	JobTypes []string
}

// PoolConfig configures worker polling, stale reaping, and shutdown behavior.
type PoolConfig struct {
	PollInterval    time.Duration
	ReapInterval    time.Duration
	WorkerPrefix    string
	ShutdownTimeout time.Duration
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

// Run starts all configured lane workers and the stale-job reaper, blocking
// until ctx is cancelled and all active workers have finished or gracefully
// unclaimed their in-flight jobs.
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

		if err := p.repo.Fail(cleanupCtx, job.ID, ErrClassPermanent, errMsg); err != nil {
			p.logger.Error("jobs: fail missing handler", "job_id", job.ID, "err", err)
		} else {
			recordFinished("failed")
			errClass := ErrClassPermanent
			job.Status = StatusFailed
			job.ErrorClass = &errClass
			job.Error = &errMsg
			publishJobStatus(p.bus, job)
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

	hbFn := p.makeHeartbeatFunc(jobCtx, job)
	jobCtx = context.WithValue(jobCtx, heartbeatContextKey{}, hbFn)

	runErr := p.invokeSafe(jobCtx, handler, job)

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), p.cfg.ShutdownTimeout)
	defer cleanupCancel()

	// Check explicit cancellation first so cancelled jobs are never overwritten.
	if entry.cancelled.Load() {
		recordFinished("cancelled")
		p.logger.Info("jobs: job cancelled during execution", "job_id", job.ID, "worker_id", workerID)
		return
	}

	// Graceful pool shutdown: return unfinished job to pending without burning a retry.
	if poolCtx.Err() != nil && runErr != nil {
		if status, err := p.repo.GetJobStatus(cleanupCtx, job.ID); err == nil && status == StatusCancelled {
			recordFinished("cancelled")
			return
		}
		if err := p.repo.Unclaim(cleanupCtx, job.ID); err != nil {
			p.logger.Error("jobs: unclaim on shutdown failed", "job_id", job.ID, "err", err)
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
		completed, promoted, err := p.repo.Complete(cleanupCtx, job.ID)
		if err != nil {
			p.logger.Error("jobs: complete failed", "job_id", job.ID, "err", err)
			return
		}
		if !completed {
			// Job was likely cancelled concurrently in DB before completion.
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
		if err := p.repo.Fail(cleanupCtx, job.ID, ErrClassPermanent, errMsg); err != nil {
			p.logger.Error("jobs: fail permanent error", "job_id", job.ID, "err", err)
			return
		}
		recordFinished("failed")
		errClass := ErrClassPermanent
		job.Status = StatusFailed
		job.ErrorClass = &errClass
		job.Error = &errMsg
		publishJobStatus(p.bus, job)
		if job.BatchID != nil {
			publishBatchUpdated(p.bus, *job.BatchID, job.ArchiveID, "job_failed")
		}
		return
	}

	// Transient (or unclassified) error: retry with backoff while attempts < max_retries.
	if job.Attempts < job.MaxRetries {
		delay := p.cfg.BackoffFunc(job.Attempts)
		retryAt := time.Now().UTC().Add(delay)
		if err := p.repo.RetryScheduled(cleanupCtx, job.ID, retryAt); err != nil {
			p.logger.Error("jobs: schedule transient retry failed", "job_id", job.ID, "err", err)
			return
		}
		job.Status = StatusPending
		job.ScheduledAt = retryAt
		publishJobStatus(p.bus, job)
		if delay <= p.cfg.PollInterval {
			time.AfterFunc(delay, p.Notify)
		}
		return
	}

	// Retries exhausted: mark job failed with transient error class.
	errMsg := runErr.Error()
	if err := p.repo.Fail(cleanupCtx, job.ID, ErrClassTransient, errMsg); err != nil {
		p.logger.Error("jobs: fail exhausted retries", "job_id", job.ID, "err", err)
		return
	}
	recordFinished("failed")
	errClass := ErrClassTransient
	job.Status = StatusFailed
	job.ErrorClass = &errClass
	job.Error = &errMsg
	publishJobStatus(p.bus, job)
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

func (p *Pool) makeHeartbeatFunc(jobCtx context.Context, job *Job) HeartbeatFunc {
	var (
		mu            sync.Mutex
		hasPublished  bool
		lastPublished time.Time
		lastMessage   string
	)
	return func(progress *JobProgress) error {
		hbCtx, cancel := context.WithTimeout(jobCtx, 5*time.Second)
		defer cancel()

		if err := p.repo.Heartbeat(hbCtx, job.ID, progress); err != nil {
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
