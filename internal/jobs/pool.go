package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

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
	wakeupChannelName        = "jobs_wakeup"
)

type HandlerFunc func(ctx context.Context, job *Job) error

type HeartbeatFunc func(progress *JobProgress) error

type WakeupListener interface {
	Listen(ctx context.Context, channel string, onNotify func(payload string)) error
}

type heartbeatContextKey struct{}
type attemptInfoContextKey struct{}

func HeartbeatFromContext(ctx context.Context) (HeartbeatFunc, bool) {
	if ctx == nil {
		return nil, false
	}
	fn, ok := ctx.Value(heartbeatContextKey{}).(HeartbeatFunc)
	return fn, ok && fn != nil
}

func AttemptInfoFromContext(ctx context.Context) (AttemptInfo, bool) {
	if ctx == nil {
		return AttemptInfo{}, false
	}
	info, ok := ctx.Value(attemptInfoContextKey{}).(AttemptInfo)
	return info, ok
}

type LaneConfig struct {
	Name     string
	Workers  int
	JobTypes []string
}

type PoolConfig struct {
	PollInterval      time.Duration
	ReapInterval      time.Duration
	HeartbeatInterval time.Duration
	WorkerPrefix      string
	ShutdownTimeout   time.Duration
	WakeupListener    WakeupListener
	BackoffFunc       func(attempt int) time.Duration
}

type lane struct {
	cfg  LaneConfig
	wake chan struct{}
}

type activeJob struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
}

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

func (p *Pool) CancelRunning(jobID uuid.UUID) {
	p.activeMu.Lock()
	entry, ok := p.active[jobID]
	p.activeMu.Unlock()

	if ok {
		entry.cancelled.Store(true)
		entry.cancel()
	}
}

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

	wg.Add(1)
	go func() {
		defer wg.Done()
		p.runReaper(ctx)
	}()

	if p.cfg.WakeupListener != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runNotifyListener(ctx)
		}()
	}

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
		err := p.cfg.WakeupListener.Listen(ctx, wakeupChannelName, p.NotifyJobType)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			p.logger.Warn("jobs: LISTEN disconnected; reconnecting", "channel", wakeupChannelName, "err", err)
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
			res, err := p.repo.ReapStale(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				p.logger.Warn("jobs: reap stale failed", "err", err)
				continue
			}
			reaped := res.TotalReaped()
			if reaped > 0 {
				metrics.JobsReapedStaleTotal.Add(float64(reaped))
				p.logger.Info("jobs: reaped stale running jobs",
					"count", reaped,
					"retried", len(res.Retried),
					"failed", len(res.Failed),
					"cascaded", len(res.Cascaded),
				)
				notifiedBatches := make(map[uuid.UUID]*uuid.UUID)
				seenTypes := make(map[string]struct{})
				for _, rj := range res.Retried {
					metrics.JobsRetriedTotal.WithLabelValues(rj.JobType).Inc()
					publishJobStatus(p.bus, rj)
					if rj.BatchID != nil {
						notifiedBatches[*rj.BatchID] = rj.ArchiveID
					}
					if _, dup := seenTypes[rj.JobType]; !dup {
						seenTypes[rj.JobType] = struct{}{}
						p.NotifyJobType(rj.JobType)
					}
				}
				for _, fj := range res.Failed {
					metrics.JobsCompletedTotal.WithLabelValues(fj.JobType, "failed").Inc()
					publishJobStatus(p.bus, fj)
					if fj.BatchID != nil {
						notifiedBatches[*fj.BatchID] = fj.ArchiveID
					}
				}
				for _, cj := range res.Cascaded {
					metrics.JobsCompletedTotal.WithLabelValues(cj.JobType, "failed").Inc()
					publishJobStatus(p.bus, cj)
					if cj.BatchID != nil {
						notifiedBatches[*cj.BatchID] = cj.ArchiveID
					}
				}
				for batchID, archiveID := range notifiedBatches {
					publishBatchUpdated(p.bus, batchID, archiveID, "stale_reaped")
				}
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
		p.failMissingHandler(workerID, job, recordFinished)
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

	runCtx := jobCtx
	if job.TimeoutSeconds > 0 {
		var runCancel context.CancelFunc
		runCtx, runCancel = context.WithTimeout(jobCtx, time.Duration(job.TimeoutSeconds)*time.Second)
		defer runCancel()
	}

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

	runCtx = context.WithValue(runCtx, heartbeatContextKey{}, p.makeHeartbeatFunc(runCtx, workerID, job, onLeaseLost))
	runCtx = context.WithValue(runCtx, attemptInfoContextKey{}, AttemptInfo{
		Attempt:    job.Attempts,
		MaxRetries: job.MaxRetries,
	})

	stopHeartbeat := p.startAutoHeartbeat(runCtx, workerID, job, onLeaseLost)
	runErr := p.invokeSafe(runCtx, handler, job)
	stopHeartbeat()

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), p.cfg.ShutdownTimeout)
	defer cleanupCancel()

	// Check explicit cancellation first so cancelled jobs are never overwritten.
	if entry.cancelled.Load() {
		recordFinished("cancelled")
		p.logger.Info("jobs: job cancelled during execution", "job_id", job.ID, "worker_id", workerID)
		return
	}
	if leaseLost.Load() {
		if status, err := p.repo.GetJobStatus(cleanupCtx, job.ID); err == nil && status == StatusCancelled {
			recordFinished("cancelled")
		}
		return
	}
	if poolCtx.Err() != nil && runErr != nil {
		p.handleShutdownUnclaim(cleanupCtx, workerID, job, recordFinished)
		return
	}
	if runErr == nil {
		p.handleJobSuccess(cleanupCtx, workerID, job, recordFinished)
		return
	}
	if de, ok := AsDefer(runErr); ok {
		p.handleJobDefer(cleanupCtx, workerID, job, de)
		return
	}
	p.handleJobFailure(cleanupCtx, workerID, job, runErr, recordFinished)
}

func (p *Pool) startAutoHeartbeat(runCtx context.Context, workerID string, job *Job, onLeaseLost func()) func() {
	hbCtx, hbCancel := context.WithCancel(runCtx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(p.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				tickCtx, tickCancel := context.WithTimeout(hbCtx, 5*time.Second)
				err := p.repo.Heartbeat(tickCtx, job.ID, workerID, job.Attempts, nil)
				tickCancel()
				if err != nil {
					if errors.Is(err, ErrLeaseLost) {
						onLeaseLost()
						return
					}
					if hbCtx.Err() == nil {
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
	return func() {
		hbCancel()
		wg.Wait()
	}
}

func (p *Pool) failMissingHandler(workerID string, job *Job, recordFinished func(string)) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), p.cfg.ShutdownTimeout)
	defer cancel()
	errMsg := fmt.Sprintf("no handler registered for job type %q", job.JobType)
	p.failJobAndPublish(cleanupCtx, workerID, job, ErrClassPermanent, errMsg, "fail missing handler", recordFinished)
}

func (p *Pool) handleShutdownUnclaim(ctx context.Context, workerID string, job *Job, recordFinished func(string)) {
	if status, err := p.repo.GetJobStatus(ctx, job.ID); err == nil && status == StatusCancelled {
		recordFinished("cancelled")
		return
	}
	if err := p.repo.Unclaim(ctx, job.ID, workerID, job.Attempts); err != nil {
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
}

func (p *Pool) handleJobSuccess(ctx context.Context, workerID string, job *Job, recordFinished func(string)) {
	completed, promoted, err := p.repo.Complete(ctx, job.ID, workerID, job.Attempts)
	if err != nil {
		if errors.Is(err, ErrLeaseLost) {
			if status, sErr := p.repo.GetJobStatus(ctx, job.ID); sErr == nil && status == StatusCancelled {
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
	seenTypes := make(map[string]struct{}, len(promoted))
	for _, pj := range promoted {
		publishJobStatus(p.bus, pj)
		if _, dup := seenTypes[pj.JobType]; !dup {
			seenTypes[pj.JobType] = struct{}{}
			p.NotifyJobType(pj.JobType)
		}
	}
	if job.BatchID != nil {
		publishBatchUpdated(p.bus, *job.BatchID, job.ArchiveID, "job_completed")
	}
}

func (p *Pool) handleJobDefer(ctx context.Context, workerID string, job *Job, de *DeferError) {
	if status, err := p.repo.GetJobStatus(ctx, job.ID); err == nil && status == StatusCancelled {
		return
	}
	delay := de.Delay
	if delay <= 0 {
		delay = 5 * time.Second
	}
	deferUntil := time.Now().UTC().Add(delay)
	var progress *JobProgress
	if de.Reason != "" {
		progress = &JobProgress{
			Current: 0,
			Total:   100,
			Pct:     0,
			Message: de.Reason,
		}
	}
	if err := p.repo.Defer(ctx, job.ID, workerID, job.Attempts, deferUntil, progress); err != nil {
		if !errors.Is(err, ErrLeaseLost) {
			p.logger.Error("jobs: defer job failed", "job_id", job.ID, "err", err)
		}
		return
	}
	job.Status = StatusPending
	job.ScheduledAt = deferUntil
	job.Error = nil
	job.ErrorClass = nil
	if progress != nil {
		job.Progress = progress
	}
	if job.Attempts > 0 {
		job.Attempts--
	}
	publishJobStatus(p.bus, job)
	// Immediately wake the lane so this worker claims any other claimable job right away.
	p.NotifyJobType(job.JobType)
	if delay <= p.cfg.PollInterval {
		jobType := job.JobType
		time.AfterFunc(delay, func() { p.NotifyJobType(jobType) })
	}
}

func (p *Pool) handleJobFailure(ctx context.Context, workerID string, job *Job, runErr error, recordFinished func(string)) {
	if status, err := p.repo.GetJobStatus(ctx, job.ID); err == nil && status == StatusCancelled {
		recordFinished("cancelled")
		return
	}

	errMsg := runErr.Error()
	if IsPermanent(runErr) {
		p.failJobAndPublish(ctx, workerID, job, ErrClassPermanent, errMsg, "fail permanent error", recordFinished)
		return
	}
	if job.Attempts < job.MaxRetries {
		p.scheduleJobRetry(ctx, workerID, job, errMsg)
		return
	}
	p.failJobAndPublish(ctx, workerID, job, ErrClassTransient, errMsg, "fail exhausted retries", recordFinished)
}

func (p *Pool) failJobAndPublish(ctx context.Context, workerID string, job *Job, errClass, errMsg, logLabel string, recordFinished func(string)) {
	cascaded, err := p.repo.Fail(ctx, job.ID, workerID, job.Attempts, errClass, errMsg)
	if err != nil {
		if !errors.Is(err, ErrLeaseLost) {
			p.logger.Error("jobs: "+logLabel, "job_id", job.ID, "err", err)
		}
		return
	}
	recordFinished("failed")
	p.logger.Error("jobs: job failed",
		"job_id", job.ID,
		"job_type", job.JobType,
		"label", job.Label,
		"error_class", errClass,
		"attempts", job.Attempts,
		"max_retries", job.MaxRetries,
		"err", errMsg,
	)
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

func (p *Pool) scheduleJobRetry(ctx context.Context, workerID string, job *Job, errMsg string) {
	delay := p.cfg.BackoffFunc(job.Attempts)
	retryAt := time.Now().UTC().Add(delay)
	if err := p.repo.RetryScheduled(ctx, job.ID, workerID, job.Attempts, errMsg, retryAt); err != nil {
		if !errors.Is(err, ErrLeaseLost) {
			p.logger.Error("jobs: schedule transient retry failed", "job_id", job.ID, "err", err)
		}
		return
	}
	metrics.JobsRetriedTotal.WithLabelValues(job.JobType).Inc()
	p.logger.Warn("jobs: scheduling transient retry",
		"job_id", job.ID,
		"job_type", job.JobType,
		"label", job.Label,
		"attempt", job.Attempts,
		"max_retries", job.MaxRetries,
		"retry_in", delay,
		"err", errMsg,
	)
	errClass := ErrClassTransient
	job.Status = StatusPending
	job.ScheduledAt = retryAt
	job.ErrorClass = &errClass
	job.Error = &errMsg
	publishJobStatus(p.bus, job)
	if delay <= p.cfg.PollInterval {
		jobType := job.JobType
		time.AfterFunc(delay, func() { p.NotifyJobType(jobType) })
	}
}

func (p *Pool) invokeSafe(ctx context.Context, handler HandlerFunc, job *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error("jobs: handler panicked",
				"job_id", job.ID,
				"job_type", job.JobType,
				"panic", r,
				"stack", string(debug.Stack()),
			)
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

// BackoffDelay returns the retry delay: 1->5s, 2->30s, 3->2m30s, 4+->10m cap.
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
