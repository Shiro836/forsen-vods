package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Job lifecycle statuses.
const (
	StatusPending   = "pending"
	StatusBlocked   = "blocked"
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

// Job error classifications.
const (
	ErrClassTransient = "transient"
	ErrClassPermanent = "permanent"
	ErrClassCascaded  = "cascaded"
)

// Canonical job types for forsen-vods pipelines.
const (
	TypeReconcileVOD       = "reconcile_vod"
	TypeStitchGaps         = "stitch_gaps"
	TypeDownloadVOD        = "download_vod"
	TypeSyncVODCatalog     = "sync_vod_catalog"
	TypeImportChat         = "import_chat"
	TypeGenerateSprites    = "generate_sprites"
	TypeTranscodeAV1       = "transcode_av1"
	TypeUnmuteAudio        = "unmute_audio"
	TypeExtractLinks       = "extract_links"
	TypeComputeLinkSignals = "compute_link_signals"
	TypeCutClipCopy        = "cut_clip_copy"
	TypeCutClipH264        = "cut_clip_h264"
)

// Default retry and timeout settings applied when callers omit them.
const (
	DefaultMaxRetries     = 3
	DefaultTimeoutSeconds = 600
	DefaultLeaseDuration  = 120 * time.Second
)

// Sentinel errors returned by the jobs package.
var (
	ErrNotFound           = errors.New("jobs: not found")
	ErrCycleDetected      = errors.New("jobs: dependency cycle detected")
	ErrLeaseLost          = errors.New("jobs: lease lost")
	ErrBatchAlreadyActive = errors.New("jobs: active batch already exists for archive")
)

// AttemptInfo exposes the current execution attempt and retry budget to job handlers.
type AttemptInfo struct {
	Attempt    int
	MaxRetries int
}

// WillRetry reports whether a transient error on this attempt will be automatically retried.
func (a AttemptInfo) WillRetry() bool {
	return a.Attempt < a.MaxRetries
}

// TransientError wraps a retryable error (e.g. network blip, rate limit, temporary IO failure).
type TransientError struct {
	Err error
}

func (e *TransientError) Error() string {
	if e == nil || e.Err == nil {
		return "transient error"
	}
	return e.Err.Error()
}

func (e *TransientError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// PermanentError wraps a non-retryable error (e.g. invalid payload, missing archive, corrupted input).
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string {
	if e == nil || e.Err == nil {
		return "permanent error"
	}
	return e.Err.Error()
}

func (e *PermanentError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// DeferError parks a running job back to pending without burning a retry attempt or
// recording an error, rescheduling it after Delay so the worker immediately frees up
// to claim other eligible jobs (e.g. when a scratch or H.264 slot is occupied).
type DeferError struct {
	Delay  time.Duration
	Reason string
}

func (e *DeferError) Error() string {
	if e == nil || e.Reason == "" {
		return "deferred"
	}
	return e.Reason
}

// NewDeferError constructs a DeferError that parks the job for delay with an optional progress reason.
func NewDeferError(delay time.Duration, reason string) error {
	if delay <= 0 {
		delay = 5 * time.Second
	}
	return &DeferError{Delay: delay, Reason: reason}
}

// AsDefer extracts a *DeferError from err if present.
func AsDefer(err error) (*DeferError, bool) {
	var de *DeferError
	if errors.As(err, &de) && de != nil {
		return de, true
	}
	return nil, false
}

// NewTransientError marks err as retryable. Returns nil when err is nil.
func NewTransientError(err error) error {
	if err == nil {
		return nil
	}
	return &TransientError{Err: err}
}

// NewPermanentError marks err as non-retryable. Returns nil when err is nil.
func NewPermanentError(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

// IsTransient reports whether err or any error in its chain is a *TransientError.
func IsTransient(err error) bool {
	var te *TransientError
	return errors.As(err, &te)
}

// IsPermanent reports whether err or any error in its chain is a *PermanentError.
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}

// JobProgress tracks incremental handler progress persisted in jobs.progress JSONB.
type JobProgress struct {
	Current int    `json:"current"`
	Total   int    `json:"total"`
	Pct     int    `json:"pct"`
	Message string `json:"message,omitempty"`
}

// Job represents a single row in the jobs table plus optional DAG dependency IDs.
type Job struct {
	ID             uuid.UUID       `json:"id"`
	BatchID        *uuid.UUID      `json:"batch_id,omitempty"`
	ArchiveID      *uuid.UUID      `json:"archive_id,omitempty"`
	JobType        string          `json:"job_type"`
	Label          string          `json:"label"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	ErrorClass     *string         `json:"error_class,omitempty"`
	Priority       int             `json:"priority"`
	Progress       *JobProgress    `json:"progress,omitempty"`
	WorkerID       *string         `json:"worker_id,omitempty"`
	Attempts       int             `json:"attempts"`
	MaxRetries     int             `json:"max_retries"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	ScheduledAt    time.Time       `json:"scheduled_at"`
	ClaimedAt      *time.Time      `json:"claimed_at,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
	Error          *string         `json:"error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	DependsOn      []uuid.UUID     `json:"depends_on,omitempty"`
}

// ProgressPct returns a clamped 0..100 completion percentage for the job.
func (j *Job) ProgressPct() int {
	if j == nil {
		return 0
	}
	if j.Status == StatusCompleted {
		return 100
	}
	if j.Progress == nil {
		return 0
	}
	pct := j.Progress.Pct
	if pct <= 0 && j.Progress.Total > 0 {
		pct = (j.Progress.Current * 100) / j.Progress.Total
	}
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// IsTerminal reports whether the job has reached a terminal state.
func (j *Job) IsTerminal() bool {
	if j == nil {
		return false
	}
	switch j.Status {
	case StatusCompleted, StatusFailed, StatusCancelled:
		return true
	default:
		return false
	}
}

// DecodePayload unmarshals the job's JSON payload into dst.
func (j *Job) DecodePayload(dst any) error {
	if j == nil {
		return fmt.Errorf("jobs: decode payload: nil job")
	}
	if len(j.Payload) == 0 {
		return nil
	}
	if err := json.Unmarshal(j.Payload, dst); err != nil {
		return fmt.Errorf("jobs: decode payload for job %s: %w", j.ID, err)
	}
	return nil
}

// JobBatch represents a logical group of DAG-linked jobs.
type JobBatch struct {
	ID        uuid.UUID  `json:"id"`
	Name      string     `json:"name"`
	ArchiveID *uuid.UUID `json:"archive_id,omitempty"`
	CreatedBy string     `json:"created_by"`
	CreatedAt time.Time  `json:"created_at"`
}

// BatchSummary aggregates status counts for a JobBatch.
type BatchSummary struct {
	ID        uuid.UUID  `json:"id"`
	Name      string     `json:"name"`
	ArchiveID *uuid.UUID `json:"archive_id,omitempty"`
	CreatedBy string     `json:"created_by"`
	CreatedAt time.Time  `json:"created_at"`
	Total     int        `json:"total"`
	Pending   int        `json:"pending"`
	Blocked   int        `json:"blocked"`
	Running   int        `json:"running"`
	Completed int        `json:"completed"`
	Failed    int        `json:"failed"`
	Cancelled int        `json:"cancelled"`
}

// IsActive reports whether the batch still has queued, blocked, or running jobs.
func (b BatchSummary) IsActive() bool {
	return b.Pending > 0 || b.Blocked > 0 || b.Running > 0
}

// HasFailed reports whether any job in the batch has failed.
func (b BatchSummary) HasFailed() bool {
	return b.Failed > 0
}

// OverallPct returns the integer percentage (0..100) of completed jobs in the batch.
func (b BatchSummary) OverallPct() int {
	if b.Total <= 0 {
		return 0
	}
	pct := (b.Completed * 100) / b.Total
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// CreateJobParams holds inputs for creating a standalone job.
type CreateJobParams struct {
	ArchiveID      *uuid.UUID
	JobType        string
	Label          string
	Payload        any
	Priority       int
	MaxRetries     int
	TimeoutSeconds int
	ScheduledAt    *time.Time
}

// BatchJobParams describes a single job inside a CreateBatchParams DAG.
type BatchJobParams struct {
	CreateJobParams
	// DependsOn holds 0-based indices into CreateBatchParams.Jobs.
	DependsOn []int
}

// CreateBatchParams holds inputs for enqueueing a DAG batch atomically.
type CreateBatchParams struct {
	Name      string
	ArchiveID *uuid.UUID
	CreatedBy string
	Jobs      []BatchJobParams
}

func marshalPayload(payload any) ([]byte, error) {
	if payload == nil {
		return []byte("{}"), nil
	}
	switch v := payload.(type) {
	case json.RawMessage:
		if len(v) == 0 {
			return []byte("{}"), nil
		}
		return v, nil
	case []byte:
		if len(v) == 0 {
			return []byte("{}"), nil
		}
		return v, nil
	default:
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("jobs: marshal payload: %w", err)
		}
		return b, nil
	}
}
