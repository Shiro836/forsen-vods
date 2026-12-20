package cutter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	containerFMP4   = "fmp4"
	containerMPEGTS = "mpegts"

	endClampToleranceMS  = 5000
	minOutputHeight      = 1080
	maxErrorMessageLen   = 1024
	clipJobPriority      = 10
	maxCutTimeoutSeconds = 24 * 3600
)

// CutterDB is the narrow database contract required by Service.
type CutterDB interface {
	dbtx.Transact
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	FindReusableClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format string) (*db.Clip, error)
	CreateClip(ctx context.Context, p db.CreateClipParams) (*db.Clip, error)
	GetClip(ctx context.Context, id uuid.UUID) (*db.Clip, error)
	MarkClipRunning(ctx context.Context, id uuid.UUID) error
	CompleteClip(ctx context.Context, id uuid.UUID, snappedStartMS, snappedEndMS *int64, filePath string, fileSizeBytes int64) error
	FailClip(ctx context.Context, id uuid.UUID, errMsg string) error
}

type clipJobEnqueuer interface {
	CreateJobTx(ctx context.Context, p *jobs.CreateJobParams) (*jobs.Job, error)
	NotifyEnqueued(job *jobs.Job)
}

// ClipObjectStore is the narrow object storage contract required by Service.
type ClipObjectStore interface {
	streamStore
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
	PutFile(ctx context.Context, key, filePath, contentType string) (int64, error)
	PutStreamWithSize(ctx context.Context, key string, r io.Reader, size int64, contentType, contentEncoding string) (int64, error)
	DeleteObject(ctx context.Context, key string) error
}

var (
	_ CutterDB        = (*db.Store)(nil)
	_ clipJobEnqueuer = (*jobs.Service)(nil)
	_ ClipObjectStore = (*storage.Client)(nil)
)

// ErrInvalidCutRequest is returned when a clip submission fails input validation.
var ErrInvalidCutRequest = errors.New("cutter: invalid cut request")

// ClipJobPayload is the JSON payload stored on cut_clip_copy / cut_clip_h264 DAG jobs.
type ClipJobPayload struct {
	ClipID    uuid.UUID `json:"clip_id"`
	ArchiveID uuid.UUID `json:"archive_id"`
}

// Service manages user-requested VOD clip exports in Mode A (keyframe-snapped
// stream copy) and Mode B (frame-accurate full-1080p Ada h264_nvenc export),
// executing strictly through the unified PostgreSQL DAG job pool.
type Service struct {
	cfg    config.Config
	db     CutterDB
	store  ClipObjectStore
	quota  *storage.QuotaGuard
	logger *slog.Logger

	nvencGPUs  []int
	nvencSlots []int
	gpuRR      atomic.Uint64
	running    atomic.Int32
	eventBus   atomic.Pointer[events.Bus]

	jobsMu sync.RWMutex
	jobs   clipJobEnqueuer
}

// NewService constructs a configured VOD cutter Service.
func NewService(
	cfg config.Config,
	database CutterDB,
	store ClipObjectStore,
	quota *storage.QuotaGuard,
	logger *slog.Logger,
) *Service {
	if logger == nil {
		logger = slog.Default()
	}

	gpus := make([]int, len(cfg.CutNVENCGPUs))
	copy(gpus, cfg.CutNVENCGPUs)
	if len(gpus) == 0 {
		gpus = []int{0}
	}

	slots := make([]int, len(cfg.NVENCSlots))
	copy(slots, cfg.NVENCSlots)
	if len(slots) == 0 {
		slots = append([]int(nil), gpus...)
	}

	return &Service{
		cfg:        cfg,
		db:         database,
		store:      store,
		quota:      quota,
		logger:     logger,
		nvencGPUs:  gpus,
		nvencSlots: slots,
	}
}

// SetEventBus configures the optional in-process event bus for clip status notifications.
func (s *Service) SetEventBus(bus *events.Bus) {
	s.eventBus.Store(bus)
}

// SetJobService wires the unified DAG job service used by SubmitClip to enqueue
// clip jobs atomically alongside clip rows.
func (s *Service) SetJobService(jobSvc clipJobEnqueuer) {
	s.jobsMu.Lock()
	s.jobs = jobSvc
	s.jobsMu.Unlock()
}

// RegisterJobHandlers registers cut_clip_copy and cut_clip_h264 handlers on pool.
func (s *Service) RegisterJobHandlers(pool *jobs.Pool) {
	if pool == nil {
		return
	}
	pool.Handle(jobs.TypeCutClipCopy, s.processClipJob)
	pool.Handle(jobs.TypeCutClipH264, s.processClipJob)
}

func (s *Service) jobEnqueuer() clipJobEnqueuer {
	s.jobsMu.RLock()
	j := s.jobs
	s.jobsMu.RUnlock()
	return j
}

func (s *Service) publishClipStatus(clip *db.Clip, status, errMsg string) {
	bus := s.eventBus.Load()
	if bus == nil || clip == nil {
		return
	}
	bus.Publish(events.TopicClips, events.Event{
		Type: events.ClipStatusChanged,
		Scope: map[string]string{
			"clip_id":    clip.ID.String(),
			"archive_id": clip.ArchiveID.String(),
		},
		Data: map[string]any{
			"clip_id":    clip.ID,
			"archive_id": clip.ArchiveID,
			"status":     status,
			"error":      errMsg,
		},
	})
}

// RunningCount returns the number of clip export jobs currently executing.
func (s *Service) RunningCount() int {
	return int(s.running.Load())
}

// SubmitClip validates a clip cut request, atomically persists both the clips row
// and its backing DAG job in PostgreSQL, publishes an SSE clip event, and wakes
// the DAG worker pool.
func (s *Service) SubmitClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format, createdBy string) (*db.Clip, error) {
	if format != db.ClipModeCopy && format != db.ClipModeH264 {
		return nil, fmt.Errorf("%w: unsupported format %q (must be %q or %q)",
			ErrInvalidCutRequest, format, db.ClipModeCopy, db.ClipModeH264)
	}
	if startMS < 0 {
		return nil, fmt.Errorf("%w: start_ms (%d) must be >= 0", ErrInvalidCutRequest, startMS)
	}
	if endMS <= startMS {
		return nil, fmt.Errorf("%w: end_ms (%d) must be greater than start_ms (%d)", ErrInvalidCutRequest, endMS, startMS)
	}

	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return nil, err
	}

	clampedEndMS, err := validateAndClampCutRequest(
		archive,
		startMS,
		endMS,
		format,
		s.cfg.CutMaxDurationCopySec,
		s.cfg.CutMaxDurationH264Sec,
	)
	if err != nil {
		return nil, err
	}

	existing, err := s.db.FindReusableClip(ctx, archiveID, startMS, clampedEndMS, format)
	if err == nil && existing != nil {
		s.logger.Info("reusing existing clip",
			"clip_id", existing.ID,
			"archive_id", archiveID,
			"format", format,
			"status", existing.Status,
			"start_ms", startMS,
			"end_ms", clampedEndMS,
		)
		return existing, nil
	}
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		return nil, fmt.Errorf("cutter: check reusable clip: %w", err)
	}

	jobType := jobs.TypeCutClipCopy
	label := fmt.Sprintf("Cut clip (copy) %s-%s", formatTimestampHMS(startMS), formatTimestampHMS(clampedEndMS))
	if format == db.ClipModeH264 {
		jobType = jobs.TypeCutClipH264
		label = fmt.Sprintf("Cut clip (h264) %s-%s", formatTimestampHMS(startMS), formatTimestampHMS(clampedEndMS))
	}

	timeoutSec := computeCutTimeoutSeconds(s.cutTimeout(), clampedEndMS-startMS, format)
	jobSvc := s.jobEnqueuer()
	if jobSvc == nil {
		return nil, errors.New("cutter: job service is not configured")
	}

	clipID := uuid.New()
	payloadBytes, err := json.Marshal(ClipJobPayload{
		ClipID:    clipID,
		ArchiveID: archiveID,
	})
	if err != nil {
		return nil, fmt.Errorf("cutter: marshal clip job payload: %w", err)
	}

	var createdJob *jobs.Job
	clip, err := dbtx.Do(ctx, s.db, dbtx.ReadCommitted, func(txCtx context.Context) (*db.Clip, error) {
		j, err := jobSvc.CreateJobTx(txCtx, &jobs.CreateJobParams{
			ArchiveID:      &archiveID,
			JobType:        jobType,
			Label:          label,
			Payload:        payloadBytes,
			Priority:       clipJobPriority,
			MaxRetries:     2,
			TimeoutSeconds: timeoutSec,
		})
		if err != nil {
			return nil, fmt.Errorf("cutter: enqueue clip job: %w", err)
		}
		createdJob = j
		return s.db.CreateClip(txCtx, db.CreateClipParams{
			ID:        clipID,
			ArchiveID: archiveID,
			JobID:     j.ID,
			CreatedBy: strings.TrimSpace(createdBy),
			StartMS:   startMS,
			EndMS:     clampedEndMS,
			Format:    format,
			ExpiresAt: time.Now().UTC().Add(s.clipRetention()),
		})
	})
	if err != nil {
		return nil, fmt.Errorf("cutter: create clip: %w", err)
	}

	jobSvc.NotifyEnqueued(createdJob)
	s.publishClipStatus(clip, db.ClipQueued, "")
	return clip, nil
}

func validateAndClampCutRequest(
	archive *db.Archive,
	startMS, endMS int64,
	format string,
	maxCopySec, maxH264Sec int,
) (int64, error) {
	if format != db.ClipModeCopy && format != db.ClipModeH264 {
		return 0, fmt.Errorf("%w: unsupported format %q (must be %q or %q)",
			ErrInvalidCutRequest, format, db.ClipModeCopy, db.ClipModeH264)
	}
	if startMS < 0 {
		return 0, fmt.Errorf("%w: start_ms (%d) must be >= 0", ErrInvalidCutRequest, startMS)
	}
	if endMS <= startMS {
		return 0, fmt.Errorf("%w: end_ms (%d) must be greater than start_ms (%d)", ErrInvalidCutRequest, endMS, startMS)
	}
	if archive == nil {
		return 0, fmt.Errorf("%w: archive is required", ErrInvalidCutRequest)
	}
	if archive.SegmentIndexKey == "" || archive.DurationMS <= 0 {
		return 0, fmt.Errorf("%w: archive %s has no indexed media segments yet", ErrInvalidCutRequest, archive.ID)
	}
	if startMS >= archive.DurationMS {
		return 0, fmt.Errorf("%w: start_ms (%d) is beyond archive duration (%d ms)",
			ErrInvalidCutRequest, startMS, archive.DurationMS)
	}
	if endMS > archive.DurationMS+endClampToleranceMS {
		return 0, fmt.Errorf("%w: end_ms (%d) exceeds archive duration (%d ms)",
			ErrInvalidCutRequest, endMS, archive.DurationMS)
	}

	clampedEnd := endMS
	if clampedEnd > archive.DurationMS {
		clampedEnd = archive.DurationMS
	}
	if clampedEnd <= startMS {
		return 0, fmt.Errorf("%w: clamped end_ms (%d) must be greater than start_ms (%d)",
			ErrInvalidCutRequest, clampedEnd, startMS)
	}

	durMS := clampedEnd - startMS
	switch format {
	case db.ClipModeCopy:
		if maxCopySec > 0 && durMS > int64(maxCopySec)*1000 {
			return 0, fmt.Errorf("%w: clip duration (%.1fs) exceeds max for copy mode (%ds)",
				ErrInvalidCutRequest, float64(durMS)/1000.0, maxCopySec)
		}
	case db.ClipModeH264:
		if maxH264Sec > 0 && durMS > int64(maxH264Sec)*1000 {
			return 0, fmt.Errorf("%w: clip duration (%.1fs) exceeds max for h264 mode (%ds)",
				ErrInvalidCutRequest, float64(durMS)/1000.0, maxH264Sec)
		}
	}

	return clampedEnd, nil
}

func computeCutTimeoutSeconds(baseTimeout time.Duration, durMS int64, format string) int {
	base := max(300, int(baseTimeout.Seconds()))
	if durMS < 0 {
		durMS = 0
	}
	durSec := int(durMS / 1000)
	var needed int
	switch format {
	case db.ClipModeH264:
		needed = durSec/2 + 600
	default:
		needed = durSec/4 + 300
	}
	return min(max(base, needed), maxCutTimeoutSeconds)
}

func (s *Service) cutTimeout() time.Duration {
	if d := s.cfg.CutTimeout(); d > 0 {
		return d
	}
	return 300 * time.Second
}

func (s *Service) clipRetention() time.Duration {
	if d := s.cfg.ClipRetention(); d > 0 {
		return d
	}
	return 24 * time.Hour
}

func (s *Service) minFreeGiB() int {
	if s.cfg.TmpMinFreeGiB > 0 {
		return s.cfg.TmpMinFreeGiB
	}
	return 15
}

func (s *Service) ffmpegBin() string {
	if strings.TrimSpace(s.cfg.FFmpegBin) != "" {
		return s.cfg.FFmpegBin
	}
	return "ffmpeg"
}

func (s *Service) ffprobeBin() string {
	if strings.TrimSpace(s.cfg.FFprobeBin) != "" {
		return s.cfg.FFprobeBin
	}
	return "ffprobe"
}
