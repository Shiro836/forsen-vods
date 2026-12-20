package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
)

// ExtractLinksPayload is the JSON payload for extract_links jobs.
type ExtractLinksPayload struct {
	ArchiveID uuid.UUID `json:"archive_id"`
	FullVOD   bool      `json:"full_vod,omitempty"`
}

// LinkExtractor extracts reacted YouTube links from an archived VOD.
// Satisfied by *links.Extractor.
type LinkExtractor interface {
	ExtractArchiveLinks(ctx context.Context, archiveID uuid.UUID, fullVOD bool, progressFn func(current, total int, msg string)) (*links.ExtractResult, error)
}

var _ LinkExtractor = (*links.Extractor)(nil)

// ArchiveJobPayload is the JSON payload for archive-scoped DAG jobs
// (generate_sprites, transcode_av1, import_chat).
type ArchiveJobPayload struct {
	ArchiveID uuid.UUID `json:"archive_id"`
}

// ReconcileVODPayload is the JSON payload for reconcile_vod jobs.
type ReconcileVODPayload struct {
	ArchiveID uuid.UUID `json:"archive_id"`
	StreamID  string    `json:"stream_id"`
}

// StitchGapsPayload is the JSON payload for stitch_gaps jobs.
type StitchGapsPayload struct {
	ArchiveID uuid.UUID `json:"archive_id"`
	Force     bool      `json:"force,omitempty"`
}

// BackfillVODPayload is the JSON payload for backfill_vod jobs.
type BackfillVODPayload struct {
	Source         string     `json:"source,omitempty"`
	VODID          string     `json:"vod_id,omitempty"`
	From           *time.Time `json:"from,omitempty"`
	To             *time.Time `json:"to,omitempty"`
	Limit          int        `json:"limit,omitempty"`
	SortAsc        bool       `json:"sort_asc,omitempty"`
	MaxPendingH264 int        `json:"max_pending_h264,omitempty"`
	CreatedBy      string     `json:"created_by,omitempty"`
}

// SyncVODCatalogPayload is the JSON payload for sync_vod_catalog jobs.
type SyncVODCatalogPayload struct {
	Source    string     `json:"source,omitempty"`
	From      *time.Time `json:"from,omitempty"`
	To        *time.Time `json:"to,omitempty"`
	CreatedBy string     `json:"created_by,omitempty"`
}

// EnqueuePostStreamBatch enqueues the post-stream DAG pipeline for a finalized live recording:
//
//	reconcile_vod -> stitch_gaps [-> generate_sprites -> transcode_av1]
//	                             [-> extract_links]
func (m *Manager) EnqueuePostStreamBatch(ctx context.Context, archiveID uuid.UUID, streamID, title string) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for post-stream batch")
	}

	batchName := strings.TrimSpace(title)
	if batchName == "" {
		batchName = fmt.Sprintf("Post-stream %s", archiveID.String()[:8])
	} else {
		batchName = fmt.Sprintf("Post-stream: %s", batchName)
	}

	b := jobs.NewBatch(batchName).
		WithArchiveID(archiveID).
		WithCreatedBy("system")

	jReconcile := b.Add(
		jobs.TypeReconcileVOD,
		"Wait for Twitch VOD publication",
		ReconcileVODPayload{ArchiveID: archiveID, StreamID: strings.TrimSpace(streamID)},
	).WithRetries(20).WithTimeout(120)

	jStitch := b.Add(
		jobs.TypeStitchGaps,
		"Detect & stitch missing VOD gaps",
		StitchGapsPayload{ArchiveID: archiveID},
	).After(jReconcile).WithRetries(3).WithTimeout(1800)

	if m.cfg.TranscodeEnabled {
		jSprites := b.Add(
			jobs.TypeGenerateSprites,
			"Generate hover preview sprites",
			ArchiveJobPayload{ArchiveID: archiveID},
		).After(jStitch).WithRetries(2).WithTimeout(1800)

		b.Add(
			jobs.TypeTranscodeAV1,
			"Encode 1080p60 AV1 CMAF",
			ArchiveJobPayload{ArchiveID: archiveID},
		).After(jSprites).WithRetries(2).WithTimeout(14400)
	}

	if m.cfg.LinksExtractEnabled {
		b.Add(
			jobs.TypeExtractLinks,
			"Extract reacted YouTube links",
			ExtractLinksPayload{ArchiveID: archiveID},
		).After(jStitch).WithRetries(2).WithTimeout(1800)
	}

	batch, _, err := m.jobSvc.EnqueueBatchDedup(
		ctx,
		b.Params(),
		jobs.TypeReconcileVOD,
		jobs.TypeStitchGaps,
		jobs.TypeGenerateSprites,
		jobs.TypeTranscodeAV1,
		jobs.TypeExtractLinks,
	)
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue post-stream batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueBackfillBatch enqueues a tracked native Twitch backfill_vod job in a named DAG batch.
func (m *Manager) EnqueueBackfillBatch(ctx context.Context, vodID string, limit int, createdBy string) (*jobs.JobBatch, error) {
	return m.EnqueueBackfillSourceBatch(ctx, BackfillVODPayload{
		Source:    TwitchSourceName,
		VODID:     vodID,
		Limit:     limit,
		CreatedBy: createdBy,
	})
}

// EnqueueBackfillSourceBatch enqueues a tracked backfill_vod job for any registered VODSource.
// Each imported archive automatically enqueues its own sprites -> AV1 / extract_links follow-up batch.
func (m *Manager) EnqueueBackfillSourceBatch(ctx context.Context, payload BackfillVODPayload) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}

	payload.Source = strings.ToLower(strings.TrimSpace(payload.Source))
	if payload.Source == "" {
		payload.Source = TwitchSourceName
	}
	if payload.Source != TwitchSourceName && m.sources != nil {
		if _, ok := m.sources.Get(payload.Source); !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownSource, payload.Source)
		}
	}
	payload.VODID = strings.TrimSpace(payload.VODID)
	payload.CreatedBy = strings.TrimSpace(payload.CreatedBy)
	if payload.CreatedBy == "" {
		payload.CreatedBy = "system"
	}

	srcLabel := payload.Source
	switch payload.Source {
	case TwitchSourceName:
		srcLabel = "Twitch"
	case ArchiveOrgCompositeSourceName:
		srcLabel = "Archive.org"
	case ArchiveOrgHLSSourceName:
		srcLabel = "Archive.org HLS"
	case ArchiveOrgTSSourceName:
		srcLabel = "Archive.org TS"
	}

	batchName := fmt.Sprintf("Backfill %s VODs", srcLabel)
	jobLabel := fmt.Sprintf("Download & import %s VODs", srcLabel)
	if payload.VODID != "" {
		if payload.Source == TwitchSourceName {
			batchName = fmt.Sprintf("Backfill Twitch VOD %s", payload.VODID)
			jobLabel = fmt.Sprintf("Download & import Twitch VOD %s", payload.VODID)
		} else {
			batchName = fmt.Sprintf("Backfill %s %s", srcLabel, payload.VODID)
			jobLabel = fmt.Sprintf("Download & import %s (%s)", payload.VODID, srcLabel)
		}
	} else if payload.Limit > 0 {
		if payload.Source == TwitchSourceName {
			batchName = fmt.Sprintf("Backfill Twitch VODs (limit %d)", payload.Limit)
			jobLabel = fmt.Sprintf("Download & import up to %d Twitch VODs", payload.Limit)
		} else {
			batchName = fmt.Sprintf("Backfill %d %s VOD(s)", payload.Limit, srcLabel)
			jobLabel = fmt.Sprintf("Download & import up to %d %s VOD(s)", payload.Limit, srcLabel)
		}
	}

	timeoutSec := 7200
	if payload.Source != TwitchSourceName {
		// External Archive.org multi-VOD batches take ~25m per VOD; scale timeout generously.
		n := max(payload.Limit, 1)
		if payload.VODID != "" {
			n = 1
		}
		timeoutSec = min(max(n*3600, 7200), 43200)
	}

	b := jobs.NewBatch(batchName).WithCreatedBy(payload.CreatedBy)
	b.Add(
		jobs.TypeBackfillVOD,
		jobLabel,
		payload,
	).WithRetries(2).WithTimeout(timeoutSec)

	batch, _, err := m.jobSvc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue backfill batch: %w", err)
	}
	return batch, nil
}

// EnqueueSyncVODCatalogBatch enqueues a tracked sync_vod_catalog job to refresh the vod_catalog map.
func (m *Manager) EnqueueSyncVODCatalogBatch(ctx context.Context, payload SyncVODCatalogPayload) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}

	payload.Source = strings.ToLower(strings.TrimSpace(payload.Source))
	if payload.Source == "" {
		payload.Source = ArchiveOrgCompositeSourceName
	}
	if m.sources != nil {
		if _, ok := m.sources.Get(payload.Source); !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownSource, payload.Source)
		}
	}
	payload.CreatedBy = strings.TrimSpace(payload.CreatedBy)
	if payload.CreatedBy == "" {
		payload.CreatedBy = "system"
	}

	batchName := fmt.Sprintf("Sync VOD catalog (%s)", payload.Source)
	b := jobs.NewBatch(batchName).WithCreatedBy(payload.CreatedBy)
	b.Add(
		jobs.TypeSyncVODCatalog,
		fmt.Sprintf("Discover & enrich VOD map from %s", payload.Source),
		payload,
	).WithRetries(2).WithTimeout(1800)

	batch, _, err := m.jobSvc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue sync_vod_catalog batch: %w", err)
	}
	return batch, nil
}

// EnqueueBackfillPostProcessBatch enqueues post-backfill processing for an imported archive:
// generate_sprites -> transcode_av1 (when TranscodeEnabled) and/or extract_links (when LinksExtractEnabled).
func (m *Manager) EnqueueBackfillPostProcessBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for backfill post-process batch")
	}
	if !m.cfg.TranscodeEnabled && !m.cfg.LinksExtractEnabled {
		return nil, nil
	}

	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	shortID := archiveID.String()[:8]
	batchName := fmt.Sprintf("Post-backfill %s", shortID)
	if m.cfg.TranscodeEnabled && !m.cfg.LinksExtractEnabled {
		batchName = fmt.Sprintf("Transcode archive %s", shortID)
	} else if !m.cfg.TranscodeEnabled && m.cfg.LinksExtractEnabled {
		batchName = fmt.Sprintf("Extract links: %s", shortID)
	}

	b := jobs.NewBatch(batchName).
		WithArchiveID(archiveID).
		WithCreatedBy(createdBy)

	var dedupTypes []string
	if m.cfg.TranscodeEnabled {
		jSprites := b.Add(
			jobs.TypeGenerateSprites,
			"Generate hover preview sprites",
			ArchiveJobPayload{ArchiveID: archiveID},
		).WithRetries(2).WithTimeout(1800)

		b.Add(
			jobs.TypeTranscodeAV1,
			"Encode 1080p60 AV1 CMAF",
			ArchiveJobPayload{ArchiveID: archiveID},
		).After(jSprites).WithRetries(2).WithTimeout(14400)
		dedupTypes = append(dedupTypes, jobs.TypeGenerateSprites, jobs.TypeTranscodeAV1)
	}

	if m.cfg.LinksExtractEnabled {
		b.Add(
			jobs.TypeExtractLinks,
			"Extract reacted YouTube links",
			ExtractLinksPayload{ArchiveID: archiveID},
		).WithRetries(2).WithTimeout(1800)
		dedupTypes = append(dedupTypes, jobs.TypeExtractLinks)
	}

	batch, _, err := m.jobSvc.EnqueueBatchDedup(ctx, b.Params(), dedupTypes...)
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue backfill post-process batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueStitchBatch enqueues an on-demand stitch_gaps DAG batch for an archive,
// followed by generate_sprites -> transcode_av1 when transcoding is enabled.
func (m *Manager) EnqueueStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for stitch batch")
	}

	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	b := jobs.NewBatch(fmt.Sprintf("Stitch archive %s", archiveID.String()[:8])).
		WithArchiveID(archiveID).
		WithCreatedBy(createdBy)

	jStitch := b.Add(
		jobs.TypeStitchGaps,
		"Detect & stitch missing VOD gaps",
		StitchGapsPayload{ArchiveID: archiveID, Force: true},
	).WithRetries(3).WithTimeout(1800)

	if m.cfg.TranscodeEnabled {
		jSprites := b.Add(
			jobs.TypeGenerateSprites,
			"Generate hover preview sprites",
			ArchiveJobPayload{ArchiveID: archiveID},
		).After(jStitch).WithRetries(2).WithTimeout(1800)

		b.Add(
			jobs.TypeTranscodeAV1,
			"Encode 1080p60 AV1 CMAF",
			ArchiveJobPayload{ArchiveID: archiveID},
		).After(jSprites).WithRetries(2).WithTimeout(14400)
	}

	batch, _, err := m.jobSvc.EnqueueBatchDedup(
		ctx,
		b.Params(),
		jobs.TypeReconcileVOD,
		jobs.TypeStitchGaps,
		jobs.TypeGenerateSprites,
		jobs.TypeTranscodeAV1,
	)
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue stitch batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueTranscodeBatch resets a failed archive back to 'recorded' (when applicable)
// and enqueues a generate_sprites -> transcode_av1 DAG batch.
func (m *Manager) EnqueueTranscodeBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for transcode batch")
	}

	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	dedupTypes := []string{
		jobs.TypeStitchGaps,
		jobs.TypeGenerateSprites,
		jobs.TypeTranscodeAV1,
	}

	if m.db != nil {
		// Check before mutating failed archive state so double-clicks never reset an active job's row.
		active, err := m.jobSvc.HasActiveArchiveJobs(ctx, archiveID, dedupTypes...)
		if err != nil {
			return nil, fmt.Errorf("ingest: check active transcode jobs for archive %s: %w", archiveID, err)
		}
		if active {
			return nil, fmt.Errorf("ingest: enqueue transcode batch for archive %s: %w", archiveID, jobs.ErrBatchAlreadyActive)
		}

		archive, err := m.db.GetArchiveByID(ctx, archiveID)
		if err != nil {
			return nil, fmt.Errorf("ingest: load archive %s for transcode batch: %w", archiveID, err)
		}
		if archive.Status == db.StatusFailed {
			if err := m.db.MarkArchiveRecordedForRetry(ctx, archiveID); err != nil {
				return nil, fmt.Errorf("ingest: reset failed archive %s for retry: %w", archiveID, err)
			}
		}
	}

	b := jobs.NewBatch(fmt.Sprintf("Transcode archive %s", archiveID.String()[:8])).
		WithArchiveID(archiveID).
		WithCreatedBy(createdBy)

	jSprites := b.Add(
		jobs.TypeGenerateSprites,
		"Generate hover preview sprites",
		ArchiveJobPayload{ArchiveID: archiveID},
	).WithRetries(2).WithTimeout(1800)

	b.Add(
		jobs.TypeTranscodeAV1,
		"Encode 1080p60 AV1 CMAF",
		ArchiveJobPayload{ArchiveID: archiveID},
	).After(jSprites).WithRetries(2).WithTimeout(14400)

	batch, _, err := m.jobSvc.EnqueueBatchDedup(ctx, b.Params(), dedupTypes...)
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue transcode batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueExtractLinksBatch enqueues an on-demand extract_links DAG batch for an archive.
func (m *Manager) EnqueueExtractLinksBatch(ctx context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for extract links batch")
	}

	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	shortID := archiveID.String()[:8]
	batchName := fmt.Sprintf("Extract links: %s", shortID)
	jobLabel := "Extract reacted YouTube links"
	if fullVOD {
		batchName = fmt.Sprintf("Extract links (full VOD): %s", shortID)
		jobLabel = "Extract reacted YouTube links (full VOD)"
	}

	b := jobs.NewBatch(batchName).
		WithArchiveID(archiveID).
		WithCreatedBy(createdBy)

	b.Add(
		jobs.TypeExtractLinks,
		jobLabel,
		ExtractLinksPayload{
			ArchiveID: archiveID,
			FullVOD:   fullVOD,
		},
	).WithRetries(2).WithTimeout(1800)

	batch, _, err := m.jobSvc.EnqueueBatchDedup(
		ctx,
		b.Params(),
		jobs.TypeStitchGaps,
		jobs.TypeExtractLinks,
	)
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue extract links batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueImportChatBatch enqueues an on-demand import_chat DAG batch to re-import
// JustLog chat replay and emotes for an existing archive.
func (m *Manager) EnqueueImportChatBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for import chat batch")
	}

	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	b := jobs.NewBatch(fmt.Sprintf("Import chat: %s", archiveID.String()[:8])).
		WithArchiveID(archiveID).
		WithCreatedBy(createdBy)

	b.Add(
		jobs.TypeImportChat,
		"Import chat replay from JustLog",
		ArchiveJobPayload{ArchiveID: archiveID},
	).WithRetries(2).WithTimeout(1800)

	batch, _, err := m.jobSvc.EnqueueBatchDedup(
		ctx,
		b.Params(),
		jobs.TypeStitchGaps,
		jobs.TypeImportChat,
	)
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue import chat batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}
