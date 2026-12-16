package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/twitch"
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
// (generate_sprites, transcode_av1).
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
	VODID     string `json:"vod_id,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	CreatedBy string `json:"created_by,omitempty"`
}

// EnqueuePostStreamBatch enqueues the post-stream DAG pipeline for a finalized live recording:
//
//	reconcile_vod -> stitch_gaps [-> generate_sprites -> transcode_av1]
//	                             [-> extract_links]
func (m *Manager) EnqueuePostStreamBatch(ctx context.Context, archiveID uuid.UUID, streamID, title string) (*jobs.JobBatch, error) {
	svc := m.jobSvc.Load()
	if svc == nil {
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

	batch, _, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue post-stream batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueBackfillBatch enqueues a tracked backfill_vod job in a named DAG batch.
// When the backfill job imports archives and transcoding or link extraction is enabled,
// each imported archive automatically enqueues its own follow-up batch.
func (m *Manager) EnqueueBackfillBatch(ctx context.Context, vodID string, limit int, createdBy string) (*jobs.JobBatch, error) {
	svc := m.jobSvc.Load()
	if svc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}

	vodID = strings.TrimSpace(vodID)
	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	batchName := "Backfill Twitch VODs"
	jobLabel := "Download & import recent Twitch VODs"
	if vodID != "" {
		batchName = fmt.Sprintf("Backfill Twitch VOD %s", vodID)
		jobLabel = fmt.Sprintf("Download & import Twitch VOD %s", vodID)
	} else if limit > 0 {
		batchName = fmt.Sprintf("Backfill Twitch VODs (limit %d)", limit)
		jobLabel = fmt.Sprintf("Download & import up to %d Twitch VODs", limit)
	}

	b := jobs.NewBatch(batchName).WithCreatedBy(createdBy)
	b.Add(
		jobs.TypeBackfillVOD,
		jobLabel,
		BackfillVODPayload{
			VODID:     vodID,
			Limit:     limit,
			CreatedBy: createdBy,
		},
	).WithRetries(2).WithTimeout(7200)

	batch, _, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue backfill batch: %w", err)
	}
	return batch, nil
}

// EnqueueStitchBatch enqueues an on-demand stitch_gaps DAG batch for an archive,
// followed by generate_sprites -> transcode_av1 when transcoding is enabled.
func (m *Manager) EnqueueStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	svc := m.jobSvc.Load()
	if svc == nil {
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

	batch, _, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue stitch batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueTranscodeBatch resets a failed archive back to 'recorded' (when applicable)
// and enqueues a generate_sprites -> transcode_av1 DAG batch.
func (m *Manager) EnqueueTranscodeBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	svc := m.jobSvc.Load()
	if svc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for transcode batch")
	}

	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		createdBy = "system"
	}

	if m.db != nil {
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

	batch, _, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue transcode batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// EnqueueExtractLinksBatch enqueues an on-demand extract_links DAG batch for an archive.
func (m *Manager) EnqueueExtractLinksBatch(ctx context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error) {
	svc := m.jobSvc.Load()
	if svc == nil {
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

	batch, _, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue extract links batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// enqueueBackfillFollowUpBatch enqueues post-backfill processing for an imported archive:
// generate_sprites -> transcode_av1 (when TranscodeEnabled) and/or extract_links (when LinksExtractEnabled).
func (m *Manager) enqueueBackfillFollowUpBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	svc := m.jobSvc.Load()
	if svc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for backfill follow-up batch")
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
	}

	if m.cfg.LinksExtractEnabled {
		b.Add(
			jobs.TypeExtractLinks,
			"Extract reacted YouTube links",
			ExtractLinksPayload{ArchiveID: archiveID},
		).WithRetries(2).WithTimeout(1800)
	}

	batch, _, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		return nil, fmt.Errorf("ingest: enqueue backfill follow-up batch for archive %s: %w", archiveID, err)
	}
	return batch, nil
}

// RegisterJobHandlers registers all ingest and transcode DAG job handlers on pool.
func (m *Manager) RegisterJobHandlers(
	pool *jobs.Pool,
	transcodeW interface {
		RunSpritesJob(context.Context, uuid.UUID) error
		RunTranscodeAV1Job(context.Context, uuid.UUID) error
	},
) {
	if pool == nil {
		return
	}

	pool.Handle(jobs.TypeReconcileVOD, m.handleReconcileVODJob)
	pool.Handle(jobs.TypeStitchGaps, m.handleStitchGapsJob)
	pool.Handle(jobs.TypeBackfillVOD, m.handleBackfillVODJob)

	pool.Handle(jobs.TypeGenerateSprites, func(ctx context.Context, job *jobs.Job) error {
		var payload ArchiveJobPayload
		if err := job.DecodePayload(&payload); err != nil {
			return jobs.NewPermanentError(err)
		}
		if payload.ArchiveID == uuid.Nil {
			return jobs.NewPermanentError(errors.New("ingest: generate_sprites payload missing archive_id"))
		}
		if transcodeW == nil {
			return jobs.NewPermanentError(errors.New("ingest: transcode worker is not configured"))
		}
		return transcodeW.RunSpritesJob(ctx, payload.ArchiveID)
	})

	pool.Handle(jobs.TypeTranscodeAV1, func(ctx context.Context, job *jobs.Job) error {
		var payload ArchiveJobPayload
		if err := job.DecodePayload(&payload); err != nil {
			return jobs.NewPermanentError(err)
		}
		if payload.ArchiveID == uuid.Nil {
			return jobs.NewPermanentError(errors.New("ingest: transcode_av1 payload missing archive_id"))
		}
		if transcodeW == nil {
			return jobs.NewPermanentError(errors.New("ingest: transcode worker is not configured"))
		}
		return transcodeW.RunTranscodeAV1Job(ctx, payload.ArchiveID)
	})
}

// RegisterLinkExtractorHandler registers the extract_links DAG job handler on pool.
func (m *Manager) RegisterLinkExtractorHandler(pool *jobs.Pool, ext LinkExtractor) {
	if pool == nil {
		return
	}
	pool.Handle(jobs.TypeExtractLinks, func(ctx context.Context, job *jobs.Job) error {
		return m.handleExtractLinksJob(ctx, job, ext)
	})
}

func (m *Manager) handleExtractLinksJob(ctx context.Context, job *jobs.Job, ext LinkExtractor) error {
	var payload ExtractLinksPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	if payload.ArchiveID == uuid.Nil {
		return jobs.NewPermanentError(errors.New("ingest: extract_links payload missing archive_id"))
	}
	if ext == nil {
		return jobs.NewPermanentError(errors.New("ingest: link extractor is not configured"))
	}

	hbProgress := makeHeartbeatProgressFunc(ctx)
	res, err := ext.ExtractArchiveLinks(ctx, payload.ArchiveID, payload.FullVOD, hbProgress)
	if err != nil {
		return classifyExtractLinksError(err)
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		msg := "Link extraction complete"
		if res != nil {
			if res.ScanStatus == db.LinksScanWarning && strings.TrimSpace(res.ScanWarning) != "" {
				msg = fmt.Sprintf("Warning: %s", strings.TrimSpace(res.ScanWarning))
			} else {
				msg = fmt.Sprintf("Extracted %d YouTube link(s) across %d window(s)", res.LinksFound, res.ChaptersScanned)
			}
		}
		_ = hb(&jobs.JobProgress{
			Current: 1,
			Total:   1,
			Pct:     100,
			Message: msg,
		})
	}

	updateData := map[string]any{
		"reason":   "links_extracted",
		"full_vod": payload.FullVOD,
	}
	if res != nil {
		updateData["links_found"] = res.LinksFound
		updateData["chapters_scanned"] = res.ChaptersScanned
		updateData["keyframes_scanned"] = res.KeyframesScanned
		updateData["changed_frames"] = res.ChangedFrames
		updateData["links_scan_status"] = res.ScanStatus
		if res.ScanWarning != "" {
			updateData["links_scan_warning"] = res.ScanWarning
		}
	}
	m.publishArchiveUpdated(payload.ArchiveID, updateData)
	return nil
}

func (m *Manager) handleReconcileVODJob(ctx context.Context, job *jobs.Job) error {
	var payload ReconcileVODPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	if payload.ArchiveID == uuid.Nil {
		return jobs.NewPermanentError(errors.New("ingest: reconcile_vod payload missing archive_id"))
	}
	if m.db == nil || m.helix == nil {
		return jobs.NewPermanentError(errors.New("ingest: reconcile_vod requires db and helix clients"))
	}

	hb, hasHB := jobs.HeartbeatFromContext(ctx)
	reportHB := func(current, total, pct int, msg string) {
		if !hasHB {
			return
		}
		_ = hb(&jobs.JobProgress{
			Current: current,
			Total:   total,
			Pct:     pct,
			Message: msg,
		})
	}

	archive, err := m.db.GetArchiveByID(ctx, payload.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("ingest: archive %s not found: %w", payload.ArchiveID, err))
		}
		return err
	}

	if archive.TwitchVODID != nil && strings.TrimSpace(*archive.TwitchVODID) != "" {
		reportHB(1, 1, 100, fmt.Sprintf("Already linked to Twitch VOD %s", strings.TrimSpace(*archive.TwitchVODID)))
		return nil
	}

	streamID := strings.TrimSpace(payload.StreamID)
	if streamID == "" && archive.TwitchStreamID != nil {
		streamID = strings.TrimSpace(*archive.TwitchStreamID)
	}
	if streamID == "" {
		return jobs.NewPermanentError(fmt.Errorf("ingest: archive %s has no stream_id for VOD reconciliation", payload.ArchiveID))
	}

	reportHB(0, 1, 10, "Checking Twitch Helix for published VOD")
	broadcasterID, err := m.resolveBroadcasterID(ctx)
	if err != nil {
		return jobs.NewTransientError(err)
	}

	videos, err := m.helix.GetArchiveVideos(ctx, broadcasterID, stitchVODLookupLimit)
	if err != nil {
		return jobs.NewTransientError(fmt.Errorf("ingest: reconcile_vod helix fetch: %w", err))
	}

	for _, v := range videos {
		if v.StreamID != streamID {
			continue
		}
		muted := helixMutedToDB(v.MutedSegments)
		if err := m.db.UpdateArchiveVODLink(ctx, payload.ArchiveID, v.ID, muted); err != nil {
			return fmt.Errorf("ingest: persist reconciled twitch_vod_id %s: %w", v.ID, err)
		}
		m.logger.Info("reconciled live archive with Twitch VOD via DAG job",
			"archive_id", payload.ArchiveID,
			"stream_id", streamID,
			"twitch_vod_id", v.ID,
			"muted_ranges", len(muted),
		)
		reportHB(1, 1, 100, fmt.Sprintf("Linked Twitch VOD %s", v.ID))
		m.publishArchiveUpdated(payload.ArchiveID, map[string]any{
			"twitch_vod_id": v.ID,
			"muted_ranges":  len(muted),
			"reason":        "vod_reconciled",
		})
		return nil
	}

	reportHB(0, 1, 25, "Twitch VOD not published yet; retrying")
	return jobs.NewTransientError(fmt.Errorf("%w: stream_id=%s", ErrVODNotPublishedYet, streamID))
}

func (m *Manager) handleStitchGapsJob(ctx context.Context, job *jobs.Job) error {
	var payload StitchGapsPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	if payload.ArchiveID == uuid.Nil {
		return jobs.NewPermanentError(errors.New("ingest: stitch_gaps payload missing archive_id"))
	}

	hbProgress := makeHeartbeatProgressFunc(ctx)
	res, err := m.StitchArchiveGaps(ctx, payload.ArchiveID, hbProgress)
	if err != nil {
		return classifyStitchError(err)
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		msg := "Gap stitch complete"
		if res != nil {
			if res.SkippedReason != "" {
				msg = fmt.Sprintf("No gaps stitched (%s)", res.SkippedReason)
			} else {
				msg = fmt.Sprintf("Stitched %d gap(s), added %d segment(s)", res.GapsStitched, res.SegmentsAdded)
			}
		}
		_ = hb(&jobs.JobProgress{
			Current: 1,
			Total:   1,
			Pct:     100,
			Message: msg,
		})
	}

	if res != nil {
		m.publishArchiveUpdated(payload.ArchiveID, map[string]any{
			"twitch_vod_id":   res.TwitchVODID,
			"gaps_found":      res.GapsFound,
			"gaps_stitched":   res.GapsStitched,
			"segments_added":  res.SegmentsAdded,
			"new_duration_ms": res.NewDurationMS,
			"skipped_reason":  res.SkippedReason,
			"reason":          "gaps_stitched",
		})
	}
	return nil
}

func (m *Manager) handleBackfillVODJob(ctx context.Context, job *jobs.Job) error {
	var payload BackfillVODPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}

	hbProgress := makeHeartbeatProgressFunc(ctx)
	report, err := m.BackfillWithProgress(ctx, payload.VODID, payload.Limit, hbProgress)

	// Enqueue follow-up processing batches (sprites -> AV1 and/or extract_links) for every imported archive.
	if (m.cfg.TranscodeEnabled || m.cfg.LinksExtractEnabled) && m.jobSvc.Load() != nil && len(report.ImportedIDs) > 0 && ctx.Err() == nil {
		createdBy := strings.TrimSpace(payload.CreatedBy)
		if createdBy == "" {
			createdBy = "system"
		}
		for _, archiveID := range report.ImportedIDs {
			if _, bErr := m.enqueueBackfillFollowUpBatch(ctx, archiveID, createdBy); bErr != nil {
				m.logger.Error("backfill DAG job failed to enqueue follow-up batch",
					"archive_id", archiveID,
					"err", bErr,
				)
			}
		}
	}

	if err != nil {
		if errors.Is(err, ErrBackfillInProgress) {
			return jobs.NewTransientError(err)
		}
		if errors.Is(err, twitch.ErrNotFound) || errors.Is(err, twitch.ErrNo1080pSource) {
			return jobs.NewPermanentError(err)
		}
		return err
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{
			Current: report.Imported,
			Total:   max(report.Checked, 1),
			Pct:     100,
			Message: fmt.Sprintf("Backfill complete (imported=%d, skipped=%d, failed=%d)", report.Imported, report.Skipped, report.Failed),
		})
	}
	return nil
}

func makeHeartbeatProgressFunc(ctx context.Context) func(current, total int, msg string) {
	hb, ok := jobs.HeartbeatFromContext(ctx)
	if !ok {
		return nil
	}
	return func(current, total int, msg string) {
		pct := 0
		if total > 0 {
			pct = (current * 100) / total
		}
		if pct < 0 {
			pct = 0
		}
		if pct > 99 {
			pct = 99
		}
		_ = hb(&jobs.JobProgress{
			Current: current,
			Total:   total,
			Pct:     pct,
			Message: msg,
		})
	}
}

func classifyStitchError(err error) error {
	if err == nil || jobs.IsPermanent(err) || jobs.IsTransient(err) {
		return err
	}
	if errors.Is(err, ErrVODNotPublishedYet) {
		return jobs.NewTransientError(err)
	}
	if errors.Is(err, db.ErrNotFound) || errors.Is(err, twitch.ErrNo1080pSource) {
		return jobs.NewPermanentError(err)
	}
	msg := err.Error()
	if strings.Contains(msg, "H.264 source segments were deleted") ||
		strings.Contains(msg, "is missing PDT timestamp") ||
		strings.Contains(msg, "has invalid PDT") ||
		strings.Contains(msg, "has neither twitch_vod_id nor twitch_stream_id") ||
		strings.Contains(msg, "has 0 H.264 segments") {
		return jobs.NewPermanentError(err)
	}
	return err
}

func classifyExtractLinksError(err error) error {
	if err == nil || jobs.IsPermanent(err) || jobs.IsTransient(err) {
		return err
	}
	if errors.Is(err, db.ErrNotFound) {
		return jobs.NewPermanentError(err)
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "db store is nil") ||
		strings.Contains(lower, "storage client is nil") ||
		strings.Contains(lower, "vision extractor is nil") ||
		strings.Contains(lower, "missing segment index") ||
		strings.Contains(lower, "has no indexed segments") ||
		strings.Contains(lower, "has no source segment_index_key") ||
		strings.Contains(lower, "has empty segment index") {
		return jobs.NewPermanentError(err)
	}
	if strings.Contains(lower, "segment index") &&
		(strings.Contains(lower, "nosuchkey") ||
			strings.Contains(lower, "nosuchobject") ||
			strings.Contains(lower, "does not exist") ||
			strings.Contains(lower, "not found") ||
			strings.Contains(lower, "404")) {
		return jobs.NewPermanentError(err)
	}
	return err
}
