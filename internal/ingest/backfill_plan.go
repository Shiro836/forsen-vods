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
)

const h264CapWaitInterval = 15 * time.Second

type DownloadVODPayload struct {
	ArchiveID      uuid.UUID `json:"archive_id"`
	Source         string    `json:"source"`
	ExternalID     string    `json:"external_id,omitempty"`
	TwitchVODID    string    `json:"twitch_vod_id,omitempty"`
	StreamID       string    `json:"stream_id,omitempty"`
	SourceURL      string    `json:"source_url,omitempty"`
	Title          string    `json:"title,omitempty"`
	StartedAt      time.Time `json:"started_at,omitempty"`
	DurationMS     int64     `json:"duration_ms,omitempty"`
	MaxPendingH264 int       `json:"max_pending_h264,omitempty"`
}

type plannedBackfillVOD struct {
	Candidate      VODCandidate
	RetryArchiveID uuid.UUID
	ArchiveID      uuid.UUID
}

func backfillSourceDisplayName(source string) string {
	switch source {
	case TwitchSourceName:
		return "Twitch"
	case ArchiveOrgCompositeSourceName:
		return "Archive.org"
	case ArchiveOrgHLSSourceName:
		return "Archive.org HLS"
	case ArchiveOrgTSSourceName:
		return "Archive.org TS"
	default:
		return source
	}
}

func isArchiveOrgSource(source string) bool {
	return source == ArchiveOrgCompositeSourceName || source == ArchiveOrgHLSSourceName || source == ArchiveOrgTSSourceName
}

func formatVODStepLabel(startedAt time.Time, title, externalID, twitchVODID string) string {
	t := strings.TrimSpace(title)
	if t == "" {
		t = strings.TrimSpace(externalID)
	}
	if t == "" {
		t = strings.TrimSpace(twitchVODID)
	}
	t = truncateLabelRunes(t, 56)
	if !startedAt.IsZero() {
		date := startedAt.UTC().Format("2006-01-02")
		if t != "" {
			return date + " — " + t
		}
		return date
	}
	return t
}

func truncateLabelRunes(s string, maxLen int) string {
	runes := []rune(s)
	if len(runes) <= maxLen {
		return s
	}
	return string(runes[:maxLen]) + "…"
}

func (m *Manager) archiveDisplayLabel(ctx context.Context, archiveID uuid.UUID) string {
	if archiveID == uuid.Nil {
		return ""
	}
	if m.archiveReader != nil {
		if arch, err := m.archiveReader.GetArchiveByID(ctx, archiveID); err == nil && arch != nil {
			if lbl := formatVODStepLabel(arch.StartedAt, arch.Title, "", ""); lbl != "" {
				return lbl
			}
		}
	}
	return archiveID.String()[:8]
}

// EnqueueBackfillSourceBatch plans missing VODs upfront, pre-creates importing archive stubs,
// and enqueues one cohesive per-VOD DAG batch (download_vod -> import_chat, sprites -> transcode_av1, extract_links).
func (m *Manager) EnqueueBackfillSourceBatch(ctx context.Context, payload BackfillVODPayload) (*jobs.JobBatch, error) {
	if m.jobSvc == nil {
		return nil, errors.New("ingest: job service is not configured")
	}

	payload.Source = strings.ToLower(strings.TrimSpace(payload.Source))
	if payload.Source == "" {
		payload.Source = TwitchSourceName
	}
	if m.sources != nil {
		if _, ok := m.sources.Get(payload.Source); !ok && payload.Source != TwitchSourceName {
			return nil, fmt.Errorf("%w: %q", ErrUnknownSource, payload.Source)
		}
	}
	payload.VODID = strings.TrimSpace(payload.VODID)
	payload.CreatedBy = strings.TrimSpace(payload.CreatedBy)
	if payload.CreatedBy == "" {
		payload.CreatedBy = "system"
	}

	planned, err := m.planBackfillCandidates(ctx, payload)
	if err != nil {
		return nil, err
	}
	if len(planned) == 0 {
		return nil, ErrNoBackfillCandidates
	}

	createdStubIDs, err := m.prepareImportingArchives(ctx, planned)
	if err != nil {
		return nil, err
	}

	cleanupStubs := func() {
		if m.db == nil || len(createdStubIDs) == 0 {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range createdStubIDs {
			_, _ = m.db.DeleteEmptyImportingArchive(cleanCtx, id)
		}
	}

	batchName := fmt.Sprintf("Backfill %d %s VODs", len(planned), backfillSourceDisplayName(payload.Source))
	if len(planned) == 1 {
		p := planned[0]
		batchName = "Backfill: " + formatVODStepLabel(p.Candidate.StartedAt, p.Candidate.Title, p.Candidate.ExternalID, p.Candidate.TwitchVODID)
	}

	b := jobs.NewBatch(batchName).WithCreatedBy(payload.CreatedBy)
	if len(planned) == 1 && planned[0].ArchiveID != uuid.Nil {
		b.WithArchiveID(planned[0].ArchiveID)
	}

	for _, p := range planned {
		vodLabel := formatVODStepLabel(p.Candidate.StartedAt, p.Candidate.Title, p.Candidate.ExternalID, p.Candidate.TwitchVODID)
		dlPayload := DownloadVODPayload{
			ArchiveID:      p.ArchiveID,
			Source:         p.Candidate.SourceName,
			ExternalID:     p.Candidate.ExternalID,
			TwitchVODID:    p.Candidate.TwitchVODID,
			StreamID:       p.Candidate.StreamID,
			SourceURL:      p.Candidate.SourceURL,
			Title:          p.Candidate.Title,
			StartedAt:      p.Candidate.StartedAt.UTC(),
			DurationMS:     p.Candidate.DurationMS,
			MaxPendingH264: payload.MaxPendingH264,
		}
		dlTimeoutSec := 7200
		if strings.EqualFold(p.Candidate.SourceName, ArchiveOrgTSSourceName) {
			// Monolithic raw .ts captures (e.g. 2025 @forsenarchive 18-22 GiB files) need
			// headroom over throttled Archive.org routes without tripping the 2h cap.
			dlTimeoutSec = 21600
		}
		jDL := b.Add(jobs.TypeDownloadVOD, vodLabel, dlPayload).
			WithArchiveID(p.ArchiveID).
			WithRetries(2).
			WithTimeout(dlTimeoutSec)

		jImportChat := b.Add(jobs.TypeImportChat, vodLabel, ArchiveJobPayload{ArchiveID: p.ArchiveID}).
			WithArchiveID(p.ArchiveID).
			After(jDL).
			WithRetries(2).
			WithTimeout(1800)

		if m.cfg.TranscodeEnabled {
			jSprites := b.Add(jobs.TypeGenerateSprites, vodLabel, ArchiveJobPayload{ArchiveID: p.ArchiveID}).
				WithArchiveID(p.ArchiveID).
				After(jDL).
				WithRetries(2).
				WithTimeout(1800)

			jAV1 := b.Add(jobs.TypeTranscodeAV1, vodLabel, ArchiveJobPayload{ArchiveID: p.ArchiveID}).
				WithArchiveID(p.ArchiveID).
				After(jSprites).
				WithRetries(2).
				WithTimeout(14400)

			b.Add(jobs.TypeUnmuteAudio, vodLabel, UnmuteAudioPayload{ArchiveID: p.ArchiveID, OnlyIfMuted: true}).
				WithArchiveID(p.ArchiveID).
				After(jAV1).
				WithRetries(2).
				WithTimeout(3600)
		}

		if m.cfg.LinksExtractEnabled {
			jExtractLinks := b.Add(jobs.TypeExtractLinks, vodLabel, ExtractLinksPayload{ArchiveID: p.ArchiveID}).
				WithArchiveID(p.ArchiveID).
				After(jDL).
				WithRetries(2).
				WithTimeout(1800)

			b.Add(jobs.TypeComputeLinkSignals, vodLabel, ComputeLinkSignalsPayload{ArchiveID: p.ArchiveID}).
				WithArchiveID(p.ArchiveID).
				After(jImportChat, jExtractLinks).
				WithRetries(2).
				WithTimeout(1800)
		}
	}

	batch, _, err := m.jobSvc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		cleanupStubs()
		return nil, fmt.Errorf("ingest: enqueue backfill batch: %w", err)
	}

	if len(createdStubIDs) > 0 {
		m.publishArchiveUpdated(planned[0].ArchiveID, map[string]any{
			"status": db.StatusImporting,
			"count":  len(planned),
			"reason": "backfill_queued",
		})
	}
	return batch, nil
}

func (m *Manager) planBackfillCandidates(ctx context.Context, payload BackfillVODPayload) ([]plannedBackfillVOD, error) {
	limit := payload.Limit
	if payload.VODID != "" {
		limit = 1
	} else if limit <= 0 {
		limit = defaultBackfillLimit
	}

	// Fast SQL path: use reconciled vod_catalog for Archive.org sources.
	// vod_catalog.disposition = 'active' and vod_catalog.archive_id are already
	// maintained by BroadcastMatcher during catalog sync/reconciliation.
	if m.db != nil && isArchiveOrgSource(payload.Source) {
		sources := ExpandSourceNames(payload.Source)
		rows, err := m.db.ListMissingVODCatalogCandidates(ctx, db.VODCatalogBackfillQuery{
			Sources: sources,
			VODID:   payload.VODID,
			From:    payload.From,
			To:      payload.To,
			SortAsc: payload.SortAsc,
			Limit:   limit,
		})
		if err != nil {
			return nil, fmt.Errorf("ingest: plan backfill from vod_catalog: %w", err)
		}
		planned := plannedFromCatalogRows(rows, limit)
		if len(planned) > 0 {
			return planned, nil
		}
		// If the catalog already has entries for this source/window and no specific ID was asked,
		// all matching active VODs are genuinely already archived/importing.
		if payload.VODID == "" {
			if hasEntries, err := m.db.HasVODCatalogEntries(ctx, sources, payload.From, payload.To); err == nil && hasEntries {
				return nil, nil
			}
		}
	}

	// Source-list path: Twitch VODs, explicit unsynced IDs, or tests without vod_catalog rows.
	if m.sources == nil {
		if payload.VODID != "" {
			return []plannedBackfillVOD{{
				Candidate: VODCandidate{
					SourceName:  payload.Source,
					ExternalID:  payload.VODID,
					TwitchVODID: payload.VODID,
					Title:       payload.VODID,
				},
			}}, nil
		}
		return nil, nil
	}
	src, ok := m.sources.Get(payload.Source)
	if !ok {
		if payload.VODID != "" && payload.Source == TwitchSourceName {
			return []plannedBackfillVOD{{
				Candidate: VODCandidate{
					SourceName:  TwitchSourceName,
					ExternalID:  payload.VODID,
					TwitchVODID: payload.VODID,
					Title:       payload.VODID,
				},
			}}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrUnknownSource, payload.Source)
	}

	var fromTime, toTime time.Time
	if payload.From != nil {
		fromTime = payload.From.UTC()
	}
	if payload.To != nil {
		toTime = payload.To.UTC()
	}
	candidates, err := src.List(ctx, SourceListQuery{
		ID:      payload.VODID,
		From:    fromTime,
		To:      toTime,
		Limit:   0,
		SortAsc: payload.SortAsc,
	})
	if err != nil {
		return nil, err
	}

	planned := make([]plannedBackfillVOD, 0, min(limit, len(candidates)))
	for _, cand := range candidates {
		if len(planned) >= limit {
			break
		}
		var retryID uuid.UUID
		if m.db != nil {
			retryArch, skipReason, _, dedupErr := m.checkExistingArchive(ctx, cand)
			if dedupErr != nil {
				return nil, dedupErr
			}
			if skipReason != "" {
				continue
			}
			if retryArch != nil {
				retryID = retryArch.ID
			}
		}
		planned = append(planned, plannedBackfillVOD{
			Candidate:      cand,
			RetryArchiveID: retryID,
		})
	}
	return planned, nil
}

func plannedFromCatalogRows(rows []db.VODCatalogRow, limit int) []plannedBackfillVOD {
	if limit <= 0 || limit > len(rows) {
		limit = len(rows)
	}
	out := make([]plannedBackfillVOD, 0, limit)
	for _, r := range rows {
		if len(out) >= limit {
			break
		}
		var retryID uuid.UUID
		if r.ArchiveID != nil && r.ArchiveStatus == db.StatusFailed {
			retryID = *r.ArchiveID
		}
		out = append(out, plannedBackfillVOD{
			Candidate: VODCandidate{
				SourceName:    r.SourceName,
				ExternalID:    r.ExternalID,
				TwitchVODID:   r.TwitchVODID,
				Title:         r.Title,
				SourceURL:     r.SourceURL,
				StartedAt:     r.StartedAt.UTC(),
				DurationMS:    r.DurationMS,
				SizeBytes:     r.SizeBytes,
				ArchiveSource: db.SourceExternalImport,
			},
			RetryArchiveID: retryID,
		})
	}
	return out
}

func (m *Manager) prepareImportingArchives(ctx context.Context, planned []plannedBackfillVOD) ([]uuid.UUID, error) {
	if m.db == nil {
		for i := range planned {
			if planned[i].RetryArchiveID != uuid.Nil {
				planned[i].ArchiveID = planned[i].RetryArchiveID
			} else {
				planned[i].ArchiveID = uuid.New()
			}
		}
		return nil, nil
	}

	var createdIDs []uuid.UUID
	rollback := func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range createdIDs {
			_, _ = m.db.DeleteEmptyImportingArchive(cleanCtx, id)
		}
	}

	for i := range planned {
		cand := planned[i].Candidate
		if planned[i].RetryArchiveID != uuid.Nil {
			if err := m.db.MarkArchiveImporting(ctx, planned[i].RetryArchiveID); err != nil {
				rollback()
				return nil, fmt.Errorf("ingest: mark failed archive %s importing: %w", planned[i].RetryArchiveID, err)
			}
			planned[i].ArchiveID = planned[i].RetryArchiveID
			if err := m.db.LinkVODCatalogArchive(ctx, cand.SourceName, cand.ExternalID, planned[i].RetryArchiveID); err != nil {
				m.logger.Warn("ingest: link vod_catalog to retried archive failed",
					"source", cand.SourceName,
					"external_id", cand.ExternalID,
					"archive_id", planned[i].RetryArchiveID,
					"err", err,
				)
			}
			continue
		}

		archiveSource := cand.ArchiveSource
		if archiveSource == "" {
			if cand.SourceName == TwitchSourceName {
				archiveSource = db.SourceVODBackfill
			} else {
				archiveSource = db.SourceExternalImport
			}
		}
		title := strings.TrimSpace(cand.Title)
		if title == "" {
			title = cand.ExternalID
		}
		startedAt := cand.StartedAt.UTC()
		if startedAt.IsZero() {
			startedAt = time.Now().UTC()
		}
		var extIDPtr *string
		if canon := cand.CanonicalExternalID(); canon != "" {
			extIDPtr = &canon
		}
		var vodIDPtr *string
		if v := strings.TrimSpace(cand.TwitchVODID); v != "" {
			if existingByVOD, vErr := m.db.GetArchiveByVODID(ctx, v); vErr == nil && existingByVOD != nil {
				// Sequential split parts of a single Twitch VOD (e.g. archive_org_ts Part 1 + Part 2)
				// share twitch_vod_id in vod_catalog, while archives.twitch_vod_id is UNIQUE.
				m.logger.Info("ingest: leaving twitch_vod_id unset on split-part archive stub",
					"source", cand.SourceName,
					"external_id", cand.ExternalID,
					"twitch_vod_id", v,
					"existing_archive_id", existingByVOD.ID,
				)
			} else if vErr == nil || errors.Is(vErr, db.ErrNotFound) {
				vodIDPtr = &v
			} else {
				rollback()
				return nil, fmt.Errorf("ingest: check twitch_vod_id %s availability: %w", v, vErr)
			}
		}

		arch, err := m.db.CreateArchive(ctx, db.CreateArchiveParams{
			TwitchVODID:    vodIDPtr,
			ExternalSource: cand.SourceName,
			ExternalID:     extIDPtr,
			ExternalURL:    cand.SourceURL,
			Source:         archiveSource,
			Status:         db.StatusImporting,
			ActiveCodec:    db.CodecH264,
			Title:          title,
			Width:          1920,
			Height:         1080,
			FPS:            60,
			StartedAt:      startedAt,
			DurationMS:     max(int64(0), cand.DurationMS),
		})
		if err != nil {
			rollback()
			return nil, fmt.Errorf("ingest: create importing archive stub for %s: %w", cand.ExternalID, err)
		}
		if err := m.db.LinkVODCatalogArchive(ctx, cand.SourceName, cand.ExternalID, arch.ID); err != nil {
			m.logger.Warn("ingest: link vod_catalog to importing archive stub failed",
				"source", cand.SourceName,
				"external_id", cand.ExternalID,
				"archive_id", arch.ID,
				"err", err,
			)
		}
		planned[i].ArchiveID = arch.ID
		createdIDs = append(createdIDs, arch.ID)
	}
	return createdIDs, nil
}

// CleanupCancelledDownloadJobs removes empty importing archive stubs for cancelled
// download_vod jobs so those VODs return to Missing in vod_catalog.
func (m *Manager) CleanupCancelledDownloadJobs(ctx context.Context, cancelledJobs []*jobs.Job) {
	if m.db == nil || len(cancelledJobs) == 0 {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	var cleaned int
	var lastID uuid.UUID
	for _, j := range cancelledJobs {
		if j == nil || j.JobType != jobs.TypeDownloadVOD || j.ArchiveID == nil || *j.ArchiveID == uuid.Nil {
			continue
		}
		deleted, err := m.db.DeleteEmptyImportingArchive(cleanCtx, *j.ArchiveID)
		if err != nil {
			m.logger.Warn("ingest: cleanup cancelled importing archive stub failed",
				"archive_id", *j.ArchiveID,
				"job_id", j.ID,
				"err", err,
			)
			continue
		}
		if deleted {
			cleaned++
			lastID = *j.ArchiveID
		}
	}
	if cleaned > 0 {
		m.publishArchiveUpdated(lastID, map[string]any{
			"count":  cleaned,
			"reason": "importing_cancelled",
		})
	}
}
