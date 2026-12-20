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
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// RegisterJobHandlers registers all ingest, chat import, and transcode DAG job handlers on pool.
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
	pool.Handle(jobs.TypeDownloadVOD, m.handleDownloadVODJob)
	pool.Handle(jobs.TypeSyncVODCatalog, m.handleSyncVODCatalogJob)
	pool.Handle(jobs.TypeImportChat, m.handleImportChatJob)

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
			return jobs.NewPermanentError(fmt.Errorf("%w: %s: %w", ErrArchiveNotFound, payload.ArchiveID, err))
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
		return jobs.NewPermanentError(fmt.Errorf("%w: archive %s has no stream_id for VOD reconciliation", ErrNoTwitchIdentity, payload.ArchiveID))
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

func (m *Manager) handleDownloadVODJob(ctx context.Context, job *jobs.Job) error {
	var payload DownloadVODPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	if m.db == nil || m.store == nil {
		return jobs.NewPermanentError(errors.New("ingest: download_vod requires db and storage"))
	}

	sourceName := strings.ToLower(strings.TrimSpace(payload.Source))
	if sourceName == "" {
		sourceName = TwitchSourceName
	}
	src, ok := m.sources.Get(sourceName)
	if !ok {
		return jobs.NewPermanentError(fmt.Errorf("%w: %q", ErrUnknownSource, sourceName))
	}

	// Enforce H.264 pending cap cleanly without silently dropping remaining batch VODs.
	if payload.MaxPendingH264 > 0 {
		if err := m.waitForPendingH264Slot(ctx, payload.MaxPendingH264); err != nil {
			return err
		}
	}

	archiveSource := db.SourceExternalImport
	if sourceName == TwitchSourceName {
		archiveSource = db.SourceVODBackfill
	}
	cand := VODCandidate{
		SourceName:    sourceName,
		ExternalID:    strings.TrimSpace(payload.ExternalID),
		TwitchVODID:   strings.TrimSpace(payload.TwitchVODID),
		StreamID:      strings.TrimSpace(payload.StreamID),
		Title:         strings.TrimSpace(payload.Title),
		SourceURL:     strings.TrimSpace(payload.SourceURL),
		StartedAt:     payload.StartedAt.UTC(),
		DurationMS:    payload.DurationMS,
		ArchiveSource: archiveSource,
	}

	var enriched *EnrichedMetadata
	if cand.SourceName != TwitchSourceName {
		enriched = m.enrichCandidate(ctx, cand)
		if enriched != nil {
			if cand.TwitchVODID == "" && enriched.TwitchVODID != "" {
				cand.TwitchVODID = enriched.TwitchVODID
			}
			if enriched.Title != "" && (cand.Title == "" || cand.Title == cand.ExternalID) {
				cand.Title = enriched.Title
			}
			if cand.StartedAt.IsZero() && !enriched.StartedAt.IsZero() {
				cand.StartedAt = enriched.StartedAt
			}
			if cand.DurationMS <= 0 && enriched.DurationMS > 0 {
				cand.DurationMS = enriched.DurationMS
			}
		}
	}

	var existing *db.Archive
	if payload.ArchiveID != uuid.Nil {
		arch, err := m.db.GetArchiveByID(ctx, payload.ArchiveID)
		if err == nil && arch != nil {
			if arch.Status == db.StatusReady || arch.Status == db.StatusRecorded || arch.Status == db.StatusTranscoding {
				if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
					_ = hb(&jobs.JobProgress{Current: 1, Total: 1, Pct: 100, Message: "Already downloaded"})
				}
				return nil
			}
			existing = arch
		} else if err != nil && !errors.Is(err, db.ErrNotFound) {
			return err
		}
	}

	hbProgress := makeHeartbeatProgressFunc(ctx)
	_, err := m.importCandidate(ctx, src, "", cand, enriched, existing, payload.ArchiveID, false, hbProgress)
	if err != nil {
		if errors.Is(err, twitch.ErrNotFound) ||
			errors.Is(err, twitch.ErrNo1080pSource) ||
			errors.Is(err, ErrUnknownSource) ||
			errors.Is(err, ErrSourceNotFound) ||
			errors.Is(err, ErrResolutionTooSmall) {
			return jobs.NewPermanentError(err)
		}
		return err
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{
			Current: 1,
			Total:   1,
			Pct:     100,
			Message: "Download complete",
		})
	}
	return nil
}

func (m *Manager) waitForPendingH264Slot(ctx context.Context, cap int) error {
	for {
		pending, err := m.db.CountPendingH264Archives(ctx)
		if err != nil {
			return fmt.Errorf("ingest: check pending h264 cap: %w", err)
		}
		if pending < cap {
			return nil
		}
		if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
			_ = hb(&jobs.JobProgress{
				Current: 0,
				Total:   1,
				Pct:     0,
				Message: fmt.Sprintf("Waiting for H.264 slot (%d/%d pending)", pending, cap),
			})
		}
		timer := time.NewTimer(h264CapWaitInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *Manager) handleSyncVODCatalogJob(ctx context.Context, job *jobs.Job) error {
	var payload SyncVODCatalogPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	opts := SyncCatalogOptions{
		Source: strings.TrimSpace(payload.Source),
	}
	if payload.From != nil {
		opts.From = payload.From.UTC()
	}
	if payload.To != nil {
		opts.To = payload.To.UTC()
	}

	hbProgress := makeHeartbeatProgressFunc(ctx)
	rep, err := m.SyncVODCatalog(ctx, opts, hbProgress)
	if err != nil {
		if errors.Is(err, ErrUnknownSource) {
			return jobs.NewPermanentError(err)
		}
		return err
	}
	if hb, ok := jobs.HeartbeatFromContext(ctx); ok && rep != nil {
		_ = hb(&jobs.JobProgress{
			Current: rep.Upserted,
			Total:   max(rep.Discovered, 1),
			Pct:     100,
			Message: fmt.Sprintf("Synced %d VODs from %s (%d enriched, %d reused)", rep.Upserted, rep.Source, rep.Enriched, rep.Reused),
		})
	}
	return nil
}

func (m *Manager) handleImportChatJob(ctx context.Context, job *jobs.Job) error {
	var payload ArchiveJobPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	if payload.ArchiveID == uuid.Nil {
		return jobs.NewPermanentError(errors.New("ingest: import_chat payload missing archive_id"))
	}
	if m.archiveReader == nil {
		return jobs.NewPermanentError(errors.New("ingest: import_chat requires db store"))
	}
	if m.chatImporter == nil {
		return jobs.NewPermanentError(errors.New("ingest: import_chat requires chat importer"))
	}

	archive, err := m.archiveReader.GetArchiveByID(ctx, payload.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("%w: %s: %w", ErrArchiveNotFound, payload.ArchiveID, err))
		}
		return err
	}

	endedAt := archive.StartedAt.Add(time.Duration(archive.DurationMS) * time.Millisecond)
	if archive.EndedAt != nil && archive.EndedAt.After(archive.StartedAt) {
		endedAt = *archive.EndedAt
	}
	if archive.StartedAt.IsZero() || !endedAt.After(archive.StartedAt) {
		return jobs.NewPermanentError(fmt.Errorf("ingest: import_chat archive %s has invalid time window", payload.ArchiveID))
	}

	broadcasterID := strings.TrimSpace(m.cfg.TwitchBroadcasterID)
	if broadcasterID == "" && m.helix != nil {
		if id, rErr := m.resolveBroadcasterID(ctx); rErr == nil {
			broadcasterID = id
		}
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{
			Current: 0,
			Total:   1,
			Pct:     10,
			Message: "Importing chat replay from JustLog",
		})
	}

	manifestKey, chunks, err := m.chatImporter.ImportFromJustLog(
		ctx,
		archive.ID,
		m.cfg.TwitchChannelLogin,
		broadcasterID,
		archive.StartedAt,
		endedAt,
		m.cfg.JustLogBaseURL,
	)
	if err != nil {
		return err
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{
			Current: 1,
			Total:   1,
			Pct:     100,
			Message: fmt.Sprintf("Imported %d chat chunk(s)", chunks),
		})
	}

	m.publishArchiveUpdated(archive.ID, map[string]any{
		"emote_manifest_key": manifestKey,
		"chat_chunk_count":   chunks,
		"reason":             "chat_imported",
	})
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
	if errors.Is(err, db.ErrNotFound) ||
		errors.Is(err, ErrArchiveNotFound) ||
		errors.Is(err, ErrH264Deleted) ||
		errors.Is(err, ErrMissingPDT) ||
		errors.Is(err, ErrInvalidPDT) ||
		errors.Is(err, ErrNoTwitchIdentity) ||
		errors.Is(err, ErrEmptyH264Index) ||
		errors.Is(err, twitch.ErrNo1080pSource) ||
		storage.IsNotFound(err) {
		return jobs.NewPermanentError(err)
	}
	return err
}

func classifyExtractLinksError(err error) error {
	if err == nil || jobs.IsPermanent(err) || jobs.IsTransient(err) {
		return err
	}
	if errors.Is(err, db.ErrNotFound) ||
		errors.Is(err, links.ErrMissingDependency) ||
		errors.Is(err, links.ErrEmptySegmentIndex) ||
		errors.Is(err, links.ErrNoH264Segments) ||
		errors.Is(err, links.ErrArchiveNotFound) ||
		errors.Is(err, links.ErrVisionNotConfigured) ||
		storage.IsNotFound(err) {
		return jobs.NewPermanentError(err)
	}
	return err
}
