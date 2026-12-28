package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// RegisterJobHandlers registers ingest and chat import DAG job handlers on pool.
func (m *Manager) RegisterJobHandlers(pool *jobs.Pool) {
	if pool == nil {
		return
	}

	pool.Handle(jobs.TypeReconcileVOD, m.handleReconcileVODJob)
	pool.Handle(jobs.TypeStitchGaps, m.handleStitchGapsJob)
	pool.Handle(jobs.TypeDownloadVOD, m.handleDownloadVODJob)
	pool.Handle(jobs.TypeSyncVODCatalog, m.handleSyncVODCatalogJob)
	pool.Handle(jobs.TypeImportChat, m.handleImportChatJob)
	pool.Handle(jobs.TypeUnmuteAudio, m.handleUnmuteAudioJob)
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

	// Enforce H.264 pending cap cleanly by parking the job so this worker can run other eligible downloads.
	if payload.MaxPendingH264 > 0 {
		pending, err := m.db.CountPendingH264Archives(ctx)
		if err != nil {
			return fmt.Errorf("ingest: check pending h264 cap: %w", err)
		}
		if pending >= payload.MaxPendingH264 {
			return jobs.NewDeferError(h264CapWaitInterval, fmt.Sprintf("Waiting for H.264 slot (%d/%d pending)", pending, payload.MaxPendingH264))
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

	// Fast-path park for monolithic downloads (native archive_org_ts or broken/truncated HLS VODs
	// previously discovered to fall back to archive_org_ts) when the single-file scratch slot
	// is occupied, avoiding redundant Archive.org metadata/probe calls while parked.
	if (sourceName == ArchiveOrgTSSourceName || m.isKnownSingleFile(cand.CanonicalExternalID())) && m.isSingleFileSlotBusy() {
		return jobs.NewDeferError(singleFileSlotWaitInterval, "Waiting for single-file scratch slot")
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
			if ShouldAcceptEnrichedDuration(cand.DurationMS, cand.SizeBytes, enriched.DurationMS) {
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
	if archive.DurationMS <= 0 && archive.EndedAt != nil && archive.EndedAt.After(archive.StartedAt) {
		endedAt = *archive.EndedAt
	}
	if archive.StartedAt.IsZero() || !endedAt.After(archive.StartedAt) {
		return jobs.NewPermanentError(fmt.Errorf("ingest: import_chat archive %s has invalid time window", payload.ArchiveID))
	}

	// Prefer piecewise segment PDT timeline (populated from authoritative in-band Twitch ID3v2.4 TDEN)
	// so mid-stream disconnect gaps and pre-roll ad slates remain exact.
	var timeline *chat.Timeline
	if m.store != nil {
		segIdxKey := h264SegmentIndexKey(archive.ID)
		if segIdx, sErr := m.store.GetSegmentIndex(ctx, segIdxKey); sErr == nil && segIdx != nil {
			timeline = chat.BuildTimelineFromSegments(segIdx.Segments)
		}
	}
	if !timeline.Valid() {
		timeline = chat.NewLinearTimeline(archive.StartedAt, endedAt)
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

	manifestKey, chunks, err := m.chatImporter.ImportFromJustLogTimeline(
		ctx,
		archive.ID,
		m.cfg.TwitchChannelLogin,
		broadcasterID,
		timeline,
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

func (m *Manager) handleUnmuteAudioJob(ctx context.Context, job *jobs.Job) error {
	var payload UnmuteAudioPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(err)
	}
	if payload.ArchiveID == uuid.Nil {
		return jobs.NewPermanentError(errors.New("ingest: unmute_audio payload missing archive_id"))
	}
	if payload.OnlyIfMuted && m.archiveReader != nil {
		arch, err := m.archiveReader.GetArchiveByID(ctx, payload.ArchiveID)
		if err != nil {
			if errors.Is(err, db.ErrNotFound) {
				return jobs.NewPermanentError(fmt.Errorf("%w: %s: %w", ErrArchiveNotFound, payload.ArchiveID, err))
			}
			return err
		}
		if len(arch.MutedSegments) == 0 {
			if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
				_ = hb(&jobs.JobProgress{
					Current: 1,
					Total:   1,
					Pct:     100,
					Message: "No muted audio",
				})
			}
			return nil
		}
	}
	if m.audioUnmuter == nil {
		return jobs.NewPermanentError(errors.New("ingest: unmute_audio requires audio unmuter"))
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{
			Current: 0,
			Total:   1,
			Pct:     10,
			Message: "Checking Archive.org for unmuted audio",
		})
	}

	res, err := m.audioUnmuter.UnmuteArchive(ctx, payload.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) ||
			errors.Is(err, ErrArchiveNotFound) ||
			errors.Is(err, ErrArchiveNotReadyAV1) {
			return jobs.NewPermanentError(err)
		}
		return err
	}

	msg := "No recoverable muted audio"
	switch res.Status {
	case "patched":
		msg = fmt.Sprintf("Patched %d segment(s), recovered %.0fs (%d window(s) remaining)",
			res.SegmentsPatched, res.RecoveredSeconds, res.RemainingMutedWins)
	case "metadata_updated":
		msg = fmt.Sprintf("Updated muted metadata (%d window(s) remaining)", res.RemainingMutedWins)
	case "skipped":
		if res.RemainingMutedWins > 0 {
			msg = fmt.Sprintf("No unmuted source found (%d window(s) remaining)", res.RemainingMutedWins)
		} else {
			msg = "Already unmuted"
		}
	}

	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{
			Current: 1,
			Total:   1,
			Pct:     100,
			Message: msg,
		})
	}

	if res.Status == "patched" || res.Status == "metadata_updated" {
		m.publishArchiveUpdated(payload.ArchiveID, map[string]any{
			"segments_patched":        res.SegmentsPatched,
			"recovered_seconds":       res.RecoveredSeconds,
			"remaining_muted_windows": res.RemainingMutedWins,
			"reason":                  "audio_unmuted",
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
