package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	defaultBackfillLimit       = 20
	defaultBackfillConcurrency = 8
	backfillSegmentTimeout     = 30 * time.Second
	maxBackfillErrLen          = 1000
	dbBroadcastDedupWindow     = 90 * time.Minute
)

// BackfillOptions configures a modular VOD backfill run against any registered VODSource.
type BackfillOptions struct {
	Source         string                                  // Registered source name (default "twitch")
	ID             string                                  // Optional specific VOD ID or external source identifier
	From           time.Time                               // Optional inclusive UTC lower bound on broadcast StartedAt
	To             time.Time                               // Optional exclusive UTC upper bound on broadcast StartedAt
	Limit          int                                     // Max NEW imports per run (default 20 when ID is empty)
	SortAsc        bool                                    // Process oldest-first instead of newest-first
	DryRun         bool                                    // Plan & deduplicate only without writing DB or MinIO
	MaxPendingH264 int                                     // Stop importing once pending H.264 archives >= cap (0 = disabled)
	OnImported     func(ctx context.Context, id uuid.UUID) // Optional hook invoked immediately after each archive imports
}

// BackfillPlanItem records the outcome or planned action for a single discovered VOD candidate.
type BackfillPlanItem struct {
	SourceName  string    `json:"source_name"`
	ExternalID  string    `json:"external_id"`
	TwitchVODID string    `json:"twitch_vod_id,omitempty"`
	Title       string    `json:"title,omitempty"`
	StartedAt   time.Time `json:"started_at"`
	Action      string    `json:"action"` // "import", "retry", "skip", "failed", "planned"
	Reason      string    `json:"reason,omitempty"`
	ArchiveID   uuid.UUID `json:"archive_id,omitempty"`
	Chapters    int       `json:"chapters,omitempty"`
}

// BackfillReport summarizes the outcome of a VOD backfill run.
type BackfillReport struct {
	Source      string             `json:"source,omitempty"`
	DryRun      bool               `json:"dry_run,omitempty"`
	Checked     int                `json:"checked"`
	Imported    int                `json:"imported"`
	Skipped     int                `json:"skipped"`
	Failed      int                `json:"failed"`
	ImportedIDs []uuid.UUID        `json:"imported_ids"`
	Items       []BackfillPlanItem `json:"items,omitempty"`
}

// Backfill imports past Twitch archive VODs (1080p source MPEG-TS segments, merged muted ranges,
// chapters, and historical VOD chat replay) into MinIO and PostgreSQL.
func (m *Manager) Backfill(ctx context.Context, vodID string, limit int) (BackfillReport, error) {
	return m.BackfillWithProgress(ctx, vodID, limit, nil)
}

// BackfillWithProgress runs a native Twitch backfill while reporting incremental progress.
func (m *Manager) BackfillWithProgress(
	ctx context.Context,
	vodID string,
	limit int,
	progressFn func(current, total int, msg string),
) (BackfillReport, error) {
	return m.BackfillSource(ctx, BackfillOptions{
		Source: TwitchSourceName,
		ID:     vodID,
		Limit:  limit,
	}, progressFn)
}

// BackfillSource discovers, deduplicates, enriches, and imports VODs from any registered VODSource.
func (m *Manager) BackfillSource(
	ctx context.Context,
	opts BackfillOptions,
	progressFn func(current, total int, msg string),
) (BackfillReport, error) {
	if !opts.DryRun {
		if !m.backfillRunning.CompareAndSwap(false, true) {
			return BackfillReport{}, ErrBackfillInProgress
		}
		defer m.backfillRunning.Store(false)
	}

	if m.db == nil {
		return BackfillReport{}, errors.New("ingest: Manager requires non-nil db store")
	}
	if !opts.DryRun && m.store == nil {
		return BackfillReport{}, errors.New("ingest: Manager requires non-nil storage client")
	}

	sourceName := strings.ToLower(strings.TrimSpace(opts.Source))
	if sourceName == "" {
		sourceName = TwitchSourceName
	}
	src, ok := m.sources.Get(sourceName)
	if !ok {
		return BackfillReport{}, fmt.Errorf("%w: %q (available: %s)", ErrUnknownSource, sourceName, strings.Join(m.SourceNames(), ", "))
	}

	reportProgress := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	maxImports := opts.Limit
	if strings.TrimSpace(opts.ID) != "" {
		maxImports = 1
	} else if maxImports <= 0 {
		maxImports = defaultBackfillLimit
	}

	reportProgress(0, 1, fmt.Sprintf("Listing VODs from source %q", sourceName))
	candidates, err := src.List(ctx, SourceListQuery{
		ID:      strings.TrimSpace(opts.ID),
		From:    opts.From,
		To:      opts.To,
		Limit:   0, // scan full window so skipping already-imported rows still imports up to maxImports NEW VODs
		SortAsc: opts.SortAsc,
	})
	if err != nil {
		return BackfillReport{}, err
	}

	broadcasterID := strings.TrimSpace(m.cfg.TwitchBroadcasterID)
	if !opts.DryRun && broadcasterID == "" && m.helix != nil {
		if id, rErr := m.resolveBroadcasterID(ctx); rErr == nil {
			broadcasterID = id
		} else if sourceName == TwitchSourceName {
			return BackfillReport{}, rErr
		}
	}

	report := BackfillReport{
		Source:      sourceName,
		DryRun:      opts.DryRun,
		ImportedIDs: []uuid.UUID{},
		Items:       make([]BackfillPlanItem, 0, len(candidates)),
	}

	for _, cand := range candidates {
		if err := ctx.Err(); err != nil {
			return report, err
		}

		report.Checked++

		// Hydrate title, Twitch VOD ID, and game chapters for external sources before deduping.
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
				if !enriched.StartedAt.IsZero() && (cand.StartedAt.IsZero() || strings.EqualFold(cand.SourceName, ArchiveOrgTSSourceName)) {
					cand.StartedAt = enriched.StartedAt
				}
				if cand.DurationMS <= 0 && enriched.DurationMS > 0 {
					cand.DurationMS = enriched.DurationMS
				}
			}
		}

		retryArchive, skipReason, existingID, dedupErr := m.checkExistingArchive(ctx, cand)
		if dedupErr != nil {
			m.logger.Error("backfill: archive deduplication lookup failed",
				"source", cand.SourceName,
				"external_id", cand.ExternalID,
				"twitch_vod_id", cand.TwitchVODID,
				"err", dedupErr,
			)
			report.Failed++
			report.Items = append(report.Items, BackfillPlanItem{
				SourceName:  cand.SourceName,
				ExternalID:  cand.ExternalID,
				TwitchVODID: cand.TwitchVODID,
				Title:       cand.Title,
				StartedAt:   cand.StartedAt,
				Action:      "failed",
				Reason:      dedupErr.Error(),
			})
			continue
		}
		if skipReason != "" {
			m.logger.Info("backfill: skipping candidate already present in archives",
				"source", cand.SourceName,
				"external_id", cand.ExternalID,
				"twitch_vod_id", cand.TwitchVODID,
				"archive_id", existingID,
				"reason", skipReason,
			)
			report.Skipped++
			report.Items = append(report.Items, BackfillPlanItem{
				SourceName:  cand.SourceName,
				ExternalID:  cand.ExternalID,
				TwitchVODID: cand.TwitchVODID,
				Title:       cand.Title,
				StartedAt:   cand.StartedAt,
				Action:      "skip",
				Reason:      skipReason,
				ArchiveID:   existingID,
			})
			continue
		}

		chapterCount := 0
		if enriched != nil {
			chapterCount = len(enriched.Chapters)
		}

		if opts.DryRun {
			action := "planned"
			if retryArchive != nil {
				action = "retry"
			}
			report.Imported++
			report.Items = append(report.Items, BackfillPlanItem{
				SourceName:  cand.SourceName,
				ExternalID:  cand.ExternalID,
				TwitchVODID: cand.TwitchVODID,
				Title:       cand.Title,
				StartedAt:   cand.StartedAt,
				Action:      action,
				ArchiveID:   existingID,
				Chapters:    chapterCount,
			})
			if report.Imported >= maxImports {
				break
			}
			continue
		}

		if opts.MaxPendingH264 > 0 {
			pending, pErr := m.db.CountPendingH264Archives(ctx)
			if pErr != nil {
				return report, fmt.Errorf("ingest: check pending h264 archive cap: %w", pErr)
			}
			if pending >= opts.MaxPendingH264 {
				m.logger.Info("backfill: pausing run at max pending H.264 archive cap",
					"pending_h264", pending,
					"cap", opts.MaxPendingH264,
					"imported_so_far", report.Imported,
				)
				break
			}
		}

		archiveID, importErr := m.importOneCandidate(ctx, src, broadcasterID, cand, enriched, retryArchive, progressFn)
		if importErr != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			m.logger.Error("backfill: failed to import candidate",
				"source", cand.SourceName,
				"external_id", cand.ExternalID,
				"twitch_vod_id", cand.TwitchVODID,
				"title", cand.Title,
				"err", importErr,
			)
			report.Failed++
			report.Items = append(report.Items, BackfillPlanItem{
				SourceName:  cand.SourceName,
				ExternalID:  cand.ExternalID,
				TwitchVODID: cand.TwitchVODID,
				Title:       cand.Title,
				StartedAt:   cand.StartedAt,
				Action:      "failed",
				Reason:      importErr.Error(),
			})
			continue
		}

		report.Imported++
		report.ImportedIDs = append(report.ImportedIDs, archiveID)
		if opts.OnImported != nil && ctx.Err() == nil {
			opts.OnImported(ctx, archiveID)
		}
		report.Items = append(report.Items, BackfillPlanItem{
			SourceName:  cand.SourceName,
			ExternalID:  cand.ExternalID,
			TwitchVODID: cand.TwitchVODID,
			Title:       cand.Title,
			StartedAt:   cand.StartedAt,
			Action:      "import",
			ArchiveID:   archiveID,
			Chapters:    chapterCount,
		})
		if report.Imported >= maxImports {
			break
		}
	}

	m.logger.Info("backfill run complete",
		"source", sourceName,
		"dry_run", opts.DryRun,
		"checked", report.Checked,
		"imported", report.Imported,
		"skipped", report.Skipped,
		"failed", report.Failed,
	)
	return report, nil
}

func (m *Manager) enrichCandidate(ctx context.Context, cand VODCandidate) *EnrichedMetadata {
	var merged *EnrichedMetadata
	for _, enricher := range m.enrichers {
		if enricher == nil {
			continue
		}
		meta, err := enricher.Enrich(ctx, cand)
		if err != nil {
			if ctx.Err() != nil {
				return merged
			}
			m.logger.Warn("backfill: metadata enricher failed; continuing",
				"enricher", enricher.Name(),
				"source", cand.SourceName,
				"external_id", cand.ExternalID,
				"err", err,
			)
			continue
		}
		if meta == nil {
			continue
		}
		if merged == nil {
			cp := *meta
			merged = &cp
			continue
		}
		if merged.TwitchVODID == "" && meta.TwitchVODID != "" {
			merged.TwitchVODID = meta.TwitchVODID
		}
		if merged.Title == "" && meta.Title != "" {
			merged.Title = meta.Title
		}
		if merged.StartedAt.IsZero() && !meta.StartedAt.IsZero() {
			merged.StartedAt = meta.StartedAt
		}
		if merged.DurationMS <= 0 && meta.DurationMS > 0 {
			merged.DurationMS = meta.DurationMS
		}
		if len(merged.Chapters) == 0 && len(meta.Chapters) > 0 {
			merged.Chapters = meta.Chapters
		}
	}
	return merged
}

func (m *Manager) checkExistingArchive(ctx context.Context, cand VODCandidate) (retry *db.Archive, skipReason string, existingID uuid.UUID, err error) {
	// 1. Exact external_id match (e.g. archive_org_hls:forsen-20261031-150024).
	if extID := cand.CanonicalExternalID(); extID != "" {
		existing, lookupErr := m.db.GetArchiveByExternalID(ctx, extID)
		if lookupErr == nil && existing != nil {
			if existing.Status != db.StatusFailed || existing.HLSH264Key != "" || existing.HLSAV1Key != "" {
				return nil, fmt.Sprintf("already imported (%s)", existing.Status), existing.ID, nil
			}
			return existing, "", existing.ID, nil
		}
		if lookupErr != nil && !errors.Is(lookupErr, db.ErrNotFound) {
			return nil, "", uuid.Nil, lookupErr
		}
	}

	// 2. Exact Twitch VOD ID match.
	if vodID := strings.TrimSpace(cand.TwitchVODID); vodID != "" {
		existing, lookupErr := m.db.GetArchiveByVODID(ctx, vodID)
		if lookupErr == nil && existing != nil {
			if existing.Status != db.StatusFailed || existing.HLSH264Key != "" || existing.HLSAV1Key != "" {
				return nil, fmt.Sprintf("already present by twitch_vod_id (%s)", existing.Status), existing.ID, nil
			}
			return existing, "", existing.ID, nil
		}
		if lookupErr != nil && !errors.Is(lookupErr, db.ErrNotFound) {
			return nil, "", uuid.Nil, lookupErr
		}
	}

	// 3. Exact Twitch stream ID match (live capture not yet linked to VOD ID).
	if streamID := strings.TrimSpace(cand.StreamID); streamID != "" {
		byStream, sErr := m.db.GetArchiveByStreamID(ctx, streamID)
		if sErr == nil && byStream != nil {
			if cand.TwitchVODID != "" && (byStream.TwitchVODID == nil || *byStream.TwitchVODID == "") {
				if linkErr := m.db.UpdateArchiveVODLink(ctx, byStream.ID, cand.TwitchVODID, nil); linkErr != nil {
					m.logger.Warn("backfill: failed to link twitch_vod_id onto existing live archive",
						"archive_id", byStream.ID,
						"twitch_vod_id", cand.TwitchVODID,
						"err", linkErr,
					)
				}
			}
			return nil, "already captured live (stream_id match)", byStream.ID, nil
		}
		if sErr != nil && !errors.Is(sErr, db.ErrNotFound) {
			m.logger.Warn("backfill: lookup archive by stream_id failed",
				"stream_id", streamID,
				"err", sErr,
			)
		}
	}

	// 4. Cross-source broadcast proximity deduplication (±90m around StartedAt) so imports from
	// Archive.org / Twitch / live captures never duplicate the same broadcast.
	if cand.SourceName != TwitchSourceName && !cand.StartedAt.IsZero() {
		near, nErr := m.db.FindArchiveNearStart(ctx, cand.StartedAt, dbBroadcastDedupWindow)
		if nErr == nil && near != nil {
			if near.Status != db.StatusFailed || near.HLSH264Key != "" || near.HLSAV1Key != "" {
				return nil, fmt.Sprintf("already present within 90m (%s at %s)", near.Status, near.StartedAt.UTC().Format("2006-01-02 15:04Z")), near.ID, nil
			}
		} else if nErr != nil && !errors.Is(nErr, db.ErrNotFound) {
			return nil, "", uuid.Nil, nErr
		}
	}

	return nil, "", uuid.Nil, nil
}

func (m *Manager) importOneCandidate(
	ctx context.Context,
	src VODSource,
	broadcasterID string,
	cand VODCandidate,
	enriched *EnrichedMetadata,
	retryArchive *db.Archive,
	progressFn func(current, total int, msg string),
) (uuid.UUID, error) {
	return m.importCandidate(ctx, src, broadcasterID, cand, enriched, retryArchive, uuid.Nil, true, progressFn)
}

func (m *Manager) importCandidate(
	ctx context.Context,
	src VODSource,
	broadcasterID string,
	cand VODCandidate,
	enriched *EnrichedMetadata,
	retryArchive *db.Archive,
	presetArchiveID uuid.UUID,
	includeChat bool,
	progressFn func(current, total int, msg string),
) (uuid.UUID, error) {
	reportProgress := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	label := cand.ExternalID
	if label == "" {
		label = cand.TwitchVODID
	}
	origCanonID := cand.CanonicalExternalID()

	// If this candidate is already known to require the 1-at-a-time single-file scratch slot,
	// acquire the slot BEFORE hitting Archive.org to resolve/probe so concurrent deferred jobs
	// never hammer Archive.org while waiting.
	var releaseScratch func()
	if strings.EqualFold(cand.SourceName, ArchiveOrgTSSourceName) || m.isKnownSingleFile(origCanonID) {
		rel, ok := m.tryAcquireSingleFileSlot()
		if !ok {
			return uuid.Nil, jobs.NewDeferError(singleFileSlotWaitInterval, "Waiting for single-file scratch slot")
		}
		releaseScratch = rel
		defer func() {
			if releaseScratch != nil {
				releaseScratch()
			}
		}()
	}

	m.logger.Info("backfill: starting candidate import",
		"source", cand.SourceName,
		"external_id", cand.ExternalID,
		"twitch_vod_id", cand.TwitchVODID,
		"title", cand.Title,
		"started_at", cand.StartedAt,
	)
	reportProgress(0, 1, fmt.Sprintf("Resolving %s (%s)", label, cand.SourceName))

	resolved, err := src.Resolve(ctx, cand)
	if err != nil {
		if altCand, altRes, ok := m.maybeFallbackArchiveOrgHLS(ctx, cand, enriched, err); ok {
			cand = altCand
			resolved = altRes
			err = nil
		}
	}
	if err != nil {
		if errors.Is(err, twitch.ErrNo1080pSource) || errors.Is(err, ErrResolutionTooSmall) {
			m.logger.Error("backfill: REFUSING source below >=1080p archival invariant",
				"source", cand.SourceName,
				"external_id", cand.ExternalID,
				"err", err,
			)
		}
		if retryArchive != nil {
			m.markArchiveFailed(retryArchive.ID, err)
		}
		return uuid.Nil, err
	}

	cand, resolved = m.maybeUpgradeTruncatedArchiveOrgHLS(ctx, cand, enriched, resolved)
	if len(resolved.MutedSegments) > 0 {
		cand, resolved = m.maybeUpgradeMutedCandidate(ctx, cand, resolved)
	}

	// Acquire the 1-at-a-time monolithic scratch slot BEFORE touching Postgres archives so
	// concurrent single-file jobs park immediately without holding a vod_download worker or
	// leaving empty 'importing' rows behind.
	if resolved.Kind == MediaKindSingleFile {
		if releaseScratch == nil {
			rel, ok := m.tryAcquireSingleFileSlot()
			if !ok {
				m.markKnownSingleFile(origCanonID)
				return uuid.Nil, jobs.NewDeferError(singleFileSlotWaitInterval, "Waiting for single-file scratch slot")
			}
			releaseScratch = rel
			defer func() {
				if releaseScratch != nil {
					releaseScratch()
				}
			}()
		}
	} else {
		if releaseScratch != nil {
			releaseScratch()
			releaseScratch = nil
		}
		m.clearKnownSingleFile(origCanonID)
	}

	// Merge canonical metadata across candidate, resolved payload, and enricher.
	title := strings.TrimSpace(resolved.Title)
	if enriched != nil && strings.TrimSpace(enriched.Title) != "" && (title == "" || title == cand.ExternalID) {
		title = strings.TrimSpace(enriched.Title)
	}
	if title == "" {
		title = strings.TrimSpace(cand.Title)
	}
	if title == "" {
		title = label
	}

	twitchVODID := strings.TrimSpace(resolved.TwitchVODID)
	if twitchVODID == "" {
		twitchVODID = strings.TrimSpace(cand.TwitchVODID)
	}
	if twitchVODID == "" && enriched != nil {
		twitchVODID = strings.TrimSpace(enriched.TwitchVODID)
	}

	startedAt := resolved.StartedAt.UTC()
	if startedAt.IsZero() {
		startedAt = cand.StartedAt.UTC()
	}
	if startedAt.IsZero() && enriched != nil && !enriched.StartedAt.IsZero() {
		startedAt = enriched.StartedAt.UTC()
	}
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}

	// If in-band ID3 TDEN revealed a significantly different start time than the coarse
	// filename (e.g. uploader clock skew on a reconnect tail fragment), re-check proximity
	// dedup before creating an archive row or downloading media — including for empty
	// pre-created DAG backfill stubs so duplicate tail fragments are never imported.
	isFreshOrEmptyStub := retryArchive == nil || (retryArchive.HLSH264Key == "" && retryArchive.HLSAV1Key == "")
	if isFreshOrEmptyStub && cand.SourceName != TwitchSourceName && !cand.StartedAt.IsZero() &&
		abs64(startedAt.Sub(cand.StartedAt.UTC()).Milliseconds()) > int64(2*time.Minute/time.Millisecond) {
		if near, nErr := m.db.FindArchiveNearStart(ctx, startedAt, dbBroadcastDedupWindow); nErr == nil && near != nil {
			selfID := uuid.Nil
			if retryArchive != nil {
				selfID = retryArchive.ID
			}
			if near.ID != selfID && (near.Status != db.StatusFailed || near.HLSH264Key != "" || near.HLSAV1Key != "") {
				if retryArchive != nil {
					_, _ = m.db.DeleteEmptyImportingArchive(ctx, retryArchive.ID)
				}
				return uuid.Nil, jobs.NewPermanentError(fmt.Errorf("ingest: resolved ID3 start time %s overlaps existing archive %s (%s)",
					startedAt.Format(time.RFC3339), near.ID, near.Status))
			}
		}
	}

	chapters := resolved.Chapters
	if len(chapters) == 0 && enriched != nil && len(enriched.Chapters) > 0 {
		chapters = enriched.Chapters
	}

	archiveSource := cand.ArchiveSource
	if archiveSource == "" {
		if cand.SourceName == TwitchSourceName {
			archiveSource = db.SourceVODBackfill
		} else {
			archiveSource = db.SourceExternalImport
		}
	}

	initWidth := resolved.Width
	initHeight := resolved.Height
	if initWidth < minSourceWidth {
		initWidth = 1920
	}
	if initHeight < 1080 {
		initHeight = 1080
	}
	initFPS := sanitizeFPS(resolved.FPS)

	var extIDPtr *string
	if canon := cand.CanonicalExternalID(); canon != "" {
		extIDPtr = &canon
	}
	var vodIDPtr *string
	if twitchVODID != "" {
		vodIDPtr = &twitchVODID
	}

	var archive *db.Archive
	if retryArchive != nil {
		archive = retryArchive
		if twitchVODID != "" {
			if linkErr := m.db.UpdateArchiveVODLink(ctx, archive.ID, twitchVODID, resolved.MutedSegments); linkErr != nil {
				m.logger.Warn("backfill: update archive VOD link on retry failed",
					"archive_id", archive.ID,
					"twitch_vod_id", twitchVODID,
					"err", linkErr,
				)
			}
		}
		if metaErr := m.db.UpdateArchiveMetadata(ctx, archive.ID, title, cand.SourceName, extIDPtr, cand.SourceURL, initWidth, initHeight, initFPS, startedAt, resolved.MutedSegments); metaErr != nil {
			return uuid.Nil, fmt.Errorf("ingest: update archive metadata on retry for %s: %w", archive.ID, metaErr)
		}
		if impErr := m.db.MarkArchiveImporting(ctx, archive.ID); impErr != nil {
			m.logger.Warn("backfill: mark archive importing on retry failed",
				"archive_id", archive.ID,
				"err", impErr,
			)
		}
	} else {
		created, cErr := m.db.CreateArchive(ctx, db.CreateArchiveParams{
			ID:             presetArchiveID,
			TwitchVODID:    vodIDPtr,
			ExternalSource: cand.SourceName,
			ExternalID:     extIDPtr,
			ExternalURL:    cand.SourceURL,
			Source:         archiveSource,
			Status:         db.StatusImporting,
			ActiveCodec:    db.CodecH264,
			Title:          title,
			Width:          initWidth,
			Height:         initHeight,
			FPS:            initFPS,
			StartedAt:      startedAt,
			MutedSegments:  resolved.MutedSegments,
		})
		if cErr != nil {
			return uuid.Nil, fmt.Errorf("ingest: create archive row for %s: %w", label, cErr)
		}
		archive = created
	}

	failArchive := func(cause error) (uuid.UUID, error) {
		m.markArchiveFailed(archive.ID, cause)
		return uuid.Nil, cause
	}

	var (
		entries    []mediautil.SegmentEntry
		cursorMS   int64
		totalBytes int64
		width      = initWidth
		height     = initHeight
		fps        = initFPS
	)

	switch resolved.Kind {
	case MediaKindHLS:
		if len(resolved.Segments) == 0 {
			return failArchive(fmt.Errorf("ingest: resolved HLS VOD %s has 0 segments", label))
		}
		segClient := resolved.HTTPClient
		if segClient == nil {
			segClient = m.httpClient
		}
		reportProgress(0, len(resolved.Segments), fmt.Sprintf("Downloading %s segments (0/%d)", label, len(resolved.Segments)))
		segBytes, segID3, dlErr := m.downloadSegmentsToMinIO(
			ctx,
			archive.ID,
			segClient,
			resolved.Segments,
			resolved.DownloadConcurrency,
			resolved.SegmentTimeout,
			retryArchive != nil,
			func(done, total int) {
				reportProgress(done, total, fmt.Sprintf("Downloading %s segments (%d/%d)", label, done, total))
			},
		)
		if dlErr != nil {
			return failArchive(fmt.Errorf("ingest: download %s segments: %w", label, dlErr))
		}

		entries = make([]mediautil.SegmentEntry, len(resolved.Segments))
		var firstAuthStart time.Time
		for i, seg := range resolved.Segments {
			durMS := max(int64(0), seg.DurationMS)
			pdtStr := ""
			if i < len(segID3) && !segID3[i].IsAd {
				if wt := segID3[i].WallTime(); !wt.IsZero() {
					pdtStr = wt.Format(time.RFC3339Nano)
					if firstAuthStart.IsZero() {
						firstAuthStart = wt.Add(-time.Duration(cursorMS) * time.Millisecond)
					}
				}
			}
			if pdtStr == "" && !seg.ProgramDate.IsZero() {
				pdtStr = seg.ProgramDate.UTC().Format(time.RFC3339Nano)
			}
			muted := seg.Muted || overlapsMutedRange(cursorMS, cursorMS+durMS, resolved.MutedSegments)
			entries[i] = mediautil.SegmentEntry{
				Seq:           i,
				Key:           h264SegmentKey(archive.ID, i),
				StartMS:       cursorMS,
				DurationMS:    durMS,
				Bytes:         segBytes[i],
				Discontinuity: seg.Discontinuity,
				Muted:         muted,
				PDT:           pdtStr,
			}
			cursorMS += durMS
			totalBytes += segBytes[i]
		}
		if !firstAuthStart.IsZero() {
			startedAt = firstAuthStart.UTC()
		}

	case MediaKindSingleFile:
		sfRes, sfErr := m.ingestSingleFileToMinIO(ctx, archive.ID, resolved, startedAt, reportProgress)
		// Monolithic scratch dir is removed on ingestSingleFileToMinIO return; free the 1-at-a-time
		// scratch slot immediately so subsequent chapter/chat network I/O never blocks other downloads.
		if releaseScratch != nil {
			releaseScratch()
			releaseScratch = nil
		}
		if sfErr != nil {
			return failArchive(sfErr)
		}
		entries = sfRes.Entries
		cursorMS = sfRes.TotalDurationMS
		totalBytes = sfRes.TotalBytes
		width = sfRes.Width
		height = sfRes.Height
		fps = sfRes.FPS
		if !sfRes.AuthoritativeStartedAt.IsZero() {
			startedAt = sfRes.AuthoritativeStartedAt.UTC()
		}
		// Update archive row with real ffprobe-verified dimensions, FPS, and authoritative ID3 started_at.
		if err := m.db.UpdateArchiveMetadata(ctx, archive.ID, title, cand.SourceName, extIDPtr, cand.SourceURL, width, height, fps, startedAt, resolved.MutedSegments); err != nil {
			return failArchive(fmt.Errorf("ingest: update probed metadata for %s: %w", archive.ID, err))
		}

	default:
		return failArchive(fmt.Errorf("%w: %q", ErrUnsupportedMedia, resolved.Kind))
	}

	segIdx := &mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       archive.ID.String(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           width,
		Height:          height,
		FPS:             fps,
		TotalDurationMS: cursorMS,
		Segments:        entries,
	}

	hlsKey := h264PlaylistKey(archive.ID)
	segIdxKey := h264SegmentIndexKey(archive.ID)

	m3u8 := RenderHLSPlaylist(segIdx, true)
	if err := m.store.PutBytes(ctx, hlsKey, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return failArchive(fmt.Errorf("ingest: upload %s playlist: %w", label, err))
	}
	if err := m.store.PutSegmentIndex(ctx, segIdxKey, segIdx); err != nil {
		return failArchive(fmt.Errorf("ingest: upload %s segments.json: %w", label, err))
	}

	reportProgress(len(entries), len(entries), fmt.Sprintf("Persisting chapters for %s", label))
	if err := m.importChapterSpecs(ctx, archive.ID, title, chapters, cursorMS, startedAt, true); err != nil {
		if ctx.Err() != nil {
			return failArchive(ctx.Err())
		}
		m.logger.Warn("backfill: chapter persistence failed; continuing",
			"archive_id", archive.ID,
			"external_id", cand.ExternalID,
			"err", err,
		)
	} else if isPlaceholderArchiveTitle(archive) {
		if persisted, cErr := m.db.ListChapters(ctx, archive.ID); cErr == nil && db.HasChapterGameData(persisted) {
			for _, ch := range persisted {
				if realTitle := strings.TrimSpace(ch.Title); realTitle != "" && realTitle != archive.Title {
					if tErr := m.db.UpdateArchiveTitle(ctx, archive.ID, realTitle); tErr == nil {
						archive.Title = realTitle
					}
					break
				}
			}
		}
	}

	endedAt := startedAt.Add(time.Duration(cursorMS) * time.Millisecond)
	chatTL := chat.BuildTimelineFromSegments(entries)
	if !chatTL.Valid() {
		chatTL = chat.NewLinearTimeline(startedAt, endedAt)
	}
	chatChunks := 0
	if includeChat {
		reportProgress(len(entries), len(entries), fmt.Sprintf("Importing JustLog chat for %s", label))
		importer := m.chatImporter
		if importer == nil {
			importer = chat.NewVODImporter(m.cfg, m.db, m.store, m.emoteMirror, m.logger)
		}
		if _, chunks, chatErr := importer.ImportFromJustLogTimeline(ctx, archive.ID, m.cfg.TwitchChannelLogin, broadcasterID, chatTL, m.cfg.JustLogBaseURL); chatErr != nil {
			if ctx.Err() != nil {
				return failArchive(ctx.Err())
			}
			m.logger.Warn("backfill: JustLog VOD chat import failed; finalizing video without chat replay",
				"archive_id", archive.ID,
				"external_id", cand.ExternalID,
				"justlog_url", m.cfg.JustLogBaseURL,
				"err", chatErr,
			)
		} else {
			chatChunks = chunks
		}
	}

	if err := m.db.FinalizeRecording(ctx, db.FinalizeRecordingParams{
		ArchiveID:       archive.ID,
		StartedAt:       startedAt,
		EndedAt:         endedAt,
		DurationMS:      cursorMS,
		SourceSizeBytes: totalBytes,
		HLSH264Key:      hlsKey,
		SegmentIndexKey: segIdxKey,
		ChatChunkCount:  chatChunks,
	}); err != nil {
		return failArchive(fmt.Errorf("ingest: finalize backfilled archive %s: %w", archive.ID, err))
	}

	m.logger.Info("backfill: completed candidate import",
		"archive_id", archive.ID,
		"source", cand.SourceName,
		"external_id", cand.ExternalID,
		"twitch_vod_id", twitchVODID,
		"segments", len(entries),
		"duration_ms", cursorMS,
		"source_size_bytes", totalBytes,
		"chat_chunks", chatChunks,
		"chapters", len(chapters),
	)

	m.publishArchiveUpdated(archive.ID, map[string]any{
		"status":          db.StatusRecorded,
		"twitch_vod_id":   twitchVODID,
		"external_source": cand.SourceName,
		"duration_ms":     cursorMS,
		"reason":          "vod_backfilled",
	})

	m.clearKnownSingleFile(origCanonID)
	return archive.ID, nil
}

func (m *Manager) downloadSegmentsToMinIO(
	ctx context.Context,
	archiveID uuid.UUID,
	client *http.Client,
	segments []MediaSegment,
	concurrencyOverride int,
	attemptTimeout time.Duration,
	resumeExisting bool,
	onProgress func(done, total int),
) ([]int64, []mediautil.TwitchID3Tag, error) {
	if client == nil {
		client = m.httpClient
	}
	concurrency := concurrencyOverride
	if concurrency <= 0 {
		concurrency = m.cfg.BackfillConcurrency
	}
	if concurrency <= 0 {
		concurrency = defaultBackfillConcurrency
	}
	if concurrency > len(segments) {
		concurrency = len(segments)
	}
	if attemptTimeout <= 0 {
		attemptTimeout = backfillSegmentTimeout
	}
	maxAttempts := segmentDownloadAttempts
	if attemptTimeout > backfillSegmentTimeout {
		maxAttempts = 5
	}

	type segJob struct {
		index int
		urls  []string
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	selector := newMirrorSelector()
	jobsCh := make(chan segJob, concurrency*2)
	segBytes := make([]int64, len(segments))
	segID3 := make([]mediautil.TwitchID3Tag, len(segments))

	var (
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
		doneCnt  atomic.Int64
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobsCh {
				if workCtx.Err() != nil {
					return
				}

				key := h264SegmentKey(archiveID, job.index)
				if resumeExisting {
					headCtx, cancelHead := context.WithTimeout(workCtx, 10*time.Second)
					info, headErr := m.store.Head(headCtx, key)
					cancelHead()
					if headErr == nil && info.Size > 0 {
						segBytes[job.index] = info.Size
						done := int(doneCnt.Add(1))
						if onProgress != nil {
							onProgress(done, len(segments))
						}
						continue
					}
				}

				dlStart := time.Now()
				data, err := downloadSegmentFromMirrorsAdaptive(workCtx, client, selector, job.urls, maxSegmentBytes, maxAttempts, attemptTimeout)
				metrics.IngestSegmentFetchDurationSeconds.WithLabelValues("backfill").Observe(time.Since(dlStart).Seconds())
				if err != nil {
					metrics.IngestSegmentsTotal.WithLabelValues("backfill", "download_error").Inc()
					recordErr(fmt.Errorf("segment %d (%s): %w", job.index, job.urls[0], err))
					return
				}
				if tag, ok := mediautil.ExtractFirstTwitchID3(data); ok {
					segID3[job.index] = tag
				}

				upCtx, cancelUp := context.WithTimeout(workCtx, backfillSegmentTimeout)
				err = putBytesWithRetry(upCtx, m.store, key, data, "video/mp2t")
				cancelUp()
				if err != nil {
					metrics.IngestSegmentsTotal.WithLabelValues("backfill", "upload_error").Inc()
					recordErr(fmt.Errorf("upload segment %d (%s): %w", job.index, key, err))
					return
				}
				metrics.IngestSegmentsTotal.WithLabelValues("backfill", "ok").Inc()
				metrics.IngestBytesTotal.WithLabelValues("backfill").Add(float64(len(data)))

				segBytes[job.index] = int64(len(data))
				done := int(doneCnt.Add(1))
				if onProgress != nil {
					onProgress(done, len(segments))
				}
			}
		}()
	}

enqueueLoop:
	for i, seg := range segments {
		select {
		case <-workCtx.Done():
			break enqueueLoop
		case jobsCh <- segJob{index: i, urls: seg.allURLs()}:
		}
	}
	close(jobsCh)
	wg.Wait()

	if firstErr != nil {
		return nil, nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return segBytes, segID3, nil
}

func (m *Manager) importVODChapters(ctx context.Context, archiveID uuid.UUID, video twitch.Video, totalDurationMS int64) error {
	var specs []ChapterSpec
	gqlFailed := false
	if m.gql != nil {
		vodChapters, err := m.gql.GetVODChapters(ctx, video.ID)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			gqlFailed = true
			m.logger.Warn("backfill: GQL GetVODChapters failed; using single fallback chapter",
				"archive_id", archiveID,
				"twitch_vod_id", video.ID,
				"err", err,
			)
		} else {
			specs = make([]ChapterSpec, 0, len(vodChapters))
			for _, ch := range vodChapters {
				specs = append(specs, ChapterSpec{
					OffsetMS:   ch.OffsetMS,
					DurationMS: ch.DurationMS,
					GameID:     strings.TrimSpace(ch.GameID),
					GameName:   strings.TrimSpace(ch.GameName),
					Title:      strings.TrimSpace(ch.Description),
					BoxArtURL:  strings.TrimSpace(ch.BoxArtURL),
				})
			}
		}
	}
	return m.importChapterSpecs(ctx, archiveID, video.Title, specs, totalDurationMS, video.CreatedAt, !gqlFailed)
}

func (m *Manager) importChapterSpecs(
	ctx context.Context,
	archiveID uuid.UUID,
	defaultTitle string,
	specs []ChapterSpec,
	totalDurationMS int64,
	startedAt time.Time,
	allowExternalFallback bool,
) error {
	if allowExternalFallback && len(specs) == 0 && !startedAt.IsZero() && totalDurationMS > 0 {
		ttSpecs, ttErr := m.fetchTwitchTrackerChapterSpecs(ctx, startedAt, totalDurationMS, defaultTitle)
		if ttErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			m.logger.Warn("ingest: twitchtracker chapter fallback failed; using single fallback chapter",
				"archive_id", archiveID,
				"started_at", startedAt.UTC(),
				"err", ttErr,
			)
		} else if len(ttSpecs) > 0 {
			specs = ttSpecs
		}
	}
	if len(specs) == 0 {
		fallback := []db.ArchiveChapter{
			{
				ArchiveID:  archiveID,
				OffsetMS:   0,
				DurationMS: totalDurationMS,
				Title:      defaultTitle,
			},
		}
		return m.db.ReplaceArchiveChapters(ctx, archiveID, fallback)
	}

	// Cache all referenced games in PostgreSQL via Helix GetGames when available.
	gameIDs := make([]string, 0, len(specs))
	seenGameID := make(map[string]struct{}, len(specs))
	for _, ch := range specs {
		id := strings.TrimSpace(ch.GameID)
		if id == "" {
			continue
		}
		if _, dup := seenGameID[id]; dup {
			continue
		}
		seenGameID[id] = struct{}{}
		gameIDs = append(gameIDs, id)
	}
	gameMap := make(map[string]twitch.Game)
	if len(gameIDs) > 0 && m.helix != nil {
		if games, gErr := m.helix.GetGames(ctx, gameIDs); gErr == nil {
			for _, g := range games {
				gameMap[g.ID] = g
				_ = m.db.UpsertGame(ctx, db.Game{
					GameID:    g.ID,
					Name:      g.Name,
					BoxArtURL: g.BoxArtURL,
					IGDBID:    g.IGDBID,
				})
			}
		} else if ctx.Err() == nil {
			m.logger.Warn("backfill: helix GetGames failed while caching chapters",
				"archive_id", archiveID,
				"err", gErr,
			)
		}
	}

	sortedSpecs := make([]ChapterSpec, len(specs))
	copy(sortedSpecs, specs)
	sort.SliceStable(sortedSpecs, func(i, j int) bool {
		return sortedSpecs[i].OffsetMS < sortedSpecs[j].OffsetMS
	})

	chapters := make([]db.ArchiveChapter, 0, len(sortedSpecs))
	for _, ch := range sortedSpecs {
		offsetMS := max(int64(0), ch.OffsetMS)
		gameID := strings.TrimSpace(ch.GameID)
		gameName := strings.TrimSpace(ch.GameName)
		boxArt := strings.TrimSpace(ch.BoxArtURL)
		if g, ok := gameMap[gameID]; ok {
			if gameName == "" {
				gameName = g.Name
			}
			if g.BoxArtURL != "" {
				boxArt = g.BoxArtURL
			}
		} else if gameID != "" && gameName != "" {
			// Persist game metadata directly from external chapter metadata when Helix wasn't queried.
			_ = m.db.UpsertGame(ctx, db.Game{
				GameID:    gameID,
				Name:      gameName,
				BoxArtURL: boxArt,
			})
		}

		title := strings.TrimSpace(ch.Title)
		if title == "" {
			title = defaultTitle
		}
		durMS := max(int64(0), ch.DurationMS)

		if n := len(chapters); n > 0 && chapters[n-1].OffsetMS == offsetMS {
			chapters[n-1].GameID = gameID
			chapters[n-1].GameName = gameName
			chapters[n-1].Title = title
			chapters[n-1].BoxArtURL = boxArt
			if durMS > 0 {
				chapters[n-1].DurationMS = durMS
			}
			continue
		}

		chapters = append(chapters, db.ArchiveChapter{
			ArchiveID:  archiveID,
			OffsetMS:   offsetMS,
			DurationMS: durMS,
			GameID:     gameID,
			GameName:   gameName,
			Title:      title,
			BoxArtURL:  boxArt,
		})
	}

	for i := range chapters {
		if chapters[i].DurationMS > 0 {
			continue
		}
		var endMS int64
		if i+1 < len(chapters) {
			endMS = chapters[i+1].OffsetMS
		} else {
			endMS = totalDurationMS
		}
		if endMS > chapters[i].OffsetMS {
			chapters[i].DurationMS = endMS - chapters[i].OffsetMS
		}
	}

	return m.db.ReplaceArchiveChapters(ctx, archiveID, chapters)
}

func (m *Manager) fetchTwitchTrackerChapterSpecs(
	ctx context.Context,
	startedAt time.Time,
	durationMS int64,
	defaultTitle string,
) ([]ChapterSpec, error) {
	if m.chapterFetcher == nil {
		return nil, nil
	}
	chapters, err := m.chapterFetcher.FetchChaptersForArchive(
		ctx,
		m.cfg.TwitchChannelLogin,
		startedAt,
		durationMS,
		defaultTitle,
	)
	if err != nil {
		return nil, err
	}
	if len(chapters) == 0 {
		return nil, nil
	}
	specs := make([]ChapterSpec, 0, len(chapters))
	for _, ch := range chapters {
		specs = append(specs, ChapterSpec{
			OffsetMS:   ch.OffsetMS,
			DurationMS: ch.DurationMS,
			GameID:     strings.TrimSpace(ch.GameID),
			GameName:   strings.TrimSpace(ch.GameName),
			Title:      strings.TrimSpace(ch.Title),
		})
	}
	return specs, nil
}

func totalMutedDurationMS(segs []db.MutedSegment) int64 {
	var total int64
	for _, s := range segs {
		if s.DurationMS > 0 {
			total += s.DurationMS
		}
	}
	return total
}

// maybeUpgradeMutedCandidate checks higher-completeness unmuted archive sources when the
// primary resolved VOD still contains muted segments:
//   - twitch (muted) -> tries archive_org_hls first (if fewer muted ms), then archive_org_ts
//   - archive_org_hls (unrecoverable muted) -> tries archive_org_ts (@forsenarchive)
//
// Preserves primary title, Twitch VOD ID, and chapters while refusing short/partial matches
// (<90% of reference duration) so a full broadcast is never downgraded to a reconnect fragment.
func (m *Manager) maybeUpgradeMutedCandidate(
	ctx context.Context,
	cand VODCandidate,
	resolved *ResolvedVOD,
) (VODCandidate, *ResolvedVOD) {
	if resolved == nil || len(resolved.MutedSegments) == 0 || m.sources == nil {
		return cand, resolved
	}
	refStart := resolved.StartedAt.UTC()
	if refStart.IsZero() {
		refStart = cand.StartedAt.UTC()
	}
	if refStart.IsZero() {
		return cand, resolved
	}
	refDurMS := resolved.DurationMS
	if refDurMS <= 0 {
		refDurMS = cand.DurationMS
	}
	curMutedMS := totalMutedDurationMS(resolved.MutedSegments)
	if curMutedMS <= 0 {
		return cand, resolved
	}

	mergePreservedMeta := func(base *ResolvedVOD, alt *ResolvedVOD) {
		if strings.TrimSpace(alt.Title) == "" {
			alt.Title = base.Title
		}
		if strings.TrimSpace(alt.TwitchVODID) == "" {
			alt.TwitchVODID = base.TwitchVODID
		}
		if len(alt.Chapters) == 0 {
			alt.Chapters = base.Chapters
		}
	}

	// 1. If primary is Twitch, try archive_org_hls first (pre-segmented HLS, fast ingest).
	if strings.EqualFold(cand.SourceName, TwitchSourceName) {
		if hlsSrc, ok := m.sources.Get(ArchiveOrgHLSSourceName); ok {
			list, err := hlsSrc.List(ctx, SourceListQuery{
				From: refStart.Add(-90 * time.Minute),
				To:   refStart.Add(90 * time.Minute),
			})
			if err == nil {
				for _, altCand := range list {
					if abs64(altCand.StartedAt.Sub(refStart).Milliseconds()) > int64(20*time.Minute/time.Millisecond) {
						continue
					}
					altRes, rErr := hlsSrc.Resolve(ctx, altCand)
					if rErr != nil {
						continue
					}
					if refDurMS > 0 && altRes.DurationMS > 0 && altRes.DurationMS*100 < refDurMS*90 {
						continue
					}
					altMutedMS := totalMutedDurationMS(altRes.MutedSegments)
					if altMutedMS < curMutedMS {
						mergePreservedMeta(resolved, altRes)
						m.logger.Info("backfill: upgrading muted VOD to archive_org_hls",
							"from_source", cand.SourceName,
							"to_external_id", altCand.ExternalID,
							"muted_before_s", curMutedMS/1000,
							"muted_after_s", altMutedMS/1000,
						)
						cand.SourceName = ArchiveOrgHLSSourceName
						cand.ArchiveSource = db.SourceExternalImport
						cand.ExternalID = altCand.ExternalID
						cand.SourceURL = altCand.SourceURL
						resolved = altRes
						curMutedMS = altMutedMS
						break
					}
				}
			}
		}
	}

	if curMutedMS <= 0 {
		return cand, resolved
	}

	// 2. If muted segments still remain (e.g. archive_org_hls had unrecoverable -muted.ts),
	// try archive_org_ts (@forsenarchive live monolithic capture) when it covers >=90% of the stream.
	if !strings.EqualFold(cand.SourceName, ArchiveOrgTSSourceName) {
		if altCand, altRes, ok := m.findArchiveOrgTSReplacement(ctx, cand, refStart, refDurMS); ok {
			mergePreservedMeta(resolved, altRes)
			m.logger.Info("backfill: upgrading muted VOD to unmuted archive_org_ts",
				"from_source", cand.SourceName,
				"from_external_id", cand.ExternalID,
				"to_external_id", altCand.ExternalID,
				"avoided_muted_s", curMutedMS/1000,
			)
			return altCand, altRes
		}
	}

	return cand, resolved
}

func (m *Manager) markArchiveFailed(archiveID uuid.UUID, cause error) {
	if archiveID == uuid.Nil || cause == nil || errors.Is(cause, context.Canceled) {
		return
	}
	failer := m.archiveFailer
	if failer == nil && m.db != nil {
		failer = m.db
	}
	if failer == nil {
		return
	}
	msg := cause.Error()
	if len(msg) > maxBackfillErrLen {
		msg = msg[:maxBackfillErrLen]
	}
	markCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := failer.MarkArchiveFailed(markCtx, archiveID, msg); err != nil {
		m.logger.Warn("backfill: mark archive failed error",
			"archive_id", archiveID,
			"err", err,
		)
		return
	}
	m.publishArchiveUpdated(archiveID, map[string]any{
		"status": db.StatusFailed,
		"reason": "download_failed",
	})
}

// maybeFallbackArchiveOrgHLS recovers when an archive_org_hls item is missing its
// .m3u8 playlist (e.g. an incomplete @internetchonker upload) by checking archive_org_ts
// (@forsenarchive) for a complete >=90% recording of the same broadcast.
func (m *Manager) maybeFallbackArchiveOrgHLS(
	ctx context.Context,
	cand VODCandidate,
	enriched *EnrichedMetadata,
	resolveErr error,
) (VODCandidate, *ResolvedVOD, bool) {
	if !strings.EqualFold(cand.SourceName, ArchiveOrgHLSSourceName) || !errors.Is(resolveErr, ErrSourceNotFound) {
		return cand, nil, false
	}
	refStart := cand.StartedAt.UTC()
	if refStart.IsZero() && enriched != nil {
		refStart = enriched.StartedAt.UTC()
	}
	refDurMS := cand.DurationMS
	if enriched != nil && enriched.DurationMS > refDurMS {
		refDurMS = enriched.DurationMS
	}
	altCand, altRes, ok := m.findArchiveOrgTSReplacement(ctx, cand, refStart, refDurMS)
	if !ok {
		return cand, nil, false
	}
	m.logger.Info("backfill: falling back from broken archive_org_hls to archive_org_ts",
		"from_external_id", cand.ExternalID,
		"to_external_id", altCand.ExternalID,
		"resolve_err", resolveErr,
	)
	return altCand, altRes, true
}

// maybeUpgradeTruncatedArchiveOrgHLS upgrades a truncated archive_org_hls upload
// (<90% of expected broadcast duration) to a complete archive_org_ts recording when available.
func (m *Manager) maybeUpgradeTruncatedArchiveOrgHLS(
	ctx context.Context,
	cand VODCandidate,
	enriched *EnrichedMetadata,
	resolved *ResolvedVOD,
) (VODCandidate, *ResolvedVOD) {
	if resolved == nil || !strings.EqualFold(cand.SourceName, ArchiveOrgHLSSourceName) {
		return cand, resolved
	}
	expectedDurMS := cand.DurationMS
	if enriched != nil && enriched.DurationMS > expectedDurMS {
		expectedDurMS = enriched.DurationMS
	}
	if expectedDurMS <= 0 || resolved.DurationMS <= 0 || resolved.DurationMS*100 >= expectedDurMS*90 {
		return cand, resolved
	}
	refStart := resolved.StartedAt.UTC()
	if refStart.IsZero() {
		refStart = cand.StartedAt.UTC()
	}
	altCand, altRes, ok := m.findArchiveOrgTSReplacement(ctx, cand, refStart, expectedDurMS)
	if !ok {
		return cand, resolved
	}
	if strings.TrimSpace(altRes.Title) == "" {
		altRes.Title = resolved.Title
	}
	if strings.TrimSpace(altRes.TwitchVODID) == "" {
		altRes.TwitchVODID = resolved.TwitchVODID
	}
	if len(altRes.Chapters) == 0 {
		altRes.Chapters = resolved.Chapters
	}
	m.logger.Info("backfill: upgrading truncated archive_org_hls to archive_org_ts",
		"from_external_id", cand.ExternalID,
		"hls_duration_s", resolved.DurationMS/1000,
		"expected_duration_s", expectedDurMS/1000,
		"to_external_id", altCand.ExternalID,
		"ts_duration_s", altRes.DurationMS/1000,
	)
	return altCand, altRes
}

func (m *Manager) findArchiveOrgTSReplacement(
	ctx context.Context,
	cand VODCandidate,
	refStart time.Time,
	refDurMS int64,
) (VODCandidate, *ResolvedVOD, bool) {
	if m.sources == nil || refStart.IsZero() {
		return cand, nil, false
	}
	tsSrc, ok := m.sources.Get(ArchiveOrgTSSourceName)
	if !ok {
		return cand, nil, false
	}
	matcher, ok := tsSrc.(unmuteTSMatcher)
	if !ok {
		return cand, nil, false
	}
	items, err := matcher.FindMatchingItems(ctx, refStart, refDurMS)
	if err != nil || len(items) == 0 {
		return cand, nil, false
	}

	matching := make([]ArchiveOrgTSItem, 0, len(items))
	for _, item := range items {
		if abs64(item.StartedAt.Sub(refStart).Milliseconds()) > int64(20*time.Minute/time.Millisecond) {
			continue
		}
		if refDurMS > 0 && (item.DurationMS <= 0 || item.DurationMS*100 < refDurMS*90) {
			continue
		}
		matching = append(matching, item)
	}
	sort.SliceStable(matching, func(i, j int) bool {
		if matching[i].DurationMS != matching[j].DurationMS {
			return matching[i].DurationMS > matching[j].DurationMS
		}
		return matching[i].SizeBytes > matching[j].SizeBytes
	})

	for _, item := range matching {
		altCand := VODCandidate{
			SourceName:    ArchiveOrgTSSourceName,
			ArchiveSource: db.SourceExternalImport,
			ExternalID:    item.Identifier,
			TwitchVODID:   cand.TwitchVODID,
			Title:         cand.Title,
			StartedAt:     item.StartedAt,
			DurationMS:    item.DurationMS,
			SizeBytes:     item.SizeBytes,
			SourceURL:     item.SourceURL,
		}
		altRes, rErr := tsSrc.Resolve(ctx, altCand)
		if rErr != nil {
			continue
		}
		return altCand, altRes, true
	}
	return cand, nil, false
}
