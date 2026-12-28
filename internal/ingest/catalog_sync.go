package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const catalogEnrichConcurrency = 4

// SyncCatalogOptions configures a VOD source catalog discovery & metadata sync run.
type SyncCatalogOptions struct {
	Source string    // Registered source name (default "archive_org")
	From   time.Time // Optional inclusive UTC start filter
	To     time.Time // Optional exclusive UTC end filter
}

// SyncCatalogReport summarizes the outcome of a SyncVODCatalog run.
type SyncCatalogReport struct {
	Source     string `json:"source"`
	Discovered int    `json:"discovered"`
	Enriched   int    `json:"enriched"`
	Reused     int    `json:"reused"`
	Upserted   int    `json:"upserted"`
	Reconciled int    `json:"reconciled"`
}

// SyncVODCatalog lists downloadable VODs from opts.Source, incrementally hydrates missing
// metadata (titles, Twitch VOD IDs, chapter counts) via registered MetadataEnrichers, and
// upserts the date-sorted VOD map into PostgreSQL's vod_catalog table.
func (m *Manager) SyncVODCatalog(
	ctx context.Context,
	opts SyncCatalogOptions,
	progressFn func(current, total int, msg string),
) (*SyncCatalogReport, error) {
	if m.db == nil {
		return nil, errors.New("ingest: Manager requires non-nil db store for catalog sync")
	}

	sourceName := strings.ToLower(strings.TrimSpace(opts.Source))
	if sourceName == "" {
		sourceName = ArchiveOrgCompositeSourceName
	}
	src, ok := m.sources.Get(sourceName)
	if !ok {
		return nil, fmt.Errorf("%w: %q (available: %s)", ErrUnknownSource, sourceName, strings.Join(m.SourceNames(), ", "))
	}

	reportProgress := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	reportProgress(0, 1, fmt.Sprintf("Listing VODs from %s", sourceName))
	candidates, err := src.List(ctx, SourceListQuery{
		From:    opts.From,
		To:      opts.To,
		SortAsc: false,
	})
	if err != nil {
		return nil, fmt.Errorf("ingest: sync catalog list %q: %w", sourceName, err)
	}

	existingMap, err := m.db.GetVODCatalogMap(ctx)
	if err != nil {
		return nil, fmt.Errorf("ingest: sync catalog load existing map: %w", err)
	}

	entries := make([]db.VODCatalogEntry, len(candidates))
	var (
		needEnrich []int
		reusedCnt  int
	)
	for i, cand := range candidates {
		key := cand.SourceName + ":" + cand.ExternalID
		existing, hasExisting := existingMap[key]

		entry := db.VODCatalogEntry{
			SourceName:  cand.SourceName,
			ExternalID:  cand.ExternalID,
			CanonicalID: cand.CanonicalExternalID(),
			TwitchVODID: strings.TrimSpace(cand.TwitchVODID),
			Title:       strings.TrimSpace(cand.Title),
			SourceURL:   strings.TrimSpace(cand.SourceURL),
			StartedAt:   cand.StartedAt.UTC(),
			DurationMS:  cand.DurationMS,
			SizeBytes:   cand.SizeBytes,
		}
		if hasExisting {
			if entry.TwitchVODID == "" {
				entry.TwitchVODID = existing.TwitchVODID
			}
			if (entry.Title == "" || entry.Title == entry.ExternalID) && existing.Title != "" {
				entry.Title = existing.Title
			}
			if ShouldAcceptEnrichedDuration(entry.DurationMS, entry.SizeBytes, existing.DurationMS) {
				entry.DurationMS = existing.DurationMS
			}
			if entry.ChapterCount == 0 && existing.ChapterCount > 0 {
				entry.ChapterCount = existing.ChapterCount
			}
		}
		entries[i] = entry

		if cand.SourceName == TwitchSourceName {
			continue
		}
		// Reuse already-enriched rows so incremental syncs finish in seconds.
		if entry.TwitchVODID != "" && entry.ChapterCount > 0 {
			reusedCnt++
			continue
		}
		needEnrich = append(needEnrich, i)
	}

	var enrichedCnt atomic.Int64
	if len(needEnrich) > 0 && len(m.enrichers) > 0 {
		total := len(needEnrich)
		reportProgress(0, total, fmt.Sprintf("Enriching %d VOD metadata headers", total))

		workers := min(catalogEnrichConcurrency, total)
		idxCh := make(chan int, workers*2)
		var done atomic.Int64
		var wg sync.WaitGroup

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range idxCh {
					if ctx.Err() != nil {
						return
					}
					enriched := m.enrichCandidate(ctx, candidates[idx])
					if enriched != nil {
						e := &entries[idx]
						if enriched.TwitchVODID != "" && e.TwitchVODID == "" {
							e.TwitchVODID = enriched.TwitchVODID
						}
						if enriched.Title != "" && (e.Title == "" || e.Title == e.ExternalID) {
							e.Title = enriched.Title
						}
						if ShouldAcceptEnrichedDuration(e.DurationMS, e.SizeBytes, enriched.DurationMS) {
							e.DurationMS = enriched.DurationMS
						}
						if len(enriched.Chapters) > 0 {
							e.ChapterCount = len(enriched.Chapters)
						}
						enrichedCnt.Add(1)
					}
					d := int(done.Add(1))
					if d == total || d%20 == 0 {
						reportProgress(d, total, fmt.Sprintf("Enriching VOD metadata (%d/%d)", d, total))
					}
				}
			}()
		}

	enqueueLoop:
		for _, idx := range needEnrich {
			select {
			case <-ctx.Done():
				break enqueueLoop
			case idxCh <- idx:
			}
		}
		close(idxCh)
		wg.Wait()

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}

	reportProgress(len(entries), max(len(entries), 1), fmt.Sprintf("Saving %d VOD catalog entries", len(entries)))
	upserted, err := m.db.UpsertVODCatalogBatch(ctx, entries)
	if err != nil {
		return nil, fmt.Errorf("ingest: sync catalog upsert: %w", err)
	}

	reportProgress(len(entries), max(len(entries), 1), "Reconciling catalog ownership & deduplication")
	reconciled, err := m.ReconcileVODCatalog(ctx, opts.From, opts.To)
	if err != nil {
		return nil, fmt.Errorf("ingest: sync catalog reconcile: %w", err)
	}

	m.publishArchiveUpdated(uuid.Nil, map[string]any{
		"reason":     "vod_catalog_synced",
		"source":     sourceName,
		"discovered": len(candidates),
		"upserted":   upserted,
		"reconciled": reconciled,
	})

	rep := &SyncCatalogReport{
		Source:     sourceName,
		Discovered: len(candidates),
		Enriched:   int(enrichedCnt.Load()),
		Reused:     reusedCnt,
		Upserted:   upserted,
		Reconciled: reconciled,
	}
	m.logger.Info("vod catalog sync complete",
		"source", rep.Source,
		"discovered", rep.Discovered,
		"enriched", rep.Enriched,
		"reused", rep.Reused,
		"upserted", rep.Upserted,
		"reconciled", rep.Reconciled,
	)
	return rep, nil
}

// ReconcileVODCatalog loads vod_catalog rows and archives covering [from, to) (padded by
// BroadcastQueryPad so long streams spanning boundaries are included), computes deterministic
// archive ownership, dispositions (active/superseded/fragment), and group keys via
// DefaultBroadcastMatcher, and bulk-persists the result. Zero bounds reconcile the entire catalog.
func (m *Manager) ReconcileVODCatalog(ctx context.Context, from, to time.Time) (int, error) {
	if m.db == nil {
		return 0, errors.New("ingest: Manager requires non-nil db store for catalog reconciliation")
	}

	var qFrom, qTo time.Time
	if !from.IsZero() {
		qFrom = from.UTC().Add(-BroadcastQueryPad)
	}
	if !to.IsZero() {
		qTo = to.UTC().Add(BroadcastQueryPad)
	}

	entries, err := m.db.ListVODCatalogEntriesInRange(ctx, nil, qFrom, qTo)
	if err != nil {
		return 0, fmt.Errorf("ingest: reconcile load vod_catalog entries: %w", err)
	}
	if len(entries) == 0 {
		return 0, nil
	}

	archives, err := m.db.ListArchivesInTimeWindow(ctx, qFrom, qTo)
	if err != nil {
		return 0, fmt.Errorf("ingest: reconcile load archives: %w", err)
	}

	updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, archives)
	if err := m.db.UpdateVODCatalogReconcileBatch(ctx, updates); err != nil {
		return 0, fmt.Errorf("ingest: reconcile persist vod_catalog updates: %w", err)
	}
	return len(updates), nil
}
