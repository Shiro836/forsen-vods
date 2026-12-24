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

// ChapterBackfillOptions configures a TwitchTracker chapter backfill pass.
type ChapterBackfillOptions struct {
	ArchiveID uuid.UUID
	Limit     int
	Force     bool
	DryRun    bool
}

// ChapterBackfillItem records the per-archive outcome of a chapter backfill pass.
type ChapterBackfillItem struct {
	ArchiveID uuid.UUID `json:"archive_id"`
	Title     string    `json:"title"`
	StartedAt time.Time `json:"started_at"`
	Action    string    `json:"action"` // "updated", "planned", "skipped", "failed"
	Chapters  int       `json:"chapters,omitempty"`
	Reason    string    `json:"reason,omitempty"`
}

// ChapterBackfillReport summarizes a TwitchTracker chapter backfill pass.
type ChapterBackfillReport struct {
	DryRun  bool                  `json:"dry_run,omitempty"`
	Checked int                   `json:"checked"`
	Updated int                   `json:"updated"`
	Planned int                   `json:"planned"`
	Skipped int                   `json:"skipped"`
	Failed  int                   `json:"failed"`
	Items   []ChapterBackfillItem `json:"items,omitempty"`
}

// BackfillMissingChapters replaces placeholder chapters on archives with TwitchTracker
// game timelines. Without ArchiveID it scans finished archives missing game chapter data.
func (m *Manager) BackfillMissingChapters(ctx context.Context, opts ChapterBackfillOptions) (ChapterBackfillReport, error) {
	report := ChapterBackfillReport{DryRun: opts.DryRun}
	if m == nil || m.db == nil {
		return report, errors.New("ingest: manager requires non-nil db store")
	}
	if m.chapterFetcher == nil {
		return report, errors.New("ingest: twitchtracker chapter fetcher is not configured")
	}

	var archives []db.Archive
	if opts.ArchiveID != uuid.Nil {
		archive, err := m.db.GetArchiveByID(ctx, opts.ArchiveID)
		if err != nil {
			return report, fmt.Errorf("ingest: load archive %s: %w", opts.ArchiveID, err)
		}
		archives = []db.Archive{*archive}
	} else {
		list, err := m.db.ListArchivesMissingChapterData(ctx, opts.Limit)
		if err != nil {
			return report, fmt.Errorf("ingest: list archives missing chapter data: %w", err)
		}
		archives = list
	}

	for i := range archives {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		archive := &archives[i]
		report.Checked++
		item := ChapterBackfillItem{
			ArchiveID: archive.ID,
			Title:     archive.Title,
			StartedAt: archive.StartedAt.UTC(),
		}

		if !opts.Force {
			chapters, err := m.db.ListChapters(ctx, archive.ID)
			if err != nil {
				report.Failed++
				item.Action = "failed"
				item.Reason = err.Error()
				report.Items = append(report.Items, item)
				m.logger.Error("chapter backfill: list chapters failed", "archive_id", archive.ID, "err", err)
				continue
			}
			if db.HasChapterGameData(chapters) {
				report.Skipped++
				item.Action = "skipped"
				item.Reason = "archive already has chapter data"
				report.Items = append(report.Items, item)
				continue
			}
		}

		if archive.StartedAt.IsZero() || archive.DurationMS <= 0 {
			report.Skipped++
			item.Action = "skipped"
			item.Reason = "archive missing start time or duration"
			report.Items = append(report.Items, item)
			continue
		}

		specs, err := m.fetchTwitchTrackerChapterSpecs(ctx, archive.StartedAt.UTC(), archive.DurationMS, archive.Title)
		if err != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			report.Failed++
			item.Action = "failed"
			item.Reason = err.Error()
			report.Items = append(report.Items, item)
			m.logger.Warn("chapter backfill: twitchtracker fetch failed",
				"archive_id", archive.ID,
				"err", err,
			)
			continue
		}
		if len(specs) == 0 {
			report.Skipped++
			item.Action = "skipped"
			item.Reason = "twitchtracker returned no chapters"
			report.Items = append(report.Items, item)
			continue
		}

		item.Chapters = len(specs)
		if opts.DryRun {
			report.Planned++
			item.Action = "planned"
			report.Items = append(report.Items, item)
			continue
		}
		if err := m.importChapterSpecs(ctx, archive.ID, archive.Title, specs, archive.DurationMS, archive.StartedAt.UTC(), false); err != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			report.Failed++
			item.Action = "failed"
			item.Reason = err.Error()
			report.Items = append(report.Items, item)
			m.logger.Error("chapter backfill: persist chapters failed", "archive_id", archive.ID, "err", err)
			continue
		}

		// Replace raw filename/external_id archive title with the first real stream title from chapters.
		if isPlaceholderArchiveTitle(archive) {
			if realTitle := firstNonEmptyChapterTitle(specs); realTitle != "" && realTitle != archive.Title {
				if tErr := m.db.UpdateArchiveTitle(ctx, archive.ID, realTitle); tErr != nil {
					m.logger.Warn("chapter backfill: update placeholder archive title failed",
						"archive_id", archive.ID,
						"title", realTitle,
						"err", tErr,
					)
				} else {
					archive.Title = realTitle
					item.Title = realTitle
				}
			}
		}

		// If the archive gained a Just Chatting chapter and currently has 0 links, reset
		// links_scan_status and enqueue link extraction so intro links aren't permanently missed.
		if hasJustChattingSpec(specs) {
			existingLinks, lErr := m.db.ListArchiveLinks(ctx, archive.ID)
			if lErr != nil {
				m.logger.Warn("chapter backfill: list archive links failed", "archive_id", archive.ID, "err", lErr)
			} else if len(existingLinks) == 0 {
				if sErr := m.db.UpdateArchiveLinksScanStatus(ctx, archive.ID, db.LinksScanPending, ""); sErr != nil {
					m.logger.Warn("chapter backfill: reset links_scan_status failed", "archive_id", archive.ID, "err", sErr)
				}
				if m.jobSvc != nil {
					if _, qErr := m.EnqueueExtractLinksBatch(ctx, archive.ID, false, "backfill-chapters"); qErr != nil && !errors.Is(qErr, jobs.ErrBatchAlreadyActive) {
						m.logger.Warn("chapter backfill: enqueue extract_links failed", "archive_id", archive.ID, "err", qErr)
					}
				}
			}
		}

		report.Updated++
		item.Action = "updated"
		report.Items = append(report.Items, item)
		m.publishArchiveUpdated(archive.ID, map[string]any{
			"reason":   "chapters_backfilled",
			"chapters": len(specs),
		})
		m.logger.Info("chapter backfill: chapters updated",
			"archive_id", archive.ID,
			"chapters", len(specs),
		)
	}
	return report, nil
}

func isPlaceholderArchiveTitle(a *db.Archive) bool {
	if a == nil {
		return false
	}
	title := strings.TrimSpace(a.Title)
	if title == "" {
		return true
	}
	if a.ExternalID != nil {
		raw := strings.TrimSpace(*a.ExternalID)
		if raw != "" {
			if strings.EqualFold(title, raw) {
				return true
			}
			if _, after, ok := strings.Cut(raw, ":"); ok && strings.EqualFold(title, strings.TrimSpace(after)) {
				return true
			}
		}
	}
	return false
}

func firstNonEmptyChapterTitle(specs []ChapterSpec) string {
	for _, s := range specs {
		if t := strings.TrimSpace(s.Title); t != "" {
			return t
		}
	}
	return ""
}

func hasJustChattingSpec(specs []ChapterSpec) bool {
	for _, s := range specs {
		if strings.EqualFold(strings.TrimSpace(s.GameName), "Just Chatting") {
			return true
		}
	}
	return false
}
