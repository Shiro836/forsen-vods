package reaper

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	defaultReapInterval  = 10 * time.Minute
	defaultScratchMaxAge = 30 * time.Minute
)

var scratchSubdirs = []string{"cuts", "transcode", "thumbs", "stitch", "links", "bench", "ingest", "linkle"}

// DB is the narrow database contract required by Reaper.
type DB interface {
	ListExpiredClips(ctx context.Context, now time.Time) ([]db.Clip, error)
	DeleteClip(ctx context.Context, id uuid.UUID) error
	ListFailedClipsWithFilePath(ctx context.Context) ([]db.Clip, error)
	ClearClipFilePath(ctx context.Context, id uuid.UUID) error
	ListH264EligibleForCleanup(ctx context.Context, retention time.Duration) ([]db.Archive, error)
	MarkH264Deleted(ctx context.Context, id uuid.UUID) error
}

// Store is the narrow object storage contract required by Reaper.
type Store interface {
	DeleteObject(ctx context.Context, key string) error
	Head(ctx context.Context, key string) (storage.ObjectInfo, error)
	DeletePrefix(ctx context.Context, prefix string) (int, error)
}

var (
	_ DB    = (*db.Store)(nil)
	_ Store = (*storage.Client)(nil)
)

// ReapStats summarizes objects and scratch directories cleaned during one ReapOnce pass.
type ReapStats struct {
	ExpiredClipsDeleted int
	FailedClipsCleaned  int
	ScratchDirsRemoved  int
	H264ArchivesCleaned int
	H264ObjectsDeleted  int
}

// Reaper performs periodic and one-shot storage cleanup:
//  1. Deletes expired clips and orphaned failed clip objects from MinIO and PostgreSQL.
//  2. Sweeps orphaned scratch directories under <TmpDir>/{cuts,transcode,thumbs,stitch,links,bench,ingest,linkle}/*.
//  3. Deletes raw H.264 source objects past retention once AV1 objects are verified via HEAD.
type Reaper struct {
	cfg           config.Config
	db            DB
	store         Store
	logger        *slog.Logger
	interval      time.Duration
	scratchMaxAge time.Duration
	now           func() time.Time
}

// New constructs a storage and scratch cleanup Reaper.
func New(cfg config.Config, database DB, objStore Store, logger *slog.Logger) *Reaper {
	if logger == nil {
		logger = slog.Default()
	}
	return &Reaper{
		cfg:           cfg,
		db:            database,
		store:         objStore,
		logger:        logger,
		interval:      defaultReapInterval,
		scratchMaxAge: defaultScratchMaxAge,
		now:           time.Now,
	}
}

// CleanAllScratchOnStartup unconditionally removes all leftover scratch entries
// under managed scratch subdirectories and any stale TwitchTracker browser
// profile directories whose owning PID is no longer alive.
// It MUST be called during daemon startup BEFORE transcode/cutter workers start.
func (r *Reaper) CleanAllScratchOnStartup() (int, error) {
	removed, err := r.SweepOrphanScratch(0)
	profileRemoved, profileErr := r.cleanStaleBrowserProfiles()
	removed += profileRemoved
	combinedErr := errors.Join(err, profileErr)
	if combinedErr != nil {
		r.logger.Warn("startup scratch cleanup completed with errors", "removed", removed, "error", combinedErr)
		return removed, combinedErr
	}
	if removed > 0 {
		r.logger.Info("startup scratch cleanup removed orphaned entries", "removed", removed)
	}
	return removed, nil
}

func (r *Reaper) cleanStaleBrowserProfiles() (int, error) {
	if strings.TrimSpace(r.cfg.TmpDir) == "" {
		return 0, nil
	}
	baseDir := filepath.Clean(r.cfg.TmpDir)
	if !filepath.IsAbs(baseDir) || baseDir == "/" {
		return 0, nil
	}
	parentDir := filepath.Join(baseDir, "twitchtracker")
	entries, err := os.ReadDir(parentDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("reaper: read twitchtracker scratch dir %q: %w", parentDir, err)
	}

	var (
		removed int
		errs    []error
	)
	for _, entry := range entries {
		name := entry.Name()
		if rawPID, ok := strings.CutPrefix(name, "proc-"); ok {
			if pid, parseErr := strconv.Atoi(rawPID); parseErr == nil && isProcessAlive(pid) {
				continue
			}
		}
		entryPath := filepath.Join(parentDir, name)
		if err := os.RemoveAll(entryPath); err != nil {
			errs = append(errs, fmt.Errorf("reaper: remove stale twitchtracker profile %q: %w", entryPath, err))
			continue
		}
		removed++
	}
	return removed, errors.Join(errs...)
}

// Run executes an immediate ReapOnce pass on startup and then every 10 minutes
// until ctx is cancelled.
func (r *Reaper) Run(ctx context.Context) error {
	r.logger.Info("storage reaper started",
		"interval", r.interval,
		"scratch_max_age", r.scratchMaxAge,
		"delete_h264_after_av1", r.cfg.DeleteH264AfterAV1,
		"h264_retention", r.cfg.H264Retention(),
	)

	r.runOnceLogged(ctx)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("storage reaper stopped")
			return ctx.Err()
		case <-ticker.C:
			r.runOnceLogged(ctx)
		}
	}
}

func (r *Reaper) runOnceLogged(ctx context.Context) {
	stats, err := r.ReapOnce(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("reaper pass completed with errors",
			"expired_clips_deleted", stats.ExpiredClipsDeleted,
			"scratch_dirs_removed", stats.ScratchDirsRemoved,
			"h264_archives_cleaned", stats.H264ArchivesCleaned,
			"h264_objects_deleted", stats.H264ObjectsDeleted,
			"error", err,
		)
		return
	}

	if stats.ExpiredClipsDeleted > 0 || stats.FailedClipsCleaned > 0 || stats.ScratchDirsRemoved > 0 || stats.H264ArchivesCleaned > 0 {
		r.logger.Info("reaper pass completed",
			"expired_clips_deleted", stats.ExpiredClipsDeleted,
			"failed_clips_cleaned", stats.FailedClipsCleaned,
			"scratch_dirs_removed", stats.ScratchDirsRemoved,
			"h264_archives_cleaned", stats.H264ArchivesCleaned,
			"h264_objects_deleted", stats.H264ObjectsDeleted,
		)
	}
}

// ReapOnce performs a single full cleanup cycle across expired clips, failed clip
// orphan objects, orphaned scratch directories, and eligible post-AV1 H.264 archives.
func (r *Reaper) ReapOnce(ctx context.Context) (ReapStats, error) {
	var (
		stats ReapStats
		errs  []error
	)

	if r.db != nil && r.store != nil {
		clipsDeleted, err := r.reapExpiredClips(ctx)
		stats.ExpiredClipsDeleted = clipsDeleted
		if err != nil {
			errs = append(errs, err)
		}

		failedCleaned, err := r.reapOrphanFailedClipObjects(ctx)
		stats.FailedClipsCleaned = failedCleaned
		if err != nil {
			errs = append(errs, err)
		}
	}

	scratchRemoved, err := r.SweepOrphanScratch(r.scratchMaxAge)
	stats.ScratchDirsRemoved = scratchRemoved
	if err != nil {
		errs = append(errs, err)
	}

	if r.cfg.DeleteH264AfterAV1 && r.db != nil && r.store != nil {
		archivesCleaned, objectsDeleted, err := r.reapEligibleH264(ctx)
		stats.H264ArchivesCleaned = archivesCleaned
		stats.H264ObjectsDeleted = objectsDeleted
		if err != nil {
			errs = append(errs, err)
		}
	}

	reapErr := errors.Join(errs...)
	if reapErr != nil {
		metrics.ReaperRunsTotal.WithLabelValues("error").Inc()
	} else {
		metrics.ReaperRunsTotal.WithLabelValues("ok").Inc()
	}
	if stats.ExpiredClipsDeleted > 0 {
		metrics.ReaperDeletedTotal.WithLabelValues("expired_clip").Add(float64(stats.ExpiredClipsDeleted))
	}
	if stats.FailedClipsCleaned > 0 {
		metrics.ReaperDeletedTotal.WithLabelValues("failed_clip").Add(float64(stats.FailedClipsCleaned))
	}
	if stats.ScratchDirsRemoved > 0 {
		metrics.ReaperDeletedTotal.WithLabelValues("scratch_dir").Add(float64(stats.ScratchDirsRemoved))
	}
	if stats.H264ArchivesCleaned > 0 {
		metrics.ReaperDeletedTotal.WithLabelValues("h264_archive").Add(float64(stats.H264ArchivesCleaned))
	}
	if stats.H264ObjectsDeleted > 0 {
		metrics.ReaperDeletedTotal.WithLabelValues("h264_object").Add(float64(stats.H264ObjectsDeleted))
	}
	return stats, reapErr
}

func (r *Reaper) reapExpiredClips(ctx context.Context) (int, error) {
	expired, err := r.db.ListExpiredClips(ctx, r.now().UTC())
	if err != nil {
		return 0, fmt.Errorf("reaper: list expired clips: %w", err)
	}

	var (
		deleted int
		errs    []error
	)

	for _, clip := range expired {
		if ctx.Err() != nil {
			return deleted, ctx.Err()
		}

		if strings.TrimSpace(clip.FilePath) != "" {
			if err := r.store.DeleteObject(ctx, clip.FilePath); err != nil && !storage.IsNotFound(err) {
				r.logger.Warn("reaper failed to delete expired clip object",
					"clip_id", clip.ID,
					"key", clip.FilePath,
					"error", err,
				)
				errs = append(errs, fmt.Errorf("reaper: delete clip object %q: %w", clip.FilePath, err))
				continue
			}
		}

		if err := r.db.DeleteClip(ctx, clip.ID); err != nil {
			r.logger.Warn("reaper failed to delete expired clip db row",
				"clip_id", clip.ID,
				"error", err,
			)
			errs = append(errs, fmt.Errorf("reaper: delete clip %s: %w", clip.ID, err))
			continue
		}

		deleted++
	}

	return deleted, errors.Join(errs...)
}

func (r *Reaper) reapOrphanFailedClipObjects(ctx context.Context) (int, error) {
	failed, err := r.db.ListFailedClipsWithFilePath(ctx)
	if err != nil {
		return 0, fmt.Errorf("reaper: list failed clips with file path: %w", err)
	}

	var (
		cleaned int
		errs    []error
	)
	for _, clip := range failed {
		if ctx.Err() != nil {
			return cleaned, ctx.Err()
		}
		if err := r.store.DeleteObject(ctx, clip.FilePath); err != nil && !storage.IsNotFound(err) {
			r.logger.Warn("reaper failed to delete orphaned failed clip object",
				"clip_id", clip.ID,
				"key", clip.FilePath,
				"error", err,
			)
			errs = append(errs, fmt.Errorf("reaper: delete failed clip object %q: %w", clip.FilePath, err))
			continue
		}
		if err := r.db.ClearClipFilePath(ctx, clip.ID); err != nil && !errors.Is(err, db.ErrNotFound) {
			r.logger.Warn("reaper failed to clear failed clip file path",
				"clip_id", clip.ID,
				"error", err,
			)
			errs = append(errs, fmt.Errorf("reaper: clear clip file path %s: %w", clip.ID, err))
			continue
		}
		cleaned++
	}
	return cleaned, errors.Join(errs...)
}

// SweepOrphanScratch removes entries under managed scratch subdirectories whose most
// recent modification time is older than maxAge. If maxAge <= 0, all entries are removed.
func (r *Reaper) SweepOrphanScratch(maxAge time.Duration) (int, error) {
	if strings.TrimSpace(r.cfg.TmpDir) == "" {
		return 0, fmt.Errorf("reaper: TMP_DIR is empty")
	}
	baseDir := filepath.Clean(r.cfg.TmpDir)
	if !filepath.IsAbs(baseDir) || baseDir == "/" {
		return 0, fmt.Errorf("reaper: refusing to sweep unsafe TMP_DIR %q", r.cfg.TmpDir)
	}

	cutoff := r.now().Add(-maxAge)
	var (
		removed int
		errs    []error
	)

	for _, sub := range scratchSubdirs {
		parentDir := filepath.Join(baseDir, sub)
		entries, err := os.ReadDir(parentDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			errs = append(errs, fmt.Errorf("reaper: read scratch dir %q: %w", parentDir, err))
			continue
		}

		for _, entry := range entries {
			entryPath := filepath.Join(parentDir, entry.Name())

			if maxAge > 0 {
				info, err := entry.Info()
				if err != nil {
					if errors.Is(err, os.ErrNotExist) {
						continue
					}
					errs = append(errs, fmt.Errorf("reaper: stat %q: %w", entryPath, err))
					continue
				}

				latest := info.ModTime()
				if entry.IsDir() {
					latest = latestTreeModTime(entryPath, latest)
				}
				if latest.After(cutoff) {
					continue
				}
			}

			if err := os.RemoveAll(entryPath); err != nil {
				errs = append(errs, fmt.Errorf("reaper: remove %q: %w", entryPath, err))
				continue
			}
			removed++
		}
	}

	return removed, errors.Join(errs...)
}

func latestTreeModTime(root string, initial time.Time) time.Time {
	latest := initial
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.ModTime().After(latest) {
			latest = info.ModTime()
		}
		return nil
	})
	return latest
}

func (r *Reaper) reapEligibleH264(ctx context.Context) (archivesCleaned int, objectsDeleted int, err error) {
	eligible, err := r.db.ListH264EligibleForCleanup(ctx, r.cfg.H264Retention())
	if err != nil {
		return 0, 0, fmt.Errorf("reaper: list h264 cleanup archives: %w", err)
	}

	var errs []error
	for _, archive := range eligible {
		if ctx.Err() != nil {
			return archivesCleaned, objectsDeleted, ctx.Err()
		}

		if archive.ActiveCodec != db.CodecAV1 || archive.Status != db.StatusReady {
			r.logger.Warn("reaper skipping h264 cleanup: archive not in ready av1 state",
				"archive_id", archive.ID,
				"status", archive.Status,
				"active_codec", archive.ActiveCodec,
			)
			continue
		}
		if strings.TrimSpace(archive.HLSAV1Key) == "" || strings.TrimSpace(archive.SegmentIndexKey) == "" {
			r.logger.Warn("reaper skipping h264 cleanup: missing av1 keys",
				"archive_id", archive.ID,
				"hls_av1_key", archive.HLSAV1Key,
				"segment_index_key", archive.SegmentIndexKey,
			)
			continue
		}
		if !strings.Contains(archive.SegmentIndexKey, "/av1/") {
			r.logger.Warn("reaper skipping h264 cleanup: segment_index_key does not point to av1",
				"archive_id", archive.ID,
				"segment_index_key", archive.SegmentIndexKey,
			)
			continue
		}

		av1Info, err := r.store.Head(ctx, archive.HLSAV1Key)
		if err != nil || av1Info.Size <= 0 {
			r.logger.Warn("reaper skipping h264 cleanup: av1 playlist HEAD check failed",
				"archive_id", archive.ID,
				"hls_av1_key", archive.HLSAV1Key,
				"error", err,
			)
			continue
		}

		segIdxInfo, err := r.store.Head(ctx, archive.SegmentIndexKey)
		if err != nil || segIdxInfo.Size <= 0 {
			r.logger.Warn("reaper skipping h264 cleanup: av1 segment index HEAD check failed",
				"archive_id", archive.ID,
				"segment_index_key", archive.SegmentIndexKey,
				"error", err,
			)
			continue
		}

		prefix := fmt.Sprintf("archives/%s/h264/", archive.ID.String())
		deletedCount, err := r.store.DeletePrefix(ctx, prefix)
		if err != nil {
			r.logger.Error("reaper failed to delete h264 prefix",
				"archive_id", archive.ID,
				"prefix", prefix,
				"deleted_so_far", deletedCount,
				"error", err,
			)
			errs = append(errs, fmt.Errorf("reaper: delete prefix %q: %w", prefix, err))
			continue
		}

		if err := r.db.MarkH264Deleted(ctx, archive.ID); err != nil {
			r.logger.Error("reaper failed to mark h264 deleted in db",
				"archive_id", archive.ID,
				"error", err,
			)
			errs = append(errs, fmt.Errorf("reaper: mark h264 deleted %s: %w", archive.ID, err))
			continue
		}

		archivesCleaned++
		objectsDeleted += deletedCount
		r.logger.Info("reaper cleaned post-av1 h264 source",
			"archive_id", archive.ID,
			"prefix", prefix,
			"objects_deleted", deletedCount,
		)
	}

	return archivesCleaned, objectsDeleted, errors.Join(errs...)
}
