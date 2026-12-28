package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

const (
	unmuteMaxDurationDiffMS    = int64(5_000)
	unmuteSilenceMaxDB         = -65.0
	unmuteAudioCorrThreshold   = 0.85
	unmuteFramePSNRThreshold   = 28.0
	unmuteMaxBoundaryDriftSamp = int64(4800) // 100ms at 48 kHz
	unmuteDownloadConcurrency  = 8
	unmuteUploadConcurrency    = 8
	unmuteSegmentTimeout       = 90 * time.Second
)

type unmuteDB interface {
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	ListReadyAV1ArchivesForUnmute(ctx context.Context) ([]db.Archive, error)
	GetVODCatalogByArchiveID(ctx context.Context, sourceName string, archiveID uuid.UUID) (*db.VODCatalogEntry, error)
	ListVODCatalogByTwitchVODID(ctx context.Context, sourceName, twitchVODID string) ([]db.VODCatalogEntry, error)
	ListVODCatalogInTimeWindow(ctx context.Context, sourceName string, from, to time.Time) ([]db.VODCatalogEntry, error)
	UpdateArchiveMutedAndSize(ctx context.Context, archiveID uuid.UUID, muted []db.MutedSegment, archivedSizeBytes int64) error
}

type unmuteStorage interface {
	GetBytes(ctx context.Context, key string) ([]byte, error)
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
	DownloadToFile(ctx context.Context, key, dstPath string) (int64, error)
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
	PutFile(ctx context.Context, key, filePath, contentType string) (int64, error)
	PutSegmentIndex(ctx context.Context, key string, idx *mediautil.SegmentIndex) error
	Head(ctx context.Context, key string) (storage.ObjectInfo, error)
	DeleteObject(ctx context.Context, key string) error
}

type unmutePlanResolver interface {
	ResolvePlan(ctx context.Context, identifier string, hintStartedAt time.Time) (*ArchiveOrgHLSPlan, error)
}

// UnmuteDeps wires dependencies for targeted AV1 CMAF audio unmuting from Archive.org HLS
// with optional Archive.org TS (@forsenarchive) HTTP byte-range fallback.
type UnmuteDeps struct {
	DB           unmuteDB
	Store        unmuteStorage
	Quota        *storage.QuotaGuard
	ArchiveOrg   unmutePlanResolver
	ArchiveOrgTS unmuteTSMatcher
	HTTPClient   *http.Client
	FFmpegBin    string
	FFprobeBin   string
	MinFreeGiB   int
	Logger       *slog.Logger
}

// UnmuteOptions configures a targeted unmute-from-archive run.
type UnmuteOptions struct {
	ArchiveID uuid.UUID // Optional single archive UUID; when uuid.Nil scans all candidate ready AV1 archives.
	Limit     int       // Optional cap on archives processed when ArchiveID == uuid.Nil (<=0 means all).
	DryRun    bool      // Discover & plan without writing to MinIO or DB.
}

// UnmuteArchiveResult summarizes the outcome for a single archive.
type UnmuteArchiveResult struct {
	ArchiveID          uuid.UUID `json:"archive_id"`
	Date               string    `json:"date"`
	Source             string    `json:"source"`
	ArchiveOrgID       string    `json:"archive_org_id,omitempty"`
	Status             string    `json:"status"` // "patched", "metadata_updated", "skipped", "dry_run", "failed"
	WindowsPatched     int       `json:"windows_patched"`
	WindowsAlreadyOK   int       `json:"windows_already_ok"`
	WindowsUnrecover   int       `json:"windows_unrecoverable"`
	SegmentsPatched    int       `json:"segments_patched"`
	RecoveredSeconds   float64   `json:"recovered_seconds"`
	RemainingMutedWins int       `json:"remaining_muted_windows"`
	Error              string    `json:"error,omitempty"`
}

// UnmuteReport aggregates outcomes across a run.
type UnmuteReport struct {
	DryRun           bool                  `json:"dry_run"`
	Checked          int                   `json:"checked"`
	Patched          int                   `json:"patched"`
	MetadataUpdated  int                   `json:"metadata_updated"`
	Skipped          int                   `json:"skipped"`
	Failed           int                   `json:"failed"`
	SegmentsPatched  int                   `json:"segments_patched"`
	RecoveredSeconds float64               `json:"recovered_seconds"`
	Results          []UnmuteArchiveResult `json:"results"`
}

// Unmuter performs lossless, zero-re-encode CMAF Track-2 audio replacement for muted AV1 VOD
// segments using unmuted Archive.org HLS .ts counterparts.
type Unmuter struct {
	db           unmuteDB
	store        unmuteStorage
	quota        *storage.QuotaGuard
	archiveOrg   unmutePlanResolver
	archiveOrgTS unmuteTSMatcher
	httpClient   *http.Client
	ffmpegBin    string
	ffprobeBin   string
	minFreeGiB   int
	logger       *slog.Logger
}

// NewUnmuter constructs an Unmuter with explicit dependencies.
func NewUnmuter(deps UnmuteDeps) (*Unmuter, error) {
	if deps.DB == nil {
		return nil, errors.New("ingest: unmuter requires DB")
	}
	if deps.Store == nil {
		return nil, errors.New("ingest: unmuter requires Store")
	}
	if deps.Quota == nil {
		return nil, errors.New("ingest: unmuter requires Quota")
	}
	if deps.ArchiveOrg == nil {
		return nil, errors.New("ingest: unmuter requires ArchiveOrg resolver")
	}
	client := deps.HTTPClient
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	ffmpegBin := strings.TrimSpace(deps.FFmpegBin)
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	ffprobeBin := strings.TrimSpace(deps.FFprobeBin)
	if ffprobeBin == "" {
		ffprobeBin = "ffprobe"
	}
	minFree := deps.MinFreeGiB
	if minFree <= 0 {
		minFree = 5
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Unmuter{
		db:           deps.DB,
		store:        deps.Store,
		quota:        deps.Quota,
		archiveOrg:   deps.ArchiveOrg,
		archiveOrgTS: deps.ArchiveOrgTS,
		httpClient:   client,
		ffmpegBin:    ffmpegBin,
		ffprobeBin:   ffprobeBin,
		minFreeGiB:   minFree,
		logger:       logger,
	}, nil
}

// UnmuteArchive executes targeted audio unmuting for a single ready AV1 archive.
func (u *Unmuter) UnmuteArchive(ctx context.Context, archiveID uuid.UUID) (UnmuteArchiveResult, error) {
	if archiveID == uuid.Nil {
		return UnmuteArchiveResult{}, errors.New("ingest: unmute archiveID is required")
	}
	arch, err := u.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return UnmuteArchiveResult{}, fmt.Errorf("%w: %s: %w", ErrArchiveNotFound, archiveID, err)
		}
		return UnmuteArchiveResult{}, fmt.Errorf("ingest: unmute load archive %s: %w", archiveID, err)
	}
	if arch.Status != db.StatusReady || arch.ActiveCodec != db.CodecAV1 {
		return UnmuteArchiveResult{}, fmt.Errorf("%w: %s (status=%s codec=%s)", ErrArchiveNotReadyAV1, arch.ID, arch.Status, arch.ActiveCodec)
	}
	res := u.processArchive(ctx, arch, false)
	if res.Status == "failed" {
		return res, fmt.Errorf("ingest: unmute archive %s (%s): %s", arch.ID, res.Date, res.Error)
	}
	return res, nil
}

// Run executes the targeted unmute pass across one or all candidate ready AV1 archives.
func (u *Unmuter) Run(ctx context.Context, opts UnmuteOptions) (*UnmuteReport, error) {
	report := &UnmuteReport{DryRun: opts.DryRun}

	var archives []db.Archive
	if opts.ArchiveID != uuid.Nil {
		arch, err := u.db.GetArchiveByID(ctx, opts.ArchiveID)
		if err != nil {
			if errors.Is(err, db.ErrNotFound) {
				return report, fmt.Errorf("%w: %s: %w", ErrArchiveNotFound, opts.ArchiveID, err)
			}
			return report, fmt.Errorf("ingest: unmute load archive %s: %w", opts.ArchiveID, err)
		}
		if arch.Status != db.StatusReady || arch.ActiveCodec != db.CodecAV1 {
			return report, fmt.Errorf("%w: %s (status=%s codec=%s)", ErrArchiveNotReadyAV1, arch.ID, arch.Status, arch.ActiveCodec)
		}
		archives = []db.Archive{*arch}
	} else {
		list, err := u.db.ListReadyAV1ArchivesForUnmute(ctx)
		if err != nil {
			return report, err
		}
		if opts.Limit > 0 && len(list) > opts.Limit {
			list = list[:opts.Limit]
		}
		archives = list
	}

	var firstErr error
	for i := range archives {
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		arch := archives[i]
		report.Checked++
		res := u.processArchive(ctx, &arch, opts.DryRun)
		report.Results = append(report.Results, res)
		switch res.Status {
		case "patched":
			report.Patched++
			report.SegmentsPatched += res.SegmentsPatched
			report.RecoveredSeconds += res.RecoveredSeconds
		case "metadata_updated":
			report.MetadataUpdated++
		case "skipped", "dry_run":
			report.Skipped++
		case "failed":
			report.Failed++
			if firstErr == nil {
				firstErr = fmt.Errorf("archive %s (%s): %s", arch.ID, res.Date, res.Error)
			}
		}
	}
	return report, firstErr
}

type unmuteSubWindow struct {
	StartMS     int64
	EndMS       int64
	AOFirstIdx  int
	AOLastIdx   int
	Recoverable bool
}

func (u *Unmuter) processArchive(ctx context.Context, arch *db.Archive, dryRun bool) (res UnmuteArchiveResult) {
	res = UnmuteArchiveResult{
		ArchiveID: arch.ID,
		Date:      arch.StartedAt.UTC().Format("2006-01-02"),
		Source:    arch.Source,
	}
	defer func() {
		if dryRun || res.Status == "" || res.Status == "dry_run" {
			return
		}
		resultLabel := res.Status
		if resultLabel == "failed" {
			resultLabel = "error"
		}
		metrics.UnmuteRunsTotal.WithLabelValues(resultLabel).Inc()
		if res.RecoveredSeconds > 0 {
			metrics.UnmuteRecoveredSecondsTotal.Add(res.RecoveredSeconds)
		}
	}()

	aoID, err := FindArchiveOrgHLSMatch(ctx, u.db, arch)
	if err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("catalog lookup: %v", err)
		return res
	}
	res.ArchiveOrgID = aoID

	var (
		plan          *ArchiveOrgHLSPlan
		recoverable   []unmuteSubWindow
		unrecoverable []db.MutedSegment
	)

	if aoID != "" {
		plan, err = u.archiveOrg.ResolvePlan(ctx, aoID, arch.StartedAt)
		if err != nil {
			res.Status = "failed"
			res.Error = fmt.Sprintf("resolve archive.org %s: %v", aoID, err)
			return res
		}
		durDiff := arch.DurationMS - plan.TotalDurationMS
		if durDiff < 0 {
			durDiff = -durDiff
		}
		if durDiff > unmuteMaxDurationDiffMS {
			res.Status = "failed"
			res.Error = fmt.Sprintf("duration mismatch: archive=%dms archive.org=%dms (diff=%dms > %dms)",
				arch.DurationMS, plan.TotalDurationMS, durDiff, unmuteMaxDurationDiffMS)
			return res
		}
		candidateWindows := mergeMutedWindowSets(arch.MutedSegments, plan.RawMutedSegments)
		if len(candidateWindows) == 0 {
			res.Status = "skipped"
			return res
		}
		for _, sw := range partitionWindowsByAOAvailability(candidateWindows, plan.Segments) {
			if sw.Recoverable {
				recoverable = append(recoverable, sw)
			} else {
				unrecoverable = append(unrecoverable, db.MutedSegment{
					OffsetMS:   sw.StartMS,
					DurationMS: sw.EndMS - sw.StartMS,
				})
			}
		}
	} else {
		if len(arch.MutedSegments) == 0 {
			res.Status = "skipped"
			return res
		}
		unrecoverable = append(unrecoverable, arch.MutedSegments...)
	}

	// Lazily look up @forsenarchive (archive_org_ts) monolithic .ts fallback whenever any
	// muted windows remain unrecoverable via archive_org_hls (or archive_org_hls had no match).
	var tsItems []ArchiveOrgTSItem
	if len(unrecoverable) > 0 && u.archiveOrgTS != nil {
		matchedTS, tsErr := u.archiveOrgTS.FindMatchingItems(ctx, arch.StartedAt, arch.DurationMS)
		if tsErr != nil {
			u.logger.Warn("unmute: archive_org_ts lookup failed (continuing with HLS only)",
				"archive_id", arch.ID,
				"date", res.Date,
				"err", tsErr,
			)
		} else if len(matchedTS) > 0 {
			tsItems = matchedTS
			if res.ArchiveOrgID == "" {
				res.ArchiveOrgID = "archive_org_ts:" + tsItems[0].Identifier
			}
		}
	}
	res.WindowsUnrecover = len(unrecoverable)

	if dryRun {
		res.Status = "dry_run"
		res.WindowsPatched = len(recoverable)
		res.RemainingMutedWins = len(unrecoverable)
		for _, sw := range recoverable {
			res.RecoveredSeconds += float64(sw.EndMS-sw.StartMS) / 1000.0
		}
		if len(tsItems) > 0 {
			res.WindowsPatched += len(unrecoverable)
			res.RemainingMutedWins = 0
			for _, uw := range unrecoverable {
				res.RecoveredSeconds += float64(uw.DurationMS) / 1000.0
			}
		}
		u.logger.Info("unmute dry-run plan",
			"archive_id", arch.ID,
			"date", res.Date,
			"ao_id", res.ArchiveOrgID,
			"hls_windows", len(recoverable),
			"ts_fallback_windows", func() int {
				if len(tsItems) > 0 {
					return len(unrecoverable)
				}
				return 0
			}(),
			"unrecoverable_windows", res.RemainingMutedWins,
			"recoverable_sec", math.Round(res.RecoveredSeconds),
		)
		return res
	}

	if len(recoverable) == 0 && len(tsItems) == 0 {
		if aoID == "" {
			u.logger.Info("unmute: no archive.org HLS or TS match; skipping", "archive_id", arch.ID, "date", res.Date)
		}
		// Nothing to patch in MinIO, but sync DB muted_segments if inaccurate (e.g. external_import).
		if !mutedSegmentsEqual(arch.MutedSegments, unrecoverable) {
			if err := u.db.UpdateArchiveMutedAndSize(ctx, arch.ID, unrecoverable, 0); err != nil {
				res.Status = "failed"
				res.Error = fmt.Sprintf("sync unrecoverable muted_segments: %v", err)
				return res
			}
			res.Status = "metadata_updated"
			res.RemainingMutedWins = len(unrecoverable)
			return res
		}
		res.Status = "skipped"
		res.RemainingMutedWins = len(unrecoverable)
		return res
	}

	if err := u.quota.RequireFree(u.minFreeGiB); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("scratch quota: %v", err)
		return res
	}

	workDir, err := u.quota.EnsureDir(filepath.Join("unmute", arch.ID.String()))
	if err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("create work dir: %v", err)
		return res
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	// Load AV1 segment index, playlist, and init.mp4 from MinIO.
	segIdxKey := arch.SegmentIndexKey
	if strings.TrimSpace(segIdxKey) == "" {
		segIdxKey = fmt.Sprintf("archives/%s/av1/segments.json", arch.ID)
	}
	segIdx, err := u.store.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("load %s: %v", segIdxKey, err)
		return res
	}
	if !strings.EqualFold(segIdx.Container, "fmp4") || len(segIdx.Segments) == 0 || segIdx.InitKey == "" {
		res.Status = "failed"
		res.Error = fmt.Sprintf("archive %s segment index is not valid fmp4", arch.ID)
		return res
	}

	playlistKey := arch.HLSAV1Key
	if strings.TrimSpace(playlistKey) == "" {
		playlistKey = fmt.Sprintf("archives/%s/av1/playlist.m3u8", arch.ID)
	}
	playlistBytes, err := u.store.GetBytes(ctx, playlistKey)
	if err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("load %s: %v", playlistKey, err)
		return res
	}

	initPath := filepath.Join(workDir, "init.mp4")
	if _, err := u.store.DownloadToFile(ctx, segIdx.InitKey, initPath); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("download %s: %v", segIdx.InitKey, err)
		return res
	}
	initBytes, err := os.ReadFile(initPath)
	if err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("read init.mp4: %v", err)
		return res
	}
	initMeta, err := transcode.ParseInitMP4(initBytes)
	if err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("parse init.mp4: %v", err)
		return res
	}

	type patchedUpload struct {
		segIdxPos int
		oldKey    string
		newKey    string
		localPath string
		oldBytes  int64
		newBytes  int64
	}
	var uploads []patchedUpload
	var remainingMuted []db.MutedSegment

	for winIdx, sw := range recoverable {
		winDir := filepath.Join(workDir, fmt.Sprintf("win_%02d", winIdx))
		if err := os.MkdirAll(winDir, 0o750); err != nil {
			res.Status = "failed"
			res.Error = fmt.Sprintf("mkdir win_%02d: %v", winIdx, err)
			return res
		}
		patchedFiles, alreadyOK, winErr := u.patchRecoverableWindow(ctx, arch, segIdx, initPath, initMeta, plan, sw, winDir)
		if winErr != nil {
			metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgHLSSourceName, "error").Inc()
			res.Status = "failed"
			res.Error = fmt.Sprintf("window %d [%ds..%ds]: %v", winIdx, sw.StartMS/1000, sw.EndMS/1000, winErr)
			return res
		}
		if alreadyOK {
			metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgHLSSourceName, "already_ok").Inc()
			res.WindowsAlreadyOK++
			continue
		}
		metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgHLSSourceName, "patched").Inc()
		res.WindowsPatched++
		res.RecoveredSeconds += float64(sw.EndMS-sw.StartMS) / 1000.0
		for _, pf := range patchedFiles {
			uploads = append(uploads, patchedUpload{
				segIdxPos: pf.segIdxPos,
				oldKey:    pf.oldKey,
				newKey:    pf.newKey,
				localPath: pf.localPath,
				oldBytes:  pf.oldBytes,
				newBytes:  pf.newBytes,
			})
		}
	}

	// Attempt archive_org_ts (@forsenarchive) byte-range recovery for windows not available in HLS.
	for tsIdx, uw := range unrecoverable {
		if len(tsItems) == 0 {
			metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgTSSourceName, "unrecoverable").Inc()
			remainingMuted = append(remainingMuted, uw)
			continue
		}
		winDir := filepath.Join(workDir, fmt.Sprintf("ts_win_%02d", tsIdx))
		if err := os.MkdirAll(winDir, 0o750); err != nil {
			res.Status = "failed"
			res.Error = fmt.Sprintf("mkdir ts_win_%02d: %v", tsIdx, err)
			return res
		}
		patchedFiles, alreadyOK, tsID, tsErr := u.patchWindowFromArchiveOrgTS(ctx, arch, segIdx, initPath, initMeta, tsItems, uw, winDir)
		if tsErr != nil {
			metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgTSSourceName, "error").Inc()
			u.logger.Warn("unmute: archive_org_ts fallback could not recover window; keeping muted",
				"archive_id", arch.ID,
				"date", res.Date,
				"ts_item", tsID,
				"window_sec", fmt.Sprintf("%d..%d", uw.OffsetMS/1000, (uw.OffsetMS+uw.DurationMS)/1000),
				"err", tsErr,
			)
			remainingMuted = append(remainingMuted, uw)
			continue
		}
		if alreadyOK {
			metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgTSSourceName, "already_ok").Inc()
			res.WindowsAlreadyOK++
			continue
		}
		metrics.UnmuteWindowsTotal.WithLabelValues(ArchiveOrgTSSourceName, "patched").Inc()
		res.WindowsPatched++
		res.WindowsUnrecover = max(0, res.WindowsUnrecover-1)
		res.RecoveredSeconds += float64(uw.DurationMS) / 1000.0
		for _, pf := range patchedFiles {
			uploads = append(uploads, patchedUpload{
				segIdxPos: pf.segIdxPos,
				oldKey:    pf.oldKey,
				newKey:    pf.newKey,
				localPath: pf.localPath,
				oldBytes:  pf.oldBytes,
				newBytes:  pf.newBytes,
			})
		}
	}

	sort.Slice(remainingMuted, func(i, j int) bool {
		return remainingMuted[i].OffsetMS < remainingMuted[j].OffsetMS
	})

	if len(uploads) == 0 {
		if !mutedSegmentsEqual(arch.MutedSegments, remainingMuted) {
			if err := u.db.UpdateArchiveMutedAndSize(ctx, arch.ID, remainingMuted, 0); err != nil {
				res.Status = "failed"
				res.Error = fmt.Sprintf("update muted_segments: %v", err)
				return res
			}
			res.Status = "metadata_updated"
			res.RemainingMutedWins = len(remainingMuted)
			return res
		}
		res.Status = "skipped"
		res.RemainingMutedWins = len(remainingMuted)
		return res
	}

	// Upload all new stitch_XXXXXX.m4s segments to MinIO first (safe additive writes).
	if err := mediautil.RunPool(ctx, uploads, unmuteUploadConcurrency, func(ctx context.Context, up patchedUpload) error {
		if _, putErr := u.store.PutFile(ctx, up.newKey, up.localPath, "video/iso.segment"); putErr != nil {
			return fmt.Errorf("upload %s: %w", up.newKey, putErr)
		}
		if _, headErr := u.store.Head(ctx, up.newKey); headErr != nil {
			return fmt.Errorf("HEAD verify %s: %w", up.newKey, headErr)
		}
		return nil
	}); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("upload patched segments: %v", err)
		return res
	}

	// Apply segment index + playlist replacements.
	replacements := make(map[string]string, len(uploads))
	var sizeDelta int64
	var oldKeysToDelete []string
	for _, up := range uploads {
		oldBase := path.Base(up.oldKey)
		newBase := path.Base(up.newKey)
		replacements[oldBase] = newBase
		segIdx.Segments[up.segIdxPos].Key = up.newKey
		segIdx.Segments[up.segIdxPos].Bytes = up.newBytes
		segIdx.Segments[up.segIdxPos].Muted = false
		sizeDelta += up.newBytes - up.oldBytes
		if up.oldKey != up.newKey {
			oldKeysToDelete = append(oldKeysToDelete, up.oldKey)
		}
	}
	// Mark genuinely unrecoverable muted segments accurately in segments.json.
	for i := range segIdx.Segments {
		seg := &segIdx.Segments[i]
		seg.Muted = overlapsMutedRange(seg.StartMS, seg.EndMS(), remainingMuted)
	}

	updatedPlaylist, replacedCount := rewriteCMAFPlaylistKeys(string(playlistBytes), replacements)
	if replacedCount != len(uploads) {
		res.Status = "failed"
		res.Error = fmt.Sprintf("playlist rewrite mismatch: replaced %d of %d segments", replacedCount, len(uploads))
		return res
	}

	if err := u.store.PutBytes(ctx, playlistKey, []byte(updatedPlaylist), "application/vnd.apple.mpegurl", ""); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("upload %s: %v", playlistKey, err)
		return res
	}
	if err := u.store.PutSegmentIndex(ctx, segIdxKey, segIdx); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("upload %s: %v", segIdxKey, err)
		return res
	}
	if _, err := u.store.Head(ctx, playlistKey); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("HEAD verify %s: %v", playlistKey, err)
		return res
	}
	if _, err := u.store.Head(ctx, segIdxKey); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("HEAD verify %s: %v", segIdxKey, err)
		return res
	}

	newArchivedSize := max(int64(0), arch.ArchivedSizeBytes+sizeDelta)
	if err := u.db.UpdateArchiveMutedAndSize(ctx, arch.ID, remainingMuted, newArchivedSize); err != nil {
		res.Status = "failed"
		res.Error = fmt.Sprintf("update DB: %v", err)
		return res
	}

	// Best-effort cleanup of replaced muted seg_XXXXXX.m4s objects now that playlist+DB point to stitch_XXXXXX.m4s.
	for _, oldKey := range oldKeysToDelete {
		if delErr := u.store.DeleteObject(ctx, oldKey); delErr != nil && !storage.IsNotFound(delErr) {
			u.logger.Warn("unmute: failed to delete replaced muted segment", "archive_id", arch.ID, "key", oldKey, "err", delErr)
		}
	}

	res.Status = "patched"
	res.SegmentsPatched = len(uploads)
	res.RemainingMutedWins = len(remainingMuted)
	u.logger.Info("unmute: patched archive successfully",
		"archive_id", arch.ID,
		"date", res.Date,
		"ao_id", aoID,
		"windows_patched", res.WindowsPatched,
		"segments_patched", res.SegmentsPatched,
		"recovered_sec", math.Round(res.RecoveredSeconds),
		"remaining_muted_windows", res.RemainingMutedWins,
	)
	return res
}

type patchedSegmentFile struct {
	segIdxPos int
	oldKey    string
	newKey    string
	localPath string
	oldBytes  int64
	newBytes  int64
}

func (u *Unmuter) patchRecoverableWindow(
	ctx context.Context,
	arch *db.Archive,
	segIdx *mediautil.SegmentIndex,
	initPath string,
	initMeta *transcode.InitTrackMeta,
	plan *ArchiveOrgHLSPlan,
	sw unmuteSubWindow,
	winDir string,
) ([]patchedSegmentFile, bool, error) {
	firstAV1, lastAV1, ok := segIdx.FindOverlappingRange(sw.StartMS, sw.EndMS)
	if !ok {
		return nil, true, nil
	}

	// Download candidate AV1 segments plus up to 2 neighbor segments on each side so we can:
	//  (1) snap exact muted segment boundaries despite sub-second cumulative EXTINF drift, and
	//  (2) cross-correlate unmuted before/after boundary segments for exact sample sync.
	dlFirst := max(0, firstAV1-2)
	dlLast := min(len(segIdx.Segments)-1, lastAV1+2)
	av1Dir := filepath.Join(winDir, "av1_orig")
	if err := os.MkdirAll(av1Dir, 0o750); err != nil {
		return nil, false, err
	}

	indices := make([]int, 0, dlLast-dlFirst+1)
	for i := dlFirst; i <= dlLast; i++ {
		indices = append(indices, i)
	}
	if err := mediautil.RunPool(ctx, indices, unmuteDownloadConcurrency, func(ctx context.Context, idx int) error {
		dst := filepath.Join(av1Dir, fmt.Sprintf("seg_%06d.m4s", idx))
		_, dlErr := u.store.DownloadToFile(ctx, segIdx.Segments[idx].Key, dst)
		return dlErr
	}); err != nil {
		return nil, false, fmt.Errorf("download original av1 segments: %w", err)
	}

	origSegPath := func(idx int) string {
		return filepath.Join(av1Dir, fmt.Sprintf("seg_%06d.m4s", idx))
	}
	segIsSilent := func(idx int) (bool, float64, error) {
		tmpMP4 := filepath.Join(winDir, fmt.Sprintf("vol_%06d.mp4", idx))
		defer func() { _ = os.Remove(tmpMP4) }()
		if err := mediautil.ConcatFilesBinary(tmpMP4, initPath, origSegPath(idx)); err != nil {
			return false, 0, err
		}
		_, maxDB, err := transcode.MeasureAudioVolumeDB(ctx, u.ffmpegBin, tmpMP4)
		if err != nil {
			return false, 0, err
		}
		return maxDB <= unmuteSilenceMaxDB, maxDB, nil
	}

	// Snap exact muted start/end boundaries by trimming tiny (<500ms) drift overlaps that are
	// already unmuted, and extending if an adjacent segment is genuinely silent (-91 dB).
	exactFirst, exactLast := firstAV1, lastAV1
	if exactFirst < exactLast {
		overlapMS := segIdx.Segments[exactFirst].EndMS() - sw.StartMS
		if overlapMS < 500 {
			if silent0, _, err := segIsSilent(exactFirst); err == nil && !silent0 {
				if silent1, _, err1 := segIsSilent(exactFirst + 1); err1 == nil && silent1 {
					exactFirst++
				}
			}
		}
	}
	if exactLast > exactFirst {
		overlapMS := sw.EndMS - segIdx.Segments[exactLast].StartMS
		if overlapMS < 500 {
			if silentLast, _, err := segIsSilent(exactLast); err == nil && !silentLast {
				if silentPrev, _, err1 := segIsSilent(exactLast - 1); err1 == nil && silentPrev {
					exactLast--
				}
			}
		}
	}
	// Extend outward by 1 segment if a boundary segment right outside is silent and covered by unmuted AO.
	if exactFirst > dlFirst {
		if silentPrev, _, err := segIsSilent(exactFirst - 1); err == nil && silentPrev {
			prevSeg := segIdx.Segments[exactFirst-1]
			if aoCoversUnmuted(plan.Segments, prevSeg.StartMS, prevSeg.EndMS()) {
				exactFirst--
			}
		}
	}
	if exactLast < dlLast {
		if silentNext, _, err := segIsSilent(exactLast + 1); err == nil && silentNext {
			nextSeg := segIdx.Segments[exactLast+1]
			if aoCoversUnmuted(plan.Segments, nextSeg.StartMS, nextSeg.EndMS()) {
				exactLast++
			}
		}
	}

	// Idempotency check: inspect first, middle, and last segment in [exactFirst..exactLast].
	// If ALL are non-silent, this window is already unmuted!
	sampleIdxs := []int{exactFirst, (exactFirst + exactLast) / 2, exactLast}
	anySilent := false
	for _, sIdx := range sampleIdxs {
		silent, _, err := segIsSilent(sIdx)
		if err != nil {
			return nil, false, fmt.Errorf("probe silence seg %d: %w", sIdx, err)
		}
		if silent {
			anySilent = true
			break
		}
	}
	if !anySilent {
		return nil, true, nil
	}

	// Determine Archive.org .ts segments covering [exactFirst..exactLast] plus 1 unmuted boundary
	// .ts before and after (when available) for exact audio cross-correlation alignment.
	winAV1StartMS := segIdx.Segments[exactFirst].StartMS
	winAV1EndMS := segIdx.Segments[exactLast].EndMS()

	aoFirst, aoLast, ok := findAOOverlappingRange(plan.Segments, winAV1StartMS, winAV1EndMS)
	if !ok {
		return nil, false, fmt.Errorf("no archive.org segments overlap [%dms..%dms]", winAV1StartMS, winAV1EndMS)
	}
	// Ensure every AO segment covering the muted window itself is unmuted.
	for i := aoFirst; i <= aoLast; i++ {
		if plan.Segments[i].Muted {
			return nil, false, fmt.Errorf("archive.org segment %d inside window is muted", i)
		}
	}
	// Include up to 1 unmuted boundary .ts before and after for cross-correlation.
	aoDLFirst := aoFirst
	if aoDLFirst > 0 && !plan.Segments[aoDLFirst-1].Muted {
		aoDLFirst--
	}
	aoDLLast := aoLast
	if aoDLLast+1 < len(plan.Segments) && !plan.Segments[aoDLLast+1].Muted {
		aoDLLast++
	}

	aoDir := filepath.Join(winDir, "ao_ts")
	if err := os.MkdirAll(aoDir, 0o750); err != nil {
		return nil, false, err
	}
	aoSlice := plan.Segments[aoDLFirst : aoDLLast+1]
	tsPaths := make([]string, len(aoSlice))
	for i := range aoSlice {
		tsPaths[i] = filepath.Join(aoDir, fmt.Sprintf("ao_%06d.ts", aoSlice[i].Index))
	}

	// Download Archive.org .ts segments concurrently with d1/d2 mirror failover.
	type dlTask struct {
		seg  ArchiveOrgHLSSegment
		path string
	}
	dlTasks := make([]dlTask, len(aoSlice))
	for i, seg := range aoSlice {
		dlTasks[i] = dlTask{seg: seg, path: tsPaths[i]}
	}
	if err := mediautil.RunPool(ctx, dlTasks, unmuteDownloadConcurrency, func(ctx context.Context, task dlTask) error {
		data, dlErr := downloadArchiveOrgSegment(ctx, u.httpClient, task.seg.URL, task.seg.FallbackURL)
		if dlErr != nil {
			return fmt.Errorf("download archive.org seg %d: %w", task.seg.Index, dlErr)
		}
		return os.WriteFile(task.path, data, 0o600)
	}); err != nil {
		return nil, false, err
	}

	// Losslessly extract AAC-LC audio stream from the downloaded Archive.org .ts segments.
	aoAudioMP4 := filepath.Join(winDir, "ao_audio.mp4")
	if err := transcode.ExtractMPEGTSToAudioMP4(ctx, u.ffmpegBin, tsPaths, aoAudioMP4); err != nil {
		return nil, false, fmt.Errorf("extract archive.org audio: %w", err)
	}
	aoAudioRaw, err := os.ReadFile(aoAudioMP4)
	if err != nil {
		return nil, false, err
	}
	audioTrack, err := transcode.ParseMP4AudioTrack(aoAudioRaw)
	if err != nil {
		return nil, false, fmt.Errorf("parse archive.org audio mp4: %w", err)
	}
	if audioTrack.Timescale != initMeta.AudioTimescale {
		return nil, false, fmt.Errorf("audio timescale mismatch: archive.org=%d vs init.mp4=%d",
			audioTrack.Timescale, initMeta.AudioTimescale)
	}

	// Verify Archive.org audio itself isn't completely silent.
	_, aoMaxDB, err := transcode.MeasureAudioVolumeDB(ctx, u.ffmpegBin, aoAudioMP4)
	if err != nil {
		return nil, false, fmt.Errorf("measure archive.org audio volume: %w", err)
	}
	if aoMaxDB <= unmuteSilenceMaxDB {
		return nil, false, fmt.Errorf("archive.org audio is itself silent (max=%.1f dB)", aoMaxDB)
	}

	// Parse original muted AV1 segments and optional adjacent segments for alignment.
	parsedSegs := make([]*transcode.ParsedCMAFSegment, exactLast-exactFirst+1)
	for i := range parsedSegs {
		raw, rErr := os.ReadFile(origSegPath(exactFirst + i))
		if rErr != nil {
			return nil, false, rErr
		}
		p, pErr := transcode.ParseCMAFSegment(raw, initMeta.VideoTrackID, initMeta.AudioTrackID)
		if pErr != nil {
			return nil, false, fmt.Errorf("parse av1 seg %d: %w", exactFirst+i, pErr)
		}
		parsedSegs[i] = p
	}

	var beforeParsed, afterParsed *transcode.ParsedCMAFSegment
	if exactFirst > 0 {
		if raw, rErr := os.ReadFile(origSegPath(exactFirst - 1)); rErr == nil {
			beforeParsed, _ = transcode.ParseCMAFSegment(raw, initMeta.VideoTrackID, initMeta.AudioTrackID)
		}
	}
	var nextSegAudioTFDT int64
	if exactLast+1 < len(segIdx.Segments) {
		if raw, rErr := os.ReadFile(origSegPath(exactLast + 1)); rErr == nil {
			if p, pErr := transcode.ParseCMAFSegment(raw, initMeta.VideoTrackID, initMeta.AudioTrackID); pErr == nil {
				afterParsed = p
				nextSegAudioTFDT = p.AudioBaseDecodeTime
			}
		}
	}

	// Compute verified alignment offset (srcStartSample in 48kHz samples inside ao_audio.mp4).
	aoSliceStartMS := plan.Segments[aoDLFirst].StartMS
	srcStartSample, alignMethod, err := u.verifyAndAlignWindow(
		ctx, winDir, initPath, aoAudioMP4, initMeta.AudioTimescale,
		segIdx, exactFirst, exactLast, origSegPath,
		parsedSegs[0], beforeParsed, afterParsed,
		plan.Segments[aoDLFirst:aoDLLast+1], tsPaths, aoSliceStartMS,
	)
	if err != nil {
		return nil, false, fmt.Errorf("alignment verification failed: %w", err)
	}
	u.logger.Info("unmute: verified window alignment",
		"archive_id", arch.ID,
		"window_sec", fmt.Sprintf("%d..%d", sw.StartMS/1000, sw.EndMS/1000),
		"av1_segs", fmt.Sprintf("%d..%d", exactFirst, exactLast),
		"method", alignMethod,
		"src_start_sample", srcStartSample,
	)

	// Slice unmuted AAC frames and rebuild each muted .m4s with bit-exact original AV1 video!
	newTFDTs, perSegFrames, err := transcode.SliceAudioFramesForSegments(parsedSegs, nextSegAudioTFDT, audioTrack, srcStartSample)
	if err != nil {
		return nil, false, fmt.Errorf("slice audio frames: %w", err)
	}

	patchedDir := filepath.Join(winDir, "patched")
	if err := os.MkdirAll(patchedDir, 0o750); err != nil {
		return nil, false, err
	}

	av1Prefix := fmt.Sprintf("archives/%s/av1", arch.ID)
	outFiles := make([]patchedSegmentFile, 0, len(parsedSegs))
	verifySeqPaths := make([]string, 0, len(parsedSegs)+2)
	if exactFirst > 0 {
		verifySeqPaths = append(verifySeqPaths, origSegPath(exactFirst-1))
	}

	for i, p := range parsedSegs {
		segPos := exactFirst + i
		entry := segIdx.Segments[segPos]
		rebuilt, rErr := transcode.RebuildCMAFSegmentWithAudio(p, newTFDTs[i], perSegFrames[i])
		if rErr != nil {
			return nil, false, fmt.Errorf("rebuild seg %d: %w", segPos, rErr)
		}
		newName := fmt.Sprintf("stitch_%06d.m4s", entry.Seq)
		localPath := filepath.Join(patchedDir, newName)
		if err := os.WriteFile(localPath, rebuilt, 0o600); err != nil {
			return nil, false, err
		}
		verifySeqPaths = append(verifySeqPaths, localPath)
		outFiles = append(outFiles, patchedSegmentFile{
			segIdxPos: segPos,
			oldKey:    entry.Key,
			newKey:    av1Prefix + "/" + newName,
			localPath: localPath,
			oldBytes:  entry.Bytes,
			newBytes:  int64(len(rebuilt)),
		})
	}
	if exactLast+1 < len(segIdx.Segments) {
		verifySeqPaths = append(verifySeqPaths, origSegPath(exactLast+1))
	}

	// Mandatory Post-Patch Verification Gate BEFORE any upload:
	//  1. Full boundary-to-boundary FFmpeg decode with -xerror (zero container/codec errors).
	//  2. ffprobe AV1 1080p + AAC verification on first patched segment.
	//  3. Volume check confirming the patched audio is unmuted.
	if err := transcode.VerifyCombinedCMAFDecodes(ctx, u.ffmpegBin, winDir, initPath, verifySeqPaths); err != nil {
		return nil, false, fmt.Errorf("post-patch decode verify: %w", err)
	}

	probeFirst := filepath.Join(winDir, "verify_first_patched.mp4")
	if err := mediautil.ConcatFilesBinary(probeFirst, initPath, outFiles[0].localPath); err != nil {
		return nil, false, err
	}
	if _, err := transcode.VerifyAV1Output(ctx, u.ffprobeBin, probeFirst, arch.Width, arch.Height, 0); err != nil {
		return nil, false, fmt.Errorf("post-patch av1 probe: %w", err)
	}

	// Verify patched window itself is unmuted (check first + middle + last patched segments).
	patchedCheck := filepath.Join(winDir, "verify_patched_vol.mp4")
	patchedVolParts := []string{initPath, outFiles[0].localPath}
	if len(outFiles) > 2 {
		patchedVolParts = append(patchedVolParts, outFiles[len(outFiles)/2].localPath)
	}
	if len(outFiles) > 1 {
		patchedVolParts = append(patchedVolParts, outFiles[len(outFiles)-1].localPath)
	}
	if err := mediautil.ConcatFilesBinary(patchedCheck, patchedVolParts...); err != nil {
		return nil, false, err
	}
	_, patchedMaxDB, err := transcode.MeasureAudioVolumeDB(ctx, u.ffmpegBin, patchedCheck)
	if err != nil {
		return nil, false, fmt.Errorf("post-patch volume check: %w", err)
	}
	if patchedMaxDB <= unmuteSilenceMaxDB {
		return nil, false, fmt.Errorf("patched window still silent (max=%.1f dB)", patchedMaxDB)
	}

	return outFiles, false, nil
}

func (u *Unmuter) verifyAndAlignWindow(
	ctx context.Context,
	winDir string,
	initPath string,
	aoAudioMP4 string,
	audioTimescale uint32,
	segIdx *mediautil.SegmentIndex,
	exactFirst, exactLast int,
	origSegPath func(int) string,
	firstParsed, beforeParsed, afterParsed *transcode.ParsedCMAFSegment,
	aoSlice []ArchiveOrgHLSSegment,
	tsPaths []string,
	aoSliceStartMS int64,
) (int64, string, error) {
	const corrRate = 8000
	scaleToAudio := int64(audioTimescale) / corrRate
	expectedSrcSample := int64(math.Round(float64(segIdx.Segments[exactFirst].StartMS-aoSliceStartMS) * float64(audioTimescale) / 1000.0))

	pcmAO, err := transcode.DecodeMonoPCM(ctx, u.ffmpegBin, aoAudioMP4, corrRate)
	if err != nil {
		return 0, "", fmt.Errorf("decode archive.org pcm: %w", err)
	}

	correlateNeighbor := func(label string, segPos int, neighborParsed *transcode.ParsedCMAFSegment) (srcStart int64, corr float64, ok bool) {
		if neighborParsed == nil {
			return 0, 0, false
		}
		tmpMP4 := filepath.Join(winDir, "align_"+label+".mp4")
		defer func() { _ = os.Remove(tmpMP4) }()
		if err := mediautil.ConcatFilesBinary(tmpMP4, initPath, origSegPath(segPos)); err != nil {
			return 0, 0, false
		}
		pcmSeg, err := transcode.DecodeMonoPCM(ctx, u.ffmpegBin, tmpMP4, corrRate)
		if err != nil || len(pcmSeg) < 4000 {
			return 0, 0, false
		}
		// Use an interior slice (skip 10% edges, up to 2s) so small boundary shifts stay valid.
		edge := len(pcmSeg) / 10
		sliceLen := min(len(pcmSeg)-2*edge, 2*corrRate)
		if sliceLen < 2000 {
			return 0, 0, false
		}
		needle := pcmSeg[edge : edge+sliceLen]
		expSegStart8k := int(math.Round(float64(segIdx.Segments[segPos].StartMS-aoSliceStartMS) * float64(corrRate) / 1000.0))
		expNeedle8k := expSegStart8k + edge
		searchRadius := 6 * corrRate // +/- 6 seconds around expected position
		c, lag8k, found := transcode.CrossCorrelatePCM(needle, pcmAO, max(0, expNeedle8k-searchRadius), expNeedle8k+searchRadius)
		if !found || c < unmuteAudioCorrThreshold {
			return 0, c, false
		}
		neighborStartInAO := int64(lag8k-edge) * scaleToAudio
		computed := neighborStartInAO + (firstParsed.AudioBaseDecodeTime - neighborParsed.AudioBaseDecodeTime)
		return computed, c, true
	}

	beforeStart, beforeCorr, hasBefore := correlateNeighbor("before", exactFirst-1, beforeParsed)
	afterStart, afterCorr, hasAfter := correlateNeighbor("after", exactLast+1, afterParsed)

	if hasBefore && hasAfter {
		drift := beforeStart - afterStart
		if drift < 0 {
			drift = -drift
		}
		if drift > unmuteMaxBoundaryDriftSamp {
			return 0, "", fmt.Errorf("before/after audio alignment diverged by %d samples (before=%d corr=%.4f, after=%d corr=%.4f)",
				drift, beforeStart, beforeCorr, afterStart, afterCorr)
		}
		return beforeStart, fmt.Sprintf("audio_both(corr=%.4f/%.4f,drift=%dsamp)", beforeCorr, afterCorr, drift), nil
	}
	if hasBefore {
		return beforeStart, fmt.Sprintf("audio_before(corr=%.4f)", beforeCorr), nil
	}
	if hasAfter {
		return afterStart, fmt.Sprintf("audio_after(corr=%.4f)", afterCorr), nil
	}

	// Fallback when both boundary neighbors are silent (e.g. silent intro/outro):
	// verify frame 0 PSNR of first muted AV1 segment against the matching Archive.org .ts segment.
	targetMS := segIdx.Segments[exactFirst].StartMS
	matchTSIdx := -1
	for i, aoSeg := range aoSlice {
		if targetMS >= aoSeg.StartMS-500 && targetMS < aoSeg.StartMS+aoSeg.DurationMS-500 {
			if abs64(targetMS-aoSeg.StartMS) <= 600 {
				matchTSIdx = i
			}
			break
		}
	}
	if matchTSIdx >= 0 {
		firstAV1MP4 := filepath.Join(winDir, "align_frame0.mp4")
		defer func() { _ = os.Remove(firstAV1MP4) }()
		if err := mediautil.ConcatFilesBinary(firstAV1MP4, initPath, origSegPath(exactFirst)); err == nil {
			if psnr, pErr := transcode.MeasureFirstFramePSNR(ctx, u.ffmpegBin, firstAV1MP4, tsPaths[matchTSIdx]); pErr == nil && psnr >= unmuteFramePSNRThreshold {
				return max(int64(0), expectedSrcSample), fmt.Sprintf("frame_psnr(%.2fdB)", psnr), nil
			}
		}
	}

	return 0, "", fmt.Errorf("could not verify alignment (beforeCorr=%.4f afterCorr=%.4f)", beforeCorr, afterCorr)
}

func downloadArchiveOrgSegment(ctx context.Context, client *http.Client, primaryURL, fallbackURL string) ([]byte, error) {
	dlCtx, cancel := context.WithTimeout(ctx, unmuteSegmentTimeout)
	data, err := downloadSegmentWithRetry(dlCtx, client, primaryURL, maxSegmentBytes, segmentDownloadAttempts)
	cancel()
	if err == nil {
		return data, nil
	}
	if strings.TrimSpace(fallbackURL) != "" && fallbackURL != primaryURL {
		fbCtx, fbCancel := context.WithTimeout(ctx, unmuteSegmentTimeout)
		fbData, fbErr := downloadSegmentWithRetry(fbCtx, client, fallbackURL, maxSegmentBytes, segmentDownloadAttempts)
		fbCancel()
		if fbErr == nil {
			return fbData, nil
		}
		return nil, fmt.Errorf("primary (%v) and fallback (%v)", err, fbErr)
	}
	return nil, err
}

func mergeMutedWindowSets(a, b []db.MutedSegment) []db.MutedSegment {
	all := make([]db.MutedSegment, 0, len(a)+len(b))
	for _, m := range a {
		if m.DurationMS > 0 {
			all = append(all, m)
		}
	}
	for _, m := range b {
		if m.DurationMS > 0 {
			all = append(all, m)
		}
	}
	if len(all) == 0 {
		return nil
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].OffsetMS != all[j].OffsetMS {
			return all[i].OffsetMS < all[j].OffsetMS
		}
		return all[i].DurationMS < all[j].DurationMS
	})
	merged := []db.MutedSegment{all[0]}
	for _, cur := range all[1:] {
		last := &merged[len(merged)-1]
		lastEnd := last.OffsetMS + last.DurationMS
		curEnd := cur.OffsetMS + cur.DurationMS
		if cur.OffsetMS <= lastEnd+1000 {
			if curEnd > lastEnd {
				last.DurationMS = curEnd - last.OffsetMS
			}
		} else {
			merged = append(merged, cur)
		}
	}
	return merged
}

func partitionWindowsByAOAvailability(windows []db.MutedSegment, aoSegs []ArchiveOrgHLSSegment) []unmuteSubWindow {
	var out []unmuteSubWindow
	for _, w := range windows {
		wStart := w.OffsetMS
		wEnd := w.OffsetMS + w.DurationMS
		aoFirst, aoLast, ok := findAOOverlappingRange(aoSegs, wStart, wEnd)
		if !ok {
			out = append(out, unmuteSubWindow{
				StartMS:     wStart,
				EndMS:       wEnd,
				Recoverable: false,
			})
			continue
		}
		// Split into contiguous runs of recoverable (!Muted) vs unrecoverable (Muted) AO segments.
		runStart := aoFirst
		for i := aoFirst + 1; i <= aoLast+1; i++ {
			if i <= aoLast && aoSegs[i].Muted == aoSegs[runStart].Muted {
				continue
			}
			runEndIdx := i - 1
			subStart := max(wStart, aoSegs[runStart].StartMS)
			subEnd := min(wEnd, aoSegs[runEndIdx].StartMS+aoSegs[runEndIdx].DurationMS)
			if subEnd > subStart {
				out = append(out, unmuteSubWindow{
					StartMS:     subStart,
					EndMS:       subEnd,
					AOFirstIdx:  runStart,
					AOLastIdx:   runEndIdx,
					Recoverable: !aoSegs[runStart].Muted,
				})
			}
			runStart = i
		}
	}
	return out
}

func findAOOverlappingRange(segs []ArchiveOrgHLSSegment, startMS, endMS int64) (first, last int, ok bool) {
	if len(segs) == 0 || endMS <= startMS {
		return 0, 0, false
	}
	first = sort.Search(len(segs), func(i int) bool {
		return segs[i].StartMS+segs[i].DurationMS > startMS
	})
	if first >= len(segs) || segs[first].StartMS >= endMS {
		return 0, 0, false
	}
	afterLast := sort.Search(len(segs), func(i int) bool {
		return segs[i].StartMS >= endMS
	})
	last = afterLast - 1
	if last < first {
		return 0, 0, false
	}
	return first, last, true
}

func aoCoversUnmuted(segs []ArchiveOrgHLSSegment, startMS, endMS int64) bool {
	first, last, ok := findAOOverlappingRange(segs, startMS, endMS)
	if !ok {
		return false
	}
	for i := first; i <= last; i++ {
		if segs[i].Muted {
			return false
		}
	}
	return true
}

func rewriteCMAFPlaylistKeys(playlist string, replacements map[string]string) (string, int) {
	lines := strings.Split(playlist, "\n")
	replaced := 0
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if newName, ok := replacements[path.Base(trimmed)]; ok {
			lines[i] = newName
			replaced++
		}
	}
	return strings.Join(lines, "\n"), replaced
}

func mutedSegmentsEqual(a, b []db.MutedSegment) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].OffsetMS != b[i].OffsetMS || a[i].DurationMS != b[i].DurationMS {
			return false
		}
	}
	return true
}

func abs64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
