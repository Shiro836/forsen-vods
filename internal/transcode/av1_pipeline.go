package transcode

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	cmafUploadConcurrency = 8
	chunkDownloadConc     = 4
	av1CleanupTimeout     = 30 * time.Second
)

// TranscodeArchiveAV1 executes Stage 2 & Stage 3 for an archive:
//   - Plans chapter-adaptive chunks split strictly on segment/chapter/discontinuity boundaries
//   - Encodes chunks in parallel with NVENC or SVT-AV1 (8-bit BT.709, zero downscaling, AAC-LC copy)
//   - Packages chunks into CMAF HLS fMP4 (init.mp4 + seg_XXXXXX.m4s + playlist.m3u8)
//   - Runs mandatory ffprobe 1080p + codec + duration verification gate
//   - Cleans stale archives/{id}/av1/ prefix, uploads CMAF assets & segments.json, verifies HEAD,
//     and promotes atomically in DB (cleaning partial av1/ uploads on failure/cancellation)
func (w *Worker) TranscodeArchiveAV1(
	ctx context.Context,
	archive *db.Archive,
	segIdx *storage.SegmentIndex,
	chapters []db.ArchiveChapter,
) error {
	if archive == nil {
		return fmt.Errorf("transcode: archive is nil")
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return fmt.Errorf("%w: archive %s", ErrEmptySegmentIndex, archive.ID)
	}
	if archive.Height < MinArchivalHeight {
		return fmt.Errorf("%w: archive %s (height=%d)", ErrResolutionInvariant, archive.ID, archive.Height)
	}

	if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
		return fmt.Errorf("transcode: initial scratch quota check: %w", err)
	}

	jobDir, err := w.quota.EnsureDir(filepath.Join("transcode", archive.ID.String()))
	if err != nil {
		return fmt.Errorf("transcode: create job scratch dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(jobDir)
	}()

	chunks := BuildChunkPlan(segIdx, chapters, w.cfg.TranscodeChunkTargetSec, w.cfg)
	if len(chunks) == 0 {
		return fmt.Errorf("%w: archive %s", ErrZeroChunks, archive.ID)
	}

	fps := archive.FPS
	if fps <= 0 {
		fps = segIdx.FPS
	}
	if fps <= 0 {
		fps = 60.0
	}

	preset := w.cfg.SVTAV1Preset
	if preset <= 0 || preset > 13 {
		preset = 5
	}

	isFMP4Source := strings.EqualFold(segIdx.Container, "fmp4")
	var sourceInitPath string
	if isFMP4Source {
		if strings.TrimSpace(segIdx.InitKey) == "" {
			return fmt.Errorf("%w: fmp4 source archive %s", ErrMissingInitKey, archive.ID)
		}
		sourceInitPath = filepath.Join(jobDir, "source_init.mp4")
		if _, err := w.storage.DownloadToFile(ctx, segIdx.InitKey, sourceInitPath); err != nil {
			return fmt.Errorf("transcode: download source init.mp4: %w", err)
		}
	}

	hb, hasHB := jobs.HeartbeatFromContext(ctx)
	reportHB := func(current, total, pct int, msg string) {
		if !hasHB {
			return
		}
		pct = max(0, min(100, pct))
		if err := hb(&jobs.JobProgress{
			Current: current,
			Total:   total,
			Pct:     pct,
			Message: msg,
		}); err != nil && ctx.Err() == nil {
			w.logger.Warn("failed to report AV1 DAG job heartbeat", "archive_id", archive.ID, "err", err)
		}
	}
	reportHB(0, len(chunks), 0, fmt.Sprintf("Encoding AV1 chunk 0/%d", len(chunks)))

	startTime := time.Now()
	w.logger.Info("starting chapter-adaptive AV1 transcode",
		"archive_id", archive.ID,
		"chunks", len(chunks),
		"workers", w.cfg.TranscodeWorkers,
		"preset", preset,
		"width", archive.Width,
		"height", archive.Height,
		"fps", fps,
	)

	chunkOutputs, err := w.encodeChunksParallel(ctx, chunks, jobDir, isFMP4Source, sourceInitPath, preset, fps, reportHB)
	if err != nil {
		return err
	}

	// Stage 2b: Concatenate ordered chunks directly into CMAF HLS fMP4.
	reportHB(len(chunks), len(chunks), 88, "Packaging CMAF fMP4")
	if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
		return fmt.Errorf("transcode: scratch quota check before CMAF packaging: %w", err)
	}

	pkgDir := filepath.Join(jobDir, "cmaf")
	if err := os.MkdirAll(pkgDir, 0o750); err != nil {
		return fmt.Errorf("transcode: create cmaf output dir: %w", err)
	}

	chunksConcatPath := filepath.Join(jobDir, "chunks_concat.txt")
	if err := mediautil.WriteConcatList(chunksConcatPath, chunkOutputs); err != nil {
		return fmt.Errorf("transcode: write chunk concat list: %w", err)
	}

	gopSec := w.cfg.SVTAV1GOPSeconds
	if gopSec <= 0 {
		gopSec = 4
	}
	playlistPath := filepath.Join(pkgDir, "playlist.m3u8")
	segPattern := filepath.Join(pkgDir, "seg_%06d.m4s")

	pkgArgs := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", chunksConcatPath,
		"-c", "copy",
		"-f", "hls",
		"-hls_time", strconv.Itoa(gopSec),
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", segPattern,
		playlistPath,
	}
	if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, pkgArgs); err != nil {
		return fmt.Errorf("transcode: CMAF fMP4 packaging failed: %w", err)
	}

	// Purge intermediate chunk MP4s immediately to reclaim tmpfs before upload.
	for _, cp := range chunkOutputs {
		_ = os.Remove(cp)
	}

	playlistBytes, err := os.ReadFile(playlistPath)
	if err != nil {
		return fmt.Errorf("transcode: read packaged playlist.m3u8: %w", err)
	}

	av1Index, err := ParsePackagedPlaylist(
		playlistBytes,
		archive.ID.String(),
		archive.Width,
		archive.Height,
		fps,
		func(filename string) (int64, error) {
			st, statErr := os.Stat(filepath.Join(pkgDir, filename))
			if statErr != nil {
				return 0, statErr
			}
			return st.Size(), nil
		},
	)
	if err != nil {
		return fmt.Errorf("transcode: parse packaged playlist.m3u8: %w", err)
	}

	// Mandatory Verification Gate: ffprobe init.mp4 + seg_000000.m4s (and last segment) + total duration parity.
	reportHB(len(chunks), len(chunks), 92, "Verifying 1080p60 AV1")
	expectedDurationMS := segIdx.TotalDurationMS
	if expectedDurationMS <= 0 {
		expectedDurationMS = archive.DurationMS
	}
	if err := w.verifyPackagedCMAF(ctx, jobDir, pkgDir, av1Index, archive.Width, archive.Height, expectedDurationMS); err != nil {
		return fmt.Errorf("transcode: mandatory AV1 verification gate failed: %w", err)
	}

	var avgVMAF float64
	if w.cfg.TranscodeSampleVMAF {
		if score, vErr := w.samplePackagedVMAF(ctx, jobDir, pkgDir, av1Index, segIdx, isFMP4Source, sourceInitPath); vErr != nil {
			w.logger.Warn("sampled VMAF verification failed (non-fatal)", "archive_id", archive.ID, "err", vErr)
		} else if score > 0 {
			avgVMAF = score
		}
	}

	// Upload CMAF fMP4 assets to MinIO under archives/{id}/av1/.
	reportHB(len(chunks), len(chunks), 95, "Uploading to MinIO")
	av1Prefix := fmt.Sprintf("archives/%s/av1", archive.ID)
	av1PrefixDir := av1Prefix + "/"
	initKey := av1Prefix + "/init.mp4"
	playlistKey := av1Prefix + "/playlist.m3u8"
	segIndexKey := av1Prefix + "/segments.json"

	// Best-effort cleanup of any stale objects from prior interrupted attempts before uploading fresh assets.
	if deleted, delErr := w.storage.DeletePrefix(ctx, av1PrefixDir); delErr != nil && !storage.IsNotFound(delErr) {
		w.logger.Warn("failed to clean stale av1 prefix before upload",
			"archive_id", archive.ID,
			"prefix", av1PrefixDir,
			"err", delErr,
		)
	} else if deleted > 0 {
		w.logger.Info("cleaned stale av1 prefix objects before upload",
			"archive_id", archive.ID,
			"prefix", av1PrefixDir,
			"deleted", deleted,
		)
	}

	// Compensating best-effort cleanup if upload, HEAD verification, or PromoteAV1 fails
	// or is cancelled so partial AV1 chunks never orphan in MinIO.
	promoted := false
	uploadedAV1 := false
	defer func() {
		if !uploadedAV1 || promoted {
			return
		}
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), av1CleanupTimeout)
		defer cleanCancel()
		if deleted, delErr := w.storage.DeletePrefix(cleanCtx, av1PrefixDir); delErr != nil && !storage.IsNotFound(delErr) {
			w.logger.Warn("failed to clean partial av1 prefix after unpromoted failure",
				"archive_id", archive.ID,
				"prefix", av1PrefixDir,
				"err", delErr,
			)
		} else if deleted > 0 {
			w.logger.Info("cleaned partial av1 prefix after unpromoted failure",
				"archive_id", archive.ID,
				"prefix", av1PrefixDir,
				"deleted", deleted,
			)
		}
	}()

	uploadedAV1 = true
	initLocalPath := filepath.Join(pkgDir, "init.mp4")
	initSize, err := w.storage.PutFile(ctx, initKey, initLocalPath, "video/mp4")
	if err != nil {
		return fmt.Errorf("transcode: upload init.mp4: %w", err)
	}

	segsSize, err := w.uploadSegments(ctx, pkgDir, av1Index.Segments, cmafUploadConcurrency)
	if err != nil {
		return fmt.Errorf("transcode: upload CMAF segments: %w", err)
	}

	playlistSize, err := w.storage.PutFile(ctx, playlistKey, playlistPath, "application/vnd.apple.mpegurl")
	if err != nil {
		return fmt.Errorf("transcode: upload playlist.m3u8: %w", err)
	}

	if err := w.storage.PutSegmentIndex(ctx, segIndexKey, av1Index); err != nil {
		return fmt.Errorf("transcode: upload av1 segments.json: %w", err)
	}

	// Stage 3: Verify HEAD on playlist.m3u8 and segments.json before atomic DB promotion.
	if _, err := w.storage.Head(ctx, playlistKey); err != nil {
		return fmt.Errorf("transcode: HEAD verification failed for %q: %w", playlistKey, err)
	}
	segIndexInfo, err := w.storage.Head(ctx, segIndexKey)
	if err != nil {
		return fmt.Errorf("transcode: HEAD verification failed for %q: %w", segIndexKey, err)
	}

	archivedSizeBytes := initSize + segsSize + playlistSize + segIndexInfo.Size

	if err := w.store.PromoteAV1(ctx, db.PromoteAV1Params{
		ArchiveID:         archive.ID,
		HLSAV1Key:         playlistKey,
		SegmentIndexKey:   segIndexKey,
		ArchivedSizeBytes: archivedSizeBytes,
	}); err != nil {
		return fmt.Errorf("transcode: atomic DB promotion to AV1 failed: %w", err)
	}
	promoted = true

	reportHB(len(chunks), len(chunks), 100, "Promoted to AV1")
	w.publishArchiveUpdated(archive.ID, map[string]any{
		"status":              db.StatusReady,
		"active_codec":        db.CodecAV1,
		"archived_size_bytes": archivedSizeBytes,
		"reason":              "promoted_av1",
	})

	elapsed := time.Since(startTime)
	metrics.TranscodeDurationSeconds.WithLabelValues("av1").Observe(elapsed.Seconds())
	if elapsed > 0 && archive.DurationMS > 0 {
		metrics.TranscodeRealtimeFactor.Set((float64(archive.DurationMS) / 1000.0) / elapsed.Seconds())
	}
	if archive.SourceSizeBytes > 0 {
		metrics.TranscodeBytesTotal.WithLabelValues("input_h264").Add(float64(archive.SourceSizeBytes))
	}
	if archivedSizeBytes > 0 {
		metrics.TranscodeBytesTotal.WithLabelValues("output_av1").Add(float64(archivedSizeBytes))
	}

	w.logger.Info("promoted archive to AV1",
		"archive_id", archive.ID,
		"segments", len(av1Index.Segments),
		"archived_bytes", archivedSizeBytes,
		"source_bytes", archive.SourceSizeBytes,
		"avg_vmaf", avgVMAF,
		"elapsed", elapsed.Round(time.Second),
	)
	return nil
}

func (w *Worker) verifyPackagedCMAF(
	ctx context.Context,
	jobDir string,
	pkgDir string,
	av1Index *storage.SegmentIndex,
	expectedWidth int,
	expectedHeight int,
	expectedTotalDurationMS int64,
) error {
	if av1Index == nil || len(av1Index.Segments) == 0 {
		return fmt.Errorf("packaged CMAF index has no segments")
	}

	initPath := filepath.Join(pkgDir, "init.mp4")
	initInfo, err := os.Stat(initPath)
	if err != nil {
		return fmt.Errorf("missing init.mp4: %w", err)
	}
	if initInfo.Size() == 0 {
		return fmt.Errorf("init.mp4 is empty")
	}

	firstSegFile := filepath.Base(av1Index.Segments[0].Key)
	verifyFirstPath := filepath.Join(jobDir, "verify_first.mp4")
	defer func() { _ = os.Remove(verifyFirstPath) }()

	if err := mediautil.ConcatFilesBinary(verifyFirstPath, initPath, filepath.Join(pkgDir, firstSegFile)); err != nil {
		return fmt.Errorf("assemble first probe sample: %w", err)
	}

	if _, err := VerifyAV1Output(
		ctx,
		w.cfg.FFprobeBin,
		verifyFirstPath,
		expectedWidth,
		expectedHeight,
		av1Index.Segments[0].DurationMS,
	); err != nil {
		return fmt.Errorf("first segment probe: %w", err)
	}

	// Also verify the final segment when there are multiple segments to catch mid-stream drift.
	if len(av1Index.Segments) > 1 {
		lastSeg := av1Index.Segments[len(av1Index.Segments)-1]
		lastSegFile := filepath.Base(lastSeg.Key)
		verifyLastPath := filepath.Join(jobDir, "verify_last.mp4")
		defer func() { _ = os.Remove(verifyLastPath) }()

		if err := mediautil.ConcatFilesBinary(verifyLastPath, initPath, filepath.Join(pkgDir, lastSegFile)); err != nil {
			return fmt.Errorf("assemble final probe sample: %w", err)
		}
		if _, err := VerifyAV1Output(ctx, w.cfg.FFprobeBin, verifyLastPath, expectedWidth, expectedHeight, 0); err != nil {
			return fmt.Errorf("final segment probe: %w", err)
		}
	}

	if err := ValidateDurationParity(av1Index.TotalDurationMS, expectedTotalDurationMS); err != nil {
		return fmt.Errorf("packaged playlist total duration: %w", err)
	}

	return nil
}

func (w *Worker) uploadSegments(
	ctx context.Context,
	pkgDir string,
	segs []storage.SegmentEntry,
	concurrency int,
) (int64, error) {
	if len(segs) == 0 {
		return 0, nil
	}
	var totalBytes atomic.Int64
	err := mediautil.RunPool(ctx, segs, concurrency, func(ctx context.Context, seg storage.SegmentEntry) error {
		localPath := filepath.Join(pkgDir, filepath.Base(seg.Key))
		n, putErr := w.storage.PutFile(ctx, seg.Key, localPath, "video/iso.segment")
		if putErr != nil {
			return fmt.Errorf("upload %q: %w", seg.Key, putErr)
		}
		totalBytes.Add(n)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return totalBytes.Load(), nil
}

// samplePackagedVMAF measures sampled VMAF on the first packaged CMAF segment against
// the corresponding source slice when TranscodeSampleVMAF is enabled.
func (w *Worker) samplePackagedVMAF(
	ctx context.Context,
	jobDir string,
	pkgDir string,
	av1Index *storage.SegmentIndex,
	srcIdx *storage.SegmentIndex,
	isFMP4Source bool,
	sourceInitPath string,
) (float64, error) {
	if len(av1Index.Segments) == 0 || len(srcIdx.Segments) == 0 {
		return 0, fmt.Errorf("empty segment list")
	}

	sampleDir := filepath.Join(jobDir, "vmaf_sample")
	if err := os.MkdirAll(sampleDir, 0o750); err != nil {
		return 0, err
	}
	defer func() { _ = os.RemoveAll(sampleDir) }()

	seg := av1Index.Segments[0]
	distPath := filepath.Join(sampleDir, "dist.mp4")
	if err := mediautil.ConcatFilesBinary(distPath, filepath.Join(pkgDir, "init.mp4"), filepath.Join(pkgDir, filepath.Base(seg.Key))); err != nil {
		return 0, err
	}

	firstIdx, lastIdx, ok := srcIdx.FindOverlappingRange(0, seg.DurationMS+1000)
	if !ok {
		return 0, fmt.Errorf("no source segments overlapping sample window")
	}
	srcFiles, err := downloadSegmentsConcurrent(ctx, w.storage, srcIdx.Segments[firstIdx:lastIdx+1], sampleDir, 2)
	if err != nil {
		return 0, err
	}

	var refInput string
	if isFMP4Source {
		refInput = filepath.Join(sampleDir, "ref.mp4")
		sources := append([]string{sourceInitPath}, srcFiles...)
		if err := mediautil.ConcatFilesBinary(refInput, sources...); err != nil {
			return 0, err
		}
	} else {
		refInput = filepath.Join(sampleDir, "ref.mp4")
		refArgs := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
		runs := groupSegmentsForConcat(srcFiles, nil, inspectMPEGTSSegment)
		if len(runs[0].Paths) == 1 {
			refArgs = append(refArgs, "-i", runs[0].Paths[0])
		} else {
			refList := filepath.Join(sampleDir, "ref.txt")
			if err := mediautil.WriteConcatList(refList, runs[0].Paths); err != nil {
				return 0, err
			}
			refArgs = append(refArgs, "-f", "concat", "-safe", "0", "-i", refList)
		}
		refArgs = append(refArgs,
			"-map", "0:v:0", "-map", "0:a:0",
			"-t", mediautil.FormatSecondsArg(seg.DurationMS),
			"-c", "copy", "-bsf:a", "aac_adtstoasc",
			refInput,
		)
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, refArgs); err != nil {
			return 0, err
		}
	}

	vmafJSONPath := filepath.Join(sampleDir, "vmaf.json")
	stats, err := computeVMAF(ctx, w.cfg.FFmpegBin, distPath, refInput, vmafJSONPath, 4)
	if err != nil {
		return 0, err
	}
	return stats.Mean, nil
}
