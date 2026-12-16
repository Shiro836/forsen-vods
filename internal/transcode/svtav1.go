package transcode

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	cmafUploadConcurrency = 8
	chunkDownloadConc     = 4
)

// TranscodeArchiveAV1 executes Stage 2 & Stage 3 for an archive:
//   - Plans chapter-adaptive chunks split strictly on segment/chapter/discontinuity boundaries
//   - Encodes chunks in parallel with SVT-AV1 (10-bit BT.709, zero downscaling, AAC-LC copy)
//   - Packages chunks into CMAF HLS fMP4 (init.mp4 + seg_XXXXXX.m4s + playlist.m3u8)
//   - Runs mandatory ffprobe 1080p + codec + duration verification gate
//   - Uploads CMAF assets & segments.json to MinIO, verifies HEAD, and promotes atomically in DB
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
		return fmt.Errorf("transcode: archive %s has empty segment index", archive.ID)
	}
	if archive.Height < MinArchivalHeight {
		return fmt.Errorf("transcode: archive %s violates 1080p source invariant (height=%d)", archive.ID, archive.Height)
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
		return fmt.Errorf("transcode: archive %s produced zero chunks", archive.ID)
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
			return fmt.Errorf("transcode: fmp4 source archive %s missing init_key", archive.ID)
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
		if pct < 0 {
			pct = 0
		}
		if pct > 100 {
			pct = 100
		}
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
	if err := writeConcatList(chunksConcatPath, chunkOutputs); err != nil {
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
	if err := runFFmpeg(ctx, w.cfg.FFmpegBin, pkgArgs); err != nil {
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
	initKey := av1Prefix + "/init.mp4"
	playlistKey := av1Prefix + "/playlist.m3u8"
	segIndexKey := av1Prefix + "/segments.json"

	initLocalPath := filepath.Join(pkgDir, "init.mp4")
	initSize, err := w.storage.PutFile(ctx, initKey, initLocalPath, "video/mp4")
	if err != nil {
		return fmt.Errorf("transcode: upload init.mp4: %w", err)
	}

	segsSize, err := w.uploadSegmentsConcurrent(ctx, pkgDir, av1Index.Segments, cmafUploadConcurrency)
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

	reportHB(len(chunks), len(chunks), 100, "Promoted to AV1")
	w.publishArchiveUpdated(archive.ID, map[string]any{
		"status":              db.StatusReady,
		"active_codec":        db.CodecAV1,
		"archived_size_bytes": archivedSizeBytes,
		"reason":              "promoted_av1",
	})

	w.logger.Info("promoted archive to AV1",
		"archive_id", archive.ID,
		"segments", len(av1Index.Segments),
		"archived_bytes", archivedSizeBytes,
		"source_bytes", archive.SourceSizeBytes,
		"avg_vmaf", avgVMAF,
		"elapsed", time.Since(startTime).Round(time.Second),
	)
	return nil
}

func (w *Worker) encodeChunksParallel(
	ctx context.Context,
	chunks []ChunkPlan,
	jobDir string,
	isFMP4Source bool,
	sourceInitPath string,
	preset int,
	fps float64,
	reportHB func(current, total, pct int, msg string),
) ([]string, error) {
	useNVENC := strings.EqualFold(strings.TrimSpace(w.cfg.TranscodeEncoder), "nvenc")
	workerCount := w.cfg.TranscodeWorkers
	var gpuSlots []int
	if useNVENC {
		gpuSlots = w.cfg.NVENCSlots
		if len(gpuSlots) == 0 {
			gpuSlots = []int{0}
		}
		workerCount = len(gpuSlots)
	}
	if workerCount < 1 {
		workerCount = 1
	}
	if workerCount > len(chunks) {
		workerCount = len(chunks)
	}

	outputs := make([]string, len(chunks))
	for i := range chunks {
		outputs[i] = filepath.Join(jobDir, fmt.Sprintf("chunk_%05d.mp4", i))
	}

	poolCtx, poolCancel := context.WithCancel(ctx)
	defer poolCancel()

	workCh := make(chan ChunkPlan, len(chunks))
	for _, ch := range chunks {
		workCh <- ch
	}
	close(workCh)

	var (
		wg          sync.WaitGroup
		errOnce     sync.Once
		firstErr    error
		doneCounter atomic.Int64
	)

	for workerIdx := 0; workerIdx < workerCount; workerIdx++ {
		wg.Add(1)
		slotGPU := -1
		if useNVENC && workerIdx < len(gpuSlots) {
			slotGPU = gpuSlots[workerIdx]
		}
		go func(gpuIdx int) {
			defer wg.Done()
			for ch := range workCh {
				if poolCtx.Err() != nil {
					return
				}

				if err := w.encodeSingleChunk(poolCtx, ch, jobDir, outputs[ch.Index], isFMP4Source, sourceInitPath, preset, fps, gpuIdx); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("transcode: chunk %d (profile=%s): %w", ch.Index, ch.Profile.Name, err)
						poolCancel()
					})
					return
				}

				done := int(doneCounter.Add(1))
				if reportHB != nil {
					hbPct := (done * 85) / len(chunks)
					reportHB(done, len(chunks), hbPct, fmt.Sprintf("Encoding AV1 chunk %d/%d", done, len(chunks)))
				}
			}
		}(slotGPU)
	}

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return outputs, nil
}

func (w *Worker) encodeSingleChunk(
	ctx context.Context,
	ch ChunkPlan,
	jobDir string,
	outMP4 string,
	isFMP4Source bool,
	sourceInitPath string,
	preset int,
	fps float64,
	nvencGPU int,
) error {
	if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
		return fmt.Errorf("scratch quota check: %w", err)
	}

	chunkDir := filepath.Join(jobDir, fmt.Sprintf("c_%05d", ch.Index))
	if err := os.MkdirAll(chunkDir, 0o750); err != nil {
		return fmt.Errorf("mkdir chunk scratch %q: %w", chunkDir, err)
	}
	// Always delete source segment scratch immediately once this chunk finishes or fails.
	defer func() {
		_ = os.RemoveAll(chunkDir)
	}()

	localSegs, err := downloadSegmentsConcurrent(ctx, w.storage, ch.Segments, chunkDir, chunkDownloadConc)
	if err != nil {
		return fmt.Errorf("download chunk segments: %w", err)
	}

	if isFMP4Source {
		inputPath := filepath.Join(chunkDir, "input.mp4")
		sources := make([]string, 0, len(localSegs)+1)
		sources = append(sources, sourceInitPath)
		sources = append(sources, localSegs...)
		if err := concatFilesBinary(inputPath, sources...); err != nil {
			return fmt.Errorf("concat fmp4 chunk input: %w", err)
		}
		return w.encodeChunkInput(ctx, inputPath, outMP4, true, false, ch.Profile, preset, fps, nvencGPU)
	}

	durationsMS := make([]int64, len(ch.Segments))
	for i, seg := range ch.Segments {
		durationsMS[i] = seg.DurationMS
	}

	return w.encodeLocalMPEGTSSegments(ctx, ch.Index, chunkDir, localSegs, durationsMS, outMP4, ch.Profile, preset, fps, nvencGPU)
}

func (w *Worker) encodeLocalMPEGTSSegments(
	ctx context.Context,
	chunkIndex int,
	chunkDir string,
	localSegs []string,
	durationsMS []int64,
	outMP4 string,
	prof Profile,
	preset int,
	fps float64,
	nvencGPU int,
) error {
	// Group MPEG-TS segments by PAT/PMT stream layout (including 0x15 timed_id3) and
	// monotonic PES PTS so mixed-PID, stream-count, or PTS-reset boundaries never collide
	// inside a single ffmpeg -f concat invocation.
	runs := groupSegmentsForConcat(localSegs, durationsMS, inspectMPEGTSSegment)
	if len(runs) == 1 {
		if len(runs[0].Paths) == 1 {
			return w.encodeChunkInput(ctx, runs[0].Paths[0], outMP4, false, false, prof, preset, fps, nvencGPU)
		}
		inputPath := filepath.Join(chunkDir, "list.txt")
		if err := writeConcatList(inputPath, runs[0].Paths); err != nil {
			return fmt.Errorf("write chunk concat list: %w", err)
		}
		return w.encodeChunkInput(ctx, inputPath, outMP4, false, true, prof, preset, fps, nvencGPU)
	}

	w.logger.Info("chunk contains mixed MPEG-TS stream layouts or PTS discontinuities; encoding uniform runs separately",
		"chunk_index", chunkIndex,
		"runs", len(runs),
		"segments", len(localSegs),
	)
	partMP4s := make([]string, len(runs))
	for i, run := range runs {
		partMP4 := filepath.Join(chunkDir, fmt.Sprintf("part_%03d.mp4", i))
		if len(run.Paths) == 1 {
			if err := w.encodeChunkInput(ctx, run.Paths[0], partMP4, false, false, prof, preset, fps, nvencGPU); err != nil {
				return fmt.Errorf("encode chunk part %d/%d: %w", i+1, len(runs), err)
			}
		} else {
			listPath := filepath.Join(chunkDir, fmt.Sprintf("list_part_%03d.txt", i))
			if err := writeConcatList(listPath, run.Paths); err != nil {
				return fmt.Errorf("write chunk part %d concat list: %w", i, err)
			}
			if err := w.encodeChunkInput(ctx, listPath, partMP4, false, true, prof, preset, fps, nvencGPU); err != nil {
				return fmt.Errorf("encode chunk part %d/%d: %w", i+1, len(runs), err)
			}
		}
		partMP4s[i] = partMP4
	}

	partsListPath := filepath.Join(chunkDir, "parts_concat.txt")
	if err := writeConcatList(partsListPath, partMP4s); err != nil {
		return fmt.Errorf("write chunk parts concat list: %w", err)
	}
	concatArgs := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", partsListPath,
		"-c", "copy",
		"-movflags", "+faststart",
		outMP4,
	}
	if err := runFFmpeg(ctx, w.cfg.FFmpegBin, concatArgs); err != nil {
		return fmt.Errorf("concat encoded chunk parts: %w", err)
	}
	return nil
}

func (w *Worker) encodeChunkInput(
	ctx context.Context,
	inputPath string,
	outMP4 string,
	isFMP4Source bool,
	useConcat bool,
	prof Profile,
	preset int,
	fps float64,
	nvencGPU int,
) error {
	if nvencGPU >= 0 {
		args := buildNVENCAV1ChunkArgs(inputPath, outMP4, isFMP4Source, useConcat, prof, fps, w.cfg)
		if err := runFFmpeg(ctx, w.cfg.FFmpegBin, args, fmt.Sprintf("CUDA_VISIBLE_DEVICES=%d", nvencGPU)); err != nil {
			return fmt.Errorf("ffmpeg av1_nvenc(gpu=%d) encode: %w", nvencGPU, err)
		}
		return nil
	}

	args := buildSVTAV1ChunkArgs(inputPath, outMP4, isFMP4Source, useConcat, prof, preset, fps, w.cfg)
	if err := runFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
		return fmt.Errorf("ffmpeg libsvtav1 encode: %w", err)
	}
	return nil
}

// buildNVENCAV1ChunkArgs constructs the exact FFmpeg command line for a single Ada Lovelace
// av1_nvenc archival chunk using a zero-copy CUDA decode -> scale_cuda=format=p010le -> av1_nvenc
// pipeline (eliminating PCIe frame round-trips and CPU swscale), locking identical 10-bit BT.709
// limited-range colorimetry and closed GOP keyint across every chunk for shared init.mp4
// compatibility, and copying AAC-LC audio untouched.
func buildNVENCAV1ChunkArgs(
	inputPath string,
	outMP4 string,
	isFMP4Source bool,
	useConcat bool,
	prof Profile,
	fps float64,
	cfg config.Config,
) []string {
	if fps <= 0 {
		fps = 60.0
	}
	gopSec := cfg.SVTAV1GOPSeconds
	if gopSec <= 0 {
		gopSec = 4
	}
	roundedFPS := int(math.Round(fps))
	if roundedFPS < 1 {
		roundedFPS = 60
	}
	keyint := roundedFPS * gopSec

	nvPreset := strings.TrimSpace(cfg.NVENCPreset)
	if nvPreset == "" {
		nvPreset = "p5"
	}
	nvTune := strings.TrimSpace(cfg.NVENCTune)
	if nvTune == "" {
		nvTune = "hq"
	}
	nvMultipass := strings.TrimSpace(cfg.NVENCMultipass)
	if nvMultipass == "" {
		nvMultipass = "disabled"
	}
	cq := prof.NVENCCQ
	if cq <= 0 {
		cq = 40
	}

	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-hwaccel", "cuda",
		"-hwaccel_output_format", "cuda",
	}
	if useConcat {
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath)
	} else {
		args = append(args, "-i", inputPath)
	}

	args = append(args,
		"-map", "0:v:0",
		"-map", "0:a:0",
		"-vf", "scale_cuda=format=p010le",
		"-c:v", "av1_nvenc",
		"-preset", nvPreset,
		"-tune", nvTune,
		"-multipass", nvMultipass,
		"-rc", "vbr",
		"-cq", strconv.Itoa(cq),
		"-b:v", "0",
		"-spatial-aq", "1",
		"-temporal-aq", "1",
		"-rc-lookahead", "32",
		"-b_ref_mode", "middle",
		"-g", strconv.Itoa(keyint),
		"-forced-idr", "1",
		"-color_primaries", "bt709",
		"-color_trc", "bt709",
		"-colorspace", "bt709",
		"-color_range", "tv",
		"-c:a", "copy",
	)
	if !isFMP4Source {
		args = append(args, "-bsf:a", "aac_adtstoasc")
	}
	args = append(args, "-movflags", "+faststart", outMP4)
	return args
}

// buildSVTAV1ChunkArgs constructs the exact FFmpeg command line for a single archival SVT-AV1 chunk.
// It applies ZERO scaling filters, locks identical 10-bit BT.709 colorimetry and closed GOP keyint
// across every chunk for shared init.mp4 compatibility, and copies AAC-LC audio untouched.
func buildSVTAV1ChunkArgs(
	inputPath string,
	outMP4 string,
	isFMP4Source bool,
	useConcat bool,
	prof Profile,
	preset int,
	fps float64,
	cfg config.Config,
) []string {
	if fps <= 0 {
		fps = 60.0
	}
	gopSec := cfg.SVTAV1GOPSeconds
	if gopSec <= 0 {
		gopSec = 4
	}
	roundedFPS := int(math.Round(fps))
	if roundedFPS < 1 {
		roundedFPS = 60
	}
	keyint := roundedFPS * gopSec

	lp := cfg.SVTAV1LP
	if lp < 0 {
		lp = 2
	}

	svtParams := fmt.Sprintf(
		"tune=0:scm=%d:fast-decode=1:film-grain=0:keyint=%d:irefresh-type=2:scd=1:lp=%d:pin=0:color-primaries=bt709:transfer-characteristics=bt709:matrix-coefficients=bt709:color-range=tv",
		prof.SCM,
		keyint,
		lp,
	)

	args := []string{"-hide_banner", "-loglevel", "error", "-y"}
	if useConcat {
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath)
	} else {
		args = append(args, "-i", inputPath)
	}

	args = append(args,
		"-map", "0:v:0",
		"-map", "0:a:0",
		"-pix_fmt", "yuv420p10le",
		"-c:v", "libsvtav1",
		"-preset", strconv.Itoa(preset),
		"-crf", strconv.Itoa(prof.CRF),
		"-svtav1-params", svtParams,
		"-c:a", "copy",
	)

	if !isFMP4Source {
		args = append(args, "-bsf:a", "aac_adtstoasc")
	}

	args = append(args, "-movflags", "+faststart", outMP4)
	return args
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

	if err := concatFilesBinary(verifyFirstPath, initPath, filepath.Join(pkgDir, firstSegFile)); err != nil {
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

		if err := concatFilesBinary(verifyLastPath, initPath, filepath.Join(pkgDir, lastSegFile)); err != nil {
			return fmt.Errorf("assemble final probe sample: %w", err)
		}
		if _, err := VerifyAV1Output(ctx, w.cfg.FFprobeBin, verifyLastPath, expectedWidth, expectedHeight, 0); err != nil {
			return fmt.Errorf("final segment probe: %w", err)
		}
	}

	// Verify total packaged duration against expected archive duration.
	if err := ValidateDurationParity(av1Index.TotalDurationMS, expectedTotalDurationMS); err != nil {
		return fmt.Errorf("packaged playlist total duration: %w", err)
	}

	return nil
}

func (w *Worker) uploadSegmentsConcurrent(
	ctx context.Context,
	pkgDir string,
	segs []storage.SegmentEntry,
	concurrency int,
) (int64, error) {
	if len(segs) == 0 {
		return 0, nil
	}
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > len(segs) {
		concurrency = len(segs)
	}

	upCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan storage.SegmentEntry, len(segs))
	for _, s := range segs {
		jobs <- s
	}
	close(jobs)

	var (
		wg         sync.WaitGroup
		errOnce    sync.Once
		firstErr   error
		totalBytes atomic.Int64
	)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seg := range jobs {
				if upCtx.Err() != nil {
					return
				}
				localPath := filepath.Join(pkgDir, filepath.Base(seg.Key))
				n, err := w.storage.PutFile(upCtx, seg.Key, localPath, "video/iso.segment")
				if err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("upload %q: %w", seg.Key, err)
						cancel()
					})
					return
				}
				totalBytes.Add(n)
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return 0, firstErr
	}
	if err := ctx.Err(); err != nil {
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

	// Compare the first segment (typically 4s) for a lightweight post-encode quality sanity score.
	seg := av1Index.Segments[0]
	distPath := filepath.Join(sampleDir, "dist.mp4")
	if err := concatFilesBinary(distPath, filepath.Join(pkgDir, "init.mp4"), filepath.Join(pkgDir, filepath.Base(seg.Key))); err != nil {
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
		if err := concatFilesBinary(refInput, sources...); err != nil {
			return 0, err
		}
	} else {
		refInput = filepath.Join(sampleDir, "ref.mp4")
		refArgs := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
		runs := groupSegmentsForConcat(srcFiles, nil, inspectMPEGTSSegment)
		if len(runs) == 1 && len(runs[0].Paths) == 1 {
			refArgs = append(refArgs, "-i", runs[0].Paths[0])
		} else if len(runs) == 1 {
			refList := filepath.Join(sampleDir, "ref.txt")
			if err := writeConcatList(refList, runs[0].Paths); err != nil {
				return 0, err
			}
			refArgs = append(refArgs, "-f", "concat", "-safe", "0", "-i", refList)
		} else {
			// Multiple layouts inside the first 4s sample window: compare against the first uniform run.
			if len(runs[0].Paths) == 1 {
				refArgs = append(refArgs, "-i", runs[0].Paths[0])
			} else {
				refList := filepath.Join(sampleDir, "ref.txt")
				if err := writeConcatList(refList, runs[0].Paths); err != nil {
					return 0, err
				}
				refArgs = append(refArgs, "-f", "concat", "-safe", "0", "-i", refList)
			}
		}
		refArgs = append(refArgs,
			"-map", "0:v:0", "-map", "0:a:0",
			"-t", formatSecondsArg(seg.DurationMS),
			"-c", "copy", "-bsf:a", "aac_adtstoasc",
			refInput,
		)
		if err := runFFmpeg(ctx, w.cfg.FFmpegBin, refArgs); err != nil {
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

// ParsePackagedPlaylist parses a generated CMAF fMP4 HLS playlist.m3u8 into a storage.SegmentIndex.
// sizeLookup may be nil (leaving SegmentEntry.Bytes as 0) or return the local file byte size for each filename.
func ParsePackagedPlaylist(
	playlistData []byte,
	archiveID string,
	width, height int,
	fps float64,
	sizeLookup func(filename string) (int64, error),
) (*storage.SegmentIndex, error) {
	if strings.TrimSpace(archiveID) == "" {
		return nil, fmt.Errorf("archiveID is required")
	}

	prefix := fmt.Sprintf("archives/%s/av1/", archiveID)
	var (
		initURI        string
		segments       []storage.SegmentEntry
		pendingDurSec  float64
		hasPendingDur  bool
		pendingDiscont bool
		cumSec         float64
		prevEndMS      int64
	)

	scanner := bufio.NewScanner(bytes.NewReader(playlistData))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			switch {
			case strings.HasPrefix(line, "#EXT-X-MAP:"):
				uri := extractQuotedAttr(line, "URI")
				if uri != "" {
					initURI = uri
				}
			case strings.HasPrefix(line, "#EXTINF:"):
				rest := strings.TrimPrefix(line, "#EXTINF:")
				durPart, _, _ := strings.Cut(rest, ",")
				durSec, err := strconv.ParseFloat(strings.TrimSpace(durPart), 64)
				if err != nil || durSec < 0 || math.IsNaN(durSec) || math.IsInf(durSec, 0) {
					return nil, fmt.Errorf("invalid #EXTINF duration in line %q", line)
				}
				pendingDurSec = durSec
				hasPendingDur = true
			case line == "#EXT-X-DISCONTINUITY":
				pendingDiscont = true
			}
			continue
		}

		if !hasPendingDur {
			return nil, fmt.Errorf("segment URI %q without preceding #EXTINF", line)
		}

		filename := filepath.Base(line)
		var sizeBytes int64
		if sizeLookup != nil {
			sz, err := sizeLookup(filename)
			if err != nil {
				return nil, fmt.Errorf("stat segment %q: %w", filename, err)
			}
			sizeBytes = sz
		}

		cumSec += pendingDurSec
		nextEndMS := int64(math.Round(cumSec * 1000))
		durMS := nextEndMS - prevEndMS
		if durMS < 0 {
			durMS = 0
		}

		segments = append(segments, storage.SegmentEntry{
			Seq:           len(segments),
			Key:           prefix + filename,
			StartMS:       prevEndMS,
			DurationMS:    durMS,
			Bytes:         sizeBytes,
			Discontinuity: pendingDiscont,
		})

		prevEndMS = nextEndMS
		hasPendingDur = false
		pendingDiscont = false
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan playlist: %w", err)
	}

	if initURI == "" {
		return nil, fmt.Errorf("packaged playlist missing #EXT-X-MAP init URI")
	}
	if len(segments) == 0 {
		return nil, fmt.Errorf("packaged playlist contains zero segments")
	}

	return &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
		ArchiveID:       archiveID,
		Codec:           db.CodecAV1,
		Container:       "fmp4",
		Width:           width,
		Height:          height,
		FPS:             fps,
		InitKey:         prefix + filepath.Base(initURI),
		TotalDurationMS: prevEndMS,
		Segments:        segments,
	}, nil
}

func extractQuotedAttr(line, attr string) string {
	needle := attr + `="`
	idx := strings.Index(line, needle)
	if idx < 0 {
		return ""
	}
	rest := line[idx+len(needle):]
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		return ""
	}
	return rest[:end]
}
