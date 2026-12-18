package transcode

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	RemoteJobVersion          = 1
	defaultRemoteDownloadConc = 16
	remoteSegmentTimeout      = 45 * time.Second
	remoteSegmentMaxBytes     = 128 << 20 // 128 MiB safety cap per .ts segment
	remoteSegmentMaxAttempts  = 5
	remoteUploadMaxAttempts     = 4
	remoteUploadMaxBusyAttempts = 40 // ~20m at 30s Retry-After so finished transcodes wait for a serv2 upload slot
	remoteUploadDefaultBusyWait = 30 * time.Second
	remoteUploadMaxRetryAfter   = 120 * time.Second
	remoteUploadTimeout         = 2 * time.Hour
	remoteSpriteWorkers       = 8
)

// RemoteJobManifest is a self-contained job specification emitted by prepare-remote
// on serv2 and executed by remote-transcode on an untrusted GPU worker (e.g. Vast.ai).
// It contains zero Twitch/DB/MinIO credentials — only pre-resolved public CDN .ts URLs
// and a short-lived bearer token scoped strictly to uploading this archive's AV1 bundle.
type RemoteJobManifest struct {
	Version         int                 `json:"version"`
	ArchiveID       string              `json:"archive_id"`
	TwitchVODID     string              `json:"twitch_vod_id"`
	Title           string              `json:"title"`
	Width           int                 `json:"width"`
	Height          int                 `json:"height"`
	FPS             float64             `json:"fps"`
	DurationMS      int64               `json:"duration_ms"`
	UploadURL       string              `json:"upload_url"`
	UploadToken     string              `json:"upload_token"`
	Segments        []RemoteSegment     `json:"segments"`
	Chapters        []db.ArchiveChapter `json:"chapters,omitempty"`
	SpriteEnabled   bool                `json:"sprite_enabled"`
	NVENCPreset     string              `json:"nvenc_preset"`
	NVENCTune       string              `json:"nvenc_tune"`
	NVENCMultipass  string              `json:"nvenc_multipass"`
	NVENCCQReact    int                 `json:"nvenc_cq_react"`
	NVENCCQGame2D   int                 `json:"nvenc_cq_game_2d"`
	NVENCCQGame3D   int                 `json:"nvenc_cq_game_3d"`
	ChunkTargetSec  int                 `json:"chunk_target_sec"`
	GOPSeconds      int                 `json:"gop_seconds"`
	SpriteInterval  int                 `json:"sprite_interval_sec"`
}

// RemoteSegment describes one Twitch VOD MPEG-TS segment to fetch from its public CDN URL.
type RemoteSegment struct {
	Seq           int    `json:"seq"`
	URL           string `json:"url"`
	DurationMS    int64  `json:"duration_ms"`
	Discontinuity bool   `json:"discontinuity,omitempty"`
	Muted         bool   `json:"muted,omitempty"`
	PDT           string `json:"pdt,omitempty"`
}

// RemoteBundleManifest is written as manifest.json inside the uploaded .tar bundle.
type RemoteBundleManifest struct {
	Version         int    `json:"version"`
	ArchiveID       string `json:"archive_id"`
	TwitchVODID     string `json:"twitch_vod_id"`
	SourceSizeBytes int64  `json:"source_size_bytes"`
	DurationMS      int64  `json:"duration_ms"`
	HasSprites      bool   `json:"has_sprites"`
}

// RemoteTranscodeOptions configures standalone remote worker execution.
type RemoteTranscodeOptions struct {
	WorkDir             string
	FFmpegBin           string
	FFprobeBin          string
	NVENCSlots          []int
	DownloadConcurrency int
	SkipUpload          bool
	KeepWorkDir         bool
	HTTPClient          *http.Client
	UploadClient        *http.Client
}

// RemoteTranscodeResult reports summary timings and byte sizes for a completed remote job.
type RemoteTranscodeResult struct {
	ArchiveID       string `json:"archive_id"`
	TwitchVODID     string `json:"twitch_vod_id"`
	SourceSizeBytes int64  `json:"source_size_bytes"`
	SegmentsEncoded int    `json:"segments_encoded"`
	HasSprites      bool   `json:"has_sprites"`
	DownloadMS      int64  `json:"download_ms"`
	EncodeMS        int64  `json:"encode_ms"`
	PackageMS       int64  `json:"package_ms"`
	UploadMS        int64  `json:"upload_ms"`
	TotalMS         int64  `json:"total_ms"`
	OutputDir       string `json:"output_dir,omitempty"`
}

// Validate checks that required fields on RemoteJobManifest are present and sane.
func (m *RemoteJobManifest) Validate(requireUpload bool) error {
	if m == nil {
		return errors.New("transcode: remote job manifest is nil")
	}
	if _, err := uuid.Parse(strings.TrimSpace(m.ArchiveID)); err != nil {
		return fmt.Errorf("transcode: invalid archive_id %q: %w", m.ArchiveID, err)
	}
	if m.Height < MinArchivalHeight {
		return fmt.Errorf("%w: remote job height %d < %d", ErrResolutionInvariant, m.Height, MinArchivalHeight)
	}
	if len(m.Segments) == 0 {
		return fmt.Errorf("%w: remote job has 0 segments", ErrEmptySegmentIndex)
	}
	if requireUpload {
		if strings.TrimSpace(m.UploadURL) == "" {
			return errors.New("transcode: remote job upload_url is required")
		}
		if strings.TrimSpace(m.UploadToken) == "" {
			return errors.New("transcode: remote job upload_token is required")
		}
	}
	return nil
}

// DetectNVENCSlots queries nvidia-smi to build an optimal NVENC_SLOTS list:
// 2 slots per single-NVENC GPU, 4 slots per dual-NVENC GPU, and 6 slots per triple-NVENC GPU.
func DetectNVENCSlots(ctx context.Context) ([]int, []string, error) {
	cmd := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=index,name", "--format=csv,noheader")
	out, err := cmd.Output()
	if err != nil {
		return nil, nil, fmt.Errorf("transcode: nvidia-smi probe failed: %w", err)
	}
	return ParseNVENCSlotsFromNvidiaSMI(string(out))
}

// ParseNVENCSlotsFromNvidiaSMI maps `nvidia-smi --query-gpu=index,name --format=csv,noheader`
// lines into balanced concurrent NVENC slot assignments.
func ParseNVENCSlotsFromNvidiaSMI(raw string) ([]int, []string, error) {
	var slots []int
	var names []string
	scanner := bufio.NewScanner(strings.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		idxStr, name, ok := strings.Cut(line, ",")
		if !ok {
			continue
		}
		idx, err := strconv.Atoi(strings.TrimSpace(idxStr))
		if err != nil || idx < 0 {
			continue
		}
		name = strings.TrimSpace(name)
		names = append(names, name)
		perGPU := nvencSlotsForGPUName(name)
		for range perGPU {
			slots = append(slots, idx)
		}
	}
	if len(slots) == 0 {
		return nil, nil, errors.New("transcode: no GPUs detected from nvidia-smi")
	}
	return slots, names, nil
}

func nvencSlotsForGPUName(name string) int {
	upper := strings.ToUpper(name)
	switch {
	case strings.Contains(upper, "5090"):
		return 6 // Blackwell GB202: 3x NVENC
	case strings.Contains(upper, "5080"),
		strings.Contains(upper, "5070 TI"),
		strings.Contains(upper, "4090"),
		strings.Contains(upper, "4080"),
		strings.Contains(upper, "4070 TI"),
		strings.Contains(upper, "L40"),
		strings.Contains(upper, "NVIDIA L4"),
		strings.Contains(upper, "6000 ADA"),
		strings.Contains(upper, "5000 ADA"):
		return 4 // Dual NVENC
	default:
		return 2 // Single NVENC (e.g. RTX 4060, 4060 Ti, 4070, 4070 SUPER, 4000 Ada)
	}
}

// RunRemoteTranscode downloads a VOD's pre-resolved .ts segments directly from Twitch CDN,
// encodes 8-bit BT.709 1080p60 AV1 CMAF via NVENC (and hover sprites + poster on CPU in parallel),
// runs the mandatory ffprobe verification gate, and streams the resulting uncompressed .tar bundle
// back to job.UploadURL with retries.
func RunRemoteTranscode(
	ctx context.Context,
	job *RemoteJobManifest,
	opts RemoteTranscodeOptions,
	logger *slog.Logger,
) (*RemoteTranscodeResult, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if err := job.Validate(!opts.SkipUpload); err != nil {
		return nil, err
	}

	totalStart := time.Now()
	cfg := config.Defaults()
	cfg.TranscodeEncoder = "nvenc"
	cfg.SpriteNVDECGPU = -1 // Keep sprite keyframe decode on CPU so NVDEC/NVENC stay 100% dedicated to AV1.
	if strings.TrimSpace(opts.FFmpegBin) != "" {
		cfg.FFmpegBin = strings.TrimSpace(opts.FFmpegBin)
	}
	if strings.TrimSpace(opts.FFprobeBin) != "" {
		cfg.FFprobeBin = strings.TrimSpace(opts.FFprobeBin)
	}
	if strings.TrimSpace(job.NVENCPreset) != "" {
		cfg.NVENCPreset = strings.TrimSpace(job.NVENCPreset)
	}
	if strings.TrimSpace(job.NVENCTune) != "" {
		cfg.NVENCTune = strings.TrimSpace(job.NVENCTune)
	}
	if strings.TrimSpace(job.NVENCMultipass) != "" {
		cfg.NVENCMultipass = strings.TrimSpace(job.NVENCMultipass)
	}
	if job.NVENCCQReact > 0 {
		cfg.NVENCCQReact = job.NVENCCQReact
	}
	if job.NVENCCQGame2D > 0 {
		cfg.NVENCCQGame2D = job.NVENCCQGame2D
	}
	if job.NVENCCQGame3D > 0 {
		cfg.NVENCCQGame3D = job.NVENCCQGame3D
	}
	if job.ChunkTargetSec >= 10 {
		cfg.TranscodeChunkTargetSec = job.ChunkTargetSec
	}
	if job.GOPSeconds >= 1 {
		cfg.SVTAV1GOPSeconds = job.GOPSeconds
	}
	if job.SpriteInterval >= 1 {
		cfg.SpriteIntervalSec = job.SpriteInterval
	}

	slots := opts.NVENCSlots
	if len(slots) == 0 {
		detected, names, err := DetectNVENCSlots(ctx)
		if err != nil {
			return nil, fmt.Errorf("transcode: auto-detect GPU slots (pass --slots to override): %w", err)
		}
		slots = detected
		logger.Info("detected remote GPU NVENC slots", "gpus", names, "slots", slots)
	}
	cfg.NVENCSlots = slots

	dlConc := opts.DownloadConcurrency
	if dlConc <= 0 {
		dlConc = defaultRemoteDownloadConc
	}

	baseDir := strings.TrimSpace(opts.WorkDir)
	if baseDir == "" {
		baseDir = filepath.Join(os.TempDir(), "forsen-remote")
	}
	jobDir := filepath.Join(baseDir, job.ArchiveID)
	srcDir := filepath.Join(jobDir, "src")
	chunksDir := filepath.Join(jobDir, "chunks")
	outDir := filepath.Join(jobDir, "out")
	av1Dir := filepath.Join(outDir, "av1")
	thumbsDir := filepath.Join(outDir, "thumbs")

	if err := os.RemoveAll(jobDir); err != nil {
		return nil, fmt.Errorf("transcode: clean stale remote work dir %q: %w", jobDir, err)
	}
	for _, d := range []string{srcDir, chunksDir, av1Dir, thumbsDir} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			return nil, fmt.Errorf("transcode: mkdir %q: %w", d, err)
		}
	}
	if !opts.KeepWorkDir && !opts.SkipUpload {
		defer func() {
			_ = os.RemoveAll(jobDir)
		}()
	}

	dlClient := opts.HTTPClient
	if dlClient == nil {
		dlClient = newRemoteHTTPClient(true, 0)
	}
	uploadClient := opts.UploadClient
	if uploadClient == nil {
		// Force HTTP/1.1 for the single multi-GB WAN upload so TCP congestion control
		// scales freely without Go's per-stream HTTP/2 flow-control window cap.
		uploadClient = newRemoteHTTPClient(false, remoteUploadTimeout)
	}

	// 1. Download all .ts segments concurrently from Twitch CDN.
	dlStart := time.Now()
	logger.Info("remote: downloading VOD segments",
		"archive_id", job.ArchiveID,
		"twitch_vod_id", job.TwitchVODID,
		"segments", len(job.Segments),
		"concurrency", dlConc,
	)
	localSegs, segBytes, sourceTotalBytes, err := downloadRemoteSegments(ctx, dlClient, job.Segments, srcDir, dlConc, logger)
	if err != nil {
		return nil, fmt.Errorf("transcode: remote download failed: %w", err)
	}
	dlDur := time.Since(dlStart)
	dlMBs := float64(sourceTotalBytes) / (1024 * 1024) / max(dlDur.Seconds(), 0.001)
	logger.Info("remote: download complete",
		"archive_id", job.ArchiveID,
		"bytes", sourceTotalBytes,
		"elapsed_s", fmt.Sprintf("%.1f", dlDur.Seconds()),
		"mb_per_s", fmt.Sprintf("%.1f", dlMBs),
	)

	fps := job.FPS
	if fps <= 0 {
		fps = 60.0
	}
	entries := make([]storage.SegmentEntry, len(job.Segments))
	var cursorMS int64
	for i, seg := range job.Segments {
		durMS := max(int64(0), seg.DurationMS)
		entries[i] = storage.SegmentEntry{
			Seq:           i,
			Key:           localSegs[i],
			StartMS:       cursorMS,
			DurationMS:    durMS,
			Bytes:         segBytes[i],
			Discontinuity: seg.Discontinuity,
			Muted:         seg.Muted,
			PDT:           seg.PDT,
		}
		cursorMS += durMS
	}
	srcIdx := &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
		ArchiveID:       job.ArchiveID,
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           job.Width,
		Height:          job.Height,
		FPS:             fps,
		TotalDurationMS: cursorMS,
		Segments:        entries,
	}

	w := &Worker{cfg: cfg, logger: logger}
	chunks := BuildChunkPlan(srcIdx, job.Chapters, cfg.TranscodeChunkTargetSec, cfg)
	if len(chunks) == 0 {
		return nil, fmt.Errorf("%w: remote archive %s", ErrZeroChunks, job.ArchiveID)
	}

	// 2. Encode AV1 chunks on GPU (NVENC) and hover sprites + poster on CPU in parallel.
	encStart := time.Now()
	logger.Info("remote: starting AV1 encode",
		"archive_id", job.ArchiveID,
		"chunks", len(chunks),
		"slots", cfg.NVENCSlots,
		"preset", cfg.NVENCPreset,
		"sprites", job.SpriteEnabled,
	)

	var (
		wg           sync.WaitGroup
		chunkOutputs []string
		encodeErr    error
		spriteErr    error
		hasSprites   bool
	)

	stageCtx, cancelStage := context.WithCancel(ctx)
	defer cancelStage()

	wg.Add(1)
	go func() {
		defer wg.Done()
		chunkOutputs, encodeErr = w.encodeChunksParallelLocal(stageCtx, chunks, chunksDir, fps, logger)
		if encodeErr != nil {
			cancelStage()
		}
	}()

	if job.SpriteEnabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.generateSpritesLocal(stageCtx, job.ArchiveID, srcIdx, localSegs, thumbsDir, logger); err != nil {
				spriteErr = err
				cancelStage()
				return
			}
			hasSprites = true
		}()
	}

	wg.Wait()
	if encodeErr != nil {
		return nil, fmt.Errorf("transcode: remote AV1 encode failed: %w", encodeErr)
	}
	if spriteErr != nil {
		return nil, fmt.Errorf("transcode: remote sprite generation failed: %w", spriteErr)
	}
	encDur := time.Since(encStart)
	rtSpeed := (float64(cursorMS) / 1000.0) / max(encDur.Seconds(), 0.001)
	logger.Info("remote: encode complete",
		"archive_id", job.ArchiveID,
		"elapsed_s", fmt.Sprintf("%.1f", encDur.Seconds()),
		"realtime_x", fmt.Sprintf("%.2f", rtSpeed),
		"has_sprites", hasSprites,
	)

	// Reclaim raw .ts disk space immediately before CMAF packaging.
	_ = os.RemoveAll(srcDir)

	// 3. Package ordered chunks into CMAF HLS fMP4 and run mandatory ffprobe verification.
	pkgStart := time.Now()
	chunksConcatPath := filepath.Join(jobDir, "chunks_concat.txt")
	if err := mediautil.WriteConcatList(chunksConcatPath, chunkOutputs); err != nil {
		return nil, fmt.Errorf("transcode: write chunk concat list: %w", err)
	}
	playlistPath := filepath.Join(av1Dir, "playlist.m3u8")
	segPattern := filepath.Join(av1Dir, "seg_%06d.m4s")
	pkgArgs := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", chunksConcatPath,
		"-c", "copy",
		"-f", "hls",
		"-hls_time", strconv.Itoa(cfg.SVTAV1GOPSeconds),
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", segPattern,
		playlistPath,
	}
	if err := mediautil.RunFFmpeg(ctx, cfg.FFmpegBin, pkgArgs); err != nil {
		return nil, fmt.Errorf("transcode: remote CMAF packaging failed: %w", err)
	}
	_ = os.RemoveAll(chunksDir)

	playlistBytes, err := os.ReadFile(playlistPath)
	if err != nil {
		return nil, fmt.Errorf("transcode: read packaged playlist.m3u8: %w", err)
	}
	av1Index, err := ParsePackagedPlaylist(playlistBytes, job.ArchiveID, job.Width, job.Height, fps, func(filename string) (int64, error) {
		st, statErr := os.Stat(filepath.Join(av1Dir, filename))
		if statErr != nil {
			return 0, statErr
		}
		return st.Size(), nil
	})
	if err != nil {
		return nil, fmt.Errorf("transcode: parse packaged playlist.m3u8: %w", err)
	}

	expectedDurMS := cursorMS
	if expectedDurMS <= 0 {
		expectedDurMS = job.DurationMS
	}
	if err := w.verifyPackagedCMAF(ctx, jobDir, av1Dir, av1Index, job.Width, job.Height, expectedDurMS); err != nil {
		return nil, fmt.Errorf("transcode: remote verification gate failed: %w", err)
	}

	segIdxBytes, err := storage.MarshalSegmentIndex(av1Index)
	if err != nil {
		return nil, fmt.Errorf("transcode: marshal av1 segments.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(av1Dir, "segments.json"), segIdxBytes, 0o644); err != nil {
		return nil, fmt.Errorf("transcode: write av1 segments.json: %w", err)
	}
	pkgDur := time.Since(pkgStart)

	bundleMeta := RemoteBundleManifest{
		Version:         RemoteJobVersion,
		ArchiveID:       job.ArchiveID,
		TwitchVODID:     job.TwitchVODID,
		SourceSizeBytes: sourceTotalBytes,
		DurationMS:      av1Index.TotalDurationMS,
		HasSprites:      hasSprites,
	}

	var uploadDur time.Duration
	if !opts.SkipUpload {
		upStart := time.Now()
		logger.Info("remote: uploading AV1 tar bundle",
			"archive_id", job.ArchiveID,
			"upload_url", job.UploadURL,
			"segments", len(av1Index.Segments),
		)
		if err := uploadBundleWithRetry(ctx, uploadClient, job.UploadURL, job.UploadToken, outDir, bundleMeta, logger); err != nil {
			return nil, fmt.Errorf("transcode: remote bundle upload failed: %w", err)
		}
		uploadDur = time.Since(upStart)
		logger.Info("remote: upload complete",
			"archive_id", job.ArchiveID,
			"elapsed_s", fmt.Sprintf("%.1f", uploadDur.Seconds()),
		)
	}

	res := &RemoteTranscodeResult{
		ArchiveID:       job.ArchiveID,
		TwitchVODID:     job.TwitchVODID,
		SourceSizeBytes: sourceTotalBytes,
		SegmentsEncoded: len(av1Index.Segments),
		HasSprites:      hasSprites,
		DownloadMS:      dlDur.Milliseconds(),
		EncodeMS:        encDur.Milliseconds(),
		PackageMS:       pkgDur.Milliseconds(),
		UploadMS:        uploadDur.Milliseconds(),
		TotalMS:         time.Since(totalStart).Milliseconds(),
	}
	if opts.SkipUpload || opts.KeepWorkDir {
		res.OutputDir = outDir
	}
	return res, nil
}

func (w *Worker) encodeChunksParallelLocal(
	ctx context.Context,
	chunks []ChunkPlan,
	chunksDir string,
	fps float64,
	logger *slog.Logger,
) ([]string, error) {
	gpuSlots := w.cfg.NVENCSlots
	if len(gpuSlots) == 0 {
		gpuSlots = []int{0}
	}
	workerCount := min(len(gpuSlots), len(chunks))
	outputs := make([]string, len(chunks))
	for i := range chunks {
		outputs[i] = filepath.Join(chunksDir, fmt.Sprintf("chunk_%05d.mp4", i))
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
	logStep := max(1, len(chunks)/10)

	for workerIdx := range workerCount {
		wg.Add(1)
		slotGPU := gpuSlots[workerIdx]
		go func(gpuIdx int) {
			defer wg.Done()
			for ch := range workCh {
				if poolCtx.Err() != nil {
					return
				}
				chunkDir := filepath.Join(chunksDir, fmt.Sprintf("c_%05d", ch.Index))
				if err := os.MkdirAll(chunkDir, 0o750); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("mkdir chunk scratch %q: %w", chunkDir, err)
						poolCancel()
					})
					return
				}

				localSegs := make([]string, len(ch.Segments))
				durationsMS := make([]int64, len(ch.Segments))
				for i, seg := range ch.Segments {
					localSegs[i] = seg.Key
					durationsMS[i] = seg.DurationMS
				}

				err := w.encodeLocalMPEGTSSegments(poolCtx, ch.Index, chunkDir, localSegs, durationsMS, outputs[ch.Index], ch.Profile, 0, fps, gpuIdx)
				_ = os.RemoveAll(chunkDir)
				if err != nil {
					if errors.Is(err, errChunkNoVideo) {
						outputs[ch.Index] = ""
						logger.Warn("remote: skipping AV1 chunk with no video packets", "chunk_index", ch.Index)
					} else {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("chunk %d (gpu=%d): %w", ch.Index, gpuIdx, err)
							poolCancel()
						})
						return
					}
				}

				done := int(doneCounter.Add(1))
				if done%logStep == 0 || done == len(chunks) {
					logger.Info("remote: encode progress", "done", done, "total", len(chunks))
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
	valid := make([]string, 0, len(outputs))
	for _, out := range outputs {
		if out != "" {
			valid = append(valid, out)
		}
	}
	if len(valid) == 0 {
		return nil, fmt.Errorf("all %d chunks contained no video packets", len(chunks))
	}
	return valid, nil
}

func (w *Worker) generateSpritesLocal(
	ctx context.Context,
	archiveID string,
	segIdx *storage.SegmentIndex,
	localSegs []string,
	thumbsDir string,
	logger *slog.Logger,
) error {
	intervalSec := w.cfg.SpriteIntervalSec
	if intervalSec <= 0 {
		intervalSec = 15
	}
	totalDurationMS := segIdx.TotalDurationMS
	if totalDurationMS <= 0 {
		return fmt.Errorf("%w: duration=%dms", ErrInvalidDuration, totalDurationMS)
	}

	batchDurationMS := int64(spriteFramesPerSheet) * int64(intervalSec) * 1000
	numBatches := max(1, int((totalDurationMS+batchDurationMS-1)/batchDurationMS))
	batchIndices := make([]int, numBatches)
	for i := range numBatches {
		batchIndices[i] = i
	}

	scratchBase := filepath.Join(filepath.Dir(thumbsDir), "sprites_tmp")
	if err := os.MkdirAll(scratchBase, 0o750); err != nil {
		return fmt.Errorf("mkdir sprites scratch: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratchBase) }()

	err := mediautil.RunPool(ctx, batchIndices, min(remoteSpriteWorkers, numBatches), func(ctx context.Context, batchIdx int) error {
		batchStartMS := int64(batchIdx) * batchDurationMS
		batchEndMS := min(batchStartMS+batchDurationMS, totalDurationMS)
		firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(batchStartMS, batchEndMS)
		if !ok {
			return nil
		}
		batchDir := filepath.Join(scratchBase, fmt.Sprintf("b_%03d", batchIdx))
		if err := os.MkdirAll(batchDir, 0o750); err != nil {
			return err
		}
		defer func() { _ = os.RemoveAll(batchDir) }()

		outWebP := filepath.Join(thumbsDir, fmt.Sprintf("sprite_%03d.webp", batchIdx))
		return w.renderSpriteBatchLocal(
			ctx, batchDir, outWebP, batchIdx,
			batchStartMS, batchEndMS, intervalSec,
			false, "",
			localSegs[firstIdx:lastIdx+1],
			segIdx.Segments[firstIdx:lastIdx+1],
		)
	})
	if err != nil {
		return err
	}

	// Render poster.webp directly from the local target segment.
	targetMS := selectPosterTimestampMS(totalDurationMS)
	firstIdx, _, ok := segIdx.FindOverlappingRange(targetMS, targetMS+1000)
	if !ok {
		firstIdx = 0
	}
	seg := segIdx.Segments[firstIdx]
	leadMS := max(int64(0), targetMS-seg.StartMS)
	if seg.DurationMS > 500 && leadMS >= seg.DurationMS {
		leadMS = seg.DurationMS - 500
	}
	posterOut := filepath.Join(thumbsDir, "poster.webp")
	args := buildPosterFFmpegArgs(localSegs[firstIdx], posterOut, -1, leadMS)
	if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
		return fmt.Errorf("render poster: %w", err)
	}
	if !nonEmptyFileExists(posterOut) && leadMS > 0 {
		retryArgs := buildPosterFFmpegArgs(localSegs[firstIdx], posterOut, -1, 0)
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, retryArgs); err != nil {
			return fmt.Errorf("render poster fallback: %w", err)
		}
	}
	if !nonEmptyFileExists(posterOut) {
		return errors.New("poster.webp was not produced")
	}

	vtt := buildVTT(archiveID, totalDurationMS, intervalSec)
	if err := os.WriteFile(filepath.Join(thumbsDir, "thumbs.vtt"), []byte(vtt), 0o644); err != nil {
		return fmt.Errorf("write thumbs.vtt: %w", err)
	}
	logger.Info("remote: sprites generated", "archive_id", archiveID, "sheets", numBatches)
	return nil
}

// WriteBundleTar writes manifest.json plus all regular files under outDir/av1 and outDir/thumbs
// as an uncompressed tar archive to dst (sorted deterministically so init.mp4 precedes segments).
func WriteBundleTar(dst io.Writer, outDir string, meta RemoteBundleManifest) error {
	tw := tar.NewWriter(dst)

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("marshal bundle manifest: %w", err)
	}
	if err := tw.WriteHeader(&tar.Header{
		Name:     "manifest.json",
		Mode:     0o644,
		Size:     int64(len(metaBytes)),
		ModTime:  time.Now().UTC(),
		Typeflag: tar.TypeReg,
	}); err != nil {
		return fmt.Errorf("write manifest.json header: %w", err)
	}
	if _, err := tw.Write(metaBytes); err != nil {
		return fmt.Errorf("write manifest.json body: %w", err)
	}

	var relFiles []string
	for _, sub := range []string{"av1", "thumbs"} {
		dir := filepath.Join(outDir, sub)
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("read %s dir: %w", sub, err)
		}
		for _, e := range entries {
			if e.Type().IsRegular() {
				relFiles = append(relFiles, sub+"/"+e.Name())
			}
		}
	}
	sort.Strings(relFiles)

	buf := make([]byte, 256*1024)
	for _, rel := range relFiles {
		full := filepath.Join(outDir, filepath.FromSlash(rel))
		info, err := os.Stat(full)
		if err != nil {
			return fmt.Errorf("stat %s: %w", rel, err)
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:     rel,
			Mode:     0o644,
			Size:     info.Size(),
			ModTime:  info.ModTime().UTC(),
			Typeflag: tar.TypeReg,
		}); err != nil {
			return fmt.Errorf("write tar header %s: %w", rel, err)
		}
		f, err := os.Open(full)
		if err != nil {
			return fmt.Errorf("open %s: %w", rel, err)
		}
		_, copyErr := io.CopyBuffer(tw, f, buf)
		closeErr := f.Close()
		if copyErr != nil {
			return fmt.Errorf("write tar body %s: %w", rel, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close %s: %w", rel, closeErr)
		}
	}

	if err := tw.Close(); err != nil {
		return fmt.Errorf("close tar writer: %w", err)
	}
	return nil
}

func uploadBundleWithRetry(
	ctx context.Context,
	client *http.Client,
	uploadURL string,
	token string,
	outDir string,
	meta RemoteBundleManifest,
	logger *slog.Logger,
) error {
	return uploadBundleWithRetrySleep(ctx, client, uploadURL, token, outDir, meta, logger, sleepCtx)
}

func parseRetryAfterHeader(raw string, maxWait time.Duration) (time.Duration, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	secs, err := strconv.Atoi(s)
	if err != nil || secs <= 0 {
		return 0, false
	}
	d := time.Duration(secs) * time.Second
	if d > maxWait {
		d = maxWait
	}
	return d, true
}

func uploadBundleWithRetrySleep(
	ctx context.Context,
	client *http.Client,
	uploadURL string,
	token string,
	outDir string,
	meta RemoteBundleManifest,
	logger *slog.Logger,
	sleep func(context.Context, time.Duration) bool,
) error {
	var lastErr error
	errAttempts := 0
	busyAttempts := 0
	for {
		pr, pw := io.Pipe()
		go func() {
			pw.CloseWithError(WriteBundleTar(pw, outDir, meta))
		}()

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, pr)
		if err != nil {
			_ = pr.Close()
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/x-tar")

		busy := false
		var retryAfter time.Duration
		resp, err := client.Do(req)
		if err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
			err = fmt.Errorf("upload HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(bytes.TrimSpace(body))))
			// Do not retry permanent 4xx errors (except 429).
			if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
				_ = pr.Close()
				return err
			}
			if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests {
				busy = true
				if ra, ok := parseRetryAfterHeader(resp.Header.Get("Retry-After"), remoteUploadMaxRetryAfter); ok {
					retryAfter = ra
				}
			}
		}
		_ = pr.Close()
		lastErr = err
		if ctx.Err() != nil {
			return ctx.Err()
		}

		var wait time.Duration
		if busy {
			busyAttempts++
			if busyAttempts >= remoteUploadMaxBusyAttempts {
				return lastErr
			}
			wait = retryAfter
			if wait <= 0 {
				wait = remoteUploadDefaultBusyWait
			}
			wait += time.Duration(rand.IntN(2000)) * time.Millisecond
			logger.Warn("remote: upload server busy, retrying",
				"busy_attempt", busyAttempts,
				"max_busy_attempts", remoteUploadMaxBusyAttempts,
				"wait_s", int(wait.Seconds()),
				"err", err,
			)
		} else {
			errAttempts++
			if errAttempts >= remoteUploadMaxAttempts {
				return lastErr
			}
			wait = time.Duration(10*errAttempts) * time.Second
			logger.Warn("remote: upload attempt failed, retrying",
				"attempt", errAttempts,
				"wait_s", int(wait.Seconds()),
				"err", err,
			)
		}
		if !sleep(ctx, wait) {
			return ctx.Err()
		}
	}
}

func downloadRemoteSegments(
	ctx context.Context,
	client *http.Client,
	segments []RemoteSegment,
	srcDir string,
	concurrency int,
	logger *slog.Logger,
) ([]string, []int64, int64, error) {
	paths := make([]string, len(segments))
	sizes := make([]int64, len(segments))
	var totalBytes atomic.Int64
	var doneCnt atomic.Int64
	logStep := max(1, len(segments)/10)

	indices := make([]int, len(segments))
	for i := range segments {
		indices[i] = i
		paths[i] = filepath.Join(srcDir, fmt.Sprintf("seg_%06d.ts", i))
	}

	err := mediautil.RunPool(ctx, indices, min(concurrency, len(segments)), func(ctx context.Context, idx int) error {
		n, dlErr := downloadRemoteSegmentWithRetry(ctx, client, segments[idx].URL, paths[idx])
		if dlErr != nil {
			return fmt.Errorf("segment %d (%s): %w", idx, segments[idx].URL, dlErr)
		}
		sizes[idx] = n
		totalBytes.Add(n)
		done := int(doneCnt.Add(1))
		if done%logStep == 0 || done == len(segments) {
			logger.Info("remote: download progress", "done", done, "total", len(segments))
		}
		return nil
	})
	if err != nil {
		return nil, nil, 0, err
	}
	return paths, sizes, totalBytes.Load(), nil
}

func downloadRemoteSegmentWithRetry(ctx context.Context, client *http.Client, segURL, dstPath string) (int64, error) {
	var lastErr error
	for attempt := range remoteSegmentMaxAttempts {
		segCtx, cancel := context.WithTimeout(ctx, remoteSegmentTimeout)
		n, retryAfter, retryable, err := downloadRemoteSegmentOnce(segCtx, client, segURL, dstPath)
		cancel()
		if err == nil {
			return n, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if !retryable {
			return 0, err
		}
		if attempt+1 < remoteSegmentMaxAttempts {
			wait := time.Duration(1<<attempt) * time.Second
			wait += time.Duration(rand.IntN(500)) * time.Millisecond
			if retryAfter > wait {
				wait = retryAfter
			}
			if !sleepCtx(ctx, wait) {
				return 0, ctx.Err()
			}
		}
	}
	return 0, lastErr
}

func downloadRemoteSegmentOnce(ctx context.Context, client *http.Client, segURL, dstPath string) (int64, time.Duration, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, segURL, nil)
	if err != nil {
		return 0, 0, false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, true, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusTooManyRequests {
		var ra time.Duration
		if s := strings.TrimSpace(resp.Header.Get("Retry-After")); s != "" {
			if secs, pErr := strconv.Atoi(s); pErr == nil && secs > 0 && secs <= 60 {
				ra = time.Duration(secs) * time.Second
			}
		}
		return 0, ra, true, fmt.Errorf("HTTP 429 rate limited")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryable := resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout
		return 0, 0, retryable, fmt.Errorf("HTTP %d (%s)", resp.StatusCode, resp.Status)
	}
	if resp.ContentLength > remoteSegmentMaxBytes {
		return 0, 0, false, fmt.Errorf("Content-Length %d exceeds cap", resp.ContentLength)
	}

	tmpPath := dstPath + ".part"
	f, err := os.Create(tmpPath)
	if err != nil {
		return 0, 0, false, err
	}
	n, copyErr := io.Copy(f, io.LimitReader(resp.Body, remoteSegmentMaxBytes+1))
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, true, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, false, closeErr
	}
	if n == 0 {
		_ = os.Remove(tmpPath)
		return 0, 0, true, errors.New("empty segment")
	}
	if n > remoteSegmentMaxBytes {
		_ = os.Remove(tmpPath)
		return 0, 0, false, errors.New("segment exceeded size cap")
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, false, err
	}
	return n, 0, false, nil
}

func newRemoteHTTPClient(allowHTTP2 bool, timeout time.Duration) *http.Client {
	tr := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     allowHTTP2,
	}
	if !allowHTTP2 {
		tr.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	}
	return &http.Client{Transport: tr, Timeout: timeout}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
