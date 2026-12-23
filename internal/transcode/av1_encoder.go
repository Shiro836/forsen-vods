package transcode

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

var errChunkNoVideo = errors.New("chunk contains no video packets")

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
					if errors.Is(err, errChunkNoVideo) {
						outputs[ch.Index] = ""
						if w.logger != nil {
							w.logger.Warn("skipping AV1 chunk with no video packets",
								"chunk_index", ch.Index,
								"segments", len(ch.Segments),
							)
						}
					} else {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("transcode: chunk %d (profile=%s): %w", ch.Index, ch.Profile.Name, err)
							poolCancel()
						})
						return
					}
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
	validOutputs := make([]string, 0, len(outputs))
	for _, out := range outputs {
		if out != "" {
			validOutputs = append(validOutputs, out)
		}
	}
	if len(validOutputs) == 0 {
		return nil, fmt.Errorf("transcode: all %d chunks contained no video packets", len(chunks))
	}
	return validOutputs, nil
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
		if err := mediautil.ConcatFilesBinary(inputPath, sources...); err != nil {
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
	runs, skippedNoVideo := filterVideoRuns(groupSegmentsForConcat(localSegs, durationsMS, inspectMPEGTSSegment))
	if skippedNoVideo > 0 && w.logger != nil {
		w.logger.Warn("skipping MPEG-TS segment(s) with no video packets",
			"chunk_index", chunkIndex,
			"skipped_segments", skippedNoVideo,
			"remaining_runs", len(runs),
		)
	}
	if len(runs) == 0 {
		return errChunkNoVideo
	}
	if len(runs) == 1 {
		if len(runs[0].Paths) == 1 {
			return w.encodeChunkInput(ctx, runs[0].Paths[0], outMP4, false, false, prof, preset, fps, nvencGPU)
		}
		// Binary-concatenate uniform monotonic MPEG-TS runs into a single continuous transport
		// stream so FFmpeg preserves exact 90 kHz PTS/PCR continuity without -f concat
		// container-span inflation (~23.5ms AAC overhang per 10s segment = +50s on 6h VODs).
		joinedTS := filepath.Join(chunkDir, "run.ts")
		if err := mediautil.ConcatFilesBinary(joinedTS, runs[0].Paths...); err != nil {
			return fmt.Errorf("binary concat uniform MPEG-TS run: %w", err)
		}
		defer func() { _ = os.Remove(joinedTS) }()
		return w.encodeChunkInput(ctx, joinedTS, outMP4, false, false, prof, preset, fps, nvencGPU)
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
			joinedTS := filepath.Join(chunkDir, fmt.Sprintf("part_%03d.ts", i))
			if err := mediautil.ConcatFilesBinary(joinedTS, run.Paths...); err != nil {
				return fmt.Errorf("binary concat chunk part %d: %w", i, err)
			}
			encErr := w.encodeChunkInput(ctx, joinedTS, partMP4, false, false, prof, preset, fps, nvencGPU)
			_ = os.Remove(joinedTS)
			if encErr != nil {
				return fmt.Errorf("encode chunk part %d/%d: %w", i+1, len(runs), encErr)
			}
		}
		partMP4s[i] = partMP4
	}

	partsListPath := filepath.Join(chunkDir, "parts_concat.txt")
	if err := mediautil.WriteConcatList(partsListPath, partMP4s); err != nil {
		return fmt.Errorf("write chunk parts concat list: %w", err)
	}
	concatArgs := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", partsListPath,
		"-c", "copy",
		"-movflags", "+faststart",
		outMP4,
	}
	if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, concatArgs); err != nil {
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
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args, fmt.Sprintf("CUDA_VISIBLE_DEVICES=%d", nvencGPU)); err != nil {
			return fmt.Errorf("ffmpeg av1_nvenc(gpu=%d) encode: %w", nvencGPU, err)
		}
		return nil
	}

	args := buildSVTAV1ChunkArgs(inputPath, outMP4, isFMP4Source, useConcat, prof, preset, fps, w.cfg)
	if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
		return fmt.Errorf("ffmpeg libsvtav1 encode: %w", err)
	}
	return nil
}

// buildNVENCAV1ChunkArgs constructs the exact FFmpeg command line for a single Ada Lovelace
// av1_nvenc archival chunk using a zero-copy CUDA decode -> scale_cuda=format=nv12 -> av1_nvenc
// pipeline (eliminating PCIe frame round-trips and CPU swscale), locking identical 8-bit BT.709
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
	roundedFPS := max(1, int(math.Round(fps)))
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
		"-vf", "scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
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
		"-bsf:v", "av1_metadata=color_primaries=1:transfer_characteristics=1:matrix_coefficients=1:color_range=tv",
		"-c:a", "copy",
	)
	if !isFMP4Source {
		args = append(args, "-bsf:a", "aac_adtstoasc")
	}
	args = append(args, "-movflags", "+faststart+write_colr", outMP4)
	return args
}

// buildSVTAV1ChunkArgs constructs the exact FFmpeg command line for a single archival SVT-AV1 chunk.
// It applies ZERO scaling filters, locks identical 8-bit BT.709 colorimetry and closed GOP keyint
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
	roundedFPS := max(1, int(math.Round(fps)))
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
		"-pix_fmt", "yuv420p",
		"-c:v", "libsvtav1",
		"-preset", strconv.Itoa(preset),
		"-crf", strconv.Itoa(prof.CRF),
		"-svtav1-params", svtParams,
		"-c:a", "copy",
	)

	if !isFMP4Source {
		args = append(args, "-bsf:a", "aac_adtstoasc")
	}

	args = append(args, "-movflags", "+faststart+write_colr", outMP4)
	return args
}
