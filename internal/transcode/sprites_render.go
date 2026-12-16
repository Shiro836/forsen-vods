package transcode

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type spriteRunPlan struct {
	Run          segmentRun
	StartTileIdx int
	TileCount    int
	LeadMS       int64
	DurationMS   int64
}

func (w *Worker) renderSpriteBatchLocal(
	ctx context.Context,
	batchDir string,
	outWebP string,
	batchIdx int,
	batchStartMS int64,
	batchEndMS int64,
	intervalSec int,
	isFMP4 bool,
	initPath string,
	localSegs []string,
	segs []storage.SegmentEntry,
) error {
	leadMS := max(int64(0), batchStartMS-segs[0].StartMS)
	durMS := batchEndMS - batchStartMS
	if durMS <= 0 {
		durMS = 1000
	}

	if isFMP4 {
		inputPath := filepath.Join(batchDir, "batch.mp4")
		sources := make([]string, 0, len(localSegs)+1)
		sources = append(sources, initPath)
		sources = append(sources, localSegs...)
		if err := mediautil.ConcatFilesBinary(inputPath, sources...); err != nil {
			return fmt.Errorf("assemble fmp4 batch input: %w", err)
		}
		args := buildSpriteFFmpegArgs(inputPath, outWebP, true, w.cfg.SpriteNVDECGPU, intervalSec, leadMS, durMS)
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
			return fmt.Errorf("ffmpeg sprite render: %w", err)
		}
		return nil
	}

	durationsMS := make([]int64, len(segs))
	for i, seg := range segs {
		durationsMS[i] = seg.DurationMS
	}

	// Inspect PAT/PMT layout and PTS continuity so mixed-PID, PTS-reset, or audio-only
	// trailing segments inside a 25-minute sprite window never crash ffmpeg -f concat.
	runs, skippedNoVideo := filterVideoRuns(groupSegmentsForConcat(localSegs, durationsMS, inspectMPEGTSSegment))
	if skippedNoVideo > 0 && w.logger != nil {
		w.logger.Warn("sprite batch skipped MPEG-TS segment(s) with no video packets",
			"batch", batchIdx,
			"skipped_segments", skippedNoVideo,
			"remaining_runs", len(runs),
		)
	}
	if len(runs) == 0 {
		return fmt.Errorf("sprite batch %d has no MPEG-TS segments with video packets", batchIdx)
	}
	if len(runs) == 1 {
		if len(runs[0].Paths) == 1 {
			args := buildSpriteFFmpegArgs(runs[0].Paths[0], outWebP, true, w.cfg.SpriteNVDECGPU, intervalSec, leadMS, durMS)
			if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
				return fmt.Errorf("ffmpeg sprite render: %w", err)
			}
			return nil
		}
		inputPath := filepath.Join(batchDir, "list.txt")
		if err := mediautil.WriteConcatList(inputPath, runs[0].Paths); err != nil {
			return fmt.Errorf("write concat list: %w", err)
		}
		args := buildSpriteFFmpegArgs(inputPath, outWebP, false, w.cfg.SpriteNVDECGPU, intervalSec, leadMS, durMS)
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
			return fmt.Errorf("ffmpeg sprite render: %w", err)
		}
		return nil
	}

	if w.logger != nil {
		w.logger.Info("sprite batch contains mixed MPEG-TS layouts or PTS discontinuities; extracting tiles per uniform run",
			"batch", batchIdx,
			"runs", len(runs),
			"segments", len(localSegs),
		)
	}

	totalTiles, plans := planSpriteRuns(runs, segs, batchStartMS, batchEndMS, intervalSec)
	framesDir := filepath.Join(batchDir, "frames")
	if err := os.MkdirAll(framesDir, 0o750); err != nil {
		return fmt.Errorf("mkdir sprite frames dir %q: %w", framesDir, err)
	}

	for pIdx, plan := range plans {
		var inPath string
		isDirect := len(plan.Run.Paths) == 1
		if isDirect {
			inPath = plan.Run.Paths[0]
		} else {
			inPath = filepath.Join(batchDir, fmt.Sprintf("run_list_%03d.txt", pIdx))
			if err := mediautil.WriteConcatList(inPath, plan.Run.Paths); err != nil {
				return fmt.Errorf("write sprite run %d concat list: %w", pIdx, err)
			}
		}

		if plan.TileCount == 1 {
			tilePath := filepath.Join(framesDir, fmt.Sprintf("tile_%03d.png", plan.StartTileIdx))
			args := buildSpriteRunSingleTileArgs(inPath, tilePath, isDirect, w.cfg.SpriteNVDECGPU, plan.LeadMS)
			if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
				return fmt.Errorf("ffmpeg sprite run %d single tile: %w", pIdx, err)
			}
			if !nonEmptyFileExists(tilePath) && plan.LeadMS > 0 {
				retryArgs := buildSpriteRunSingleTileArgs(inPath, tilePath, isDirect, w.cfg.SpriteNVDECGPU, 0)
				if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, retryArgs); err != nil {
					return fmt.Errorf("ffmpeg sprite run %d single tile fallback: %w", pIdx, err)
				}
			}
			continue
		}

		tilePattern := filepath.Join(framesDir, "tile_%03d.png")
		args := buildSpriteRunMultiTileArgs(
			inPath,
			tilePattern,
			isDirect,
			w.cfg.SpriteNVDECGPU,
			intervalSec,
			plan.LeadMS,
			plan.DurationMS,
			plan.StartTileIdx,
			plan.TileCount,
		)
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
			return fmt.Errorf("ffmpeg sprite run %d tiles: %w", pIdx, err)
		}
		if !anyTileExistsInRange(framesDir, plan.StartTileIdx, plan.TileCount) && plan.LeadMS > 0 {
			retryArgs := buildSpriteRunMultiTileArgs(
				inPath,
				tilePattern,
				isDirect,
				w.cfg.SpriteNVDECGPU,
				intervalSec,
				0,
				plan.DurationMS,
				plan.StartTileIdx,
				plan.TileCount,
			)
			if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, retryArgs); err != nil {
				return fmt.Errorf("ffmpeg sprite run %d tiles fallback: %w", pIdx, err)
			}
		}
	}

	if err := fillMissingSpriteTiles(framesDir, totalTiles); err != nil {
		return fmt.Errorf("assemble sprite tile grid: %w", err)
	}

	tileArgs := buildSpriteTileArgs(framesDir, outWebP)
	if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, tileArgs); err != nil {
		return fmt.Errorf("ffmpeg sprite tile stitch: %w", err)
	}
	return nil
}

// planSpriteRuns maps each tile timestamp in [batchStartMS, batchEndMS) to the uniform
// MPEG-TS run that owns that archive timestamp so multi-run extraction preserves exact
// VTT tile coordinates.
func planSpriteRuns(
	runs []segmentRun,
	segs []storage.SegmentEntry,
	batchStartMS int64,
	batchEndMS int64,
	intervalSec int,
) (int, []spriteRunPlan) {
	if intervalSec <= 0 {
		intervalSec = 15
	}
	stepMS := int64(intervalSec) * 1000
	totalTiles := 0
	for k := 0; k < spriteFramesPerSheet; k++ {
		if batchStartMS+int64(k)*stepMS >= batchEndMS {
			break
		}
		totalTiles++
	}
	if totalTiles == 0 {
		totalTiles = 1
	}
	if len(runs) == 0 || len(segs) == 0 {
		return totalTiles, nil
	}

	runStarts := make([]int64, len(runs))
	runEnds := make([]int64, len(runs))
	for i, r := range runs {
		runStarts[i] = segs[r.StartIdx].StartMS
		runEnds[i] = segs[r.EndIdx-1].EndMS()
	}

	startTile := make([]int, len(runs))
	endTile := make([]int, len(runs))
	for i := range runs {
		startTile[i] = -1
		endTile[i] = -1
	}

	for k := 0; k < totalTiles; k++ {
		targetMS := batchStartMS + int64(k)*stepMS
		owner := -1
		for i := range runs {
			if targetMS >= runStarts[i] && targetMS < runEnds[i] {
				owner = i
				break
			}
		}
		if owner < 0 {
			bestDist := int64(-1)
			for i := range runs {
				var dist int64
				if targetMS < runStarts[i] {
					dist = runStarts[i] - targetMS
				} else if targetMS >= runEnds[i] {
					dist = targetMS - runEnds[i]
				}
				if bestDist < 0 || dist < bestDist {
					bestDist = dist
					owner = i
				}
			}
		}
		if owner >= 0 {
			if startTile[owner] < 0 {
				startTile[owner] = k
			}
			endTile[owner] = k
		}
	}

	var plans []spriteRunPlan
	for i, r := range runs {
		if startTile[i] < 0 {
			continue
		}
		count := endTile[i] - startTile[i] + 1
		firstTargetMS := batchStartMS + int64(startTile[i])*stepMS
		leadMS := max(int64(0), firstTargetMS-runStarts[i])
		runDurMS := runEnds[i] - runStarts[i]
		if runDurMS > 0 && leadMS >= runDurMS {
			leadMS = max(int64(0), runDurMS-1000)
		}
		plans = append(plans, spriteRunPlan{
			Run:          r,
			StartTileIdx: startTile[i],
			TileCount:    count,
			LeadMS:       leadMS,
			DurationMS:   int64(count) * stepMS,
		})
	}
	return totalTiles, plans
}

func buildSpriteRunSingleTileArgs(
	inputPath string,
	outTilePath string,
	isDirectInput bool,
	nvdecGPU int,
	leadMS int64,
) []string {
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
	if nvdecGPU >= 0 {
		args = append(args, "-hwaccel", "cuda", "-hwaccel_device", strconv.Itoa(nvdecGPU))
	}
	args = append(args, "-skip_frame", "nokey")
	if isDirectInput {
		args = append(args, "-i", inputPath)
	} else {
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath)
	}
	if leadMS > 0 {
		args = append(args, "-ss", mediautil.FormatSecondsArg(leadMS))
	}
	vf := fmt.Sprintf(
		"scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2",
		spriteTileWidth, spriteTileHeight,
		spriteTileWidth, spriteTileHeight,
	)
	args = append(args,
		"-map", "0:v:0",
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-frames:v", "1",
		"-update", "1",
		outTilePath,
	)
	return args
}

func buildSpriteRunMultiTileArgs(
	inputPath string,
	tilePattern string,
	isDirectInput bool,
	nvdecGPU int,
	intervalSec int,
	leadMS int64,
	durMS int64,
	startNumber int,
	maxFrames int,
) []string {
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
	if nvdecGPU >= 0 {
		args = append(args, "-hwaccel", "cuda", "-hwaccel_device", strconv.Itoa(nvdecGPU))
	}
	args = append(args, "-skip_frame", "nokey")
	if isDirectInput {
		args = append(args, "-i", inputPath)
	} else {
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath)
	}
	if leadMS > 0 {
		args = append(args, "-ss", mediautil.FormatSecondsArg(leadMS))
	}
	if durMS > 0 {
		args = append(args, "-t", mediautil.FormatSecondsArg(durMS))
	}
	vf := fmt.Sprintf(
		"fps=1/%d,scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2",
		intervalSec,
		spriteTileWidth, spriteTileHeight,
		spriteTileWidth, spriteTileHeight,
	)
	args = append(args,
		"-map", "0:v:0",
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-frames:v", strconv.Itoa(maxFrames),
		"-start_number", strconv.Itoa(startNumber),
		tilePattern,
	)
	return args
}

func buildSpriteTileArgs(framesDir, outWebP string) []string {
	return []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-framerate", "1",
		"-start_number", "0",
		"-i", filepath.Join(framesDir, "tile_%03d.png"),
		"-vf", fmt.Sprintf("tile=%dx%d", spriteCols, spriteRows),
		"-c:v", "libwebp",
		"-q:v", strconv.Itoa(spriteWebPQuality),
		"-frames:v", "1",
		outWebP,
	}
}

func buildSpriteFFmpegArgs(
	inputPath string,
	outWebP string,
	isDirectInput bool,
	nvdecGPU int,
	intervalSec int,
	leadMS int64,
	durMS int64,
) []string {
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}

	// Explicit decode hardware selection from config (-1 = fast CPU keyframe-only decode).
	if nvdecGPU >= 0 {
		args = append(args, "-hwaccel", "cuda", "-hwaccel_device", strconv.Itoa(nvdecGPU))
	}
	// Twitch streams have 2s IDR keyframes; skipping non-keyframes decodes ~120x fewer frames.
	args = append(args, "-skip_frame", "nokey")

	if isDirectInput {
		args = append(args, "-i", inputPath)
	} else {
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath)
	}

	if leadMS > 0 {
		args = append(args, "-ss", mediautil.FormatSecondsArg(leadMS))
	}
	if durMS > 0 {
		args = append(args, "-t", mediautil.FormatSecondsArg(durMS))
	}

	vf := fmt.Sprintf(
		"fps=1/%d,scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2,tile=%dx%d",
		intervalSec,
		spriteTileWidth, spriteTileHeight,
		spriteTileWidth, spriteTileHeight,
		spriteCols, spriteRows,
	)

	args = append(args,
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-c:v", "libwebp",
		"-q:v", strconv.Itoa(spriteWebPQuality),
		"-frames:v", "1",
		outWebP,
	)
	return args
}

func nonEmptyFileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Size() > 0
}

func anyTileExistsInRange(framesDir string, startIdx, count int) bool {
	for k := startIdx; k < startIdx+count; k++ {
		if nonEmptyFileExists(filepath.Join(framesDir, fmt.Sprintf("tile_%03d.png", k))) {
			return true
		}
	}
	return false
}

// fillMissingSpriteTiles ensures tile_000.png .. tile_{totalTiles-1}.png has no gaps
// (which can occur when a short run's tail falls slightly before a keyframe boundary)
// by duplicating the nearest extracted tile into any missing slot.
func fillMissingSpriteTiles(framesDir string, totalTiles int) error {
	present := make([]bool, totalTiles)
	anyPresent := false
	for k := 0; k < totalTiles; k++ {
		if nonEmptyFileExists(filepath.Join(framesDir, fmt.Sprintf("tile_%03d.png", k))) {
			present[k] = true
			anyPresent = true
		}
	}
	if !anyPresent {
		return fmt.Errorf("no sprite tiles extracted for batch")
	}
	for k := 0; k < totalTiles; k++ {
		if present[k] {
			continue
		}
		srcIdx := -1
		for dist := 1; dist < totalTiles; dist++ {
			if k-dist >= 0 && present[k-dist] {
				srcIdx = k - dist
				break
			}
			if k+dist < totalTiles && present[k+dist] {
				srcIdx = k + dist
				break
			}
		}
		if srcIdx < 0 {
			return fmt.Errorf("unable to locate donor tile for slot %d", k)
		}
		srcPath := filepath.Join(framesDir, fmt.Sprintf("tile_%03d.png", srcIdx))
		dstPath := filepath.Join(framesDir, fmt.Sprintf("tile_%03d.png", k))
		data, err := os.ReadFile(srcPath)
		if err != nil {
			return fmt.Errorf("read donor tile %q: %w", srcPath, err)
		}
		if err := os.WriteFile(dstPath, data, 0o640); err != nil {
			return fmt.Errorf("write filled tile %q: %w", dstPath, err)
		}
	}
	return nil
}
