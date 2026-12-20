package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

const (
	tsProbeBytes            = 256 * 1024
	tsBinarySearchStopBytes = 4 * 1024 * 1024
	tsRangePaddingBytes     = 4 * 1024 * 1024
	tsRangeChunkBytes       = 4 * 1024 * 1024
	tsMaxSliceBytes         = 1024 * 1024 * 1024 // 1 GiB safety cap per window
	tsMarginSec             = 30.0
	tsPTSWrapSec            = float64(int64(1)<<33) / 90000.0
	tsRangeTimeout          = 60 * time.Second
)

type unmuteTSMatcher interface {
	FindMatchingItems(ctx context.Context, startedAt time.Time, durationMS int64) ([]ArchiveOrgTSItem, error)
}

func (u *Unmuter) patchWindowFromArchiveOrgTS(
	ctx context.Context,
	arch *db.Archive,
	segIdx *mediautil.SegmentIndex,
	initPath string,
	initMeta *transcode.InitTrackMeta,
	tsItems []ArchiveOrgTSItem,
	win db.MutedSegment,
	winDir string,
) ([]patchedSegmentFile, bool, string, error) {
	if len(tsItems) == 0 {
		return nil, false, "", errors.New("no archive_org_ts items available")
	}

	winStartMS := win.OffsetMS
	winEndMS := win.OffsetMS + win.DurationMS
	firstAV1, lastAV1, ok := segIdx.FindOverlappingRange(winStartMS, winEndMS)
	if !ok {
		return nil, true, "", nil
	}

	dlFirst := max(0, firstAV1-2)
	dlLast := min(len(segIdx.Segments)-1, lastAV1+2)
	av1Dir := filepath.Join(winDir, "av1_orig")
	if err := os.MkdirAll(av1Dir, 0o750); err != nil {
		return nil, false, "", err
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
		return nil, false, "", fmt.Errorf("download original av1 segments: %w", err)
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

	exactFirst, exactLast := firstAV1, lastAV1
	if exactFirst < exactLast && segIdx.Segments[exactFirst].EndMS()-winStartMS < 500 {
		if silent0, _, err := segIsSilent(exactFirst); err == nil && !silent0 {
			if silent1, _, err1 := segIsSilent(exactFirst + 1); err1 == nil && silent1 {
				exactFirst++
			}
		}
	}
	if exactLast > exactFirst && winEndMS-segIdx.Segments[exactLast].StartMS < 500 {
		if silentLast, _, err := segIsSilent(exactLast); err == nil && !silentLast {
			if silentPrev, _, err1 := segIsSilent(exactLast - 1); err1 == nil && silentPrev {
				exactLast--
			}
		}
	}

	// Idempotency check.
	sampleIdxs := []int{exactFirst, (exactFirst + exactLast) / 2, exactLast}
	anySilent := false
	for _, sIdx := range sampleIdxs {
		silent, _, err := segIsSilent(sIdx)
		if err != nil {
			return nil, false, "", fmt.Errorf("probe silence seg %d: %w", sIdx, err)
		}
		if silent {
			anySilent = true
			break
		}
	}
	if !anySilent {
		return nil, true, "", nil
	}

	winAV1StartSec := float64(segIdx.Segments[exactFirst].StartMS) / 1000.0
	winAV1EndSec := float64(segIdx.Segments[exactLast].EndMS()) / 1000.0

	// Pick the matching ArchiveOrgTSItem covering [winAV1StartSec, winAV1EndSec].
	var (
		chosenItem *ArchiveOrgTSItem
		relStart   float64
		relEnd     float64
	)
	for i := range tsItems {
		item := &tsItems[i]
		if item.SizeBytes <= 0 || len(item.FileURLs) == 0 || item.FileExt != ".ts" {
			continue
		}
		itemDurSec := float64(item.DurationMS) / 1000.0
		if itemDurSec <= 0 {
			itemDurSec = float64(item.SizeBytes) / (750.0 * 1024.0)
		}
		itemOffsetSec := item.StartedAt.Sub(arch.StartedAt.UTC()).Seconds()
		s := winAV1StartSec - itemOffsetSec
		e := winAV1EndSec - itemOffsetSec
		if s >= -60 && e <= itemDurSec+60 {
			chosenItem = item
			relStart = max(0.0, s-tsMarginSec)
			relEnd = min(itemDurSec, e+tsMarginSec)
			break
		}
	}
	if chosenItem == nil {
		return nil, false, "", fmt.Errorf("no archive_org_ts item covers [%.0fs..%.0fs]", winAV1StartSec, winAV1EndSec)
	}

	// Binary search exact byte range [byteStart..byteEnd] using 256 KiB HTTP Range probes.
	basePTS, err := u.probeTSBasePTS(ctx, *chosenItem)
	if err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("probe base PTS on %s: %w", chosenItem.Identifier, err)
	}
	byteStart, err := u.findTSByteOffsetForSec(ctx, *chosenItem, basePTS, relStart)
	if err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("seek start %.1fs on %s: %w", relStart, chosenItem.Identifier, err)
	}
	byteEnd, err := u.findTSByteOffsetForSec(ctx, *chosenItem, basePTS, relEnd)
	if err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("seek end %.1fs on %s: %w", relEnd, chosenItem.Identifier, err)
	}

	byteStart = max(int64(0), ((byteStart-tsRangePaddingBytes)/188)*188)
	byteEnd = min(chosenItem.SizeBytes-1, byteEnd+tsRangePaddingBytes)
	if byteEnd <= byteStart {
		return nil, false, chosenItem.Identifier, fmt.Errorf("invalid ts byte range [%d..%d]", byteStart, byteEnd)
	}
	sliceBytes := byteEnd - byteStart + 1
	if sliceBytes > tsMaxSliceBytes {
		return nil, false, chosenItem.Identifier, fmt.Errorf("ts byte range %d exceeds cap %d", sliceBytes, tsMaxSliceBytes)
	}

	u.logger.Info("unmute: downloading archive_org_ts byte-range slice",
		"archive_id", arch.ID,
		"ts_item", chosenItem.Identifier,
		"rel_sec", fmt.Sprintf("%.0f..%.0f", relStart, relEnd),
		"bytes_mb", fmt.Sprintf("%.1f", float64(sliceBytes)/(1024*1024)),
	)

	sliceTSPath := filepath.Join(winDir, "ao_slice.ts")
	if err := u.downloadTSByteRangeParallel(ctx, chosenItem.FileURLs, byteStart, byteEnd, sliceTSPath); err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("download ts range [%d..%d]: %w", byteStart, byteEnd, err)
	}

	// Extract AAC-LC audio stream losslessly from the raw MPEG-TS byte-range slice.
	aoAudioMP4 := filepath.Join(winDir, "ao_ts_audio.mp4")
	if err := mediautil.RunFFmpeg(ctx, u.ffmpegBin, []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-i", sliceTSPath,
		"-map", "0:a:0",
		"-vn",
		"-c:a", "copy",
		"-bsf:a", "aac_adtstoasc",
		"-movflags", "+faststart",
		aoAudioMP4,
	}); err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("extract audio from ts slice: %w", err)
	}

	aoAudioRaw, err := os.ReadFile(aoAudioMP4)
	if err != nil {
		return nil, false, chosenItem.Identifier, err
	}
	audioTrack, err := transcode.ParseMP4AudioTrack(aoAudioRaw)
	if err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("parse ts audio mp4: %w", err)
	}
	if audioTrack.Timescale != initMeta.AudioTimescale {
		return nil, false, chosenItem.Identifier, fmt.Errorf("audio timescale mismatch: ts=%d vs init.mp4=%d",
			audioTrack.Timescale, initMeta.AudioTimescale)
	}
	_, aoMaxDB, err := transcode.MeasureAudioVolumeDB(ctx, u.ffmpegBin, aoAudioMP4)
	if err != nil {
		return nil, false, chosenItem.Identifier, err
	}
	if aoMaxDB <= unmuteSilenceMaxDB {
		return nil, false, chosenItem.Identifier, fmt.Errorf("archive_org_ts slice is itself silent (max=%.1f dB)", aoMaxDB)
	}

	// Parse original AV1 segments and neighbors.
	parsedSegs := make([]*transcode.ParsedCMAFSegment, exactLast-exactFirst+1)
	for i := range parsedSegs {
		raw, rErr := os.ReadFile(origSegPath(exactFirst + i))
		if rErr != nil {
			return nil, false, chosenItem.Identifier, rErr
		}
		p, pErr := transcode.ParseCMAFSegment(raw, initMeta.VideoTrackID, initMeta.AudioTrackID)
		if pErr != nil {
			return nil, false, chosenItem.Identifier, fmt.Errorf("parse av1 seg %d: %w", exactFirst+i, pErr)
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

	// Cross-correlate unmuted before/after neighbor segments across the entire slice (since the slice
	// is only ~4–8 minutes, searching the head/tail takes <100ms and tolerates arbitrary start jitter!).
	srcStartSample, alignMethod, err := u.alignWindowAgainstTSSlice(
		ctx, winDir, initPath, aoAudioMP4, initMeta.AudioTimescale,
		exactFirst, exactLast, origSegPath,
		parsedSegs[0], beforeParsed, afterParsed,
	)
	if err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("ts slice alignment failed: %w", err)
	}
	u.logger.Info("unmute: verified archive_org_ts window alignment",
		"archive_id", arch.ID,
		"ts_item", chosenItem.Identifier,
		"window_sec", fmt.Sprintf("%d..%d", winStartMS/1000, winEndMS/1000),
		"av1_segs", fmt.Sprintf("%d..%d", exactFirst, exactLast),
		"method", alignMethod,
		"src_start_sample", srcStartSample,
	)

	newTFDTs, perSegFrames, err := transcode.SliceAudioFramesForSegments(parsedSegs, nextSegAudioTFDT, audioTrack, srcStartSample)
	if err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("slice audio frames: %w", err)
	}

	patchedDir := filepath.Join(winDir, "patched")
	if err := os.MkdirAll(patchedDir, 0o750); err != nil {
		return nil, false, chosenItem.Identifier, err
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
			return nil, false, chosenItem.Identifier, fmt.Errorf("rebuild seg %d: %w", segPos, rErr)
		}
		newName := fmt.Sprintf("stitch_%06d.m4s", entry.Seq)
		localPath := filepath.Join(patchedDir, newName)
		if err := os.WriteFile(localPath, rebuilt, 0o600); err != nil {
			return nil, false, chosenItem.Identifier, err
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

	if err := transcode.VerifyCombinedCMAFDecodes(ctx, u.ffmpegBin, winDir, initPath, verifySeqPaths); err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("post-patch decode verify: %w", err)
	}
	probeFirst := filepath.Join(winDir, "verify_first_patched.mp4")
	if err := mediautil.ConcatFilesBinary(probeFirst, initPath, outFiles[0].localPath); err != nil {
		return nil, false, chosenItem.Identifier, err
	}
	if _, err := transcode.VerifyAV1Output(ctx, u.ffprobeBin, probeFirst, arch.Width, arch.Height, 0); err != nil {
		return nil, false, chosenItem.Identifier, fmt.Errorf("post-patch av1 probe: %w", err)
	}
	patchedCheck := filepath.Join(winDir, "verify_patched_vol.mp4")
	patchedVolParts := []string{initPath, outFiles[0].localPath}
	if len(outFiles) > 2 {
		patchedVolParts = append(patchedVolParts, outFiles[len(outFiles)/2].localPath)
	}
	if len(outFiles) > 1 {
		patchedVolParts = append(patchedVolParts, outFiles[len(outFiles)-1].localPath)
	}
	if err := mediautil.ConcatFilesBinary(patchedCheck, patchedVolParts...); err != nil {
		return nil, false, chosenItem.Identifier, err
	}
	_, patchedMaxDB, err := transcode.MeasureAudioVolumeDB(ctx, u.ffmpegBin, patchedCheck)
	if err != nil {
		return nil, false, chosenItem.Identifier, err
	}
	if patchedMaxDB <= unmuteSilenceMaxDB {
		return nil, false, chosenItem.Identifier, fmt.Errorf("patched window still silent (max=%.1f dB)", patchedMaxDB)
	}

	return outFiles, false, chosenItem.Identifier, nil
}

func (u *Unmuter) alignWindowAgainstTSSlice(
	ctx context.Context,
	winDir string,
	initPath string,
	aoAudioMP4 string,
	audioTimescale uint32,
	exactFirst, exactLast int,
	origSegPath func(int) string,
	firstParsed, beforeParsed, afterParsed *transcode.ParsedCMAFSegment,
) (int64, string, error) {
	const corrRate = 8000
	scaleToAudio := int64(audioTimescale) / corrRate

	pcmAO, err := transcode.DecodeMonoPCM(ctx, u.ffmpegBin, aoAudioMP4, corrRate)
	if err != nil {
		return 0, "", fmt.Errorf("decode ts slice pcm: %w", err)
	}

	correlate := func(label string, segPos int, neighborParsed *transcode.ParsedCMAFSegment, searchTail bool) (int64, float64, bool) {
		if neighborParsed == nil {
			return 0, 0, false
		}
		tmpMP4 := filepath.Join(winDir, "ts_align_"+label+".mp4")
		defer func() { _ = os.Remove(tmpMP4) }()
		if err := mediautil.ConcatFilesBinary(tmpMP4, initPath, origSegPath(segPos)); err != nil {
			return 0, 0, false
		}
		pcmSeg, err := transcode.DecodeMonoPCM(ctx, u.ffmpegBin, tmpMP4, corrRate)
		if err != nil || len(pcmSeg) < 4000 {
			return 0, 0, false
		}
		edge := len(pcmSeg) / 10
		sliceLen := min(len(pcmSeg)-2*edge, 2*corrRate)
		if sliceLen < 2000 {
			return 0, 0, false
		}
		needle := pcmSeg[edge : edge+sliceLen]

		// Search the first 120s for "before" neighbor, or last 120s for "after" neighbor
		// (falling back to the full slice if the slice is shorter than 120s).
		searchSpan := 120 * corrRate
		minLag := 0
		maxLag := len(pcmAO) - len(needle)
		if !searchTail && maxLag > searchSpan {
			maxLag = searchSpan
		}
		if searchTail && len(pcmAO)-searchSpan > 0 {
			minLag = len(pcmAO) - searchSpan
		}

		c, lag8k, found := transcode.CrossCorrelatePCM(needle, pcmAO, minLag, maxLag)
		if !found || c < unmuteAudioCorrThreshold {
			return 0, c, false
		}
		neighborStartInAO := int64(lag8k-edge) * scaleToAudio
		computed := neighborStartInAO + (firstParsed.AudioBaseDecodeTime - neighborParsed.AudioBaseDecodeTime)
		return computed, c, true
	}

	beforeStart, beforeCorr, hasBefore := correlate("before", exactFirst-1, beforeParsed, false)
	afterStart, afterCorr, hasAfter := correlate("after", exactLast+1, afterParsed, true)

	if hasBefore && hasAfter {
		drift := abs64(beforeStart - afterStart)
		if drift > unmuteMaxBoundaryDriftSamp {
			return 0, "", fmt.Errorf("before/after ts alignment diverged by %d samples (before=%d corr=%.4f, after=%d corr=%.4f)",
				drift, beforeStart, beforeCorr, afterStart, afterCorr)
		}
		return beforeStart, fmt.Sprintf("ts_audio_both(corr=%.4f/%.4f,drift=%dsamp)", beforeCorr, afterCorr, drift), nil
	}
	if hasBefore {
		return beforeStart, fmt.Sprintf("ts_audio_before(corr=%.4f)", beforeCorr), nil
	}
	if hasAfter {
		return afterStart, fmt.Sprintf("ts_audio_after(corr=%.4f)", afterCorr), nil
	}
	return 0, "", fmt.Errorf("could not verify ts slice alignment (beforeCorr=%.4f afterCorr=%.4f)", beforeCorr, afterCorr)
}

func (u *Unmuter) probeTSBasePTS(ctx context.Context, item ArchiveOrgTSItem) (float64, error) {
	end := min(item.SizeBytes-1, int64(tsProbeBytes-1))
	data, err := fetchHTTPByteRangeWithFailover(ctx, u.httpClient, item.FileURLs, 0, end)
	if err != nil {
		return 0, err
	}
	pts, ok := transcode.ParseMPEGTSFirstPTSSec(data)
	if !ok {
		return 0, errors.New("no valid MPEG-TS PTS found at byte 0")
	}
	return pts, nil
}

func (u *Unmuter) probeTSRelativeSec(ctx context.Context, item ArchiveOrgTSItem, basePTS float64, byteOff int64) (float64, error) {
	start := max(int64(0), (byteOff/188)*188)
	end := min(item.SizeBytes-1, start+tsProbeBytes-1)
	if end <= start {
		return 0, errors.New("probe offset past EOF")
	}
	data, err := fetchHTTPByteRangeWithFailover(ctx, u.httpClient, item.FileURLs, start, end)
	if err != nil {
		return 0, err
	}
	pts, ok := transcode.ParseMPEGTSFirstPTSSec(data)
	if !ok {
		return 0, fmt.Errorf("no valid MPEG-TS PTS found at byte %d", start)
	}
	rel := pts - basePTS
	if rel < -10.0 {
		rel += tsPTSWrapSec
	}
	return max(0.0, rel), nil
}

func (u *Unmuter) findTSByteOffsetForSec(ctx context.Context, item ArchiveOrgTSItem, basePTS, targetSec float64) (int64, error) {
	if targetSec <= 0 {
		return 0, nil
	}
	durSec := float64(item.DurationMS) / 1000.0
	if durSec > 0 && targetSec >= durSec {
		return item.SizeBytes - 1, nil
	}

	lo := int64(0)
	hi := item.SizeBytes - 1
	// Seed first probe with proportional estimate so convergence takes only ~5-7 probes.
	for iter := 0; iter < 14 && (hi-lo) > tsBinarySearchStopBytes; iter++ {
		var mid int64
		if iter == 0 && durSec > 0 {
			frac := min(0.99, max(0.01, targetSec/durSec))
			mid = int64(math.Round(frac * float64(item.SizeBytes)))
		} else {
			mid = lo + (hi-lo)/2
		}
		sec, err := u.probeTSRelativeSec(ctx, item, basePTS, mid)
		if err != nil {
			// If a mid-stream byte probe missed a PMT, nudge forward 512 KiB once.
			sec, err = u.probeTSRelativeSec(ctx, item, basePTS, min(item.SizeBytes-tsProbeBytes, mid+512*1024))
			if err != nil {
				return 0, err
			}
		}
		if sec < targetSec {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo + (hi-lo)/2, nil
}

func (u *Unmuter) downloadTSByteRangeParallel(ctx context.Context, urls []string, byteStart, byteEnd int64, dstPath string) error {
	total := byteEnd - byteStart + 1
	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := f.Truncate(total); err != nil {
		return err
	}

	type rangeChunk struct {
		idx   int
		start int64
		end   int64
	}
	var chunks []rangeChunk
	for off := byteStart; off <= byteEnd; off += tsRangeChunkBytes {
		end := min(byteEnd, off+tsRangeChunkBytes-1)
		chunks = append(chunks, rangeChunk{
			idx:   len(chunks),
			start: off,
			end:   end,
		})
	}

	return mediautil.RunPool(ctx, chunks, unmuteDownloadConcurrency, func(ctx context.Context, ch rangeChunk) error {
		orderedURLs := make([]string, len(urls))
		for i := range urls {
			orderedURLs[i] = urls[(ch.idx+i)%len(urls)]
		}
		data, dlErr := fetchHTTPByteRangeWithFailover(ctx, u.httpClient, orderedURLs, ch.start, ch.end)
		if dlErr != nil {
			return fmt.Errorf("chunk %d [%d-%d]: %w", ch.idx, ch.start, ch.end, dlErr)
		}
		wantLen := int(ch.end - ch.start + 1)
		if len(data) != wantLen {
			return fmt.Errorf("chunk %d short range body: got %d bytes, want %d", ch.idx, len(data), wantLen)
		}
		if _, wErr := f.WriteAt(data, ch.start-byteStart); wErr != nil {
			return wErr
		}
		return nil
	})
}

func fetchHTTPByteRangeWithFailover(ctx context.Context, client *http.Client, urls []string, start, end int64) ([]byte, error) {
	var lastErr error
	for _, rawURL := range urls {
		if strings.TrimSpace(rawURL) == "" {
			continue
		}
		for attempt := 0; attempt < 3; attempt++ {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			reqCtx, cancel := context.WithTimeout(ctx, tsRangeTimeout)
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
			if err != nil {
				cancel()
				lastErr = err
				break
			}
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			req.Header.Set("User-Agent", archiveOrgUserAgent)
			resp, err := client.Do(req)
			if err != nil {
				cancel()
				lastErr = err
				time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
				continue
			}
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, (end-start+1)+1024))
			_ = resp.Body.Close()
			cancel()
			if readErr != nil {
				lastErr = readErr
				time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
				continue
			}
			if resp.StatusCode == http.StatusPartialContent || (resp.StatusCode == http.StatusOK && start == 0) {
				if int64(len(body)) > end-start+1 {
					body = body[:end-start+1]
				}
				return body, nil
			}
			lastErr = fmt.Errorf("range GET %s returned HTTP %d", rawURL, resp.StatusCode)
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				time.Sleep(time.Duration(attempt+1) * time.Second)
				continue
			}
			break
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no URLs provided for byte-range fetch")
	}
	return nil, lastErr
}
