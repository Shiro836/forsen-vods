package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

const (
	tsProbeBytes            = 256 * 1024
	tsID3AnchorProbeBytes   = 4 * 1024 * 1024 // Spans ~5.2s of raw Twitch TS (~2-3 live 2s ID3 boundaries) while staying fast on throttled Archive.org nodes
	tsBinarySearchStopBytes = 4 * 1024 * 1024
	tsPostAdStopBytes       = 512 * 1024
	tsRangePaddingBytes     = 8 * 1024 * 1024
	tsRangeChunkBytes       = 4 * 1024 * 1024
	tsMaxSliceBytes         = 1024 * 1024 * 1024 // 1 GiB safety cap per window
	tsMarginSec             = 60.0
	tsPTSWrapSec            = float64(int64(1)<<33) / 90000.0
	tsRangeTimeout          = 120 * time.Second
	tsAdTruncatedMaxDurMS   = int64(120_000)
	tsAdTruncatedMinBytes   = int64(200 * 1024 * 1024)
	tsEstimatedBytesPerSec  = 790.0 * 1024.0 // 790 KiB/s ≈ 6.32 Mbps raw Twitch stream
	tsAnchorCacheMaxEntries = 256
)

type unmuteTSMatcher interface {
	FindMatchingItems(ctx context.Context, startedAt time.Time, durationMS int64) ([]ArchiveOrgTSItem, error)
}

type tsItemAnchor struct {
	calibrated                 bool      // true when anchored to a post-ad Twitch ID3 TDEN/TDTG + PTS
	anchorByte                 int64     // 188-aligned byte offset guaranteed to be in anchorPTS's epoch
	anchorPTS                  float64   // 90 kHz PTS in seconds at anchorByte (post-ad epoch)
	anchorWallUTC              time.Time // UTC wall-clock timestamp at anchorPTS (ID3 TDEN/TDTG or item.StartedAt fallback)
	estDurationSec             float64   // total estimated/measured file duration in seconds
	remDurationSec             float64   // estimated/measured remaining duration from anchorByte to EOF in seconds
	hasPreRollAd               bool      // true if leading bytes carried a Twitch content=ad slate
	hasLeadingPTSDiscontinuity bool      // true if byte 0's PTS is in a different epoch than anchorPTS
}

type tsAnchorCacheKey struct {
	identifier    string
	sizeBytes     int64
	startedAtUnix int64
	firstURL      string
}

var (
	tsAnchorCacheMu sync.Mutex
	tsAnchorCache   = make(map[tsAnchorCacheKey]tsItemAnchor)
)

func isTSDurationAdTruncatedOrMissing(durationMS, sizeBytes int64) bool {
	return durationMS <= 0 || (durationMS < tsAdTruncatedMaxDurMS && sizeBytes > tsAdTruncatedMinBytes)
}

func effectiveTSDurationMS(durationMS, sizeBytes int64) int64 {
	if !isTSDurationAdTruncatedOrMissing(durationMS, sizeBytes) {
		return durationMS
	}
	if sizeBytes <= 0 {
		return 0
	}
	return int64(math.Round((float64(sizeBytes) / tsEstimatedBytesPerSec) * 1000.0))
}

func effectiveTSItemDurationSec(item ArchiveOrgTSItem) float64 {
	if isTSDurationAdTruncatedOrMissing(item.DurationMS, item.SizeBytes) {
		if item.SizeBytes <= 0 {
			return 0
		}
		return float64(item.SizeBytes) / tsEstimatedBytesPerSec
	}
	return float64(item.DurationMS) / 1000.0
}

func (u *Unmuter) log() *slog.Logger {
	if u != nil && u.logger != nil {
		return u.logger
	}
	return slog.Default()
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
	winUTCStart := arch.StartedAt.UTC().Add(time.Duration(math.Round(winAV1StartSec*1000)) * time.Millisecond)
	winUTCEnd := arch.StartedAt.UTC().Add(time.Duration(math.Round(winAV1EndSec*1000)) * time.Millisecond)

	selector := newMirrorSelector()

	// Calibrate candidate .ts items using in-band Twitch ID3 TDEN + PES PTS so uploader
	// filename clock skew and pre-roll ad PTS discontinuities never cause false misses or bad seeks.
	var (
		chosenItem   *ArchiveOrgTSItem
		chosenAnchor tsItemAnchor
		lastCalErr   error
	)
	for i := range tsItems {
		item := &tsItems[i]
		if item.SizeBytes <= 0 || len(item.FileURLs) == 0 || item.FileExt != ".ts" {
			continue
		}
		anchor, err := u.getOrCalibrateTSItemAnchor(ctx, selector, *item)
		if err != nil {
			lastCalErr = err
			u.log().Warn("unmute: failed to calibrate archive_org_ts item",
				"archive_id", arch.ID,
				"ts_item", item.Identifier,
				"err", err,
			)
			continue
		}
		if tsAnchorCoversWindow(anchor, winUTCStart, winUTCEnd) {
			chosenItem = item
			chosenAnchor = anchor
			break
		}
	}
	if chosenItem == nil {
		if lastCalErr != nil {
			return nil, false, "", fmt.Errorf("no archive_org_ts item covers [%.0fs..%.0fs] (last probe error: %w)", winAV1StartSec, winAV1EndSec, lastCalErr)
		}
		return nil, false, "", fmt.Errorf("no archive_org_ts item covers [%.0fs..%.0fs]", winAV1StartSec, winAV1EndSec)
	}

	// Parse original AV1 segments and neighbors once before slice download / retry loop.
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

	var minSafeByte int64
	if chosenAnchor.hasLeadingPTSDiscontinuity && chosenAnchor.anchorByte > 0 {
		postAdByte, err := u.findTSPostAdStartByte(ctx, selector, *chosenItem, chosenAnchor)
		if err != nil {
			minSafeByte = chosenAnchor.anchorByte
		} else {
			minSafeByte = postAdByte
		}
	}

	var (
		newTFDTs     []int64
		perSegFrames [][]transcode.AACFrame
	)
	margins := []float64{tsMarginSec, tsMarginSec * 2, tsMarginSec * 4}
	for attempt, marginSec := range margins {
		paddingBytes := int64(tsRangePaddingBytes) * int64(attempt+1)

		targetRelStart := winUTCStart.Sub(chosenAnchor.anchorWallUTC).Seconds() - marginSec
		targetRelEnd := winUTCEnd.Sub(chosenAnchor.anchorWallUTC).Seconds() + marginSec

		var byteStart, byteEnd int64
		var err error
		if targetRelStart <= 0 {
			byteStart = minSafeByte
		} else {
			byteStart, err = u.findTSByteOffsetFromAnchor(ctx, selector, *chosenItem, chosenAnchor, targetRelStart)
			if err != nil {
				return nil, false, chosenItem.Identifier, fmt.Errorf("seek start %.1fs on %s: %w", targetRelStart, chosenItem.Identifier, err)
			}
		}
		if targetRelEnd <= 0 {
			byteEnd = max(minSafeByte, chosenAnchor.anchorByte)
		} else {
			byteEnd, err = u.findTSByteOffsetFromAnchor(ctx, selector, *chosenItem, chosenAnchor, targetRelEnd)
			if err != nil {
				return nil, false, chosenItem.Identifier, fmt.Errorf("seek end %.1fs on %s: %w", targetRelEnd, chosenItem.Identifier, err)
			}
		}

		byteStart = max(minSafeByte, ((byteStart-paddingBytes)/188)*188)
		byteEnd = min(chosenItem.SizeBytes-1, byteEnd+paddingBytes)
		if byteEnd <= byteStart {
			return nil, false, chosenItem.Identifier, fmt.Errorf("invalid ts byte range [%d..%d]", byteStart, byteEnd)
		}
		sliceBytes := byteEnd - byteStart + 1
		if sliceBytes > tsMaxSliceBytes {
			return nil, false, chosenItem.Identifier, fmt.Errorf("ts byte range %d exceeds cap %d", sliceBytes, tsMaxSliceBytes)
		}

		u.log().Info("unmute: downloading archive_org_ts byte-range slice",
			"archive_id", arch.ID,
			"ts_item", chosenItem.Identifier,
			"calibrated", chosenAnchor.calibrated,
			"rel_sec", fmt.Sprintf("%.0f..%.0f", targetRelStart, targetRelEnd),
			"margin_sec", marginSec,
			"bytes_mb", fmt.Sprintf("%.1f", float64(sliceBytes)/(1024*1024)),
		)

		sliceTSPath := filepath.Join(winDir, "ao_slice.ts")
		if err := u.downloadTSByteRangeParallel(ctx, selector, chosenItem.FileURLs, byteStart, byteEnd, sliceTSPath); err != nil {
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

		// Cross-correlate unmuted before/after neighbor segments across the slice head/tail.
		srcStartSample, alignMethod, err := u.alignWindowAgainstTSSlice(
			ctx, winDir, initPath, aoAudioMP4, initMeta.AudioTimescale,
			exactFirst, exactLast, origSegPath,
			parsedSegs[0], beforeParsed, afterParsed,
		)
		if err != nil {
			return nil, false, chosenItem.Identifier, fmt.Errorf("ts slice alignment failed: %w", err)
		}
		u.log().Info("unmute: verified archive_org_ts window alignment",
			"archive_id", arch.ID,
			"ts_item", chosenItem.Identifier,
			"window_sec", fmt.Sprintf("%d..%d", winStartMS/1000, winEndMS/1000),
			"av1_segs", fmt.Sprintf("%d..%d", exactFirst, exactLast),
			"method", alignMethod,
			"src_start_sample", srcStartSample,
		)

		newTFDTs, perSegFrames, err = transcode.SliceAudioFramesForSegments(parsedSegs, nextSegAudioTFDT, audioTrack, srcStartSample)
		if err != nil {
			canExpand := !(byteStart == minSafeByte && srcStartSample < 0)
			if attempt+1 < len(margins) && canExpand && isTSAudioSliceShortfall(err) {
				u.log().Warn("unmute: archive_org_ts audio slice ran dry; retrying with larger margin",
					"archive_id", arch.ID,
					"ts_item", chosenItem.Identifier,
					"prev_margin_sec", marginSec,
					"next_margin_sec", margins[attempt+1],
					"err", err,
				)
				continue
			}
			return nil, false, chosenItem.Identifier, fmt.Errorf("slice audio frames: %w", err)
		}
		break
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

func isTSAudioSliceShortfall(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "ran dry") || strings.Contains(msg, "does not cover start sample")
}

func tsAnchorCoversWindow(anchor tsItemAnchor, winUTCStart, winUTCEnd time.Time) bool {
	if anchor.anchorWallUTC.IsZero() {
		return false
	}
	preSec := float64(anchor.anchorByte) / tsEstimatedBytesPerSec
	const slackSec = 120.0
	coverStart := anchor.anchorWallUTC.Add(-time.Duration(math.Round((preSec+slackSec)*1000)) * time.Millisecond)
	coverEnd := anchor.anchorWallUTC.Add(time.Duration(math.Round((anchor.remDurationSec+slackSec)*1000)) * time.Millisecond)
	return !winUTCStart.Before(coverStart) && !winUTCEnd.After(coverEnd)
}

func (u *Unmuter) getOrCalibrateTSItemAnchor(ctx context.Context, selector *mirrorSelector, item ArchiveOrgTSItem) (tsItemAnchor, error) {
	firstURL := ""
	if len(item.FileURLs) > 0 {
		firstURL = item.FileURLs[0]
	}
	key := tsAnchorCacheKey{
		identifier:    item.Identifier,
		sizeBytes:     item.SizeBytes,
		startedAtUnix: item.StartedAt.UTC().UnixNano(),
		firstURL:      firstURL,
	}

	tsAnchorCacheMu.Lock()
	if cached, ok := tsAnchorCache[key]; ok {
		tsAnchorCacheMu.Unlock()
		return cached, nil
	}
	tsAnchorCacheMu.Unlock()

	anchor, err := u.calibrateTSItemAnchor(ctx, selector, item)
	if err != nil {
		return tsItemAnchor{}, err
	}

	tsAnchorCacheMu.Lock()
	if len(tsAnchorCache) >= tsAnchorCacheMaxEntries {
		clear(tsAnchorCache)
	}
	tsAnchorCache[key] = anchor
	tsAnchorCacheMu.Unlock()
	return anchor, nil
}

// calibrateTSItemAnchor establishes an authoritative (anchorByte, anchorPTS, anchorWallUTC)
// reference on post-ad content in a monolithic Twitch .ts file. If byte 0 starts with a Twitch
// pre-roll ad slate or lacks a non-ad ID3 TDEN, it probes past the ad boundary so downstream
// coverage checks and binary-search seeks are immune to filename clock skew and ad PTS resets.
func (u *Unmuter) calibrateTSItemAnchor(ctx context.Context, selector *mirrorSelector, item ArchiveOrgTSItem) (tsItemAnchor, error) {
	if item.SizeBytes <= 0 || len(item.FileURLs) == 0 {
		return tsItemAnchor{}, errors.New("empty archive_org_ts item")
	}

	estDurSec := effectiveTSItemDurationSec(item)
	headEnd := min(item.SizeBytes-1, int64(tsProbeBytes-1))
	headData, err := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, item.FileURLs, 0, headEnd)
	if err != nil {
		return tsItemAnchor{}, fmt.Errorf("probe byte 0 on %s: %w", item.Identifier, err)
	}

	basePTS, hasBasePTS := transcode.ParseMPEGTSFirstPTSSec(headData)
	anchorByte, anchorPTS, anchorWallUTC, headHadAd, found := extractPostAdAnchorFromSlice(0, headData)
	hasPreRollAd := headHadAd

	if !found {
		// Probe past any pre-roll ad slate (~26-30s ≈ 21-28 MiB) or mid-segment start.
		var offsets []int64
		if item.SizeBytes > 32*1024*1024 {
			if hasPreRollAd {
				offsets = []int64{32 * 1024 * 1024, 44 * 1024 * 1024, 56 * 1024 * 1024}
			} else {
				offsets = []int64{int64(tsProbeBytes), 32 * 1024 * 1024, 44 * 1024 * 1024, 56 * 1024 * 1024}
			}
		} else if headEnd+1 < item.SizeBytes {
			step := int64(tsID3AnchorProbeBytes)
			for off := ((headEnd + 1) / 188) * 188; off < item.SizeBytes && len(offsets) < 3; off += step {
				offsets = append(offsets, off)
			}
		}

		for i, off := range offsets {
			if off >= item.SizeBytes {
				break
			}
			probeStart := (off / 188) * 188
			probeEnd := min(item.SizeBytes-1, probeStart+int64(tsID3AnchorProbeBytes)-1)
			if probeEnd <= probeStart {
				break
			}
			sliceData, pErr := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, item.FileURLs, probeStart, probeEnd)
			if pErr != nil {
				return tsItemAnchor{}, fmt.Errorf("probe post-ad ID3 at byte %d on %s: %w", probeStart, item.Identifier, pErr)
			}
			tags := mediautil.ParseTwitchID3Tags(sliceData)
			if ab, ap, aw, sliceHadAd, ok := extractPostAdAnchorFromSlice(probeStart, sliceData); ok {
				anchorByte = ab
				anchorPTS = ap
				anchorWallUTC = aw
				if sliceHadAd {
					hasPreRollAd = true
				}
				found = true
				break
			}
			if anyAdTag(tags) {
				hasPreRollAd = true
				continue
			}
			// If we saw zero Twitch ID3 tags across a full 12 MiB span (with no ad detected),
			// this .ts file carries no in-band ID3 metadata; stop probing and fall back cleanly.
			if i == 0 && !hasPreRollAd && len(tags) == 0 {
				break
			}
		}
	}

	if !found {
		if !hasBasePTS {
			return tsItemAnchor{}, errors.New("no valid MPEG-TS PTS found at byte 0")
		}
		return tsItemAnchor{
			calibrated:     false,
			anchorByte:     0,
			anchorPTS:      basePTS,
			anchorWallUTC:  item.StartedAt.UTC(),
			estDurationSec: estDurSec,
			remDurationSec: estDurSec,
		}, nil
	}

	hasLeadingPTSDiscontinuity := false
	if anchorByte > 0 {
		if !hasBasePTS {
			hasLeadingPTSDiscontinuity = true
		} else {
			d := ptsSignedDeltaSec(basePTS, anchorPTS)
			if d < -2.0 || d > 600.0 {
				hasLeadingPTSDiscontinuity = true
			}
		}
	}

	estPreSec := float64(anchorByte) / tsEstimatedBytesPerSec
	remDurSec := max(0.0, estDurSec-estPreSec)

	// When Archive.org metadata had ad-truncated or missing duration, probe the last 256 KiB
	// once to measure actual post-ad PTS span so lower-bitrate VODs aren't clipped short.
	if isTSDurationAdTruncatedOrMissing(item.DurationMS, item.SizeBytes) && item.SizeBytes-anchorByte > int64(tsProbeBytes) {
		tailStart := max(anchorByte, ((item.SizeBytes-int64(tsProbeBytes))/188)*188)
		if tailData, tErr := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, item.FileURLs, tailStart, item.SizeBytes-1); tErr == nil {
			if tailPTS, ok := transcode.ParseMPEGTSFirstPTSSec(tailData); ok {
				tailRel := tailPTS - anchorPTS
				if tailRel < -10.0 {
					tailRel += tsPTSWrapSec
				}
				if tailRel > 0 && tailRel < 24*3600 {
					remDurSec = tailRel
					estDurSec = max(estDurSec, estPreSec+tailRel)
				}
			}
		}
	}

	return tsItemAnchor{
		calibrated:                 true,
		anchorByte:                 anchorByte,
		anchorPTS:                  anchorPTS,
		anchorWallUTC:              anchorWallUTC.UTC(),
		estDurationSec:             estDurSec,
		remDurationSec:             remDurSec,
		hasPreRollAd:               hasPreRollAd,
		hasLeadingPTSDiscontinuity: hasLeadingPTSDiscontinuity,
	}, nil
}

func extractPostAdAnchorFromSlice(probeStart int64, data []byte) (anchorByte int64, anchorPTS float64, anchorWallUTC time.Time, sliceHadAd bool, found bool) {
	tags := mediautil.ParseTwitchID3Tags(data)
	if len(tags) == 0 {
		return 0, 0, time.Time{}, false, false
	}

	var chosen mediautil.TwitchID3Tag
	hasChosen := false
	for _, tag := range tags {
		if tag.IsAd {
			sliceHadAd = true
			continue
		}
		if !hasChosen && !tag.WallTime().IsZero() {
			chosen = tag
			hasChosen = true
		}
	}
	if !hasChosen {
		return 0, 0, time.Time{}, sliceHadAd, false
	}

	var tagPTS float64
	if chosen.HasPTS {
		tagPTS = float64(chosen.PTS90k) / 90000.0
	} else {
		p, ok := transcode.ParseMPEGTSFirstPTSSec(data)
		if !ok {
			return 0, 0, time.Time{}, sliceHadAd, false
		}
		tagPTS = p
	}

	// Fast path: slice contains no ad tags and its leading media PTS is continuous with chosen.PTS90k.
	if !sliceHadAd {
		if startPTS, ok := transcode.ParseMPEGTSFirstPTSSec(data); ok {
			d := ptsSignedDeltaSec(startPTS, tagPTS)
			if d >= -2.0 && d <= 60.0 {
				startWall := chosen.WallTime().Add(-time.Duration(math.Round(d*1000)) * time.Millisecond)
				return (probeStart / 188) * 188, startPTS, startWall.UTC(), false, true
			}
		}
	}

	// The slice straddled an ad boundary or PTS discontinuity; scan in-memory to find the
	// first 188-aligned offset inside data that is strictly in chosen's post-ad PTS epoch.
	step := 64 * 1024
	if len(data)/16 < step {
		step = len(data) / 16
	}
	step = max(188, (step/188)*188)

	for off := 0; off < len(data); off += step {
		end := min(len(data), off+step)
		chunk := data[off:end]
		if anyAdTag(mediautil.ParseTwitchID3Tags(chunk)) {
			continue
		}
		cPTS, ok := transcode.ParseMPEGTSFirstPTSSec(chunk)
		if !ok {
			continue
		}
		cd := ptsSignedDeltaSec(cPTS, tagPTS)
		if cd >= -120.0 && cd <= 60.0 {
			wall := chosen.WallTime().Add(-time.Duration(math.Round(cd*1000)) * time.Millisecond)
			return ((probeStart + int64(off)) / 188) * 188, cPTS, wall.UTC(), sliceHadAd, true
		}
	}

	return ((probeStart + int64(len(data))) / 188) * 188, tagPTS, chosen.WallTime().UTC(), sliceHadAd, true
}

func anyAdTag(tags []mediautil.TwitchID3Tag) bool {
	for _, t := range tags {
		if t.IsAd {
			return true
		}
	}
	return false
}

func ptsSignedDeltaSec(fromSec, toSec float64) float64 {
	d := toSec - fromSec
	half := tsPTSWrapSec / 2.0
	if d < -half {
		d += tsPTSWrapSec
	} else if d >= half {
		d -= tsPTSWrapSec
	}
	return d
}

// findTSPostAdStartByte binary-searches [0 .. anchor.anchorByte] to locate the earliest
// 188-aligned offset in anchor.anchorPTS's post-ad PTS epoch so a leading discontinuous
// Twitch pre-roll ad is never included in ao_slice.ts.
func (u *Unmuter) findTSPostAdStartByte(ctx context.Context, selector *mirrorSelector, item ArchiveOrgTSItem, anchor tsItemAnchor) (int64, error) {
	lo := int64(0)
	hi := anchor.anchorByte
	for iter := 0; iter < 10 && (hi-lo) > tsPostAdStopBytes; iter++ {
		mid := ((lo + (hi-lo)/2) / 188) * 188
		end := min(item.SizeBytes-1, mid+int64(tsProbeBytes)-1)
		data, err := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, item.FileURLs, mid, end)
		if err != nil {
			return 0, err
		}
		pts, ok := transcode.ParseMPEGTSFirstPTSSec(data)
		hasAd := anyAdTag(mediautil.ParseTwitchID3Tags(data))
		inEpoch := ok && !hasAd && ptsSignedDeltaSec(pts, anchor.anchorPTS) >= -5.0 && ptsSignedDeltaSec(pts, anchor.anchorPTS) <= 600.0
		if inEpoch {
			hi = mid
		} else {
			lo = mid
		}
	}
	return (hi / 188) * 188, nil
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

		// Search the first 180s for "before" neighbor, or last 180s for "after" neighbor
		// (falling back to the full slice if the slice is shorter than 180s).
		searchSpan := 180 * corrRate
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

func nonAdID3WallTime(data []byte) (time.Time, bool) {
	for _, tag := range mediautil.ParseTwitchID3Tags(data) {
		if tag.IsAd {
			continue
		}
		if wt := tag.WallTime(); !wt.IsZero() {
			return wt.UTC(), true
		}
	}
	return time.Time{}, false
}

// probeTSID3WallSec reads an authoritative non-ad Twitch ID3 TDEN/TDTG wall-clock
// timestamp near byteOff (stepping forward past any mid-stream ad slate). Used whenever
// PES PTS resets mid-stream or a probe lands inside a mid-stream ad discontinuity.
func (u *Unmuter) probeTSID3WallSec(ctx context.Context, selector *mirrorSelector, item ArchiveOrgTSItem, anchor tsItemAnchor, byteOff int64) (float64, bool, error) {
	if !anchor.calibrated || anchor.anchorWallUTC.IsZero() {
		return 0, false, nil
	}
	step := int64(tsID3AnchorProbeBytes)
	start := max(anchor.anchorByte, (byteOff/188)*188)
	for try := 0; try < 3 && start < item.SizeBytes; try++ {
		end := min(item.SizeBytes-1, start+step-1)
		if end <= start {
			break
		}
		data, err := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, item.FileURLs, start, end)
		if err != nil {
			return 0, false, err
		}
		if wt, ok := nonAdID3WallTime(data); ok {
			return max(0.0, wt.Sub(anchor.anchorWallUTC).Seconds()), true, nil
		}
		start = ((end + 1) / 188) * 188
	}
	return 0, false, nil
}

func (u *Unmuter) probeTSRelativeSec(ctx context.Context, selector *mirrorSelector, item ArchiveOrgTSItem, anchor tsItemAnchor, byteOff int64) (float64, error) {
	start := max(int64(0), (byteOff/188)*188)
	end := min(item.SizeBytes-1, start+tsProbeBytes-1)
	if end <= start {
		return 0, errors.New("probe offset past EOF")
	}
	data, err := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, item.FileURLs, start, end)
	if err != nil {
		return 0, err
	}

	// Fast path: if this 256 KiB slice already contains a non-ad Twitch ID3 wall-clock tag,
	// prefer it directly since UTC wall clock is immune to mid-stream PTS resets and drift.
	if anchor.calibrated && !anchor.anchorWallUTC.IsZero() {
		if wt, ok := nonAdID3WallTime(data); ok {
			return max(0.0, wt.Sub(anchor.anchorWallUTC).Seconds()), nil
		}
		if anyAdTag(mediautil.ParseTwitchID3Tags(data)) {
			if wallSec, ok, wErr := u.probeTSID3WallSec(ctx, selector, item, anchor, start); wErr != nil {
				return 0, wErr
			} else if ok {
				return wallSec, nil
			}
		}
	}

	pts, ok := transcode.ParseMPEGTSFirstPTSSec(data)
	if !ok {
		if wallSec, wOk, wErr := u.probeTSID3WallSec(ctx, selector, item, anchor, start); wErr == nil && wOk {
			return wallSec, nil
		}
		return 0, fmt.Errorf("no valid MPEG-TS PTS found at byte %d", start)
	}

	rel := pts - anchor.anchorPTS
	nearPTSWrap := tsPTSWrapSec-anchor.anchorPTS < 24*3600
	if rel < -10.0 && nearPTSWrap {
		rel += tsPTSWrapSec
	}

	// Guard against mid-stream OBS/Twitch PTS resets (which make rel negative, >24h, or far
	// below the physical byte offset) by falling back to a 4 MiB ID3 TDEN wall-clock probe.
	expectedSec := 0.0
	if byteOff > anchor.anchorByte {
		expectedSec = float64(byteOff-anchor.anchorByte) / tsEstimatedBytesPerSec
	}
	ptsDiscontinuous := rel < -10.0 || rel > 24*3600 || (expectedSec > 1800 && rel < expectedSec*0.35)
	if ptsDiscontinuous {
		if wallSec, wOk, wErr := u.probeTSID3WallSec(ctx, selector, item, anchor, start); wErr != nil {
			return 0, wErr
		} else if wOk {
			return wallSec, nil
		}
		// Uncalibrated file without ID3: keep legacy 33-bit wrap fallback if rel < -10.
		if rel < -10.0 {
			rel += tsPTSWrapSec
		}
	}
	return max(0.0, rel), nil
}

func (u *Unmuter) findTSByteOffsetFromAnchor(ctx context.Context, selector *mirrorSelector, item ArchiveOrgTSItem, anchor tsItemAnchor, targetRelSec float64) (int64, error) {
	if targetRelSec <= 0 {
		return anchor.anchorByte, nil
	}
	lo := anchor.anchorByte
	hi := item.SizeBytes - 1
	if hi <= lo {
		return lo, nil
	}

	// Seed first probe with proportional estimate so convergence takes only ~5–7 probes,
	// without blindly clamping to EOF when duration was estimated from file size.
	remDurSec := anchor.remDurationSec
	for iter := 0; iter < 14 && (hi-lo) > tsBinarySearchStopBytes; iter++ {
		var mid int64
		if iter == 0 && remDurSec > 0 {
			frac := min(0.98, max(0.02, targetRelSec/remDurSec))
			mid = lo + int64(math.Round(frac*float64(hi-lo)))
		} else {
			mid = lo + (hi-lo)/2
		}
		sec, err := u.probeTSRelativeSec(ctx, selector, item, anchor, mid)
		if err != nil {
			nudge := min(item.SizeBytes-tsProbeBytes, mid+512*1024)
			if nudge < anchor.anchorByte {
				nudge = anchor.anchorByte
			}
			sec, err = u.probeTSRelativeSec(ctx, selector, item, anchor, nudge)
			if err != nil {
				return 0, err
			}
		}
		if sec < targetRelSec {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo + (hi-lo)/2, nil
}

func (u *Unmuter) downloadTSByteRangeParallel(ctx context.Context, selector *mirrorSelector, urls []string, byteStart, byteEnd int64, dstPath string) error {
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
		data, dlErr := fetchHTTPByteRangeAdaptive(ctx, u.httpClient, selector, urls, ch.start, ch.end)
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
	return fetchHTTPByteRangeAdaptive(ctx, client, newMirrorSelector(), urls, start, end)
}

func fetchHTTPByteRangeAdaptive(ctx context.Context, client *http.Client, selector *mirrorSelector, urls []string, start, end int64) ([]byte, error) {
	mirrors := make([]string, 0, len(urls))
	seen := make(map[string]struct{}, len(urls))
	for _, rawURL := range urls {
		trimmed := strings.TrimSpace(rawURL)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		mirrors = append(mirrors, trimmed)
	}
	if len(mirrors) == 0 {
		return nil, errors.New("no URLs provided for byte-range fetch")
	}
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	if selector == nil {
		selector = newMirrorSelector()
	}

	maxAttempts := min(9, max(3, len(mirrors)*3))
	tried := make(map[string]struct{}, len(mirrors))
	nonRetryable := make(map[string]struct{}, len(mirrors))
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		available := make([]string, 0, len(mirrors))
		for _, m := range mirrors {
			if _, skip := nonRetryable[m]; !skip {
				available = append(available, m)
			}
		}
		if len(available) == 0 {
			break
		}

		targetURL, wait, release := selector.Select(available, tried)
		if wait > 0 {
			if !sleepContext(ctx, wait) {
				release()
				return nil, ctx.Err()
			}
		}

		reqCtx, cancel := context.WithTimeout(ctx, tsRangeTimeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
		if err != nil {
			cancel()
			release()
			lastErr = err
			nonRetryable[targetURL] = struct{}{}
			continue
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		req.Header.Set("User-Agent", archiveOrgUserAgent)

		reqStart := time.Now()
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			release()
			lastErr = err
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			selector.RecordFailure(targetURL, 0, false)
			tried[targetURL] = struct{}{}
			if len(tried) >= len(available) {
				clear(tried)
			}
			continue
		}

		retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		if resp.StatusCode == http.StatusPartialContent || (resp.StatusCode == http.StatusOK && start == 0) {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, (end-start+1)+1024))
			_ = resp.Body.Close()
			cancel()
			release()
			if readErr != nil {
				lastErr = readErr
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				selector.RecordFailure(targetURL, 0, false)
				tried[targetURL] = struct{}{}
				if len(tried) >= len(available) {
					clear(tried)
				}
				continue
			}
			if int64(len(body)) > end-start+1 {
				body = body[:end-start+1]
			}
			selector.RecordSuccess(targetURL, int64(len(body)), time.Since(reqStart))
			return body, nil
		}

		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		cancel()
		release()

		lastErr = &httpStatusError{
			URL:        targetURL,
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			RetryAfter: retryAfter,
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			isRateLimit := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable
			selector.RecordFailure(targetURL, retryAfter, isRateLimit)
			tried[targetURL] = struct{}{}
			if len(tried) >= len(available) {
				clear(tried)
			}
			continue
		}
		// Non-retryable 4xx (or 200 on start>0): exclude this mirror and fail over to any remaining mirror.
		nonRetryable[targetURL] = struct{}{}
		selector.RecordFailure(targetURL, 0, false)
	}

	if lastErr == nil {
		lastErr = errors.New("no URLs provided for byte-range fetch")
	}
	return nil, lastErr
}
