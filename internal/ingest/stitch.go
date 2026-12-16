package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	defaultMinStitchGap      = 15 * time.Second
	contiguousSpanTolerance  = 3 * time.Second
	minTrimSliverSec         = 1.5
	fullSegmentEdgeTolerance = 0.25 // seconds: skip FFmpeg trim if gap covers within 250ms of segment edges
	stitchVODLookupLimit     = 20
	stitchPrefixChapterTolMS = 5000
	ffmpegTrimTimeout        = 60 * time.Second
	ffprobeTimeout           = 20 * time.Second
)

// GapKind identifies where a missing time range falls relative to the live capture.
type GapKind string

const (
	GapPrefix GapKind = "prefix"
	GapMiddle GapKind = "middle"
	GapTail   GapKind = "tail"
)

// Gap describes a detected missing UTC time range in a live archive compared to the
// authoritative Twitch VOD timeline.
type Gap struct {
	Kind                GapKind   `json:"kind"`
	StartUTC            time.Time `json:"start_utc"`
	EndUTC              time.Time `json:"end_utc"`
	DurationMS          int64     `json:"duration_ms"`
	InsertBeforeLiveIdx int       `json:"insert_before_live_idx"`
}

// StitchResult summarizes the outcome of Manager.StitchArchiveGaps.
type StitchResult struct {
	ArchiveID         uuid.UUID `json:"archive_id"`
	TwitchVODID       string    `json:"twitch_vod_id"`
	GapsFound         int       `json:"gaps_found"`
	GapsStitched      int       `json:"gaps_stitched"`
	PrefixShiftMS     int64     `json:"prefix_shift_ms"`
	SegmentsAdded     int       `json:"segments_added"`
	NewDurationMS     int64     `json:"new_duration_ms"`
	ChatChunks        int       `json:"chat_chunks"`
	ChatMessagesAdded int       `json:"chat_messages_added"`
	SkippedReason     string    `json:"skipped_reason,omitempty"`
}

var (
	// ErrVODNotPublishedYet indicates Twitch Helix does not yet list a matching archive VOD
	// for the live stream, so a caller or DAG job should treat it as a transient retry.
	ErrVODNotPublishedYet = errors.New("ingest: matching twitch VOD not published yet")

	// ErrTrimSliverTooShort indicates a requested or resulting boundary trim is shorter than
	// the minimum safe MPEG-TS sliver duration (1.5s) and should be skipped cleanly.
	ErrTrimSliverTooShort = errors.New("ingest: trimmed segment shorter than minimum sliver threshold")
)

type liveSpan struct {
	startUTC time.Time
	endUTC   time.Time
	firstIdx int
	lastIdx  int
}

// DetectGaps compares the live archive's segment PDT coverage against the Twitch VOD window
// [vodStart, vodStart + vodDurationMS] and returns all prefix, middle, and tail gaps >= minGap.
// Every live segment must carry a valid RFC3339Nano PDT timestamp; missing PDT returns an error.
func DetectGaps(vodStart time.Time, vodDurationMS int64, liveSegs []storage.SegmentEntry, minGap time.Duration) ([]Gap, error) {
	if len(liveSegs) == 0 {
		return nil, errors.New("ingest: cannot detect gaps with zero live segments")
	}
	if vodStart.IsZero() {
		return nil, errors.New("ingest: vodStart is required for gap detection")
	}
	if vodDurationMS <= 0 {
		return nil, fmt.Errorf("ingest: invalid vodDurationMS %d for gap detection", vodDurationMS)
	}
	if minGap <= 0 {
		minGap = defaultMinStitchGap
	}

	vodStartUTC := vodStart.UTC()
	vodEndUTC := vodStartUTC.Add(time.Duration(vodDurationMS) * time.Millisecond)

	// Parse every live segment PDT strictly (no guessing).
	spans := make([]liveSpan, 0, 4)
	for i, seg := range liveSegs {
		rawPDT := strings.TrimSpace(seg.PDT)
		if rawPDT == "" {
			return nil, fmt.Errorf("ingest: live segment seq=%d (idx=%d) is missing PDT timestamp", seg.Seq, i)
		}
		segStart, err := time.Parse(time.RFC3339Nano, rawPDT)
		if err != nil {
			return nil, fmt.Errorf("ingest: live segment seq=%d (idx=%d) has invalid PDT %q: %w", seg.Seq, i, rawPDT, err)
		}
		segStart = segStart.UTC()
		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		segEnd := segStart.Add(time.Duration(durMS) * time.Millisecond)

		if len(spans) == 0 {
			spans = append(spans, liveSpan{
				startUTC: segStart,
				endUTC:   segEnd,
				firstIdx: i,
				lastIdx:  i,
			})
			continue
		}

		cur := &spans[len(spans)-1]
		if segStart.Sub(cur.endUTC) <= contiguousSpanTolerance {
			if segEnd.After(cur.endUTC) {
				cur.endUTC = segEnd
			}
			cur.lastIdx = i
		} else {
			spans = append(spans, liveSpan{
				startUTC: segStart,
				endUTC:   segEnd,
				firstIdx: i,
				lastIdx:  i,
			})
		}
	}

	var gaps []Gap

	// 1. Prefix gap before first live span.
	firstSpan := spans[0]
	if prefixDur := firstSpan.startUTC.Sub(vodStartUTC); prefixDur >= minGap {
		gaps = append(gaps, Gap{
			Kind:                GapPrefix,
			StartUTC:            vodStartUTC,
			EndUTC:              firstSpan.startUTC,
			DurationMS:          prefixDur.Milliseconds(),
			InsertBeforeLiveIdx: firstSpan.firstIdx,
		})
	}

	// 2. Middle gaps between consecutive live spans.
	for i := 0; i+1 < len(spans); i++ {
		prevEnd := spans[i].endUTC
		nextStart := spans[i+1].startUTC
		if midDur := nextStart.Sub(prevEnd); midDur >= minGap {
			gaps = append(gaps, Gap{
				Kind:                GapMiddle,
				StartUTC:            prevEnd,
				EndUTC:              nextStart,
				DurationMS:          midDur.Milliseconds(),
				InsertBeforeLiveIdx: spans[i+1].firstIdx,
			})
		}
	}

	// 3. Tail gap after last live span.
	lastSpan := spans[len(spans)-1]
	if tailDur := vodEndUTC.Sub(lastSpan.endUTC); tailDur >= minGap {
		gaps = append(gaps, Gap{
			Kind:                GapTail,
			StartUTC:            lastSpan.endUTC,
			EndUTC:              vodEndUTC,
			DurationMS:          tailDur.Milliseconds(),
			InsertBeforeLiveIdx: len(liveSegs),
		})
	}

	return gaps, nil
}

type ffprobeStream struct {
	CodecType  string `json:"codec_type"`
	Width      int    `json:"width"`
	Height     int    `json:"height"`
	Channels   int    `json:"channels"`
	SampleRate string `json:"sample_rate"`
}

type ffprobeFormat struct {
	StartTime string `json:"start_time"`
	Duration  string `json:"duration"`
}

type ffprobePacket struct {
	PTSTime string `json:"pts_time"`
	DTSTime string `json:"dts_time"`
	Flags   string `json:"flags"`
}

type ffprobeOutput struct {
	Streams []ffprobeStream `json:"streams"`
	Format  ffprobeFormat   `json:"format"`
	Packets []ffprobePacket `json:"packets"`
}

// TrimMPEGTSStreamCopy performs a lossless (-c copy) boundary trim of an MPEG-TS segment.
// When startSec > 0, it probes video keyframe PTS timestamps via ffprobe and snaps startSec
// to the nearest keyframe (adjusting durationSec accordingly so the end boundary stays aligned).
// The output segment is verified with ffprobe to contain a valid video stream and duration >= 1.5s;
// degenerate slivers < 1.5s return ErrTrimSliverTooShort.
func TrimMPEGTSStreamCopy(
	ctx context.Context,
	ffmpegBin, ffprobeBin, inputPath, outputPath string,
	startSec, durationSec float64,
) (actualDurMS int64, err error) {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	if strings.TrimSpace(ffprobeBin) == "" {
		ffprobeBin = "ffprobe"
	}
	if startSec < 0 {
		startSec = 0
	}
	if durationSec > 0 && durationSec < minTrimSliverSec {
		return 0, fmt.Errorf("%w: requested duration %.3fs < %.1fs", ErrTrimSliverTooShort, durationSec, minTrimSliverSec)
	}

	effectiveStart := startSec
	effectiveDur := durationSec

	// When trimming from a non-zero offset, snap to an actual video keyframe PTS so the
	// stream-copied MPEG-TS segment begins cleanly on an IDR frame.
	if startSec > 0 {
		kfOffsets, probeErr := probeVideoKeyframeOffsets(ctx, ffprobeBin, inputPath)
		if probeErr == nil && len(kfOffsets) > 0 {
			snapped := snapToNearestKeyframe(kfOffsets, startSec)
			if effectiveDur > 0 {
				effectiveDur -= snapped - startSec
				if effectiveDur < minTrimSliverSec {
					return 0, fmt.Errorf("%w: keyframe-snapped duration %.3fs < %.1fs", ErrTrimSliverTooShort, effectiveDur, minTrimSliverSec)
				}
			}
			effectiveStart = snapped
		}
	}

	args := []string{"-hide_banner", "-loglevel", "error", "-y"}
	if effectiveStart > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.6f", effectiveStart))
	}
	args = append(args, "-i", inputPath)
	if effectiveDur > 0 {
		args = append(args, "-t", fmt.Sprintf("%.6f", effectiveDur))
	}
	// Map all input streams in original input order (excluding timed_id3/data) so
	// trimmed MPEG-TS segments preserve the exact source PID/stream ordering (e.g.
	// Twitch's 0x100=aac, 0x101=h264) when concatenated with untrimmed segments.
	args = append(args, "-map", "0", "-dn", "-c", "copy", "-mpegts_copyts", "0", "-f", "mpegts", outputPath)

	trimCtx, cancel := context.WithTimeout(ctx, ffmpegTrimTimeout)
	defer cancel()

	var stderr bytes.Buffer
	cmd := exec.CommandContext(trimCtx, ffmpegBin, args...)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: ffmpeg stream-copy trim failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	// Verify output segment has BOTH a valid video stream AND a valid audio stream,
	// plus duration >= minTrimSliverSec, so a video-only sliver can never crash -map 0:a:0.
	durSec, hasVideo, hasAudio, err := probeSegmentVideoAndDuration(ctx, ffprobeBin, outputPath)
	if err != nil {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: verify trimmed segment %q: %w", outputPath, err)
	}
	if !hasVideo {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: trimmed segment %q has no valid video stream", outputPath)
	}
	if !hasAudio {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: trimmed segment %q has no valid audio stream", outputPath)
	}
	if durSec < minTrimSliverSec {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("%w: probed duration %.3fs < %.1fs", ErrTrimSliverTooShort, durSec, minTrimSliverSec)
	}

	return int64(math.Round(durSec * 1000.0)), nil
}

func probeVideoKeyframeOffsets(ctx context.Context, ffprobeBin, inputPath string) ([]float64, error) {
	probeCtx, cancel := context.WithTimeout(ctx, ffprobeTimeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(
		probeCtx,
		ffprobeBin,
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "format=start_time:packet=pts_time,dts_time,flags",
		"-of", "json",
		inputPath,
	)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("ffprobe keyframes: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}

	var out ffprobeOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		return nil, fmt.Errorf("parse ffprobe keyframe json: %w", err)
	}

	baseStart := 0.0
	if s := strings.TrimSpace(out.Format.StartTime); s != "" && s != "N/A" {
		if parsed, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0) {
			baseStart = parsed
		}
	}

	offsets := make([]float64, 0, 8)
	for _, pkt := range out.Packets {
		if !strings.Contains(pkt.Flags, "K") {
			continue
		}
		rawTS := strings.TrimSpace(pkt.PTSTime)
		if rawTS == "" || rawTS == "N/A" {
			rawTS = strings.TrimSpace(pkt.DTSTime)
		}
		if rawTS == "" || rawTS == "N/A" {
			continue
		}
		ts, err := strconv.ParseFloat(rawTS, 64)
		if err != nil || math.IsNaN(ts) || math.IsInf(ts, 0) {
			continue
		}
		rel := ts - baseStart
		if rel < 0 {
			rel = 0
		}
		offsets = append(offsets, rel)
	}
	sort.Float64s(offsets)
	return offsets, nil
}

func snapToNearestKeyframe(keyframes []float64, targetSec float64) float64 {
	best := keyframes[0]
	bestDist := math.Abs(best - targetSec)
	for _, kf := range keyframes[1:] {
		dist := math.Abs(kf - targetSec)
		if dist < bestDist {
			best = kf
			bestDist = dist
		}
	}
	return best
}

func probeSegmentVideoAndDuration(ctx context.Context, ffprobeBin, filePath string) (durationSec float64, hasVideo bool, hasAudio bool, err error) {
	probeCtx, cancel := context.WithTimeout(ctx, ffprobeTimeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(
		probeCtx,
		ffprobeBin,
		"-v", "error",
		"-show_entries", "format=duration:stream=codec_type,width,height,channels,sample_rate",
		"-of", "json",
		filePath,
	)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return 0, false, false, fmt.Errorf("ffprobe verify: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}

	var out ffprobeOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		return 0, false, false, fmt.Errorf("parse ffprobe verify json: %w", err)
	}

	for _, st := range out.Streams {
		if st.CodecType == "video" && st.Width > 0 && st.Height > 0 {
			hasVideo = true
		}
		if st.CodecType == "audio" && st.Channels > 0 {
			hasAudio = true
		}
	}

	durStr := strings.TrimSpace(out.Format.Duration)
	if durStr == "" || durStr == "N/A" {
		return 0, hasVideo, hasAudio, errors.New("ffprobe returned missing format duration")
	}
	dur, err := strconv.ParseFloat(durStr, 64)
	if err != nil || math.IsNaN(dur) || math.IsInf(dur, 0) || dur <= 0 {
		return 0, hasVideo, hasAudio, fmt.Errorf("ffprobe returned invalid duration %q", durStr)
	}
	return dur, hasVideo, hasAudio, nil
}

type vodSegmentSpan struct {
	index    int
	seg      twitch.Segment
	startMS  int64
	endMS    int64
	startUTC time.Time
	endUTC   time.Time
	muted    bool
}

type stitchedSegmentPlan struct {
	gapIdx      int
	vodSpan     vodSegmentSpan
	trimStart   float64
	trimDur     float64
	needsTrim   bool
	stitchSeq   int
	targetKey   string
	pdtUTC      time.Time
}

type timelineEntry struct {
	entry     storage.SegmentEntry
	isVOD     bool
	isTrimmed bool
}

// rebuildStitchedTimeline normalizes Seq, StartMS, Muted, and Discontinuity across a
// spliced live+VOD timeline. It sets Discontinuity=true on every live<->VOD seam AND
// on every boundary touching a trimmed stitch segment (whose -mpegts_copyts 0 resets
// PTS/PCR to ~0s relative to adjacent untrimmed VOD segments).
func rebuildStitchedTimeline(combined []timelineEntry) (rebuilt []storage.SegmentEntry, totalDurMS int64, totalBytes int64) {
	rebuilt = make([]storage.SegmentEntry, len(combined))
	for i := range combined {
		e := combined[i].entry
		if i > 0 {
			prev := combined[i-1]
			if combined[i].isVOD != prev.isVOD || combined[i].isTrimmed || prev.isTrimmed {
				e.Discontinuity = true
			}
		}
		if !combined[i].isVOD {
			e.Muted = false
		}
		e.Seq = i
		e.StartMS = totalDurMS
		totalDurMS += e.DurationMS
		totalBytes += e.Bytes
		rebuilt[i] = e
	}
	return rebuilt, totalDurMS, totalBytes
}

// computeChatOffsetShifts derives ordered incremental timeline shifts for live chat messages
// by comparing each live segment's pre-stitch cumulative offset to its exact post-stitch StartMS.
// Every prefix or middle gap inserted before a live segment produces an OffsetShift at that
// live segment's pre-stitch offset equal to the exact stitched segment duration inserted before
// it; tail gaps appended after the final live segment produce no shift.
func computeChatOffsetShifts(combined []timelineEntry, rebuilt []storage.SegmentEntry) []chat.OffsetShift {
	var (
		shifts          []chat.OffsetShift
		preLiveCursorMS int64
		prevCumShift    int64
	)
	for i := range combined {
		if combined[i].isVOD {
			continue
		}
		cumShift := rebuilt[i].StartMS - preLiveCursorMS
		if cumShift != prevCumShift {
			shifts = append(shifts, chat.OffsetShift{
				PreStitchOffsetMS: preLiveCursorMS,
				DeltaMS:           cumShift - prevCumShift,
			})
			prevCumShift = cumShift
		}
		durMS := combined[i].entry.DurationMS
		if durMS > 0 {
			preLiveCursorMS += durMS
		}
	}
	return shifts
}

// StitchArchiveGaps detects prefix, mid-stream, and tail gaps in a live H.264 archive
// compared to Twitch's published 1080p60 VOD, losslessly splices only the missing VOD
// segments (with keyframe-exact stream-copy boundary trimming), shifts chapter & viewer
// sample offsets when a prefix was added, merges missing chat windows from JustLog,
// and updates MinIO playlists + PostgreSQL archive metadata.
func (m *Manager) StitchArchiveGaps(
	ctx context.Context,
	archiveID uuid.UUID,
	progressFn func(current, total int, msg string),
) (*StitchResult, error) {
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for gap stitching")
	}
	if m.db == nil || m.store == nil || m.helix == nil || m.gql == nil {
		return nil, errors.New("ingest: Manager requires non-nil db, store, helix, and gql clients")
	}

	report := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	// 1. Load archive from DB and verify H.264 source segments still exist.
	archive, err := m.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("ingest: stitch load archive %s: %w", archiveID, err)
	}
	if archive.H264DeletedAt != nil {
		return nil, fmt.Errorf("ingest: cannot stitch archive %s because H.264 source segments were deleted at %s",
			archiveID, archive.H264DeletedAt.UTC().Format(time.RFC3339))
	}

	// 2. Load H.264 SegmentIndex from MinIO.
	hlsKey := h264PlaylistKey(archive.ID)
	segIdxKey := h264SegmentIndexKey(archive.ID)
	segIdx, err := m.store.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return nil, fmt.Errorf("ingest: stitch load H.264 segment index %q: %w", segIdxKey, err)
	}
	if len(segIdx.Segments) == 0 {
		return nil, fmt.Errorf("ingest: stitch archive %s has 0 H.264 segments", archiveID)
	}

	// 3. Resolve matching Twitch VOD via Helix.
	report(0, 1, "Resolving matching Twitch VOD")
	broadcasterID, err := m.resolveBroadcasterID(ctx)
	if err != nil {
		return nil, err
	}
	video, err := m.resolveStitchVOD(ctx, archive, broadcasterID)
	if err != nil {
		return nil, err
	}

	// 4. Fetch 1080p60 chunked VOD media playlist (with <80% anti-bot slate guard).
	report(0, 1, fmt.Sprintf("Fetching 1080p60 VOD playlist for %s", video.ID))
	vodSegs, err := m.fetchVOD1080pSegments(ctx, video)
	if err != nil {
		return nil, err
	}

	// 5. Detect gaps >= 15s between live segment PDTs and Twitch VOD timeline.
	gaps, err := DetectGaps(video.CreatedAt, video.DurationMS, segIdx.Segments, defaultMinStitchGap)
	if err != nil {
		return nil, fmt.Errorf("ingest: detect gaps for archive %s (vod %s): %w", archiveID, video.ID, err)
	}
	if len(gaps) == 0 {
		return &StitchResult{
			ArchiveID:     archiveID,
			TwitchVODID:   video.ID,
			GapsFound:     0,
			NewDurationMS: segIdx.TotalDurationMS,
			SkippedReason: "no gaps >= 15s detected",
		}, nil
	}

	m.logger.Info("stitch: detected live archive gaps",
		"archive_id", archiveID,
		"twitch_vod_id", video.ID,
		"gaps_found", len(gaps),
	)

	// 6. Map VOD segments onto the UTC timeline and compute VOD muted ranges.
	mergedVODMuted := mergeMutedSegments(video.MutedSegments, vodSegs)
	vodStartUTC := video.CreatedAt.UTC()
	vodSpans := make([]vodSegmentSpan, len(vodSegs))
	var vodCursorMS int64
	for i, seg := range vodSegs {
		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		startMS := vodCursorMS
		endMS := vodCursorMS + durMS
		vodSpans[i] = vodSegmentSpan{
			index:    i,
			seg:      seg,
			startMS:  startMS,
			endMS:    endMS,
			startUTC: vodStartUTC.Add(time.Duration(startMS) * time.Millisecond),
			endUTC:   vodStartUTC.Add(time.Duration(endMS) * time.Millisecond),
			muted:    seg.Muted || overlapsMutedRange(startMS, endMS, mergedVODMuted),
		}
		vodCursorMS = endMS
	}

	// 7. Plan ONLY the VOD segments overlapping each detected gap.
	nextStitchSeq := nextAvailableStitchSeq(segIdx.Segments)
	var plans []stitchedSegmentPlan
	for gIdx, gap := range gaps {
		for _, vs := range vodSpans {
			if !vs.endUTC.After(gap.StartUTC) || !vs.startUTC.Before(gap.EndUTC) {
				continue
			}
			segDurSec := float64(vs.endMS-vs.startMS) / 1000.0
			if segDurSec < minTrimSliverSec {
				continue
			}

			trimStart := 0.0
			if gap.StartUTC.After(vs.startUTC) {
				trimStart = gap.StartUTC.Sub(vs.startUTC).Seconds()
			}
			trimEnd := segDurSec
			if gap.EndUTC.Before(vs.endUTC) {
				trimEnd = gap.EndUTC.Sub(vs.startUTC).Seconds()
			}
			trimDur := trimEnd - trimStart
			if trimDur < minTrimSliverSec {
				continue
			}

			needsTrim := trimStart >= fullSegmentEdgeTolerance || (segDurSec-trimEnd) >= fullSegmentEdgeTolerance
			pdtUTC := vs.startUTC
			if needsTrim && trimStart > 0 {
				pdtUTC = vs.startUTC.Add(time.Duration(trimStart * float64(time.Second)))
			}

			plans = append(plans, stitchedSegmentPlan{
				gapIdx:    gIdx,
				vodSpan:   vs,
				trimStart: trimStart,
				trimDur:   trimDur,
				needsTrim: needsTrim,
				stitchSeq: nextStitchSeq,
				targetKey: h264StitchSegmentKey(archiveID, nextStitchSeq),
				pdtUTC:    pdtUTC.UTC(),
			})
			nextStitchSeq++
		}
	}

	if len(plans) == 0 {
		return &StitchResult{
			ArchiveID:     archiveID,
			TwitchVODID:   video.ID,
			GapsFound:     len(gaps),
			NewDurationMS: segIdx.TotalDurationMS,
			SkippedReason: "no overlapping VOD segments >= 1.5s found for detected gaps",
		}, nil
	}

	// 8. Download & optionally boundary-trim planned VOD segments into scratchDir, uploading to MinIO.
	tmpBase := strings.TrimSpace(m.cfg.TmpDir)
	if tmpBase == "" {
		tmpBase = os.TempDir()
	}
	scratchDir := filepath.Join(tmpBase, "stitch", archiveID.String())
	if err := os.MkdirAll(scratchDir, 0o750); err != nil {
		return nil, fmt.Errorf("ingest: create stitch scratch dir %q: %w", scratchDir, err)
	}
	defer func() { _ = os.RemoveAll(scratchDir) }()

	ffmpegBin := strings.TrimSpace(m.cfg.FFmpegBin)
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	ffprobeBin := strings.TrimSpace(m.cfg.FFprobeBin)
	if ffprobeBin == "" {
		ffprobeBin = "ffprobe"
	}

	stitchedByGap := make([][]timelineEntry, len(gaps))
	segmentsAdded := 0

	for i, plan := range plans {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		report(i, len(plans), fmt.Sprintf("Fetching VOD gap segment %d/%d", i+1, len(plans)))

		segCtx, cancelSeg := context.WithTimeout(ctx, backfillSegmentTimeout)
		rawBytes, err := downloadSegmentWithRetry(segCtx, m.httpClient, plan.vodSpan.seg.URL, maxSegmentBytes, segmentDownloadAttempts)
		cancelSeg()
		if err != nil {
			return nil, fmt.Errorf("ingest: download VOD segment %d for stitch: %w", plan.vodSpan.index, err)
		}

		var uploadBytes []byte
		var actualDurMS int64

		if !plan.needsTrim {
			uploadBytes = rawBytes
			actualDurMS = plan.vodSpan.endMS - plan.vodSpan.startMS
		} else {
			rawPath := filepath.Join(scratchDir, fmt.Sprintf("raw_%06d.ts", plan.stitchSeq))
			trimmedPath := filepath.Join(scratchDir, fmt.Sprintf("trim_%06d.ts", plan.stitchSeq))
			if err := os.WriteFile(rawPath, rawBytes, 0o600); err != nil {
				return nil, fmt.Errorf("ingest: write stitch scratch input %q: %w", rawPath, err)
			}

			trimDurMS, trimErr := TrimMPEGTSStreamCopy(ctx, ffmpegBin, ffprobeBin, rawPath, trimmedPath, plan.trimStart, plan.trimDur)
			_ = os.Remove(rawPath)
			if errors.Is(trimErr, ErrTrimSliverTooShort) {
				m.logger.Info("stitch: skipping degenerate boundary sliver",
					"archive_id", archiveID,
					"vod_seg", plan.vodSpan.index,
					"reason", trimErr,
				)
				continue
			}
			if trimErr != nil {
				return nil, fmt.Errorf("ingest: trim VOD boundary segment %d: %w", plan.vodSpan.index, trimErr)
			}

			trimmedData, readErr := os.ReadFile(trimmedPath)
			_ = os.Remove(trimmedPath)
			if readErr != nil {
				return nil, fmt.Errorf("ingest: read trimmed segment %q: %w", trimmedPath, readErr)
			}
			uploadBytes = trimmedData
			actualDurMS = trimDurMS
		}

		putCtx, cancelPut := context.WithTimeout(ctx, backfillSegmentTimeout)
		err = m.putBytesWithRetry(putCtx, plan.targetKey, uploadBytes, "video/mp2t")
		cancelPut()
		if err != nil {
			return nil, fmt.Errorf("ingest: upload stitched segment %q: %w", plan.targetKey, err)
		}

		stitchedByGap[plan.gapIdx] = append(stitchedByGap[plan.gapIdx], timelineEntry{
			entry: storage.SegmentEntry{
				Key:           plan.targetKey,
				DurationMS:    actualDurMS,
				Bytes:         int64(len(uploadBytes)),
				Discontinuity: plan.vodSpan.seg.Discontinuity,
				Muted:         plan.vodSpan.muted,
				PDT:           plan.pdtUTC.Format(time.RFC3339Nano),
			},
			isVOD:     true,
			isTrimmed: plan.needsTrim,
		})
		segmentsAdded++
	}

	if segmentsAdded == 0 {
		return &StitchResult{
			ArchiveID:     archiveID,
			TwitchVODID:   video.ID,
			GapsFound:     len(gaps),
			NewDurationMS: segIdx.TotalDurationMS,
			SkippedReason: "all boundary segments were below 1.5s sliver threshold",
		}, nil
	}

	// 9. Splice stitched VOD segments into the live segment timeline at each gap insertion index.
	gapsByInsertIdx := make(map[int][]int, len(gaps))
	gapsStitched := 0
	var stitchedGapWindows []chat.TimeWindow
	var prefixShiftMS int64

	for gIdx, gap := range gaps {
		if len(stitchedByGap[gIdx]) == 0 {
			continue
		}
		gapsStitched++
		gapsByInsertIdx[gap.InsertBeforeLiveIdx] = append(gapsByInsertIdx[gap.InsertBeforeLiveIdx], gIdx)
		stitchedGapWindows = append(stitchedGapWindows, chat.TimeWindow{
			Start: gap.StartUTC,
			End:   gap.EndUTC,
		})
		if gap.Kind == GapPrefix {
			for _, se := range stitchedByGap[gIdx] {
				prefixShiftMS += se.entry.DurationMS
			}
		}
	}

	combined := make([]timelineEntry, 0, len(segIdx.Segments)+segmentsAdded)
	for liveIdx := 0; liveIdx <= len(segIdx.Segments); liveIdx++ {
		if gIndices, ok := gapsByInsertIdx[liveIdx]; ok {
			for _, gIdx := range gIndices {
				combined = append(combined, stitchedByGap[gIdx]...)
			}
		}
		if liveIdx < len(segIdx.Segments) {
			le := segIdx.Segments[liveIdx]
			le.Muted = false // Preserve Muted: false on all live segments.
			combined = append(combined, timelineEntry{entry: le, isVOD: false})
		}
	}

	rebuilt, cursorMS, totalBytes := rebuildStitchedTimeline(combined)
	chatOffsetShifts := computeChatOffsetShifts(combined, rebuilt)

	newSegIdx := &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
		ArchiveID:       archive.ID.String(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           segIdx.Width,
		Height:          segIdx.Height,
		FPS:             segIdx.FPS,
		InitKey:         segIdx.InitKey,
		TotalDurationMS: cursorMS,
		Segments:        rebuilt,
	}

	report(len(plans), len(plans), "Uploading stitched H.264 playlist and segment index")
	m3u8 := RenderHLSPlaylist(newSegIdx, true)
	if err := m.store.PutBytes(ctx, hlsKey, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return nil, fmt.Errorf("ingest: upload stitched playlist %q: %w", hlsKey, err)
	}
	if err := m.store.PutSegmentIndex(ctx, segIdxKey, newSegIdx); err != nil {
		return nil, fmt.Errorf("ingest: upload stitched segment index %q: %w", segIdxKey, err)
	}

	// 10. If a prefix was prepended, shift live chapters & viewer samples and insert missed VOD prefix chapters.
	if prefixShiftMS > 0 {
		report(len(plans), len(plans), "Shifting chapter and viewer sample offsets")
		if err := m.db.ShiftArchiveOffsets(ctx, archiveID, prefixShiftMS); err != nil {
			return nil, fmt.Errorf("ingest: shift archive offsets by +%dms: %w", prefixShiftMS, err)
		}
		if err := m.insertPrefixVODChapters(ctx, archiveID, video, prefixShiftMS); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			m.logger.Warn("stitch: prefix VOD chapter import failed; continuing",
				"archive_id", archiveID,
				"twitch_vod_id", video.ID,
				"err", err,
			)
		}
	}

	// 11. Merge missing chat windows from JustLog (and shift live chat offsets when prefixShiftMS > 0).
	newStartedAt := archive.StartedAt.UTC()
	if prefixShiftMS > 0 {
		newStartedAt = vodStartUTC
	}
	newEndedAt := newStartedAt.Add(time.Duration(newSegIdx.TotalDurationMS) * time.Millisecond)

	report(len(plans), len(plans), "Merging missing chat windows from JustLog")
	chatRes, chatErr := chat.MergeChatGaps(ctx, chat.MergeChatGapsParams{
		ArchiveID:          archive.ID,
		ChannelLogin:       m.cfg.TwitchChannelLogin,
		BroadcasterID:      broadcasterID,
		NewStartedAt:       newStartedAt,
		PrefixShiftMS:      prefixShiftMS,
		OffsetShifts:       chatOffsetShifts,
		ExistingChunkCount: archive.ChatChunkCount,
		GapWindows:         stitchedGapWindows,
		JustLogBaseURL:     m.cfg.JustLogBaseURL,
		BucketMS:           m.cfg.ChatChunkDurationMS,
		Store:              m.store,
		EmoteMirror:        m.emoteMirror,
		Logger:             m.logger,
	})
	if chatErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		m.logger.Warn("stitch: JustLog chat gap merge failed",
			"archive_id", archiveID,
			"err", chatErr,
		)
		chatRes.ChunkCount = archive.ChatChunkCount
		if len(chatOffsetShifts) > 0 {
			// Fallback: still shift existing live chat chunks so chat stays aligned with shifted video.
			if shiftRes, shiftErr := chat.MergeChatGaps(ctx, chat.MergeChatGapsParams{
				ArchiveID:          archive.ID,
				ChannelLogin:       m.cfg.TwitchChannelLogin,
				BroadcasterID:      broadcasterID,
				NewStartedAt:       newStartedAt,
				PrefixShiftMS:      prefixShiftMS,
				OffsetShifts:       chatOffsetShifts,
				ExistingChunkCount: archive.ChatChunkCount,
				GapWindows:         nil,
				BucketMS:           m.cfg.ChatChunkDurationMS,
				Store:              m.store,
				Logger:             m.logger,
			}); shiftErr == nil {
				chatRes = shiftRes
			} else {
				m.logger.Warn("stitch: fallback live chat shift also failed",
					"archive_id", archiveID,
					"err", shiftErr,
				)
			}
		}
	}

	// 12. Persist updated archive metadata in PostgreSQL.
	finalMuted := collectMutedSegmentsFromIndex(rebuilt)
	if err := m.db.UpdateArchiveAfterStitch(ctx, db.StitchArchiveUpdateParams{
		ArchiveID:       archive.ID,
		StartedAt:       newStartedAt,
		EndedAt:         newEndedAt,
		DurationMS:      newSegIdx.TotalDurationMS,
		SourceSizeBytes: totalBytes,
		ChatChunkCount:  chatRes.ChunkCount,
		MutedSegments:   finalMuted,
		HLSH264Key:      hlsKey,
		SegmentIndexKey: segIdxKey,
	}); err != nil {
		return nil, fmt.Errorf("ingest: update archive %s after stitch: %w", archiveID, err)
	}

	if chatRes.ManifestKey != "" && archive.EmoteManifestKey == "" {
		_ = m.db.UpdateArchiveEmoteManifest(ctx, archive.ID, chatRes.ManifestKey, chatRes.ChunkCount)
	}
	m.publishArchiveUpdated(archive.ID, map[string]any{
		"duration_ms": newSegIdx.TotalDurationMS,
		"reason":      "gaps_stitched",
	})

	res := &StitchResult{
		ArchiveID:         archiveID,
		TwitchVODID:       video.ID,
		GapsFound:         len(gaps),
		GapsStitched:      gapsStitched,
		PrefixShiftMS:     prefixShiftMS,
		SegmentsAdded:     segmentsAdded,
		NewDurationMS:     newSegIdx.TotalDurationMS,
		ChatChunks:        chatRes.ChunkCount,
		ChatMessagesAdded: chatRes.GapMessagesAdded,
	}

	m.logger.Info("stitch: completed lossless VOD gap stitch",
		"archive_id", archiveID,
		"twitch_vod_id", video.ID,
		"gaps_found", res.GapsFound,
		"gaps_stitched", res.GapsStitched,
		"prefix_shift_ms", res.PrefixShiftMS,
		"segments_added", res.SegmentsAdded,
		"new_duration_ms", res.NewDurationMS,
		"chat_chunks", res.ChatChunks,
		"chat_messages_added", res.ChatMessagesAdded,
		"muted_ranges", len(finalMuted),
	)
	return res, nil
}

func (m *Manager) resolveStitchVOD(ctx context.Context, archive *db.Archive, broadcasterID string) (*twitch.Video, error) {
	if archive.TwitchVODID != nil && strings.TrimSpace(*archive.TwitchVODID) != "" {
		vodID := strings.TrimSpace(*archive.TwitchVODID)
		video, err := m.helix.GetVideoByID(ctx, vodID)
		if err != nil {
			if errors.Is(err, twitch.ErrNotFound) {
				return nil, fmt.Errorf("%w: vod %s", ErrVODNotPublishedYet, vodID)
			}
			return nil, fmt.Errorf("ingest: fetch linked twitch VOD %q: %w", vodID, err)
		}
		return video, nil
	}

	if archive.TwitchStreamID == nil || strings.TrimSpace(*archive.TwitchStreamID) == "" {
		return nil, fmt.Errorf("ingest: archive %s has neither twitch_vod_id nor twitch_stream_id", archive.ID)
	}
	streamID := strings.TrimSpace(*archive.TwitchStreamID)

	videos, err := m.helix.GetArchiveVideos(ctx, broadcasterID, stitchVODLookupLimit)
	if err != nil {
		return nil, fmt.Errorf("ingest: list twitch archive videos for stitch: %w", err)
	}
	for i := range videos {
		if videos[i].StreamID == streamID {
			v := videos[i]
			if err := m.db.UpdateArchiveVODLink(ctx, archive.ID, v.ID, helixMutedToDB(v.MutedSegments)); err != nil {
				m.logger.Warn("stitch: failed persisting resolved twitch_vod_id",
					"archive_id", archive.ID,
					"twitch_vod_id", v.ID,
					"err", err,
				)
			}
			return &v, nil
		}
	}
	return nil, fmt.Errorf("%w: stream_id=%s", ErrVODNotPublishedYet, streamID)
}

func (m *Manager) fetchVOD1080pSegments(ctx context.Context, video *twitch.Video) ([]twitch.Segment, error) {
	tok, err := m.gql.GetVODPlaybackToken(ctx, video.ID)
	if err != nil {
		return nil, fmt.Errorf("ingest: get VOD playback token for %s: %w", video.ID, err)
	}

	masterURL := twitch.VODMasterPlaylistURL(video.ID, tok)
	masterCtx, cancelMaster := context.WithTimeout(ctx, playlistFetchTimeout)
	masterBody, statusCode, err := fetchPlaylist(masterCtx, m.httpClient, masterURL)
	cancelMaster()
	if err != nil {
		return nil, fmt.Errorf("ingest: fetch VOD master playlist for %s: %w", video.ID, err)
	}
	if statusCode != http.StatusOK {
		return nil, &httpStatusError{URL: masterURL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	variants, err := twitch.ParseMasterPlaylist(masterBody)
	if err != nil {
		return nil, fmt.Errorf("ingest: parse VOD master playlist for %s: %w", video.ID, err)
	}

	minHeight := m.cfg.TwitchMinSourceHeight
	if minHeight < 1080 {
		minHeight = 1080
	}
	variant, err := twitch.SelectSourceVariant(variants, minHeight)
	if err != nil {
		return nil, err
	}
	if variant.Width < minSourceWidth {
		return nil, fmt.Errorf("%w: VOD %s chunked source width %d < %d (%dx%d)",
			twitch.ErrNo1080pSource, video.ID, variant.Width, minSourceWidth, variant.Width, variant.Height)
	}

	mediaCtx, cancelMedia := context.WithTimeout(ctx, playlistFetchTimeout)
	mediaBody, statusCode, err := fetchPlaylist(mediaCtx, m.httpClient, variant.URL)
	cancelMedia()
	if err != nil {
		return nil, fmt.Errorf("ingest: fetch VOD media playlist for %s: %w", video.ID, err)
	}
	if statusCode != http.StatusOK {
		return nil, &httpStatusError{URL: variant.URL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	pl, err := twitch.ParseMediaPlaylist(mediaBody, variant.URL)
	if err != nil {
		return nil, fmt.Errorf("ingest: parse VOD media playlist for %s: %w", video.ID, err)
	}

	segments := make([]twitch.Segment, 0, len(pl.Segments))
	var playlistDurMS int64
	for _, seg := range pl.Segments {
		if seg.IsAd {
			continue
		}
		segments = append(segments, seg)
		playlistDurMS += seg.DurationMS
	}
	if len(segments) == 0 {
		return nil, fmt.Errorf("ingest: VOD %s media playlist has 0 playable segments", video.ID)
	}

	// Hard guard against Twitch 30-second anti-bot/slate playlists.
	if video.DurationMS >= 60_000 && playlistDurMS < (video.DurationMS*80)/100 {
		return nil, fmt.Errorf(
			"ingest: REFUSING truncated/slate VOD playlist for %s: playlist duration %dms < 80%% of Helix duration %dms (segments=%d)",
			video.ID, playlistDurMS, video.DurationMS, len(segments),
		)
	}

	return segments, nil
}

func (m *Manager) insertPrefixVODChapters(ctx context.Context, archiveID uuid.UUID, video *twitch.Video, prefixShiftMS int64) error {
	vodChapters, err := m.gql.GetVODChapters(ctx, video.ID)
	if err != nil {
		return err
	}
	if len(vodChapters) == 0 {
		return nil
	}

	// Filter to chapters starting strictly inside the prepended prefix.
	prefixChapters := make([]twitch.VODChapter, 0, len(vodChapters))
	gameIDs := make([]string, 0, len(vodChapters))
	for _, ch := range vodChapters {
		offsetMS := ch.OffsetMS
		if offsetMS < 0 {
			offsetMS = 0
		}
		if offsetMS >= prefixShiftMS {
			continue
		}
		ch.OffsetMS = offsetMS
		prefixChapters = append(prefixChapters, ch)
		if id := strings.TrimSpace(ch.GameID); id != "" {
			gameIDs = append(gameIDs, id)
		}
	}
	if len(prefixChapters) == 0 {
		return nil
	}

	sort.SliceStable(prefixChapters, func(i, j int) bool {
		return prefixChapters[i].OffsetMS < prefixChapters[j].OffsetMS
	})

	gameMap := make(map[string]twitch.Game)
	if len(gameIDs) > 0 {
		if games, gErr := m.helix.GetGames(ctx, gameIDs); gErr == nil {
			for _, g := range games {
				gameMap[g.ID] = g
				_ = m.db.UpsertGame(ctx, db.Game{
					GameID:    g.ID,
					Name:      g.Name,
					BoxArtURL: g.BoxArtURL,
					IGDBID:    g.IGDBID,
				})
			}
		}
	}

	existingChapters, _ := m.db.ListChapters(ctx, archiveID)
	var firstLiveChapter *db.ArchiveChapter
	if len(existingChapters) > 0 {
		firstLiveChapter = &existingChapters[0]
	}

	for i, ch := range prefixChapters {
		gameName := strings.TrimSpace(ch.GameName)
		boxArt := strings.TrimSpace(ch.BoxArtURL)
		if g, ok := gameMap[ch.GameID]; ok {
			if gameName == "" {
				gameName = g.Name
			}
			if boxArt == "" {
				boxArt = g.BoxArtURL
			}
		}
		title := strings.TrimSpace(ch.Description)
		if title == "" {
			title = video.Title
		}

		// Avoid duplicating the first live chapter right at the prefix/live splice seam.
		if firstLiveChapter != nil &&
			absDurationMS(firstLiveChapter.OffsetMS-ch.OffsetMS) <= stitchPrefixChapterTolMS &&
			sameChapterGame(firstLiveChapter.GameID, firstLiveChapter.GameName, ch.GameID, gameName) {
			continue
		}

		endMS := prefixShiftMS
		if i+1 < len(prefixChapters) && prefixChapters[i+1].OffsetMS > ch.OffsetMS {
			endMS = prefixChapters[i+1].OffsetMS
		}
		durMS := ch.DurationMS
		if durMS <= 0 || ch.OffsetMS+durMS > endMS {
			durMS = endMS - ch.OffsetMS
		}
		if durMS < 0 {
			durMS = 0
		}

		if _, err := m.db.InsertChapterIfAbsent(ctx, db.ArchiveChapter{
			ArchiveID:  archiveID,
			OffsetMS:   ch.OffsetMS,
			DurationMS: durMS,
			GameID:     ch.GameID,
			GameName:   gameName,
			Title:      title,
			BoxArtURL:  boxArt,
		}); err != nil {
			return err
		}
	}
	return nil
}

func sameChapterGame(idA, nameA, idB, nameB string) bool {
	if strings.TrimSpace(idA) != "" && strings.TrimSpace(idB) != "" {
		return strings.TrimSpace(idA) == strings.TrimSpace(idB)
	}
	return strings.EqualFold(strings.TrimSpace(nameA), strings.TrimSpace(nameB))
}

func absDurationMS(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func h264StitchSegmentKey(archiveID uuid.UUID, seq int) string {
	return fmt.Sprintf("archives/%s/h264/stitch_%06d.ts", archiveID.String(), seq)
}

func nextAvailableStitchSeq(segments []storage.SegmentEntry) int {
	maxSeq := -1
	for _, seg := range segments {
		base := path.Base(seg.Key)
		if !strings.HasPrefix(base, "stitch_") || !strings.HasSuffix(base, ".ts") {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(base, "stitch_"), ".ts")
		if n, err := strconv.Atoi(numStr); err == nil && n > maxSeq {
			maxSeq = n
		}
	}
	return maxSeq + 1
}

func collectMutedSegmentsFromIndex(segments []storage.SegmentEntry) []db.MutedSegment {
	var out []db.MutedSegment
	for _, seg := range segments {
		if !seg.Muted || seg.DurationMS <= 0 {
			continue
		}
		if len(out) > 0 {
			last := &out[len(out)-1]
			if seg.StartMS <= last.OffsetMS+last.DurationMS {
				newEnd := seg.StartMS + seg.DurationMS
				if newEnd > last.OffsetMS+last.DurationMS {
					last.DurationMS = newEnd - last.OffsetMS
				}
				continue
			}
		}
		out = append(out, db.MutedSegment{
			OffsetMS:   seg.StartMS,
			DurationMS: seg.DurationMS,
		})
	}
	if out == nil {
		return []db.MutedSegment{}
	}
	return out
}
