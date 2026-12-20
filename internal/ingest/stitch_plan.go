package ingest

import (
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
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

type liveSpan struct {
	startUTC time.Time
	endUTC   time.Time
	firstIdx int
	lastIdx  int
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
	gapIdx    int
	vodSpan   vodSegmentSpan
	trimStart float64
	trimDur   float64
	needsTrim bool
	stitchSeq int
	targetKey string
	pdtUTC    time.Time
}

type timelineEntry struct {
	entry     mediautil.SegmentEntry
	isVOD     bool
	isTrimmed bool
}

// DetectGaps compares the live archive's segment PDT coverage against the Twitch VOD window
// [vodStart, vodStart + vodDurationMS] and returns all prefix, middle, and tail gaps >= minGap.
// Every live segment must carry a valid RFC3339Nano PDT timestamp; missing/invalid PDT returns
// a wrapped ErrMissingPDT or ErrInvalidPDT error.
func DetectGaps(vodStart time.Time, vodDurationMS int64, liveSegs []mediautil.SegmentEntry, minGap time.Duration) ([]Gap, error) {
	if len(liveSegs) == 0 {
		return nil, fmt.Errorf("%w: cannot detect gaps with zero live segments", ErrEmptyH264Index)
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
			return nil, fmt.Errorf("%w: seq=%d (idx=%d)", ErrMissingPDT, seg.Seq, i)
		}
		segStart, err := time.Parse(time.RFC3339Nano, rawPDT)
		if err != nil {
			return nil, fmt.Errorf("%w: seq=%d (idx=%d) raw=%q: %w", ErrInvalidPDT, seg.Seq, i, rawPDT, err)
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

func planStitchSegments(
	archiveID uuid.UUID,
	vodStartUTC time.Time,
	vodSegs []twitch.Segment,
	helixMuted []twitch.MutedRange,
	liveSegs []mediautil.SegmentEntry,
	gaps []Gap,
) []stitchedSegmentPlan {
	mergedVODMuted := mergeMutedSegments(helixMuted, vodSegs)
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

	nextStitchSeq := nextAvailableStitchSeq(liveSegs)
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
	return plans
}

// rebuildStitchedTimeline normalizes Seq, StartMS, Muted, and Discontinuity across a
// spliced live+VOD timeline. It sets Discontinuity=true on every live<->VOD seam AND
// on every boundary touching a trimmed stitch segment (whose -mpegts_copyts 0 resets
// PTS/PCR to ~0s relative to adjacent untrimmed VOD segments).
func rebuildStitchedTimeline(combined []timelineEntry) (rebuilt []mediautil.SegmentEntry, totalDurMS int64, totalBytes int64) {
	rebuilt = make([]mediautil.SegmentEntry, len(combined))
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
func computeChatOffsetShifts(combined []timelineEntry, rebuilt []mediautil.SegmentEntry) []chat.OffsetShift {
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

func nextAvailableStitchSeq(segments []mediautil.SegmentEntry) int {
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

func collectMutedSegmentsFromIndex(segments []mediautil.SegmentEntry) []db.MutedSegment {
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
