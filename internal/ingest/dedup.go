package ingest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	// Ad-truncated duration guard (~790 KiB/s ≈ ~2.84 GB/hr raw 1080p60 Twitch stream).
	estimatedBroadcastBytesPerSec = int64(790 * 1024)
	adTruncatedMaxDurationMS      = int64(2 * time.Minute / time.Millisecond)
	adTruncatedMinSizeBytes       = int64(200 * 1024 * 1024) // 200 MiB
	maxEstimatedBroadcastDurMS    = int64(12 * time.Hour / time.Millisecond)

	// Substantive split-part vs disconnect-fragment thresholds.
	substantiveMinSizeBytes  = int64(500 * 1024 * 1024) // 500 MiB
	substantiveMinDurationMS = int64(15 * time.Minute / time.Millisecond)

	// True interval overlap & contained stub thresholds (zero ±90m proximity guessing).
	overlapMatchRatio       = 0.50
	sameStartTolerance      = 15 * time.Minute
	fullLengthMinDurationMS = int64(30 * time.Minute / time.Millisecond)
	smallStubMaxDurationMS  = int64(30 * time.Minute / time.Millisecond)
	smallStubMaxSizeBytes   = int64(2 * 1024 * 1024 * 1024) // 2 GiB
	stubContainLeadMargin       = 5 * time.Minute
	stubContainTailMargin       = 15 * time.Minute
	unenrichedStubMaxSizeBytes  = int64(1 * 1024 * 1024 * 1024) // 1 GiB
	unenrichedStubTailSkewAllow = 30 * time.Minute              // covers up to ~24m uploader filename clock skew

	// BroadcastQueryPad pads time-window repository fetches so long broadcasts starting
	// before a window boundary are still loaded for exact interval intersection.
	BroadcastQueryPad = 12 * time.Hour
)

// DefaultBroadcastMatcher is the shared stateless deterministic matcher for all ingest paths.
var DefaultBroadcastMatcher = BroadcastMatcher{}

// BroadcastMatcher implements all deterministic broadcast identity, interval estimation,
// deduplication, split detection, and catalog-to-archive reconciliation rules in one place.
type BroadcastMatcher struct{}

// BroadcastSpan is the normalized temporal and identity descriptor of a VOD candidate,
// vod_catalog row, or persisted archive.
type BroadcastSpan struct {
	SourceName  string
	ExternalID  string
	CanonicalID string
	TwitchVODID string
	StreamID    string
	StartedAt   time.Time
	EndedAt     time.Time
	DurationMS  int64
	SizeBytes   int64
	Priority    int // Optional explicit priority (lower wins); <=0 falls back to defaultSourcePriority
}

// SpanClassification holds the deterministic deduplication verdict for a single BroadcastSpan.
type SpanClassification struct {
	Disposition string // db.VODCatalogDispositionActive | Superseded | Fragment
	GroupKey    string
}

// IsAdTruncatedDuration reports whether durationMS looks like a pre-roll ad slate duration
// reported by ffprobe on a multi-hundred-MiB media file (e.g. 26.23s on a 17.6 GB .ts).
func IsAdTruncatedDuration(durationMS, sizeBytes int64) bool {
	return durationMS > 0 && durationMS < adTruncatedMaxDurationMS && sizeBytes > adTruncatedMinSizeBytes
}

// IsInflatedDuration reports whether durationMS looks like a full-VOD header duration
// stamped onto a partial split file (implied bitrate <55% of realistic 1080p60 Twitch floor,
// i.e. < ~3.55 Mbps).
func IsInflatedDuration(durationMS, sizeBytes int64) bool {
	if durationMS <= 0 || sizeBytes <= 0 {
		return false
	}
	estMS := (sizeBytes * 1000) / estimatedBroadcastBytesPerSec
	if estMS >= maxEstimatedBroadcastDurMS {
		return false
	}
	return estMS > 0 && estMS*100 < durationMS*55
}

// EstimateBroadcastDurationMS returns a trustworthy broadcast duration in milliseconds,
// falling back to sizeBytes at ~790 KiB/s (capped at 12h) when durationMS is missing,
// ad-truncated (<2m on a >200 MiB file), or inflated from a full-VOD header on a partial split.
func EstimateBroadcastDurationMS(durationMS, sizeBytes int64) int64 {
	if durationMS > 0 && !IsAdTruncatedDuration(durationMS, sizeBytes) && !IsInflatedDuration(durationMS, sizeBytes) {
		return durationMS
	}
	if sizeBytes <= 0 {
		return max(int64(0), durationMS)
	}
	estMS := (sizeBytes * 1000) / estimatedBroadcastBytesPerSec
	if estMS > maxEstimatedBroadcastDurMS {
		estMS = maxEstimatedBroadcastDurMS
	}
	return estMS
}

// ShouldAcceptEnrichedDuration reports whether enrichedDurationMS (e.g. from chat.json's
// full-VOD header) should populate a candidate's DurationMS without overwriting a real
// duration or inflating a partial split file (whose size-estimated duration is <75% of enriched).
func ShouldAcceptEnrichedDuration(candDurationMS, candSizeBytes, enrichedDurationMS int64) bool {
	if enrichedDurationMS <= 0 {
		return false
	}
	if candDurationMS > 0 && !IsAdTruncatedDuration(candDurationMS, candSizeBytes) {
		return false
	}
	if candSizeBytes > 0 {
		sizeEst := EstimateBroadcastDurationMS(0, candSizeBytes)
		if sizeEst > 0 && sizeEst*100 < enrichedDurationMS*75 {
			return false
		}
	}
	return true
}

// ExpandSourceNames resolves a composite source alias ("archive_org") into its concrete
// vod_catalog source_name values. Pure repository queries never expand aliases themselves.
func ExpandSourceNames(source string) []string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "":
		return nil
	case ArchiveOrgCompositeSourceName:
		return []string{ArchiveOrgHLSSourceName, ArchiveOrgTSSourceName}
	default:
		return []string{strings.ToLower(strings.TrimSpace(source))}
	}
}

func defaultSourcePriority(sourceName string) int {
	switch strings.ToLower(strings.TrimSpace(sourceName)) {
	case TwitchSourceName, db.SourceLive, db.SourceVODBackfill:
		return 1
	case ArchiveOrgHLSSourceName:
		return 2
	case ArchiveOrgTSSourceName:
		return 3
	default:
		return 4
	}
}

func (s BroadcastSpan) effectivePriority() int {
	if s.Priority > 0 {
		return s.Priority
	}
	return defaultSourcePriority(s.SourceName)
}

func (s BroadcastSpan) EffectiveDurationMS() int64 {
	if s.DurationMS > 0 {
		return EstimateBroadcastDurationMS(s.DurationMS, s.SizeBytes)
	}
	if !s.StartedAt.IsZero() && !s.EndedAt.IsZero() && s.EndedAt.After(s.StartedAt) {
		return EstimateBroadcastDurationMS(s.EndedAt.Sub(s.StartedAt).Milliseconds(), s.SizeBytes)
	}
	return EstimateBroadcastDurationMS(0, s.SizeBytes)
}

func (s BroadcastSpan) Interval() (start, end time.Time, durMS int64) {
	if s.StartedAt.IsZero() {
		return time.Time{}, time.Time{}, 0
	}
	start = s.StartedAt.UTC()
	durMS = s.EffectiveDurationMS()
	if durMS > 0 {
		end = start.Add(time.Duration(durMS) * time.Millisecond)
	} else {
		end = start
	}
	return start, end, durMS
}

// IsSubstantive reports whether the recording is a full stream or substantive split part
// (>= 500 MiB or >= 15 minutes) rather than a tiny disconnect/tail fragment.
func (s BroadcastSpan) IsSubstantive() bool {
	if s.SizeBytes >= substantiveMinSizeBytes {
		return true
	}
	return s.EffectiveDurationMS() >= substantiveMinDurationMS
}

// IsSmallStub reports whether the recording is small enough (<30m or <2 GiB) to be
// classified as a tail/disconnect fragment when contained inside a larger recording.
func (s BroadcastSpan) IsSmallStub() bool {
	dur := s.EffectiveDurationMS()
	if dur > 0 && dur < smallStubMaxDurationMS {
		return true
	}
	if s.SizeBytes > 0 && s.SizeBytes < smallStubMaxSizeBytes {
		return true
	}
	return false
}

func SpanFromCandidate(c VODCandidate) BroadcastSpan {
	return BroadcastSpan{
		SourceName:  strings.ToLower(strings.TrimSpace(c.SourceName)),
		ExternalID:  strings.TrimSpace(c.ExternalID),
		CanonicalID: strings.TrimSpace(c.CanonicalExternalID()),
		TwitchVODID: strings.TrimSpace(c.TwitchVODID),
		StreamID:    strings.TrimSpace(c.StreamID),
		StartedAt:   c.StartedAt.UTC(),
		DurationMS:  c.DurationMS,
		SizeBytes:   c.SizeBytes,
	}
}

func SpanFromCatalogEntry(e db.VODCatalogEntry) BroadcastSpan {
	src := strings.ToLower(strings.TrimSpace(e.SourceName))
	extID := strings.TrimSpace(e.ExternalID)
	canonID := strings.TrimSpace(e.CanonicalID)
	if canonID == "" && src != "" && src != TwitchSourceName && extID != "" {
		canonID = src + ":" + extID
	}
	return BroadcastSpan{
		SourceName:  src,
		ExternalID:  extID,
		CanonicalID: canonID,
		TwitchVODID: strings.TrimSpace(e.TwitchVODID),
		StartedAt:   e.StartedAt.UTC(),
		DurationMS:  e.DurationMS,
		SizeBytes:   e.SizeBytes,
	}
}

func SpanFromArchive(a db.Archive) BroadcastSpan {
	var extID, vodID, streamID string
	if a.ExternalID != nil {
		extID = strings.TrimSpace(*a.ExternalID)
	}
	if a.TwitchVODID != nil {
		vodID = strings.TrimSpace(*a.TwitchVODID)
	}
	if a.TwitchStreamID != nil {
		streamID = strings.TrimSpace(*a.TwitchStreamID)
	}
	src := strings.ToLower(strings.TrimSpace(a.ExternalSource))
	if src == "" {
		src = strings.ToLower(strings.TrimSpace(a.Source))
	}
	var ended time.Time
	if a.EndedAt != nil {
		ended = a.EndedAt.UTC()
	}
	return BroadcastSpan{
		SourceName:  src,
		ExternalID:  extID,
		CanonicalID: extID,
		TwitchVODID: vodID,
		StreamID:    streamID,
		StartedAt:   a.StartedAt.UTC(),
		EndedAt:     ended,
		DurationMS:  a.DurationMS,
		SizeBytes:   a.SourceSizeBytes,
	}
}

func canonicalGroupKey(s BroadcastSpan) string {
	if s.TwitchVODID != "" {
		return "vod:" + s.TwitchVODID
	}
	if !s.StartedAt.IsZero() {
		return "ts:" + s.StartedAt.UTC().Truncate(time.Minute).Format("2006-01-02T15:04Z")
	}
	if s.CanonicalID != "" {
		return "ext:" + s.CanonicalID
	}
	return "ext:" + s.ExternalID
}

// intervalsMatch evaluates Rule 3 (true interval overlap and small-stub containment)
// between a reference span `ref` and a candidate span `cand`.
// Returns (overlaps, containedStub) where:
//   - overlaps is true when `ref` covers >=50% of `cand`'s duration, or both are
//     full-length (or missing duration) with |startA - startB| <= 15m;
//   - containedStub is true when `cand` is a small stub (<30m or <2 GiB) contained inside
//     a larger `ref`'s [start - 5m, end + 15m] window (extended to +30m for unenriched
//     <1 GiB stubs to tolerate uploader filename clock skew).
func intervalsMatch(ref, cand BroadcastSpan) (overlaps bool, containedStub bool) {
	startA, endA, durA := ref.Interval()
	startB, endB, durB := cand.Interval()
	if startA.IsZero() || startB.IsZero() {
		return false, false
	}

	// Check whether `cand` is a small stub falling inside larger `ref`'s window.
	if durA >= fullLengthMinDurationMS && cand.IsSmallStub() && (durB == 0 || durA > durB) {
		winStart := startA.Add(-stubContainLeadMargin)
		tailMargin := stubContainTailMargin
		if cand.TwitchVODID == "" && cand.SizeBytes > 0 && cand.SizeBytes < unenrichedStubMaxSizeBytes {
			tailMargin = unenrichedStubTailSkewAllow
		}
		winEnd := endA.Add(tailMargin)
		if !startB.Before(winStart) && !endB.After(winEnd) {
			return false, true
		}
	}

	// True interval coverage: `ref` covers `cand` only when overlap is >= 50% of `cand`'s
	// duration (preventing a tiny 3m fragment archive from claiming to cover a 4h main VOD).
	if durA > 0 && durB > 0 {
		ovStart := startA
		if startB.After(ovStart) {
			ovStart = startB
		}
		ovEnd := endA
		if endB.Before(ovEnd) {
			ovEnd = endB
		}
		if ovEnd.After(ovStart) {
			ovMS := ovEnd.Sub(ovStart).Milliseconds()
			if float64(ovMS) >= float64(durB)*overlapMatchRatio {
				return true, false
			}
		}
	}

	// Same-start match within 15m when both are full-length recordings (or duration unknown).
	startDiff := startA.Sub(startB)
	if startDiff < 0 {
		startDiff = -startDiff
	}
	if startDiff <= sameStartTolerance {
		if (durA >= fullLengthMinDurationMS && durB >= fullLengthMinDurationMS) || durA == 0 || durB == 0 {
			return true, false
		}
	}

	return false, false
}

// ClassifySpans deterministically classifies a batch of spans into active, superseded,
// and fragment dispositions plus shared broadcast group_keys.
func (BroadcastMatcher) ClassifySpans(spans []BroadcastSpan) []SpanClassification {
	n := len(spans)
	out := make([]SpanClassification, n)
	if n == 0 {
		return out
	}

	// Sort indices into canonical winner order so results are independent of input ordering:
	// substantive recordings first, then higher-priority source, longer duration, larger file,
	// earlier start time, and external_id tie-breaker.
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool {
		sa, sb := spans[order[a]], spans[order[b]]
		subA, subB := sa.IsSubstantive(), sb.IsSubstantive()
		if subA != subB {
			return subA
		}
		pa, pb := sa.effectivePriority(), sb.effectivePriority()
		if pa != pb {
			return pa < pb
		}
		da, dbDur := sa.EffectiveDurationMS(), sb.EffectiveDurationMS()
		if da != dbDur {
			return da > dbDur
		}
		if sa.SizeBytes != sb.SizeBytes {
			return sa.SizeBytes > sb.SizeBytes
		}
		if !sa.StartedAt.Equal(sb.StartedAt) {
			return sa.StartedAt.Before(sb.StartedAt)
		}
		return sa.ExternalID < sb.ExternalID
	})

	activeIndices := make([]int, 0, n)
	for _, idx := range order {
		cur := spans[idx]
		suppressed := false
		matchedGroupKey := ""

		for _, actIdx := range activeIndices {
			act := spans[actIdx]

			// Rule 1: Exact external_id or stream_id match.
			if (cur.CanonicalID != "" && cur.CanonicalID == act.CanonicalID) ||
				(cur.StreamID != "" && cur.StreamID == act.StreamID) {
				out[idx] = SpanClassification{
					Disposition: db.VODCatalogDispositionSuperseded,
					GroupKey:    out[actIdx].GroupKey,
				}
				suppressed = true
				break
			}

			// Rule 2: Twitch VOD ID — hard identity boundary.
			if cur.TwitchVODID != "" && act.TwitchVODID != "" {
				if cur.TwitchVODID != act.TwitchVODID {
					// Guaranteed distinct broadcasts; never merge or suppress.
					continue
				}
				// Same Twitch VOD ID.
				matchedGroupKey = out[actIdx].GroupKey

				// Tiny disconnect/tail fragment when a substantive recording exists for this VOD.
				if !cur.IsSubstantive() && act.IsSubstantive() {
					out[idx] = SpanClassification{
						Disposition: db.VODCatalogDispositionFragment,
						GroupKey:    out[actIdx].GroupKey,
					}
					suppressed = true
					break
				}

				overlaps, containedStub := intervalsMatch(act, cur)
				if cur.SourceName != act.SourceName {
					// Different sources sharing the same Twitch VOD ID: higher-priority complete
					// recording wins whenever intervals overlap, contain, or lack duration data.
					if overlaps || containedStub || cur.EffectiveDurationMS() == 0 || act.EffectiveDurationMS() == 0 {
						disp := db.VODCatalogDispositionSuperseded
						if containedStub && !cur.IsSubstantive() {
							disp = db.VODCatalogDispositionFragment
						}
						out[idx] = SpanClassification{
							Disposition: disp,
							GroupKey:    out[actIdx].GroupKey,
						}
						suppressed = true
						break
					}
					// Strictly non-overlapping substantive split across sources: keep both active.
					continue
				}

				// Same source, same Twitch VOD ID: keep sequential non-overlapping substantive
				// parts active under the same group_key; suppress overlapping duplicates/stubs.
				if overlaps || containedStub {
					disp := db.VODCatalogDispositionSuperseded
					if containedStub || !cur.IsSubstantive() {
						disp = db.VODCatalogDispositionFragment
					}
					out[idx] = SpanClassification{
						Disposition: disp,
						GroupKey:    out[actIdx].GroupKey,
					}
					suppressed = true
					break
				}
				continue
			}

			// Rule 3: No conflicting Twitch VOD ID — true interval overlap & small-stub containment.
			overlaps, containedStub := intervalsMatch(act, cur)
			if containedStub {
				out[idx] = SpanClassification{
					Disposition: db.VODCatalogDispositionFragment,
					GroupKey:    out[actIdx].GroupKey,
				}
				suppressed = true
				break
			}
			if overlaps {
				disp := db.VODCatalogDispositionSuperseded
				if !cur.IsSubstantive() && act.IsSubstantive() {
					disp = db.VODCatalogDispositionFragment
				}
				out[idx] = SpanClassification{
					Disposition: disp,
					GroupKey:    out[actIdx].GroupKey,
				}
				suppressed = true
				break
			}
		}

		if !suppressed {
			gk := matchedGroupKey
			if gk == "" {
				gk = canonicalGroupKey(cur)
			}
			out[idx] = SpanClassification{
				Disposition: db.VODCatalogDispositionActive,
				GroupKey:    gk,
			}
			activeIndices = append(activeIndices, idx)
		}
	}

	return out
}

// DeduplicateCandidates filters candidates through ClassifySpans and returns only
// active candidates (dropping superseded lower-priority duplicates and tail fragments).
// Optional priorities (same length as candidates) override default source priority.
func (m BroadcastMatcher) DeduplicateCandidates(candidates []VODCandidate, priorities []int) []VODCandidate {
	if len(candidates) == 0 {
		return nil
	}
	spans := make([]BroadcastSpan, len(candidates))
	for i, c := range candidates {
		s := SpanFromCandidate(c)
		if i < len(priorities) && priorities[i] > 0 {
			s.Priority = priorities[i]
		}
		spans[i] = s
	}
	classified := m.ClassifySpans(spans)
	out := make([]VODCandidate, 0, len(candidates))
	for i, c := range candidates {
		if classified[i].Disposition == db.VODCatalogDispositionActive {
			out = append(out, c)
		}
	}
	return out
}

func archiveStatusRank(a db.Archive) int {
	switch a.Status {
	case db.StatusReady:
		return 0
	case db.StatusTranscoding:
		return 1
	case db.StatusRecorded:
		return 2
	case db.StatusRecording:
		return 3
	case db.StatusImporting:
		return 4
	case db.StatusFailed:
		if a.HLSH264Key != "" || a.HLSAV1Key != "" {
			return 5
		}
		return 6
	default:
		return 7
	}
}

type archiveMatchResult struct {
	archive       *db.Archive
	rank          int // 0=exact external_id, 1=exact stream_id, 2=same twitch_vod_id, 3=interval overlap, 4=contained stub
	reason        string
	containedStub bool
}

func matchSpanToArchives(candSpan BroadcastSpan, archives []db.Archive, ignoreArchiveID uuid.UUID) *archiveMatchResult {
	var best *archiveMatchResult
	var bestStartDiff time.Duration

	consider := func(arch db.Archive, rank int, reason string, containedStub bool) {
		diff := arch.StartedAt.UTC().Sub(candSpan.StartedAt.UTC())
		if diff < 0 {
			diff = -diff
		}
		if best != nil {
			if rank != best.rank {
				if rank > best.rank {
					return
				}
			} else if rNew, rOld := archiveStatusRank(arch), archiveStatusRank(*best.archive); rNew != rOld {
				if rNew > rOld {
					return
				}
			} else if diff != bestStartDiff {
				if diff > bestStartDiff {
					return
				}
			} else if arch.ID.String() >= best.archive.ID.String() {
				return
			}
		}
		cp := arch
		best = &archiveMatchResult{
			archive:       &cp,
			rank:          rank,
			reason:        reason,
			containedStub: containedStub,
		}
		bestStartDiff = diff
	}

	for _, arch := range archives {
		if arch.ID == ignoreArchiveID {
			continue
		}
		archSpan := SpanFromArchive(arch)

		// Rule 1a: Exact external_id match.
		if candSpan.CanonicalID != "" && archSpan.CanonicalID != "" && candSpan.CanonicalID == archSpan.CanonicalID {
			consider(arch, 0, fmt.Sprintf("already imported (%s)", arch.Status), false)
			continue
		}

		// Rule 1b: Exact Twitch stream_id match.
		if candSpan.StreamID != "" && archSpan.StreamID != "" && candSpan.StreamID == archSpan.StreamID {
			consider(arch, 1, "already captured live (stream_id match)", false)
			continue
		}

		// Rule 2: Twitch VOD ID — hard identity boundary.
		if candSpan.TwitchVODID != "" && archSpan.TwitchVODID != "" {
			if candSpan.TwitchVODID != archSpan.TwitchVODID {
				// Guaranteed distinct broadcast.
				continue
			}
			// Same Twitch VOD ID. If both belong to the same external source with distinct
			// external IDs and are sequential non-overlapping substantive parts (e.g. Jan 12
			// Part 1 vs Part 2), they are distinct parts of the split VOD and must NOT alias.
			sameSourceDistinctParts := candSpan.SourceName != "" &&
				candSpan.SourceName == archSpan.SourceName &&
				candSpan.CanonicalID != "" && archSpan.CanonicalID != "" &&
				candSpan.CanonicalID != archSpan.CanonicalID
			overlaps, containedStub := intervalsMatch(archSpan, candSpan)
			if sameSourceDistinctParts && candSpan.IsSubstantive() && !overlaps && !containedStub {
				continue
			}
			consider(arch, 2, fmt.Sprintf("already present by twitch_vod_id (%s)", arch.Status), containedStub)
			continue
		}

		// Rule 3: No conflicting Twitch VOD ID — true interval overlap & small-stub containment.
		if candSpan.SourceName == TwitchSourceName && archSpan.SourceName == TwitchSourceName {
			continue
		}
		overlaps, containedStub := intervalsMatch(archSpan, candSpan)
		if overlaps {
			consider(arch, 3, fmt.Sprintf("overlaps existing archive (%s at %s)", arch.Status, arch.StartedAt.UTC().Format("2006-01-02 15:04Z")), false)
			continue
		}
		if containedStub {
			consider(arch, 4, fmt.Sprintf("fragment inside existing archive (%s at %s)", arch.Status, arch.StartedAt.UTC().Format("2006-01-02 15:04Z")), true)
		}
	}

	return best
}

// MatchCandidateToArchive finds the best matching archive for cand among archives using
// Rules 1–3, ignoring ignoreArchiveID when non-nil. Returns (nil, "") if no archive matches.
func (BroadcastMatcher) MatchCandidateToArchive(cand VODCandidate, archives []db.Archive, ignoreArchiveID uuid.UUID) (*db.Archive, string) {
	res := matchSpanToArchives(SpanFromCandidate(cand), archives, ignoreArchiveID)
	if res == nil {
		return nil, ""
	}
	return res.archive, res.reason
}

// ReconcileCatalogEntries deterministically computes archive_id, disposition, and group_key
// for every vod_catalog entry against the provided archives slice.
func (m BroadcastMatcher) ReconcileCatalogEntries(entries []db.VODCatalogEntry, archives []db.Archive) []db.VODCatalogReconcileUpdate {
	if len(entries) == 0 {
		return nil
	}
	spans := make([]BroadcastSpan, len(entries))
	for i, e := range entries {
		spans[i] = SpanFromCatalogEntry(e)
	}
	classified := m.ClassifySpans(spans)

	updates := make([]db.VODCatalogReconcileUpdate, len(entries))
	for i, e := range entries {
		disp := classified[i].Disposition
		gk := classified[i].GroupKey
		var archID *uuid.UUID

		if match := matchSpanToArchives(spans[i], archives, uuid.Nil); match != nil && match.archive != nil {
			id := match.archive.ID
			archID = &id
			// If an otherwise-standalone small catalog stub falls inside an already-captured
			// archive (e.g. a live capture that had no higher-priority catalog entry) and is
			// not the exact archive itself, mark it as a fragment.
			if disp == db.VODCatalogDispositionActive && match.containedStub && match.rank != 0 {
				disp = db.VODCatalogDispositionFragment
			}
		}

		updates[i] = db.VODCatalogReconcileUpdate{
			ID:          e.ID,
			ArchiveID:   archID,
			Disposition: disp,
			GroupKey:    gk,
		}
	}
	return updates
}

// FindBestHLSMatch selects the best matching archive_org_hls external_id for archive from
// pre-loaded vod_catalog entries using exact ownership, Rule 2 (Twitch VOD ID boundary),
// and Rule 3 (true interval overlap).
func (BroadcastMatcher) FindBestHLSMatch(archive *db.Archive, candidates []db.VODCatalogEntry) string {
	if archive == nil {
		return ""
	}
	if strings.EqualFold(strings.TrimSpace(archive.ExternalSource), ArchiveOrgHLSSourceName) && archive.ExternalID != nil {
		raw := strings.TrimPrefix(strings.TrimSpace(*archive.ExternalID), ArchiveOrgHLSSourceName+":")
		if raw != "" {
			return raw
		}
	}

	archSpan := SpanFromArchive(*archive)
	type scored struct {
		extID     string
		rank      int // 0=archive_id FK, 1=exact canonical_id, 2=same twitch_vod_id, 3=interval overlap
		active    bool
		startDiff time.Duration
		durMS     int64
	}
	var best *scored

	consider := func(c db.VODCatalogEntry, rank int) {
		extID := strings.TrimSpace(c.ExternalID)
		if extID == "" {
			return
		}
		diff := c.StartedAt.UTC().Sub(archive.StartedAt.UTC())
		if diff < 0 {
			diff = -diff
		}
		active := c.Disposition == "" || c.Disposition == db.VODCatalogDispositionActive
		dur := SpanFromCatalogEntry(c).EffectiveDurationMS()
		cand := scored{
			extID:     extID,
			rank:      rank,
			active:    active,
			startDiff: diff,
			durMS:     dur,
		}
		if best != nil {
			if cand.rank != best.rank {
				if cand.rank > best.rank {
					return
				}
			} else if cand.active != best.active {
				if !cand.active {
					return
				}
			} else if cand.startDiff != best.startDiff {
				if cand.startDiff > best.startDiff {
					return
				}
			} else if cand.durMS != best.durMS {
				if cand.durMS < best.durMS {
					return
				}
			} else if cand.extID >= best.extID {
				return
			}
		}
		best = &cand
	}

	for _, c := range candidates {
		if !strings.EqualFold(strings.TrimSpace(c.SourceName), ArchiveOrgHLSSourceName) {
			continue
		}
		cSpan := SpanFromCatalogEntry(c)

		if c.ArchiveID != nil && *c.ArchiveID == archive.ID {
			consider(c, 0)
			continue
		}
		if archSpan.CanonicalID != "" && cSpan.CanonicalID != "" && archSpan.CanonicalID == cSpan.CanonicalID {
			consider(c, 1)
			continue
		}
		if archSpan.TwitchVODID != "" && cSpan.TwitchVODID != "" {
			if archSpan.TwitchVODID != cSpan.TwitchVODID {
				continue
			}
			consider(c, 2)
			continue
		}
		ov1, _ := intervalsMatch(archSpan, cSpan)
		ov2, _ := intervalsMatch(cSpan, archSpan)
		if ov1 || ov2 {
			consider(c, 3)
		}
	}

	if best == nil {
		return ""
	}
	return best.extID
}

// ArchiveOrgHLSCatalogReader is the pure repository contract used to resolve an archive's
// matching archive_org_hls catalog entry without SQL heuristics.
type ArchiveOrgHLSCatalogReader interface {
	GetVODCatalogByArchiveID(ctx context.Context, sourceName string, archiveID uuid.UUID) (*db.VODCatalogEntry, error)
	ListVODCatalogByTwitchVODID(ctx context.Context, sourceName, twitchVODID string) ([]db.VODCatalogEntry, error)
	ListVODCatalogInTimeWindow(ctx context.Context, sourceName string, from, to time.Time) ([]db.VODCatalogEntry, error)
}

// FindArchiveOrgHLSMatch resolves the matching archive_org_hls identifier for archive
// using direct external_id, relational archive_id FK, exact twitch_vod_id, or padded
// time-window candidates scored by DefaultBroadcastMatcher.FindBestHLSMatch.
func FindArchiveOrgHLSMatch(ctx context.Context, reader ArchiveOrgHLSCatalogReader, archive *db.Archive) (string, error) {
	if archive == nil {
		return "", nil
	}
	if strings.EqualFold(strings.TrimSpace(archive.ExternalSource), ArchiveOrgHLSSourceName) && archive.ExternalID != nil {
		raw := strings.TrimPrefix(strings.TrimSpace(*archive.ExternalID), ArchiveOrgHLSSourceName+":")
		if raw != "" {
			return raw, nil
		}
	}
	if reader == nil {
		return "", nil
	}

	if entry, err := reader.GetVODCatalogByArchiveID(ctx, ArchiveOrgHLSSourceName, archive.ID); err == nil && entry != nil {
		if extID := strings.TrimSpace(entry.ExternalID); extID != "" {
			return extID, nil
		}
	} else if err != nil && !errors.Is(err, db.ErrNotFound) {
		return "", fmt.Errorf("ingest: lookup archive_org_hls by archive_id %s: %w", archive.ID, err)
	}

	seen := make(map[string]struct{})
	var candidates []db.VODCatalogEntry
	appendUnique := func(rows []db.VODCatalogEntry) {
		for _, r := range rows {
			key := r.SourceName + ":" + r.ExternalID
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			candidates = append(candidates, r)
		}
	}

	if archive.TwitchVODID != nil && strings.TrimSpace(*archive.TwitchVODID) != "" {
		rows, err := reader.ListVODCatalogByTwitchVODID(ctx, ArchiveOrgHLSSourceName, strings.TrimSpace(*archive.TwitchVODID))
		if err != nil {
			return "", fmt.Errorf("ingest: lookup archive_org_hls by twitch_vod_id for archive %s: %w", archive.ID, err)
		}
		appendUnique(rows)
	}
	if !archive.StartedAt.IsZero() {
		startUTC := archive.StartedAt.UTC()
		rows, err := reader.ListVODCatalogInTimeWindow(ctx, ArchiveOrgHLSSourceName, startUTC.Add(-BroadcastQueryPad), startUTC.Add(BroadcastQueryPad))
		if err != nil {
			return "", fmt.Errorf("ingest: lookup archive_org_hls in time window for archive %s: %w", archive.ID, err)
		}
		appendUnique(rows)
	}

	return DefaultBroadcastMatcher.FindBestHLSMatch(archive, candidates), nil
}
