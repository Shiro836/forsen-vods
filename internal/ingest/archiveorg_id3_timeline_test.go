package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

func TestResolveID3TimelineBinarySearchMidStreamGap(t *testing.T) {
	base := time.Date(2026, 4, 28, 14, 1, 14, 0, time.UTC)
	const n = 200
	const gapAt = 123
	const gapSec = 65

	segs := make([]ArchiveOrgHLSSegment, n)
	for i := 0; i < n; i++ {
		segs[i] = ArchiveOrgHLSSegment{
			Index:      i,
			StartMS:    int64(i) * 10_000,
			DurationMS: 10_000,
		}
	}

	probes := 0
	tl, err := resolveID3TimelineFromSegments(context.Background(), segs, func(_ context.Context, seg ArchiveOrgHLSSegment) (time.Time, bool, error) {
		probes++
		ts := base.Add(time.Duration(seg.StartMS) * time.Millisecond)
		if seg.Index >= gapAt {
			ts = ts.Add(gapSec * time.Second)
		}
		return ts, true, nil
	})
	if err != nil {
		t.Fatalf("resolveID3TimelineFromSegments error: %v", err)
	}
	if len(tl.Spans) != 2 {
		t.Fatalf("expected 2 spans across gap, got %d: %+v", len(tl.Spans), tl.Spans)
	}
	if probes > 20 {
		t.Errorf("expected O(log N) probes (<=20), got %d", probes)
	}

	// Verify exact split boundary at segment 123 (1230s).
	if tl.Spans[0].MediaEndMS != gapAt*10_000 || tl.Spans[1].MediaStartMS != gapAt*10_000 {
		t.Errorf("unexpected split boundary: span0=%+v span1=%+v", tl.Spans[0], tl.Spans[1])
	}
	// Verify post-gap mapping: base + 1230s + 65s + 5s -> media 1235s.
	postUTC := base.Add((gapAt*10 + gapSec + 5) * time.Second).UnixMilli()
	off, ok := tl.OffsetForUTC(postUTC)
	if !ok || off != (gapAt*10+5)*1000 {
		t.Errorf("post-gap OffsetForUTC = (%d, %v), want (%d, true)", off, ok, (gapAt*10+5)*1000)
	}
	// Verify message inside the 65s outage gap is excluded.
	midGapUTC := base.Add((gapAt*10 + 30) * time.Second).UnixMilli()
	if off, ok := tl.OffsetForUTC(midGapUTC); ok {
		t.Errorf("expected outage-gap message to be skipped, got (%d, true)", off)
	}
}

func TestDedupCatalogCandidatesDropsTailFragments(t *testing.T) {
	mainStart := time.Date(2026, 9, 3, 12, 55, 11, 0, time.UTC)
	tailStart := time.Date(2026, 9, 3, 18, 43, 23, 0, time.UTC) // 5h48m later, still inside main 6h04m VOD

	rows := []db.VODCatalogRow{
		{
			VODCatalogEntry: db.VODCatalogEntry{
				SourceName: ArchiveOrgHLSSourceName,
				ExternalID: "forsen-20260903-125511",
				StartedAt:  mainStart,
				DurationMS: 21_836_000, // 6h03m56s -> ends 18:59:07
			},
		},
		{
			VODCatalogEntry: db.VODCatalogEntry{
				SourceName: ArchiveOrgTSSourceName,
				ExternalID: "Sep3_2026_18_43_23",
				StartedAt:  tailStart,
				DurationMS: 1_004_000,
			},
		},
	}

	planned := dedupCatalogCandidates(rows, 10)
	if len(planned) != 1 {
		t.Fatalf("expected tail fragment to be deduped, got %d planned items: %+v", len(planned), planned)
	}
	if planned[0].Candidate.ExternalID != "forsen-20260903-125511" {
		t.Errorf("kept unexpected candidate: %+v", planned[0].Candidate)
	}
}
