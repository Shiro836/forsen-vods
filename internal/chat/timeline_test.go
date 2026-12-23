package chat

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

func TestBuildTimelineFromSegmentsWithMidStreamGapAndPreRoll(t *testing.T) {
	base := time.Date(2026, 9, 3, 12, 55, 13, 0, time.UTC)

	// Simulate:
	//  - seg 0 (0..10s): pre-roll ad with empty PDT
	//  - seg 1..2 (10..30s): normal stream starting at base
	//  - 58-second mid-stream outage gap
	//  - seg 3..4 (30..50s): resumed stream starting at base + 20s + 58s = base + 78s
	segs := []mediautil.SegmentEntry{
		{Seq: 0, StartMS: 0, DurationMS: 10_000, PDT: ""},
		{Seq: 1, StartMS: 10_000, DurationMS: 10_000, PDT: base.Format(time.RFC3339Nano)},
		{Seq: 2, StartMS: 20_000, DurationMS: 10_000, PDT: base.Add(10 * time.Second).Format(time.RFC3339Nano)},
		{Seq: 3, StartMS: 30_000, DurationMS: 10_000, PDT: base.Add(78 * time.Second).Format(time.RFC3339Nano)},
		{Seq: 4, StartMS: 40_000, DurationMS: 10_000, PDT: base.Add(88 * time.Second).Format(time.RFC3339Nano)},
	}

	tl := BuildTimelineFromSegments(segs)
	if tl == nil || len(tl.Spans) != 2 {
		t.Fatalf("expected 2 spans, got %+v", tl)
	}

	// Pre-gap message at base + 5s -> media offset 15s (10s pre-roll + 5s).
	off, ok := tl.OffsetForUTC(base.Add(5 * time.Second).UnixMilli())
	if !ok || off != 15_000 {
		t.Errorf("pre-gap OffsetForUTC = (%d, %v), want (15000, true)", off, ok)
	}

	// Message inside the 58s outage gap (base + 45s) -> skipped (ok=false).
	if off, ok := tl.OffsetForUTC(base.Add(45 * time.Second).UnixMilli()); ok {
		t.Errorf("outage-gap message should be skipped, got (%d, true)", off)
	}

	// Post-gap message at base + 83s (5s after resume) -> media offset 35s.
	off, ok = tl.OffsetForUTC(base.Add(83 * time.Second).UnixMilli())
	if !ok || off != 35_000 {
		t.Errorf("post-gap OffsetForUTC = (%d, %v), want (35000, true)", off, ok)
	}
}

func TestLiveRecorderUploadChunkSortsOutOfOrderMessages(t *testing.T) {
	store := newMemChatStore()
	archID := uuid.New()
	rec := &LiveRecorder{
		archiveID: archID,
		store:     store,
	}

	chunk := Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      DefaultBucketMS,
		Messages: []Message{
			{ID: "pre-1", OffsetMS: 10_000, User: "a", Text: "before restart"},
			{ID: "pre-2", OffsetMS: 15_000, User: "b", Text: "interpolated +5s"},
			{ID: "post-1", OffsetMS: 11_000, User: "c", Text: "after restart reset"},
		},
	}
	if err := rec.uploadChunk(context.Background(), chunk); err != nil {
		t.Fatalf("uploadChunk failed: %v", err)
	}

	raw, err := store.GetBytes(context.Background(), ChunkKey(archID, 0))
	if err != nil {
		t.Fatalf("GetBytes failed: %v", err)
	}
	decoded, err := DecodeChunkGzip(raw)
	if err != nil {
		t.Fatalf("DecodeChunkGzip failed: %v", err)
	}
	if len(decoded.Messages) != 3 {
		t.Fatalf("got %d messages, want 3", len(decoded.Messages))
	}
	if decoded.Messages[0].ID != "pre-1" || decoded.Messages[1].ID != "post-1" || decoded.Messages[2].ID != "pre-2" {
		t.Errorf("chunk not sorted ascending by OffsetMS: %+v", decoded.Messages)
	}
}
