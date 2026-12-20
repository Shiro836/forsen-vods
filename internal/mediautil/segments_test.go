package mediautil

import "testing"

func TestSegmentIndexRoundTrip(t *testing.T) {
	in := &SegmentIndex{
		ArchiveID:       "550e8400-e29b-41d4-a716-446655440000",
		Codec:           "av1",
		Container:       "fmp4",
		Width:           1920,
		Height:          1080,
		FPS:             60.0,
		InitKey:         "archives/550e8400-e29b-41d4-a716-446655440000/av1/init.mp4",
		TotalDurationMS: 12000,
		Segments: []SegmentEntry{
			{Seq: 0, Key: "seg_000000.m4s", StartMS: 0, DurationMS: 4000, Bytes: 1000, PDT: "2026-12-15T18:00:00Z"},
			{Seq: 1, Key: "seg_000001.m4s", StartMS: 4000, DurationMS: 4000, Bytes: 1200},
			{Seq: 2, Key: "seg_000002.m4s", StartMS: 8000, DurationMS: 4000, Bytes: 1100, Discontinuity: true},
		},
	}

	raw, err := MarshalSegmentIndex(in)
	if err != nil {
		t.Fatalf("MarshalSegmentIndex: %v", err)
	}
	out, err := UnmarshalSegmentIndex(raw)
	if err != nil {
		t.Fatalf("UnmarshalSegmentIndex: %v", err)
	}
	if out.Version != SegmentIndexVersion {
		t.Errorf("Version = %d, want %d", out.Version, SegmentIndexVersion)
	}
	if len(out.Segments) != 3 || !out.Segments[2].Discontinuity {
		t.Errorf("unexpected segments after roundtrip: %+v", out.Segments)
	}

	if _, err := UnmarshalSegmentIndex([]byte(`{"version": 99}`)); err == nil {
		t.Errorf("expected error for unsupported version")
	}
}

func TestFindOverlappingRange(t *testing.T) {
	multi := &SegmentIndex{
		Version: 1,
		Segments: []SegmentEntry{
			{Seq: 0, StartMS: 0, DurationMS: 4000},
			{Seq: 1, StartMS: 4000, DurationMS: 4000},
			{Seq: 2, StartMS: 8000, DurationMS: 4000},
			{Seq: 3, StartMS: 12000, DurationMS: 4000},
			{Seq: 4, StartMS: 16000, DurationMS: 4000},
		},
	}

	single := &SegmentIndex{
		Version: 1,
		Segments: []SegmentEntry{
			{Seq: 0, StartMS: 0, DurationMS: 4000},
		},
	}

	withGap := &SegmentIndex{
		Version: 1,
		Segments: []SegmentEntry{
			{Seq: 0, StartMS: 2000, DurationMS: 2000},  // [2000, 4000)
			{Seq: 1, StartMS: 10000, DurationMS: 2000}, // [10000, 12000)
		},
	}

	cases := []struct {
		name      string
		idx       *SegmentIndex
		startMS   int64
		endMS     int64
		wantFirst int
		wantLast  int
		wantOK    bool
	}{
		{"nil index", nil, 0, 1000, 0, 0, false},
		{"empty index", &SegmentIndex{Version: 1}, 0, 1000, 0, 0, false},
		{"zero duration query", multi, 4000, 4000, 0, 0, false},
		{"inverted query", multi, 8000, 4000, 0, 0, false},
		{"exact single middle segment", multi, 4000, 8000, 1, 1, true},
		{"inside single segment", multi, 5000, 7500, 1, 1, true},
		{"crosses boundary by 1ms both ends", multi, 3999, 8001, 0, 2, true},
		{"full stream exact", multi, 0, 20000, 0, 4, true},
		{"extends past end", multi, 15000, 99999, 3, 4, true},
		{"starts at exact end (out of bounds)", multi, 20000, 24000, 0, 0, false},
		{"completely past end", multi, 30000, 40000, 0, 0, false},
		{"single segment exact", single, 0, 4000, 0, 0, true},
		{"single segment subrange", single, 1000, 2000, 0, 0, true},
		{"single segment past end", single, 4000, 5000, 0, 0, false},
		{"before first segment start", withGap, 0, 2000, 0, 0, false},
		{"inside gap between segments", withGap, 4000, 10000, 0, 0, false},
		{"spans gap", withGap, 3000, 11000, 0, 1, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotFirst, gotLast, gotOK := tc.idx.FindOverlappingRange(tc.startMS, tc.endMS)
			if gotOK != tc.wantOK || gotFirst != tc.wantFirst || gotLast != tc.wantLast {
				t.Fatalf("FindOverlappingRange(%d, %d) = (%d, %d, %v), want (%d, %d, %v)",
					tc.startMS, tc.endMS, gotFirst, gotLast, gotOK, tc.wantFirst, tc.wantLast, tc.wantOK)
			}
		})
	}
}
