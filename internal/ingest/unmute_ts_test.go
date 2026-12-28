package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestEffectiveTSItemDurationSec(t *testing.T) {
	tests := []struct {
		name      string
		item      ArchiveOrgTSItem
		wantSec   float64
		tolerance float64
	}{
		{
			name: "normal 6h recording uses metadata duration",
			item: ArchiveOrgTSItem{
				DurationMS: 21_600_500,
				SizeBytes:  17_600_000_000,
			},
			wantSec:   21600.5,
			tolerance: 0.01,
		},
		{
			name: "ad-truncated 26.23s on 17.6 GB file estimates from size",
			item: ArchiveOrgTSItem{
				DurationMS: 26_230,
				SizeBytes:  17_600_000_000,
			},
			wantSec:   17_600_000_000.0 / (790.0 * 1024.0),
			tolerance: 0.1,
		},
		{
			name: "ad-truncated 28.23s on 16.5 GB file estimates from size",
			item: ArchiveOrgTSItem{
				DurationMS: 28_230,
				SizeBytes:  16_500_000_000,
			},
			wantSec:   16_500_000_000.0 / (790.0 * 1024.0),
			tolerance: 0.1,
		},
		{
			name: "missing duration estimates from size",
			item: ArchiveOrgTSItem{
				DurationMS: 0,
				SizeBytes:  10_000_000_000,
			},
			wantSec:   10_000_000_000.0 / (790.0 * 1024.0),
			tolerance: 0.1,
		},
		{
			name: "legitimate short test fixture under 200 MiB keeps metadata duration",
			item: ArchiveOrgTSItem{
				DurationMS: 12_000,
				SizeBytes:  4_000_000,
			},
			wantSec:   12.0,
			tolerance: 0.01,
		},
		{
			name: "zero duration and zero size returns 0",
			item: ArchiveOrgTSItem{
				DurationMS: 0,
				SizeBytes:  0,
			},
			wantSec:   0,
			tolerance: 0.001,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := effectiveTSItemDurationSec(tc.item)
			if math.Abs(got-tc.wantSec) > tc.tolerance {
				t.Fatalf("effectiveTSItemDurationSec(%+v) = %.3f, want %.3f (±%.3f)", tc.item, got, tc.wantSec, tc.tolerance)
			}
		})
	}
}

func TestArchiveOrgTSSourceAdTruncatedDuration(t *testing.T) {
	const (
		itemID    = "Feb14_2026_15_02_11"
		sizeBytes = int64(17_600_000_000)
	)
	wantDurMS := effectiveTSDurationMS(26_230, sizeBytes)
	if wantDurMS < 20_000_000 {
		t.Fatalf("expected estimated duration > 20,000,000 ms, got %d", wantDurMS)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/advancedsearch.php":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"response": map[string]any{
					"docs": []map[string]any{
						{
							"identifier": itemID,
							"title":      itemID,
							"date":       "2026-02-14",
							"item_size":  sizeBytes,
						},
					},
				},
			})
		case "/metadata/" + itemID:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"identifier": itemID, "date": "2026-02-14"},
				"files": []map[string]any{
					{
						"name":   itemID + ".ts",
						"source": "original",
						"size":   fmt.Sprintf("%d", sizeBytes),
						"length": "26.23",
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	src := NewArchiveOrgTSSource(ArchiveOrgTSSourceConfig{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})

	ctx := context.Background()

	cands, err := src.List(ctx, SourceListQuery{ID: itemID})
	if err != nil {
		t.Fatalf("List(ID) failed: %v", err)
	}
	if len(cands) != 1 || cands[0].DurationMS != wantDurMS {
		t.Fatalf("List(ID) DurationMS = %d, want %d", cands[0].DurationMS, wantDurMS)
	}

	res, err := src.Resolve(ctx, cands[0])
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if res.DurationMS != wantDurMS {
		t.Fatalf("Resolve DurationMS = %d, want %d", res.DurationMS, wantDurMS)
	}

	startedAt := time.Date(2026, 2, 14, 15, 0, 0, 0, time.UTC)
	items, err := src.FindMatchingItems(ctx, startedAt, 21_600_000)
	if err != nil {
		t.Fatalf("FindMatchingItems failed: %v", err)
	}
	if len(items) != 1 || items[0].DurationMS != wantDurMS {
		t.Fatalf("FindMatchingItems = %+v, want DurationMS=%d", items, wantDurMS)
	}
}

func makeTSUnmuteSyncsafe32(n int) [4]byte {
	return [4]byte{
		byte((n >> 21) & 0x7F),
		byte((n >> 14) & 0x7F),
		byte((n >> 7) & 0x7F),
		byte(n & 0x7F),
	}
}

func makeTSUnmuteID3v24Frame(id string, payload []byte) []byte {
	var out bytes.Buffer
	out.WriteString(id)
	sz := makeTSUnmuteSyncsafe32(len(payload))
	out.Write(sz[:])
	out.Write([]byte{0, 0})
	out.Write(payload)
	return out.Bytes()
}

func makeTSUnmuteID3v24Tag(frames ...[]byte) []byte {
	var body bytes.Buffer
	for _, f := range frames {
		body.Write(f)
	}
	var hdr bytes.Buffer
	hdr.Write([]byte{'I', 'D', '3', 4, 0, 0})
	sz := makeTSUnmuteSyncsafe32(body.Len())
	hdr.Write(sz[:])
	hdr.Write(body.Bytes())
	return hdr.Bytes()
}

func encodeTSUnmutePTS(pts int64) [5]byte {
	return [5]byte{
		byte(0x21 | ((pts >> 29) & 0x0E)),
		byte((pts >> 22) & 0xFF),
		byte(0x01 | ((pts >> 14) & 0xFE)),
		byte((pts >> 7) & 0xFF),
		byte(0x01 | ((pts << 1) & 0xFE)),
	}
}

func wrapTSUnmutePES(pid uint16, streamID byte, pts90k int64, payload []byte) []byte {
	var pes bytes.Buffer
	pes.Write([]byte{0x00, 0x00, 0x01, streamID})
	pes.Write([]byte{0x00, 0x00})
	pes.Write([]byte{0x80, 0x80, 0x05})
	ptsBytes := encodeTSUnmutePTS(pts90k)
	pes.Write(ptsBytes[:])
	pes.Write(payload)

	raw := pes.Bytes()
	var ts bytes.Buffer
	first := true
	cc := byte(0)
	for len(raw) > 0 {
		pkt := make([]byte, 188)
		pkt[0] = 0x47
		pkt[1] = byte((pid >> 8) & 0x1F)
		if first {
			pkt[1] |= 0x40
			first = false
		}
		pkt[2] = byte(pid & 0xFF)
		chunkLen := min(len(raw), 184)
		if chunkLen < 184 {
			pad := 184 - chunkLen
			pkt[3] = 0x30 | (cc & 0x0F)
			pkt[4] = byte(pad - 1)
			if pad > 1 {
				pkt[5] = 0x00
				for i := 6; i < 4+pad; i++ {
					pkt[i] = 0xFF
				}
			}
			copy(pkt[4+pad:], raw[:chunkLen])
		} else {
			pkt[3] = 0x10 | (cc & 0x0F)
			copy(pkt[4:], raw[:chunkLen])
		}
		cc++
		raw = raw[chunkLen:]
		ts.Write(pkt)
	}
	return ts.Bytes()
}

func makeTSNullPaddingPackets(minBytes int) []byte {
	count := (minBytes + 187) / 188
	out := make([]byte, count*188)
	for i := 0; i < count; i++ {
		off := i * 188
		out[off] = 0x47
		out[off+1] = 0x1F
		out[off+2] = 0xFF
		out[off+3] = 0x10
	}
	return out
}

func TestCalibrateTSItemAnchorWithPreRollAdAndClockSkew(t *testing.T) {
	// Build a synthetic MPEG-TS file with:
	// - Leading ~320 KiB pre-roll ad slate (IsAd=true, old TDEN 2024-05-24, PTS epoch 10s..36s)
	// - Post-ad real broadcast starting at 2026-04-28T15:00:05Z with discontinuous PTS epoch 50000s..50600s
	// - Filename StartedAt skewed -23 minutes (2026-04-28T14:37:00Z)
	realStartUTC := time.Date(2026, 4, 28, 15, 0, 5, 0, time.UTC)
	skewedFilenameUTC := realStartUTC.Add(-23 * time.Minute)

	adTDEN := makeTSUnmuteID3v24Tag(
		makeTSUnmuteID3v24Frame("TDEN", append([]byte{0x03}, []byte("2024-05-24T16:53:03\x00")...)),
	)
	adContent := makeTSUnmuteID3v24Tag(
		makeTSUnmuteID3v24Frame("TXXX", append([]byte{0x03}, []byte("content\x00ad\x00")...)),
	)

	var stream bytes.Buffer
	// Write 4 ad chunks (~320 KiB total), spanning past the 256 KiB byte-0 probe,
	// with continuous ad video PES packets throughout each chunk so bytes 256 KiB..320 KiB
	// carry ad-epoch PTS (even after the last ad ID3 tag).
	for i := 0; i < 4; i++ {
		adPTS := int64(10+i*6) * 90000
		stream.Write(wrapTSUnmutePES(0x101, 0xE0, adPTS, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
		stream.Write(wrapTSUnmutePES(0x102, 0xBD, adPTS, adTDEN))
		stream.Write(wrapTSUnmutePES(0x102, 0xBD, adPTS, adContent))
		for j := 1; j <= 4; j++ {
			stream.Write(makeTSNullPaddingPackets(20 * 1024))
			stream.Write(wrapTSUnmutePES(0x101, 0xE0, adPTS+int64(j)*90000, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
		}
	}
	adEndByte := int64(stream.Len())

	// Write 60 real post-ad broadcast segments (600s = 10 minutes), ~64 KiB each (~3.8 MiB).
	const baseRealPTSSec = 50000
	for i := 0; i < 60; i++ {
		sec := i * 10
		pts := int64(baseRealPTSSec+sec) * 90000
		segUTC := realStartUTC.Add(time.Duration(sec) * time.Second)
		realTag := makeTSUnmuteID3v24Tag(
			makeTSUnmuteID3v24Frame("TDEN", append([]byte{0x03}, []byte(segUTC.Format("2006-01-02T15:04:05")+"\x00")...)),
			makeTSUnmuteID3v24Frame("TOFN", append([]byte{0x03}, []byte(fmt.Sprintf("index-%010d.ts\x00", i))...)),
		)
		stream.Write(wrapTSUnmutePES(0x101, 0xE0, pts, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
		stream.Write(wrapTSUnmutePES(0x102, 0xBD, pts, realTag))
		stream.Write(makeTSNullPaddingPackets(64 * 1024))
	}
	rawTS := stream.Bytes()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "Apr28_2026_14_37_00.ts", time.Time{}, bytes.NewReader(rawTS))
	}))
	defer srv.Close()

	u := &Unmuter{
		httpClient: srv.Client(),
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	item := ArchiveOrgTSItem{
		Identifier: "Apr28_2026_14_37_00",
		StartedAt:  skewedFilenameUTC,
		DurationMS: 600_000,
		SizeBytes:  int64(len(rawTS)),
		FileExt:    ".ts",
		FileURLs:   []string{srv.URL + "/Apr28_2026_14_37_00.ts"},
	}

	sel := newMirrorSelector()
	anchor, err := u.calibrateTSItemAnchor(context.Background(), sel, item)
	if err != nil {
		t.Fatalf("calibrateTSItemAnchor failed: %v", err)
	}
	if !anchor.calibrated {
		t.Fatalf("expected calibrated=true, got %+v", anchor)
	}
	if !anchor.hasPreRollAd {
		t.Fatalf("expected hasPreRollAd=true, got %+v", anchor)
	}
	if !anchor.hasLeadingPTSDiscontinuity {
		t.Fatalf("expected hasLeadingPTSDiscontinuity=true, got %+v", anchor)
	}
	if anchor.anchorByte < adEndByte-64*1024 {
		t.Fatalf("anchorByte=%d landed inside pre-roll ad (adEndByte=%d)", anchor.anchorByte, adEndByte)
	}
	if math.Abs(anchor.anchorPTS-float64(baseRealPTSSec)) > 30.0 {
		t.Fatalf("anchorPTS=%.2f not in post-ad epoch (~%d)", anchor.anchorPTS, baseRealPTSSec)
	}
	if diff := anchor.anchorWallUTC.Sub(realStartUTC); diff < -2*time.Second || diff > 30*time.Second {
		t.Fatalf("anchorWallUTC=%s drifted from realStartUTC=%s (diff=%s); skewed filename was %s",
			anchor.anchorWallUTC, realStartUTC, diff, skewedFilenameUTC)
	}

	// Coverage check must accept a real broadcast window and reject the -23m skewed filename window.
	if !tsAnchorCoversWindow(anchor, realStartUTC.Add(3*time.Minute), realStartUTC.Add(5*time.Minute)) {
		t.Fatalf("expected calibrated anchor to cover real broadcast window [15:03..15:05]")
	}
	if tsAnchorCoversWindow(anchor, skewedFilenameUTC, skewedFilenameUTC.Add(2*time.Minute)) {
		t.Fatalf("expected calibrated anchor NOT to cover -23m skewed filename window")
	}

	// Post-ad start byte search must land strictly at or after the ad discontinuity.
	postAdByte, err := u.findTSPostAdStartByte(context.Background(), sel, item, anchor)
	if err != nil {
		t.Fatalf("findTSPostAdStartByte failed: %v", err)
	}
	if postAdByte < adEndByte-188 || postAdByte > anchor.anchorByte {
		t.Fatalf("postAdByte=%d outside expected range [%d..%d]", postAdByte, adEndByte, anchor.anchorByte)
	}
}

func TestCalibrateAndSeekVirtual17GBWithPreRollAdAndClockSkew(t *testing.T) {
	// Simulates a real 17.6 GB @forsenarchive .ts file with:
	// - Archive.org ad-truncated metadata: DurationMS = 26_230
	// - 22 MiB pre-roll Twitch ad slate (IsAd=true, old TDEN, PTS epoch 10s..36s)
	// - 6h real stream after 22 MiB at 790 KiB/s (PTS epoch 50000s..71700s)
	// - Uploader filename skewed -23m behind broadcast UTC
	const (
		totalBytes     = int64(17_600_000_000)
		adEndByte      = int64(22 * 1024 * 1024)
		bytesPerSec    = 790.0 * 1024.0
		baseRealPTSSec = 50000.0
	)
	realStartUTC := time.Date(2026, 4, 28, 15, 0, 5, 0, time.UTC)
	skewedFilenameUTC := realStartUTC.Add(-23 * time.Minute)

	adTDEN := makeTSUnmuteID3v24Tag(
		makeTSUnmuteID3v24Frame("TDEN", append([]byte{0x03}, []byte("2024-05-24T16:53:03\x00")...)),
	)
	adContent := makeTSUnmuteID3v24Tag(
		makeTSUnmuteID3v24Frame("TXXX", append([]byte{0x03}, []byte("content\x00ad\x00")...)),
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, "missing range", http.StatusBadRequest)
			return
		}
		if end >= totalBytes {
			end = totalBytes - 1
		}
		wantLen := int(end - start + 1)
		var buf bytes.Buffer
		if start < adEndByte {
			adPTSSec := 10.0 + float64(start)/bytesPerSec
			pts90k := int64(adPTSSec * 90000)
			buf.Write(wrapTSUnmutePES(0x101, 0xE0, pts90k, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
			buf.Write(wrapTSUnmutePES(0x102, 0xBD, pts90k, adTDEN))
			buf.Write(wrapTSUnmutePES(0x102, 0xBD, pts90k, adContent))
		} else {
			relSec := float64(start-adEndByte) / bytesPerSec
			pts90k := int64((baseRealPTSSec + relSec) * 90000)
			segUTC := realStartUTC.Add(time.Duration(math.Round(relSec*1000)) * time.Millisecond)
			realTag := makeTSUnmuteID3v24Tag(
				makeTSUnmuteID3v24Frame("TDEN", append([]byte{0x03}, []byte(segUTC.Format(time.RFC3339Nano)+"\x00")...)),
			)
			buf.Write(wrapTSUnmutePES(0x101, 0xE0, pts90k, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
			buf.Write(wrapTSUnmutePES(0x102, 0xBD, pts90k, realTag))
		}
		if buf.Len() < wantLen {
			buf.Write(makeTSNullPaddingPackets(wantLen - buf.Len()))
		}
		out := buf.Bytes()[:wantLen]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalBytes))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(out)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(out)
	}))
	defer srv.Close()

	u := &Unmuter{
		httpClient: srv.Client(),
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	item := ArchiveOrgTSItem{
		Identifier: "Apr28_2026_14_37_00",
		StartedAt:  skewedFilenameUTC,
		DurationMS: 26_230, // ad-truncated Archive.org ffprobe metadata
		SizeBytes:  totalBytes,
		FileExt:    ".ts",
		FileURLs:   []string{srv.URL + "/Apr28_2026_14_37_00.ts"},
	}

	sel := newMirrorSelector()
	anchor, err := u.calibrateTSItemAnchor(context.Background(), sel, item)
	if err != nil {
		t.Fatalf("calibrateTSItemAnchor failed: %v", err)
	}
	if !anchor.calibrated || !anchor.hasPreRollAd || !anchor.hasLeadingPTSDiscontinuity {
		t.Fatalf("unexpected anchor flags: %+v", anchor)
	}
	if anchor.anchorByte < adEndByte {
		t.Fatalf("anchorByte=%d should be past adEndByte=%d", anchor.anchorByte, adEndByte)
	}
	// Coverage check at 3h 15m into the stream must pass despite 26.23s metadata and -23m skew!
	winStart := realStartUTC.Add(3*time.Hour + 15*time.Minute)
	winEnd := winStart.Add(3 * time.Minute)
	if !tsAnchorCoversWindow(anchor, winStart, winEnd) {
		t.Fatalf("expected 17.6 GB calibrated anchor to cover 3h15m window (anchor=%+v)", anchor)
	}

	// Binary search post-ad start byte should converge near adEndByte (22 MiB) within 1 MiB.
	postAdByte, err := u.findTSPostAdStartByte(context.Background(), sel, item, anchor)
	if err != nil {
		t.Fatalf("findTSPostAdStartByte failed: %v", err)
	}
	if postAdByte < adEndByte || postAdByte > adEndByte+1024*1024 {
		t.Fatalf("postAdByte=%d want in [%d..%d]", postAdByte, adEndByte, adEndByte+1024*1024)
	}

	// Seeking to 3h 15m (11700s after realStartUTC) relative to anchorWallUTC should land within 4 MiB of exact byte.
	targetRelSec := winStart.Sub(anchor.anchorWallUTC).Seconds()
	gotByte, err := u.findTSByteOffsetFromAnchor(context.Background(), sel, item, anchor, targetRelSec)
	if err != nil {
		t.Fatalf("findTSByteOffsetFromAnchor failed: %v", err)
	}
	wantByte := adEndByte + int64(math.Round(11700.0*bytesPerSec))
	if diff := gotByte - wantByte; diff < -tsBinarySearchStopBytes || diff > tsBinarySearchStopBytes {
		t.Fatalf("seek byte=%d, want %d (±%d), diff=%d", gotByte, wantByte, tsBinarySearchStopBytes, diff)
	}
}

func TestCalibrateTSItemAnchorNoID3Fallback(t *testing.T) {
	// Synthetic MPEG-TS with media PES PTS only and zero ID3 packets.
	var stream bytes.Buffer
	for i := 0; i < 6; i++ {
		pts := int64(100+i*10) * 90000
		stream.Write(wrapTSUnmutePES(0x101, 0xE0, pts, []byte{0x00, 0x00, 0x00, 0x01, 0x09}))
		stream.Write(makeTSNullPaddingPackets(64 * 1024))
	}
	rawTS := stream.Bytes()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "plain.ts", time.Time{}, bytes.NewReader(rawTS))
	}))
	defer srv.Close()

	startedAt := time.Date(2026, 5, 1, 15, 0, 0, 0, time.UTC)
	u := &Unmuter{
		httpClient: srv.Client(),
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	item := ArchiveOrgTSItem{
		Identifier: "plain",
		StartedAt:  startedAt,
		DurationMS: 60_000,
		SizeBytes:  int64(len(rawTS)),
		FileExt:    ".ts",
		FileURLs:   []string{srv.URL + "/plain.ts"},
	}

	anchor, err := u.calibrateTSItemAnchor(context.Background(), newMirrorSelector(), item)
	if err != nil {
		t.Fatalf("calibrateTSItemAnchor failed on non-ID3 stream: %v", err)
	}
	if anchor.calibrated {
		t.Fatalf("expected calibrated=false on stream without ID3 tags")
	}
	if anchor.anchorByte != 0 || math.Abs(anchor.anchorPTS-100.0) > 0.01 {
		t.Fatalf("unexpected fallback anchor: %+v", anchor)
	}
	if !anchor.anchorWallUTC.Equal(startedAt) {
		t.Fatalf("fallback anchorWallUTC=%s, want %s", anchor.anchorWallUTC, startedAt)
	}
}

func TestFetchHTTPByteRangeWithFailover(t *testing.T) {
	t.Run("cancels promptly during Retry-After backoff", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := fetchHTTPByteRangeWithFailover(ctx, srv.Client(), []string{srv.URL + "/file.ts"}, 0, 1023)
		elapsed := time.Since(start)

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("took %s to cancel during 30s Retry-After; expected prompt cancellation", elapsed)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 request before context cancelled during backoff, got %d", hits.Load())
		}
	})

	t.Run("honors Retry-After header before retrying single mirror", func(t *testing.T) {
		payload := []byte("0123456789abcdef")
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			http.ServeContent(w, r, "file.ts", time.Time{}, bytes.NewReader(payload))
		}))
		defer srv.Close()

		start := time.Now()
		got, err := fetchHTTPByteRangeWithFailover(context.Background(), srv.Client(), []string{srv.URL + "/file.ts"}, 4, 11)
		elapsed := time.Since(start)

		if err != nil {
			t.Fatalf("fetchHTTPByteRangeWithFailover failed: %v", err)
		}
		if string(got) != "456789ab" {
			t.Fatalf("got %q, want %q", string(got), "456789ab")
		}
		if elapsed < 900*time.Millisecond {
			t.Fatalf("elapsed = %s, expected >= 900ms to honor Retry-After: 1", elapsed)
		}
	})

	t.Run("fails over immediately to healthy mirror on 429 and remembers cooldown", func(t *testing.T) {
		payload := []byte("abcdefghijklmnop")
		var badHits, goodHits atomic.Int32

		badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			badHits.Add(1)
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer badSrv.Close()

		goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			goodHits.Add(1)
			http.ServeContent(w, r, "file.ts", time.Time{}, bytes.NewReader(payload))
		}))
		defer goodSrv.Close()

		sel := newMirrorSelector()
		urls := []string{badSrv.URL + "/file.ts", goodSrv.URL + "/file.ts"}

		start := time.Now()
		got, err := fetchHTTPByteRangeAdaptive(context.Background(), badSrv.Client(), sel, urls, 2, 7)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("first fetch failed: %v", err)
		}
		if string(got) != "cdefgh" {
			t.Fatalf("got %q, want %q", string(got), "cdefgh")
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("mirror failover slept %s; expected immediate failover without waiting on Retry-After", elapsed)
		}

		// Second request with the same mirrorSelector must route straight to goodSrv.
		badBefore := badHits.Load()
		got2, err := fetchHTTPByteRangeAdaptive(context.Background(), badSrv.Client(), sel, urls, 8, 13)
		if err != nil {
			t.Fatalf("second fetch failed: %v", err)
		}
		if string(got2) != "ijklmn" {
			t.Fatalf("got2 %q, want %q", string(got2), "ijklmn")
		}
		if badHits.Load() != badBefore {
			t.Fatalf("expected cooled-down bad mirror to be skipped on second fetch (hits %d -> %d)", badBefore, badHits.Load())
		}
	})

	t.Run("non-retryable 404 skips mirrors without sleeping", func(t *testing.T) {
		var hits1, hits2 atomic.Int32
		srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits1.Add(1)
			http.NotFound(w, r)
		}))
		defer srv1.Close()

		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits2.Add(1)
			http.NotFound(w, r)
		}))
		defer srv2.Close()

		start := time.Now()
		_, err := fetchHTTPByteRangeWithFailover(context.Background(), srv1.Client(), []string{srv1.URL + "/x.ts", srv2.URL + "/x.ts"}, 0, 100)
		if err == nil {
			t.Fatal("expected error on 404 from all mirrors")
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("non-retryable 404 took too long: %s", time.Since(start))
		}
		if hits1.Load() != 1 || hits2.Load() != 1 {
			t.Fatalf("expected exactly 1 attempt per mirror on 404, got hits=(%d, %d)", hits1.Load(), hits2.Load())
		}
	})
}

func TestIsTSAudioSliceShortfall(t *testing.T) {
	if !isTSAudioSliceShortfall(errors.New("cmaf: source audio ran dry at segment 42/45 (targetSrcEnd=100, totalDur=90)")) {
		t.Fatal("expected ran dry error to trigger retry")
	}
	if !isTSAudioSliceShortfall(errors.New("cmaf: source audio does not cover start sample 100 (nearest frame at 50000)")) {
		t.Fatal("expected start sample shortfall error to trigger retry")
	}
	if isTSAudioSliceShortfall(errors.New("cmaf: empty audio track data")) {
		t.Fatal("unrelated error should not trigger retry")
	}
	if isTSAudioSliceShortfall(nil) {
		t.Fatal("nil error should not trigger retry")
	}
}

func TestFindTSByteOffsetFromAnchor_MidStreamPTSResetUsesID3(t *testing.T) {
	// Simulate a 16 GB monolithic .ts (~20,000s at 800 KiB/s) where PES PTS resets back
	// to 10s halfway through (at 8 GB = 10,000s), while Twitch ID3 TDEN wall clock stays
	// strictly monotonic. Without ID3 recovery, seeking 15,000s..15,300s wraps PTS by
	// +26.5h and produces inverted/enormous byte ranges (Feb 14 / Feb 17 / Feb 22 bug).
	const (
		totalBytes = int64(16_000_000_000)
		bytesPerS  = 800_000.0
		resetByte  = int64(8_000_000_000)
	)
	anchorWall := time.Date(2026, 2, 17, 15, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rangeStart, rangeEnd int64
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &rangeStart, &rangeEnd); err != nil {
			http.Error(w, "bad range", http.StatusBadRequest)
			return
		}
		length := rangeEnd - rangeStart + 1
		sec := float64(rangeStart) / bytesPerS
		var ptsSec float64
		if rangeStart < resetByte {
			ptsSec = 500.0 + sec
		} else {
			// Mid-stream PTS reset back to 10s!
			ptsSec = 10.0 + float64(rangeStart-resetByte)/bytesPerS
		}
		var buf bytes.Buffer
		// Emit PES audio packet with PTS at offset 0 followed by valid TS null packets so
		// 188-byte sync detection succeeds.
		buf.Write(wrapTSUnmutePES(0x0100, 0xC0, int64(ptsSec*90000), bytes.Repeat([]byte{0xAA}, 64)))
		// Emit non-ad ID3 TDEN packet only in the wider 4 MiB probe to specifically exercise
		// the PTS-discontinuity -> 4 MiB ID3 fallback path.
		if length >= tsID3AnchorProbeBytes {
			wall := anchorWall.Add(time.Duration(math.Round(sec*1000)) * time.Millisecond)
			tden := append([]byte{0x03}, []byte(wall.Format("2006-01-02T15:04:05")+"\x00")...)
			id3 := makeTSUnmuteID3v24Tag(makeTSUnmuteID3v24Frame("TDEN", tden))
			buf.Write(wrapTSUnmutePES(0x0102, 0xBD, int64(ptsSec*90000), id3))
		}
		buf.Write(makeTSNullPaddingPackets(1024))
		// Pad response to requested length.
		out := make([]byte, length)
		copy(out, buf.Bytes())
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rangeStart, rangeEnd, totalBytes))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(out)
	}))
	defer srv.Close()

	u := &Unmuter{
		httpClient: srv.Client(),
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	item := ArchiveOrgTSItem{
		Identifier: "Feb17_2026_15_00_26",
		SizeBytes:  totalBytes,
		FileURLs:   []string{srv.URL + "/stream.ts"},
	}
	anchor := tsItemAnchor{
		calibrated:     true,
		anchorByte:     0,
		anchorPTS:      500.0,
		anchorWallUTC:  anchorWall,
		estDurationSec: float64(totalBytes) / bytesPerS,
		remDurationSec: float64(totalBytes) / bytesPerS,
	}
	sel := newMirrorSelector()

	bStart, err := u.findTSByteOffsetFromAnchor(context.Background(), sel, item, anchor, 15000.0)
	if err != nil {
		t.Fatalf("findTSByteOffsetFromAnchor(15000s) failed: %v", err)
	}
	bEnd, err := u.findTSByteOffsetFromAnchor(context.Background(), sel, item, anchor, 15300.0)
	if err != nil {
		t.Fatalf("findTSByteOffsetFromAnchor(15300s) failed: %v", err)
	}

	wantStart := int64(15000.0 * bytesPerS)
	wantEnd := int64(15300.0 * bytesPerS)
	if bEnd <= bStart {
		t.Fatalf("inverted byte range [%d..%d] after mid-stream PTS reset", bStart, bEnd)
	}
	if abs64(bStart-wantStart) > 8*1024*1024 {
		t.Fatalf("bStart = %d, want ~%d (diff=%d)", bStart, wantStart, abs64(bStart-wantStart))
	}
	if abs64(bEnd-wantEnd) > 8*1024*1024 {
		t.Fatalf("bEnd = %d, want ~%d (diff=%d)", bEnd, wantEnd, abs64(bEnd-wantEnd))
	}
}
