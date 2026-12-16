package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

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

func TestQuotaGuard(t *testing.T) {
	if _, err := NewQuotaGuard("/", 15); err == nil {
		t.Fatalf("expected error for baseDir='/'")
	}
	if _, err := NewQuotaGuard("relative/tmp", 15); err == nil {
		t.Fatalf("expected error for relative baseDir")
	}
	if _, err := NewQuotaGuard("/tmp/forsen-vods-test-zero", 0); err == nil {
		t.Fatalf("expected error for minFreeGiB=0")
	}

	base := filepath.Join(t.TempDir(), "scratch")
	q, err := NewQuotaGuard(base, 1)
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}

	free, err := q.FreeGiB()
	if err != nil {
		t.Fatalf("FreeGiB: %v", err)
	}
	if free <= 0 {
		t.Fatalf("expected positive FreeGiB, got %f", free)
	}

	// Requiring an impossibly large space must fail with ErrInsufficientScratchSpace.
	err = q.RequireFree(1 << 20) // 1 PiB
	if !errors.Is(err, ErrInsufficientScratchSpace) {
		t.Fatalf("expected ErrInsufficientScratchSpace, got %v", err)
	}

	// Valid subdir creation.
	sub, err := q.EnsureDir("cuts/clip-123")
	if err != nil {
		t.Fatalf("EnsureDir valid: %v", err)
	}
	if !strings.HasPrefix(sub, base+string(filepath.Separator)) {
		t.Fatalf("unexpected subdir path %q", sub)
	}
	if st, err := os.Stat(sub); err != nil || !st.IsDir() {
		t.Fatalf("expected created directory at %q, err=%v", sub, err)
	}

	// Path traversal & invalid subpaths must be rejected.
	badSubpaths := []string{"", ".", "..", "../escape", "a/../../escape", "/etc/passwd", "bad\x00name", `bad\slash`}
	for _, bad := range badSubpaths {
		if got, err := q.EnsureDir(bad); err == nil {
			t.Errorf("EnsureDir(%q) succeeded with %q, want error", bad, got)
		}
	}
}

func TestPresignGetURI(t *testing.T) {
	c, err := NewWithParams("127.0.0.1:9000", "minioadmin", "minioadminsecret", "forsen-vods", "us-east-1", false)
	if err != nil {
		t.Fatalf("NewWithParams: %v", err)
	}

	ctx := context.Background()
	key := "archives/550e8400-e29b-41d4-a716-446655440000/av1/seg_000000.m4s"
	uri, err := c.PresignGetURI(ctx, key, 60*time.Second, "")
	if err != nil {
		t.Fatalf("PresignGetURI: %v", err)
	}

	if !strings.HasPrefix(uri, "/forsen-vods/"+key+"?") {
		t.Fatalf("unexpected presign URI prefix: %q", uri)
	}
	if strings.Contains(uri, "http://") || strings.Contains(uri, "https://") || strings.Contains(uri, "127.0.0.1") {
		t.Fatalf("presign URI must not contain scheme or host: %q", uri)
	}

	parsed, err := url.ParseRequestURI(uri)
	if err != nil {
		t.Fatalf("ParseRequestURI(%q): %v", uri, err)
	}
	q := parsed.Query()
	if q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" {
		t.Errorf("X-Amz-Algorithm = %q, want AWS4-HMAC-SHA256", q.Get("X-Amz-Algorithm"))
	}
	if q.Get("X-Amz-Signature") == "" {
		t.Errorf("missing X-Amz-Signature in %q", uri)
	}
	if q.Get("X-Amz-Expires") != "60" {
		t.Errorf("X-Amz-Expires = %q, want 60", q.Get("X-Amz-Expires"))
	}

	// With download filename -> response-content-disposition included.
	dlURI, err := c.PresignGetURI(ctx, "archives/abc/clips/clip1.mp4", 60*time.Second, `forsen_2026-12-15_01-02_h264.mp4`)
	if err != nil {
		t.Fatalf("PresignGetURI with filename: %v", err)
	}
	dlParsed, err := url.ParseRequestURI(dlURI)
	if err != nil {
		t.Fatalf("ParseRequestURI(%q): %v", dlURI, err)
	}
	disp := dlParsed.Query().Get("response-content-disposition")
	if disp != `attachment; filename="forsen_2026-12-15_01-02_h264.mp4"` {
		t.Errorf("response-content-disposition = %q, want attachment header", disp)
	}

	// Empty key rejected.
	if _, err := c.PresignGetURI(ctx, "", 60*time.Second, ""); err == nil {
		t.Errorf("expected error for empty key")
	}
}

func TestIsNotFoundAndObjectInfo(t *testing.T) {
	if IsNotFound(nil) {
		t.Fatal("nil error must not be NotFound")
	}
	if !IsNotFound(ErrNotFound) {
		t.Fatal("ErrNotFound must be NotFound")
	}
	if !IsNotFound(fmt.Errorf("wrapped: %w", ErrNotFound)) {
		t.Fatal("wrapped ErrNotFound must be NotFound")
	}

	noSuchKey := minio.ErrorResponse{Code: "NoSuchKey", StatusCode: http.StatusNotFound}
	mapped := mapMinIOError("head", "foo/bar", noSuchKey)
	if !errors.Is(mapped, ErrNotFound) || !IsNotFound(mapped) {
		t.Fatalf("mapMinIOError(NoSuchKey) = %v, want ErrNotFound", mapped)
	}

	noSuchObj := minio.ErrorResponse{Code: "NoSuchObject", StatusCode: http.StatusNotFound}
	if !IsNotFound(mapMinIOError("delete", "foo/bar", noSuchObj)) {
		t.Fatal("NoSuchObject should map to ErrNotFound")
	}

	forbidden := minio.ErrorResponse{Code: "AccessDenied", StatusCode: http.StatusForbidden}
	mappedForbidden := mapMinIOError("head", "foo/bar", forbidden)
	if errors.Is(mappedForbidden, ErrNotFound) || IsNotFound(mappedForbidden) {
		t.Fatalf("AccessDenied must not map to ErrNotFound: %v", mappedForbidden)
	}

	now := time.Now().UTC().Truncate(time.Second)
	meta := make(http.Header)
	meta.Set("Content-Encoding", "gzip")
	oi := objectInfoFromMinIO(minio.ObjectInfo{
		Key:          "archives/a/chat/chunk_0000.json.gz",
		Size:         4096,
		ContentType:  "application/json",
		ETag:         "abc123",
		LastModified: now,
		Metadata:     meta,
	})
	if oi.Key != "archives/a/chat/chunk_0000.json.gz" || oi.Size != 4096 || oi.ContentType != "application/json" ||
		oi.ContentEncoding != "gzip" || oi.ETag != "abc123" || !oi.LastModified.Equal(now) {
		t.Fatalf("unexpected ObjectInfo: %+v", oi)
	}
}

func TestMinIOClientNotFoundAndDeletePrefixRace(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		// ListObjectsV2
		if r.Method == http.MethodGet && q.Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>forsen-vods</Name>
  <Prefix>archives/test/</Prefix>
  <KeyCount>2</KeyCount>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>archives/test/seg_000000.ts</Key>
    <Size>1024</Size>
    <ETag>"etag1"</ETag>
  </Contents>
  <Contents>
    <Key>archives/test/seg_000001.ts</Key>
    <Size>2048</Size>
    <ETag>"etag2"</ETag>
  </Contents>
</ListBucketResult>`)
			return
		}
		// Multi-object delete (POST ?delete=)
		if r.Method == http.MethodPost && q.Has("delete") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>archives/test/seg_000000.ts</Key></Deleted>
  <Deleted><Key>archives/test/seg_000001.ts</Key></Deleted>
</DeleteResult>`)
			return
		}
		// Missing object for Head / GetStream / DeleteObject
		if strings.HasSuffix(r.URL.Path, "/missing.ts") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>`)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	endpoint := strings.TrimPrefix(srv.URL, "http://")
	c, err := NewWithParams(endpoint, "access", "secret", "forsen-vods", "us-east-1", false)
	if err != nil {
		t.Fatalf("NewWithParams: %v", err)
	}

	ctx := context.Background()

	if _, err := c.Head(ctx, "missing.ts"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Head(missing.ts) err = %v, want ErrNotFound", err)
	}
	if _, _, err := c.GetStream(ctx, "missing.ts"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetStream(missing.ts) err = %v, want ErrNotFound", err)
	}
	if err := c.DeleteObject(ctx, "missing.ts"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteObject(missing.ts) err = %v, want ErrNotFound", err)
	}
	if exists, err := c.Exists(ctx, "missing.ts"); err != nil || exists {
		t.Fatalf("Exists(missing.ts) = (%v, %v), want (false, nil)", exists, err)
	}

	// Exercise DeletePrefix under -race including cancellation safety.
	deleted, err := c.DeletePrefix(ctx, "archives/test/")
	if err != nil {
		t.Fatalf("DeletePrefix: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("DeletePrefix deleted = %d, want 2", deleted)
	}
}

func TestPutStreamWithSizeAndGetStreamRange(t *testing.T) {
	const payload = "0123456789abcdefghijklmnopqrstuvwxyz"

	var (
		gotRangeHeader string
		gotPutBody     []byte
		gotPutCT       string
		gotMultipart   bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.Method {
		case http.MethodPost:
			// Initiate multipart upload (POST ?uploads=)
			if q.Has("uploads") {
				gotMultipart = true
				gotPutCT = r.Header.Get("Content-Type")
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>forsen-vods</Bucket>
  <Key>archives/a/clips/c1.mp4</Key>
  <UploadId>test-upload-id</UploadId>
</InitiateMultipartUploadResult>`)
				return
			}
			// Complete multipart upload (POST ?uploadId=...)
			if q.Get("uploadId") != "" {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>forsen-vods</Bucket>
  <Key>archives/a/clips/c1.mp4</Key>
  <ETag>"stream-etag"</ETag>
</CompleteMultipartUploadResult>`)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			gotPutBody = append(gotPutBody, body...)
			if ct := r.Header.Get("Content-Type"); ct != "" {
				gotPutCT = ct
			}
			w.Header().Set("ETag", `"part-etag"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodHead, http.MethodGet:
			if strings.HasSuffix(r.URL.Path, "/missing.mp4") {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				if r.Method != http.MethodHead {
					_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>`)
				}
				return
			}
			rng := r.Header.Get("Range")
			if rng != "" {
				gotRangeHeader = rng
			}
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("ETag", `"range-etag"`)
			w.Header().Set("Last-Modified", time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC).Format(http.TimeFormat))
			if rng == "bytes=4-11" {
				slice := payload[4:12]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 4-11/%d", len(payload)))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
				w.WriteHeader(http.StatusPartialContent)
				if r.Method == http.MethodGet {
					_, _ = io.WriteString(w, slice)
				}
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = io.WriteString(w, payload)
			}
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	endpoint := strings.TrimPrefix(srv.URL, "http://")
	c, err := NewWithParams(endpoint, "access", "secret", "forsen-vods", "us-east-1", false)
	if err != nil {
		t.Fatalf("NewWithParams: %v", err)
	}

	ctx := context.Background()

	// PutStreamWithSize with unknown size (-1) uses multipart streaming and returns exact uploaded byte count.
	uploaded, err := c.PutStreamWithSize(ctx, "archives/a/clips/c1.mp4", strings.NewReader(payload), -1, "video/mp4", "")
	if err != nil {
		t.Fatalf("PutStreamWithSize(-1): %v", err)
	}
	if uploaded != int64(len(payload)) {
		t.Fatalf("PutStreamWithSize(-1) size = %d, want %d", uploaded, len(payload))
	}
	if !gotMultipart {
		t.Fatal("expected size=-1 PutStreamWithSize to initiate multipart upload")
	}
	if !strings.Contains(string(gotPutBody), payload) {
		t.Fatalf("uploaded multipart body %q does not contain %q", string(gotPutBody), payload)
	}
	if gotPutCT != "video/mp4" {
		t.Fatalf("uploaded Content-Type = %q, want video/mp4", gotPutCT)
	}

	// PutStreamWithSize with known size also returns exact uploaded byte count.
	gotPutBody = nil
	uploadedKnown, err := c.PutStreamWithSize(ctx, "archives/a/clips/c2.mp4", strings.NewReader(payload), int64(len(payload)), "video/mp4", "")
	if err != nil {
		t.Fatalf("PutStreamWithSize(known): %v", err)
	}
	if uploadedKnown != int64(len(payload)) {
		t.Fatalf("PutStreamWithSize(known) size = %d, want %d", uploadedKnown, len(payload))
	}
	if !strings.Contains(string(gotPutBody), payload) {
		t.Fatalf("uploaded known-size body %q does not contain %q", string(gotPutBody), payload)
	}

	// GetStreamRange forwards Range header and streams only the requested slice.
	rc, info, err := c.GetStreamRange(ctx, "archives/a/clips/c1.mp4", 4, 11)
	if err != nil {
		t.Fatalf("GetStreamRange(4, 11): %v", err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read range body: %v", err)
	}
	if gotRangeHeader != "bytes=4-11" {
		t.Fatalf("Range header = %q, want bytes=4-11", gotRangeHeader)
	}
	if string(data) != payload[4:12] {
		t.Fatalf("range data = %q, want %q", string(data), payload[4:12])
	}
	if info.Size != int64(len(payload[4:12])) {
		t.Fatalf("range ObjectInfo.Size = %d, want %d", info.Size, len(payload[4:12]))
	}

	// Invalid range is rejected cleanly before hitting S3.
	if _, _, err := c.GetStreamRange(ctx, "archives/a/clips/c1.mp4", 10, 5); err == nil {
		t.Fatal("expected error for invalid inverted range [10, 5]")
	}

	// Missing object maps to ErrNotFound.
	if _, _, err := c.GetStreamRange(ctx, "missing.mp4", 0, 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetStreamRange(missing.mp4) err = %v, want ErrNotFound", err)
	}
}
