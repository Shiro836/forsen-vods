package transcode

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func TestBundleTokenSignVerify(t *testing.T) {
	secret := "test-secret-123"
	id := uuid.New()
	now := time.Unix(1_700_000_000, 0).UTC()

	tok, err := SignBundleToken(secret, id, now.Add(time.Hour))
	if err != nil {
		t.Fatalf("SignBundleToken: %v", err)
	}
	if err := VerifyBundleToken(secret, tok, id, now); err != nil {
		t.Fatalf("VerifyBundleToken valid: %v", err)
	}
	if err := VerifyBundleToken(secret, tok, uuid.New(), now); !errors.Is(err, ErrBundleTokenInvalid) {
		t.Fatalf("expected invalid for wrong archive, got %v", err)
	}
	if err := VerifyBundleToken("wrong-secret", tok, id, now); !errors.Is(err, ErrBundleTokenInvalid) {
		t.Fatalf("expected invalid for wrong secret, got %v", err)
	}
	if err := VerifyBundleToken(secret, tok, id, now.Add(2*time.Hour)); !errors.Is(err, ErrBundleTokenExpired) {
		t.Fatalf("expected expired, got %v", err)
	}
	if err := VerifyBundleToken(secret, "malformed", id, now); !errors.Is(err, ErrBundleTokenInvalid) {
		t.Fatalf("expected invalid for malformed token, got %v", err)
	}
}

func TestParseNVENCSlotsFromNvidiaSMI(t *testing.T) {
	raw := "0, NVIDIA GeForce RTX 4090\n1, NVIDIA GeForce RTX 4060 Ti\n2, NVIDIA L4\n3, NVIDIA GeForce RTX 5090\n"
	slots, names, err := ParseNVENCSlotsFromNvidiaSMI(raw)
	if err != nil {
		t.Fatalf("ParseNVENCSlotsFromNvidiaSMI: %v", err)
	}
	wantSlots := []int{0, 0, 0, 0, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3}
	if !reflect.DeepEqual(slots, wantSlots) {
		t.Fatalf("slots = %v, want %v", slots, wantSlots)
	}
	if len(names) != 4 || names[2] != "NVIDIA L4" {
		t.Fatalf("unexpected names: %v", names)
	}
}

type fakeBundleDB struct {
	mu          sync.Mutex
	archives    map[uuid.UUID]*db.Archive
	thumbsKey   string
	promoted    *db.PromoteAV1Params
	h264Deleted bool
}

func (f *fakeBundleDB) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.archives[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *a
	return &cp, nil
}

func (f *fakeBundleDB) UpdateArchiveThumbs(_ context.Context, _ uuid.UUID, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.thumbsKey = key
	return nil
}

func (f *fakeBundleDB) PromoteAV1(_ context.Context, p db.PromoteAV1Params) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := p
	f.promoted = &cp
	return nil
}

func (f *fakeBundleDB) MarkH264Deleted(_ context.Context, _ uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.h264Deleted = true
	return nil
}

type fakeBundleStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	deleted []string
}

func newFakeBundleStore() *fakeBundleStore {
	return &fakeBundleStore{objects: map[string][]byte{}}
}

func (f *fakeBundleStore) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = bytes.Clone(data)
	return nil
}

func (f *fakeBundleStore) PutSegmentIndex(_ context.Context, key string, idx *mediautil.SegmentIndex) error {
	raw, err := mediautil.MarshalSegmentIndex(idx)
	if err != nil {
		return err
	}
	return f.PutBytes(context.Background(), key, raw, "application/json", "")
}

func (f *fakeBundleStore) Head(_ context.Context, key string) (storage.ObjectInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.objects[key]
	if !ok {
		return storage.ObjectInfo{}, storage.ErrNotFound
	}
	return storage.ObjectInfo{Key: key, Size: int64(len(b))}, nil
}

func (f *fakeBundleStore) DeletePrefix(_ context.Context, prefix string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, prefix)
	n := 0
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			delete(f.objects, k)
			n++
		}
	}
	return n, nil
}

func TestImportAV1BundleRoundTrip(t *testing.T) {
	id := uuid.New()
	outDir := t.TempDir()
	av1Dir := filepath.Join(outDir, "av1")
	thumbsDir := filepath.Join(outDir, "thumbs")
	if err := os.MkdirAll(av1Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(thumbsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	playlist := "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:4\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_000000.m4s\n#EXTINF:4.0,\nseg_000001.m4s\n#EXT-X-ENDLIST\n"
	mustWrite := func(p, content string) {
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(filepath.Join(av1Dir, "init.mp4"), "INITDATA")
	mustWrite(filepath.Join(av1Dir, "seg_000000.m4s"), "SEG0-BYTES")
	mustWrite(filepath.Join(av1Dir, "seg_000001.m4s"), "SEG1-BYTES-LONGER")
	mustWrite(filepath.Join(av1Dir, "playlist.m3u8"), playlist)
	// Include a forged segments.json to verify the importer ignores it and writes its own.
	mustWrite(filepath.Join(av1Dir, "segments.json"), `{"forged":true}`)
	mustWrite(filepath.Join(thumbsDir, "thumbs.vtt"), "WEBVTT\n\n")
	mustWrite(filepath.Join(thumbsDir, "poster.webp"), "RIFFWEBP")
	mustWrite(filepath.Join(thumbsDir, "sprite_000.webp"), "RIFFSPR0")

	var buf bytes.Buffer
	meta := RemoteBundleManifest{
		Version:         RemoteJobVersion,
		ArchiveID:       id.String(),
		TwitchVODID:     "123456",
		SourceSizeBytes: 999999,
		DurationMS:      8000,
		HasSprites:      true,
	}
	if err := WriteBundleTar(&buf, outDir, meta); err != nil {
		t.Fatalf("WriteBundleTar: %v", err)
	}

	bdb := &fakeBundleDB{
		archives: map[uuid.UUID]*db.Archive{
			id: {ID: id, Status: db.StatusFailed, ActiveCodec: db.CodecH264, Width: 1920, Height: 1080, FPS: 60, DurationMS: 8000},
		},
	}
	bstore := newFakeBundleStore()
	q1, err := storage.NewQuotaGuard(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}
	imp := NewBundleImporter(config.Defaults(), bdb, bstore, q1, slog.New(slog.NewTextHandler(io.Discard, nil)))
	verified := false
	imp.verifyFn = func(_ context.Context, _, pkgDir string, av1Index *mediautil.SegmentIndex, w, h int, expectedDurMS int64) error {
		verified = true
		if w != 1920 || h != 1080 || expectedDurMS != 8000 || len(av1Index.Segments) != 2 {
			t.Errorf("unexpected verify args: w=%d h=%d dur=%d segs=%d", w, h, expectedDurMS, len(av1Index.Segments))
		}
		for _, f := range []string{"init.mp4", "seg_000000.m4s", "seg_000001.m4s"} {
			if _, err := os.Stat(filepath.Join(pkgDir, f)); err != nil {
				t.Errorf("expected %s in verify dir: %v", f, err)
			}
		}
		return nil
	}

	res, err := imp.ImportAV1Bundle(context.Background(), id, bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("ImportAV1Bundle: %v", err)
	}
	if !verified {
		t.Fatal("verifyFn was not called")
	}
	if res.Segments != 2 || !res.HasSprites || res.SourceSizeBytes != 999999 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if bdb.promoted == nil || bdb.promoted.HLSAV1Key != "archives/"+id.String()+"/av1/playlist.m3u8" {
		t.Fatalf("unexpected promotion: %+v", bdb.promoted)
	}
	if !bdb.h264Deleted {
		t.Fatal("expected MarkH264Deleted when no H.264 key exists")
	}
	if bdb.thumbsKey != "archives/"+id.String()+"/thumbs/thumbs.vtt" {
		t.Fatalf("unexpected thumbs key: %q", bdb.thumbsKey)
	}
	rawIdx := string(bstore.objects["archives/"+id.String()+"/av1/segments.json"])
	if strings.Contains(rawIdx, "forged") || !strings.Contains(rawIdx, `"bytes":17`) {
		t.Fatalf("expected rebuilt segments.json with real sizes, got %s", rawIdx)
	}
}

func TestImportAV1BundleRejectsUnsafeEntries(t *testing.T) {
	id := uuid.New()
	cases := []struct {
		name string
		hdr  tar.Header
	}{
		{"traversal", tar.Header{Name: "../evil.txt", Typeflag: tar.TypeReg, Size: 2}},
		{"absolute", tar.Header{Name: "/etc/passwd", Typeflag: tar.TypeReg, Size: 2}},
		{"symlink", tar.Header{Name: "av1/init.mp4", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}},
		{"disallowed", tar.Header{Name: "av1/evil.exe", Typeflag: tar.TypeReg, Size: 2}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			tw := tar.NewWriter(&buf)
			h := tc.hdr
			if err := tw.WriteHeader(&h); err != nil {
				t.Fatal(err)
			}
			if h.Typeflag == tar.TypeReg {
				_, _ = tw.Write([]byte("hi"))
			}
			_ = tw.Close()

			bdb := &fakeBundleDB{
				archives: map[uuid.UUID]*db.Archive{
					id: {ID: id, Status: db.StatusFailed, ActiveCodec: db.CodecH264, Width: 1920, Height: 1080, FPS: 60},
				},
			}
			q2, err := storage.NewQuotaGuard(t.TempDir(), 1)
			if err != nil {
				t.Fatalf("NewQuotaGuard: %v", err)
			}
			imp := NewBundleImporter(config.Defaults(), bdb, newFakeBundleStore(), q2, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if _, err := imp.ImportAV1Bundle(context.Background(), id, bytes.NewReader(buf.Bytes())); !errors.Is(err, ErrInvalidPack) {
				t.Fatalf("expected ErrInvalidPack, got %v", err)
			}
		})
	}
}

func TestUploadBundleRetriesBusyLonger(t *testing.T) {
	outDir := t.TempDir()
	av1Dir := filepath.Join(outDir, "av1")
	if err := os.MkdirAll(av1Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(av1Dir, "init.mp4"), []byte("INIT"), 0o644); err != nil {
		t.Fatal(err)
	}

	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		calls++
		if calls <= 6 {
			w.Header().Set("Retry-After", "45")
			http.Error(w, "too many concurrent bundle uploads", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var waits []time.Duration
	fakeSleep := func(_ context.Context, d time.Duration) bool {
		waits = append(waits, d)
		return true
	}

	err := uploadBundleWithRetrySleep(
		context.Background(),
		srv.Client(),
		srv.URL,
		"tok",
		outDir,
		RemoteBundleManifest{Version: RemoteJobVersion, ArchiveID: uuid.NewString()},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		fakeSleep,
	)
	if err != nil {
		t.Fatalf("expected upload to succeed after 6 503s, got %v", err)
	}
	if calls != 7 || len(waits) != 6 {
		t.Fatalf("expected 7 calls and 6 sleeps, got calls=%d waits=%d", calls, len(waits))
	}
	for i, w := range waits {
		if w < 45*time.Second || w >= 47*time.Second {
			t.Fatalf("wait[%d] = %v, expected 45s..47s", i, w)
		}
	}
}
