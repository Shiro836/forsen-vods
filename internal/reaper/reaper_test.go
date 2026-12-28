package reaper

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type fakeDB struct {
	expiredClips     []db.Clip
	listExpiredErr   error
	deleteClipErr    map[uuid.UUID]error
	deletedClips     []uuid.UUID
	listExpiredCalls atomic.Int64

	failedClips      []db.Clip
	listFailedErr    error
	clearFilePathErr map[uuid.UUID]error
	clearedFilePaths []uuid.UUID

	h264Eligible     []db.Archive
	listH264Err      error
	listH264Calls    int
	markH264Err      map[uuid.UUID]error
	markedH264       []uuid.UUID
	lastH264Ret      time.Duration
	lastExpiredNow   time.Time
	onListExpired    func()
	onListFailed     func()
	onListH264       func()
}

func (f *fakeDB) ListExpiredClips(_ context.Context, now time.Time) ([]db.Clip, error) {
	f.listExpiredCalls.Add(1)
	f.lastExpiredNow = now
	if f.onListExpired != nil {
		f.onListExpired()
	}
	if f.listExpiredErr != nil {
		return nil, f.listExpiredErr
	}
	return f.expiredClips, nil
}

func (f *fakeDB) DeleteClip(_ context.Context, id uuid.UUID) error {
	if err := f.deleteClipErr[id]; err != nil {
		return err
	}
	f.deletedClips = append(f.deletedClips, id)
	return nil
}

func (f *fakeDB) ListFailedClipsWithFilePath(_ context.Context) ([]db.Clip, error) {
	if f.onListFailed != nil {
		f.onListFailed()
	}
	if f.listFailedErr != nil {
		return nil, f.listFailedErr
	}
	return f.failedClips, nil
}

func (f *fakeDB) ClearClipFilePath(_ context.Context, id uuid.UUID) error {
	if err := f.clearFilePathErr[id]; err != nil {
		return err
	}
	f.clearedFilePaths = append(f.clearedFilePaths, id)
	return nil
}

func (f *fakeDB) ListH264EligibleForCleanup(_ context.Context, retention time.Duration) ([]db.Archive, error) {
	f.listH264Calls++
	f.lastH264Ret = retention
	if f.onListH264 != nil {
		f.onListH264()
	}
	if f.listH264Err != nil {
		return nil, f.listH264Err
	}
	return f.h264Eligible, nil
}

func (f *fakeDB) MarkH264Deleted(_ context.Context, id uuid.UUID) error {
	if err := f.markH264Err[id]; err != nil {
		return err
	}
	f.markedH264 = append(f.markedH264, id)
	return nil
}

type fakeStore struct {
	deletedKeys     []string
	deleteObjErr    map[string]error
	heads           map[string]storage.ObjectInfo
	headErr         map[string]error
	deletedPrefixes []string
	deletePrefixCnt map[string]int
	deletePrefixErr map[string]error
}

func (f *fakeStore) DeleteObject(_ context.Context, key string) error {
	if err := f.deleteObjErr[key]; err != nil {
		return err
	}
	f.deletedKeys = append(f.deletedKeys, key)
	return nil
}

func (f *fakeStore) Head(_ context.Context, key string) (storage.ObjectInfo, error) {
	if err := f.headErr[key]; err != nil {
		return storage.ObjectInfo{}, err
	}
	info, ok := f.heads[key]
	if !ok {
		return storage.ObjectInfo{}, storage.ErrNotFound
	}
	return info, nil
}

func (f *fakeStore) DeletePrefix(_ context.Context, prefix string) (int, error) {
	if err := f.deletePrefixErr[prefix]; err != nil {
		return f.deletePrefixCnt[prefix], err
	}
	f.deletedPrefixes = append(f.deletedPrefixes, prefix)
	return f.deletePrefixCnt[prefix], nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func makeScratchDir(t *testing.T, root, rel string, dirTime, fileTime time.Time) string {
	t.Helper()
	full := filepath.Join(root, rel)
	if err := os.MkdirAll(full, 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	f := filepath.Join(full, "data.bin")
	if err := os.WriteFile(f, []byte("scratch"), 0o640); err != nil {
		t.Fatalf("write %s: %v", f, err)
	}
	if err := os.Chtimes(f, fileTime, fileTime); err != nil {
		t.Fatalf("chtimes file %s: %v", f, err)
	}
	if err := os.Chtimes(full, dirTime, dirTime); err != nil {
		t.Fatalf("chtimes dir %s: %v", full, err)
	}
	return full
}

func TestReaperSweepOrphanScratch(t *testing.T) {
	tmpRoot := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-45 * time.Minute)
	freshTime := now.Add(-5 * time.Minute)

	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot

	r := New(cfg, nil, nil, nil)
	r.now = func() time.Time { return now }

	oldCut := makeScratchDir(t, tmpRoot, "cuts/clip-old", oldTime, oldTime)
	oldTranscode := makeScratchDir(t, tmpRoot, "transcode/job-old", oldTime, oldTime)
	oldThumb := makeScratchDir(t, tmpRoot, "thumbs/archive-old", oldTime, oldTime)
	oldStitch := makeScratchDir(t, tmpRoot, "stitch/job-old", oldTime, oldTime)
	oldLinks := makeScratchDir(t, tmpRoot, "links/scan-old", oldTime, oldTime)
	oldBench := makeScratchDir(t, tmpRoot, "bench/run-old", oldTime, oldTime)

	freshCut := makeScratchDir(t, tmpRoot, "cuts/clip-fresh", freshTime, freshTime)
	activeTranscode := makeScratchDir(t, tmpRoot, "transcode/job-active", oldTime, freshTime)
	staleBrowserProfile := makeScratchDir(t, tmpRoot, "twitchtracker/proc-99999999", oldTime, oldTime)
	liveBrowserProfile := makeScratchDir(t, tmpRoot, fmt.Sprintf("twitchtracker/proc-%d", os.Getpid()), oldTime, oldTime)
	unmanaged := makeScratchDir(t, tmpRoot, "other/keep-me", oldTime, oldTime)

	removed, err := r.SweepOrphanScratch(30 * time.Minute)
	if err != nil {
		t.Fatalf("SweepOrphanScratch failed: %v", err)
	}
	if removed != 6 {
		t.Fatalf("SweepOrphanScratch removed = %d, want 6", removed)
	}

	assertRemoved := func(path string) {
		t.Helper()
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %q to be removed, stat err=%v", path, err)
		}
	}
	assertExists := func(path string) {
		t.Helper()
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected %q to still exist, stat err=%v", path, err)
		}
	}

	assertRemoved(oldCut)
	assertRemoved(oldTranscode)
	assertRemoved(oldThumb)
	assertRemoved(oldStitch)
	assertRemoved(oldLinks)
	assertRemoved(oldBench)
	assertExists(freshCut)
	assertExists(activeTranscode)
	assertExists(staleBrowserProfile)
	assertExists(liveBrowserProfile)
	assertExists(unmanaged)

	startupRemoved, err := r.CleanAllScratchOnStartup()
	if err != nil {
		t.Fatalf("CleanAllScratchOnStartup failed: %v", err)
	}
	if startupRemoved != 3 {
		t.Fatalf("CleanAllScratchOnStartup removed = %d, want 3", startupRemoved)
	}

	assertRemoved(freshCut)
	assertRemoved(activeTranscode)
	assertRemoved(staleBrowserProfile)
	assertExists(liveBrowserProfile)
	assertExists(unmanaged)
}

func TestReaperCleanAllScratchOnStartupMissingAndUnsafeDirs(t *testing.T) {
	emptyRoot := t.TempDir()
	cfg := config.Defaults()
	cfg.TmpDir = emptyRoot
	r := New(cfg, nil, nil, discardLogger())

	removed, err := r.CleanAllScratchOnStartup()
	if err != nil {
		t.Fatalf("CleanAllScratchOnStartup on empty dir failed: %v", err)
	}
	if removed != 0 {
		t.Fatalf("removed = %d, want 0", removed)
	}

	// Non-proc and unparseable entries inside twitchtracker should be removed.
	badName := makeScratchDir(t, emptyRoot, "twitchtracker/proc-notanumber", time.Now(), time.Now())
	otherEntry := makeScratchDir(t, emptyRoot, "twitchtracker/stale-profile", time.Now(), time.Now())
	removed, err = r.CleanAllScratchOnStartup()
	if err != nil {
		t.Fatalf("CleanAllScratchOnStartup failed: %v", err)
	}
	if removed != 2 {
		t.Fatalf("removed = %d, want 2", removed)
	}
	for _, p := range []string{badName, otherEntry} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %q to be removed, err=%v", p, err)
		}
	}

	for _, badDir := range []string{"", "/", "relative/tmp"} {
		badCfg := config.Defaults()
		badCfg.TmpDir = badDir
		badR := New(badCfg, nil, nil, discardLogger())
		if _, err := badR.cleanStaleBrowserProfiles(); err != nil {
			t.Fatalf("cleanStaleBrowserProfiles(%q) unexpected err: %v", badDir, err)
		}
		if _, err := badR.CleanAllScratchOnStartup(); err == nil {
			t.Fatalf("expected CleanAllScratchOnStartup(%q) error", badDir)
		}
	}
}

func TestReaperRefusesUnsafeTmpDir(t *testing.T) {
	for _, badDir := range []string{"", "/", "relative/tmp"} {
		cfg := config.Defaults()
		cfg.TmpDir = badDir
		r := New(cfg, nil, nil, nil)
		if _, err := r.SweepOrphanScratch(30 * time.Minute); err == nil {
			t.Fatalf("expected SweepOrphanScratch to refuse unsafe TmpDir %q", badDir)
		}
	}
}

func TestReaperReapOnceExpiredClipsAndFailedClips(t *testing.T) {
	tmpRoot := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	okClipID := uuid.New()
	notFoundClipID := uuid.New()
	emptyPathClipID := uuid.New()
	storeErrClipID := uuid.New()
	dbErrClipID := uuid.New()

	failedOKID := uuid.New()
	failedNotFoundID := uuid.New()
	failedDBNotFoundID := uuid.New()
	failedStoreErrID := uuid.New()
	failedDBErrID := uuid.New()

	fdb := &fakeDB{
		expiredClips: []db.Clip{
			{ID: okClipID, FilePath: "clips/ok.mp4"},
			{ID: notFoundClipID, FilePath: "clips/missing.mp4"},
			{ID: emptyPathClipID, FilePath: "   "},
			{ID: storeErrClipID, FilePath: "clips/store-err.mp4"},
			{ID: dbErrClipID, FilePath: "clips/db-err.mp4"},
		},
		deleteClipErr: map[uuid.UUID]error{
			dbErrClipID: errors.New("db delete failed"),
		},
		failedClips: []db.Clip{
			{ID: failedOKID, FilePath: "clips/failed-ok.mp4"},
			{ID: failedNotFoundID, FilePath: "clips/failed-missing.mp4"},
			{ID: failedDBNotFoundID, FilePath: "clips/failed-db-missing.mp4"},
			{ID: failedStoreErrID, FilePath: "clips/failed-store-err.mp4"},
			{ID: failedDBErrID, FilePath: "clips/failed-db-err.mp4"},
		},
		clearFilePathErr: map[uuid.UUID]error{
			failedDBNotFoundID: db.ErrNotFound,
			failedDBErrID:      errors.New("db clear failed"),
		},
	}

	fstore := &fakeStore{
		deleteObjErr: map[string]error{
			"clips/missing.mp4":          storage.ErrNotFound,
			"clips/store-err.mp4":        errors.New("minio unavailable"),
			"clips/failed-missing.mp4":   storage.ErrNotFound,
			"clips/failed-store-err.mp4": errors.New("minio timeout"),
		},
	}

	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot
	cfg.DeleteH264AfterAV1 = false

	r := New(cfg, fdb, fstore, discardLogger())
	r.now = func() time.Time { return now }

	stats, err := r.ReapOnce(context.Background())
	if err == nil {
		t.Fatal("expected aggregated error from store/db failures")
	}
	if stats.ExpiredClipsDeleted != 3 {
		t.Fatalf("ExpiredClipsDeleted = %d, want 3", stats.ExpiredClipsDeleted)
	}
	if stats.FailedClipsCleaned != 3 {
		t.Fatalf("FailedClipsCleaned = %d, want 3", stats.FailedClipsCleaned)
	}
	if fdb.listH264Calls != 0 {
		t.Fatalf("expected H264 cleanup to be skipped when DeleteH264AfterAV1=false, got %d calls", fdb.listH264Calls)
	}
	if !fdb.lastExpiredNow.Equal(now.UTC()) {
		t.Fatalf("lastExpiredNow = %v, want %v", fdb.lastExpiredNow, now.UTC())
	}

	// Ensure store-error clip was NOT deleted from DB.
	for _, id := range fdb.deletedClips {
		if id == storeErrClipID {
			t.Fatalf("clip %s should not have been deleted from DB after store error", storeErrClipID)
		}
	}
	// Ensure failed store-error clip did NOT clear file path.
	for _, id := range fdb.clearedFilePaths {
		if id == failedStoreErrID {
			t.Fatalf("failed clip %s should not have cleared file path after store error", failedStoreErrID)
		}
	}
}

func TestReaperReapEligibleH264(t *testing.T) {
	tmpRoot := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	promoted := now.Add(-48 * time.Hour)

	readyID := uuid.New()
	notReadyID := uuid.New()
	missingKeysID := uuid.New()
	nonAV1IdxID := uuid.New()
	headPlaylistErrID := uuid.New()
	headIdxZeroID := uuid.New()
	deletePrefixErrID := uuid.New()
	markErrID := uuid.New()

	fdb := &fakeDB{
		h264Eligible: []db.Archive{
			{
				ID:              readyID,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", readyID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/av1/segments.json.gz", readyID),
				AV1PromotedAt:   &promoted,
			},
			{
				ID:              notReadyID,
				Status:          db.StatusTranscoding,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", notReadyID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/av1/segments.json.gz", notReadyID),
			},
			{
				ID:          missingKeysID,
				Status:      db.StatusReady,
				ActiveCodec: db.CodecAV1,
			},
			{
				ID:              nonAV1IdxID,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", nonAV1IdxID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/h264/segments.json.gz", nonAV1IdxID),
			},
			{
				ID:              headPlaylistErrID,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", headPlaylistErrID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/av1/segments.json.gz", headPlaylistErrID),
			},
			{
				ID:              headIdxZeroID,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", headIdxZeroID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/av1/segments.json.gz", headIdxZeroID),
			},
			{
				ID:              deletePrefixErrID,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", deletePrefixErrID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/av1/segments.json.gz", deletePrefixErrID),
			},
			{
				ID:              markErrID,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				HLSAV1Key:       fmt.Sprintf("archives/%s/av1/index.m3u8", markErrID),
				SegmentIndexKey: fmt.Sprintf("archives/%s/av1/segments.json.gz", markErrID),
			},
		},
		markH264Err: map[uuid.UUID]error{
			markErrID: errors.New("db mark failed"),
		},
	}

	okHead := storage.ObjectInfo{Size: 1024}
	fstore := &fakeStore{
		heads: map[string]storage.ObjectInfo{
			fmt.Sprintf("archives/%s/av1/index.m3u8", readyID):               okHead,
			fmt.Sprintf("archives/%s/av1/segments.json.gz", readyID):         okHead,
			fmt.Sprintf("archives/%s/av1/index.m3u8", headIdxZeroID):         okHead,
			fmt.Sprintf("archives/%s/av1/segments.json.gz", headIdxZeroID):   {Size: 0},
			fmt.Sprintf("archives/%s/av1/index.m3u8", deletePrefixErrID):     okHead,
			fmt.Sprintf("archives/%s/av1/segments.json.gz", deletePrefixErrID): okHead,
			fmt.Sprintf("archives/%s/av1/index.m3u8", markErrID):             okHead,
			fmt.Sprintf("archives/%s/av1/segments.json.gz", markErrID):       okHead,
		},
		headErr: map[string]error{
			fmt.Sprintf("archives/%s/av1/index.m3u8", headPlaylistErrID): errors.New("head failed"),
		},
		deletePrefixCnt: map[string]int{
			fmt.Sprintf("archives/%s/h264/", readyID):           42,
			fmt.Sprintf("archives/%s/h264/", deletePrefixErrID): 5,
			fmt.Sprintf("archives/%s/h264/", markErrID):         10,
		},
		deletePrefixErr: map[string]error{
			fmt.Sprintf("archives/%s/h264/", deletePrefixErrID): errors.New("prefix delete failed"),
		},
	}

	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot
	cfg.DeleteH264AfterAV1 = true

	r := New(cfg, fdb, fstore, discardLogger())
	r.now = func() time.Time { return now }

	stats, err := r.ReapOnce(context.Background())
	if err == nil {
		t.Fatal("expected aggregated error from delete prefix and mark failures")
	}
	if fdb.lastH264Ret != cfg.H264Retention() {
		t.Fatalf("retention = %v, want %v", fdb.lastH264Ret, cfg.H264Retention())
	}
	if stats.H264ArchivesCleaned != 1 {
		t.Fatalf("H264ArchivesCleaned = %d, want 1", stats.H264ArchivesCleaned)
	}
	if stats.H264ObjectsDeleted != 42 {
		t.Fatalf("H264ObjectsDeleted = %d, want 42", stats.H264ObjectsDeleted)
	}
	if len(fdb.markedH264) != 1 || fdb.markedH264[0] != readyID {
		t.Fatalf("markedH264 = %v, want [%s]", fdb.markedH264, readyID)
	}
}

func TestReaperListErrorsAndCancel(t *testing.T) {
	tmpRoot := t.TempDir()
	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot
	cfg.DeleteH264AfterAV1 = true

	fdb := &fakeDB{
		listExpiredErr: errors.New("list expired boom"),
		listFailedErr:  errors.New("list failed boom"),
		listH264Err:    errors.New("list h264 boom"),
	}
	r := New(cfg, fdb, &fakeStore{}, discardLogger())

	stats, err := r.ReapOnce(context.Background())
	if err == nil {
		t.Fatal("expected errors from list methods")
	}
	if stats != (ReapStats{}) {
		t.Fatalf("expected zero stats, got %+v", stats)
	}

	// Verify context cancellation inside loops.
	ctx, cancel := context.WithCancel(context.Background())
	cancelDB := &fakeDB{
		expiredClips: []db.Clip{{ID: uuid.New(), FilePath: "clips/a.mp4"}},
		failedClips:  []db.Clip{{ID: uuid.New(), FilePath: "clips/b.mp4"}},
		h264Eligible: []db.Archive{{ID: uuid.New(), Status: db.StatusReady, ActiveCodec: db.CodecAV1}},
		onListExpired: func() {
			cancel()
		},
	}
	rCancel := New(cfg, cancelDB, &fakeStore{}, discardLogger())
	if _, err := rCancel.ReapOnce(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestReaperRunImmediatePassAndCancel(t *testing.T) {
	tmpRoot := t.TempDir()
	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot
	cfg.DeleteH264AfterAV1 = false

	oldTime := time.Now().Add(-2 * time.Hour)
	stale := makeScratchDir(t, tmpRoot, "ingest/old-run", oldTime, oldTime)

	fdb := &fakeDB{}
	r := New(cfg, fdb, &fakeStore{}, discardLogger())
	r.interval = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx)
	}()

	// Wait briefly for the initial pass, then cancel.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fdb.listExpiredCalls.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit after context cancel")
	}

	if fdb.listExpiredCalls.Load() == 0 {
		t.Fatal("expected Run to execute immediate ReapOnce pass")
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale ingest scratch dir to be removed, err=%v", err)
	}
}
