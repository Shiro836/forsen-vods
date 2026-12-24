package reaper

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/config"
)

func TestReaperSweepOrphanScratch(t *testing.T) {
	tmpRoot := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-45 * time.Minute)
	freshTime := now.Add(-5 * time.Minute)

	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot

	r := New(cfg, nil, nil, nil)
	r.now = func() time.Time { return now }

	makeScratchDir := func(rel string, dirTime, fileTime time.Time) string {
		t.Helper()
		full := filepath.Join(tmpRoot, rel)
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

	oldCut := makeScratchDir("cuts/clip-old", oldTime, oldTime)
	oldTranscode := makeScratchDir("transcode/job-old", oldTime, oldTime)
	oldThumb := makeScratchDir("thumbs/archive-old", oldTime, oldTime)
	oldStitch := makeScratchDir("stitch/job-old", oldTime, oldTime)
	oldLinks := makeScratchDir("links/scan-old", oldTime, oldTime)
	oldBench := makeScratchDir("bench/run-old", oldTime, oldTime)

	freshCut := makeScratchDir("cuts/clip-fresh", freshTime, freshTime)
	activeTranscode := makeScratchDir("transcode/job-active", oldTime, freshTime)
	staleBrowserProfile := makeScratchDir("twitchtracker/proc-99999999", oldTime, oldTime)
	liveBrowserProfile := makeScratchDir(fmt.Sprintf("twitchtracker/proc-%d", os.Getpid()), oldTime, oldTime)
	unmanaged := makeScratchDir("other/keep-me", oldTime, oldTime)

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
