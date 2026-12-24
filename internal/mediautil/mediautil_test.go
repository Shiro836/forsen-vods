package mediautil

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSetEnvVar(t *testing.T) {
	t.Run("replaces existing and deduplicates", func(t *testing.T) {
		orig := []string{"PATH=/usr/bin", "CUDA_VISIBLE_DEVICES=0", "HOME=/root", "CUDA_VISIBLE_DEVICES=2"}
		origCopy := slices.Clone(orig)

		updated := SetEnvVar(orig, "CUDA_VISIBLE_DEVICES", "1")
		want := []string{"PATH=/usr/bin", "CUDA_VISIBLE_DEVICES=1", "HOME=/root"}
		if !slices.Equal(updated, want) {
			t.Fatalf("SetEnvVar replace = %v, want %v", updated, want)
		}
		if !slices.Equal(orig, origCopy) {
			t.Fatalf("SetEnvVar mutated input slice: got %v, want %v", orig, origCopy)
		}
	})

	t.Run("appends when absent", func(t *testing.T) {
		added := SetEnvVar([]string{"PATH=/usr/bin"}, "CUDA_VISIBLE_DEVICES", "0")
		want := []string{"PATH=/usr/bin", "CUDA_VISIBLE_DEVICES=0"}
		if !slices.Equal(added, want) {
			t.Fatalf("SetEnvVar append = %v, want %v", added, want)
		}
	})
}

func TestFormatSecondsArg(t *testing.T) {
	cases := []struct {
		ms   int64
		want string
	}{
		{0, "0.000"},
		{125, "0.125"},
		{2500, "2.500"},
		{3661999, "3661.999"},
	}
	for _, tc := range cases {
		if got := FormatSecondsArg(tc.ms); got != tc.want {
			t.Errorf("FormatSecondsArg(%d) = %q, want %q", tc.ms, got, tc.want)
		}
	}
}

func TestTruncateError(t *testing.T) {
	if got := TruncateError("short", 10); got != "short" {
		t.Errorf("TruncateError short = %q, want short", got)
	}
	if got := TruncateError("exact", 5); got != "exact" {
		t.Errorf("TruncateError exact = %q, want exact", got)
	}
	if got := TruncateError("longer error message", 6); got != "longer" {
		t.Errorf("TruncateError long = %q, want longer", got)
	}
	if got := TruncateError("unchanged", 0); got != "unchanged" {
		t.Errorf("TruncateError maxLen=0 = %q, want unchanged", got)
	}
	if got := TruncateError("unchanged", -1); got != "unchanged" {
		t.Errorf("TruncateError maxLen=-1 = %q, want unchanged", got)
	}
}

func TestTailBuffer(t *testing.T) {
	t.Run("keeps only last limit bytes across multiple writes", func(t *testing.T) {
		tb := &tailBuffer{limit: 8}
		_, _ = tb.Write([]byte("12345"))
		_, _ = tb.Write([]byte("67890"))
		if got := tb.String(); got != "34567890" {
			t.Fatalf("tailBuffer = %q, want %q", got, "34567890")
		}
	})

	t.Run("single write larger than limit", func(t *testing.T) {
		tb := &tailBuffer{limit: 4}
		_, _ = tb.Write([]byte("abcdefghij"))
		if got := tb.String(); got != "ghij" {
			t.Fatalf("tailBuffer = %q, want %q", got, "ghij")
		}
	})

	t.Run("non-positive limit discards", func(t *testing.T) {
		tb := &tailBuffer{limit: 0}
		n, err := tb.Write([]byte("abc"))
		if err != nil || n != 3 || tb.String() != "" {
			t.Fatalf("tailBuffer limit=0 got n=%d err=%v str=%q", n, err, tb.String())
		}
	})
}

func writeFakeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("write fake script %s: %v", name, err)
	}
	return p
}

func TestRunFFmpegEnvMergeAndBoundedStderr(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CUDA_VISIBLE_DEVICES", "0")

	t.Run("merges env without duplicate keys", func(t *testing.T) {
		outFile := filepath.Join(dir, "env.txt")
		bin := writeFakeScript(t, dir, "fake-ffmpeg-ok", fmt.Sprintf(`env | grep '^CUDA_VISIBLE_DEVICES=' > %q`, outFile))

		if err := RunFFmpeg(context.Background(), bin, nil, "CUDA_VISIBLE_DEVICES=1"); err != nil {
			t.Fatalf("RunFFmpeg failed: %v", err)
		}
		data, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatalf("read env output: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) != 1 || lines[0] != "CUDA_VISIBLE_DEVICES=1" {
			t.Fatalf("expected single CUDA_VISIBLE_DEVICES=1 line, got %q", lines)
		}
	})

	t.Run("bounds stderr tail on failure", func(t *testing.T) {
		// Emit >10 KiB to stderr ending with a known marker.
		bin := writeFakeScript(t, dir, "fake-ffmpeg-fail", `
i=0
while [ "$i" -lt 200 ]; do
  printf '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ\n' >&2
  i=$((i + 1))
done
printf 'FINAL_STDERR_MARKER\n' >&2
exit 1
`)
		err := RunFFmpeg(context.Background(), bin, []string{"-version"})
		if err == nil {
			t.Fatal("expected error from failing ffmpeg stub")
		}
		msg := err.Error()
		if !strings.Contains(msg, "FINAL_STDERR_MARKER") {
			t.Fatalf("expected tail marker in error, got len=%d", len(msg))
		}
		if len(msg) > DefaultStderrLimit+256 {
			t.Fatalf("error exceeded bounded stderr tail: len=%d", len(msg))
		}
	})
}

func TestProbeVideoStreamAndVerifyMinHeight(t *testing.T) {
	dir := t.TempDir()
	dummyMedia := filepath.Join(dir, "clip.mp4")

	t.Run("parses 1080p60 stream info", func(t *testing.T) {
		ffprobe := writeFakeScript(t, dir, "ffprobe-1080p", `cat <<'EOF'
{
  "streams": [{
    "codec_name": "AV1",
    "width": 1920,
    "height": 1080,
    "pix_fmt": "yuv420p",
    "r_frame_rate": "60000/1001",
    "avg_frame_rate": "60/1",
    "duration": "12.500"
  }],
  "format": {
    "duration": "12.750"
  }
}
EOF
`)
		info, err := ProbeVideoStream(context.Background(), ffprobe, dummyMedia)
		if err != nil {
			t.Fatalf("ProbeVideoStream failed: %v", err)
		}
		if info.Width != 1920 || info.Height != 1080 {
			t.Errorf("resolution = %dx%d, want 1920x1080", info.Width, info.Height)
		}
		if info.Codec != "av1" || info.PixFmt != "yuv420p" {
			t.Errorf("codec/pixfmt = (%q, %q), want (av1, yuv420p)", info.Codec, info.PixFmt)
		}
		if math.Abs(info.FPS-59.94005994) > 0.01 {
			t.Errorf("FPS = %v, want ~59.94", info.FPS)
		}
		if math.Abs(info.DurationSec-12.75) > 0.001 {
			t.Errorf("DurationSec = %v, want 12.75", info.DurationSec)
		}

		if err := VerifyMinHeight(context.Background(), ffprobe, dummyMedia, 1080); err != nil {
			t.Fatalf("VerifyMinHeight(1080) unexpected error: %v", err)
		}
	})

	t.Run("rejects height below minimum", func(t *testing.T) {
		ffprobe := writeFakeScript(t, dir, "ffprobe-720p", `cat <<'EOF'
{"streams":[{"codec_name":"h264","width":1280,"height":720,"pix_fmt":"yuv420p","r_frame_rate":"60/1"}],"format":{"duration":"5.0"}}
EOF
`)
		err := VerifyMinHeight(context.Background(), ffprobe, dummyMedia, 1080)
		if err == nil || !strings.Contains(err.Error(), "1280x720") {
			t.Fatalf("expected >=1080p invariant error, got %v", err)
		}
	})

	t.Run("errors on missing video stream or invalid json or empty path", func(t *testing.T) {
		ffprobeEmpty := writeFakeScript(t, dir, "ffprobe-empty", `echo '{"streams":[]}'`)
		if _, err := ProbeVideoStream(context.Background(), ffprobeEmpty, dummyMedia); err == nil {
			t.Fatal("expected error for missing video stream")
		}

		ffprobeBad := writeFakeScript(t, dir, "ffprobe-bad", `echo '{not-json'`)
		if _, err := ProbeVideoStream(context.Background(), ffprobeBad, dummyMedia); err == nil {
			t.Fatal("expected error for invalid JSON")
		}

		if _, err := ProbeVideoStream(context.Background(), ffprobeEmpty, "  "); err == nil {
			t.Fatal("expected error for blank file path")
		}
	})
}

func TestWriteConcatList(t *testing.T) {
	dir := t.TempDir()
	seg1 := filepath.Join(dir, "seg 000000.ts")
	seg2 := filepath.Join(dir, "seg'quote and space.ts")
	listPath := filepath.Join(dir, "list.txt")

	if err := WriteConcatList(listPath, nil); err == nil {
		t.Fatal("expected error for empty file list")
	}

	if err := WriteConcatList(listPath, []string{seg1, seg2}); err != nil {
		t.Fatalf("WriteConcatList failed: %v", err)
	}

	data, err := os.ReadFile(listPath)
	if err != nil {
		t.Fatalf("read concat list: %v", err)
	}
	abs1, _ := filepath.Abs(seg1)
	abs2, _ := filepath.Abs(seg2)
	want := fmt.Sprintf("file '%s'\nfile '%s'\n", abs1, strings.ReplaceAll(abs2, "'", `'\''`))
	if string(data) != want {
		t.Fatalf("concat list mismatch:\ngot:\n%s\nwant:\n%s", string(data), want)
	}
}

func TestWriteConcatListWithDurations(t *testing.T) {
	dir := t.TempDir()
	seg1 := filepath.Join(dir, "chunk_000.mp4")
	seg2 := filepath.Join(dir, "chunk_001.mp4")
	listPath := filepath.Join(dir, "list_dur.txt")

	if err := WriteConcatListWithDurations(listPath, []string{seg1}, []float64{10.0, 20.0}); err == nil {
		t.Fatal("expected error on mismatched lengths")
	}

	if err := WriteConcatListWithDurations(listPath, []string{seg1, seg2}, []float64{90.0, 89.983333}); err != nil {
		t.Fatalf("WriteConcatListWithDurations failed: %v", err)
	}

	data, err := os.ReadFile(listPath)
	if err != nil {
		t.Fatalf("read concat list: %v", err)
	}
	abs1, _ := filepath.Abs(seg1)
	abs2, _ := filepath.Abs(seg2)
	want := fmt.Sprintf("file '%s'\nduration 90.000000\nfile '%s'\nduration 89.983333\n", abs1, abs2)
	if string(data) != want {
		t.Fatalf("concat list with durations mismatch:\ngot:\n%s\nwant:\n%s", string(data), want)
	}
}

func TestConcatFilesBinary(t *testing.T) {
	dir := t.TempDir()

	if err := ConcatFilesBinary(filepath.Join(dir, "empty.mp4")); err == nil {
		t.Fatal("expected error for zero source files")
	}

	partA := []byte{0x00, 0x00, 0x00, 0x18, 'f', 't', 'y', 'p'}
	partB := bytes.Repeat([]byte{0xAB, 0xCD, 0xEF}, 100_000) // >256 KiB to exercise multi-buffer copy
	partC := []byte("tail-bytes")

	pA := filepath.Join(dir, "init.mp4")
	pB := filepath.Join(dir, "seg_000.m4s")
	pC := filepath.Join(dir, "seg_001.m4s")
	dst := filepath.Join(dir, "combined.mp4")

	for p, data := range map[string][]byte{pA: partA, pB: partB, pC: partC} {
		if err := os.WriteFile(p, data, 0o640); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	if err := ConcatFilesBinary(dst, pA, pB, pC); err != nil {
		t.Fatalf("ConcatFilesBinary failed: %v", err)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read combined file: %v", err)
	}
	var want bytes.Buffer
	want.Write(partA)
	want.Write(partB)
	want.Write(partC)
	if !bytes.Equal(got, want.Bytes()) {
		t.Fatalf("combined bytes mismatch: got %d bytes, want %d bytes", len(got), want.Len())
	}

	// Missing source must return error and delete partial dstPath.
	brokenDst := filepath.Join(dir, "broken.mp4")
	if err := ConcatFilesBinary(brokenDst, pA, filepath.Join(dir, "missing.m4s")); err == nil {
		t.Fatal("expected error when source file is missing")
	}
	if _, err := os.Stat(brokenDst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected partial output %q to be removed, stat err=%v", brokenDst, err)
	}
}

func TestWriteLocalHLSPlaylist(t *testing.T) {
	dir := t.TempDir()

	if err := WriteLocalHLSPlaylist(filepath.Join(dir, "empty.m3u8"), false, nil); err == nil {
		t.Fatal("expected error for empty segments")
	}

	t.Run("MPEG-TS playlist", func(t *testing.T) {
		out := filepath.Join(dir, "ts.m3u8")
		segs := []PlaylistSegment{
			{DurationSec: 2.0, LocalName: "seg_000000.ts"},
			{DurationSec: 3.25, LocalName: "seg_000001.ts", Discontinuity: true},
		}
		if err := WriteLocalHLSPlaylist(out, false, segs); err != nil {
			t.Fatalf("WriteLocalHLSPlaylist TS failed: %v", err)
		}
		gotBytes, err := os.ReadFile(out)
		if err != nil {
			t.Fatalf("read ts.m3u8: %v", err)
		}
		want := strings.Join([]string{
			"#EXTM3U",
			"#EXT-X-VERSION:3",
			"#EXT-X-TARGETDURATION:4",
			"#EXT-X-MEDIA-SEQUENCE:0",
			"#EXT-X-PLAYLIST-TYPE:VOD",
			"#EXTINF:2.000,",
			"seg_000000.ts",
			"#EXT-X-DISCONTINUITY",
			"#EXTINF:3.250,",
			"seg_000001.ts",
			"#EXT-X-ENDLIST",
			"",
		}, "\n")
		if string(gotBytes) != want {
			t.Fatalf("TS playlist mismatch:\ngot:\n%s\nwant:\n%s", string(gotBytes), want)
		}
	})

	t.Run("fMP4 playlist with default and custom init maps", func(t *testing.T) {
		out := filepath.Join(dir, "fmp4.m3u8")
		segs := []PlaylistSegment{
			{DurationSec: 4.0, LocalName: "seg_000000.m4s"},
			{DurationSec: 4.0, LocalName: "seg_000001.m4s", InitName: "init.mp4"},
			{DurationSec: 2.5, LocalName: "seg_000002.m4s", InitName: "init_2.mp4", Discontinuity: true},
		}
		if err := WriteLocalHLSPlaylist(out, true, segs); err != nil {
			t.Fatalf("WriteLocalHLSPlaylist fMP4 failed: %v", err)
		}
		gotBytes, err := os.ReadFile(out)
		if err != nil {
			t.Fatalf("read fmp4.m3u8: %v", err)
		}
		want := strings.Join([]string{
			"#EXTM3U",
			"#EXT-X-VERSION:7",
			"#EXT-X-TARGETDURATION:4",
			"#EXT-X-MEDIA-SEQUENCE:0",
			"#EXT-X-PLAYLIST-TYPE:VOD",
			`#EXT-X-MAP:URI="init.mp4"`,
			"#EXTINF:4.000,",
			"seg_000000.m4s",
			"#EXTINF:4.000,",
			"seg_000001.m4s",
			"#EXT-X-DISCONTINUITY",
			`#EXT-X-MAP:URI="init_2.mp4"`,
			"#EXTINF:2.500,",
			"seg_000002.m4s",
			"#EXT-X-ENDLIST",
			"",
		}, "\n")
		if string(gotBytes) != want {
			t.Fatalf("fMP4 playlist mismatch:\ngot:\n%s\nwant:\n%s", string(gotBytes), want)
		}
	})
}

func TestRunPool(t *testing.T) {
	t.Run("empty slice returns nil", func(t *testing.T) {
		called := false
		err := RunPool(context.Background(), []int{}, 4, func(_ context.Context, _ int) error {
			called = true
			return nil
		})
		if err != nil || called {
			t.Fatalf("RunPool empty got err=%v called=%v", err, called)
		}
	})

	t.Run("enforces concurrency bound and visits all items", func(t *testing.T) {
		const (
			total      = 40
			maxWorkers = 4
		)
		items := make([]int, total)
		for i := range items {
			items[i] = i
		}

		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
			mu          sync.Mutex
			seen        = make(map[int]bool, total)
		)

		err := RunPool(context.Background(), items, maxWorkers, func(_ context.Context, item int) error {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			inFlight.Add(-1)

			mu.Lock()
			seen[item] = true
			mu.Unlock()
			return nil
		})
		if err != nil {
			t.Fatalf("RunPool failed: %v", err)
		}
		if len(seen) != total {
			t.Fatalf("processed %d items, want %d", len(seen), total)
		}
		if gotMax := maxInFlight.Load(); gotMax > maxWorkers {
			t.Fatalf("max concurrent workers = %d, exceeded bound %d", gotMax, maxWorkers)
		}
	})

	t.Run("cancels context on first error", func(t *testing.T) {
		sentinel := errors.New("boom")
		items := make([]int, 50)
		for i := range items {
			items[i] = i
		}

		var observedCancel atomic.Bool
		var started atomic.Int32

		err := RunPool(context.Background(), items, 4, func(ctx context.Context, item int) error {
			started.Add(1)
			if item == 2 {
				return sentinel
			}
			select {
			case <-ctx.Done():
				observedCancel.Store(true)
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
				return nil
			}
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("RunPool err = %v, want %v", err, sentinel)
		}
		if !observedCancel.Load() {
			t.Fatal("expected sibling workers to observe context cancellation")
		}
		if started.Load() >= int32(len(items)) {
			t.Fatalf("expected pool to stop scheduling remaining items, started=%d", started.Load())
		}
	})
}

type fakeDownloader struct {
	mu      sync.Mutex
	fetched map[string]string
	failKey string
}

func (f *fakeDownloader) GetFile(ctx context.Context, key, dstPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key == f.failKey {
		return fmt.Errorf("download failed for %s", key)
	}
	f.mu.Lock()
	f.fetched[key] = dstPath
	f.mu.Unlock()
	return nil
}

func TestDownloadFiles(t *testing.T) {
	t.Run("empty tasks succeeds without calling downloader", func(t *testing.T) {
		if err := DownloadFiles(context.Background(), nil, nil, 4); err != nil {
			t.Fatalf("unexpected error for empty tasks: %v", err)
		}
	})

	t.Run("nil downloader rejected for non-empty tasks", func(t *testing.T) {
		err := DownloadFiles(context.Background(), nil, []DownloadTask{{Key: "a", DstPath: "/tmp/a"}}, 2)
		if err == nil {
			t.Fatal("expected error for nil downloader")
		}
	})

	t.Run("downloads all tasks concurrently", func(t *testing.T) {
		dl := &fakeDownloader{fetched: make(map[string]string)}
		tasks := []DownloadTask{
			{Key: "k1", DstPath: "/tmp/1"},
			{Key: "k2", DstPath: "/tmp/2"},
			{Key: "k3", DstPath: "/tmp/3"},
		}
		if err := DownloadFiles(context.Background(), dl, tasks, 2); err != nil {
			t.Fatalf("DownloadFiles failed: %v", err)
		}
		if len(dl.fetched) != 3 || dl.fetched["k2"] != "/tmp/2" {
			t.Fatalf("unexpected fetched map: %+v", dl.fetched)
		}
	})

	t.Run("propagates download error", func(t *testing.T) {
		dl := &fakeDownloader{fetched: make(map[string]string), failKey: "k2"}
		tasks := []DownloadTask{
			{Key: "k1", DstPath: "/tmp/1"},
			{Key: "k2", DstPath: "/tmp/2"},
			{Key: "k3", DstPath: "/tmp/3"},
		}
		err := DownloadFiles(context.Background(), dl, tasks, 2)
		if err == nil || !strings.Contains(err.Error(), "k2") {
			t.Fatalf("expected error for k2, got %v", err)
		}
	})
}
