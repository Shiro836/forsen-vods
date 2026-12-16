package transcode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type fakeWorkerStore struct {
	recordedCalls []uuid.UUID
	failedCalls   []struct {
		id  uuid.UUID
		msg string
	}
}

func (f *fakeWorkerStore) GetArchiveByID(context.Context, uuid.UUID) (*db.Archive, error) {
	return nil, db.ErrNotFound
}
func (f *fakeWorkerStore) ListChapters(context.Context, uuid.UUID) ([]db.ArchiveChapter, error) {
	return nil, nil
}
func (f *fakeWorkerStore) UpdateArchiveThumbs(context.Context, uuid.UUID, string) error { return nil }
func (f *fakeWorkerStore) MarkArchiveTranscoding(context.Context, uuid.UUID) error      { return nil }
func (f *fakeWorkerStore) PromoteAV1(context.Context, db.PromoteAV1Params) error        { return nil }

func (f *fakeWorkerStore) MarkArchiveRecordedForRetry(_ context.Context, id uuid.UUID) error {
	f.recordedCalls = append(f.recordedCalls, id)
	return nil
}

func (f *fakeWorkerStore) MarkArchiveFailed(_ context.Context, id uuid.UUID, errMsg string) error {
	f.failedCalls = append(f.failedCalls, struct {
		id  uuid.UUID
		msg string
	}{id: id, msg: errMsg})
	return nil
}

func TestClassifyTranscodeErrorSentinels(t *testing.T) {
	permanentCases := []struct {
		name string
		err  error
	}{
		{"ErrResolutionInvariant", fmt.Errorf("wrapped: %w", ErrResolutionInvariant)},
		{"ErrEmptySegmentIndex", fmt.Errorf("wrapped: %w", ErrEmptySegmentIndex)},
		{"ErrMissingInitKey", fmt.Errorf("wrapped: %w", ErrMissingInitKey)},
		{"ErrInvalidDuration", fmt.Errorf("wrapped: %w", ErrInvalidDuration)},
		{"ErrZeroChunks", fmt.Errorf("wrapped: %w", ErrZeroChunks)},
		{"ErrMissingSegmentIndexKey", fmt.Errorf("wrapped: %w", ErrMissingSegmentIndexKey)},
		{"db.ErrNotFound", fmt.Errorf("load: %w", db.ErrNotFound)},
		{"storage.ErrNotFound", fmt.Errorf("get: %w", storage.ErrNotFound)},
	}
	for _, tc := range permanentCases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyTranscodeError(tc.err)
			if !jobs.IsPermanent(got) {
				t.Fatalf("classifyTranscodeError(%s) = %T (%v), want permanent", tc.name, got, got)
			}
		})
	}

	transient := errors.New("temporary minio connection reset")
	got := classifyTranscodeError(transient)
	if jobs.IsPermanent(got) {
		t.Fatalf("expected transient error not to be classified permanent, got %v", got)
	}

	// Plain string matching without sentinel must NOT be classified permanent.
	fakeStringErr := errors.New("something mentions empty segment index in logs")
	if jobs.IsPermanent(classifyTranscodeError(fakeStringErr)) {
		t.Fatal("classifyTranscodeError must use errors.Is, not substring matching")
	}
}

func TestHandleTranscodeFailureRetryVsPermanent(t *testing.T) {
	archiveID := uuid.New()
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("transient error with retries remaining resets to recorded instead of failed", func(t *testing.T) {
		fs := &fakeWorkerStore{}
		w := &Worker{
			cfg:    config.Defaults(),
			store:  fs,
			logger: discardLog,
			attemptInfoFn: func(context.Context) (jobs.AttemptInfo, bool) {
				return jobs.AttemptInfo{Attempt: 1, MaxRetries: 3}, true
			},
		}

		err := w.handleTranscodeFailure(context.Background(), archiveID, errors.New("minio timeout"))
		if jobs.IsPermanent(err) {
			t.Fatalf("expected transient error, got permanent: %v", err)
		}
		if len(fs.recordedCalls) != 1 || fs.recordedCalls[0] != archiveID {
			t.Fatalf("expected MarkArchiveRecordedForRetry(%s), got %v", archiveID, fs.recordedCalls)
		}
		if len(fs.failedCalls) != 0 {
			t.Fatalf("expected NO MarkArchiveFailed call during transient retry, got %+v", fs.failedCalls)
		}
	})

	t.Run("transient error on final attempt marks archive failed", func(t *testing.T) {
		fs := &fakeWorkerStore{}
		w := &Worker{
			cfg:    config.Defaults(),
			store:  fs,
			logger: discardLog,
			attemptInfoFn: func(context.Context) (jobs.AttemptInfo, bool) {
				return jobs.AttemptInfo{Attempt: 3, MaxRetries: 3}, true
			},
		}

		err := w.handleTranscodeFailure(context.Background(), archiveID, errors.New("minio timeout"))
		if jobs.IsPermanent(err) {
			t.Fatalf("expected unwrapped transient error, got permanent: %v", err)
		}
		if len(fs.failedCalls) != 1 || fs.failedCalls[0].id != archiveID {
			t.Fatalf("expected MarkArchiveFailed(%s), got %+v", archiveID, fs.failedCalls)
		}
		if len(fs.recordedCalls) != 0 {
			t.Fatalf("expected NO MarkArchiveRecordedForRetry on final attempt, got %v", fs.recordedCalls)
		}
	})

	t.Run("permanent sentinel error marks archive failed immediately even with retries left", func(t *testing.T) {
		fs := &fakeWorkerStore{}
		w := &Worker{
			cfg:    config.Defaults(),
			store:  fs,
			logger: discardLog,
			attemptInfoFn: func(context.Context) (jobs.AttemptInfo, bool) {
				return jobs.AttemptInfo{Attempt: 1, MaxRetries: 3}, true
			},
		}

		err := w.handleTranscodeFailure(context.Background(), archiveID, fmt.Errorf("bad source: %w", ErrResolutionInvariant))
		if !jobs.IsPermanent(err) {
			t.Fatalf("expected permanent error, got %v", err)
		}
		if len(fs.failedCalls) != 1 || fs.failedCalls[0].id != archiveID {
			t.Fatalf("expected MarkArchiveFailed(%s), got %+v", archiveID, fs.failedCalls)
		}
		if len(fs.recordedCalls) != 0 {
			t.Fatalf("expected NO MarkArchiveRecordedForRetry on permanent error, got %v", fs.recordedCalls)
		}
	})

	t.Run("CLI mode without AttemptInfo in context marks archive failed", func(t *testing.T) {
		fs := &fakeWorkerStore{}
		w := &Worker{
			cfg:    config.Defaults(),
			store:  fs,
			logger: discardLog,
			attemptInfoFn: func(context.Context) (jobs.AttemptInfo, bool) {
				return jobs.AttemptInfo{}, false
			},
		}

		_ = w.handleTranscodeFailure(context.Background(), archiveID, errors.New("disk full"))
		if len(fs.failedCalls) != 1 {
			t.Fatalf("expected MarkArchiveFailed when AttemptInfo absent, got %+v", fs.failedCalls)
		}
		if len(fs.recordedCalls) != 0 {
			t.Fatalf("expected NO MarkArchiveRecordedForRetry when AttemptInfo absent, got %v", fs.recordedCalls)
		}
	})

	t.Run("context cancellation resets archive to recorded", func(t *testing.T) {
		fs := &fakeWorkerStore{}
		w := &Worker{
			cfg:    config.Defaults(),
			store:  fs,
			logger: discardLog,
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := w.handleTranscodeFailure(ctx, archiveID, context.Canceled)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if len(fs.recordedCalls) != 1 || len(fs.failedCalls) != 0 {
			t.Fatalf("expected reset to recorded on cancellation, got recorded=%v failed=%+v", fs.recordedCalls, fs.failedCalls)
		}
	})
}

func TestSelectPosterTimestampMS(t *testing.T) {
	cases := []struct {
		name       string
		durationMS int64
		wantMS     int64
	}{
		{"zero duration", 0, 0},
		{"very short 5s stream falls back to t=0", 5_000, 0},
		{"1m clip uses 10% (6s)", 60_000, 6_000},
		{"20m stream uses 10% (2m)", 20 * 60 * 1000, 2 * 60 * 1000},
		{"30m stream clamps to 5m floor to skip Starting Soon", 30 * 60 * 1000, 5 * 60 * 1000},
		{"1h stream uses 10% (6m)", 60 * 60 * 1000, 6 * 60 * 1000},
		{"6h stream clamps to 15m ceiling", 6 * 3600 * 1000, 15 * 60 * 1000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := selectPosterTimestampMS(tc.durationMS)
			if got != tc.wantMS {
				t.Fatalf("selectPosterTimestampMS(%d) = %d, want %d", tc.durationMS, got, tc.wantMS)
			}
		})
	}
}

func TestBuildPosterFFmpegArgs(t *testing.T) {
	gpuArgs := strings.Join(buildPosterFFmpegArgs("/tmp/seg_000000.ts", "/tmp/poster.webp", 1, 1500), " ")
	for _, want := range []string{
		"-hwaccel cuda -hwaccel_device 1",
		"-skip_frame nokey",
		"-i /tmp/seg_000000.ts",
		"-ss 1.500",
		"-vf scale=640:360:force_original_aspect_ratio=decrease,pad=640:360:(ow-iw)/2:(oh-ih)/2",
		"-c:v libwebp -q:v 82 -frames:v 1 -update 1 /tmp/poster.webp",
	} {
		if !strings.Contains(gpuArgs, want) {
			t.Errorf("buildPosterFFmpegArgs(gpu=1) missing %q in: %s", want, gpuArgs)
		}
	}

	cpuArgs := strings.Join(buildPosterFFmpegArgs("/tmp/poster_in.mp4", "/tmp/poster.webp", -1, 0), " ")
	if strings.Contains(cpuArgs, "-hwaccel") {
		t.Errorf("buildPosterFFmpegArgs(gpu=-1) must omit -hwaccel: %s", cpuArgs)
	}
	if strings.Contains(cpuArgs, "-ss") {
		t.Errorf("buildPosterFFmpegArgs(leadMS=0) must omit -ss: %s", cpuArgs)
	}
}
