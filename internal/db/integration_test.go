package db_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
)

func openIntegrationStore(t *testing.T) *db.Store {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}
	ctx := context.Background()
	store, err := db.Open(ctx, dsn, 1, 4)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(store.Close)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("store.Migrate: %v", err)
	}
	return store
}

func TestPostgresIntegration_SchemaLinksShiftClipsAndDAG(t *testing.T) {
	store := openIntegrationStore(t)
	ctx := context.Background()

	// 1. Create an archive, promote to AV1, test av1_promoted_at & title update.
	started := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	ended := started.Add(time.Hour)
	arch, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:          db.SourceVODBackfill,
		Status:          db.StatusRecorded,
		ActiveCodec:     db.CodecH264,
		Title:           "Integration Test Stream",
		Width:           1920,
		Height:          1080,
		FPS:             60,
		StartedAt:       started,
		EndedAt:         &ended,
		DurationMS:      3_600_000,
		HLSH264Key:      "archives/test/h264/playlist.m3u8",
		SegmentIndexKey: "archives/test/h264/segments.json",
	})
	if err != nil {
		t.Fatalf("CreateArchive: %v", err)
	}
	t.Cleanup(func() {
		_ = store.DeleteArchive(context.Background(), arch.ID)
	})

	if err := store.UpdateArchiveTitle(ctx, arch.ID, "Updated Integration Stream"); err != nil {
		t.Fatalf("UpdateArchiveTitle: %v", err)
	}
	if err := store.PromoteAV1(ctx, db.PromoteAV1Params{
		ArchiveID:         arch.ID,
		HLSAV1Key:         "archives/" + arch.ID.String() + "/av1/playlist.m3u8",
		SegmentIndexKey:   "archives/" + arch.ID.String() + "/av1/segments.json",
		ArchivedSizeBytes: 123456,
	}); err != nil {
		t.Fatalf("PromoteAV1: %v", err)
	}
	reloaded, err := store.GetArchiveByID(ctx, arch.ID)
	if err != nil {
		t.Fatalf("GetArchiveByID: %v", err)
	}
	if reloaded.Title != "Updated Integration Stream" || reloaded.AV1PromotedAt == nil {
		t.Fatalf("unexpected reloaded archive: title=%q av1_promoted_at=%v", reloaded.Title, reloaded.AV1PromotedAt)
	}

	// 2. ReplaceAutoArchiveLinks preserves existing UUID & created_at while leaving manual links untouched.
	manualLink, err := store.CreateArchiveLink(ctx, db.ArchiveLink{
		ArchiveID: arch.ID,
		Kind:      db.LinkKindCustom,
		Source:    db.LinkSourceManual,
		Title:     "Manual Highlight",
		StartMS:   50_000,
		EndMS:     90_000,
		WatchedMS: 40_000,
		CreatedBy: "mod1",
	})
	if err != nil {
		t.Fatalf("CreateArchiveLink manual: %v", err)
	}
	if err := store.ReplaceAutoArchiveLinks(ctx, arch.ID, []db.ArchiveLink{
		{
			Kind:        db.LinkKindYouTube,
			YouTubeID:   "dQw4w9WgXcQ",
			URL:         "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			Title:       "First Title",
			ChannelName: "TestChannel",
			StartMS:     100_000,
			EndMS:       160_000,
			WatchedMS:   60_000,
		},
		{
			Kind:      db.LinkKindYouTube,
			YouTubeID: "obsolete123",
			URL:       "https://www.youtube.com/watch?v=obsolete123",
			Title:     "Obsolete",
			StartMS:   300_000,
			EndMS:     330_000,
			WatchedMS: 30_000,
		},
	}); err != nil {
		t.Fatalf("ReplaceAutoArchiveLinks #1: %v", err)
	}
	initialLinks, err := store.ListArchiveLinks(ctx, arch.ID)
	if err != nil || len(initialLinks) != 3 {
		t.Fatalf("ListArchiveLinks #1 = (%d, %v), want 3", len(initialLinks), err)
	}
	var preservedID uuid.UUID
	var preservedCreatedAt time.Time
	for _, l := range initialLinks {
		if l.YouTubeID == "dQw4w9WgXcQ" {
			preservedID = l.ID
			preservedCreatedAt = l.CreatedAt
		}
	}
	if preservedID == uuid.Nil {
		t.Fatal("missing dQw4w9WgXcQ after first replace")
	}

	if err := store.ReplaceAutoArchiveLinks(ctx, arch.ID, []db.ArchiveLink{
		{
			Kind:        db.LinkKindYouTube,
			YouTubeID:   "dQw4w9WgXcQ",
			URL:         "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			Title:       "Updated Title",
			ChannelName: "TestChannel",
			StartMS:     105_000,
			EndMS:       170_000,
			WatchedMS:   65_000,
		},
	}); err != nil {
		t.Fatalf("ReplaceAutoArchiveLinks #2: %v", err)
	}
	afterLinks, err := store.ListArchiveLinks(ctx, arch.ID)
	if err != nil || len(afterLinks) != 2 {
		t.Fatalf("ListArchiveLinks #2 = (%d, %v), want 2", len(afterLinks), err)
	}
	var foundManual, foundPreserved bool
	for _, l := range afterLinks {
		if l.ID == manualLink.ID {
			foundManual = true
		}
		if l.YouTubeID == "dQw4w9WgXcQ" {
			foundPreserved = true
			if l.ID != preservedID {
				t.Fatalf("ReplaceAutoArchiveLinks regenerated UUID: got %s, want %s", l.ID, preservedID)
			}
			if !l.CreatedAt.Equal(preservedCreatedAt) {
				t.Fatalf("ReplaceAutoArchiveLinks altered created_at: got %v, want %v", l.CreatedAt, preservedCreatedAt)
			}
			if l.Title != "Updated Title" {
				t.Fatalf("expected updated title, got %q", l.Title)
			}
		}
	}
	if !foundManual || !foundPreserved {
		t.Fatalf("foundManual=%v foundPreserved=%v", foundManual, foundPreserved)
	}

	// Search by pasted YouTube URL finds the link.
	feed, err := store.ListLinksFeed(ctx, db.LinkFilter{
		Query:     "https://youtu.be/dQw4w9WgXcQ?t=10",
		ArchiveID: &arch.ID,
	})
	if err != nil || feed.TotalCount != 1 {
		t.Fatalf("ListLinksFeed URL query = (%v, %v), want 1 match", feed, err)
	}

	// 3. ShiftArchiveTimelineOffsets across prefix + middle gap shifts chapters, samples, and links.
	if _, err := store.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{
		ArchiveID: arch.ID, OffsetMS: 0, DurationMS: 100_000, GameName: "Just Chatting", Title: "Intro",
	}); err != nil {
		t.Fatalf("InsertChapter 0: %v", err)
	}
	if _, err := store.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{
		ArchiveID: arch.ID, OffsetMS: 200_000, DurationMS: 100_000, GameName: "Minecraft", Title: "Runs",
	}); err != nil {
		t.Fatalf("InsertChapter 200k: %v", err)
	}
	if err := store.InsertViewerSample(ctx, db.ViewerSample{ArchiveID: arch.ID, OffsetMS: 50_000, ViewerCount: 10000}); err != nil {
		t.Fatalf("InsertViewerSample 50k: %v", err)
	}
	if err := store.InsertViewerSample(ctx, db.ViewerSample{ArchiveID: arch.ID, OffsetMS: 250_000, ViewerCount: 20000}); err != nil {
		t.Fatalf("InsertViewerSample 250k: %v", err)
	}

	peak, avg, err := store.GetViewerSampleStats(ctx, arch.ID)
	if err != nil || peak != 20000 || avg != 15000 {
		t.Fatalf("GetViewerSampleStats = (%d, %d, %v), want (20000, 15000, nil)", peak, avg, err)
	}

	if err := store.ShiftArchiveTimelineOffsets(ctx, arch.ID, []db.OffsetShift{
		{PreStitchOffsetMS: 0, DeltaMS: 10_000},
		{PreStitchOffsetMS: 150_000, DeltaMS: 25_000},
	}); err != nil {
		t.Fatalf("ShiftArchiveTimelineOffsets: %v", err)
	}

	chs, _ := store.ListChapters(ctx, arch.ID)
	if len(chs) != 2 || chs[0].OffsetMS != 10_000 || chs[1].OffsetMS != 235_000 {
		t.Fatalf("shifted chapters = %+v, want offsets 10000 and 235000", chs)
	}
	samples, _ := store.ListViewerSamples(ctx, arch.ID)
	if len(samples) != 2 || samples[0].OffsetMS != 60_000 || samples[1].OffsetMS != 285_000 {
		t.Fatalf("shifted samples = %+v, want offsets 60000 and 285000", samples)
	}
	shiftedLink, err := store.GetArchiveLinkByID(ctx, preservedID)
	if err != nil {
		t.Fatalf("GetArchiveLinkByID: %v", err)
	}
	// Original [105_000, 170_000]: start < 150k (+10k -> 115k), end >= 150k (+35k -> 205k)
	if shiftedLink.StartMS != 115_000 || shiftedLink.EndMS != 205_000 {
		t.Fatalf("shifted link = [%d, %d], want [115000, 205000]", shiftedLink.StartMS, shiftedLink.EndMS)
	}

	// 4. Clips + DAG jobs atomic creation, listing, and stats.
	clip, err := store.CreateClipWithJob(ctx, db.CreateClipWithJobParams{
		ArchiveID:      arch.ID,
		CreatedBy:      "baj1",
		StartMS:        10_000,
		EndMS:          40_000,
		Format:         db.ClipModeCopy,
		ExpiresAt:      time.Now().UTC().Add(24 * time.Hour),
		JobType:        jobs.TypeCutClipCopy,
		JobLabel:       "Cut clip test",
		Priority:       10,
		MaxRetries:     2,
		TimeoutSeconds: 300,
	})
	if err != nil {
		t.Fatalf("CreateClipWithJob: %v", err)
	}
	if clip.JobID == nil {
		t.Fatal("CreateClipWithJob did not populate clip.JobID")
	}
	t.Cleanup(func() {
		if clip.JobID != nil {
			_, _ = store.Pool().Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, *clip.JobID)
		}
	})

	activeCount, err := store.CountActiveClipsByUser(ctx, "baj1")
	if err != nil || activeCount < 1 {
		t.Fatalf("CountActiveClipsByUser = (%d, %v), want >= 1", activeCount, err)
	}
	archClips, err := store.ListClipsByArchive(ctx, arch.ID, 10)
	if err != nil || len(archClips) != 1 || archClips[0].ID != clip.ID {
		t.Fatalf("ListClipsByArchive = (%+v, %v)", archClips, err)
	}
	recentClips, err := store.ListRecentClips(ctx, 10)
	if err != nil || len(recentClips) == 0 {
		t.Fatalf("ListRecentClips = (%d, %v)", len(recentClips), err)
	}

	// 5. PGRepo fencing, ListBatchSummaries, cascading fail/cancel, and ReapStale.
	repo := jobs.NewPGRepo(store.Pool())
	b := jobs.NewBatch("pg-integration-dag").WithArchiveID(arch.ID).WithCreatedBy("tester")
	h1 := b.Add(jobs.TypeReconcileVOD, "step1", nil).WithRetries(1).WithTimeout(60)
	h2 := b.Add(jobs.TypeStitchGaps, "step2", nil).After(h1)
	b.Add(jobs.TypeTranscodeAV1, "step3", nil).After(h2)

	batch, createdJobs, err := repo.EnqueueBatchDedupTx(ctx, b.Params(), []string{jobs.TypeReconcileVOD})
	if err != nil {
		t.Fatalf("EnqueueBatchDedupTx: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Pool().Exec(context.Background(), `DELETE FROM job_batches WHERE id = $1`, batch.ID)
	})

	if _, _, err := repo.EnqueueBatchDedupTx(ctx, b.Params(), []string{jobs.TypeReconcileVOD}); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
		t.Fatalf("duplicate EnqueueBatchDedupTx err = %v, want ErrBatchAlreadyActive", err)
	}

	summaries, err := repo.ListBatchSummaries(ctx, 5)
	if err != nil || len(summaries) == 0 {
		t.Fatalf("ListBatchSummaries = (%d, %v)", len(summaries), err)
	}

	claimed, err := repo.Claim(ctx, "itest:io:1", []string{jobs.TypeReconcileVOD})
	if err != nil || claimed == nil || claimed.ID != createdJobs[0].ID {
		t.Fatalf("Claim = (%v, %v), want %s", claimed, err, createdJobs[0].ID)
	}

	// Fencing check: wrong worker fails with ErrLeaseLost.
	if err := repo.Heartbeat(ctx, claimed.ID, "wrong:io:1", claimed.Attempts, nil); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("Heartbeat wrong worker = %v, want ErrLeaseLost", err)
	}

	// Cascading failure marks step2 and step3 failed in one tx.
	cascaded, err := repo.Fail(ctx, claimed.ID, "itest:io:1", claimed.Attempts, jobs.ErrClassPermanent, "fatal")
	if err != nil || len(cascaded) != 2 {
		t.Fatalf("Fail cascaded = (%d, %v), want 2", len(cascaded), err)
	}

	// ReapStale check on expired lease.
	staleJob, err := repo.CreateJob(ctx, &jobs.CreateJobParams{JobType: jobs.TypeImportChat, MaxRetries: 2, TimeoutSeconds: 60}, nil)
	if err != nil {
		t.Fatalf("CreateJob stale: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Pool().Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, staleJob.ID)
	})
	claimedStale, err := repo.Claim(ctx, "itest:io:2", []string{jobs.TypeImportChat})
	if err != nil || claimedStale == nil {
		t.Fatalf("Claim stale = (%v, %v)", claimedStale, err)
	}
	if _, err := store.Pool().Exec(ctx, `UPDATE jobs SET lease_expires_at = NOW() - interval '10 seconds' WHERE id = $1`, staleJob.ID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	reaped, err := repo.ReapStale(ctx)
	if err != nil || reaped < 1 {
		t.Fatalf("ReapStale = (%d, %v), want >= 1", reaped, err)
	}
	afterReap, err := repo.GetJob(ctx, staleJob.ID)
	if err != nil || afterReap.Status != jobs.StatusPending {
		t.Fatalf("after ReapStale: status=%v err=%v, want pending", afterReap, err)
	}
}
