package db_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

func createTestArchive(t *testing.T, store *db.Store, title string, started time.Time) *db.Archive {
	t.Helper()
	ctx := context.Background()
	ended := started.Add(6 * time.Hour)
	arch, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:          db.SourceVODBackfill,
		Status:          db.StatusRecorded,
		ActiveCodec:     db.CodecH264,
		Title:           title,
		Width:           1920,
		Height:          1080,
		FPS:             60,
		StartedAt:       started,
		EndedAt:         &ended,
		DurationMS:      6 * 3_600_000,
		SourceSizeBytes: 5_000_000,
		HLSH264Key:      "archives/test/h264/playlist.m3u8",
		SegmentIndexKey: "archives/test/h264/segments.json",
	})
	if err != nil {
		t.Fatalf("CreateArchive(%q): %v", title, err)
	}
	t.Cleanup(func() {
		_ = store.DeleteArchive(context.Background(), arch.ID)
	})
	return arch
}

func TestPostgres_TransactionsListenAndPoolStats(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	// Idempotent second Migrate call succeeds cleanly.
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	// 1. Rollback on error leaves zero rows committed.
	var rolledBackID uuid.UUID
	sentinel := errors.New("abort tx")
	err := dbtx.Execute(ctx, store, dbtx.ReadCommitted, func(txCtx context.Context) error {
		arch, err := store.CreateArchive(txCtx, db.CreateArchiveParams{
			Source:    db.SourceVODBackfill,
			Status:    db.StatusRecorded,
			Title:     "Will Rollback",
			Width:     1920,
			Height:    1080,
			FPS:       60,
			StartedAt: time.Now().UTC().Truncate(time.Second),
		})
		if err != nil {
			return err
		}
		rolledBackID = arch.ID
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("InTx err = %v, want sentinel", err)
	}
	if _, err := store.GetArchiveByID(ctx, rolledBackID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("rolled-back archive should not exist, got err=%v", err)
	}

	// 2. Rollback on panic does not commit partial work or leak connections.
	var panicID uuid.UUID
	func() {
		defer func() { _ = recover() }()
		_ = dbtx.Execute(ctx, store, dbtx.ReadCommitted, func(txCtx context.Context) error {
			arch, err := store.CreateArchive(txCtx, db.CreateArchiveParams{
				Source:    db.SourceVODBackfill,
				Status:    db.StatusRecorded,
				Title:     "Will Panic",
				Width:     1920,
				Height:    1080,
				FPS:       60,
				StartedAt: time.Now().UTC().Truncate(time.Second),
			})
			if err != nil {
				return err
			}
			panicID = arch.ID
			panic("boom inside tx")
		})
	}()
	if _, err := store.GetArchiveByID(ctx, panicID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("panicked archive should not exist, got err=%v", err)
	}

	// 3. Nested dbtx.Do reuses the outer tx and commits atomically across multiple Store calls.
	created, err := dbtx.Do(ctx, store, dbtx.ReadCommitted, func(txCtx context.Context) (*db.Archive, error) {
		arch, err := store.CreateArchive(txCtx, db.CreateArchiveParams{
			Source:    db.SourceVODBackfill,
			Status:    db.StatusRecorded,
			Title:     "Nested Initial",
			Width:     1920,
			Height:    1080,
			FPS:       60,
			StartedAt: time.Now().UTC().Truncate(time.Second),
		})
		if err != nil {
			return nil, err
		}
		err = dbtx.Execute(txCtx, store, dbtx.ReadCommitted, func(innerCtx context.Context) error {
			return store.UpdateArchiveTitle(innerCtx, arch.ID, "Nested Updated")
		})
		return arch, err
	})
	if err != nil {
		t.Fatalf("nested dbtx.Do: %v", err)
	}
	t.Cleanup(func() { _ = store.DeleteArchive(context.Background(), created.ID) })

	reloaded, err := store.GetArchiveByID(ctx, created.ID)
	if err != nil || reloaded.Title != "Nested Updated" {
		t.Fatalf("nested committed archive = (%+v, %v)", reloaded, err)
	}

	// 4. Listen rejects invalid channel names and receives real NOTIFY payloads.
	if err := store.Listen(ctx, "bad;channel", nil); err == nil {
		t.Fatal("Listen with invalid identifier expected error")
	}

	listenCtx, listenCancel := context.WithCancel(ctx)
	payloadCh := make(chan string, 1)
	listenErrCh := make(chan error, 1)
	go func() {
		listenErrCh <- store.Listen(listenCtx, "test_wakeup_chan", func(payload string) {
			select {
			case payloadCh <- payload:
			default:
			}
		})
	}()

	// Poll pg_notify briefly until listener attaches.
	deadline := time.Now().Add(3 * time.Second)
	var received string
	for received == "" && time.Now().Before(deadline) {
		_, _ = store.Exec(ctx, db.Psql.Select().Column("pg_notify(?, ?)", "test_wakeup_chan", "hello_pg"))
		select {
		case received = <-payloadCh:
		case <-time.After(50 * time.Millisecond):
		}
	}
	listenCancel()
	if err := <-listenErrCh; err != nil {
		t.Fatalf("Listen exited with error: %v", err)
	}
	if received != "hello_pg" {
		t.Fatalf("Listen payload = %q, want hello_pg", received)
	}

	// 5. PoolStats & DBPoolCollector emit live metrics without exposing pgxpool.
	st := store.PoolStats()
	if st.MaxConns <= 0 || st.AcquireCount == 0 {
		t.Fatalf("unexpected PoolStats: %+v", st)
	}
	col := metrics.NewDBPoolCollector(poolStatsFunc(func() metrics.PoolStats {
		s := store.PoolStats()
		return metrics.PoolStats{
			AcquiredConns:           s.AcquiredConns,
			IdleConns:               s.IdleConns,
			ConstructingConns:       s.ConstructingConns,
			TotalConns:              s.TotalConns,
			MaxConns:                s.MaxConns,
			AcquireCount:            s.AcquireCount,
			AcquireDuration:         s.AcquireDuration,
			EmptyAcquireCount:       s.EmptyAcquireCount,
			CanceledAcquireCount:    s.CanceledAcquireCount,
			NewConnsCount:           s.NewConnsCount,
			MaxLifetimeDestroyCount: s.MaxLifetimeDestroyCount,
			MaxIdleDestroyCount:     s.MaxIdleDestroyCount,
		}
	}))
	mCh := make(chan prometheus.Metric, 16)
	col.Collect(mCh)
	close(mCh)
	if len(mCh) != 12 {
		t.Fatalf("DBPoolCollector emitted %d metrics, want 12", len(mCh))
	}
}

type poolStatsFunc func() metrics.PoolStats

func (f poolStatsFunc) PoolStats() metrics.PoolStats { return f() }

func TestPostgres_ArchivesLifecycleAndCatalogQueries(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	t1 := time.Date(2026, 5, 1, 17, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 5, 2, 17, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 5, 3, 17, 0, 0, 0, time.UTC)

	a1 := createTestArchive(t, store, "Archive One", t1)
	a2 := createTestArchive(t, store, "Archive Two", t2)
	a3 := createTestArchive(t, store, "Archive Three", t3)

	// Lookups by stream/vod/external IDs and near start.
	streamID := "stream-" + uuid.NewString()[:8]
	vodID := "vod-" + uuid.NewString()[:8]
	extID := "ext-" + uuid.NewString()[:8]
	recStart := t3.Add(24 * time.Hour)
	recEnded := recStart.Add(2 * time.Hour)
	aLive, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		TwitchStreamID: &streamID,
		TwitchVODID:    &vodID,
		ExternalSource: "archive_org",
		ExternalID:     &extID,
		ExternalURL:    "https://archive.org/details/" + extID,
		Source:         db.SourceLive,
		Status:         db.StatusRecording,
		Title:          "Live Stream",
		Width:          1920,
		Height:         1080,
		FPS:            60,
		StartedAt:      recStart,
		EndedAt:        &recEnded,
	})
	if err != nil {
		t.Fatalf("CreateArchive live: %v", err)
	}
	t.Cleanup(func() { _ = store.DeleteArchive(context.Background(), aLive.ID) })

	if got, err := store.GetArchiveByStreamID(ctx, streamID); err != nil || got.ID != aLive.ID {
		t.Fatalf("GetArchiveByStreamID = (%v, %v)", got, err)
	}
	if got, err := store.GetArchiveByVODID(ctx, vodID); err != nil || got.ID != aLive.ID {
		t.Fatalf("GetArchiveByVODID = (%v, %v)", got, err)
	}
	if got, err := store.GetArchiveByExternalID(ctx, extID); err != nil || got.ID != aLive.ID {
		t.Fatalf("GetArchiveByExternalID = (%v, %v)", got, err)
	}
	if got, err := store.GetActiveRecording(ctx); err != nil || got.ID != aLive.ID {
		t.Fatalf("GetActiveRecording = (%v, %v)", got, err)
	}
	inWin, err := store.ListArchivesInTimeWindow(ctx, t2.Add(-time.Hour), t2.Add(time.Hour))
	if err != nil || len(inWin) != 1 || inWin[0].ID != a2.ID {
		t.Fatalf("ListArchivesInTimeWindow = (%+v, %v)", inWin, err)
	}

	// Adjacent navigation.
	prev, next, err := store.GetAdjacentArchives(ctx, a2.ID, a2.StartedAt)
	if err != nil || prev == nil || prev.ID != a1.ID || next == nil || next.ID != a3.ID {
		t.Fatalf("GetAdjacentArchives = (prev=%v, next=%v, err=%v)", prev, next, err)
	}

	// State transitions & updates.
	if err := store.UpdateArchiveProgress(ctx, aLive.ID, 120_000, 1024, 3); err != nil {
		t.Fatalf("UpdateArchiveProgress: %v", err)
	}
	if err := store.UpdateArchiveHLSKeys(ctx, aLive.ID, "archives/live/h264/playlist.m3u8", "archives/live/h264/segments.json"); err != nil {
		t.Fatalf("UpdateArchiveHLSKeys: %v", err)
	}
	if err := store.FinalizeRecording(ctx, db.FinalizeRecordingParams{
		ArchiveID:       aLive.ID,
		EndedAt:         aLive.StartedAt.Add(time.Hour),
		DurationMS:      3_600_000,
		SourceSizeBytes: 2_000_000,
		HLSH264Key:      "archives/live/h264/playlist.m3u8",
		SegmentIndexKey: "archives/live/h264/segments.json",
		ChatChunkCount:  5,
	}); err != nil {
		t.Fatalf("FinalizeRecording: %v", err)
	}
	if err := store.UpdateArchiveMetadata(ctx, aLive.ID, "Live Renamed", "archive_org", nil, "https://archive.org/updated", 1920, 1080, 60, aLive.StartedAt, []db.MutedSegment{{OffsetMS: 1000, DurationMS: 2000}}); err != nil {
		t.Fatalf("UpdateArchiveMetadata: %v", err)
	}
	if err := store.UpdateArchiveThumbs(ctx, aLive.ID, "archives/live/thumbs.vtt"); err != nil {
		t.Fatalf("UpdateArchiveThumbs: %v", err)
	}
	if err := store.UpdateArchiveEmoteManifest(ctx, aLive.ID, "archives/live/emotes.json", 6); err != nil {
		t.Fatalf("UpdateArchiveEmoteManifest: %v", err)
	}
	if err := store.UpdateArchiveVODLink(ctx, aLive.ID, "vod-new-"+uuid.NewString()[:8], nil); err != nil {
		t.Fatalf("UpdateArchiveVODLink: %v", err)
	}
	if err := store.UpdateArchiveAfterStitch(ctx, db.StitchArchiveUpdateParams{
		ArchiveID:       aLive.ID,
		StartedAt:       aLive.StartedAt,
		EndedAt:         aLive.StartedAt.Add(2 * time.Hour),
		DurationMS:      7_200_000,
		SourceSizeBytes: 3_000_000,
		ChatChunkCount:  7,
		HLSH264Key:      "archives/live/h264/playlist.m3u8",
		SegmentIndexKey: "archives/live/h264/segments.json",
	}); err != nil {
		t.Fatalf("UpdateArchiveAfterStitch: %v", err)
	}
	if err := store.SetArchiveAdWarning(ctx, aLive.ID, true); err != nil {
		t.Fatalf("SetArchiveAdWarning: %v", err)
	}
	if err := store.MarkArchiveImporting(ctx, aLive.ID); err != nil {
		t.Fatalf("MarkArchiveImporting: %v", err)
	}
	if err := store.MarkArchiveFailed(ctx, aLive.ID, "test failure"); err != nil {
		t.Fatalf("MarkArchiveFailed: %v", err)
	}
	if err := store.MarkArchiveRecordedForRetry(ctx, aLive.ID); err != nil {
		t.Fatalf("MarkArchiveRecordedForRetry: %v", err)
	}
	if err := store.MarkArchiveTranscoding(ctx, aLive.ID); err != nil {
		t.Fatalf("MarkArchiveTranscoding: %v", err)
	}
	pendingCount, err := store.CountPendingH264Archives(ctx)
	if err != nil || pendingCount < 1 {
		t.Fatalf("CountPendingH264Archives = (%d, %v)", pendingCount, err)
	}
	if err := store.PromoteAV1(ctx, db.PromoteAV1Params{
		ArchiveID:         aLive.ID,
		HLSAV1Key:         "archives/live/av1/playlist.m3u8",
		SegmentIndexKey:   "archives/live/av1/segments.json",
		ArchivedSizeBytes: 900_000,
	}); err != nil {
		t.Fatalf("PromoteAV1: %v", err)
	}
	if err := store.UpdateArchiveLinksScanStatus(ctx, aLive.ID, db.LinksScanWarning, "vision timeout"); err != nil {
		t.Fatalf("UpdateArchiveLinksScanStatus: %v", err)
	}
	warned, err := store.ListArchivesWithLinkWarnings(ctx, 10)
	if err != nil || len(warned) == 0 {
		t.Fatalf("ListArchivesWithLinkWarnings = (%d, %v)", len(warned), err)
	}
	// Eligibility with 0 retention includes newly promoted AV1 archive until MarkH264Deleted.
	eligible, err := store.ListH264EligibleForCleanup(ctx, 0)
	if err != nil || len(eligible) == 0 {
		t.Fatalf("ListH264EligibleForCleanup = (%d, %v)", len(eligible), err)
	}
	if err := store.MarkH264Deleted(ctx, aLive.ID); err != nil {
		t.Fatalf("MarkH264Deleted: %v", err)
	}

	// Chapters & games for filtering and game pickers.
	if _, err := store.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{
		ArchiveID: a2.ID, OffsetMS: 0, DurationMS: 600_000, GameID: "509658", GameName: "Just Chatting", Title: "Intro",
	}); err != nil {
		t.Fatalf("InsertChapter Just Chatting: %v", err)
	}
	if _, err := store.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{
		ArchiveID: a2.ID, OffsetMS: 600_000, DurationMS: 3_600_000, GameID: "27471", GameName: "Minecraft", Title: "Speedruns", BoxArtURL: "https://example.test/mc.jpg",
	}); err != nil {
		t.Fatalf("InsertChapter Minecraft: %v", err)
	}
	if _, err := store.CreateArchiveLink(ctx, db.ArchiveLink{
		ArchiveID: a2.ID, Kind: db.LinkKindYouTube, YouTubeID: "dQw4w9WgXcQ", URL: "https://youtu.be/dQw4w9WgXcQ", Title: "Song", StartMS: 10_000, EndMS: 50_000,
	}); err != nil {
		t.Fatalf("CreateArchiveLink: %v", err)
	}

	// ListArchives with combined filters and every sort mode.
	listRes, err := store.ListArchives(ctx, db.ArchiveFilter{
		Query:    "Speedruns",
		Game:     "minecraft",
		Duration: db.ArchiveDurationNormal,
		Sort:     db.ArchiveSortLinks,
		Dir:      db.SortDirDesc,
	})
	if err != nil || listRes.TotalCount != 1 || listRes.Items[0].ID != a2.ID || listRes.Items[0].LinkCount != 1 {
		t.Fatalf("ListArchives filtered = (%+v, %v)", listRes, err)
	}
	for _, sortKey := range []string{db.ArchiveSortDate, db.ArchiveSortDuration, db.ArchiveSortLinks, db.ArchiveSortTitle} {
		if _, err := store.ListArchives(ctx, db.ArchiveFilter{Sort: sortKey, Dir: db.SortDirAsc}); err != nil {
			t.Fatalf("ListArchives sort=%s failed: %v", sortKey, err)
		}
	}

	games, err := store.ListDistinctGames(ctx, "mine", 10)
	if err != nil || len(games) != 1 || games[0].GameName != "Minecraft" {
		t.Fatalf("ListDistinctGames = (%+v, %v)", games, err)
	}
	recentGames, err := store.ListRecentGames(ctx, 10)
	if err != nil || len(recentGames) == 0 || recentGames[0].GameName != "Minecraft" {
		t.Fatalf("ListRecentGames = (%+v, %v)", recentGames, err)
	}
	artURL, err := store.GetGameBoxArtURL(ctx, "MINECRAFT")
	if err != nil || artURL != "https://example.test/mc.jpg" {
		t.Fatalf("GetGameBoxArtURL = (%q, %v)", artURL, err)
	}
}

func TestPostgres_ChaptersLinksShiftAndBackfills(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	arch := createTestArchive(t, store, "Links & Shift Stream", time.Date(2026, 6, 10, 17, 0, 0, 0, time.UTC))

	// Games cache.
	if err := store.UpsertGame(ctx, db.Game{GameID: "g-1", Name: "Elden Ring", BoxArtURL: "https://example.test/er.jpg", IGDBID: "119133"}); err != nil {
		t.Fatalf("UpsertGame: %v", err)
	}
	if g, err := store.GetGame(ctx, "g-1"); err != nil || g.Name != "Elden Ring" {
		t.Fatalf("GetGame = (%+v, %v)", g, err)
	}

	// ReplaceAutoArchiveLinks preserves UUID, created_at, and yt_view_count while keeping manual untouched.
	manualLink, err := store.CreateArchiveLink(ctx, db.ArchiveLink{
		ArchiveID: arch.ID, Kind: db.LinkKindCustom, Source: db.LinkSourceManual, Title: "Manual", StartMS: 50_000, EndMS: 90_000, CreatedBy: "mod1",
	})
	if err != nil {
		t.Fatalf("CreateArchiveLink manual: %v", err)
	}
	if err := store.ReplaceAutoArchiveLinks(ctx, arch.ID, []db.ArchiveLink{
		{Kind: db.LinkKindYouTube, YouTubeID: "dQw4w9WgXcQ", URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", Title: "First", ChannelName: "ChanA", ChannelURL: "https://www.youtube.com/channel/UC1", StartMS: 100_000, EndMS: 160_000, WatchedMS: 60_000},
		{Kind: db.LinkKindYouTube, YouTubeID: "obsolete123", URL: "https://www.youtube.com/watch?v=obsolete123", Title: "Drop", StartMS: 300_000, EndMS: 330_000, WatchedMS: 30_000},
	}); err != nil {
		t.Fatalf("ReplaceAutoArchiveLinks #1: %v", err)
	}
	initialLinks, err := store.ListArchiveLinks(ctx, arch.ID)
	if err != nil || len(initialLinks) != 3 {
		t.Fatalf("ListArchiveLinks #1 = (%d, %v)", len(initialLinks), err)
	}
	var preserved db.ArchiveLink
	for _, l := range initialLinks {
		if l.YouTubeID == "dQw4w9WgXcQ" {
			preserved = l
		}
	}

	// Backfill views + avatars.
	if ids, err := store.ListYouTubeIDsMissingViews(ctx, false); err != nil || len(ids) == 0 {
		t.Fatalf("ListYouTubeIDsMissingViews = (%v, %v)", ids, err)
	}
	if n, err := store.UpdateLinkViewCounts(ctx, map[string]int64{"dQw4w9WgXcQ": 1_500_000_000}); err != nil || n != 1 {
		t.Fatalf("UpdateLinkViewCounts = (%d, %v)", n, err)
	}
	if urls, err := store.ListChannelURLsMissingAvatars(ctx, false); err != nil || len(urls) == 0 {
		t.Fatalf("ListChannelURLsMissingAvatars = (%v, %v)", urls, err)
	}
	if n, err := store.UpdateChannelAvatars(ctx, map[string]string{"https://www.youtube.com/channel/UC1": "assets/yt/ch/UC1.jpg"}); err != nil || n != 1 {
		t.Fatalf("UpdateChannelAvatars = (%d, %v)", n, err)
	}
	if av, err := store.GetChannelAvatarKey(ctx, "chana"); err != nil || av != "assets/yt/ch/UC1.jpg" {
		t.Fatalf("GetChannelAvatarKey = (%q, %v)", av, err)
	}

	// Second replace preserves UUID, created_at, avatar, and view count.
	if err := store.ReplaceAutoArchiveLinks(ctx, arch.ID, []db.ArchiveLink{
		{YouTubeID: "dQw4w9WgXcQ", URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", Title: "Updated", ChannelName: "ChanA", ChannelURL: "https://www.youtube.com/channel/UC1", StartMS: 105_000, EndMS: 170_000, WatchedMS: 65_000, YTDurationMS: 212_000},
	}); err != nil {
		t.Fatalf("ReplaceAutoArchiveLinks #2: %v", err)
	}
	got, err := store.GetArchiveLinkByID(ctx, preserved.ID)
	if err != nil || got.Title != "Updated" || !got.CreatedAt.Equal(preserved.CreatedAt) || got.YTViewCount == nil || *got.YTViewCount != 1_500_000_000 || got.ChannelAvatarKey != "assets/yt/ch/UC1.jpg" {
		t.Fatalf("preserved link mismatch: %+v (err=%v)", got, err)
	}
	if _, err := store.GetArchiveLinkByID(ctx, manualLink.ID); err != nil {
		t.Fatalf("manualLink was touched: %v", err)
	}

	// Span update & upgrade.
	spanned, err := store.UpdateArchiveLinkSpan(ctx, preserved.ID, 180_000, 75_000, 42)
	if err != nil || spanned.EndMS != 180_000 || spanned.YTStartSec != 42 {
		t.Fatalf("UpdateArchiveLinkSpan = (%+v, %v)", spanned, err)
	}
	upgraded, err := store.UpgradeArchiveLink(ctx, db.ArchiveLink{
		ID: preserved.ID, YouTubeID: "dQw4w9WgXcQ", URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", Title: "Upgraded", ChannelName: "ChanA", StartMS: 105_000, EndMS: 180_000, WatchedMS: 75_000, YTDurationMS: 212_000, YTStartSec: 42,
	})
	if err != nil || upgraded.Title != "Upgraded" {
		t.Fatalf("UpgradeArchiveLink = (%+v, %v)", upgraded, err)
	}

	// Feed URL search + channels picker.
	feed, err := store.ListLinksFeed(ctx, db.LinkFilter{Query: "https://youtu.be/dQw4w9WgXcQ", ArchiveID: &arch.ID, Duration: db.LinkDurationMedium, Sort: db.LinkSortViews, Dir: db.SortDirDesc})
	if err != nil || feed.TotalCount != 1 || feed.Items[0].ID != preserved.ID {
		t.Fatalf("ListLinksFeed = (%+v, %v)", feed, err)
	}
	chs, err := store.ListDistinctLinkChannels(ctx, "chana", 10)
	if err != nil || len(chs) != 1 || chs[0].AvatarKey != "assets/yt/ch/UC1.jpg" {
		t.Fatalf("ListDistinctLinkChannels = (%+v, %v)", chs, err)
	}

	// Chapters, viewer samples, and ShiftArchiveTimelineOffsets.
	inserted, err := store.InsertChapterIfAbsent(ctx, db.ArchiveChapter{ArchiveID: arch.ID, OffsetMS: 0, DurationMS: 100_000, GameName: "Just Chatting", Title: "Intro"})
	if err != nil || !inserted {
		t.Fatalf("InsertChapterIfAbsent #1 = (%v, %v)", inserted, err)
	}
	inserted2, err := store.InsertChapterIfAbsent(ctx, db.ArchiveChapter{ArchiveID: arch.ID, OffsetMS: 0, DurationMS: 100_000, GameName: "Just Chatting", Title: "Dup"})
	if err != nil || inserted2 {
		t.Fatalf("InsertChapterIfAbsent dup = (%v, %v)", inserted2, err)
	}
	if _, err := store.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{ArchiveID: arch.ID, OffsetMS: 200_000, DurationMS: 100_000, GameName: "Minecraft", Title: "Runs"}); err != nil {
		t.Fatalf("InsertChapterAndClosePrevious: %v", err)
	}
	if err := store.InsertViewerSample(ctx, db.ViewerSample{ArchiveID: arch.ID, OffsetMS: 50_000, ViewerCount: 10_000}); err != nil {
		t.Fatalf("InsertViewerSample #1: %v", err)
	}
	if err := store.InsertViewerSample(ctx, db.ViewerSample{ArchiveID: arch.ID, OffsetMS: 250_000, ViewerCount: 20_000}); err != nil {
		t.Fatalf("InsertViewerSample #2: %v", err)
	}
	if peak, avg, err := store.GetViewerSampleStats(ctx, arch.ID); err != nil || peak != 20_000 || avg != 15_000 {
		t.Fatalf("GetViewerSampleStats = (%d, %d, %v)", peak, avg, err)
	}

	if err := store.ShiftArchiveTimelineOffsets(ctx, arch.ID, []db.OffsetShift{
		{PreStitchOffsetMS: 0, DeltaMS: 10_000},
		{PreStitchOffsetMS: 150_000, DeltaMS: 25_000},
	}); err != nil {
		t.Fatalf("ShiftArchiveTimelineOffsets: %v", err)
	}
	chapters, err := store.ListChapters(ctx, arch.ID)
	if err != nil || len(chapters) != 2 || chapters[0].OffsetMS != 10_000 || chapters[1].OffsetMS != 235_000 {
		t.Fatalf("shifted chapters = (%+v, %v)", chapters, err)
	}
	samples, err := store.ListViewerSamples(ctx, arch.ID)
	if err != nil || len(samples) != 2 || samples[0].OffsetMS != 60_000 || samples[1].OffsetMS != 285_000 {
		t.Fatalf("shifted samples = (%+v, %v)", samples, err)
	}
	shiftedLink, err := store.GetArchiveLinkByID(ctx, preserved.ID)
	if err != nil || shiftedLink.StartMS != 115_000 || shiftedLink.EndMS != 215_000 {
		t.Fatalf("shifted link = (%+v, %v)", shiftedLink, err)
	}

	// ReplaceArchiveChapters replaces existing chapters transactionally.
	if err := store.ReplaceArchiveChapters(ctx, arch.ID, []db.ArchiveChapter{
		{OffsetMS: 0, DurationMS: 300_000, GameName: "Tekken 8", Title: "Ranked"},
	}); err != nil {
		t.Fatalf("ReplaceArchiveChapters: %v", err)
	}
	replacedChs, err := store.ListChapters(ctx, arch.ID)
	if err != nil || len(replacedChs) != 1 || replacedChs[0].GameName != "Tekken 8" {
		t.Fatalf("replaced chapters = (%+v, %v)", replacedChs, err)
	}
}

func TestPostgres_ClipsPermissionsEmotesCatalogAndStats(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	archStart := time.Date(2026, 7, 15, 17, 0, 0, 0, time.UTC)
	arch := createTestArchive(t, store, "Clip & Catalog Stream", archStart)

	// Clips lifecycle (atomic clip + DAG job via jobs.PGRepo inside dbtx).
	jobRepo := jobs.NewPGRepo(store)
	clipID := uuid.New()
	clip, err := dbtx.Do(ctx, store, dbtx.ReadCommitted, func(txCtx context.Context) (*db.Clip, error) {
		j, err := jobRepo.CreateJob(txCtx, &jobs.CreateJobParams{
			ArchiveID:      &arch.ID,
			JobType:        jobs.TypeCutClipCopy,
			Label:          "Cut clip test",
			Priority:       10,
			MaxRetries:     2,
			TimeoutSeconds: 300,
		}, nil)
		if err != nil {
			return nil, err
		}
		return store.CreateClip(txCtx, db.CreateClipParams{
			ID:        clipID,
			ArchiveID: arch.ID,
			JobID:     j.ID,
			CreatedBy: "baj1",
			StartMS:   10_000,
			EndMS:     40_000,
			Format:    db.ClipModeCopy,
			ExpiresAt: time.Now().UTC().Add(24 * time.Hour),
		})
	})
	if err != nil || clip.JobID == nil {
		t.Fatalf("CreateClip = (%+v, %v)", clip, err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("jobs").Where(sq.Eq{"id": *clip.JobID}))
	})

	if reused, err := store.FindReusableClip(ctx, arch.ID, 10_000, 40_000, db.ClipModeCopy); err != nil || reused.ID != clip.ID {
		t.Fatalf("FindReusableClip(queued) = (%+v, %v)", reused, err)
	}
	if err := store.MarkClipRunning(ctx, clip.ID); err != nil {
		t.Fatalf("MarkClipRunning: %v", err)
	}
	if cnt, err := store.CountActiveClipsByUser(ctx, "baj1"); err != nil || cnt < 1 {
		t.Fatalf("CountActiveClipsByUser = (%d, %v)", cnt, err)
	}
	snappedStart, snappedEnd := int64(8_000), int64(42_000)
	if err := store.CompleteClip(ctx, clip.ID, &snappedStart, &snappedEnd, "clips/c1.mp4", 4096); err != nil {
		t.Fatalf("CompleteClip: %v", err)
	}
	if reused, err := store.FindReusableClip(ctx, arch.ID, 10_000, 40_000, db.ClipModeCopy); err != nil || reused.Status != db.ClipReady {
		t.Fatalf("FindReusableClip(ready) = (%+v, %v)", reused, err)
	}
	if readyPaths, err := store.ListReadyClipPaths(ctx); err != nil {
		t.Fatalf("ListReadyClipPaths: %v", err)
	} else if _, ok := readyPaths["clips/c1.mp4"]; !ok {
		t.Fatalf("ListReadyClipPaths missing clips/c1.mp4: %v", readyPaths)
	}
	if list, err := store.ListClipsByArchive(ctx, arch.ID, 10); err != nil || len(list) != 1 {
		t.Fatalf("ListClipsByArchive = (%d, %v)", len(list), err)
	}
	if recent, err := store.ListRecentClips(ctx, 10); err != nil || len(recent) == 0 {
		t.Fatalf("ListRecentClips = (%d, %v)", len(recent), err)
	}
	if err := store.FailClip(ctx, clip.ID, "mux error"); err != nil {
		t.Fatalf("FailClip: %v", err)
	}
	if failed, err := store.ListFailedClipsWithFilePath(ctx); err != nil || len(failed) == 0 {
		t.Fatalf("ListFailedClipsWithFilePath = (%d, %v)", len(failed), err)
	}
	if err := store.ClearClipFilePath(ctx, clip.ID); err != nil {
		t.Fatalf("ClearClipFilePath: %v", err)
	}
	if expired, err := store.ListExpiredClips(ctx, time.Now().UTC().Add(48*time.Hour)); err != nil || len(expired) == 0 {
		t.Fatalf("ListExpiredClips = (%d, %v)", len(expired), err)
	}
	if err := store.DeleteClip(ctx, clip.ID); err != nil {
		t.Fatalf("DeleteClip: %v", err)
	}

	// Emotes.
	if err := store.UpsertEmoteAsset(ctx, db.EmoteAsset{
		Provider: db.Provider7TV, ExternalID: "emote1", Scale: "2x", StorageKey: "emotes/7tv/emote1_2x.webp", Width: 64, Height: 64, Animated: true, ContentType: "image/webp",
	}); err != nil {
		t.Fatalf("UpsertEmoteAsset: %v", err)
	}
	if ea, err := store.GetEmoteAsset(ctx, db.Provider7TV, "emote1", "2x"); err != nil || ea.StorageKey != "emotes/7tv/emote1_2x.webp" {
		t.Fatalf("GetEmoteAsset = (%+v, %v)", ea, err)
	}
	if existing, err := store.ListExistingEmoteKeys(ctx, db.Provider7TV, "2x", []string{"emote1", "missing"}); err != nil || len(existing) != 1 {
		t.Fatalf("ListExistingEmoteKeys = (%+v, %v)", existing, err)
	}

	// Users & Permissions (pre-grant mod, admin implies mod, last-admin guard).
	u1ID := "perm-u1-" + uuid.NewString()[:6]
	u2ID := "perm-u2-" + uuid.NewString()[:6]
	uModID := "perm-mod-" + uuid.NewString()[:6]
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("permissions").Where("twitch_user_id = ANY(?)", []string{u1ID, u2ID, uModID}))
		_, _ = store.Exec(context.Background(), db.Psql.Delete("users").Where("twitch_user_id = ANY(?)", []string{u1ID, u2ID, uModID}))
	})
	if err := store.GrantRole(ctx, uModID, "ModUser", db.RoleMod, "cli"); err != nil {
		t.Fatalf("GrantRole mod: %v", err)
	}
	if isMod, isAdmin, err := store.GetUserRoles(ctx, uModID); err != nil || !isMod || isAdmin {
		t.Fatalf("GetUserRoles(mod) = (%v, %v, %v)", isMod, isAdmin, err)
	}
	if err := store.RevokeRole(ctx, uModID, db.RoleMod, "cli"); err != nil {
		t.Fatalf("RevokeRole mod: %v", err)
	}
	if isMod, isAdmin, err := store.GetUserRoles(ctx, uModID); err != nil || isMod || isAdmin {
		t.Fatalf("GetUserRoles(mod revoked) = (%v, %v, %v)", isMod, isAdmin, err)
	}
	if u, err := store.UpsertUser(ctx, u1ID, "AdminOne", "AdminOne", "https://example.test/u1.png"); err != nil || u.TwitchLogin != "adminone" {
		t.Fatalf("UpsertUser = (%+v, %v)", u, err)
	}
	if err := store.GrantRole(ctx, u1ID, "AdminOne", db.RoleAdmin, "cli"); err != nil {
		t.Fatalf("GrantRole u1 admin: %v", err)
	}
	if isMod, isAdmin, err := store.GetUserRoles(ctx, u1ID); err != nil || !isMod || !isAdmin {
		t.Fatalf("GetUserRoles(u1) = (%v, %v, %v)", isMod, isAdmin, err)
	}
	// If u1 is the only admin in the test DB, revoking u1 returns ErrLastAdmin.
	if err := store.RevokeRole(ctx, u1ID, db.RoleAdmin, "cli"); !errors.Is(err, db.ErrLastAdmin) {
		t.Fatalf("RevokeRole last admin err = %v, want ErrLastAdmin", err)
	}
	if err := store.GrantRole(ctx, u2ID, "AdminTwo", db.RoleAdmin, "adminone"); err != nil {
		t.Fatalf("GrantRole u2 admin: %v", err)
	}
	if admins, err := store.ListGrantedRoles(ctx, db.RoleAdmin); err != nil || len(admins) < 2 {
		t.Fatalf("ListGrantedRoles = (%d, %v)", len(admins), err)
	}
	if err := store.RevokeRole(ctx, u2ID, db.RoleAdmin, "adminone"); err != nil {
		t.Fatalf("RevokeRole u2 admin: %v", err)
	}
	if err := store.RevokeRole(ctx, u2ID, db.RoleAdmin, "adminone"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("second RevokeRole u2 err = %v, want ErrNotFound", err)
	}

	// VOD catalog upsert, pure FK reconciliation, and listing.
	extMatch := "cat-match-" + uuid.NewString()[:6]
	extMiss := "cat-miss-" + uuid.NewString()[:6]
	extSup := "cat-sup-" + uuid.NewString()[:6]
	extFrag := "cat-frag-" + uuid.NewString()[:6]
	vodShared := "vod-cat-" + uuid.NewString()[:6]
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("vod_catalog").Where("external_id = ANY(?)", []string{extMatch, extMiss, extSup, extFrag}))
	})
	upserted, err := store.UpsertVODCatalogBatch(ctx, []db.VODCatalogEntry{
		{SourceName: "archive_org_hls", ExternalID: extMatch, TwitchVODID: vodShared, Title: "Matched Stream", StartedAt: archStart.Add(5 * time.Minute), DurationMS: 6 * 3_600_000},
		{SourceName: "archive_org_ts", ExternalID: extSup, TwitchVODID: vodShared, Title: "Superseded TS Stream", StartedAt: archStart.Add(6 * time.Minute), DurationMS: 6 * 3_600_000},
		{SourceName: "archive_org_ts", ExternalID: extFrag, TwitchVODID: vodShared, Title: "Disconnect Fragment", StartedAt: archStart.Add(5*time.Hour + 50*time.Minute), DurationMS: 60_000},
		{SourceName: "archive_org_ts", ExternalID: extMiss, Title: "Missing Stream", StartedAt: time.Date(2025, 1, 10, 17, 0, 0, 0, time.UTC), DurationMS: 3_600_000},
	})
	if err != nil || upserted != 4 {
		t.Fatalf("UpsertVODCatalogBatch = (%d, %v)", upserted, err)
	}
	catMap, err := store.GetVODCatalogMap(ctx)
	if err != nil || len(catMap) < 4 {
		t.Fatalf("GetVODCatalogMap = (%d, %v)", len(catMap), err)
	}

	// Pure FK join: before linking, arch is NOT matched by proximity guessing.
	unlinkedList, err := store.ListVODCatalog(ctx, db.VODCatalogFilter{
		Sources: []string{"archive_org_hls", "archive_org_ts"},
		Year:    2026,
		State:   "archived",
	})
	if err != nil || unlinkedList.Total != 0 {
		t.Fatalf("ListVODCatalog(archived before link) = (%+v, %v), want 0", unlinkedList, err)
	}

	// Bulk reconcile via UpdateVODCatalogReconcileBatch.
	matchEntry := catMap["archive_org_hls:"+extMatch]
	supEntry := catMap["archive_org_ts:"+extSup]
	fragEntry := catMap["archive_org_ts:"+extFrag]
	if err := store.UpdateVODCatalogReconcileBatch(ctx, []db.VODCatalogReconcileUpdate{
		{ID: matchEntry.ID, ArchiveID: &arch.ID, Disposition: db.VODCatalogDispositionActive, GroupKey: "vod:" + vodShared},
		{ID: supEntry.ID, ArchiveID: &arch.ID, Disposition: db.VODCatalogDispositionSuperseded, GroupKey: "vod:" + vodShared},
		{ID: fragEntry.ID, ArchiveID: nil, Disposition: db.VODCatalogDispositionFragment, GroupKey: "vod:" + vodShared},
	}); err != nil {
		t.Fatalf("UpdateVODCatalogReconcileBatch: %v", err)
	}

	catList, err := store.ListVODCatalog(ctx, db.VODCatalogFilter{
		Sources: []string{"archive_org_hls", "archive_org_ts"},
		Year:    2026,
		State:   "archived",
	})
	if err != nil || catList.Total != 1 || catList.Items[0].ArchiveID == nil || *catList.Items[0].ArchiveID != arch.ID {
		t.Fatalf("ListVODCatalog(archived) = (%+v, %v)", catList, err)
	}
	if catList.Items[0].State() != "importing" || catList.Items[0].CanImport() {
		t.Fatalf("matched recorded archive row State=%q CanImport=%v, want importing/false", catList.Items[0].State(), catList.Items[0].CanImport())
	}
	if catList.MissingCount != 0 || catList.ArchivedCount != 1 {
		t.Fatalf("2026 summary counts = (missing=%d archived=%d), want (0, 1)", catList.MissingCount, catList.ArchivedCount)
	}
	if len(catList.Sources) < 2 || len(catList.Years) < 2 {
		t.Fatalf("ListVODCatalog facets missing: sources=%v years=%v", catList.Sources, catList.Years)
	}

	// Pure repo lookups: GetVODCatalogByArchiveID, ListVODCatalogByTwitchVODID, ListVODCatalogInTimeWindow.
	byArch, err := store.GetVODCatalogByArchiveID(ctx, "archive_org_hls", arch.ID)
	if err != nil || byArch.ExternalID != extMatch {
		t.Fatalf("GetVODCatalogByArchiveID = (%+v, %v)", byArch, err)
	}
	byVOD, err := store.ListVODCatalogByTwitchVODID(ctx, "archive_org_hls", vodShared)
	if err != nil || len(byVOD) != 1 || byVOD[0].ExternalID != extMatch {
		t.Fatalf("ListVODCatalogByTwitchVODID = (%+v, %v)", byVOD, err)
	}
	byWin, err := store.ListVODCatalogInTimeWindow(ctx, "archive_org_hls", archStart.Add(-time.Hour), archStart.Add(time.Hour))
	if err != nil || len(byWin) != 1 || byWin[0].ExternalID != extMatch {
		t.Fatalf("ListVODCatalogInTimeWindow = (%+v, %v)", byWin, err)
	}

	// Persistent site_counters + user activity touch.
	if err := store.TouchUserLastSeen(ctx, u1ID); err != nil {
		t.Fatalf("TouchUserLastSeen: %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterVODDownloadsCompleted, 2); err != nil {
		t.Fatalf("IncrementSiteCounter(vod_downloads_completed): %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterVODDownloadsCompleted, 3); err != nil {
		t.Fatalf("IncrementSiteCounter(vod_downloads_completed #2): %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterVODDownloadBytes, 1024); err != nil {
		t.Fatalf("IncrementSiteCounter(vod_download_bytes): %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterClipDownloads, 4); err != nil {
		t.Fatalf("IncrementSiteCounter(clip_downloads): %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterClipDownloadBytes, 2048); err != nil {
		t.Fatalf("IncrementSiteCounter(clip_download_bytes): %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterVODViews, 7); err != nil {
		t.Fatalf("IncrementSiteCounter(vod_views): %v", err)
	}
	if err := store.IncrementSiteCounter(ctx, db.SiteCounterWatchedSeconds, 3600); err != nil {
		t.Fatalf("IncrementSiteCounter(watched_seconds): %v", err)
	}

	// Public stats aggregate check across all tables.
	stats, err := store.GetPublicStats(ctx)
	if err != nil || stats.TotalArchives < 1 || stats.TotalUsers < 1 || stats.EmoteAssetsTotal < 1 {
		t.Fatalf("GetPublicStats = (%+v, %v)", stats, err)
	}
	if stats.ActiveUsers24h < 1 || stats.ActiveUsers7d < 1 || stats.ActiveUsers30d < 1 {
		t.Errorf("GetPublicStats active users = (24h=%d, 7d=%d, 30d=%d), want all >= 1", stats.ActiveUsers24h, stats.ActiveUsers7d, stats.ActiveUsers30d)
	}
	if stats.LifetimeVODDownloads != 5 || stats.LifetimeVODDownloadBytes != 1024 ||
		stats.LifetimeClipDownloads != 4 || stats.LifetimeClipDownloadBytes != 2048 ||
		stats.LifetimeClipsCreated < 1 || stats.LifetimeVODViews != 7 || stats.LifetimeWatchedSeconds != 3600 {
		t.Errorf("GetPublicStats lifetime counters = %+v, unexpected values", stats)
	}
}

func TestPostgres_BackfillPrimitives_EmptyStubCleanupAndMissingCatalog(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	// 1. DeleteEmptyImportingArchive deletes an empty importing stub,
	//    but refuses to delete importing rows that already have media or non-importing rows.
	presetID := uuid.New()
	emptyStub, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		ID:          presetID,
		Source:      db.SourceExternalImport,
		Status:      db.StatusImporting,
		ActiveCodec: db.CodecH264,
		Title:       "Empty Importing Stub",
		Width:       1920,
		Height:      1080,
		FPS:         60,
		StartedAt:   time.Date(2024, 3, 1, 17, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreateArchive empty stub: %v", err)
	}
	if emptyStub.ID != presetID {
		t.Fatalf("CreateArchive preset ID = %s, want %s", emptyStub.ID, presetID)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("archives").Where(sq.Eq{"id": emptyStub.ID}))
	})

	mediaStub, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:      db.SourceExternalImport,
		Status:      db.StatusImporting,
		ActiveCodec: db.CodecH264,
		Title:       "Importing With Media",
		Width:       1920,
		Height:      1080,
		FPS:         60,
		StartedAt:   time.Date(2024, 3, 2, 17, 0, 0, 0, time.UTC),
		HLSH264Key:  "archives/media/h264/playlist.m3u8",
	})
	if err != nil {
		t.Fatalf("CreateArchive media stub: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("archives").Where(sq.Eq{"id": mediaStub.ID}))
	})

	recordedArch := createTestArchive(t, store, "Recorded Archive", time.Date(2024, 3, 3, 17, 0, 0, 0, time.UTC))

	deleted, err := store.DeleteEmptyImportingArchive(ctx, emptyStub.ID)
	if err != nil || !deleted {
		t.Fatalf("DeleteEmptyImportingArchive(empty) = (%v, %v), want (true, nil)", deleted, err)
	}
	if _, err := store.GetArchiveByID(ctx, emptyStub.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("empty stub should be gone, got err=%v", err)
	}
	if deleted, err := store.DeleteEmptyImportingArchive(ctx, mediaStub.ID); err != nil || deleted {
		t.Fatalf("DeleteEmptyImportingArchive(with media) = (%v, %v), want (false, nil)", deleted, err)
	}
	if deleted, err := store.DeleteEmptyImportingArchive(ctx, recordedArch.ID); err != nil || deleted {
		t.Fatalf("DeleteEmptyImportingArchive(recorded) = (%v, %v), want (false, nil)", deleted, err)
	}

	// 2. ListMissingVODCatalogCandidates returns missing & empty-failed rows, skipping importing/recorded.
	extMiss := "bf-miss-" + uuid.NewString()[:6]
	extFailed := "bf-fail-" + uuid.NewString()[:6]
	extImporting := "bf-imp-" + uuid.NewString()[:6]
	extRecorded := "bf-rec-" + uuid.NewString()[:6]

	failedArch, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:         db.SourceExternalImport,
		Status:         db.StatusFailed,
		ActiveCodec:    db.CodecH264,
		ExternalSource: "archive_org_hls",
		ExternalID:     &extFailed,
		Title:          "Failed Empty Import",
		Width:          1920,
		Height:         1080,
		FPS:            60,
		StartedAt:      time.Date(2024, 4, 2, 17, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreateArchive failed: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("archives").Where(sq.Eq{"id": failedArch.ID}))
	})

	impArch, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:         db.SourceExternalImport,
		Status:         db.StatusImporting,
		ActiveCodec:    db.CodecH264,
		ExternalSource: "archive_org_hls",
		ExternalID:     &extImporting,
		Title:          "Already Importing",
		Width:          1920,
		Height:         1080,
		FPS:            60,
		StartedAt:      time.Date(2024, 4, 3, 17, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreateArchive importing: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("archives").Where(sq.Eq{"id": impArch.ID}))
	})

	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("vod_catalog").Where("external_id = ANY(?)", []string{extMiss, extFailed, extImporting, extRecorded}))
	})
	_, err = store.UpsertVODCatalogBatch(ctx, []db.VODCatalogEntry{
		{SourceName: "archive_org_hls", ExternalID: extMiss, Title: "Missing VOD", StartedAt: time.Date(2024, 4, 1, 17, 0, 0, 0, time.UTC), DurationMS: 3_600_000},
		{SourceName: "archive_org_hls", ExternalID: extFailed, Title: "Failed Retryable VOD", StartedAt: time.Date(2024, 4, 2, 17, 0, 0, 0, time.UTC), DurationMS: 3_600_000},
		{SourceName: "archive_org_hls", ExternalID: extImporting, Title: "Importing VOD", StartedAt: time.Date(2024, 4, 3, 17, 0, 0, 0, time.UTC), DurationMS: 3_600_000},
		{SourceName: "archive_org_ts", ExternalID: extRecorded, Title: "Recorded Match VOD", StartedAt: time.Date(2024, 3, 3, 17, 5, 0, 0, time.UTC), DurationMS: 3_600_000},
	})
	if err != nil {
		t.Fatalf("UpsertVODCatalogBatch: %v", err)
	}
	if err := store.LinkVODCatalogArchive(ctx, "archive_org_hls", extFailed, failedArch.ID); err != nil {
		t.Fatalf("LinkVODCatalogArchive failed: %v", err)
	}
	if err := store.LinkVODCatalogArchive(ctx, "archive_org_hls", extImporting, impArch.ID); err != nil {
		t.Fatalf("LinkVODCatalogArchive importing: %v", err)
	}
	if err := store.LinkVODCatalogArchive(ctx, "archive_org_ts", extRecorded, recordedArch.ID); err != nil {
		t.Fatalf("LinkVODCatalogArchive recorded: %v", err)
	}

	from := time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2024, 4, 30, 0, 0, 0, 0, time.UTC)
	missing, err := store.ListMissingVODCatalogCandidates(ctx, db.VODCatalogBackfillQuery{
		Sources: []string{"archive_org_hls", "archive_org_ts"},
		From:    &from,
		To:      &to,
		SortAsc: true,
		Limit:   10,
	})
	if err != nil {
		t.Fatalf("ListMissingVODCatalogCandidates: %v", err)
	}
	if len(missing) != 2 {
		t.Fatalf("expected 2 missing/failed candidates, got %d: %+v", len(missing), missing)
	}
	if missing[0].ExternalID != extMiss || !missing[0].CanImport() {
		t.Fatalf("missing[0] = %+v, want %q importable", missing[0], extMiss)
	}
	if missing[1].ExternalID != extFailed || missing[1].ArchiveID == nil || *missing[1].ArchiveID != failedArch.ID || missing[1].ArchiveStatus != db.StatusFailed || !missing[1].CanImport() {
		t.Fatalf("missing[1] = %+v, want failed archive %s importable", missing[1], failedArch.ID)
	}
}
