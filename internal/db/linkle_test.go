package db_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

func TestLinkleStoreValidationOffline(t *testing.T) {
	var s db.Store
	ctx := context.Background()

	if err := s.ReplaceArchiveLinkSignals(ctx, uuid.Nil, nil, nil, nil, nil); err == nil {
		t.Error("ReplaceArchiveLinkSignals(uuid.Nil) expected error")
	}
	if err := s.ReplaceArchiveLinkSignals(ctx, uuid.New(), nil, nil, nil, nil); err != nil {
		t.Errorf("ReplaceArchiveLinkSignals(empty payloads) = %v, want nil", err)
	}
	if err := s.ReplaceArchiveLinkSignals(ctx, uuid.New(), []db.LinkSignal{{}}, nil, nil, nil); err == nil {
		t.Error("ReplaceArchiveLinkSignals(nil link_id) expected error")
	}
	if err := s.ReplaceArchiveLinkSignals(ctx, uuid.New(), nil, nil, []db.ChapterSignal{{ChapterID: 0}}, nil); err == nil {
		t.Error("ReplaceArchiveLinkSignals(chapter_id=0) expected error")
	}

	if _, err := s.GetFrameLayout(ctx, uuid.Nil, 0); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetFrameLayout(uuid.Nil) = %v, want ErrNotFound", err)
	}
	if _, err := s.GetFrameLayout(ctx, uuid.New(), -1); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetFrameLayout(negative offset) = %v, want ErrNotFound", err)
	}
	if err := s.UpsertFrameLayout(ctx, nil); err == nil {
		t.Error("UpsertFrameLayout(nil) expected error")
	}
	if err := s.UpsertFrameLayout(ctx, &db.FrameLayout{}); err == nil {
		t.Error("UpsertFrameLayout(nil archive_id) expected error")
	}
	if err := s.UpsertFrameLayout(ctx, &db.FrameLayout{ArchiveID: uuid.New(), OffsetMS: -5}); err == nil {
		t.Error("UpsertFrameLayout(negative offset) expected error")
	}

	if got, err := s.GetLinkCandidatesByIDs(ctx, nil); err != nil || len(got) != 0 {
		t.Errorf("GetLinkCandidatesByIDs(nil) = (%v, %v), want ([], nil)", got, err)
	}
	if got, err := s.GetChapterCandidatesByIDs(ctx, nil); err != nil || len(got) != 0 {
		t.Errorf("GetChapterCandidatesByIDs(nil) = (%v, %v), want ([], nil)", got, err)
	}
	if got, err := s.ListLinkEmotesForLinks(ctx, nil, 10); err != nil || len(got) != 0 {
		t.Errorf("ListLinkEmotesForLinks(nil) = (%v, %v), want (map[], nil)", got, err)
	}

	if _, err := s.GetLinkleGame(ctx, "   "); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetLinkleGame(blank) = %v, want ErrNotFound", err)
	}
	if err := s.UpdateLinkleGameConfig(ctx, nil); err == nil {
		t.Error("UpdateLinkleGameConfig(nil) expected error")
	}
	if err := s.UpdateLinkleGameConfig(ctx, &db.LinkleGameConfig{}); err == nil {
		t.Error("UpdateLinkleGameConfig(blank game_id) expected error")
	}

	if _, err := s.GetDailyPuzzle(ctx, "", time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetDailyPuzzle(blank game) = %v, want ErrNotFound", err)
	}
	if _, err := s.GetDailyPuzzle(ctx, "classic", time.Time{}); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetDailyPuzzle(zero date) = %v, want ErrNotFound", err)
	}
	if err := s.CreateDailyPuzzle(ctx, nil); err == nil {
		t.Error("CreateDailyPuzzle(nil) expected error")
	}
	if err := s.CreateDailyPuzzle(ctx, &db.LinkleDailyPuzzle{GameID: "classic", PuzzleDate: time.Now()}); err == nil {
		t.Error("CreateDailyPuzzle(blank seed_key) expected error")
	}

	if err := s.CreateLinkleSession(ctx, nil); err == nil {
		t.Error("CreateLinkleSession(nil) expected error")
	}
	if err := s.CreateLinkleSession(ctx, &db.LinkleSession{GameID: "classic"}); err == nil {
		t.Error("CreateLinkleSession(blank player_key) expected error")
	}
	if _, err := s.GetLinkleSession(ctx, uuid.Nil); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetLinkleSession(uuid.Nil) = %v, want ErrNotFound", err)
	}
	if _, err := s.GetDailySession(ctx, "", "classic", time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("GetDailySession(blank player) = %v, want ErrNotFound", err)
	}
	if err := s.ApplyLinkleTurn(ctx, nil, 1, nil); err == nil {
		t.Error("ApplyLinkleTurn(nil) expected error")
	}
	if err := s.ApplyLinkleTurn(ctx, &db.LinkleSession{ID: uuid.New()}, 0, nil); err == nil {
		t.Error("ApplyLinkleTurn(expectedVersion=0) expected error")
	}
	if err := s.ApplyLinkleTurn(ctx, &db.LinkleSession{ID: uuid.New()}, 1, &db.LinkleTurn{}); err == nil {
		t.Error("ApplyLinkleTurn(blank action_kind) expected error")
	}
	if got, err := s.ListLinkleTurns(ctx, uuid.Nil); err != nil || len(got) != 0 {
		t.Errorf("ListLinkleTurns(uuid.Nil) = (%v, %v), want ([], nil)", got, err)
	}
	if got, err := s.ListRecentLinkleSessions(ctx, "  ", "classic", 10); err != nil || len(got) != 0 {
		t.Errorf("ListRecentLinkleSessions(blank player) = (%v, %v), want ([], nil)", got, err)
	}
}

func TestPostgres_LinkleSignalsPoolsCandidatesAndVocab(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	t1 := time.Date(2026, 2, 10, 18, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 2, 11, 18, 0, 0, 0, time.UTC)

	arch1 := createTestArchive(t, store, "Linkle Stream 1", t1)
	arch2 := createTestArchive(t, store, "Linkle Stream 2", t2)
	archNoChat := createTestArchive(t, store, "Linkle Stream No Chat", t2.Add(24*time.Hour))

	if err := store.UpdateArchiveEmoteManifest(ctx, arch1.ID, "archives/1/chat/manifest.json", 12); err != nil {
		t.Fatalf("UpdateArchiveEmoteManifest(arch1): %v", err)
	}
	if err := store.UpdateArchiveEmoteManifest(ctx, arch2.ID, "archives/2/chat/manifest.json", 8); err != nil {
		t.Fatalf("UpdateArchiveEmoteManifest(arch2): %v", err)
	}
	// Mark arch1 and arch2 as ready with AV1 for GetArchiveDateBounds coverage.
	if err := store.PromoteAV1(ctx, db.PromoteAV1Params{
		ArchiveID:         arch1.ID,
		HLSAV1Key:         "archives/1/av1/playlist.m3u8",
		SegmentIndexKey:   "archives/1/av1/segments.json",
		ArchivedSizeBytes: 1_000_000,
	}); err != nil {
		t.Fatalf("PromoteAV1(arch1): %v", err)
	}
	if err := store.PromoteAV1(ctx, db.PromoteAV1Params{
		ArchiveID:         arch2.ID,
		HLSAV1Key:         "archives/2/av1/playlist.m3u8",
		SegmentIndexKey:   "archives/2/av1/segments.json",
		ArchivedSizeBytes: 1_000_000,
	}); err != nil {
		t.Fatalf("PromoteAV1(arch2): %v", err)
	}

	views1 := int64(250_000)
	views2 := int64(12_000)
	link1, err := store.CreateArchiveLink(ctx, db.ArchiveLink{
		ArchiveID:    arch1.ID,
		Kind:         db.LinkKindYouTube,
		Source:       db.LinkSourceAuto,
		YouTubeID:    "ytLink00001",
		URL:          "https://youtu.be/ytLink00001",
		Title:        "Funny Video 1",
		ChannelName:  "Channel Alpha",
		ChannelURL:   "https://youtube.com/@alpha",
		StartMS:      60_000,
		EndMS:        180_000,
		WatchedMS:    120_000,
		YTDurationMS: 200_000,
		YTViewCount:  &views1,
	})
	if err != nil {
		t.Fatalf("CreateArchiveLink(link1): %v", err)
	}
	link2, err := store.CreateArchiveLink(ctx, db.ArchiveLink{
		ArchiveID:    arch1.ID,
		Kind:         db.LinkKindYouTube,
		Source:       db.LinkSourceAuto,
		YouTubeID:    "ytLink00002",
		URL:          "https://youtu.be/ytLink00002",
		Title:        "Early Skip Video",
		ChannelName:  "Channel Beta",
		ChannelURL:   "https://youtube.com/@beta",
		StartMS:      300_000,
		EndMS:        320_000,
		WatchedMS:    20_000,
		YTDurationMS: 240_000,
		YTViewCount:  &views2,
	})
	if err != nil {
		t.Fatalf("CreateArchiveLink(link2): %v", err)
	}
	if _, err := store.CreateArchiveLink(ctx, db.ArchiveLink{
		ArchiveID: archNoChat.ID,
		Kind:      db.LinkKindYouTube,
		Source:    db.LinkSourceAuto,
		YouTubeID: "ytNoChat001",
		URL:       "https://youtu.be/ytNoChat001",
		Title:     "No Chat Link",
		StartMS:   10_000,
		EndMS:     50_000,
	}); err != nil {
		t.Fatalf("CreateArchiveLink(noChat): %v", err)
	}

	if err := store.ReplaceArchiveChapters(ctx, arch1.ID, []db.ArchiveChapter{
		{ArchiveID: arch1.ID, OffsetMS: 0, DurationMS: 3_600_000, GameID: "509658", GameName: "Just Chatting", Title: "Intro"},
		{ArchiveID: arch1.ID, OffsetMS: 3_600_000, DurationMS: 7_200_000, GameID: "27471", GameName: "Minecraft", Title: "Speedruns"},
	}); err != nil {
		t.Fatalf("ReplaceArchiveChapters(arch1): %v", err)
	}
	if err := store.ReplaceArchiveChapters(ctx, arch2.ID, []db.ArchiveChapter{
		{ArchiveID: arch2.ID, OffsetMS: 0, DurationMS: 5_000_000, GameID: "29595", GameName: "Dota 2", Title: "Ranked"},
	}); err != nil {
		t.Fatalf("ReplaceArchiveChapters(arch2): %v", err)
	}

	chaps1, err := store.ListChapters(ctx, arch1.ID)
	if err != nil || len(chaps1) != 2 {
		t.Fatalf("ListChapters(arch1) = (%d, %v)", len(chaps1), err)
	}
	chaps2, err := store.ListChapters(ctx, arch2.ID)
	if err != nil || len(chaps2) != 1 {
		t.Fatalf("ListChapters(arch2) = (%d, %v)", len(chaps2), err)
	}

	// Both arch1 (uncomputed links + chapters) and arch2 (uncomputed chapter) should be listed; archNoChat must not.
	pendingIDs, err := store.ListArchiveIDsForLinkSignals(ctx, false)
	if err != nil {
		t.Fatalf("ListArchiveIDsForLinkSignals(false): %v", err)
	}
	hasArch := func(ids []uuid.UUID, target uuid.UUID) bool {
		for _, id := range ids {
			if id == target {
				return true
			}
		}
		return false
	}
	if !hasArch(pendingIDs, arch1.ID) || !hasArch(pendingIDs, arch2.ID) || hasArch(pendingIDs, archNoChat.ID) {
		t.Fatalf("unexpected pending archive IDs: %v (arch1=%s arch2=%s noChat=%s)", pendingIDs, arch1.ID, arch2.ID, archNoChat.ID)
	}

	// Build 14 emotes for link1 so we can verify rank <= 12 cap on GetLinkCandidatesByIDs and rank <= 10 on vocab.
	link1Emotes := make([]db.EmoteStat, 0, 15)
	link1Emotes = append(link1Emotes,
		db.EmoteStat{Code: "LULE", UniqueUsers: 50, MsgHits: 120, Share: 0.72, Lift: 3.1, Rank: 1, Asset: "assets/emotes/7tv/lule.webp"},
		db.EmoteStat{Code: "OMEGALUL", UniqueUsers: 40, MsgHits: 80, Share: 0.55, Lift: 2.5, Rank: 2, Asset: "assets/emotes/bttv/omegalul.webp"},
		db.EmoteStat{Code: "SKIP_ZERO", UniqueUsers: 0, MsgHits: 5, Share: 0.1, Lift: 1.0, Rank: 3},
		db.EmoteStat{Code: "   ", UniqueUsers: 10, MsgHits: 10, Share: 0.1, Lift: 1.0, Rank: 4},
	)
	for r := 3; r <= 14; r++ {
		link1Emotes = append(link1Emotes, db.EmoteStat{
			Code:        "EMOTE_" + string(rune('A'+r-3)),
			UniqueUsers: 20 - r,
			MsgHits:     30 - r,
			Share:       math.NaN(), // must clamp to 0 cleanly
			Lift:        math.Inf(1),
			Rank:        r,
		})
	}

	// Initial ReplaceArchiveLinkSignals for arch1 (also tests dedup + clamping + chapter stats).
	err = store.ReplaceArchiveLinkSignals(
		ctx,
		arch1.ID,
		[]db.LinkSignal{
			{
				LinkID:                link1.ID,
				UniqueChatters:        -5, // superseded by second entry
				Outcome:               db.LinkOutcomeUnknown,
			},
			{
				LinkID:                link1.ID,
				UniqueChatters:        70,
				MsgCount:              260,
				Peak5sOffsetMS:        95_000,
				Peak10sMsgs:           48,
				PeakCleanMsgs:         36,
				DistinctiveEmoteCount: 14,
				EffectiveRemMS:        200_000,
				Outcome:               db.LinkOutcomeFinished,
				IsMuted:               false,
			},
			{
				LinkID:                link2.ID,
				UniqueChatters:        25,
				MsgCount:              55,
				Peak5sOffsetMS:        305_000,
				Peak10sMsgs:           18,
				PeakCleanMsgs:         12,
				DistinctiveEmoteCount: 2,
				EffectiveRemMS:        240_000,
				Outcome:               db.LinkOutcomeEarlySkip,
				IsMuted:               true,
			},
		},
		map[uuid.UUID][]db.EmoteStat{
			link1.ID: link1Emotes,
			link2.ID: {
				{Code: "LULE", UniqueUsers: 18, MsgHits: 30, Share: 0.72, Lift: 2.2, Rank: 1, Asset: ""},
				{Code: "STALE_EMOTE", UniqueUsers: 9, MsgHits: 12, Share: 0.36, Lift: 1.4, Rank: 2},
			},
		},
		[]db.ChapterSignal{
			{
				ChapterID:             chaps1[0].ID,
				UniqueChatters:        320,
				MsgCount:              4_500,
				Peak5sOffsetMS:        1_200_000,
				Peak10sMsgs:           180,
				PeakCleanMsgs:         140,
				DistinctiveEmoteCount: 2,
			},
			{
				ChapterID:             chaps1[1].ID,
				UniqueChatters:        510,
				MsgCount:              9_000,
				Peak5sOffsetMS:        4_500_000,
				Peak10sMsgs:           260,
				PeakCleanMsgs:         210,
				DistinctiveEmoteCount: 1,
				IsMuted:               true,
			},
		},
		map[int64][]db.EmoteStat{
			chaps1[0].ID: {
				{Code: "forsenE", UniqueUsers: 120, MsgHits: 400, Share: 0.375, Lift: 2.1, Rank: 1, Asset: "assets/emotes/twitch/forsenE.webp"},
				{Code: "Aware", UniqueUsers: 95, MsgHits: 210, Share: 0.296, Lift: 1.9, Rank: 2},
			},
			chaps1[1].ID: {
				{Code: "OMEGALUL", UniqueUsers: 220, MsgHits: 600, Share: 0.43, Lift: 2.8, Rank: 1},
			},
		},
	)
	if err != nil {
		t.Fatalf("ReplaceArchiveLinkSignals(arch1): %v", err)
	}

	// Re-run ReplaceArchiveLinkSignals for link2 removing STALE_EMOTE -> must leave zero orphans!
	err = store.ReplaceArchiveLinkSignals(
		ctx,
		arch1.ID,
		[]db.LinkSignal{
			{
				LinkID:                link2.ID,
				UniqueChatters:        26,
				MsgCount:              60,
				Peak5sOffsetMS:        305_000,
				Peak10sMsgs:           19,
				PeakCleanMsgs:         14,
				DistinctiveEmoteCount: 1,
				EffectiveRemMS:        240_000,
				Outcome:               db.LinkOutcomeEarlySkip,
				IsMuted:               true,
			},
		},
		map[uuid.UUID][]db.EmoteStat{
			link2.ID: {
				{Code: "LULE", UniqueUsers: 19, MsgHits: 32, Share: 0.73, Lift: 2.3, Rank: 1, Asset: ""},
			},
		},
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("ReplaceArchiveLinkSignals(arch1 update link2): %v", err)
	}

	// Now arch1 has all links and chapters computed, so ListArchiveIDsForLinkSignals(false) must exclude arch1!
	pendingAfter, err := store.ListArchiveIDsForLinkSignals(ctx, false)
	if err != nil {
		t.Fatalf("ListArchiveIDsForLinkSignals(false after): %v", err)
	}
	if hasArch(pendingAfter, arch1.ID) {
		t.Errorf("arch1 %s should not be pending after computing all links and chapters", arch1.ID)
	}
	if !hasArch(pendingAfter, arch2.ID) {
		t.Errorf("arch2 %s should still be pending (uncomputed chapter)", arch2.ID)
	}

	forceIDs, err := store.ListArchiveIDsForLinkSignals(ctx, true)
	if err != nil {
		t.Fatalf("ListArchiveIDsForLinkSignals(true): %v", err)
	}
	if !hasArch(forceIDs, arch1.ID) || !hasArch(forceIDs, arch2.ID) || hasArch(forceIDs, archNoChat.ID) {
		t.Errorf("unexpected force archive IDs: %v", forceIDs)
	}

	// Verify ListLinkPool canonical ordering (started_at ASC, start_ms ASC, id ASC) + filtering + limit.
	whereArch1 := sq.Eq{"l.archive_id": arch1.ID}
	poolItems, totalPool, err := store.ListLinkPool(ctx, whereArch1, 1)
	if err != nil {
		t.Fatalf("ListLinkPool(limit=1): %v", err)
	}
	if totalPool != 2 || len(poolItems) != 1 {
		t.Fatalf("ListLinkPool(limit=1) = (len=%d, total=%d), want (1, 2)", len(poolItems), totalPool)
	}
	if poolItems[0].ID != link1.ID || !poolItems[0].HasSignals || poolItems[0].Outcome != db.LinkOutcomeFinished || poolItems[0].PeakCleanMsgs != 36 {
		t.Errorf("unexpected first pool item: %+v", poolItems[0])
	}

	allPool, allTotal, err := store.ListLinkPool(ctx, sq.And{
		sq.Eq{"l.archive_id": arch1.ID},
		sq.GtOrEq{"s.unique_chatters": 20},
	}, 0)
	if err != nil {
		t.Fatalf("ListLinkPool(all): %v", err)
	}
	if allTotal != 2 || len(allPool) != 2 || allPool[0].ID != link1.ID || allPool[1].ID != link2.ID {
		t.Fatalf("unexpected canonical link pool: total=%d items=%+v", allTotal, allPool)
	}

	// Verify ListChapterPool canonical ordering + chapter_signals join.
	chapPool, chapTotal, err := store.ListChapterPool(ctx, sq.And{
		sq.Eq{"c.archive_id": arch1.ID},
		sq.GtOrEq{"cs.unique_chatters": 300},
	}, 0)
	if err != nil {
		t.Fatalf("ListChapterPool: %v", err)
	}
	if chapTotal != 2 || len(chapPool) != 2 || chapPool[0].ID != chaps1[0].ID || chapPool[1].ID != chaps1[1].ID {
		t.Fatalf("unexpected chapter pool: total=%d items=%+v", chapTotal, chapPool)
	}
	if !chapPool[1].IsMuted || chapPool[1].PeakCleanMsgs != 210 {
		t.Errorf("unexpected chapter pool[1] signals: %+v", chapPool[1])
	}

	// Verify GetLinkCandidatesByIDs preserves caller order, deduplicates, skips missing, caps TopEmotes at rank <= 12.
	missingID := uuid.New()
	cands, err := store.GetLinkCandidatesByIDs(ctx, []uuid.UUID{link2.ID, missingID, link1.ID, link2.ID})
	if err != nil {
		t.Fatalf("GetLinkCandidatesByIDs: %v", err)
	}
	if len(cands) != 2 || cands[0].ID != link2.ID || cands[1].ID != link1.ID {
		t.Fatalf("GetLinkCandidatesByIDs order mismatch: %+v", cands)
	}
	if len(cands[0].TopEmotes) != 1 || cands[0].TopEmotes[0].Code != "LULE" {
		t.Errorf("link2 TopEmotes = %+v, want only LULE (STALE_EMOTE should be gone)", cands[0].TopEmotes)
	}
	if len(cands[1].TopEmotes) != 12 {
		t.Errorf("link1 TopEmotes len = %d, want 12 (capped at rank <= 12)", len(cands[1].TopEmotes))
	}
	if cands[1].TopEmotes[0].Code != "LULE" || cands[1].TopEmotes[0].Asset != "assets/emotes/7tv/lule.webp" || !cands[1].ArchiveHasAV1 {
		t.Errorf("unexpected link1 candidate: %+v", cands[1])
	}

	// Verify ListLinkEmotesForLinks respects maxRank (2 vs 0=all).
	top2Map, err := store.ListLinkEmotesForLinks(ctx, []uuid.UUID{link1.ID, link2.ID}, 2)
	if err != nil {
		t.Fatalf("ListLinkEmotesForLinks(maxRank=2): %v", err)
	}
	if len(top2Map[link1.ID]) != 2 || len(top2Map[link2.ID]) != 1 {
		t.Errorf("top2Map lens = (%d, %d), want (2, 1)", len(top2Map[link1.ID]), len(top2Map[link2.ID]))
	}
	allEmotesMap, err := store.ListLinkEmotesForLinks(ctx, []uuid.UUID{link1.ID}, 0)
	if err != nil {
		t.Fatalf("ListLinkEmotesForLinks(maxRank=0): %v", err)
	}
	if len(allEmotesMap[link1.ID]) != 14 {
		t.Errorf("allEmotesMap[link1] len = %d, want 14", len(allEmotesMap[link1.ID]))
	}

	// Verify GetChapterCandidatesByIDs preserves caller order + hydrates TopEmotes.
	chCands, err := store.GetChapterCandidatesByIDs(ctx, []int64{chaps1[1].ID, 999_999_999, chaps1[0].ID})
	if err != nil {
		t.Fatalf("GetChapterCandidatesByIDs: %v", err)
	}
	if len(chCands) != 2 || chCands[0].ID != chaps1[1].ID || chCands[1].ID != chaps1[0].ID {
		t.Fatalf("GetChapterCandidatesByIDs order mismatch: %+v", chCands)
	}
	if len(chCands[1].TopEmotes) != 2 || chCands[1].TopEmotes[0].Code != "forsenE" {
		t.Errorf("chaps1[0] TopEmotes = %+v", chCands[1].TopEmotes)
	}

	// Verify ListTopEmoteVocabulary ranks LULE (2 links) first, preserves non-empty asset, excludes rank > 10.
	vocab, err := store.ListTopEmoteVocabulary(ctx, 24)
	if err != nil {
		t.Fatalf("ListTopEmoteVocabulary: %v", err)
	}
	if len(vocab) == 0 || vocab[0].Code != "LULE" || vocab[0].LinkCount < 2 || vocab[0].Asset != "assets/emotes/7tv/lule.webp" {
		t.Errorf("unexpected top vocab[0]: %+v", vocab)
	}
	for _, item := range vocab {
		if item.Code == "EMOTE_I" || item.Code == "EMOTE_J" || item.Code == "EMOTE_K" || item.Code == "EMOTE_L" {
			t.Errorf("vocab unexpectedly included rank > 10 emote %q", item.Code)
		}
		if item.Code == "STALE_EMOTE" {
			t.Errorf("vocab unexpectedly included deleted emote STALE_EMOTE")
		}
	}

	// Verify GetLinkSignalsStats reflects computed links/chapters/archives.
	stats, err := store.GetLinkSignalsStats(ctx)
	if err != nil {
		t.Fatalf("GetLinkSignalsStats: %v", err)
	}
	if stats.ComputedLinks < 2 || stats.TotalLinks < 3 || stats.ComputedChapters < 2 || stats.TotalChapters < 3 || stats.ComputedArchives < 1 {
		t.Errorf("unexpected stats: %+v", stats)
	}

	// Verify GetArchiveDateBounds includes ready AV1 archives.
	minD, maxD, err := store.GetArchiveDateBounds(ctx)
	if err != nil {
		t.Fatalf("GetArchiveDateBounds: %v", err)
	}
	if minD.IsZero() || maxD.IsZero() || maxD.Before(minD) {
		t.Errorf("invalid date bounds: min=%v max=%v", minD, maxD)
	}
}

func TestPostgres_LinkleFrameLayouts(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	arch := createTestArchive(t, store, "Layout Archive", time.Date(2026, 3, 1, 18, 0, 0, 0, time.UTC))

	if _, err := store.GetFrameLayout(ctx, arch.ID, 45_000); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("GetFrameLayout(missing) = %v, want ErrNotFound", err)
	}

	fl := &db.FrameLayout{
		ArchiveID:       arch.ID,
		OffsetMS:        45_000,
		CamVisible:      true,
		Cam:             db.PixelRect{X: 1620, Y: 40, W: 280, H: 210},
		LinkBoxVisible:  true,
		LinkBoxLayout:   db.LinkBoxLayoutDefault,
		LinkBox:         db.PixelRect{X: 0, Y: 90, W: 1280, H: 720},
		YTLogoVisible:   true,
		YTLogoIsPremium: true,
		YTLogo:          db.PixelRect{X: 56, Y: 18, W: 112, H: 26},
		Giveaways: []db.GiveawayBox{
			{Kind: "title_bar", X: 0, Y: 810, W: 1280, H: 60, Reason: "shows video title"},
		},
		Model: "qwen3.5-vl",
	}
	if err := store.UpsertFrameLayout(ctx, fl); err != nil {
		t.Fatalf("UpsertFrameLayout(insert): %v", err)
	}
	if fl.FrameWidth != 1920 || fl.FrameHeight != 1080 || fl.AnalyzedAt.IsZero() {
		t.Errorf("UpsertFrameLayout defaults not applied: %+v", fl)
	}

	got, err := store.GetFrameLayout(ctx, arch.ID, 45_000)
	if err != nil {
		t.Fatalf("GetFrameLayout: %v", err)
	}
	if !got.CamVisible || got.Cam != fl.Cam || got.LinkBoxLayout != db.LinkBoxLayoutDefault || !got.YTLogoIsPremium {
		t.Errorf("GetFrameLayout mismatch: got=%+v want=%+v", got, fl)
	}
	if len(got.Giveaways) != 1 || got.Giveaways[0].Kind != "title_bar" || got.Model != "qwen3.5-vl" {
		t.Errorf("GetFrameLayout giveaways/model mismatch: %+v", got)
	}

	// Upsert same key with updated fields.
	fl.LinkBoxLayout = db.LinkBoxLayoutTheater
	fl.Giveaways = nil
	fl.Model = "gemini-vision"
	if err := store.UpsertFrameLayout(ctx, fl); err != nil {
		t.Fatalf("UpsertFrameLayout(update): %v", err)
	}
	got2, err := store.GetFrameLayout(ctx, arch.ID, 45_000)
	if err != nil {
		t.Fatalf("GetFrameLayout(after update): %v", err)
	}
	if got2.LinkBoxLayout != db.LinkBoxLayoutTheater || len(got2.Giveaways) != 0 || got2.Model != "gemini-vision" {
		t.Errorf("updated FrameLayout mismatch: %+v", got2)
	}

	stats, err := store.GetLinkSignalsStats(ctx)
	if err != nil {
		t.Fatalf("GetLinkSignalsStats: %v", err)
	}
	if stats.CachedFrameLayouts < 1 {
		t.Errorf("CachedFrameLayouts = %d, want >= 1", stats.CachedFrameLayouts)
	}
}

func TestPostgres_LinkleGamesAndDailyPuzzles(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	games, err := store.ListLinkleGames(ctx)
	if err != nil {
		t.Fatalf("ListLinkleGames: %v", err)
	}
	wantOrder := []string{"forsguesser", "classic", "linkgrid", "emotle", "rankle", "hear_the_chat"}
	if len(games) != len(wantOrder) {
		t.Fatalf("seeded linkle_games count = %d, want %d", len(games), len(wantOrder))
	}
	for i, wantID := range wantOrder {
		if games[i].GameID != wantID {
			t.Errorf("games[%d].GameID = %q, want %q", i, games[i].GameID, wantID)
		}
	}

	orig, err := store.GetLinkleGame(ctx, "classic")
	if err != nil {
		t.Fatalf("GetLinkleGame(classic): %v", err)
	}
	t.Cleanup(func() {
		_ = store.UpdateLinkleGameConfig(context.Background(), orig)
	})

	updated := *orig
	updated.Visibility = db.LinkleVisibilityPublic
	updated.DailyEnabled = true
	updated.DefaultFilterDSL = `available && !muted && unique_chatters >= 15`
	updated.UpdatedBy = "admin_test"
	if err := store.UpdateLinkleGameConfig(ctx, &updated); err != nil {
		t.Fatalf("UpdateLinkleGameConfig: %v", err)
	}
	if updated.Visibility != db.LinkleVisibilityPublic || !updated.DailyEnabled || updated.UpdatedBy != "admin_test" {
		t.Errorf("UpdateLinkleGameConfig returned unexpected state: %+v", updated)
	}

	if err := store.UpdateLinkleGameConfig(ctx, &db.LinkleGameConfig{GameID: "nonexistent"}); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("UpdateLinkleGameConfig(nonexistent) = %v, want ErrNotFound", err)
	}

	// Daily puzzle create + idempotent race handling.
	puzzleDate := time.Date(2026, 7, 15, 19, 30, 0, 0, time.FixedZone("CEST", 2*3600))
	if _, err := store.GetDailyPuzzle(ctx, "classic", puzzleDate); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("GetDailyPuzzle(before create) = %v, want ErrNotFound", err)
	}

	p1 := &db.LinkleDailyPuzzle{
		GameID:       "classic",
		PuzzleDate:   puzzleDate,
		SeedKey:      "daily:classic:2026-07-15",
		FilterDSL:    `available && !muted`,
		InitialBoard: json.RawMessage(`{"rounds":[1,2,3]}`),
	}
	if err := store.CreateDailyPuzzle(ctx, p1); err != nil {
		t.Fatalf("CreateDailyPuzzle(first): %v", err)
	}
	if p1.PuzzleDate.Format("2006-01-02") != "2026-07-15" || p1.CreatedAt.IsZero() {
		t.Errorf("unexpected created daily puzzle: %+v", p1)
	}

	// Second caller racing with a different seed/board gets the original canonical puzzle back!
	p2 := &db.LinkleDailyPuzzle{
		GameID:       "classic",
		PuzzleDate:   puzzleDate,
		SeedKey:      "daily:classic:raced-different-seed",
		FilterDSL:    `views >= 1m`,
		InitialBoard: json.RawMessage(`{"rounds":[9,9,9]}`),
	}
	if err := store.CreateDailyPuzzle(ctx, p2); err != nil {
		t.Fatalf("CreateDailyPuzzle(second/raced): %v", err)
	}
	if p2.SeedKey != p1.SeedKey || string(p2.InitialBoard) != string(p1.InitialBoard) {
		t.Errorf("raced CreateDailyPuzzle did not return canonical row: got=%+v want=%+v", p2, p1)
	}
}

func TestPostgres_LinkleSessionsAndOptimisticTurns(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	playerKey := "anon:" + uuid.NewString()
	dailyDate := time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)

	dailySess := &db.LinkleSession{
		GameID:     "forsguesser",
		Mode:       db.LinkleModeDaily,
		DailyDate:  &dailyDate,
		SeedKey:    "daily:forsguesser:2026-08-20",
		FilterDSL:  `has_av1`,
		PlayerKey:  playerKey,
		MaxScore:   25_000,
		RoundCount: 5,
		BoardState: json.RawMessage(`{"round":0,"locked":false}`),
	}
	if err := store.CreateLinkleSession(ctx, dailySess); err != nil {
		t.Fatalf("CreateLinkleSession(daily): %v", err)
	}
	if dailySess.ID == uuid.Nil || dailySess.Version != 1 || dailySess.Status != db.LinkleStatusActive {
		t.Fatalf("unexpected created session: %+v", dailySess)
	}

	// Duplicate daily session for same (player_key, game_id, daily_date) must fail unique index.
	dupDaily := &db.LinkleSession{
		GameID:     "forsguesser",
		Mode:       db.LinkleModeDaily,
		DailyDate:  &dailyDate,
		PlayerKey:  playerKey,
		RoundCount: 5,
	}
	if err := store.CreateLinkleSession(ctx, dupDaily); err == nil {
		t.Fatal("duplicate daily session expected unique constraint error")
	}

	fetchedDaily, err := store.GetDailySession(ctx, playerKey, "forsguesser", dailyDate)
	if err != nil {
		t.Fatalf("GetDailySession: %v", err)
	}
	if fetchedDaily.ID != dailySess.ID {
		t.Errorf("GetDailySession ID = %s, want %s", fetchedDaily.ID, dailySess.ID)
	}

	// Apply turn 1 with expectedVersion=1 -> bumps version to 2 and appends turn 1.
	dailySess.Score = 4_200
	dailySess.RoundIndex = 1
	dailySess.TurnCount = 1
	dailySess.BoardState = json.RawMessage(`{"round":1,"last_score":4200}`)
	turn1 := &db.LinkleTurn{
		TurnSeq:       1,
		RoundIndex:    0,
		ActionKind:    "guess_date",
		ActionPayload: json.RawMessage(`{"guessed_date":"2026-02-10"}`),
		ScoreDelta:    4_200,
	}
	if err := store.ApplyLinkleTurn(ctx, dailySess, 1, turn1); err != nil {
		t.Fatalf("ApplyLinkleTurn(turn 1): %v", err)
	}
	if dailySess.Version != 2 || dailySess.Score != 4_200 || turn1.SessionID != dailySess.ID || turn1.CreatedAt.IsZero() {
		t.Fatalf("unexpected state after turn 1: sess=%+v turn=%+v", dailySess, turn1)
	}

	// Stale expectedVersion=1 must return ErrSessionVersionConflict without mutating session or adding turns.
	staleCopy := *dailySess
	staleCopy.Score = 99_999
	staleTurn := &db.LinkleTurn{TurnSeq: 2, RoundIndex: 1, ActionKind: "guess_date", ScoreDelta: 99_999}
	err = store.ApplyLinkleTurn(ctx, &staleCopy, 1, staleTurn)
	if !errors.Is(err, db.ErrSessionVersionConflict) {
		t.Fatalf("ApplyLinkleTurn(stale version) err = %v, want ErrSessionVersionConflict", err)
	}

	// Duplicate turn_seq=1 with valid version=2 must fail PK and roll back the version bump atomically!
	dupTurnCopy := *dailySess
	if err := store.ApplyLinkleTurn(ctx, &dupTurnCopy, 2, &db.LinkleTurn{
		TurnSeq:    1,
		RoundIndex: 1,
		ActionKind: "duplicate_seq",
	}); err == nil {
		t.Fatal("ApplyLinkleTurn(duplicate turn_seq) expected error")
	}
	afterRollback, err := store.GetLinkleSession(ctx, dailySess.ID)
	if err != nil {
		t.Fatalf("GetLinkleSession(after rollback): %v", err)
	}
	if afterRollback.Version != 2 || afterRollback.Score != 4_200 {
		t.Errorf("rollback failed: version=%d score=%d, want (2, 4200)", afterRollback.Version, afterRollback.Score)
	}

	// Apply turn 2 with expectedVersion=2 -> wins session and sets completed_at.
	completedAt := time.Now().UTC().Truncate(time.Microsecond)
	dailySess.Status = db.LinkleStatusWon
	dailySess.Score = 9_200
	dailySess.TurnCount = 2
	dailySess.CompletedAt = &completedAt
	turn2 := &db.LinkleTurn{
		TurnSeq:       2,
		RoundIndex:    1,
		ActionKind:    "guess_date",
		ActionPayload: json.RawMessage(`{"guessed_date":"2026-02-11"}`),
		ScoreDelta:    5_000,
	}
	if err := store.ApplyLinkleTurn(ctx, dailySess, 2, turn2); err != nil {
		t.Fatalf("ApplyLinkleTurn(turn 2): %v", err)
	}
	if dailySess.Version != 3 || dailySess.Status != db.LinkleStatusWon || dailySess.CompletedAt == nil {
		t.Fatalf("unexpected state after turn 2: %+v", dailySess)
	}

	turns, err := store.ListLinkleTurns(ctx, dailySess.ID)
	if err != nil {
		t.Fatalf("ListLinkleTurns: %v", err)
	}
	if len(turns) != 2 || turns[0].TurnSeq != 1 || turns[1].TurnSeq != 2 || turns[1].ScoreDelta != 5_000 {
		t.Errorf("unexpected turns: %+v", turns)
	}

	// Create a practice session for another game and verify ListRecentLinkleSessions filtering + limit.
	practiceSess := &db.LinkleSession{
		GameID:     "emotle",
		Mode:       db.LinkleModePractice,
		PlayerKey:  playerKey,
		RoundCount: 1,
	}
	if err := store.CreateLinkleSession(ctx, practiceSess); err != nil {
		t.Fatalf("CreateLinkleSession(practice): %v", err)
	}

	allRecent, err := store.ListRecentLinkleSessions(ctx, playerKey, "", 10)
	if err != nil {
		t.Fatalf("ListRecentLinkleSessions(all): %v", err)
	}
	if len(allRecent) != 2 || allRecent[0].ID != practiceSess.ID || allRecent[1].ID != dailySess.ID {
		t.Errorf("unexpected allRecent: %+v", allRecent)
	}

	onlyForsguesser, err := store.ListRecentLinkleSessions(ctx, playerKey, "forsguesser", 10)
	if err != nil {
		t.Fatalf("ListRecentLinkleSessions(forsguesser): %v", err)
	}
	if len(onlyForsguesser) != 1 || onlyForsguesser[0].ID != dailySess.ID {
		t.Errorf("unexpected onlyForsguesser: %+v", onlyForsguesser)
	}
}
