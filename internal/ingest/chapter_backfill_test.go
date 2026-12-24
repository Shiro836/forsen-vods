package ingest

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/twitchtracker"
)

type fakeChapterFetcher struct {
	chapters   []twitchtracker.Chapter
	err        error
	calls      int
	channel    string
	startedAt  time.Time
	durationMS int64
	title      string
}

func (f *fakeChapterFetcher) FetchChaptersForArchive(
	ctx context.Context,
	channelLogin string,
	archiveStartedAt time.Time,
	durationMS int64,
	defaultTitle string,
) ([]twitchtracker.Chapter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.calls++
	f.channel = channelLogin
	f.startedAt = archiveStartedAt
	f.durationMS = durationMS
	f.title = defaultTitle
	return f.chapters, f.err
}

func TestFetchTwitchTrackerChapterSpecs(t *testing.T) {
	start := time.Date(2026, 4, 10, 14, 1, 44, 968_000_000, time.UTC)
	fake := &fakeChapterFetcher{chapters: []twitchtracker.Chapter{
		{OffsetMS: 0, DurationMS: 4_095_032, GameID: "509658", GameName: "Just Chatting", Title: "Games and shit!"},
		{OffsetMS: 4_095_032, DurationMS: 1_200_000, GameID: "947701396", GameName: "LINK Penguins", Title: "Games and shit!"},
	}}
	mgr := &Manager{
		cfg:            config.Config{TwitchConfig: config.TwitchConfig{TwitchChannelLogin: "forsen"}},
		chapterFetcher: fake,
		logger:         slog.Default(),
	}
	specs, err := mgr.fetchTwitchTrackerChapterSpecs(context.Background(), start, 21_471_289, "Apr10_2026_14_12_30")
	if err != nil {
		t.Fatalf("fetchTwitchTrackerChapterSpecs: %v", err)
	}
	if len(specs) != 2 {
		t.Fatalf("len(specs) = %d, want 2", len(specs))
	}
	if specs[0].GameID != "509658" || specs[0].GameName != "Just Chatting" || specs[0].Title != "Games and shit!" {
		t.Errorf("specs[0] = %+v", specs[0])
	}
	if fake.channel != "forsen" || !fake.startedAt.Equal(start) || fake.durationMS != 21_471_289 || fake.title != "Apr10_2026_14_12_30" {
		t.Errorf("unexpected fetch args: %+v", fake)
	}

	mgr.chapterFetcher = &fakeChapterFetcher{err: errors.New("cloudflare failed")}
	if _, err := mgr.fetchTwitchTrackerChapterSpecs(context.Background(), start, 21_471_289, "fallback"); err == nil {
		t.Fatal("expected error from failing fetcher")
	}

	mgr.chapterFetcher = nil
	specs, err = mgr.fetchTwitchTrackerChapterSpecs(context.Background(), start, 21_471_289, "fallback")
	if err != nil || len(specs) != 0 {
		t.Fatalf("nil fetcher = (%+v, %v), want empty nil error", specs, err)
	}
}

func TestChapterBackfillTitleAndJustChattingHelpers(t *testing.T) {
	extPlain := "Apr10_2026_14_12_30"
	extPrefixed := "archive_org_ts:Apr10_2026_14_12_30"

	if !isPlaceholderArchiveTitle(&db.Archive{Title: "", ExternalID: &extPlain}) {
		t.Error("empty title should be treated as placeholder")
	}
	if !isPlaceholderArchiveTitle(&db.Archive{Title: "Apr10_2026_14_12_30", ExternalID: &extPlain}) {
		t.Error("title matching external_id should be treated as placeholder")
	}
	if !isPlaceholderArchiveTitle(&db.Archive{Title: "Apr10_2026_14_12_30", ExternalID: &extPrefixed}) {
		t.Error("title matching source-prefixed external_id should be treated as placeholder")
	}
	if isPlaceholderArchiveTitle(&db.Archive{Title: "Games and shit!", ExternalID: &extPrefixed}) {
		t.Error("real stream title must not be treated as placeholder")
	}

	specs := []ChapterSpec{
		{GameName: "Just Chatting", Title: "   "},
		{GameName: "Minecraft", Title: "Games and shit!"},
	}
	if got := firstNonEmptyChapterTitle(specs); got != "Games and shit!" {
		t.Errorf("firstNonEmptyChapterTitle = %q, want %q", got, "Games and shit!")
	}
	if !hasJustChattingSpec(specs) {
		t.Error("expected hasJustChattingSpec to be true")
	}
	if hasJustChattingSpec([]ChapterSpec{{GameName: "Minecraft", Title: "MC"}}) {
		t.Error("expected hasJustChattingSpec to be false for gameplay-only chapters")
	}
}
