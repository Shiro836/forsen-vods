package db_test

import (
	"context"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

func TestHasChapterGameData(t *testing.T) {
	cases := []struct {
		name     string
		chapters []db.ArchiveChapter
		want     bool
	}{
		{name: "empty", chapters: nil, want: false},
		{name: "placeholder", chapters: []db.ArchiveChapter{{OffsetMS: 0, DurationMS: 1000, Title: "Apr10_2026_14_12_30"}}, want: false},
		{name: "game id", chapters: []db.ArchiveChapter{{GameID: "509658"}}, want: true},
		{name: "game name", chapters: []db.ArchiveChapter{{GameName: "Minecraft"}}, want: true},
		{name: "box art", chapters: []db.ArchiveChapter{{BoxArtURL: "https://example.test/art.jpg"}}, want: true},
	}
	for _, tc := range cases {
		if got := db.HasChapterGameData(tc.chapters); got != tc.want {
			t.Errorf("%s: HasChapterGameData = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestPostgres_ListArchivesMissingChapterData(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	missing := createTestArchive(t, store, "Missing chapters", time.Date(2026, 4, 10, 14, 0, 0, 0, time.UTC))
	if err := store.ReplaceArchiveChapters(ctx, missing.ID, []db.ArchiveChapter{{
		ArchiveID:  missing.ID,
		OffsetMS:   0,
		DurationMS: missing.DurationMS,
		Title:      missing.Title,
	}}); err != nil {
		t.Fatalf("ReplaceArchiveChapters(placeholder): %v", err)
	}

	withData := createTestArchive(t, store, "Has chapters", time.Date(2026, 4, 9, 14, 0, 0, 0, time.UTC))
	if err := store.ReplaceArchiveChapters(ctx, withData.ID, []db.ArchiveChapter{{
		ArchiveID:  withData.ID,
		OffsetMS:   0,
		DurationMS: withData.DurationMS,
		GameID:     "509658",
		GameName:   "Just Chatting",
		Title:      "Games and shit!",
	}}); err != nil {
		t.Fatalf("ReplaceArchiveChapters(real): %v", err)
	}

	archives, err := store.ListArchivesMissingChapterData(ctx, 0)
	if err != nil {
		t.Fatalf("ListArchivesMissingChapterData: %v", err)
	}
	foundMissing := false
	foundWithData := false
	for _, arch := range archives {
		switch arch.ID {
		case missing.ID:
			foundMissing = true
		case withData.ID:
			foundWithData = true
		}
	}
	if !foundMissing {
		t.Errorf("placeholder archive %s was not listed as missing chapters", missing.ID)
	}
	if foundWithData {
		t.Errorf("archive %s with game chapters should not be listed as missing", withData.ID)
	}

	limited, err := store.ListArchivesMissingChapterData(ctx, 1)
	if err != nil {
		t.Fatalf("ListArchivesMissingChapterData(limit 1): %v", err)
	}
	if len(limited) != 1 {
		t.Errorf("len(limited) = %d, want 1", len(limited))
	}
}
