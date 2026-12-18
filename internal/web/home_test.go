package web

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
)

func TestHomePageLatestLinksVariantsAndNavigation(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	olderID := uuid.New()
	latestID := uuid.New()
	latestStarted := time.Date(2026, 12, 18, 18, 0, 0, 0, time.UTC)
	olderStarted := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)

	makeFixture := func(linkCount int) *fakeDB {
		views := int64(235_000)
		fdb := &fakeDB{
			archives: map[uuid.UUID]*db.Archive{
				latestID: {
					ID:          latestID,
					Title:       "Games and shit!",
					Status:      db.StatusReady,
					ActiveCodec: db.CodecAV1,
					StartedAt:   latestStarted,
					DurationMS:  6 * 3600 * 1000,
				},
				olderID: {
					ID:          olderID,
					Title:       "Games and shit!",
					Status:      db.StatusReady,
					ActiveCodec: db.CodecAV1,
					StartedAt:   olderStarted,
					DurationMS:  5 * 3600 * 1000,
				},
			},
			chapters: map[uuid.UUID][]db.ArchiveChapter{
				latestID: {
					{ID: 1, ArchiveID: latestID, OffsetMS: 0, GameName: "Just Chatting", BoxArtURL: "https://static-cdn.jtvnw.net/ttv-boxart/509658-{width}x{height}.jpg"},
					{ID: 2, ArchiveID: latestID, OffsetMS: 2700_000, GameName: "World of Warcraft", BoxArtURL: "https://static-cdn.jtvnw.net/ttv-boxart/18122-{width}x{height}.jpg"},
				},
				olderID: {
					{ID: 3, ArchiveID: olderID, OffsetMS: 0, GameName: "Just Chatting"},
					{ID: 4, ArchiveID: olderID, OffsetMS: 1800_000, GameName: "Counter-Strike", BoxArtURL: "https://static-cdn.jtvnw.net/ttv-boxart/32399-{width}x{height}.jpg"},
				},
			},
			links: map[uuid.UUID]*db.ArchiveLink{},
		}
		for i := 1; i <= linkCount; i++ {
			lid := uuid.New()
			fdb.links[lid] = &db.ArchiveLink{
				ID:               lid,
				ArchiveID:        latestID,
				Kind:             db.LinkKindYouTube,
				Source:           db.LinkSourceAuto,
				YouTubeID:        fmt.Sprintf("ytvid%06d", i),
				URL:              fmt.Sprintf("https://www.youtube.com/watch?v=ytvid%06d", i),
				Title:            fmt.Sprintf("Reaction Video #%d", i),
				ChannelName:      fmt.Sprintf("Channel %d", i),
				ChannelAvatarKey: fmt.Sprintf("assets/yt/ch/ch%d.jpg", i),
				ThumbnailKey:     fmt.Sprintf("assets/yt/ytvid%06d.jpg", i),
				StartMS:          int64(i * 60_000),
				EndMS:            int64(i*60_000 + 180_000),
				WatchedMS:        180_000,
				YTDurationMS:     600_000,
				YTViewCount:      &views,
			}
			fdb.linkOrder = append(fdb.linkOrder, lid)
		}
		return fdb
	}

	t.Run("0 links renders clean empty state with latest stream date and games", func(t *testing.T) {
		srv := newTestServer(t, cfg, makeFixture(0), &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET / status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		for _, want := range []string{
			`sse-connect="/sse?topic=live,archives,links"`,
			`class="side-tab tab-active" href="/" hx-get="/" aria-current="page">Home</a>`,
			`Latest Stream Links`,
			`Dec 18, 2026`,
			`No links watched on the latest stream.`,
			`href="/links"`,
			`href="/vods?game=World%20of%20Warcraft"`,
			`Counter-Strike`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("GET / (0 links) missing %q", want)
			}
		}
		// Recent Games must exclude Just Chatting.
		gamesIdx := strings.Index(body, `id="home-games-section"`)
		streamsIdx := strings.Index(body, `id="home-streams-section"`)
		if gamesIdx == -1 || streamsIdx == -1 || strings.Contains(body[gamesIdx:streamsIdx], "Just Chatting") {
			t.Errorf("Recent Games section must exclude Just Chatting")
		}
	})

	t.Run("1 link renders compact card without noisy view counts", func(t *testing.T) {
		srv := newTestServer(t, cfg, makeFixture(1), &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET / status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		for _, want := range []string{
			`Reaction Video #1`,
			`Channel 1`,
			`03:00 / 10:00`,
			`1 link`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("GET / (1 link) missing %q", want)
			}
		}
		if strings.Contains(body, "235K views") || strings.Contains(body, "views") {
			t.Errorf("compact home link cards must omit noisy view counts")
		}
		if strings.Contains(body, "View all") {
			t.Errorf("1 link should not show overflow footer link")
		}
	})

	t.Run("12 links caps home list at 10 newest-watched with overflow link", func(t *testing.T) {
		srv := newTestServer(t, cfg, makeFixture(12), &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET / status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "Reaction Video #12") || !strings.Contains(body, "Reaction Video #3") {
			t.Errorf("expected newest 10 links (#12..#3) to be rendered")
		}
		if strings.Contains(body, "Reaction Video #2<") || strings.Contains(body, "Reaction Video #1<") {
			t.Errorf("older links beyond cap 10 should not be rendered on home")
		}
		if !strings.Contains(body, fmt.Sprintf(`href="/vod/%s#links"`, latestID)) || !strings.Contains(body, "View all 12 links from this stream") {
			t.Errorf("expected overflow footer link to all 12 links on VOD")
		}
	})

	t.Run("Home SSE partials render standalone fragments", func(t *testing.T) {
		srv := newTestServer(t, cfg, makeFixture(2), &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
		for _, tc := range []struct {
			path string
			want string
		}{
			{"/partials/home/links", `id="home-links-section"`},
			{"/partials/home/games", `id="home-games-section"`},
			{"/partials/home/streams", `id="home-streams-section"`},
		} {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			body := rec.Body.String()
			if rec.Code != http.StatusOK || strings.Contains(body, "<!DOCTYPE html>") || !strings.Contains(body, tc.want) {
				t.Errorf("GET %s = %d; want fragment containing %q", tc.path, rec.Code, tc.want)
			}
		}
	})

	t.Run("Watch page header nav includes Home link", func(t *testing.T) {
		srv := newTestServer(t, cfg, makeFixture(1), &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+latestID.String(), nil))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `class="btn-1 header-nav-link" href="/">Home</a>`) {
			t.Errorf("watch page header nav missing Home link (status=%d)", rec.Code)
		}
	})
}

func TestVODsGameFilterJumpsToChapterTimestamp(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	laterWowID := uuid.New()
	zeroWowID := uuid.New()
	t1 := time.Date(2026, 12, 18, 18, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 17, 18, 0, 0, 0, time.UTC)

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			laterWowID: {
				ID:          laterWowID,
				Title:       "Intro then WoW",
				Status:      db.StatusReady,
				ActiveCodec: db.CodecAV1,
				StartedAt:   t1,
				DurationMS:  6 * 3600 * 1000,
			},
			zeroWowID: {
				ID:          zeroWowID,
				Title:       "Immediate WoW",
				Status:      db.StatusReady,
				ActiveCodec: db.CodecAV1,
				StartedAt:   t2,
				DurationMS:  5 * 3600 * 1000,
			},
		},
		chapters: map[uuid.UUID][]db.ArchiveChapter{
			laterWowID: {
				{ID: 1, ArchiveID: laterWowID, OffsetMS: 0, GameName: "Just Chatting"},
				{ID: 2, ArchiveID: laterWowID, OffsetMS: 2700_000, GameName: "World of Warcraft"},
				{ID: 3, ArchiveID: laterWowID, OffsetMS: 7200_000, GameName: "World of Warcraft"},
			},
			zeroWowID: {
				{ID: 4, ArchiveID: zeroWowID, OffsetMS: 0, GameName: "World of Warcraft"},
			},
		},
		games: []db.GameOption{
			{GameID: "18122", GameName: "World of Warcraft", ArchiveCount: 2},
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})

	// 1. Filtered by World of Warcraft: laterWowID jumps to ?t=2700; zeroWowID stays clean /vod/<id> without ?t=0.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vods?game=World+of+Warcraft", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods?game=World+of+Warcraft status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	wantJumpHref := fmt.Sprintf(`href="/vod/%s?t=2700"`, laterWowID)
	if !strings.Contains(body, wantJumpHref) {
		t.Errorf("expected filtered VOD card to jump to first WoW chapter (%s)", wantJumpHref)
	}
	if !strings.Contains(body, "Starts at 45:00") {
		t.Errorf("expected filtered VOD card to display Starts at 45:00")
	}
	if !strings.Contains(body, `class="game-pill is-active"`) {
		t.Errorf("expected matching game pill to have is-active class")
	}
	if strings.Contains(body, fmt.Sprintf(`href="/vod/%s?t=0"`, zeroWowID)) {
		t.Errorf("chapter at offset 0 should not append ?t=0")
	}
	if !strings.Contains(body, fmt.Sprintf(`href="/vod/%s"`, zeroWowID)) {
		t.Errorf("expected zero-offset WoW VOD card to link cleanly to /vod/%s", zeroWowID)
	}

	// 2. Unfiltered /vods: no ?t= parameter appended.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vods", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods status = %d, want 200", rec.Code)
	}
	unfiltered := rec.Body.String()
	if strings.Contains(unfiltered, "?t=2700") || strings.Contains(unfiltered, "Starts at") {
		t.Errorf("unfiltered /vods must not append chapter jump ?t= or Starts at")
	}
}
