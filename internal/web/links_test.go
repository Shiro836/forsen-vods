package web

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
)

func TestParseLinksFilterAndPageURL(t *testing.T) {
	// Defaults.
	state, dbf := parseLinksFilter(url.Values{})
	if state.Kind != "all" || state.Sort != db.LinkSortDate || state.Dir != db.SortDirDesc {
		t.Fatalf("unexpected default state: %+v", state)
	}
	if state.HasFilters() || state.HasAnyCustom() {
		t.Fatalf("expected default state to have no active filters/custom sort")
	}
	if got := state.PageURL(1); got != "/links" {
		t.Errorf("default PageURL(1) = %q, want /links", got)
	}
	if got := state.PageURL(3); got != "/links?page=3" {
		t.Errorf("default PageURL(3) = %q, want /links?page=3", got)
	}
	if dbf.Sort != db.LinkSortDate || dbf.Dir != db.SortDirDesc || dbf.Page != 1 {
		t.Fatalf("unexpected default dbFilter: %+v", dbf)
	}

	// Combined filters + invalid values ignored.
	q := url.Values{
		"q":           {"  cats  "},
		"channel":     {"Juno"},
		"from":        {"2026-12-01"},
		"to":          {"2026-12-18"},
		"kind":        {"YOUTUBE"},
		"source":      {"manual"},
		"duration":    {"medium"},
		"min_watched": {"120"},
		"sort":        {"views"},
		"dir":         {"asc"},
		"page":        {"2"},
	}
	state, dbf = parseLinksFilter(q)
	if !state.HasFilters() || !state.HasAnyCustom() {
		t.Fatalf("expected active filters on %+v", state)
	}
	if dbf.Query != "cats" || dbf.Channel != "Juno" || dbf.Kind != db.LinkKindYouTube {
		t.Fatalf("unexpected dbFilter basics: %+v", dbf)
	}
	if dbf.Duration != db.LinkDurationMedium || dbf.MinWatchedMS != 120_000 {
		t.Fatalf("unexpected dbFilter duration/watched: %+v", dbf)
	}
	if dbf.DateFrom == nil || dbf.DateFrom.Format(time.RFC3339) != "2026-12-01T00:00:00Z" {
		t.Fatalf("unexpected DateFrom: %v", dbf.DateFrom)
	}
	if dbf.DateTo == nil || dbf.DateTo.Format(time.RFC3339) != "2026-12-19T00:00:00Z" {
		t.Fatalf("unexpected DateTo (exclusive next day): %v", dbf.DateTo)
	}
	if dbf.Sort != db.LinkSortViews || dbf.Dir != db.SortDirAsc || dbf.Page != 2 {
		t.Fatalf("unexpected sort/dir/page: %+v", dbf)
	}

	pageURL := state.PageURL(4)
	parsed, err := url.Parse(pageURL)
	if err != nil {
		t.Fatalf("parse PageURL: %v", err)
	}
	for k, want := range map[string]string{
		"q":           "cats",
		"channel":     "Juno",
		"from":        "2026-12-01",
		"to":          "2026-12-18",
		"kind":        "youtube",
		"duration":    "medium",
		"min_watched": "120",
		"sort":        "views",
		"dir":         "asc",
		"page":        "4",
	} {
		if got := parsed.Query().Get(k); got != want {
			t.Errorf("PageURL param %q = %q, want %q", k, got, want)
		}
	}

	// Sort-only change marks HasAnyCustom without HasFilters.
	sortOnly, _ := parseLinksFilter(url.Values{"sort": {"views"}})
	if sortOnly.HasFilters() || !sortOnly.HasAnyCustom() {
		t.Errorf("sortOnly HasFilters=%v HasAnyCustom=%v, want false/true", sortOnly.HasFilters(), sortOnly.HasAnyCustom())
	}

	// Invalid values fall back to safe defaults.
	bad, badDB := parseLinksFilter(url.Values{
		"from":        {"not-a-date"},
		"to":          {"2026-99-99"},
		"kind":        {"bogus"},
		"source":      {"bogus"},
		"duration":    {"bogus"},
		"min_watched": {"-5"},
		"sort":        {"sql_injection; DROP TABLE"},
		"dir":         {"sideways"},
		"page":        {"0"},
	})
	if bad.Sort != db.LinkSortDate || bad.Dir != db.SortDirDesc || badDB.DateFrom != nil || badDB.DateTo != nil || badDB.MinWatchedMS != 0 || badDB.Page != 1 {
		t.Fatalf("invalid inputs not sanitized: state=%+v db=%+v", bad, badDB)
	}
}

func TestFormatViews(t *testing.T) {
	cases := []struct {
		in   int64
		want string
	}{
		{-1, "0"},
		{0, "0"},
		{812, "812"},
		{1000, "1K"},
		{1500, "1.5K"},
		{45_300, "45.3K"},
		{120_400, "120K"},
		{1_000_000, "1M"},
		{2_340_000, "2.3M"},
		{1_500_000_000, "1.5B"},
	}
	for _, tc := range cases {
		if got := formatViews(tc.in); got != tc.want {
			t.Errorf("formatViews(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestHandleLinksFiltersAndViewsRendering(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "test-secret-key-for-links-tests-1234"
	cfg.PublicBaseURL = "https://vods.forsen.fun"

	archID := uuid.New()
	linkID := uuid.New()
	views := int64(2_340_000)

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archID: {
				ID:        archID,
				Title:     "React Stream",
				Status:    db.StatusReady,
				StartedAt: time.Date(2026, 12, 18, 15, 0, 0, 0, time.UTC),
			},
		},
		links: map[uuid.UUID]*db.ArchiveLink{
			linkID: {
				ID:               linkID,
				ArchiveID:        archID,
				Kind:             db.LinkKindYouTube,
				Source:           db.LinkSourceAuto,
				YouTubeID:        "dQw4w9WgXcQ",
				URL:              "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
				Title:            "Viral Video",
				ChannelName:      "Juno",
				ChannelAvatarKey: "assets/yt/ch/UCjuno.jpg",
				WatchedMS:        60_000,
				YTViewCount:      &views,
			},
		},
		linkOrder: []uuid.UUID{linkID},
		linkChannels: []db.LinkChannelOption{
			{ChannelName: "Juno", AvatarKey: "assets/yt/ch/UCjuno.jpg", LinkCount: 4},
			{ChannelName: "NoAvatarChan", LinkCount: 1},
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/links?channel=Juno&from=2026-12-01&to=2026-12-18&sort=views&dir=asc&duration=short&min_watched=60", nil)
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /links status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, needle := range []string{
		"2.3M views",
		"/media/assets/yt/ch/UCjuno.jpg",
		`id="lfb-filters-menu"`,
		`id="lfb-sort-menu"`,
		`id="lfb-sub-channel"`,
		`data-chip="channel"`,
		`data-chip="date"`,
		`data-chip="duration"`,
		`data-chip="min_watched"`,
		"2026-12-01",
		"Under 2m",
		"1m&#43;",
		`class="lfb-sort-label">Views<`,
	} {
		if !strings.Contains(body, needle) {
			t.Errorf("GET /links body missing %q", needle)
		}
	}
	if fdb.lastLinkFilter.Channel != "Juno" || fdb.lastLinkFilter.Sort != db.LinkSortViews || fdb.lastLinkFilter.Dir != db.SortDirAsc {
		t.Errorf("lastLinkFilter = %+v, unexpected", fdb.lastLinkFilter)
	}

	// Channels partial returns avatar + count and filters by channel_q.
	chRec := httptest.NewRecorder()
	srv.ServeHTTP(chRec, httptest.NewRequest(http.MethodGet, "/links/partials/channels?channel_q=jun&channel=Juno", nil))
	if chRec.Code != http.StatusOK {
		t.Fatalf("GET /links/partials/channels status = %d, want 200", chRec.Code)
	}
	chBody := chRec.Body.String()
	if !strings.Contains(chBody, "/media/assets/yt/ch/UCjuno.jpg") || !strings.Contains(chBody, `aria-checked="true"`) || strings.Contains(chBody, "NoAvatarChan") {
		t.Errorf("unexpected channels partial body: %s", chBody)
	}
}

func TestHandleVODsFiltersAndGamesPicker(t *testing.T) {
	cfg := config.Defaults()
	cfg.SessionSecret = "test-secret-key-for-vods-tests-1234"
	cfg.PublicBaseURL = "https://vods.forsen.fun"

	archID := uuid.New()
	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archID: {
				ID:         archID,
				Title:      "WoW Raids",
				Status:     db.StatusReady,
				DurationMS: 4 * 3600 * 1000,
				StartedAt:  time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC),
			},
		},
		chapters: map[uuid.UUID][]db.ArchiveChapter{
			archID: {
				{GameName: "World of Warcraft", BoxArtURL: "https://static-cdn.jtvnw.net/ttv-boxart/18122-{width}x{height}.jpg"},
			},
		},
		games: []db.GameOption{
			{GameName: "World of Warcraft", BoxArtURL: "https://static-cdn.jtvnw.net/ttv-boxart/18122-{width}x{height}.jpg", ArchiveCount: 22},
			{GameName: "Just Chatting", BoxArtURL: "https://static-cdn.jtvnw.net/ttv-boxart/509658-{width}x{height}.jpg", ArchiveCount: 48},
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vods?game=World+of+Warcraft&duration=normal&sort=duration&dir=asc", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, needle := range []string{
		`id="vfb-filters-menu"`,
		`id="vfb-sort-menu"`,
		`id="vfb-sub-game"`,
		`data-chip="game"`,
		`data-chip="duration"`,
		"18122-40x53.jpg",
		"5–7h",
		`class="lfb-sort-label">Duration<`,
	} {
		if !strings.Contains(body, needle) {
			t.Errorf("GET /vods body missing %q", needle)
		}
	}
	if fdb.lastArchiveFilter.Game != "World of Warcraft" || fdb.lastArchiveFilter.Duration != db.ArchiveDurationNormal || fdb.lastArchiveFilter.Sort != db.ArchiveSortDuration || fdb.lastArchiveFilter.Dir != db.SortDirAsc {
		t.Errorf("lastArchiveFilter = %+v", fdb.lastArchiveFilter)
	}

	gRec := httptest.NewRecorder()
	srv.ServeHTTP(gRec, httptest.NewRequest(http.MethodGet, "/vods/partials/games?game_q=war&game=World+of+Warcraft", nil))
	if gRec.Code != http.StatusOK {
		t.Fatalf("GET /vods/partials/games status = %d, want 200", gRec.Code)
	}
	gBody := gRec.Body.String()
	if !strings.Contains(gBody, "18122-40x53.jpg") || !strings.Contains(gBody, "lfb-avatar-rect") || !strings.Contains(gBody, `aria-checked="true"`) || strings.Contains(gBody, "Just Chatting") {
		t.Errorf("unexpected games partial body: %s", gBody)
	}
}

func TestBuildPagination(t *testing.T) {
	urlFn := func(p int) string {
		if p <= 1 {
			return "/links"
		}
		return "/links?page=" + strconv.Itoa(p)
	}
	renderTokens := func(d paginationData) string {
		parts := make([]string, 0, len(d.Items))
		for _, it := range d.Items {
			if it.Ellipsis {
				parts = append(parts, "...")
			} else if it.Current {
				parts = append(parts, "["+strconv.Itoa(it.Page)+"]")
			} else {
				parts = append(parts, strconv.Itoa(it.Page))
			}
		}
		return strings.Join(parts, " ")
	}

	if got := buildPagination("Links pages", "#g", "/links", 1, 1, nil, urlFn); got.TotalPages != 0 || len(got.Items) != 0 {
		t.Fatalf("totalPages=1 expected empty pagination, got %+v", got)
	}

	cases := []struct {
		page, total int
		want        string
	}{
		{1, 2, "[1] 2"},
		{2, 2, "1 [2]"},
		{5, 9, "1 2 3 4 [5] 6 7 8 9"},
		{1, 10, "[1] 2 3 4 5 6 7 ... 10"},
		{5, 10, "1 2 3 4 [5] 6 7 ... 10"},
		{6, 10, "1 ... 4 5 [6] 7 8 9 10"},
		{1, 29, "[1] 2 3 4 5 6 7 ... 29"},
		{5, 29, "1 2 3 4 [5] 6 7 ... 29"},
		{6, 29, "1 ... 4 5 [6] 7 8 ... 29"},
		{15, 29, "1 ... 13 14 [15] 16 17 ... 29"},
		{24, 29, "1 ... 22 23 [24] 25 26 ... 29"},
		{25, 29, "1 ... 23 24 [25] 26 27 28 29"},
		{29, 29, "1 ... 23 24 25 26 27 28 [29]"},
	}
	for _, tc := range cases {
		got := buildPagination("Links pages", "#g", "/links", tc.page, tc.total, nil, urlFn)
		if tok := renderTokens(got); tok != tc.want {
			t.Errorf("buildPagination(%d, %d) = %q, want %q", tc.page, tc.total, tok, tc.want)
		}
		if tc.total > 9 && len(got.Items) != 9 {
			t.Errorf("buildPagination(%d, %d) slot count = %d, want constant 9", tc.page, tc.total, len(got.Items))
		}
	}

	hidden := []hiddenParam{{Name: "channel", Value: "Forsen"}}
	mid := buildPagination("Links pages", "#g", "/links", 2, 5, hidden, urlFn)
	if !mid.HasPrev || mid.PrevURL != "/links" || !mid.HasNext || mid.NextURL != "/links?page=3" || mid.Action != "/links" || len(mid.HiddenFields) != 1 {
		t.Errorf("unexpected prev/next: %+v", mid)
	}
}
