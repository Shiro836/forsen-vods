package db

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestEmbeddedMigrationSQL(t *testing.T) {
	data, err := fs.ReadFile(migrationsFS, "migrations/001_init.sql")
	if err != nil {
		t.Fatalf("read embedded 001_init.sql: %v", err)
	}
	sqlText := string(data)

	required := []string{
		"CREATE TABLE archives",
		"CHECK (width >= 1920)",
		"CHECK (height >= 1080)",
		"idx_archives_single_active_recording",
		"CREATE TABLE archive_chapters",
		"CREATE TABLE archive_viewer_samples",
		"CREATE TABLE games",
		"CREATE TABLE emote_assets",
		"CREATE TABLE transcode_jobs",
		"CREATE TABLE clip_jobs",
	}
	for _, needle := range required {
		if !strings.Contains(sqlText, needle) {
			t.Errorf("001_init.sql missing expected DDL fragment %q", needle)
		}
	}

	dropData, err := fs.ReadFile(migrationsFS, "migrations/004_drop_legacy_transcode_jobs.sql")
	if err != nil {
		t.Fatalf("read embedded 004_drop_legacy_transcode_jobs.sql: %v", err)
	}
	if !strings.Contains(string(dropData), "DROP TABLE IF EXISTS transcode_jobs") {
		t.Errorf("004_drop_legacy_transcode_jobs.sql missing DROP TABLE IF EXISTS transcode_jobs")
	}

	hardenData, err := fs.ReadFile(migrationsFS, "migrations/006_schema_hardening.sql")
	if err != nil {
		t.Fatalf("read embedded 006_schema_hardening.sql: %v", err)
	}
	hardenSQL := string(hardenData)
	hardenRequired := []string{
		"CREATE EXTENSION IF NOT EXISTS pg_trgm",
		"DROP INDEX IF EXISTS idx_archive_chapters_archive_offset",
		"DROP INDEX IF EXISTS idx_permissions_twitch_user_id",
		"DROP INDEX IF EXISTS idx_jobs_blocked",
		"DROP INDEX IF EXISTS idx_archive_links_created",
		"DROP INDEX IF EXISTS idx_jobs_batch",
		"av1_promoted_at TIMESTAMPTZ",
		"idx_archives_h264_cleanup",
		"idx_archives_title_trgm",
		"idx_archive_chapters_game_name_lower",
		"idx_archive_links_title_trgm",
		"lease_expires_at TIMESTAMPTZ",
		"idx_jobs_running_lease",
		"notify_jobs_wakeup",
		"revoked_by TEXT",
		"revoked_at TIMESTAMPTZ",
		"CREATE TABLE clips",
		"DROP TABLE clip_jobs",
	}
	for _, needle := range hardenRequired {
		if !strings.Contains(hardenSQL, needle) {
			t.Errorf("006_schema_hardening.sql missing expected DDL fragment %q", needle)
		}
	}

	viewsData, err := fs.ReadFile(migrationsFS, "migrations/007_archive_links_views.sql")
	if err != nil {
		t.Fatalf("read embedded 007_archive_links_views.sql: %v", err)
	}
	viewsSQL := string(viewsData)
	for _, needle := range []string{
		"yt_view_count BIGINT",
		"idx_archive_links_channel_name_lower",
		"idx_archive_links_yt_view_count",
	} {
		if !strings.Contains(viewsSQL, needle) {
			t.Errorf("007_archive_links_views.sql missing expected DDL fragment %q", needle)
		}
	}

	avatarData, err := fs.ReadFile(migrationsFS, "migrations/008_archive_links_channel_avatar.sql")
	if err != nil {
		t.Fatalf("read embedded 008_archive_links_channel_avatar.sql: %v", err)
	}
	if !strings.Contains(string(avatarData), "channel_avatar_key TEXT") {
		t.Errorf("008_archive_links_channel_avatar.sql missing channel_avatar_key column")
	}
}

func TestComputeShiftedOffset(t *testing.T) {
	shifts := []OffsetShift{
		{PreStitchOffsetMS: 0, DeltaMS: 30_000},       // 30s prefix gap
		{PreStitchOffsetMS: 120_000, DeltaMS: 60_000}, // 60s mid-stream gap at pre-stitch 2m
		{PreStitchOffsetMS: 300_000, DeltaMS: 15_000}, // 15s second mid-stream gap at pre-stitch 5m
	}

	cases := []struct {
		in   int64
		want int64
	}{
		{0, 30_000},
		{60_000, 90_000},
		{119_999, 149_999},
		{120_000, 210_000},
		{299_999, 389_999},
		{300_000, 405_000},
		{600_000, 705_000},
	}
	for _, tc := range cases {
		if got := ComputeShiftedOffset(tc.in, shifts); got != tc.want {
			t.Errorf("ComputeShiftedOffset(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}

	// Negative shift clamps cleanly at 0.
	if got := ComputeShiftedOffset(5_000, []OffsetShift{{PreStitchOffsetMS: 0, DeltaMS: -10_000}}); got != 0 {
		t.Errorf("ComputeShiftedOffset clamp = %d, want 0", got)
	}
}

func TestMatchAutoLinksPreservesUUIDs(t *testing.T) {
	idFirst := uuid.New()
	idSecond := uuid.New()
	idRemoved := uuid.New()

	existing := []ArchiveLink{
		{ID: idFirst, YouTubeID: "dQw4w9WgXcQ", StartMS: 60_000, EndMS: 120_000, Title: "Old Title 1"},
		{ID: idSecond, YouTubeID: "dQw4w9WgXcQ", StartMS: 600_000, EndMS: 660_000, Title: "Old Title 2"},
		{ID: idRemoved, YouTubeID: "removed1234", StartMS: 200_000, EndMS: 240_000, Title: "Removed"},
	}

	incoming := []ArchiveLink{
		// Slightly shifted match for idSecond (same video watched twice in stream)
		{YouTubeID: "dQw4w9WgXcQ", StartMS: 602_000, EndMS: 665_000, Title: "Updated Title 2"},
		// Shifted match for idFirst
		{YouTubeID: "dQw4w9WgXcQ", StartMS: 61_000, EndMS: 125_000, Title: "Updated Title 1"},
		// Brand-new video
		{YouTubeID: "newVideo123", StartMS: 900_000, EndMS: 960_000, Title: "Brand New"},
	}

	updates, inserts, deleteIDs := matchAutoLinks(existing, incoming)
	if len(updates) != 2 {
		t.Fatalf("updates = %d, want 2", len(updates))
	}
	if len(inserts) != 1 || inserts[0].YouTubeID != "newVideo123" {
		t.Fatalf("inserts = %+v, want 1 newVideo123", inserts)
	}
	if len(deleteIDs) != 1 || deleteIDs[0] != idRemoved {
		t.Fatalf("deleteIDs = %v, want [%s]", deleteIDs, idRemoved)
	}

	updatedTitles := make(map[uuid.UUID]string, len(updates))
	for _, u := range updates {
		updatedTitles[u.existingID] = u.incoming.Title
	}
	if updatedTitles[idFirst] != "Updated Title 1" {
		t.Errorf("idFirst matched wrong incoming title: %q", updatedTitles[idFirst])
	}
	if updatedTitles[idSecond] != "Updated Title 2" {
		t.Errorf("idSecond matched wrong incoming title: %q", updatedTitles[idSecond])
	}
}

func TestExtractYouTubeIDFromQuery(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42s", "dQw4w9WgXcQ"},
		{"http://m.youtube.com/watch?list=PL123&v=abc_DEF-012", "abc_DEF-012"},
		{"https://youtu.be/dQw4w9WgXcQ?si=xyz", "dQw4w9WgXcQ"},
		{"youtu.be/dQw4w9WgXcQ", "dQw4w9WgXcQ"},
		{"https://www.youtube.com/shorts/9bZkp7q19f0", "9bZkp7q19f0"},
		{"https://www.youtube.com/live/9bZkp7q19f0?feature=share", "9bZkp7q19f0"},
		{"https://www.youtube.com/embed/9bZkp7q19f0", "9bZkp7q19f0"},
		{"plain search query", ""},
		{"https://twitch.tv/forsen", ""},
		{"https://youtube.com/watch?v=short", ""},
	}
	for _, tc := range cases {
		if got := extractYouTubeIDFromQuery(tc.in); got != tc.want {
			t.Errorf("extractYouTubeIDFromQuery(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestClipAndLinkValidation(t *testing.T) {
	c := Clip{Format: ClipModeH264}
	if c.Mode() != ClipModeH264 {
		t.Fatalf("Clip.Mode() = %q, want %q", c.Mode(), ClipModeH264)
	}

	var s Store
	ctx := context.Background()
	if _, err := s.CreateClip(ctx, CreateClipParams{}); err == nil {
		t.Error("CreateClip with empty archive_id/job_id expected error")
	}
	if _, err := s.UpdateArchiveLink(ctx, uuid.New(), UpdateArchiveLinkParams{StartMS: -1, EndMS: 10}); err == nil {
		t.Error("UpdateArchiveLink negative start_ms expected error")
	}
	if _, err := s.UpdateArchiveLink(ctx, uuid.New(), UpdateArchiveLinkParams{StartMS: 50, EndMS: 40}); err == nil {
		t.Error("UpdateArchiveLink end_ms < start_ms expected error")
	}
	if n, err := s.CountActiveClipsByUser(ctx, "   "); err != nil || n != 0 {
		t.Errorf("CountActiveClipsByUser(blank) = (%d, %v), want (0, nil)", n, err)
	}

	if _, err := s.FindReusableClip(ctx, uuid.Nil, 0, 1000, ClipModeCopy); !errors.Is(err, ErrNotFound) {
		t.Errorf("FindReusableClip(nil archive) err = %v, want ErrNotFound", err)
	}
	if _, err := s.FindReusableClip(ctx, uuid.New(), 1000, 1000, ClipModeCopy); !errors.Is(err, ErrNotFound) {
		t.Errorf("FindReusableClip(empty range) err = %v, want ErrNotFound", err)
	}
	if _, err := s.FindReusableClip(ctx, uuid.New(), 0, 1000, "   "); !errors.Is(err, ErrNotFound) {
		t.Errorf("FindReusableClip(blank format) err = %v, want ErrNotFound", err)
	}
	reusableSQL, reusableArgs, err := buildFindReusableClipQuery(uuid.New(), 1000, 5000, ClipModeCopy).ToSql()
	if err != nil {
		t.Fatalf("buildFindReusableClipQuery.ToSql: %v", err)
	}
	if len(reusableArgs) != 8 {
		t.Errorf("buildFindReusableClipQuery args = %d, want 8", len(reusableArgs))
	}
	if strings.Contains(reusableSQL, "?") {
		t.Errorf("unexpected '?' placeholder in reusableSQL: %s", reusableSQL)
	}
	for _, needle := range []string{
		"status IN (",
		"file_path <>",
		"expires_at > NOW() + interval '1 hour'",
		"ORDER BY CASE status WHEN 'ready' THEN 0 WHEN 'running' THEN 1 ELSE 2 END, created_at DESC",
		"$1", "$8",
	} {
		if !strings.Contains(reusableSQL, needle) {
			t.Errorf("reusableSQL missing clause %q in %s", needle, reusableSQL)
		}
	}
}

func TestBuildLinksFeedQueries(t *testing.T) {
	// Default ordering: newest stream first, AND newest link within each stream first.
	_, defaultSQLBuilder := buildLinksFeedQueries(LinkFilter{}, 24, 0)
	defaultSQL, defaultArgs, err := defaultSQLBuilder.ToSql()
	if err != nil {
		t.Fatalf("default ToSql: %v", err)
	}
	if len(defaultArgs) != 0 {
		t.Errorf("default args = %d, want 0", len(defaultArgs))
	}
	wantDefaultOrder := "ORDER BY a.started_at DESC, l.start_ms DESC, l.created_at DESC, l.id DESC"
	if !strings.Contains(defaultSQL, wantDefaultOrder) {
		t.Errorf("defaultSQL = %s, want %q", defaultSQL, wantDefaultOrder)
	}

	// Combined filters + views ASC ordering.
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	archID := uuid.New()
	countQ, listQ := buildLinksFeedQueries(LinkFilter{
		Query:        "https://youtu.be/dQw4w9WgXcQ",
		Kind:         LinkKindYouTube,
		Channel:      "Juno",
		Tag:          "music",
		DateFrom:     &from,
		DateTo:       &to,
		Duration:     LinkDurationMedium,
		MinWatchedMS: 120_000,
		ArchiveID:    &archID,
		Sort:         LinkSortViews,
		Dir:          SortDirAsc,
	}, 24, 48)
	listSQL, listArgs, err := listQ.ToSql()
	if err != nil {
		t.Fatalf("filtered list ToSql: %v", err)
	}
	countSQL, countArgs, err := countQ.ToSql()
	if err != nil {
		t.Fatalf("filtered count ToSql: %v", err)
	}
	if len(listArgs) != len(countArgs) {
		t.Errorf("listArgs (%d) != countArgs (%d)", len(listArgs), len(countArgs))
	}
	if strings.Contains(listSQL, "?") || strings.Contains(countSQL, "?") {
		t.Errorf("unexpected '?' placeholder in dollar-formatted SQL:\nlist=%s\ncount=%s", listSQL, countSQL)
	}
	for _, needle := range []string{
		"l.youtube_id = $1",
		"l.kind =",
		"l.channel_name ILIKE",
		"lower(l.tag) = lower(",
		"a.started_at >=",
		"a.started_at <",
		"l.yt_duration_ms >=",
		"l.yt_duration_ms <",
		"l.watched_ms >=",
		"l.archive_id =",
		"ORDER BY l.yt_view_count ASC NULLS LAST, a.started_at DESC, l.start_ms DESC, l.id DESC",
		"LIMIT 24 OFFSET 48",
	} {
		if !strings.Contains(listSQL, needle) {
			t.Errorf("listSQL missing %q in:\n%s", needle, listSQL)
		}
	}

	// Verify all other sort modes.
	sortCases := []struct {
		sort, dir, want string
	}{
		{LinkSortDate, SortDirAsc, "ORDER BY a.started_at ASC, l.start_ms ASC, l.created_at ASC, l.id ASC"},
		{LinkSortViews, SortDirDesc, "ORDER BY l.yt_view_count DESC NULLS LAST"},
		{LinkSortWatched, SortDirDesc, "ORDER BY l.watched_ms DESC"},
		{LinkSortDuration, SortDirAsc, "ORDER BY NULLIF(l.yt_duration_ms, 0) ASC NULLS LAST"},
		{LinkSortTitle, SortDirAsc, "ORDER BY lower(l.title) ASC"},
		{LinkSortChannel, SortDirAsc, "ORDER BY lower(NULLIF(l.channel_name, '')) ASC NULLS LAST"},
	}
	for _, tc := range sortCases {
		_, b := buildLinksFeedQueries(LinkFilter{Sort: tc.sort, Dir: tc.dir}, 10, 0)
		got, _, err := b.ToSql()
		if err != nil {
			t.Fatalf("sort (%s,%s) ToSql: %v", tc.sort, tc.dir, err)
		}
		if !strings.Contains(got, tc.want) {
			t.Errorf("sort (%s,%s) SQL missing %q:\n%s", tc.sort, tc.dir, tc.want, got)
		}
	}

	neg := int64(-42)
	clamped := clampViewCount(&neg)
	if clamped == nil || *clamped != 0 {
		t.Errorf("clampViewCount(-42) = %v, want 0", clamped)
	}
	if clampViewCount(nil) != nil {
		t.Errorf("clampViewCount(nil) != nil")
	}
}

func TestArchiveHelpers(t *testing.T) {
	a := Archive{
		ActiveCodec: CodecH264,
		HLSH264Key:  "archives/x/h264/playlist.m3u8",
		HLSAV1Key:   "archives/x/av1/playlist.m3u8",
	}
	if got := a.ActiveHLSKey(); got != a.HLSH264Key {
		t.Errorf("ActiveHLSKey(h264) = %q, want %q", got, a.HLSH264Key)
	}
	a.ActiveCodec = CodecAV1
	if got := a.ActiveHLSKey(); got != a.HLSAV1Key {
		t.Errorf("ActiveHLSKey(av1) = %q, want %q", got, a.HLSAV1Key)
	}

	names := distinctGameNames([]ArchiveChapter{
		{GameName: "Just Chatting"},
		{GameName: "Minecraft"},
		{GameName: "just chatting"},
		{GameName: ""},
		{GameName: "League of Legends"},
	})
	if len(names) != 3 || names[0] != "Just Chatting" || names[1] != "Minecraft" || names[2] != "League of Legends" {
		t.Fatalf("distinctGameNames = %v, want [Just Chatting Minecraft League of Legends]", names)
	}

	summary := ArchiveSummary{
		Chapters: []ArchiveChapter{
			{GameName: "Just Chatting", OffsetMS: 0},
			{GameName: "World of Warcraft", OffsetMS: 2_715_400},
			{GameName: "World of Warcraft", OffsetMS: 9_000_000},
		},
	}
	if sec, ok := summary.FirstChapterOffsetSec("world of warcraft"); !ok || sec != 2715 {
		t.Errorf("FirstChapterOffsetSec(world of warcraft) = (%d, %v), want (2715, true)", sec, ok)
	}
	if sec, ok := summary.FirstChapterOffsetSec("Just Chatting"); !ok || sec != 0 {
		t.Errorf("FirstChapterOffsetSec(Just Chatting) = (%d, %v), want (0, true)", sec, ok)
	}
	if _, ok := summary.FirstChapterOffsetSec("Unknown Game"); ok {
		t.Errorf("FirstChapterOffsetSec(Unknown Game) = true, want false")
	}
	if _, ok := summary.FirstChapterOffsetSec("  "); ok {
		t.Errorf("FirstChapterOffsetSec(empty) = true, want false")
	}
}

func TestSQLHelpersAndBuilders(t *testing.T) {
	if got := PrefixColumns("a", []string{"id", "fps::double precision"}); len(got) != 2 || got[0] != "a.id" || got[1] != "a.fps::double precision" {
		t.Fatalf("PrefixColumns = %v", got)
	}
	if got := Returning("id", "title"); got != "RETURNING id, title" {
		t.Fatalf("Returning = %q", got)
	}
	if got := OnConflictDoNothing("a", "b"); got != "ON CONFLICT (a, b) DO NOTHING" {
		t.Fatalf("OnConflictDoNothing = %q", got)
	}
	if got := OnConflictDoUpdate([]string{"id"}, "a = 1", "b = 2"); got != "ON CONFLICT (id) DO UPDATE SET a = 1, b = 2" {
		t.Fatalf("OnConflictDoUpdate = %q", got)
	}

	page, perPage, offset := Paginate(0, 0, 24, 100)
	if page != 1 || perPage != 24 || offset != 0 {
		t.Fatalf("Paginate defaults = (%d, %d, %d)", page, perPage, offset)
	}
	page, perPage, offset = Paginate(3, 500, 24, 100)
	if page != 3 || perPage != 100 || offset != 200 {
		t.Fatalf("Paginate clamp = (%d, %d, %d)", page, perPage, offset)
	}
	if got := CalcTotalPages(0, 24); got != 0 {
		t.Fatalf("CalcTotalPages(0) = %d", got)
	}
	if got := CalcTotalPages(25, 24); got != 2 {
		t.Fatalf("CalcTotalPages(25, 24) = %d", got)
	}

	for _, tc := range []struct {
		name string
		ok   bool
	}{
		{"jobs_wakeup", true},
		{"_chan1", true},
		{"", false},
		{"1bad", false},
		{"bad; DROP TABLE jobs", false},
		{"bad-name", false},
	} {
		if got := isValidPGIdentifier(tc.name); got != tc.ok {
			t.Errorf("isValidPGIdentifier(%q) = %v, want %v", tc.name, got, tc.ok)
		}
	}

	// Verify buildListArchivesQueries converts all nested EXISTS & ORDER BY subqueries to $N cleanly.
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	countQ, listQ := buildListArchivesQueries(ArchiveFilter{
		Query:    "minecraft",
		Game:     "Minecraft",
		Codec:    CodecAV1,
		Duration: ArchiveDurationNormal,
		DateFrom: &from,
		DateTo:   &to,
		Sort:     ArchiveSortLinks,
		Dir:      SortDirAsc,
	}, 24, 24)
	countSQL, countArgs, err := countQ.ToSql()
	if err != nil {
		t.Fatalf("countQ.ToSql: %v", err)
	}
	listSQL, listArgs, err := listQ.ToSql()
	if err != nil {
		t.Fatalf("listQ.ToSql: %v", err)
	}
	if len(countArgs) != len(listArgs) {
		t.Fatalf("countArgs (%d) != listArgs (%d)", len(countArgs), len(listArgs))
	}
	if strings.Contains(countSQL, "?") || strings.Contains(listSQL, "?") {
		t.Fatalf("unexpected '?' in SQL:\ncount=%s\nlist=%s", countSQL, listSQL)
	}
	for _, needle := range []string{
		"a.status NOT IN (",
		"EXISTS (SELECT 1 FROM archive_chapters c",
		"(SELECT COUNT(*) FROM archive_links l WHERE l.archive_id = a.id) ASC",
		"LIMIT 24 OFFSET 24",
	} {
		if !strings.Contains(listSQL, needle) {
			t.Errorf("listSQL missing %q:\n%s", needle, listSQL)
		}
	}
	if !strings.Contains(fmt.Sprint(listArgs), StatusFailed) || !strings.Contains(fmt.Sprint(listArgs), StatusImporting) {
		t.Errorf("expected default archive list args to exclude failed and importing, got %v", listArgs)
	}

	// Explicit status filter (used by admin failed-archives view) must still query that exact status.
	_, failedListQ := buildListArchivesQueries(ArchiveFilter{Status: StatusFailed}, 24, 0)
	failedSQL, failedArgs, err := failedListQ.ToSql()
	if err != nil {
		t.Fatalf("failedListQ.ToSql: %v", err)
	}
	if !strings.Contains(failedSQL, "a.status = $1") || len(failedArgs) != 1 || failedArgs[0] != StatusFailed {
		t.Errorf("explicit status filter SQL=%q args=%v, want a.status = $1 [%s]", failedSQL, failedArgs, StatusFailed)
	}

	// IncludeFailed (used by admin/mod archive selectors) includes failed while still hiding importing.
	_, incFailedQ := buildListArchivesQueries(ArchiveFilter{IncludeFailed: true}, 24, 0)
	incSQL, incArgs, err := incFailedQ.ToSql()
	if err != nil {
		t.Fatalf("incFailedQ.ToSql: %v", err)
	}
	if !strings.Contains(incSQL, "a.status <> $1") || len(incArgs) != 1 || incArgs[0] != StatusImporting {
		t.Errorf("IncludeFailed filter SQL=%q args=%v, want a.status <> $1 [%s]", incSQL, incArgs, StatusImporting)
	}

	if _, _, err := UnnestCTE("v").ToSql(); err == nil {
		t.Error("UnnestCTE with 0 columns expected error")
	}
}

func TestBuildPoolConfig(t *testing.T) {
	cfg, err := buildPoolConfig("postgres://u:p@127.0.0.1:5440/forsen_vods?sslmode=disable", 8, 100)
	if err != nil {
		t.Fatalf("buildPoolConfig: %v", err)
	}
	if cfg.MinConns != 8 || cfg.MaxConns != 100 {
		t.Errorf("pool conns = (%d, %d), want (8, 100)", cfg.MinConns, cfg.MaxConns)
	}
	if cfg.MaxConnLifetime != 30*time.Minute || cfg.MaxConnLifetimeJitter != 5*time.Minute {
		t.Errorf("lifetime/jitter = (%v, %v), want (30m, 5m)", cfg.MaxConnLifetime, cfg.MaxConnLifetimeJitter)
	}
	if got := cfg.ConnConfig.RuntimeParams["application_name"]; got != "forsen-vods" {
		t.Errorf("application_name = %q, want forsen-vods", got)
	}

	custom, err := buildPoolConfig("postgres://u:p@127.0.0.1:5440/forsen_vods?sslmode=disable&application_name=custom-cli", 2, 10)
	if err != nil {
		t.Fatalf("buildPoolConfig custom: %v", err)
	}
	if got := custom.ConnConfig.RuntimeParams["application_name"]; got != "custom-cli" {
		t.Errorf("custom application_name = %q, want custom-cli", got)
	}
}
