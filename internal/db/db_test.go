package db

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"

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
	if _, err := s.CreateClipWithJob(ctx, CreateClipWithJobParams{}); err == nil {
		t.Error("CreateClipWithJob with empty job_type expected error")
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
	for _, needle := range []string{
		"status IN ('queued', 'running')",
		"status = 'ready' AND file_path <> '' AND expires_at > NOW() + interval '1 hour'",
		"ORDER BY CASE status WHEN 'ready' THEN 0 WHEN 'running' THEN 1 ELSE 2 END, created_at DESC",
	} {
		if !strings.Contains(findReusableClipQuery, needle) {
			t.Errorf("findReusableClipQuery missing clause %q", needle)
		}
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
}
