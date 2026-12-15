package db

import (
	"io/fs"
	"strings"
	"testing"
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
