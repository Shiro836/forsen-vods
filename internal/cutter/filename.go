package cutter

import (
	"fmt"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// DownloadFilename generates a clean, safe download filename for a clip,
// such as "forsen_2026-12-15_01h23m10s-01h24m05s_h264.mp4".
func DownloadFilename(archive *db.Archive, clip *db.Clip) string {
	return formatDownloadFilename("forsen", archive, clip)
}

// DownloadFilename generates a clean, safe download filename using the
// configured channel login prefix.
func (s *Service) DownloadFilename(archive *db.Archive, clip *db.Clip) string {
	channel := "forsen"
	if s != nil && strings.TrimSpace(s.cfg.TwitchChannelLogin) != "" {
		channel = s.cfg.TwitchChannelLogin
	}
	return formatDownloadFilename(channel, archive, clip)
}

func formatDownloadFilename(channel string, archive *db.Archive, clip *db.Clip) string {
	cleanChannel := sanitizeToken(strings.ToLower(channel), "forsen")

	dateStr := "unknown"
	if archive != nil && !archive.StartedAt.IsZero() {
		dateStr = archive.StartedAt.UTC().Format("2006-01-02")
	}

	var startMS, endMS int64
	formatStr := "clip"
	if clip != nil {
		startMS = clip.StartMS
		endMS = clip.EndMS
		if clip.Format == db.ClipModeCopy && clip.SnappedStartMS != nil && clip.SnappedEndMS != nil {
			startMS = *clip.SnappedStartMS
			endMS = *clip.SnappedEndMS
		}
		formatStr = sanitizeToken(strings.ToLower(clip.Format), "clip")
	}

	return fmt.Sprintf("%s_%s_%s-%s_%s.mp4",
		cleanChannel,
		dateStr,
		formatTimestampHMS(startMS),
		formatTimestampHMS(endMS),
		formatStr,
	)
}

func formatTimestampHMS(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	sec := totalSec % 60
	return fmt.Sprintf("%02dh%02dm%02ds", h, m, sec)
}

func sanitizeToken(raw, fallback string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_':
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return fallback
	}
	return out
}
