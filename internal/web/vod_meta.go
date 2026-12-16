package web

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// VODMeta holds OpenGraph, Twitter Card, and canonical metadata for /vod/{id}.
type VODMeta struct {
	OGType       string
	Title        string
	Description  string
	URL          string
	Image        string
	TwitterCard  string
	CanonicalURL string
}

func (s *Server) buildVODMeta(archive *db.Archive, chapters []db.ArchiveChapter, activeLink *db.ArchiveLink, rawT string) VODMeta {
	base := strings.TrimRight(strings.TrimSpace(s.cfg.PublicBaseURL), "/")
	vodURL := base + "/vod/" + archive.ID.String()

	archiveTitle := strings.TrimSpace(archive.Title)
	if archiveTitle == "" {
		archiveTitle = "Untitled Broadcast"
	}

	height := archive.Height
	if height <= 0 {
		height = 1080
	}
	codecLabel := "H.264"
	if archive.ActiveCodec == db.CodecAV1 {
		codecLabel = "AV1"
	}
	tech := fmt.Sprintf("%dp%s %s", height, formatFPS(archive.FPS), codecLabel)

	posterURL := ""
	if strings.TrimSpace(archive.ThumbsVTTKey) != "" {
		posterURL = base + "/media/archives/" + archive.ID.String() + "/thumbs/poster.webp"
	}
	logoURL := base + "/static/img/logo.png"

	defaultImage := logoURL
	defaultCard := "summary"
	if posterURL != "" {
		defaultImage = posterURL
		defaultCard = "summary_large_image"
	}

	// Case A: ?link=<uuid> matched an archive link/segment.
	if activeLink != nil {
		linkTitle := strings.TrimSpace(activeLink.Title)
		if linkTitle == "" {
			linkTitle = archiveTitle
		}
		var descParts []string
		if ch := strings.TrimSpace(activeLink.ChannelName); ch != "" {
			descParts = append(descParts, ch)
		} else if tag := strings.TrimSpace(activeLink.Tag); tag != "" {
			descParts = append(descParts, tag)
		}
		if activeLink.WatchedMS > 0 {
			watched := "Watched " + formatClockMS(activeLink.WatchedMS)
			if activeLink.YTDurationMS > 0 {
				watched += " / " + formatClockMS(activeLink.YTDurationMS)
			}
			descParts = append(descParts, watched)
		}
		descParts = append(descParts, fmt.Sprintf("@ %s in %s", formatClockMS(activeLink.StartMS), archiveTitle))

		linkURL := vodURL + "?link=" + activeLink.ID.String()
		img := defaultImage
		card := defaultCard
		if thumb := mediaURLForKey(activeLink.ThumbnailKey); thumb != "" {
			img = base + thumb
			card = "summary_large_image"
		}
		return VODMeta{
			OGType:       "website",
			Title:        linkTitle,
			Description:  strings.Join(descParts, " · "),
			URL:          linkURL,
			Image:        img,
			TwitterCard:  card,
			CanonicalURL: linkURL,
		}
	}

	// Case B: ?t=<timestamp> jump link.
	if tMS, ok := parseTimestampParam(rawT); ok {
		clock := formatClockMS(tMS)
		tsURL := fmt.Sprintf("%s?t=%d", vodURL, tMS/1000)
		desc := fmt.Sprintf("%s · Jump to %s · %s", formatDate(archive.StartedAt), clock, tech)
		return VODMeta{
			OGType:       "video.other",
			Title:        fmt.Sprintf("%s @ %s", archiveTitle, clock),
			Description:  desc,
			URL:          tsURL,
			Image:        defaultImage,
			TwitterCard:  defaultCard,
			CanonicalURL: tsURL,
		}
	}

	// Case C: Default VOD page.
	descParts := []string{
		formatDate(archive.StartedAt),
		formatDuration(archive.DurationMS),
		tech,
	}
	if games := distinctChapterGames(chapters, 4); len(games) > 0 {
		descParts = append(descParts, strings.Join(games, ", "))
	}
	return VODMeta{
		OGType:       "video.other",
		Title:        archiveTitle,
		Description:  strings.Join(descParts, " · "),
		URL:          vodURL,
		Image:        defaultImage,
		TwitterCard:  defaultCard,
		CanonicalURL: vodURL,
	}
}

func distinctChapterGames(chapters []db.ArchiveChapter, maxGames int) []string {
	seen := make(map[string]struct{}, len(chapters))
	var out []string
	for _, ch := range chapters {
		name := strings.TrimSpace(ch.GameName)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, name)
		if maxGames > 0 && len(out) >= maxGames {
			break
		}
	}
	return out
}

// parseTimestampParam parses ?t= query values formatted as seconds ("90", "90s"),
// Go-style durations ("1h2m3s"), "MM:SS", or "HH:MM:SS".
func parseTimestampParam(raw string) (int64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	if strings.ContainsAny(s, "hHmMsS") && !strings.Contains(s, ":") {
		if d, err := time.ParseDuration(strings.ToLower(s)); err == nil && d >= 0 {
			return d.Milliseconds(), true
		}
	}
	ms, err := parseHMSString(s)
	if err != nil || ms < 0 {
		return 0, false
	}
	return ms, true
}

func mediaURLForKey(key string) string {
	key = strings.TrimLeft(strings.TrimSpace(key), "/")
	if key == "" {
		return ""
	}
	return "/media/" + key
}

func parseFormMS(msRaw, hmsRaw string) (int64, error) {
	if s := strings.TrimSpace(msRaw); s != "" {
		return strconv.ParseInt(s, 10, 64)
	}
	return parseHMSString(hmsRaw)
}

func parseHMSString(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty timestamp")
	}
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		sec, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(sec) || math.IsInf(sec, 0) || sec < 0 {
			return 0, fmt.Errorf("invalid timestamp %q", raw)
		}
		return int64(math.Round(sec * 1000)), nil
	}
	var totalSec float64
	for _, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return 0, fmt.Errorf("invalid timestamp %q", raw)
		}
		totalSec = totalSec*60 + v
	}
	return int64(math.Round(totalSec * 1000)), nil
}

func computeViewerStats(samples []db.ViewerSample) (peak int, avg int) {
	if len(samples) == 0 {
		return 0, 0
	}
	var sum int64
	for _, s := range samples {
		if s.ViewerCount > peak {
			peak = s.ViewerCount
		}
		sum += int64(s.ViewerCount)
	}
	return peak, int(sum / int64(len(samples)))
}

func downsampleViewerSamples(samples []db.ViewerSample, maxPoints int) []db.ViewerSample {
	if len(samples) <= maxPoints || maxPoints < 2 {
		return samples
	}
	out := make([]db.ViewerSample, 0, maxPoints)
	step := float64(len(samples)-1) / float64(maxPoints-1)
	for i := 0; i < maxPoints; i++ {
		idx := int(math.Round(float64(i) * step))
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		out = append(out, samples[idx])
	}
	return out
}

func buildSparklinePoints(samples []db.ViewerSample, durationMS int64, width, height float64) (linePts, areaPts string) {
	if len(samples) < 2 {
		return "", ""
	}
	maxOffset := durationMS
	if last := samples[len(samples)-1].OffsetMS; last > maxOffset {
		maxOffset = last
	}
	if maxOffset <= 0 {
		maxOffset = int64(len(samples) - 1)
	}

	maxViewers := 1
	for _, s := range samples {
		if s.ViewerCount > maxViewers {
			maxViewers = s.ViewerCount
		}
	}

	padTop := 6.0
	usableH := height - padTop - 4.0
	var line strings.Builder
	for i, s := range samples {
		var x float64
		if durationMS > 0 || samples[len(samples)-1].OffsetMS > 0 {
			x = (float64(s.OffsetMS) / float64(maxOffset)) * width
		} else {
			x = (float64(i) / float64(len(samples)-1)) * width
		}
		y := height - 2.0 - (float64(s.ViewerCount)/float64(maxViewers))*usableH
		if i > 0 {
			line.WriteByte(' ')
		}
		fmt.Fprintf(&line, "%.1f,%.1f", x, y)
	}
	linePts = line.String()
	areaPts = fmt.Sprintf("0.0,%.1f %s %.1f,%.1f", height, linePts, width, height)
	return linePts, areaPts
}
