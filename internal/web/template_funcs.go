package web

import (
	"encoding/json"
	"fmt"
	"html/template"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/linkle"
)

// linkExternalURL builds the external URL for a link, appending &t=<YTStartSec>s
// or ?t=<YTStartSec>s to YouTube URLs when YTStartSec > 0 and no t= parameter exists.
// Accepts either (link) or (rawURL, ytStartSec).
func linkExternalURL(args ...any) string {
	var rawURL string
	var ytStartSec int

	switch len(args) {
	case 1:
		switch v := args[0].(type) {
		case db.ArchiveLink:
			rawURL, ytStartSec = v.URL, v.YTStartSec
		case *db.ArchiveLink:
			if v != nil {
				rawURL, ytStartSec = v.URL, v.YTStartSec
			}
		case db.ArchiveLinkWithVOD:
			rawURL, ytStartSec = v.URL, v.YTStartSec
		case *db.ArchiveLinkWithVOD:
			if v != nil {
				rawURL, ytStartSec = v.URL, v.YTStartSec
			}
		case string:
			rawURL = v
		}
	case 2:
		if s, ok := args[0].(string); ok {
			rawURL = s
		}
		if n, ok := args[1].(int); ok {
			ytStartSec = n
		}
	}

	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || ytStartSec <= 0 {
		return rawURL
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	host := strings.ToLower(u.Hostname())
	isYouTube := host == "youtube.com" || strings.HasSuffix(host, ".youtube.com") || host == "youtu.be"
	if !isYouTube {
		return rawURL
	}
	if u.Query().Has("t") {
		return rawURL
	}
	sep := "?"
	if u.RawQuery != "" {
		sep = "&"
	}
	return fmt.Sprintf("%s%st=%ds", rawURL, sep, ytStartSec)
}

// vodCardURL returns the watch URL for a VOD card, appending ?t=<sec> when gameFilter
// matches a chapter that begins after the start of the stream.
func vodCardURL(item db.ArchiveSummary, gameFilter string) string {
	base := "/vod/" + item.ID.String()
	if sec, ok := item.FirstChapterOffsetSec(gameFilter); ok && sec > 0 {
		return fmt.Sprintf("%s?t=%d", base, sec)
	}
	return base
}

// vodCardStartMS returns the starting millisecond offset of the first chapter matching
// gameFilter, or 0 if no filter is active or the chapter starts at 0.
func vodCardStartMS(item db.ArchiveSummary, gameFilter string) int64 {
	if sec, ok := item.FirstChapterOffsetSec(gameFilter); ok && sec > 0 {
		return sec * 1000
	}
	return 0
}

type navLinkItem struct {
	Key        string
	Href       string
	Label      string
	ShortLabel string
}

type navLinksGroup struct {
	Primary []navLinkItem
	Staff   []navLinkItem
}

func navItems(user *SessionUser) navLinksGroup {
	g := navLinksGroup{
		Primary: []navLinkItem{
			{Key: "home", Href: "/", Label: "Home", ShortLabel: "Home"},
			{Key: "vods", Href: "/vods", Label: "VODs", ShortLabel: "VODs"},
			{Key: "links", Href: "/links", Label: "Links", ShortLabel: "Links"},
			{Key: "games", Href: "/games", Label: "Games", ShortLabel: "Games"},
		},
	}
	if user != nil && (user.IsMod || user.IsAdmin) {
		g.Staff = append(g.Staff, navLinkItem{Key: "metrics", Href: "/metrics", Label: "Metrics", ShortLabel: "Metrics"})
		if user.IsMod {
			g.Staff = append(g.Staff, navLinkItem{Key: "mod", Href: "/mod", Label: "Mod Page", ShortLabel: "Mod"})
		}
		g.Staff = append(g.Staff, navLinkItem{Key: "jobs", Href: "/jobs", Label: "Jobs", ShortLabel: "Jobs"})
		if user.IsAdmin {
			g.Staff = append(g.Staff, navLinkItem{Key: "admin", Href: "/admin", Label: "Admin Page", ShortLabel: "Admin"})
			g.Staff = append(g.Staff, navLinkItem{Key: "admin_games", Href: "/admin/games", Label: "Games Lab", ShortLabel: "Games Lab"})
		}
	}
	return g
}

type streamGamesSummary struct {
	Visible  []string
	Overflow int
}

// streamDisplayGames returns up to max game names for a compact stream row,
// omitting "Just Chatting" when actual games were played in the same stream.
func streamDisplayGames(names []string, max int) streamGamesSummary {
	if len(names) == 0 || max <= 0 {
		return streamGamesSummary{}
	}
	filtered := make([]string, 0, len(names))
	for _, n := range names {
		if !strings.EqualFold(strings.TrimSpace(n), "Just Chatting") {
			filtered = append(filtered, n)
		}
	}
	if len(filtered) == 0 {
		filtered = names
	}
	if len(filtered) <= max {
		return streamGamesSummary{Visible: filtered}
	}
	return streamGamesSummary{
		Visible:  filtered[:max],
		Overflow: len(filtered) - max,
	}
}

func calcPctFloat(cur, total int) string {
	if total <= 0 || cur <= 0 {
		return "0%"
	}
	pct := (float64(cur) / float64(total)) * 100.0
	if pct > 100 {
		pct = 100
	}
	return fmt.Sprintf("%.2f%%", pct)
}

func shortID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()[:8]
}

func statusLabel(status string) string {
	switch status {
	case jobs.StatusPending:
		return "Pending"
	case jobs.StatusBlocked:
		return "Blocked"
	case jobs.StatusRunning:
		return "Running"
	case jobs.StatusCompleted:
		return "Completed"
	case jobs.StatusFailed:
		return "Failed"
	case jobs.StatusCancelled:
		return "Cancelled"
	default:
		if status == "" {
			return "Unknown"
		}
		return strings.ToUpper(status[:1]) + status[1:]
	}
}

func formatJobType(jobType string) string {
	switch jobType {
	case jobs.TypeDownloadVOD:
		return "Download VOD"
	case jobs.TypeSyncVODCatalog:
		return "Sync Catalog"
	case jobs.TypeReconcileVOD:
		return "Reconcile VOD"
	case jobs.TypeStitchGaps:
		return "Stitch Gaps"
	case jobs.TypeImportChat:
		return "Import Chat"
	case jobs.TypeGenerateSprites:
		return "Sprites"
	case jobs.TypeTranscodeAV1:
		return "AV1 Transcode"
	case jobs.TypeUnmuteAudio:
		return "Unmute Audio"
	case jobs.TypeExtractLinks:
		return "Extract Links"
	case jobs.TypeComputeLinkSignals:
		return "Compute Signals"
	case jobs.TypeCutClipCopy:
		return "Clip (Copy)"
	case jobs.TypeCutClipH264:
		return "Clip (H.264)"
	default:
		return jobType
	}
}

func formatRelativeTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	d := time.Since(t)
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	case d < 7*24*time.Hour:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	default:
		return t.UTC().Format("Jan 2")
	}
}

func isIndeterminateJob(job *jobs.Job) bool {
	if job == nil || job.Status != jobs.StatusRunning {
		return false
	}
	if job.Progress == nil {
		return true
	}
	return job.Progress.Total <= 0 && job.Progress.Pct <= 0
}

func formatDuration(ms int64) string {
	if ms <= 0 {
		return "0s"
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	if h > 0 {
		return fmt.Sprintf("%dh %02dm", h, m)
	}
	if m > 0 {
		return fmt.Sprintf("%dm %02ds", m, s)
	}
	return fmt.Sprintf("%ds", s)
}

func formatBytes(b int64) string {
	if b <= 0 {
		return "0 B"
	}
	const (
		kib = 1024.0
		mib = 1024.0 * kib
		gib = 1024.0 * mib
		tib = 1024.0 * gib
	)
	fb := float64(b)
	switch {
	case fb >= tib:
		return fmt.Sprintf("%.2f TiB", fb/tib)
	case fb >= gib:
		return fmt.Sprintf("%.2f GiB", fb/gib)
	case fb >= mib:
		return fmt.Sprintf("%.1f MiB", fb/mib)
	case fb >= kib:
		return fmt.Sprintf("%.1f KiB", fb/kib)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatDate(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.UTC().Format("Jan 2, 2006")
}

func formatDateTime(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.UTC().Format("2006-01-02 15:04 UTC")
}

func formatDateTimePtr(t *time.Time) string {
	if t == nil {
		return "—"
	}
	return formatDateTime(*t)
}

func formatTimeHMS(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

func formatClockMS(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d", m, s)
}

func formatFPS(fps float64) string {
	if fps <= 0 {
		return "60"
	}
	return strconv.Itoa(int(math.Round(fps)))
}

func formatCount(n int) string {
	if n < 0 {
		return "0"
	}
	s := strconv.Itoa(n)
	if len(s) <= 3 {
		return s
	}
	var out strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		out.WriteString(s[:rem])
		if len(s) > rem {
			out.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		if i > rem {
			out.WriteByte(',')
		}
		out.WriteString(s[i : i+3])
	}
	return out.String()
}

func boxArtURL(tmpl string, w, h int) string {
	if tmpl == "" {
		return ""
	}
	ws := strconv.Itoa(w)
	hs := strconv.Itoa(h)
	r := strings.NewReplacer(
		"{width}", ws,
		"{height}", hs,
		"%7Bwidth%7D", ws,
		"%7Bheight%7D", hs,
	)
	return r.Replace(tmpl)
}

func pctSaved(src, arch int64) int {
	if src <= 0 || arch <= 0 || arch >= src {
		return 0
	}
	return int(math.Round((1.0 - float64(arch)/float64(src)) * 100.0))
}

func toJSON(v any) template.JS {
	// encoding/json escapes <, >, &, U+2028, U+2029 by default, making the
	// output safe inside <script type="application/json">.
	b, err := json.Marshal(v)
	if err != nil {
		return template.JS("{}")
	}
	return template.JS(b)
}

func formatViews(n int64) string {
	if n < 0 {
		return "0"
	}
	switch {
	case n >= 1_000_000_000:
		return formatCompactUnit(float64(n)/1_000_000_000, "B")
	case n >= 1_000_000:
		return formatCompactUnit(float64(n)/1_000_000, "M")
	case n >= 1_000:
		return formatCompactUnit(float64(n)/1_000, "K")
	default:
		return strconv.FormatInt(n, 10)
	}
}

func formatCompactUnit(val float64, unit string) string {
	if val >= 100 {
		return fmt.Sprintf("%.0f%s", val, unit)
	}
	return strings.TrimSuffix(fmt.Sprintf("%.1f", val), ".0") + unit
}

func avatarInitial(name string) string {
	for _, r := range strings.TrimSpace(name) {
		return strings.ToUpper(string(r))
	}
	return "?"
}

func truncateRunes(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxLen {
		return s
	}
	return string(runes[:maxLen]) + "…"
}

func formatPct(v float64) string {
	if v <= 0 {
		return "0%"
	}
	pct := v * 100.0
	if pct > 100 {
		pct = 100
	}
	if pct < 10 {
		return fmt.Sprintf("%.1f%%", pct)
	}
	return fmt.Sprintf("%.0f%%", pct)
}

func formatDurationShort(ms int64) string {
	return linkle.FormatDurationShort(ms)
}

func formatViewsShort(v int64) string {
	return linkle.FormatViewsShort(v)
}

func linkleOutcomeLabel(outcome string) string {
	return linkle.OutcomeLabel(outcome)
}
