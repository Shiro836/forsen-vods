package web

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
)

type metricsViewData struct {
	baseViewData
	Stats               *db.PublicStats
	GrafanaDashboardURL string
	TotalHoursFormatted string
	StorageSavedPct     int
	IsLive              bool
}

func (s *Server) buildMetricsView(r *http.Request) metricsViewData {
	stats := &db.PublicStats{}
	if s.db != nil {
		if fetched, err := s.db.GetPublicStats(r.Context()); err != nil {
			s.logger.Warn("public metrics query failed", "error", err)
		} else if fetched != nil {
			stats = fetched
		}
	}

	live := s.ingest.LiveState()
	isLive := live.State == "recording" || live.State == "grace_period"

	grafanaURL := strings.TrimSpace(s.cfg.GrafanaDashboardURL)
	if grafanaURL != "" && !strings.HasPrefix(grafanaURL, "https://") && !strings.HasPrefix(grafanaURL, "http://") {
		grafanaURL = ""
	}

	return metricsViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "metrics",
			Live:         live,
			User:         s.currentUser(r),
		},
		Stats:               stats,
		GrafanaDashboardURL: grafanaURL,
		TotalHoursFormatted: formatHoursMinutes(stats.TotalDurationMS),
		StorageSavedPct:     pctSaved(stats.TotalSourceBytes, stats.TotalArchivedBytes),
		IsLive:              isLive,
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.renderPage(w, "metrics", http.StatusOK, s.buildMetricsView(r))
}

func (s *Server) handleMetricsStripPartial(w http.ResponseWriter, r *http.Request) {
	s.renderPartial(w, "metrics_strip", http.StatusOK, s.buildMetricsView(r))
}

func formatHoursMinutes(ms int64) string {
	if ms <= 0 {
		return "0h 0m"
	}
	totalMin := ms / 60000
	h := totalMin / 60
	m := totalMin % 60
	return formatCount(int(h)) + "h " + strconv.Itoa(int(m)) + "m"
}
