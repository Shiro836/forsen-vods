package web

import (
	"net/http"
	"strings"
)

type metricsViewData struct {
	baseViewData
	GrafanaDashboardURL string
}

func (s *Server) safeGrafanaDashboardURL() string {
	grafanaURL := strings.TrimSpace(s.cfg.GrafanaDashboardURL)
	if grafanaURL != "" && !strings.HasPrefix(grafanaURL, "https://") && !strings.HasPrefix(grafanaURL, "http://") {
		return ""
	}
	return grafanaURL
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.renderPage(w, "metrics", http.StatusOK, metricsViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "metrics",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		GrafanaDashboardURL: s.safeGrafanaDashboardURL(),
	})
}
