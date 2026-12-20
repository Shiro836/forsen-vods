package web

import (
	"net/http"
	"net/url"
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

func (s *Server) themedGrafanaDashboardURL(r *http.Request) string {
	base := s.safeGrafanaDashboardURL()
	if base == "" {
		return ""
	}
	scheme := themeColorScheme(r)
	if scheme != "light" && scheme != "dark" {
		return base
	}
	u, err := url.Parse(base)
	if err != nil {
		return base
	}
	q := u.Query()
	q.Set("theme", scheme)
	u.RawQuery = q.Encode()
	return u.String()
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.renderPage(w, "metrics", http.StatusOK, metricsViewData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "metrics",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		GrafanaDashboardURL: s.themedGrafanaDashboardURL(r),
	})
}
