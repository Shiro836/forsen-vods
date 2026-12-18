package web

import (
	"context"
	"net/http"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	homeRecentStreamsLimit = 5
	homeRecentGamesLimit   = 6
	homeLatestLinksLimit   = 10
)

type homeViewData struct {
	baseViewData
	LatestArchive    *db.ArchiveSummary
	LatestLinks      []db.ArchiveLink
	LatestLinksTotal int
	RecentGames      []db.RecentGameOption
	RecentStreams    []db.ArchiveSummary
	TotalVODsCount   int
}

func (s *Server) loadHomeLatestLinks(ctx context.Context, latest *db.ArchiveSummary) ([]db.ArchiveLink, int) {
	if latest == nil {
		return nil, 0
	}
	all, err := s.db.ListArchiveLinks(ctx, latest.ID)
	if err != nil {
		s.logger.Warn("home load latest stream links failed", "archive_id", latest.ID, "error", err)
		return nil, 0
	}
	total := len(all)
	if total == 0 {
		return nil, 0
	}
	// Show newest-watched links first so live intros surface newly watched videos at the top.
	capLen := total
	if capLen > homeLatestLinksLimit {
		capLen = homeLatestLinksLimit
	}
	links := make([]db.ArchiveLink, 0, capLen)
	for i := total - 1; i >= 0 && len(links) < capLen; i-- {
		links = append(links, all[i])
	}
	return links, total
}

func (s *Server) handleHome(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
		return
	}

	ctx := r.Context()
	streamsRes, err := s.db.ListArchives(ctx, db.ArchiveFilter{
		Page:    1,
		PerPage: homeRecentStreamsLimit,
		Sort:    db.ArchiveSortDate,
		Dir:     db.SortDirDesc,
	})
	if err != nil {
		s.logger.Error("home list recent streams failed", "error", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load home page.")
		return
	}

	var latest *db.ArchiveSummary
	if len(streamsRes.Items) > 0 {
		first := streamsRes.Items[0]
		latest = &first
	}

	latestLinks, latestLinksTotal := s.loadHomeLatestLinks(ctx, latest)

	recentGames, gErr := s.db.ListRecentGames(ctx, homeRecentGamesLimit)
	if gErr != nil {
		s.logger.Warn("home list recent games failed", "error", gErr)
	}

	view := homeViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "home",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		LatestArchive:    latest,
		LatestLinks:      latestLinks,
		LatestLinksTotal: latestLinksTotal,
		RecentGames:      recentGames,
		RecentStreams:    streamsRes.Items,
		TotalVODsCount:   streamsRes.TotalCount,
	}

	s.renderPage(w, "home", http.StatusOK, view)
}

func (s *Server) handleHomeLinksPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	res, err := s.db.ListArchives(ctx, db.ArchiveFilter{
		Page:    1,
		PerPage: 1,
		Sort:    db.ArchiveSortDate,
		Dir:     db.SortDirDesc,
	})
	if err != nil {
		s.logger.Error("home links partial load latest archive failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	var latest *db.ArchiveSummary
	if len(res.Items) > 0 {
		first := res.Items[0]
		latest = &first
	}
	latestLinks, latestLinksTotal := s.loadHomeLatestLinks(ctx, latest)

	s.renderPartial(w, "home_links", http.StatusOK, homeViewData{
		LatestArchive:    latest,
		LatestLinks:      latestLinks,
		LatestLinksTotal: latestLinksTotal,
	})
}

func (s *Server) handleHomeGamesPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	recentGames, err := s.db.ListRecentGames(r.Context(), homeRecentGamesLimit)
	if err != nil {
		s.logger.Error("home games partial list failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "home_games", http.StatusOK, homeViewData{
		RecentGames: recentGames,
	})
}

func (s *Server) handleHomeStreamsPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	res, err := s.db.ListArchives(r.Context(), db.ArchiveFilter{
		Page:    1,
		PerPage: homeRecentStreamsLimit,
		Sort:    db.ArchiveSortDate,
		Dir:     db.SortDirDesc,
	})
	if err != nil {
		s.logger.Error("home streams partial list failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "home_streams", http.StatusOK, homeViewData{
		RecentStreams:  res.Items,
		TotalVODsCount: res.TotalCount,
	})
}
