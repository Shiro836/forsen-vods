package web

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	defaultVODCatalogPerPage = 25
	minCatalogSelectableYear = 2020
)

type adminVODCatalogViewData struct {
	Result          *db.VODCatalogListResult
	SelectableYears []int
	Source          string
	State           string
	Year            int
	Query           string
	Sort            string // "desc" | "asc"
	Page            int
	PrevPage        int
	NextPage        int
	HasPrev         bool
	HasNext         bool
	Error           string
	HasPipeline     bool
}

func buildSelectableCatalogYears(existing []int, nowYear int) []int {
	seen := make(map[int]struct{}, len(existing)+8)
	for _, yr := range existing {
		if yr >= 2013 && yr <= 2100 {
			seen[yr] = struct{}{}
		}
	}
	for yr := nowYear; yr >= minCatalogSelectableYear; yr-- {
		seen[yr] = struct{}{}
	}
	years := make([]int, 0, len(seen))
	for yr := range seen {
		years = append(years, yr)
	}
	slices.SortFunc(years, func(a, b int) int { return b - a })
	return years
}

func expandVODCatalogSources(source string) []string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "":
		return nil
	case "archive_org":
		return []string{"archive_org_hls", "archive_org_ts"}
	default:
		return []string{strings.ToLower(strings.TrimSpace(source))}
	}
}

func parseVODCatalogFilter(r *http.Request) (db.VODCatalogFilter, string) {
	q := r.URL.Query()
	source := strings.ToLower(strings.TrimSpace(q.Get("source")))
	if !q.Has("source") {
		source = "archive_org"
	}
	state := strings.ToLower(strings.TrimSpace(q.Get("state")))
	if !q.Has("state") {
		state = "missing"
	}
	if state == "all" {
		state = ""
	}
	year := 0
	if rawYr := strings.TrimSpace(q.Get("year")); rawYr != "" {
		if parsed, err := strconv.Atoi(rawYr); err == nil && parsed >= 2013 && parsed <= 2100 {
			year = parsed
		}
	}
	sortDir := strings.ToLower(strings.TrimSpace(q.Get("sort")))
	if sortDir != "asc" {
		sortDir = "desc"
	}
	page := 1
	if rawPage := strings.TrimSpace(q.Get("page")); rawPage != "" {
		if parsed, err := strconv.Atoi(rawPage); err == nil && parsed > 0 {
			page = parsed
		}
	}
	return db.VODCatalogFilter{
		Sources: expandVODCatalogSources(source),
		Source:  source,
		State:   state,
		Year:    year,
		Query:   strings.TrimSpace(q.Get("q")),
		SortAsc: sortDir == "asc",
		Page:    page,
		PerPage: defaultVODCatalogPerPage,
	}, sortDir
}

func (s *Server) buildAdminVODCatalogView(ctx context.Context, filter db.VODCatalogFilter, sortDir string) adminVODCatalogViewData {
	if sortDir != "asc" {
		sortDir = "desc"
	}
	selectedSource := strings.ToLower(strings.TrimSpace(filter.Source))
	if len(filter.Sources) == 0 && selectedSource != "" {
		filter.Sources = expandVODCatalogSources(selectedSource)
	}
	filter.Source = ""

	view := adminVODCatalogViewData{
		SelectableYears: buildSelectableCatalogYears(nil, time.Now().UTC().Year()),
		Source:          selectedSource,
		State:           filter.State,
		Year:            filter.Year,
		Query:           filter.Query,
		Sort:            sortDir,
		Page:            max(filter.Page, 1),
		HasPipeline:     s.pipeline != nil,
	}
	if s.db == nil {
		view.Error = "Database unavailable."
		return view
	}

	res, err := s.db.ListVODCatalog(ctx, filter)
	if err != nil {
		s.logger.Error("admin list vod catalog failed", "error", err)
		view.Error = "Failed to load VOD source map."
		return view
	}
	view.Result = res
	if res != nil {
		view.SelectableYears = buildSelectableCatalogYears(res.Years, time.Now().UTC().Year())
		view.Page = res.Page
		view.HasPrev = res.Page > 1
		view.PrevPage = max(res.Page-1, 1)
		view.HasNext = res.Page < res.TotalPages
		view.NextPage = min(res.Page+1, max(res.TotalPages, 1))
	}
	return view
}

func (s *Server) handleAdminVODCatalogPartial(w http.ResponseWriter, r *http.Request) {
	filter, sortDir := parseVODCatalogFilter(r)
	view := s.buildAdminVODCatalogView(r.Context(), filter, sortDir)
	s.renderPartial(w, "admin_vod_catalog", http.StatusOK, view)
}

func parseOptionalDateParam(raw string) (*time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			u := t.UTC()
			return &u, nil
		}
	}
	return nil, fmt.Errorf("invalid date %q", raw)
}

func (s *Server) handleAdminSyncVODCatalog(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid catalog sync form parameters.")
		return
	}
	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline job controller unavailable.")
		return
	}

	source := strings.ToLower(strings.TrimSpace(r.FormValue("source")))
	if source == "" {
		source = "archive_org"
	}

	var fromPtr, toPtr *time.Time
	if rawYr := strings.TrimSpace(r.FormValue("year")); rawYr != "" {
		if yr, err := strconv.Atoi(rawYr); err == nil && yr >= 2013 && yr <= 2100 {
			f := time.Date(yr, 1, 1, 0, 0, 0, 0, time.UTC)
			t := f.AddDate(1, 0, 0)
			fromPtr, toPtr = &f, &t
		}
	} else {
		var err error
		if fromPtr, err = parseOptionalDateParam(r.FormValue("from")); err != nil {
			s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid from date.")
			return
		}
		if toPtr, err = parseOptionalDateParam(r.FormValue("to")); err != nil {
			s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid to date.")
			return
		}
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}

	batch, err := s.pipeline.TriggerSyncVODCatalogBatch(r.Context(), SyncVODCatalogRequest{
		Source:    source,
		From:      fromPtr,
		To:        toPtr,
		CreatedBy: adminLogin,
	})
	if err != nil {
		s.logger.Error("admin vod catalog sync trigger failed", "source", source, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue VOD catalog sync."),
		})
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, batchNoticeData(fmt.Sprintf("Catalog sync queued for %s.", source), batch))
}
