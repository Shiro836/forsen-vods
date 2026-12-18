package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
)

const (
	defaultLinksPerPage     = 24
	defaultLinkChannelLimit = 2000
	thumbCaptureTimeout     = 30 * time.Second
)

var archiveOptionsTmpl = template.Must(template.New("archive_options").Funcs(templateFuncs()).Parse(
	`<option value="">Select an archive&hellip;</option>` +
		`{{range .Items}}<option value="{{.ID}}"{{if eq $.Selected .ID.String}} selected{{end}}>` +
		`{{formatDate .StartedAt}} &mdash; {{if .Title}}{{truncate .Title 64}}{{else}}{{shortID .ID}}{{end}}` +
		`</option>{{end}}`,
))

type linksFilterState struct {
	Query            string
	Channel          string
	ChannelAvatarKey string
	DateFrom         string
	DateTo           string
	Kind             string
	Source           string
	Duration         string
	MinWatched       int
	Sort             string
	Dir              string
}

func (f linksFilterState) ActiveFilterCount() int {
	n := 0
	if f.Channel != "" {
		n++
	}
	if f.DateFrom != "" || f.DateTo != "" {
		n++
	}
	if f.Kind != "" && f.Kind != "all" {
		n++
	}
	if f.Source != "" && f.Source != "all" {
		n++
	}
	if f.Duration != "" {
		n++
	}
	if f.MinWatched > 0 {
		n++
	}
	return n
}

func (f linksFilterState) DateRangeLabel() string {
	if f.DateFrom != "" && f.DateTo != "" {
		if f.DateFrom == f.DateTo {
			return f.DateFrom
		}
		return f.DateFrom + " – " + f.DateTo
	}
	if f.DateFrom != "" {
		return "From " + f.DateFrom
	}
	if f.DateTo != "" {
		return "Until " + f.DateTo
	}
	return ""
}

func (f linksFilterState) SortLabel() string {
	switch f.Sort {
	case db.LinkSortViews:
		return "Views"
	case db.LinkSortWatched:
		return "Watched"
	case db.LinkSortDuration:
		return "Length"
	case db.LinkSortTitle:
		return "Title"
	case db.LinkSortChannel:
		return "Channel"
	default:
		return "Date"
	}
}

func (f linksFilterState) HasFilters() bool {
	return f.Query != "" ||
		f.Channel != "" ||
		f.DateFrom != "" ||
		f.DateTo != "" ||
		(f.Kind != "" && f.Kind != "all") ||
		(f.Source != "" && f.Source != "all") ||
		f.Duration != "" ||
		f.MinWatched > 0
}

func (f linksFilterState) HasAnyCustom() bool {
	return f.HasFilters() ||
		(f.Sort != "" && f.Sort != db.LinkSortDate) ||
		(f.Dir != "" && f.Dir != db.SortDirDesc)
}

func (f linksFilterState) PageURL(page int) string {
	vals := url.Values{}
	if f.Query != "" {
		vals.Set("q", f.Query)
	}
	if f.Channel != "" {
		vals.Set("channel", f.Channel)
	}
	if f.DateFrom != "" {
		vals.Set("from", f.DateFrom)
	}
	if f.DateTo != "" {
		vals.Set("to", f.DateTo)
	}
	if f.Kind != "" && f.Kind != "all" {
		vals.Set("kind", f.Kind)
	}
	if f.Source != "" && f.Source != "all" {
		vals.Set("source", f.Source)
	}
	if f.Duration != "" {
		vals.Set("duration", f.Duration)
	}
	if f.MinWatched > 0 {
		vals.Set("min_watched", strconv.Itoa(f.MinWatched))
	}
	if f.Sort != "" && f.Sort != db.LinkSortDate {
		vals.Set("sort", f.Sort)
	}
	if f.Dir != "" && f.Dir != db.SortDirDesc {
		vals.Set("dir", f.Dir)
	}
	if page > 1 {
		vals.Set("page", strconv.Itoa(page))
	}
	enc := vals.Encode()
	if enc == "" {
		return "/links"
	}
	return "/links?" + enc
}

func (f linksFilterState) DurationLabel() string {
	switch f.Duration {
	case db.LinkDurationShort:
		return "Short (< 5m)"
	case db.LinkDurationMedium:
		return "Medium (5–20m)"
	case db.LinkDurationLong:
		return "Long (20m+)"
	default:
		return ""
	}
}

func (f linksFilterState) MinWatchedLabel() string {
	if f.MinWatched <= 0 {
		return ""
	}
	if f.MinWatched%60 == 0 {
		return fmt.Sprintf("%dm+", f.MinWatched/60)
	}
	return fmt.Sprintf("%ds+", f.MinWatched)
}

func parseLinksFilter(q url.Values) (linksFilterState, db.LinkFilter) {
	state := linksFilterState{
		Query:   strings.TrimSpace(q.Get("q")),
		Channel: strings.TrimSpace(q.Get("channel")),
		Kind:    "all",
		Source:  "all",
		Sort:    db.LinkSortDate,
		Dir:     db.SortDirDesc,
	}

	var dbFilter db.LinkFilter
	dbFilter.Query = state.Query
	dbFilter.Channel = state.Channel

	switch kind := strings.ToLower(strings.TrimSpace(q.Get("kind"))); kind {
	case db.LinkKindYouTube, db.LinkKindCustom:
		state.Kind = kind
		dbFilter.Kind = kind
	}

	switch src := strings.ToLower(strings.TrimSpace(q.Get("source"))); src {
	case db.LinkSourceAuto, db.LinkSourceManual:
		state.Source = src
		dbFilter.Source = src
	}

	switch dur := strings.ToLower(strings.TrimSpace(q.Get("duration"))); dur {
	case db.LinkDurationShort, db.LinkDurationMedium, db.LinkDurationLong:
		state.Duration = dur
		dbFilter.Duration = dur
	}

	if rawMW := strings.TrimSpace(q.Get("min_watched")); rawMW != "" {
		if parsed, err := strconv.Atoi(rawMW); err == nil && parsed > 0 {
			state.MinWatched = parsed
			dbFilter.MinWatchedMS = int64(parsed) * 1000
		}
	}

	if rawFrom := strings.TrimSpace(q.Get("from")); rawFrom != "" {
		if t, err := time.Parse("2006-01-02", rawFrom); err == nil {
			utc := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			state.DateFrom = utc.Format("2006-01-02")
			dbFilter.DateFrom = &utc
		}
	}
	if rawTo := strings.TrimSpace(q.Get("to")); rawTo != "" {
		if t, err := time.Parse("2006-01-02", rawTo); err == nil {
			utc := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			state.DateTo = utc.Format("2006-01-02")
			nextDay := utc.AddDate(0, 0, 1)
			dbFilter.DateTo = &nextDay
		}
	}

	switch sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort"))); sortBy {
	case db.LinkSortDate, db.LinkSortViews, db.LinkSortWatched, db.LinkSortDuration, db.LinkSortTitle, db.LinkSortChannel:
		state.Sort = sortBy
	}
	dbFilter.Sort = state.Sort

	if strings.EqualFold(strings.TrimSpace(q.Get("dir")), db.SortDirAsc) {
		state.Dir = db.SortDirAsc
	}
	dbFilter.Dir = state.Dir

	page := 1
	if pStr := strings.TrimSpace(q.Get("page")); pStr != "" {
		if parsed, err := strconv.Atoi(pStr); err == nil && parsed > 0 {
			page = parsed
		}
	}
	dbFilter.Page = page
	dbFilter.PerPage = defaultLinksPerPage

	return state, dbFilter
}

type linksViewData struct {
	baseViewData
	Result *db.LinkListResult
	Filter linksFilterState
}

func (s *Server) handleLinks(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
		return
	}

	filterState, dbFilter := parseLinksFilter(r.URL.Query())

	res, err := s.db.ListLinksFeed(r.Context(), dbFilter)
	if err != nil {
		s.logger.Error("list links feed failed", "error", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load links feed.")
		return
	}
	if res == nil {
		res = &db.LinkListResult{
			Items:   []db.ArchiveLinkWithVOD{},
			Page:    dbFilter.Page,
			PerPage: defaultLinksPerPage,
		}
	}

	isPartial := r.Header.Get("HX-Request") == "true" &&
		r.Header.Get("HX-Target") != "main-content" &&
		r.Header.Get("HX-History-Restore-Request") != "true"

	if !isPartial && filterState.Channel != "" {
		if avKey, avErr := s.db.GetChannelAvatarKey(r.Context(), filterState.Channel); avErr != nil {
			s.logger.Warn("get channel avatar key failed", "channel", filterState.Channel, "error", avErr)
		} else {
			filterState.ChannelAvatarKey = avKey
		}
	}

	view := linksViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "links",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Result: res,
		Filter: filterState,
	}

	if isPartial {
		s.renderPartial(w, "links_grid", http.StatusOK, view)
		return
	}

	s.renderPage(w, "links", http.StatusOK, view)
}

func (s *Server) handleLinksChannelsPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("channel_q"))
	selected := strings.TrimSpace(r.URL.Query().Get("channel"))
	if selected == "" {
		selected = strings.TrimSpace(r.URL.Query().Get("selected"))
	}
	channels, err := s.db.ListDistinctLinkChannels(r.Context(), q, defaultLinkChannelLimit)
	if err != nil {
		s.logger.Error("list distinct link channels failed", "query", q, "error", err)
		http.Error(w, "Failed to load channels", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	s.renderPartial(w, "links_channels", http.StatusOK, struct {
		Channels []db.LinkChannelOption
		Query    string
		Selected string
	}{
		Channels: channels,
		Query:    q,
		Selected: selected,
	})
}

func (s *Server) renderAdminNoticeErr(w http.ResponseWriter, r *http.Request, status int, msg string) {
	code := status
	if r.Header.Get("HX-Request") == "true" {
		// HTMX 2.x swaps 200 responses cleanly to display inline error notices.
		code = http.StatusOK
	}
	s.renderPartial(w, "admin_notice", code, adminNoticeViewData{
		IsError: true,
		Message: msg,
	})
}

func (s *Server) publishLinksUpdated(archiveID uuid.UUID, reason string) {
	if s.eventBus == nil {
		return
	}
	var scope map[string]string
	data := map[string]any{"reason": reason}
	if archiveID != uuid.Nil {
		scope = map[string]string{"archive_id": archiveID.String()}
		data["archive_id"] = archiveID
	}
	s.eventBus.Publish(events.TopicLinks, events.Event{
		Type:  events.LinksUpdated,
		Scope: scope,
		Data:  data,
	})
}

func (s *Server) publishArchiveUpdated(archiveID uuid.UUID, reason string) {
	if s.eventBus == nil {
		return
	}
	var scope map[string]string
	data := map[string]any{"reason": reason}
	if archiveID != uuid.Nil {
		scope = map[string]string{"archive_id": archiveID.String()}
		data["archive_id"] = archiveID
	}
	s.eventBus.Publish(events.TopicArchives, events.Event{
		Type:  events.ArchiveUpdated,
		Scope: scope,
		Data:  data,
	})
}

func (s *Server) captureFrameThumbnailBounded(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (string, error) {
	if s.linkHelper == nil {
		return "", nil
	}
	select {
	case s.thumbSem <- struct{}{}:
		defer func() { <-s.thumbSem }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	capCtx, cancel := context.WithTimeout(ctx, thumbCaptureTimeout)
	defer cancel()
	return s.linkHelper.CaptureFrameThumbnail(capCtx, archiveID, offsetMS)
}

func (s *Server) handleModArchiveOptionsPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	q := strings.TrimSpace(r.URL.Query().Get("q"))
	selected := strings.TrimSpace(r.URL.Query().Get("selected"))
	if selected == "" {
		selected = strings.TrimSpace(r.URL.Query().Get("archive_id"))
	}

	res, err := s.db.ListArchives(r.Context(), db.ArchiveFilter{
		Query:   q,
		Page:    1,
		PerPage: adminArchiveDropdownLimit,
	})
	if err != nil {
		s.logger.Error("mod archive options query failed", "query", q, "error", err)
		http.Error(w, "Failed to load archives", http.StatusInternalServerError)
		return
	}

	var items []db.ArchiveSummary
	if res != nil {
		items = res.Items
	}

	var buf bytes.Buffer
	if err := archiveOptionsTmpl.Execute(&buf, struct {
		Items    []db.ArchiveSummary
		Selected string
	}{
		Items:    items,
		Selected: selected,
	}); err != nil {
		s.logger.Error("render mod archive options failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = buf.WriteTo(w)
}

func (s *Server) handleModLinkDismiss(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}

	if err := s.db.UpdateArchiveLinksScanStatus(r.Context(), archiveID, db.LinksScanDismissed, ""); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("mod dismiss link warning failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to dismiss warning.")
		return
	}

	s.publishArchiveUpdated(archiveID, "link_warning_dismissed")
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: "Marked OK — warning dismissed",
	})
}

func (s *Server) handleModLinkRescan(w http.ResponseWriter, r *http.Request) {
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}

	_ = r.ParseForm()
	rawFull := strings.TrimSpace(r.FormValue("full_vod"))
	fullVOD := rawFull == "1" || strings.EqualFold(rawFull, "true")

	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline controller is not configured.")
		return
	}

	actor := s.currentUser(r)
	actorLogin := ""
	if actor != nil {
		actorLogin = actor.Login
	}

	batch, err := s.pipeline.TriggerExtractLinksBatch(r.Context(), archiveID, fullVOD, actorLogin)
	if err != nil {
		s.logger.Error("mod link rescan trigger failed", "archive_id", archiveID, "full_vod", fullVOD, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue link extraction scan."),
		})
		return
	}

	prefix := fmt.Sprintf("Link extraction re-scan queued for archive %s.", shortID(archiveID))
	if fullVOD {
		prefix = fmt.Sprintf("Full VOD link scan queued for archive %s.", shortID(archiveID))
	}
	var msg any = prefix
	if actor.HasAdmin() {
		msg = batchNoticeHTML(prefix, batch)
	}
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: msg,
	})
}
