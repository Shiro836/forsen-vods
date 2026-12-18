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
	Duration         string
	MinWatched       int
	Sort             string
	Dir              string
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
	return buildFilterURL("/links", vals, page)
}

func (f linksFilterState) DurationLabel() string {
	switch f.Duration {
	case db.LinkDurationShort:
		return "Under 2m"
	case db.LinkDurationMedium:
		return "2–5m"
	case db.LinkDurationLong:
		return "5–15m"
	case db.LinkDurationXLong:
		return "15m+"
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

	switch dur := strings.ToLower(strings.TrimSpace(q.Get("duration"))); dur {
	case db.LinkDurationShort, db.LinkDurationMedium, db.LinkDurationLong, db.LinkDurationXLong:
		state.Duration = dur
		dbFilter.Duration = dur
	}

	if rawMW := strings.TrimSpace(q.Get("min_watched")); rawMW != "" {
		if parsed, err := strconv.Atoi(rawMW); err == nil && parsed > 0 {
			state.MinWatched = parsed
			dbFilter.MinWatchedMS = int64(parsed) * 1000
		}
	}

	state.DateFrom, state.DateTo, dbFilter.DateFrom, dbFilter.DateTo = parseDateRange(q)

	switch sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort"))); sortBy {
	case db.LinkSortDate, db.LinkSortViews, db.LinkSortWatched, db.LinkSortDuration, db.LinkSortTitle, db.LinkSortChannel:
		state.Sort = sortBy
	}
	dbFilter.Sort = state.Sort

	state.Dir = parseSortDir(q)
	dbFilter.Dir = state.Dir

	dbFilter.Page = parsePage(q)
	dbFilter.PerPage = defaultLinksPerPage

	return state, dbFilter
}

func (f linksFilterState) hiddenParams(exclude ...string) []hiddenParam {
	mwVal := ""
	if f.MinWatched > 0 {
		mwVal = strconv.Itoa(f.MinWatched)
	}
	all := []hiddenParam{
		{Name: "q", Value: f.Query},
		{Name: "channel", Value: f.Channel},
		{Name: "from", Value: f.DateFrom},
		{Name: "to", Value: f.DateTo},
		{Name: "duration", Value: f.Duration},
		{Name: "min_watched", Value: mwVal},
	}
	if f.Kind != "" && f.Kind != "all" {
		all = append(all, hiddenParam{Name: "kind", Value: f.Kind})
	}
	if f.Sort != "" && f.Sort != db.LinkSortDate {
		all = append(all, hiddenParam{Name: "sort", Value: f.Sort})
	}
	if f.Dir != "" && f.Dir != db.SortDirDesc {
		all = append(all, hiddenParam{Name: "dir", Value: f.Dir})
	}
	return filterHiddenParams(all, exclude...)
}

func (f linksFilterState) ToFilterBar() filterBarData {
	// Omit q from link URLs; HTMX includes the live #filter-links-q value on every request.
	base := f
	base.Query = ""
	urlWith := func(fn func(*linksFilterState)) string {
		c := base
		fn(&c)
		return c.PageURL(1)
	}

	chAvatar := ""
	if f.ChannelAvatarKey != "" {
		chAvatar = mediaURLForKey(f.ChannelAvatarKey)
	}
	dr := formatDateRangeLabel(f.DateFrom, f.DateTo)

	var chips []filterChip
	if f.Channel != "" {
		chips = append(chips, filterChip{
			Group: "channel", Value: f.Channel, SubID: "lfb-sub-channel",
			RemoveURL: urlWith(func(c *linksFilterState) { c.Channel = "" }),
			Avatar:    chAvatar, Title: "Change channel filter",
		})
	}
	if dr != "" {
		chips = append(chips, filterChip{
			Group: "date", Label: "Date", Value: dr, SubID: "lfb-sub-date",
			RemoveURL: urlWith(func(c *linksFilterState) { c.DateFrom, c.DateTo = "", "" }),
			Title:     "Change date range",
		})
	}
	if f.DurationLabel() != "" {
		chips = append(chips, filterChip{
			Group: "duration", Label: "Length", Value: f.DurationLabel(), SubID: "lfb-sub-duration",
			RemoveURL: urlWith(func(c *linksFilterState) { c.Duration = "" }),
			Title:     "Change video length filter",
		})
	}
	if f.MinWatchedLabel() != "" {
		chips = append(chips, filterChip{
			Group: "min_watched", Label: "Watched", Value: f.MinWatchedLabel(), SubID: "lfb-sub-watched",
			RemoveURL: urlWith(func(c *linksFilterState) { c.MinWatched = 0 }),
			Title:     "Change minimum watched filter",
		})
	}

	return filterBarData{
		Prefix:            "lfb",
		FormID:            "links-filter-form",
		Action:            "/links",
		CatalogTarget:     "#links-catalog",
		GridTarget:        "#links-grid-partial",
		SearchID:          "filter-links-q",
		SearchLabel:       "Search links, channels, tags, or URLs",
		SearchPlaceholder: "Search videos, tags, or paste a YouTube URL...",
		SearchValue:       f.Query,
		SortLabel:         f.SortLabel(),
		Dir:               f.Dir,
		DirToggleURL:      urlWith(func(c *linksFilterState) { c.Dir = toggleSortDir(f.Dir) }),
		HasFilters:        f.HasFilters(),
		ActiveCount:       len(chips),
		HiddenFields:      f.hiddenParams("q"),
		Chips:             chips,
		Categories: []filterCategory{
			{
				ID: "lfb-cat-channel", SubID: "lfb-sub-channel", Group: "channel", Label: "Channel", Icon: "user",
				Active: f.Channel != "", Kind: "picker",
				PickerURL: "/links/partials/channels",
				PickerParam: "channel_q", PickerPlaceholder: "Search channels...", PickerLoading: "Loading channels…",
			},
			{
				ID: "lfb-cat-date", SubID: "lfb-sub-date", Group: "date", Label: "Date range", Icon: "calendar",
				Active: dr != "", Kind: "date", DateFrom: f.DateFrom, DateTo: f.DateTo,
				DateClearURL: urlWith(func(c *linksFilterState) { c.DateFrom, c.DateTo = "", "" }),
				DatePresets: buildDatePresets(func(from, to string) string {
					return urlWith(func(c *linksFilterState) { c.DateFrom, c.DateTo = from, to })
				}),
				DateHiddenFields: f.hiddenParams("q", "from", "to"),
			},
			{
				ID: "lfb-cat-duration", SubID: "lfb-sub-duration", Group: "duration", Label: "Video length", Icon: "clock",
				Active: f.Duration != "", Kind: "radio",
				Options: []filterOption{
					{Label: "Any length", URL: urlWith(func(c *linksFilterState) { c.Duration = "" }), Checked: f.Duration == ""},
					{Label: "Under 2m", URL: urlWith(func(c *linksFilterState) { c.Duration = db.LinkDurationShort }), Checked: f.Duration == db.LinkDurationShort},
					{Label: "2–5m", URL: urlWith(func(c *linksFilterState) { c.Duration = db.LinkDurationMedium }), Checked: f.Duration == db.LinkDurationMedium},
					{Label: "5–15m", URL: urlWith(func(c *linksFilterState) { c.Duration = db.LinkDurationLong }), Checked: f.Duration == db.LinkDurationLong},
					{Label: "15m+", URL: urlWith(func(c *linksFilterState) { c.Duration = db.LinkDurationXLong }), Checked: f.Duration == db.LinkDurationXLong},
				},
			},
			{
				ID: "lfb-cat-watched", SubID: "lfb-sub-watched", Group: "min_watched", Label: "Watched time", Icon: "eye",
				Active: f.MinWatched > 0, Kind: "radio",
				Options: []filterOption{
					{Label: "Any", URL: urlWith(func(c *linksFilterState) { c.MinWatched = 0 }), Checked: f.MinWatched == 0},
					{Label: "1m+", URL: urlWith(func(c *linksFilterState) { c.MinWatched = 60 }), Checked: f.MinWatched == 60},
					{Label: "3m+", URL: urlWith(func(c *linksFilterState) { c.MinWatched = 180 }), Checked: f.MinWatched == 180},
					{Label: "5m+", URL: urlWith(func(c *linksFilterState) { c.MinWatched = 300 }), Checked: f.MinWatched == 300},
				},
			},
		},
		SortOptions: []filterOption{
			{Label: "Date watched", URL: urlWith(func(c *linksFilterState) { c.Sort = db.LinkSortDate }), Checked: f.Sort == db.LinkSortDate},
			{Label: "Views", URL: urlWith(func(c *linksFilterState) { c.Sort = db.LinkSortViews }), Checked: f.Sort == db.LinkSortViews},
			{Label: "Time watched", URL: urlWith(func(c *linksFilterState) { c.Sort = db.LinkSortWatched }), Checked: f.Sort == db.LinkSortWatched},
			{Label: "Video length", URL: urlWith(func(c *linksFilterState) { c.Sort = db.LinkSortDuration }), Checked: f.Sort == db.LinkSortDuration},
			{Label: "Title", URL: urlWith(func(c *linksFilterState) { c.Sort = db.LinkSortTitle }), Checked: f.Sort == db.LinkSortTitle},
			{Label: "Channel", URL: urlWith(func(c *linksFilterState) { c.Sort = db.LinkSortChannel }), Checked: f.Sort == db.LinkSortChannel},
		},
	}
}

type linksViewData struct {
	baseViewData
	Result     *db.LinkListResult
	Filter     linksFilterState
	FilterBar  filterBarData
	Pagination paginationData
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

	hxTarget := r.Header.Get("HX-Target")
	isPartial := r.Header.Get("HX-Request") == "true" &&
		hxTarget != "main-content" &&
		r.Header.Get("HX-History-Restore-Request") != "true"
	isCatalog := isPartial && hxTarget == "links-catalog"
	isSSERefresh := isPartial && r.Header.Get("HX-Trigger") == "links-grid-partial"

	if (!isPartial || isCatalog) && filterState.Channel != "" {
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
		Result:     res,
		Filter:     filterState,
		FilterBar:  filterState.ToFilterBar(),
		Pagination: buildPagination("Links pages", "#links-grid-partial", "/links", res.Page, res.TotalPages, filterState.hiddenParams("page"), filterState.PageURL),
	}

	if isPartial {
		if !isSSERefresh {
			w.Header().Set("HX-Push-Url", filterState.PageURL(res.Page))
		}
		if isCatalog {
			s.renderPartial(w, "links_catalog", http.StatusOK, view)
			return
		}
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
	filterState, _ := parseLinksFilter(r.URL.Query())
	channels, err := s.db.ListDistinctLinkChannels(r.Context(), q, defaultLinkChannelLimit)
	if err != nil {
		s.logger.Error("list distinct link channels failed", "query", q, "error", err)
		http.Error(w, "Failed to load channels", http.StatusInternalServerError)
		return
	}
	base := filterState
	base.Query = ""
	items := make([]filterPickerItem, 0, len(channels))
	for _, ch := range channels {
		av := ""
		if ch.AvatarKey != "" {
			av = mediaURLForKey(ch.AvatarKey)
		}
		sel := filterState.Channel != "" && strings.EqualFold(ch.ChannelName, filterState.Channel)
		c := base
		if sel {
			c.Channel = ""
		} else {
			c.Channel = ch.ChannelName
		}
		items = append(items, filterPickerItem{
			Label:     ch.ChannelName,
			URL:       c.PageURL(1),
			AvatarURL: av,
			Count:     ch.LinkCount,
			Selected:  sel,
		})
	}
	w.Header().Set("Cache-Control", "no-cache")
	s.renderPartial(w, "filter_picker_items", http.StatusOK, filterPickerData{
		CatalogTarget: "#links-catalog",
		SearchID:      "filter-links-q",
		Query:         q,
		EmptyNoun:     "channels",
		GroupLabel:    "Channels",
		Items:         items,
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

func (s *Server) renderArchiveOptionsHTML(ctx context.Context, q, selected string) ([]byte, bool, error) {
	res, err := s.db.ListArchives(ctx, db.ArchiveFilter{
		Query:   q,
		Page:    1,
		PerPage: adminArchiveDropdownLimit,
	})
	if err != nil {
		return nil, false, err
	}

	var items []db.ArchiveSummary
	if res != nil {
		items = res.Items
	}

	selectedPresent := false
	if selected != "" {
		for _, item := range items {
			if item.ID.String() == selected {
				selectedPresent = true
				break
			}
		}
	}

	var buf bytes.Buffer
	if err := archiveOptionsTmpl.Execute(&buf, struct {
		Items    []db.ArchiveSummary
		Selected string
	}{
		Items:    items,
		Selected: selected,
	}); err != nil {
		return nil, false, err
	}
	return buf.Bytes(), selectedPresent, nil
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

	opts, _, err := s.renderArchiveOptionsHTML(r.Context(), q, selected)
	if err != nil {
		s.logger.Error("mod archive options render failed", "query", q, "error", err)
		http.Error(w, "Failed to load archives", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(opts)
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
