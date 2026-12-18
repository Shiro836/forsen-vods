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

func (f linksFilterState) ToFilterBar() filterBarData {
	chAvatar := ""
	if f.ChannelAvatarKey != "" {
		chAvatar = "/media/" + f.ChannelAvatarKey
	}
	kindVal := ""
	kindDisp := ""
	if f.Kind == db.LinkKindYouTube {
		kindVal, kindDisp = f.Kind, "YouTube"
	} else if f.Kind == db.LinkKindCustom {
		kindVal, kindDisp = f.Kind, "Custom"
	}
	srcVal := ""
	srcDisp := ""
	if f.Source == db.LinkSourceAuto {
		srcVal, srcDisp = f.Source, "Auto"
	} else if f.Source == db.LinkSourceManual {
		srcVal, srcDisp = f.Source, "Manual"
	}
	mwVal := ""
	if f.MinWatched > 0 {
		mwVal = strconv.Itoa(f.MinWatched)
	}
	dr := formatDateRangeLabel(f.DateFrom, f.DateTo)

	var chips []filterChip
	if f.Channel != "" {
		chips = append(chips, filterChip{Group: "channel", Value: f.Channel, SubID: "lfb-sub-channel", Avatar: chAvatar, Title: "Change channel filter"})
	}
	if dr != "" {
		chips = append(chips, filterChip{Group: "date", Label: "Date", Value: dr, SubID: "lfb-sub-date", Title: "Change date range"})
	}
	if kindDisp != "" {
		chips = append(chips, filterChip{Group: "kind", Label: "Type", Value: kindDisp, SubID: "lfb-sub-kind", Title: "Change type filter"})
	}
	if srcDisp != "" {
		chips = append(chips, filterChip{Group: "source", Label: "Source", Value: srcDisp, SubID: "lfb-sub-source", Title: "Change source filter"})
	}
	if f.DurationLabel() != "" {
		chips = append(chips, filterChip{Group: "duration", Label: "Length", Value: f.DurationLabel(), SubID: "lfb-sub-duration", Title: "Change video length filter"})
	}
	if f.MinWatchedLabel() != "" {
		chips = append(chips, filterChip{Group: "min_watched", Label: "Watched", Value: f.MinWatchedLabel(), SubID: "lfb-sub-watched", Title: "Change minimum watched filter"})
	}

	return filterBarData{
		Prefix:            "lfb",
		FormID:            "links-filter-form",
		Action:            "/links",
		Target:            "#links-grid-partial",
		SearchID:          "filter-links-q",
		SearchLabel:       "Search links, channels, tags, or URLs",
		SearchPlaceholder: "Search videos, tags, or paste a YouTube URL...",
		SearchValue:       f.Query,
		Sort:              f.Sort,
		SortLabel:         f.SortLabel(),
		Dir:               f.Dir,
		DefaultSort:       db.LinkSortDate,
		DefaultDir:        db.SortDirDesc,
		HasFilters:        f.HasFilters(),
		ActiveCount:       len(chips),
		Fields: []filterHiddenField{
			{Name: "channel", Value: f.Channel, Display: f.Channel, Avatar: chAvatar, ChipGroup: "channel", ChipSub: "lfb-sub-channel"},
			{Name: "from", Value: f.DateFrom, ChipGroup: "date", ChipLabel: "Date", ChipSub: "lfb-sub-date"},
			{Name: "to", Value: f.DateTo, ChipGroup: "date", ChipLabel: "Date", ChipSub: "lfb-sub-date"},
			{Name: "kind", Value: kindVal, Display: kindDisp, ChipGroup: "kind", ChipLabel: "Type", ChipSub: "lfb-sub-kind"},
			{Name: "source", Value: srcVal, Display: srcDisp, ChipGroup: "source", ChipLabel: "Source", ChipSub: "lfb-sub-source"},
			{Name: "duration", Value: f.Duration, Display: f.DurationLabel(), ChipGroup: "duration", ChipLabel: "Length", ChipSub: "lfb-sub-duration"},
			{Name: "min_watched", Value: mwVal, Display: f.MinWatchedLabel(), ChipGroup: "min_watched", ChipLabel: "Watched", ChipSub: "lfb-sub-watched"},
		},
		Chips: chips,
		Categories: []filterCategory{
			{
				ID: "lfb-cat-channel", SubID: "lfb-sub-channel", Group: "channel", Label: "Channel", Icon: "user",
				Active: f.Channel != "", Kind: "picker",
				PickerURL: "/links/partials/channels", PickerParam: "channel_q", PickerField: "channel",
				PickerPlaceholder: "Search channels...", PickerLoading: "Loading channels…",
			},
			{
				ID: "lfb-cat-date", SubID: "lfb-sub-date", Group: "date", Label: "Date range", Icon: "calendar",
				Active: dr != "", Kind: "date", DateFrom: f.DateFrom, DateTo: f.DateTo,
			},
			{
				ID: "lfb-cat-kind", SubID: "lfb-sub-kind", Group: "kind", Label: "Type", Icon: "video",
				Active: kindVal != "", Kind: "radio",
				Options: []filterOption{
					{Value: "", Label: "All types", Checked: kindVal == ""},
					{Value: db.LinkKindYouTube, Label: "YouTube", ChipLabel: "YouTube", Checked: f.Kind == db.LinkKindYouTube},
					{Value: db.LinkKindCustom, Label: "Custom", ChipLabel: "Custom", Checked: f.Kind == db.LinkKindCustom},
				},
			},
			{
				ID: "lfb-cat-source", SubID: "lfb-sub-source", Group: "source", Label: "Source", Icon: "sparkle",
				Active: srcVal != "", Kind: "radio",
				Options: []filterOption{
					{Value: "", Label: "All sources", Checked: srcVal == ""},
					{Value: db.LinkSourceAuto, Label: "Auto-detected", ChipLabel: "Auto", Checked: f.Source == db.LinkSourceAuto},
					{Value: db.LinkSourceManual, Label: "Manual", ChipLabel: "Manual", Checked: f.Source == db.LinkSourceManual},
				},
			},
			{
				ID: "lfb-cat-duration", SubID: "lfb-sub-duration", Group: "duration", Label: "Video length", Icon: "clock",
				Active: f.Duration != "", Kind: "radio",
				Options: []filterOption{
					{Value: "", Label: "Any length", Checked: f.Duration == ""},
					{Value: db.LinkDurationShort, Label: "Short (< 5m)", ChipLabel: "Short (< 5m)", Checked: f.Duration == db.LinkDurationShort},
					{Value: db.LinkDurationMedium, Label: "Medium (5–20m)", ChipLabel: "Medium (5–20m)", Checked: f.Duration == db.LinkDurationMedium},
					{Value: db.LinkDurationLong, Label: "Long (20m+)", ChipLabel: "Long (20m+)", Checked: f.Duration == db.LinkDurationLong},
				},
			},
			{
				ID: "lfb-cat-watched", SubID: "lfb-sub-watched", Group: "min_watched", Label: "Watched time", Icon: "eye",
				Active: f.MinWatched > 0, Kind: "radio",
				Options: []filterOption{
					{Value: "", Label: "Any watched", Checked: f.MinWatched == 0},
					{Value: "30", Label: "30s+", ChipLabel: "30s+", Checked: f.MinWatched == 30},
					{Value: "120", Label: "2m+", ChipLabel: "2m+", Checked: f.MinWatched == 120},
					{Value: "300", Label: "5m+", ChipLabel: "5m+", Checked: f.MinWatched == 300},
					{Value: "600", Label: "10m+", ChipLabel: "10m+", Checked: f.MinWatched == 600},
				},
			},
		},
		SortOptions: []filterOption{
			{Value: db.LinkSortDate, Label: "Date watched", ShortLabel: "Date", Checked: f.Sort == db.LinkSortDate},
			{Value: db.LinkSortViews, Label: "Views", ShortLabel: "Views", Checked: f.Sort == db.LinkSortViews},
			{Value: db.LinkSortWatched, Label: "Time watched", ShortLabel: "Watched", Checked: f.Sort == db.LinkSortWatched},
			{Value: db.LinkSortDuration, Label: "Video length", ShortLabel: "Length", Checked: f.Sort == db.LinkSortDuration},
			{Value: db.LinkSortTitle, Label: "Title", ShortLabel: "Title", Checked: f.Sort == db.LinkSortTitle},
			{Value: db.LinkSortChannel, Label: "Channel", ShortLabel: "Channel", Checked: f.Sort == db.LinkSortChannel},
		},
	}
}

type linksViewData struct {
	baseViewData
	Result    *db.LinkListResult
	Filter    linksFilterState
	FilterBar filterBarData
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
		Result:    res,
		Filter:    filterState,
		FilterBar: filterState.ToFilterBar(),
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
	items := make([]filterPickerItem, 0, len(channels))
	for _, ch := range channels {
		av := ""
		if ch.AvatarKey != "" {
			av = "/media/" + ch.AvatarKey
		}
		items = append(items, filterPickerItem{
			Value:     ch.ChannelName,
			Label:     ch.ChannelName,
			AvatarURL: av,
			Count:     ch.LinkCount,
			Selected:  selected != "" && strings.EqualFold(ch.ChannelName, selected),
		})
	}
	w.Header().Set("Cache-Control", "no-cache")
	s.renderPartial(w, "filter_picker_items", http.StatusOK, filterPickerData{
		Field:      "channel",
		Query:      q,
		EmptyNoun:  "channels",
		GroupLabel: "Channels",
		Items:      items,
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
