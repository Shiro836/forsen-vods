package web

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultArchivesPerPage = 24
	defaultVODGameLimit    = 1000
	maxViewerChartPoints   = 120
	vodRecentClipsLimit    = 10
)

type baseViewData struct {
	AssetVersion string
	ColorScheme  string
	ActiveNav    string
	Live         LiveState
	User         *SessionUser
}

type vodsFilterState struct {
	Query      string
	Game       string
	GameBoxArt string
	DateFrom   string
	DateTo     string
	Duration   string
	Codec      string
	Sort       string
	Dir        string
}

func (f vodsFilterState) HasFilters() bool {
	return f.Query != "" || f.Game != "" || f.DateFrom != "" || f.DateTo != "" ||
		f.Duration != "" || (f.Codec != "" && f.Codec != "all")
}

func (f vodsFilterState) DurationLabel() string {
	switch f.Duration {
	case db.ArchiveDurationShort:
		return "Under 5h"
	case db.ArchiveDurationNormal:
		return "5–7h"
	case db.ArchiveDurationLong:
		return "7h+"
	default:
		return ""
	}
}

func (f vodsFilterState) SortLabel() string {
	switch f.Sort {
	case db.ArchiveSortDuration:
		return "Duration"
	case db.ArchiveSortLinks:
		return "Links"
	case db.ArchiveSortTitle:
		return "Title"
	default:
		return "Date"
	}
}

func (f vodsFilterState) PageURL(page int) string {
	vals := url.Values{}
	if f.Query != "" {
		vals.Set("q", f.Query)
	}
	if f.Game != "" {
		vals.Set("game", f.Game)
	}
	if f.DateFrom != "" {
		vals.Set("from", f.DateFrom)
	}
	if f.DateTo != "" {
		vals.Set("to", f.DateTo)
	}
	if f.Duration != "" {
		vals.Set("duration", f.Duration)
	}
	if f.Codec != "" && f.Codec != "all" {
		vals.Set("codec", f.Codec)
	}
	if f.Sort != "" && f.Sort != db.ArchiveSortDate {
		vals.Set("sort", f.Sort)
	}
	if f.Dir != "" && f.Dir != db.SortDirDesc {
		vals.Set("dir", f.Dir)
	}
	return buildFilterURL("/vods", vals, page)
}

func parseVODsFilter(q url.Values) (vodsFilterState, db.ArchiveFilter) {
	state := vodsFilterState{
		Query: strings.TrimSpace(q.Get("q")),
		Game:  strings.TrimSpace(q.Get("game")),
		Codec: "all",
		Sort:  db.ArchiveSortDate,
		Dir:   db.SortDirDesc,
	}
	dbFilter := db.ArchiveFilter{
		Query: state.Query,
		Game:  state.Game,
	}
	switch codec := strings.ToLower(strings.TrimSpace(q.Get("codec"))); codec {
	case db.CodecAV1, db.CodecH264:
		state.Codec = codec
		dbFilter.Codec = codec
	}
	switch dur := strings.ToLower(strings.TrimSpace(q.Get("duration"))); dur {
	case db.ArchiveDurationShort, db.ArchiveDurationNormal, db.ArchiveDurationLong:
		state.Duration = dur
		dbFilter.Duration = dur
	}
	state.DateFrom, state.DateTo, dbFilter.DateFrom, dbFilter.DateTo = parseDateRange(q)
	switch sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort"))); sortBy {
	case db.ArchiveSortDate, db.ArchiveSortDuration, db.ArchiveSortLinks, db.ArchiveSortTitle:
		state.Sort = sortBy
	}
	dbFilter.Sort = state.Sort
	state.Dir = parseSortDir(q)
	dbFilter.Dir = state.Dir
	dbFilter.Page = parsePage(q)
	dbFilter.PerPage = defaultArchivesPerPage
	return state, dbFilter
}

func (f vodsFilterState) hiddenParams(exclude ...string) []hiddenParam {
	all := []hiddenParam{
		{Name: "q", Value: f.Query},
		{Name: "game", Value: f.Game},
		{Name: "from", Value: f.DateFrom},
		{Name: "to", Value: f.DateTo},
		{Name: "duration", Value: f.Duration},
	}
	if f.Codec != "" && f.Codec != "all" {
		all = append(all, hiddenParam{Name: "codec", Value: f.Codec})
	}
	if f.Sort != "" && f.Sort != db.ArchiveSortDate {
		all = append(all, hiddenParam{Name: "sort", Value: f.Sort})
	}
	if f.Dir != "" && f.Dir != db.SortDirDesc {
		all = append(all, hiddenParam{Name: "dir", Value: f.Dir})
	}
	return filterHiddenParams(all, exclude...)
}

func (f vodsFilterState) ToFilterBar(gamesPicker *filterPickerData) filterBarData {
	// Omit q from link URLs; HTMX includes the live #filter-q value on every request.
	base := f
	base.Query = ""
	urlWith := func(fn func(*vodsFilterState)) string {
		c := base
		fn(&c)
		return c.PageURL(1)
	}

	gameArt := ""
	if f.GameBoxArt != "" {
		gameArt = boxArtURL(f.GameBoxArt, 40, 53)
	}
	dr := formatDateRangeLabel(f.DateFrom, f.DateTo)

	var chips []filterChip
	if f.Game != "" {
		chips = append(chips, filterChip{
			Group: "game", Value: f.Game, SubID: "vfb-sub-game",
			RemoveURL: urlWith(func(c *vodsFilterState) { c.Game = "" }),
			Avatar:    gameArt, AvatarShape: "rect", Title: "Change game filter",
		})
	}
	if dr != "" {
		chips = append(chips, filterChip{
			Group: "date", Label: "Date", Value: dr, SubID: "vfb-sub-date",
			RemoveURL: urlWith(func(c *vodsFilterState) { c.DateFrom, c.DateTo = "", "" }),
			Title:     "Change date range",
		})
	}
	if f.DurationLabel() != "" {
		chips = append(chips, filterChip{
			Group: "duration", Label: "Duration", Value: f.DurationLabel(), SubID: "vfb-sub-duration",
			RemoveURL: urlWith(func(c *vodsFilterState) { c.Duration = "" }),
			Title:     "Change duration filter",
		})
	}

	return filterBarData{
		Prefix:            "vfb",
		FormID:            "vods-filter-form",
		Action:            "/vods",
		CatalogTarget:     "#vods-catalog",
		GridTarget:        "#vod-grid-partial",
		SearchID:          "filter-q",
		SearchLabel:       "Search streams or games",
		SearchPlaceholder: "Search streams, titles, or games...",
		SearchValue:       f.Query,
		SortLabel:         f.SortLabel(),
		Dir:               f.Dir,
		DirToggleURL:      urlWith(func(c *vodsFilterState) { c.Dir = toggleSortDir(f.Dir) }),
		HasFilters:        f.HasFilters(),
		ActiveCount:       len(chips),
		HiddenFields:      f.hiddenParams("q"),
		Chips:             chips,
		Categories: []filterCategory{
			{
				ID: "vfb-cat-game", SubID: "vfb-sub-game", Group: "game", Label: "Game", Icon: "gamepad",
				Active: f.Game != "", Kind: "picker",
				PickerURL: "/vods/partials/games",
				PickerParam: "game_q", PickerPlaceholder: "Search games...", PickerLoading: "Loading games…",
				PickerData: gamesPicker,
			},
			{
				ID: "vfb-cat-date", SubID: "vfb-sub-date", Group: "date", Label: "Date range", Icon: "calendar",
				Active: dr != "", Kind: "date", DateFrom: f.DateFrom, DateTo: f.DateTo,
				DateClearURL: urlWith(func(c *vodsFilterState) { c.DateFrom, c.DateTo = "", "" }),
				DatePresets: buildDatePresets(func(from, to string) string {
					return urlWith(func(c *vodsFilterState) { c.DateFrom, c.DateTo = from, to })
				}),
				DateHiddenFields: f.hiddenParams("q", "from", "to"),
			},
			{
				ID: "vfb-cat-duration", SubID: "vfb-sub-duration", Group: "duration", Label: "Duration", Icon: "clock",
				Active: f.Duration != "", Kind: "radio",
				Options: []filterOption{
					{Label: "Any duration", URL: urlWith(func(c *vodsFilterState) { c.Duration = "" }), Checked: f.Duration == ""},
					{Label: "Under 5h", URL: urlWith(func(c *vodsFilterState) { c.Duration = db.ArchiveDurationShort }), Checked: f.Duration == db.ArchiveDurationShort},
					{Label: "5–7h", URL: urlWith(func(c *vodsFilterState) { c.Duration = db.ArchiveDurationNormal }), Checked: f.Duration == db.ArchiveDurationNormal},
					{Label: "7h+", URL: urlWith(func(c *vodsFilterState) { c.Duration = db.ArchiveDurationLong }), Checked: f.Duration == db.ArchiveDurationLong},
				},
			},
		},
		SortOptions: []filterOption{
			{Label: "Date streamed", URL: urlWith(func(c *vodsFilterState) { c.Sort = db.ArchiveSortDate }), Checked: f.Sort == db.ArchiveSortDate},
			{Label: "Duration", URL: urlWith(func(c *vodsFilterState) { c.Sort = db.ArchiveSortDuration }), Checked: f.Sort == db.ArchiveSortDuration},
			{Label: "Most links", URL: urlWith(func(c *vodsFilterState) { c.Sort = db.ArchiveSortLinks }), Checked: f.Sort == db.ArchiveSortLinks},
			{Label: "Title", URL: urlWith(func(c *vodsFilterState) { c.Sort = db.ArchiveSortTitle }), Checked: f.Sort == db.ArchiveSortTitle},
		},
	}
}

type indexViewData struct {
	baseViewData
	Result     *db.ArchiveListResult
	Filter     vodsFilterState
	FilterBar  filterBarData
	Pagination paginationData
}

type vodPlayerConfig struct {
	ArchiveID       string              `json:"archiveId"`
	Title           string              `json:"title"`
	PosterURL       string              `json:"posterUrl,omitempty"`
	HLSURL          string              `json:"hlsUrl"`
	ThumbsVTTURL    string              `json:"thumbsVttUrl"`
	ChatManifestURL string              `json:"chatManifestUrl"`
	ChatVersion     int64               `json:"chatVersion,omitempty"`
	ChatBucketMS    int64               `json:"chatBucketMs"`
	ChatChunkCount  int                 `json:"chatChunkCount"`
	DurationMS      int64               `json:"durationMs"`
	IsLive          bool                `json:"isLive"`
	ActiveCodec     string              `json:"activeCodec"`
	HasSegmentIndex bool                `json:"hasSegmentIndex"`
	MaxCopySec      int                 `json:"maxCopySec"`
	MaxH264Sec      int                 `json:"maxH264Sec"`
	Chapters        []db.ArchiveChapter `json:"chapters"`
	MutedSegments   []db.MutedSegment   `json:"mutedSegments"`
	Links          []db.ArchiveLink    `json:"links"`
	ActiveLinkID   string              `json:"activeLinkId"`
	CurrentUserID  string              `json:"currentUserId,omitempty"`
	MyChatCount    int                 `json:"myChatCount,omitempty"`
	MyChatIndexed  bool                `json:"myChatIndexed,omitempty"`
}

type vodViewData struct {
	baseViewData
	Archive          *db.Archive
	PrevArchive      *db.AdjacentArchive
	NextArchive      *db.AdjacentArchive
	Meta             VODMeta
	Chapters         []db.ArchiveChapter
	Links            []db.ArchiveLink
	LinksJSON        template.JS
	ActiveLink       *db.ArchiveLink
	ActiveLinkIndex  int
	PrevLink         *db.ArchiveLink
	NextLink         *db.ArchiveLink
	ActiveLinkID     string
	ViewerSamples    []db.ViewerSample
	ViewerLinePoints string
	ViewerAreaPoints string
	PeakViewers      int
	AvgViewers       int
	RecentClips      []db.Clip
	ActiveHLSURL     string
	ThumbsVTTURL     string
	ChatManifestURL  string
	MyChatCount      int
	MyChatIndexed    bool
	MaxCopySec       int
	MaxH264Sec       int
	PlayerConfig     vodPlayerConfig
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
		return
	}

	filterState, dbFilter := parseVODsFilter(r.URL.Query())

	res, err := s.db.ListArchives(r.Context(), dbFilter)
	if err != nil {
		s.logger.Error("list archives failed", "error", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load VOD catalog.")
		return
	}

	hxTarget := r.Header.Get("HX-Target")
	isPartial := r.Header.Get("HX-Request") == "true" &&
		hxTarget != "main-content" &&
		r.Header.Get("HX-History-Restore-Request") != "true"
	isCatalog := isPartial && hxTarget == "vods-catalog"
	isSSERefresh := isPartial && r.Header.Get("HX-Trigger") == "vod-grid-partial"

	var gamesPicker *filterPickerData
	if !isPartial || isCatalog {
		games, gErr := s.db.ListDistinctGames(r.Context(), "", defaultVODGameLimit)
		if gErr != nil {
			s.logger.Warn("list distinct games failed", "error", gErr)
		} else {
			p := buildGamesPickerData(games, "", filterState)
			gamesPicker = &p
			if filterState.Game != "" {
				for _, g := range games {
					if strings.EqualFold(g.GameName, filterState.Game) {
						filterState.GameBoxArt = g.BoxArtURL
						break
					}
				}
			}
		}
		if filterState.Game != "" && filterState.GameBoxArt == "" {
			if art, artErr := s.db.GetGameBoxArtURL(r.Context(), filterState.Game); artErr != nil {
				s.logger.Warn("get game box art failed", "game", filterState.Game, "error", artErr)
			} else {
				filterState.GameBoxArt = art
			}
		}
	}

	view := indexViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "vods",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Result:     res,
		Filter:     filterState,
		FilterBar:  filterState.ToFilterBar(gamesPicker),
		Pagination: buildPagination("VOD pages", "#vod-grid-partial", "/vods", res.Page, res.TotalPages, filterState.hiddenParams("page"), filterState.PageURL),
	}

	if isPartial {
		if !isSSERefresh {
			w.Header().Set("HX-Push-Url", filterState.PageURL(res.Page))
		}
		if isCatalog {
			s.renderPartial(w, "vods_catalog", http.StatusOK, view)
			return
		}
		s.renderPartial(w, "vod_grid", http.StatusOK, view)
		return
	}

	s.renderPage(w, "index", http.StatusOK, view)
}

func buildGamesPickerData(games []db.GameOption, query string, filter vodsFilterState) filterPickerData {
	base := filter
	base.Query = ""
	items := make([]filterPickerItem, 0, len(games))
	for _, g := range games {
		art := ""
		if g.BoxArtURL != "" {
			art = boxArtURL(g.BoxArtURL, 40, 53)
		}
		sel := filter.Game != "" && strings.EqualFold(g.GameName, filter.Game)
		c := base
		if sel {
			c.Game = ""
		} else {
			c.Game = g.GameName
		}
		items = append(items, filterPickerItem{
			Label:     g.GameName,
			URL:       c.PageURL(1),
			AvatarURL: art,
			Count:     g.ArchiveCount,
			Selected:  sel,
		})
	}
	return filterPickerData{
		CatalogTarget: "#vods-catalog",
		SearchID:      "filter-q",
		Query:         query,
		EmptyNoun:     "games",
		GroupLabel:    "Games",
		AvatarShape:   "rect",
		Items:         items,
	}
}

func (s *Server) handleVODsGamesPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("game_q"))
	filterState, _ := parseVODsFilter(r.URL.Query())
	games, err := s.db.ListDistinctGames(r.Context(), q, defaultVODGameLimit)
	if err != nil {
		s.logger.Error("list distinct games failed", "query", q, "error", err)
		http.Error(w, "Failed to load games", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	s.renderPartial(w, "filter_picker_items", http.StatusOK, buildGamesPickerData(games, q, filterState))
}

func (s *Server) handleVODWatch(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderError(w, r, http.StatusNotFound, "VOD Not Found", "The requested VOD link is not valid.")
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderError(w, r, http.StatusNotFound, "VOD Not Found", "This VOD does not exist or has been removed.")
			return
		}
		s.logger.Error("get archive failed", "archive_id", archiveID, "error", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load VOD.")
		return
	}

	chapters, err := s.db.ListChapters(ctx, archiveID)
	if err != nil {
		s.logger.Warn("list chapters failed", "archive_id", archiveID, "error", err)
	}
	if chapters == nil {
		chapters = []db.ArchiveChapter{}
	}

	archiveLinks, err := s.db.ListArchiveLinks(ctx, archiveID)
	if err != nil {
		s.logger.Warn("list archive links failed", "archive_id", archiveID, "error", err)
	}
	if archiveLinks == nil {
		archiveLinks = []db.ArchiveLink{}
	}

	var (
		activeLink      *db.ArchiveLink
		activeLinkIndex = -1
		prevLink        *db.ArchiveLink
		nextLink        *db.ArchiveLink
		activeLinkID    string
	)
	if rawLinkID := strings.TrimSpace(r.URL.Query().Get("link")); rawLinkID != "" {
		if parsedLinkID, parseErr := uuid.Parse(rawLinkID); parseErr == nil {
			for i := range archiveLinks {
				if archiveLinks[i].ID == parsedLinkID {
					l := archiveLinks[i]
					activeLink = &l
					activeLinkIndex = i
					activeLinkID = l.ID.String()
					if i > 0 {
						p := archiveLinks[i-1]
						prevLink = &p
					}
					if i+1 < len(archiveLinks) {
						n := archiveLinks[i+1]
						nextLink = &n
					}
					break
				}
			}
		}
	}

	prevArchive, nextArchive, adjErr := s.db.GetAdjacentArchives(ctx, archive.ID, archive.StartedAt)
	if adjErr != nil {
		s.logger.Warn("get adjacent archives failed", "archive_id", archiveID, "error", adjErr)
	}

	rawSamples, err := s.db.ListViewerSamples(ctx, archiveID)
	if err != nil {
		s.logger.Warn("list viewer samples failed", "archive_id", archiveID, "error", err)
	}
	peakViewers, avgViewers, statsErr := s.db.GetViewerSampleStats(ctx, archiveID)
	if statsErr != nil {
		s.logger.Warn("get viewer sample stats failed", "archive_id", archiveID, "error", statsErr)
		peakViewers, avgViewers = computeViewerStats(rawSamples)
	}
	samples := downsampleViewerSamples(rawSamples, maxViewerChartPoints)
	linePts, areaPts := buildSparklinePoints(samples, archive.DurationMS, 600, 100)

	vodClips, err := s.db.ListClipsByArchive(ctx, archiveID, vodRecentClipsLimit)
	if err != nil {
		s.logger.Warn("list clips by archive failed", "archive_id", archiveID, "error", err)
	}

	activeHLSURL := mediaURLForKey(archive.ActiveHLSKey())
	thumbsVTTURL := mediaURLForKey(archive.ThumbsVTTKey)
	chatManifestURL := mediaURLForKey(archive.EmoteManifestKey)
	var chatVersion int64
	if !archive.UpdatedAt.IsZero() {
		chatVersion = archive.UpdatedAt.Unix()
	}
	if chatManifestURL != "" && archive.Status != db.StatusRecording && chatVersion > 0 {
		chatManifestURL = fmt.Sprintf("%s?v=%d", chatManifestURL, chatVersion)
	}

	bucketMS := s.cfg.ChatChunkDurationMS
	if bucketMS <= 0 {
		bucketMS = 300_000
	}
	maxCopySec := s.cfg.CutMaxDurationCopySec
	maxH264Sec := s.cfg.CutMaxDurationH264Sec

	muted := archive.MutedSegments
	if muted == nil {
		muted = []db.MutedSegment{}
	}

	meta := s.buildVODMeta(archive, chapters, activeLink, r.URL.Query().Get("t"))

	posterURL := ""
	if strings.TrimSpace(archive.ThumbsVTTKey) != "" {
		posterURL = "/media/archives/" + archive.ID.String() + "/thumbs/poster.webp"
	}

	user := s.currentUser(r)
	myChatCount, myChatIndexed := s.lookupUserChatSummary(ctx, archive, user)
	var currentUserID string
	if user != nil {
		currentUserID = user.TwitchID
	}

	viewState := "other"
	switch {
	case archive.Status == db.StatusRecording:
		viewState = "live"
	case archive.ActiveCodec == db.CodecAV1:
		viewState = "av1"
	case archive.ActiveCodec == db.CodecH264:
		viewState = "h264"
	}
	metrics.VODPageViewsTotal.WithLabelValues(viewState).Inc()

	view := vodViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "vods",
			Live:         s.ingest.LiveState(),
			User:         user,
		},
		Archive:          archive,
		PrevArchive:      prevArchive,
		NextArchive:      nextArchive,
		Meta:             meta,
		Chapters:         chapters,
		Links:            archiveLinks,
		LinksJSON:        toJSON(archiveLinks),
		ActiveLink:       activeLink,
		ActiveLinkIndex:  activeLinkIndex,
		PrevLink:         prevLink,
		NextLink:         nextLink,
		ActiveLinkID:     activeLinkID,
		ViewerSamples:    samples,
		ViewerLinePoints: linePts,
		ViewerAreaPoints: areaPts,
		PeakViewers:      peakViewers,
		AvgViewers:       avgViewers,
		RecentClips:      vodClips,
		ActiveHLSURL:     activeHLSURL,
		ThumbsVTTURL:     thumbsVTTURL,
		ChatManifestURL:  chatManifestURL,
		MyChatCount:      myChatCount,
		MyChatIndexed:    myChatIndexed,
		MaxCopySec:       maxCopySec,
		MaxH264Sec:       maxH264Sec,
		PlayerConfig: vodPlayerConfig{
			ArchiveID:              archive.ID.String(),
			Title:                  archive.Title,
			PosterURL:              posterURL,
			HLSURL:                 activeHLSURL,
			ThumbsVTTURL:           thumbsVTTURL,
			ChatManifestURL:        chatManifestURL,
			ChatVersion:            chatVersion,
			ChatBucketMS:           bucketMS,
			ChatChunkCount:         archive.ChatChunkCount,
			DurationMS:             archive.DurationMS,
			IsLive:                 archive.Status == db.StatusRecording,
			ActiveCodec:            archive.ActiveCodec,
			HasSegmentIndex:        archive.SegmentIndexKey != "",
			MaxCopySec:             maxCopySec,
			MaxH264Sec:             maxH264Sec,
			Chapters:               chapters,
			MutedSegments:          muted,
			Links:           archiveLinks,
			ActiveLinkID:    activeLinkID,
			CurrentUserID:   currentUserID,
			MyChatCount:     myChatCount,
			MyChatIndexed:   myChatIndexed,
		},
	}

	s.renderPage(w, "vod", http.StatusOK, view)
}

func (s *Server) handleVODHeaderPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		s.logger.Error("vod header partial load archive failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	peakViewers, avgViewers, statsErr := s.db.GetViewerSampleStats(ctx, archiveID)
	if statsErr != nil {
		rawSamples, err := s.db.ListViewerSamples(ctx, archiveID)
		if err != nil {
			s.logger.Warn("vod header partial list viewer samples failed", "archive_id", archiveID, "error", err)
		}
		peakViewers, avgViewers = computeViewerStats(rawSamples)
	}
	prevArchive, nextArchive, adjErr := s.db.GetAdjacentArchives(ctx, archive.ID, archive.StartedAt)
	if adjErr != nil {
		s.logger.Warn("vod header partial get adjacent archives failed", "archive_id", archiveID, "error", adjErr)
	}
	s.renderPartial(w, "vod_header", http.StatusOK, vodViewData{
		Archive:     archive,
		PrevArchive: prevArchive,
		NextArchive: nextArchive,
		PeakViewers: peakViewers,
		AvgViewers:  avgViewers,
	})
}

func (s *Server) handleVODChaptersPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		s.logger.Error("vod chapters partial load archive failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	chapters, err := s.db.ListChapters(ctx, archiveID)
	if err != nil {
		s.logger.Warn("vod chapters partial list chapters failed", "archive_id", archiveID, "error", err)
	}
	if chapters == nil {
		chapters = []db.ArchiveChapter{}
	}
	s.renderPartial(w, "vod_chapters", http.StatusOK, vodViewData{
		Archive:  archive,
		Chapters: chapters,
	})
}

func (s *Server) handleVODLinksPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		s.logger.Error("vod links partial load archive failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	archiveLinks, err := s.db.ListArchiveLinks(ctx, archiveID)
	if err != nil {
		s.logger.Warn("vod links partial list links failed", "archive_id", archiveID, "error", err)
	}
	if archiveLinks == nil {
		archiveLinks = []db.ArchiveLink{}
	}
	s.renderPartial(w, "vod_links", http.StatusOK, vodViewData{
		baseViewData: baseViewData{User: s.currentUser(r)},
		Archive:      archive,
		Links:        archiveLinks,
		LinksJSON:    toJSON(archiveLinks),
		ActiveLinkID: strings.TrimSpace(r.URL.Query().Get("link")),
	})
}

func (s *Server) handleVODClipsPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		s.logger.Error("vod clips partial load archive failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	vodClips, err := s.db.ListClipsByArchive(ctx, archiveID, vodRecentClipsLimit)
	if err != nil {
		s.logger.Warn("vod clips partial list clips failed", "archive_id", archiveID, "error", err)
	}
	s.renderPartial(w, "vod_clips", http.StatusOK, vodViewData{
		Archive:     archive,
		RecentClips: vodClips,
	})
}

func (s *Server) handleLiveBanner(w http.ResponseWriter, _ *http.Request) {
	live := s.ingest.LiveState()
	s.renderPartial(w, "live_banner", http.StatusOK, live)
}
