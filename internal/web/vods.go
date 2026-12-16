package web

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	defaultArchivesPerPage = 24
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

type indexViewData struct {
	baseViewData
	Result      *db.ArchiveListResult
	Games       []db.GameOption
	FilterQuery string
	FilterGame  string
	FilterCodec string
}

type vodPlayerConfig struct {
	ArchiveID       string              `json:"archiveId"`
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
	Links           []db.ArchiveLink    `json:"links"`
	ActiveLinkID    string              `json:"activeLinkId"`
}

type vodViewData struct {
	baseViewData
	Archive          *db.Archive
	Meta             VODMeta
	Chapters         []db.ArchiveChapter
	Links            []db.ArchiveLink
	LinksJSON        template.JS
	ActiveLink       *db.ArchiveLink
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
	MaxCopySec       int
	MaxH264Sec       int
	PlayerConfig     vodPlayerConfig
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
		return
	}

	q := strings.TrimSpace(r.URL.Query().Get("q"))
	game := strings.TrimSpace(r.URL.Query().Get("game"))
	codec := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("codec")))
	codecFilter := ""
	switch codec {
	case db.CodecAV1, db.CodecH264:
		codecFilter = codec
	default:
		codec = "all"
	}

	page := 1
	if pStr := r.URL.Query().Get("page"); pStr != "" {
		if parsed, err := strconv.Atoi(pStr); err == nil && parsed > 0 {
			page = parsed
		}
	}

	res, err := s.db.ListArchives(r.Context(), db.ArchiveFilter{
		Query:   q,
		Game:    game,
		Codec:   codecFilter,
		Page:    page,
		PerPage: defaultArchivesPerPage,
	})
	if err != nil {
		s.logger.Error("list archives failed", "error", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load VOD catalog.")
		return
	}

	view := indexViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "vods",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Result:      res,
		FilterQuery: q,
		FilterGame:  game,
		FilterCodec: codec,
	}

	if r.Header.Get("HX-Request") == "true" &&
		r.Header.Get("HX-Target") != "main-content" &&
		r.Header.Get("HX-History-Restore-Request") != "true" {
		s.renderPartial(w, "vod_grid", http.StatusOK, view)
		return
	}

	games, err := s.db.ListDistinctGames(r.Context())
	if err != nil {
		s.logger.Warn("list distinct games failed", "error", err)
	}
	view.Games = games

	s.renderPage(w, "index", http.StatusOK, view)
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
		activeLink   *db.ArchiveLink
		prevLink     *db.ArchiveLink
		nextLink     *db.ArchiveLink
		activeLinkID string
	)
	if rawLinkID := strings.TrimSpace(r.URL.Query().Get("link")); rawLinkID != "" {
		if parsedLinkID, parseErr := uuid.Parse(rawLinkID); parseErr == nil {
			for i := range archiveLinks {
				if archiveLinks[i].ID == parsedLinkID {
					l := archiveLinks[i]
					activeLink = &l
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

	view := vodViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "vods",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Archive:          archive,
		Meta:             meta,
		Chapters:         chapters,
		Links:            archiveLinks,
		LinksJSON:        toJSON(archiveLinks),
		ActiveLink:       activeLink,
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
		MaxCopySec:       maxCopySec,
		MaxH264Sec:       maxH264Sec,
		PlayerConfig: vodPlayerConfig{
			ArchiveID:       archive.ID.String(),
			HLSURL:          activeHLSURL,
			ThumbsVTTURL:    thumbsVTTURL,
			ChatManifestURL: chatManifestURL,
			ChatVersion:     chatVersion,
			ChatBucketMS:    bucketMS,
			ChatChunkCount:  archive.ChatChunkCount,
			DurationMS:      archive.DurationMS,
			IsLive:          archive.Status == db.StatusRecording,
			ActiveCodec:     archive.ActiveCodec,
			HasSegmentIndex: archive.SegmentIndexKey != "",
			MaxCopySec:      maxCopySec,
			MaxH264Sec:      maxH264Sec,
			Chapters:        chapters,
			MutedSegments:   muted,
			Links:           archiveLinks,
			ActiveLinkID:    activeLinkID,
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
	s.renderPartial(w, "vod_header", http.StatusOK, vodViewData{
		Archive:     archive,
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
