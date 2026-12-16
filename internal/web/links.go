package web

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/links"
)

const defaultLinksPerPage = 24

type linksViewData struct {
	baseViewData
	Result      *db.LinkListResult
	FilterQuery string
	FilterKind  string
}

func (s *Server) handleLinks(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	q := strings.TrimSpace(r.URL.Query().Get("q"))
	kind := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("kind")))
	kindFilter := ""
	switch kind {
	case db.LinkKindYouTube, db.LinkKindCustom:
		kindFilter = kind
	default:
		kind = "all"
	}

	page := 1
	if pStr := strings.TrimSpace(r.URL.Query().Get("page")); pStr != "" {
		if parsed, err := strconv.Atoi(pStr); err == nil && parsed > 0 {
			page = parsed
		}
	}

	res, err := s.db.ListLinksFeed(r.Context(), db.LinkFilter{
		Query:   q,
		Kind:    kindFilter,
		Page:    page,
		PerPage: defaultLinksPerPage,
	})
	if err != nil {
		s.logger.Error("list links feed failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	if res == nil {
		res = &db.LinkListResult{
			Items:   []db.ArchiveLinkWithVOD{},
			Page:    page,
			PerPage: defaultLinksPerPage,
		}
	}

	view := linksViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "links",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Result:      res,
		FilterQuery: q,
		FilterKind:  kind,
	}

	if r.Header.Get("HX-Request") == "true" {
		s.renderPartial(w, "links_grid", http.StatusOK, view)
		return
	}

	s.renderPage(w, "links", http.StatusOK, view)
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
	bus := s.getEventBus()
	if bus == nil {
		return
	}
	var scope map[string]string
	data := map[string]any{"reason": reason}
	if archiveID != uuid.Nil {
		scope = map[string]string{"archive_id": archiveID.String()}
		data["archive_id"] = archiveID
	}
	bus.Publish(events.TopicLinks, events.Event{
		Type:  events.LinksUpdated,
		Scope: scope,
		Data:  data,
	})
}

func (s *Server) publishArchiveUpdated(archiveID uuid.UUID, reason string) {
	bus := s.getEventBus()
	if bus == nil {
		return
	}
	var scope map[string]string
	data := map[string]any{"reason": reason}
	if archiveID != uuid.Nil {
		scope = map[string]string{"archive_id": archiveID.String()}
		data["archive_id"] = archiveID
	}
	bus.Publish(events.TopicArchives, events.Event{
		Type:  events.ArchiveUpdated,
		Scope: scope,
		Data:  data,
	})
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
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to dismiss warning: "+err.Error())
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

	pc := s.getPipeline()
	if pc == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline controller is not configured.")
		return
	}

	actor := s.currentUser(r)
	actorLogin := ""
	if actor != nil {
		actorLogin = actor.Login
	}

	batch, err := pc.TriggerExtractLinksBatch(r.Context(), archiveID, fullVOD, actorLogin)
	if err != nil {
		s.logger.Error("mod link rescan trigger failed", "archive_id", archiveID, "full_vod", fullVOD, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: err.Error(),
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

func (s *Server) handleModCreateSegment(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid segment form parameters.")
		return
	}

	archiveID, err := uuid.Parse(strings.TrimSpace(r.FormValue("archive_id")))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Please select a valid archive.")
		return
	}

	startMS, err := parseHMSString(r.FormValue("start_time"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid start time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}
	endMS, err := parseHMSString(r.FormValue("end_time"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid end time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("admin create segment load archive failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load archive.")
		return
	}

	if startMS < 0 || endMS <= startMS {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Start and end times must satisfy 0 <= start < end.")
		return
	}
	if archive.DurationMS > 0 && endMS > archive.DurationMS {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, fmt.Sprintf("End time (%s) exceeds VOD duration (%s).", formatTimeHMS(endMS), formatTimeHMS(archive.DurationMS)))
		return
	}

	title := strings.TrimSpace(r.FormValue("title"))
	rawURL := strings.TrimSpace(r.FormValue("url"))
	tag := strings.TrimSpace(r.FormValue("tag"))

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}

	seg := db.ArchiveLink{
		ArchiveID: archiveID,
		Kind:      db.LinkKindCustom,
		Source:    db.LinkSourceManual,
		Tag:       tag,
		StartMS:   startMS,
		EndMS:     endMS,
		WatchedMS: endMS - startMS,
		CreatedBy: adminLogin,
	}

	lh := s.getLinkHelper()
	ytID, parsedYTStart, isYT := links.ParseYouTubeURL(rawURL)
	if !isYT && rawURL != "" && links.IsValidYouTubeID(rawURL) {
		ytID = rawURL
		isYT = true
	}

	if isYT && lh != nil {
		meta, thumbKey, ytStartSec, resolveErr := lh.ResolveYouTubeLink(ctx, rawURL)
		if resolveErr != nil {
			s.logger.Warn("admin segment youtube resolve failed", "archive_id", archiveID, "url", rawURL, "error", resolveErr)
			if title == "" {
				s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Failed to resolve YouTube URL: "+resolveErr.Error())
				return
			}
			seg.Kind = db.LinkKindYouTube
			seg.YouTubeID = ytID
			seg.URL = "https://www.youtube.com/watch?v=" + ytID
			seg.Title = title
			seg.YTStartSec = parsedYTStart
		} else if meta != nil {
			if title == "" {
				title = strings.TrimSpace(meta.Title)
			}
			seg.Kind = db.LinkKindYouTube
			seg.YouTubeID = meta.ID
			seg.URL = "https://www.youtube.com/watch?v=" + meta.ID
			seg.Title = title
			seg.ChannelName = meta.ChannelName
			seg.ChannelURL = meta.ChannelURL
			seg.ThumbnailKey = thumbKey
			seg.YTDurationMS = meta.DurationMS
			seg.YTStartSec = ytStartSec
		}
	} else {
		if rawURL != "" {
			cleanURL, ok := sanitizeExternalURL(rawURL)
			if !ok {
				s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "URL must start with http:// or https://.")
				return
			}
			seg.URL = cleanURL
		}
		seg.Title = title
		if lh != nil {
			thumbKey, thumbErr := lh.CaptureFrameThumbnail(ctx, archiveID, startMS)
			if thumbErr != nil {
				s.logger.Warn("admin segment capture frame thumbnail failed", "archive_id", archiveID, "start_ms", startMS, "error", thumbErr)
			} else {
				seg.ThumbnailKey = thumbKey
			}
		}
	}

	if strings.TrimSpace(seg.Title) == "" {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Title is required (or paste a valid YouTube URL to auto-fill).")
		return
	}

	created, err := s.db.CreateArchiveLink(ctx, seg)
	if err != nil {
		s.logger.Error("admin create segment db insert failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to save segment: "+err.Error())
		return
	}

	s.publishLinksUpdated(archiveID, "segment_created")
	href := fmt.Sprintf("/vod/%s?link=%s", archiveID.String(), created.ID.String())
	msg := template.HTML(fmt.Sprintf(
		`Saved segment &ldquo;%s&rdquo;. <a class="admin-notice-link" href="%s">Watch segment &rarr;</a>`,
		template.HTMLEscapeString(created.Title),
		template.HTMLEscapeString(href),
	))
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: msg,
	})
}

func (s *Server) handleModDeleteSegment(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid segment ID.")
		return
	}

	var archiveID uuid.UUID
	if existing, lookupErr := s.db.GetArchiveLinkByID(r.Context(), id); lookupErr == nil && existing != nil {
		archiveID = existing.ArchiveID
	}

	if err := s.db.DeleteArchiveLink(r.Context(), id); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Segment not found.")
			return
		}
		s.logger.Error("admin delete segment failed", "segment_id", id, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to delete segment: "+err.Error())
		return
	}

	s.publishLinksUpdated(archiveID, "segment_deleted")
	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: "Segment deleted.",
	})
}

func sanitizeExternalURL(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	return u.String(), true
}
