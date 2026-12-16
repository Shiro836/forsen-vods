package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
)

const (
	defaultLinksPerPage = 24
	thumbCaptureTimeout = 30 * time.Second
)

var archiveOptionsTmpl = template.Must(template.New("archive_options").Funcs(templateFuncs()).Parse(
	`<option value="">Select an archive&hellip;</option>` +
		`{{range .Items}}<option value="{{.ID}}"{{if eq $.Selected .ID.String}} selected{{end}}>` +
		`{{formatDate .StartedAt}} &mdash; {{if .Title}}{{truncate .Title 64}}{{else}}{{shortID .ID}}{{end}}` +
		`</option>{{end}}`,
))

type linksViewData struct {
	baseViewData
	Result      *db.LinkListResult
	FilterQuery string
	FilterKind  string
}

func (s *Server) handleLinks(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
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
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load links feed.")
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
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "links",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Result:      res,
		FilterQuery: q,
		FilterKind:  kind,
	}

	if r.Header.Get("HX-Request") == "true" &&
		r.Header.Get("HX-Target") != "main-content" &&
		r.Header.Get("HX-History-Restore-Request") != "true" {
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
