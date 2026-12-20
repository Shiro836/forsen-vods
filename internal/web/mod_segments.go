package web

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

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

	modLogin := ""
	if u := s.currentUser(r); u != nil {
		modLogin = u.Login
	}

	created, err := s.segmentSvc().createSegment(r.Context(), createSegmentInput{
		ArchiveID: archiveID,
		StartMS:   startMS,
		EndMS:     endMS,
		Title:     r.FormValue("title"),
		RawURL:    r.FormValue("url"),
		Tag:       r.FormValue("tag"),
		CreatedBy: modLogin,
	})
	if err != nil {
		var svcErr *serviceError
		if errors.As(err, &svcErr) {
			s.renderAdminNoticeErr(w, r, svcErr.Status, svcErr.Message)
			return
		}
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to save segment.")
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message:   fmt.Sprintf("Saved segment %q.", created.Title),
		LinkHref:  fmt.Sprintf("/vod/%s?link=%s", archiveID.String(), created.ID.String()),
		LinkLabel: "Watch segment",
	})
}

func (s *Server) renderModEditErr(w http.ResponseWriter, r *http.Request, segID uuid.UUID, status int, msg string) {
	if r.Header.Get("HX-Target") == "vod-links-dynamic" && segID != uuid.Nil {
		w.Header().Set("HX-Retarget", "#edit-error-"+segID.String())
		w.Header().Set("HX-Reswap", "innerHTML")
	}
	s.renderAdminNoticeErr(w, r, status, msg)
}

func (s *Server) handleModEditSegment(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderModEditErr(w, r, uuid.Nil, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderModEditErr(w, r, uuid.Nil, http.StatusBadRequest, "Invalid segment ID.")
		return
	}

	if err := r.ParseForm(); err != nil {
		s.renderModEditErr(w, r, id, http.StatusBadRequest, "Invalid segment edit form parameters.")
		return
	}

	startMS, err := parseHMSString(r.FormValue("start_time"))
	if err != nil {
		s.renderModEditErr(w, r, id, http.StatusBadRequest, "Invalid start time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}
	endMS, err := parseHMSString(r.FormValue("end_time"))
	if err != nil {
		s.renderModEditErr(w, r, id, http.StatusBadRequest, "Invalid end time format (use HH:MM:SS, MM:SS, or seconds).")
		return
	}

	ctx := r.Context()
	updated, archive, err := s.segmentSvc().editSegment(ctx, editSegmentInput{
		ID:      id,
		StartMS: startMS,
		EndMS:   endMS,
		Title:   r.FormValue("title"),
		RawURL:  r.FormValue("url"),
		Tag:     r.FormValue("tag"),
	})
	if err != nil {
		var svcErr *serviceError
		if errors.As(err, &svcErr) {
			s.renderModEditErr(w, r, id, svcErr.Status, svcErr.Message)
			return
		}
		s.renderModEditErr(w, r, id, http.StatusInternalServerError, "Failed to update segment.")
		return
	}

	if r.Header.Get("HX-Target") == "vod-links-dynamic" {
		archiveLinks, listErr := s.db.ListArchiveLinks(ctx, archive.ID)
		if listErr != nil {
			s.logger.Warn("mod edit segment reload links failed", "archive_id", archive.ID, "error", listErr)
		}
		if archiveLinks == nil {
			archiveLinks = []db.ArchiveLink{}
		}
		s.renderPartial(w, "vod_links", http.StatusOK, vodViewData{
			baseViewData: baseViewData{User: s.currentUser(r)},
			Archive:      archive,
			Links:        archiveLinks,
			LinksJSON:    toJSON(archiveLinks),
			ActiveLinkID: strings.TrimSpace(r.FormValue("active_link_id")),
		})
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: fmt.Sprintf("Updated segment %q.", updated.Title),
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

	if err := s.segmentSvc().deleteSegment(r.Context(), id); err != nil {
		var svcErr *serviceError
		if errors.As(err, &svcErr) {
			s.renderAdminNoticeErr(w, r, svcErr.Status, svcErr.Message)
			return
		}
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to delete segment.")
		return
	}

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
