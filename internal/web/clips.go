package web

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type clipListItem struct {
	Job          db.Clip
	ArchiveTitle string
}

type clipsViewData struct {
	baseViewData
	Clips              []clipListItem
	ClipRetentionHours int
}

type clipStatusViewData struct {
	Job   *db.Clip
	Error string
}

func (s *Server) handleCreateClip(w http.ResponseWriter, r *http.Request) {
	isHTMX := r.Header.Get("HX-Request") == "true"
	renderErr := func(msg string, status int) {
		if isHTMX {
			// HTMX 2.x swaps 200 responses cleanly to display inline feedback.
			s.renderPartial(w, "clip_status", http.StatusOK, clipStatusViewData{Error: msg})
			return
		}
		http.Error(w, msg, status)
	}

	if s.cutter == nil {
		renderErr("VOD cutter service is unavailable.", http.StatusServiceUnavailable)
		return
	}

	user := s.currentUser(r)
	if user != nil && !user.HasMod() {
		if !s.clipLimiter.Allow(user.TwitchID) {
			w.Header().Set("Retry-After", "60")
			renderErr("Rate limit exceeded: max 5 clips per minute. Please wait a moment.", http.StatusTooManyRequests)
			return
		}
		if s.db != nil {
			active, err := s.db.CountActiveClipsByUser(r.Context(), user.Login)
			if err != nil {
				s.logger.Warn("count active clips by user failed", "login", user.Login, "error", err)
			} else if active >= maxActiveClipsPerUser {
				renderErr(fmt.Sprintf("You already have %d clips processing. Wait for one to finish before starting another.", active), http.StatusTooManyRequests)
				return
			}
		}
	}

	if err := r.ParseForm(); err != nil {
		renderErr("Invalid form submission.", http.StatusBadRequest)
		return
	}

	archiveID, err := uuid.Parse(strings.TrimSpace(r.FormValue("archive_id")))
	if err != nil {
		renderErr("Invalid archive ID.", http.StatusBadRequest)
		return
	}

	startMS, err := parseFormMS(r.FormValue("start_ms"), r.FormValue("start_time"))
	if err != nil {
		renderErr("Invalid start time format.", http.StatusBadRequest)
		return
	}
	endMS, err := parseFormMS(r.FormValue("end_ms"), r.FormValue("end_time"))
	if err != nil {
		renderErr("Invalid end time format.", http.StatusBadRequest)
		return
	}

	mode := strings.ToLower(strings.TrimSpace(r.FormValue("mode")))
	if mode == "" {
		mode = db.ClipModeCopy
	}

	var createdBy string
	if user != nil {
		createdBy = user.Login
	}

	clip, err := s.cutter.SubmitClip(r.Context(), archiveID, startMS, endMS, mode, createdBy)
	if err != nil {
		if errors.Is(err, cutter.ErrInvalidCutRequest) || errors.Is(err, db.ErrNotFound) {
			renderErr(err.Error(), http.StatusBadRequest)
			return
		}
		s.logger.Error("submit clip failed", "archive_id", archiveID, "error", err)
		renderErr("Failed to queue clip export. Please try again.", http.StatusInternalServerError)
		return
	}

	s.renderPartial(w, "clip_status", http.StatusOK, clipStatusViewData{Job: clip})
}

func (s *Server) loadClipListItems(ctx context.Context) ([]clipListItem, error) {
	clips, err := s.db.ListRecentClips(ctx, recentClipsLimit)
	if err != nil {
		return nil, err
	}

	items := make([]clipListItem, 0, len(clips))
	for _, c := range clips {
		items = append(items, clipListItem{
			Job:          c.Clip,
			ArchiveTitle: c.ArchiveTitle,
		})
	}
	return items, nil
}

func (s *Server) handleListClips(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Service Unavailable", "Database is currently unavailable.")
		return
	}

	items, err := s.loadClipListItems(r.Context())
	if err != nil {
		s.logger.Error("list recent clips failed", "error", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load recent clips.")
		return
	}

	retentionHours := s.cfg.ClipRetentionHours
	if retentionHours <= 0 {
		retentionHours = 24
	}

	view := clipsViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "clips",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Clips:              items,
		ClipRetentionHours: retentionHours,
	}

	s.renderPage(w, "clips", http.StatusOK, view)
}

func (s *Server) handleClipsTablePartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	items, err := s.loadClipListItems(r.Context())
	if err != nil {
		s.logger.Error("list recent clips partial failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	s.renderPartial(w, "clips_table", http.StatusOK, clipsViewData{
		Clips: items,
	})
}

func (s *Server) handleClipStatus(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	clipID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid clip ID", http.StatusBadRequest)
		return
	}

	clip, err := s.db.GetClip(r.Context(), clipID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderPartial(w, "clip_status", http.StatusNotFound, clipStatusViewData{Error: "Clip job not found or expired."})
			return
		}
		s.logger.Error("get clip status failed", "clip_id", clipID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	s.renderPartial(w, "clip_status", http.StatusOK, clipStatusViewData{Job: clip})
}

func (s *Server) handleAdminDeleteClip(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	clipID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid clip ID.")
		return
	}

	ctx := r.Context()
	clip, err := s.db.GetClip(ctx, clipID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Clip not found.")
			return
		}
		s.logger.Error("admin delete clip lookup failed", "clip_id", clipID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load clip.")
		return
	}

	if clip.FilePath != "" && s.store != nil {
		if delErr := s.store.DeleteObject(ctx, clip.FilePath); delErr != nil && !storage.IsNotFound(delErr) {
			s.logger.Warn("admin delete clip object failed", "clip_id", clipID, "key", clip.FilePath, "error", delErr)
		}
	}

	if err := s.db.DeleteClip(ctx, clipID); err != nil {
		s.logger.Error("admin delete clip db failed", "clip_id", clipID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to delete clip.")
		return
	}

	s.publishClipDeleted(clipID, clip.ArchiveID)
	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: "Clip deleted.",
	})
}

func (s *Server) publishClipDeleted(clipID, archiveID uuid.UUID) {
	if s.eventBus == nil {
		return
	}
	scope := map[string]string{"clip_id": clipID.String()}
	if archiveID != uuid.Nil {
		scope["archive_id"] = archiveID.String()
	}
	s.eventBus.Publish(events.TopicClips, events.Event{
		Type:  events.ClipStatusChanged,
		Scope: scope,
		Data: map[string]any{
			"clip_id":    clipID,
			"archive_id": archiveID,
			"status":     "deleted",
		},
	})
}
