package web

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

type clipStatusViewData struct {
	Job           *db.Clip
	Error         string
	InitialSubmit bool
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
		metrics.ClipsSubmittedTotal.WithLabelValues("unknown", "error").Inc()
		renderErr("VOD cutter service is unavailable.", http.StatusServiceUnavailable)
		return
	}

	user := s.currentUser(r)
	if user != nil && !user.HasMod() {
		if !s.clipLimiter.Allow(user.TwitchID) {
			metrics.ClipsSubmittedTotal.WithLabelValues("unknown", "rate_limited").Inc()
			w.Header().Set("Retry-After", "60")
			renderErr("Rate limit exceeded: max 5 clips per minute. Please wait a moment.", http.StatusTooManyRequests)
			return
		}
		if s.db != nil {
			active, err := s.db.CountActiveClipsByUser(r.Context(), user.Login)
			if err != nil {
				s.logger.Warn("count active clips by user failed", "login", user.Login, "error", err)
			} else if active >= maxActiveClipsPerUser {
				metrics.ClipsSubmittedTotal.WithLabelValues("unknown", "active_limit").Inc()
				renderErr(fmt.Sprintf("You already have %d clips processing. Wait for one to finish before starting another.", active), http.StatusTooManyRequests)
				return
			}
		}
	}

	if err := r.ParseForm(); err != nil {
		metrics.ClipsSubmittedTotal.WithLabelValues("unknown", "invalid").Inc()
		renderErr("Invalid form submission.", http.StatusBadRequest)
		return
	}

	mode := strings.ToLower(strings.TrimSpace(r.FormValue("mode")))
	if mode == "" {
		mode = db.ClipModeCopy
	}
	modeLabel := mode
	if modeLabel != db.ClipModeCopy && modeLabel != db.ClipModeH264 {
		modeLabel = "unknown"
	}

	archiveID, err := uuid.Parse(strings.TrimSpace(r.FormValue("archive_id")))
	if err != nil {
		metrics.ClipsSubmittedTotal.WithLabelValues(modeLabel, "invalid").Inc()
		renderErr("Invalid archive ID.", http.StatusBadRequest)
		return
	}

	startMS, err := parseFormMS(r.FormValue("start_ms"), r.FormValue("start_time"))
	if err != nil {
		metrics.ClipsSubmittedTotal.WithLabelValues(modeLabel, "invalid").Inc()
		renderErr("Invalid start time format.", http.StatusBadRequest)
		return
	}
	endMS, err := parseFormMS(r.FormValue("end_ms"), r.FormValue("end_time"))
	if err != nil {
		metrics.ClipsSubmittedTotal.WithLabelValues(modeLabel, "invalid").Inc()
		renderErr("Invalid end time format.", http.StatusBadRequest)
		return
	}

	var createdBy string
	if user != nil {
		createdBy = user.Login
	}

	clip, err := s.cutter.SubmitClip(r.Context(), archiveID, startMS, endMS, mode, createdBy)
	if err != nil {
		if errors.Is(err, cutter.ErrInvalidCutRequest) || errors.Is(err, db.ErrNotFound) {
			metrics.ClipsSubmittedTotal.WithLabelValues(modeLabel, "invalid").Inc()
			renderErr(err.Error(), http.StatusBadRequest)
			return
		}
		metrics.ClipsSubmittedTotal.WithLabelValues(modeLabel, "error").Inc()
		s.logger.Error("submit clip failed", "archive_id", archiveID, "error", err)
		renderErr("Failed to queue clip export. Please try again.", http.StatusInternalServerError)
		return
	}
	metrics.ClipsSubmittedTotal.WithLabelValues(modeLabel, "queued").Inc()

	s.renderPartial(w, "clip_status", http.StatusOK, clipStatusViewData{
		Job:           clip,
		InitialSubmit: true,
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
