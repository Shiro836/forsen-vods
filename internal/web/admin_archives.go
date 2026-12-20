package web

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
)

const adminArchiveDropdownLimit = 100

type adminManageArchiveViewData struct {
	ArchiveID   string
	Title       string
	SwapLinkOOB bool
	SwapOOB     bool
}

type adminViewData struct {
	baseViewData
	Permissions    permissionsViewData
	VODCatalog     adminVODCatalogViewData
	BatchesView    adminBatchesViewData
	Batches        []*jobs.BatchSummary
	RecentArchives []db.ArchiveSummary
	FailedArchives []db.ArchiveSummary
	ManageArchive  adminManageArchiveViewData
	HasPipeline    bool
}

type adminNoticeViewData struct {
	IsError bool
	Message any
}

func pipelineUserError(err error, fallback string) string {
	switch {
	case errors.Is(err, jobs.ErrBatchAlreadyActive):
		return "A matching batch is already active for this archive."
	case errors.Is(err, db.ErrNotFound):
		return "Archive not found."
	default:
		return fallback
	}
}

func (s *Server) handleAdmin(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	user := s.currentUser(r)

	batchesView := s.buildAdminBatchesView(ctx, defaultAdminBatchesLimit)

	view := adminViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "admin",
			Live:         s.ingest.LiveState(),
			User:         user,
		},
		Permissions: s.buildPermissionsView(ctx, user, nil),
		VODCatalog: s.buildAdminVODCatalogView(ctx, db.VODCatalogFilter{
			State:   "missing",
			Page:    1,
			PerPage: defaultVODCatalogPerPage,
		}, "desc"),
		BatchesView: batchesView,
		Batches:     batchesView.Batches,
		HasPipeline: s.pipeline != nil,
	}

	if s.db != nil {
		if recent, err := s.db.ListArchives(ctx, db.ArchiveFilter{
			Page:    1,
			PerPage: adminArchiveDropdownLimit,
		}); err == nil && recent != nil {
			view.RecentArchives = recent.Items
		}
		if failed, err := s.db.ListArchives(ctx, db.ArchiveFilter{
			Status:  db.StatusFailed,
			Page:    1,
			PerPage: 50,
		}); err == nil && failed != nil {
			view.FailedArchives = failed.Items
		}
	}

	s.renderPage(w, "admin", http.StatusOK, view)
}

func (s *Server) handleAdminFailedArchivesPartial(w http.ResponseWriter, r *http.Request) {
	var failedItems []db.ArchiveSummary
	if s.db != nil {
		if failed, err := s.db.ListArchives(r.Context(), db.ArchiveFilter{
			Status:  db.StatusFailed,
			Page:    1,
			PerPage: 50,
		}); err == nil && failed != nil {
			failedItems = failed.Items
		} else if err != nil {
			s.logger.Warn("admin failed archives partial query failed", "error", err)
		}
	}
	s.renderPartial(w, "admin_failed_archives", http.StatusOK, adminViewData{
		FailedArchives: failedItems,
	})
}

func (s *Server) handleAdminManageArchivePartial(w http.ResponseWriter, r *http.Request) {
	view := adminManageArchiveViewData{
		SwapLinkOOB: true,
	}
	rawID := strings.TrimSpace(r.URL.Query().Get("archive_id"))
	if rawID != "" && s.db != nil {
		if archiveID, err := uuid.Parse(rawID); err == nil {
			if arch, err := s.db.GetArchiveByID(r.Context(), archiveID); err == nil && arch != nil {
				view.ArchiveID = arch.ID.String()
				view.Title = arch.Title
			} else if err != nil && !errors.Is(err, db.ErrNotFound) {
				s.logger.Warn("admin manage archive lookup failed", "archive_id", archiveID, "error", err)
			}
		}
	}
	s.renderPartial(w, "admin_manage_archive_controls", http.StatusOK, view)
}

func (s *Server) handleAdminArchiveOptionsPartial(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	q := strings.TrimSpace(r.URL.Query().Get("q"))
	selected := strings.TrimSpace(r.URL.Query().Get("archive_id"))

	opts, selectedPresent, err := s.renderArchiveOptionsHTML(r.Context(), q, selected)
	if err != nil {
		s.logger.Error("admin archive options render failed", "query", q, "error", err)
		http.Error(w, "Failed to load archives", http.StatusInternalServerError)
		return
	}

	var buf bytes.Buffer
	_, _ = buf.Write(opts)
	if selected != "" && !selectedPresent {
		if tmpl, ok := s.partials["admin_manage_archive_controls"]; ok {
			if execErr := tmpl.ExecuteTemplate(&buf, "admin_manage_archive_controls", adminManageArchiveViewData{
				SwapOOB:     true,
				SwapLinkOOB: true,
			}); execErr != nil {
				s.logger.Warn("render admin manage archive oob reset failed", "error", execErr)
			}
		}
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Add("Vary", "HX-Request, HX-Target, Cookie")
	w.WriteHeader(http.StatusOK)
	_, _ = buf.WriteTo(w)
}

func (s *Server) handleAdminBackfill(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid backfill form parameters.")
		return
	}

	source := strings.ToLower(strings.TrimSpace(r.FormValue("source")))
	if source == "" {
		source = strings.ToLower(strings.TrimSpace(r.FormValue("default_source")))
	}
	if source == "" {
		source = "twitch"
	}
	vodID := strings.TrimSpace(r.FormValue("vod_id"))
	limit := 5
	if rawLimit := strings.TrimSpace(r.FormValue("limit")); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > 500 {
		limit = 500
	}
	maxPendingH264 := 0
	if rawMaxPending := strings.TrimSpace(r.FormValue("max_pending_h264")); rawMaxPending != "" {
		if parsed, err := strconv.Atoi(rawMaxPending); err == nil && parsed > 0 {
			maxPendingH264 = parsed
		}
	}
	sortAsc := strings.EqualFold(strings.TrimSpace(r.FormValue("sort")), "asc")

	var fromPtr, toPtr *time.Time
	if rawYr := strings.TrimSpace(r.FormValue("year")); rawYr != "" && r.FormValue("from") == "" && r.FormValue("to") == "" {
		if yr, err := strconv.Atoi(rawYr); err == nil && yr >= 2013 && yr <= 2100 {
			f := time.Date(yr, 1, 1, 0, 0, 0, 0, time.UTC)
			t := f.AddDate(1, 0, 0)
			fromPtr, toPtr = &f, &t
		}
	} else {
		var err error
		if fromPtr, err = parseOptionalDateParam(r.FormValue("from")); err != nil {
			s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid from date.")
			return
		}
		if toPtr, err = parseOptionalDateParam(r.FormValue("to")); err != nil {
			s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid to date.")
			return
		}
	}

	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline job controller unavailable.")
		return
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}
	batch, err := s.pipeline.TriggerBackfillBatch(r.Context(), BackfillRequest{
		Source:         source,
		VODID:          vodID,
		From:           fromPtr,
		To:             toPtr,
		Limit:          limit,
		SortAsc:        sortAsc,
		MaxPendingH264: maxPendingH264,
		CreatedBy:      adminLogin,
	})
	if err != nil {
		s.logger.Error("admin pipeline backfill trigger failed", "source", source, "vod_id", vodID, "limit", limit, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue backfill batch."),
		})
		return
	}
	prefix := fmt.Sprintf("Backfill batch queued for up to %d %s VOD(s).", limit, source)
	if vodID != "" {
		prefix = fmt.Sprintf("Backfill batch queued for %s (%s).", vodID, source)
	}
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: batchNoticeHTML(prefix, batch),
	})
}

func (s *Server) handleAdminTranscodeRetry(w http.ResponseWriter, r *http.Request) {
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}

	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline job controller unavailable.")
		return
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}
	batch, pErr := s.pipeline.TriggerTranscodeBatch(r.Context(), archiveID, adminLogin)
	if pErr != nil {
		s.logger.Error("admin pipeline transcode retry failed", "archive_id", archiveID, "error", pErr)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(pErr, "Failed to queue transcode batch."),
		})
		return
	}
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: batchNoticeHTML("Transcode batch queued for "+shortID(archiveID)+".", batch),
	})
}

func (s *Server) handleAdminUpdateArchiveTitle(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}

	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid form submission.")
		return
	}

	title := strings.TrimSpace(r.FormValue("title"))
	if title == "" {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Title is required.")
		return
	}
	if utf8.RuneCountInString(title) > 200 {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Title must be 200 characters or fewer.")
		return
	}

	if err := s.db.UpdateArchiveTitle(r.Context(), archiveID, title); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("admin update archive title failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to update archive title.")
		return
	}

	s.publishArchiveUpdated(archiveID, "title_updated")
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: "Archive title updated.",
	})
}

func (s *Server) handleAdminDeleteArchive(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Database unavailable.")
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("admin delete archive load failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load archive.")
		return
	}

	if archive.Status == db.StatusRecording {
		s.renderAdminNoticeErr(w, r, http.StatusConflict, "Cannot delete an archive that is currently recording.")
		return
	}

	prefix := fmt.Sprintf("archives/%s/", archiveID.String())
	if s.store != nil {
		if _, delErr := s.store.DeletePrefix(ctx, prefix); delErr != nil {
			s.logger.Error("admin delete archive storage prefix failed", "archive_id", archiveID, "prefix", prefix, "error", delErr)
			s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to delete archive media objects.")
			return
		}
	}

	if err := s.db.DeleteArchive(ctx, archiveID); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Archive not found.")
			return
		}
		s.logger.Error("admin delete archive db failed", "archive_id", archiveID, "error", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to delete archive record.")
		return
	}

	s.publishArchiveUpdated(archiveID, "archive_deleted")
	s.publishLinksUpdated(archiveID, "archive_deleted")
	if s.eventBus != nil {
		s.eventBus.Publish(events.TopicClips, events.Event{
			Type:  events.ClipStatusChanged,
			Scope: map[string]string{"archive_id": archiveID.String()},
			Data:  map[string]any{"archive_id": archiveID, "reason": "archive_deleted"},
		})
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: fmt.Sprintf("Archive %s deleted.", shortID(archiveID)),
	})
}

func (s *Server) handleAdminImportChat(w http.ResponseWriter, r *http.Request) {
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}
	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline job controller unavailable.")
		return
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}
	batch, err := s.pipeline.TriggerImportChatBatch(r.Context(), archiveID, adminLogin)
	if err != nil {
		s.logger.Error("admin import chat trigger failed", "archive_id", archiveID, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue chat import batch."),
		})
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: batchNoticeHTML("Chat import batch queued for "+shortID(archiveID)+".", batch),
	})
}

func (s *Server) handleAdminExtractLinks(w http.ResponseWriter, r *http.Request) {
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid archive ID.")
		return
	}
	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline job controller unavailable.")
		return
	}

	_ = r.ParseForm()
	rawFull := strings.TrimSpace(r.FormValue("full_vod"))
	fullVOD := rawFull == "1" || strings.EqualFold(rawFull, "true")

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}
	batch, err := s.pipeline.TriggerExtractLinksBatch(r.Context(), archiveID, fullVOD, adminLogin)
	if err != nil {
		s.logger.Error("admin extract links trigger failed", "archive_id", archiveID, "full_vod", fullVOD, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue link extraction batch."),
		})
		return
	}

	prefix := "Link extraction batch queued for " + shortID(archiveID) + "."
	if fullVOD {
		prefix = "Full VOD link extraction batch queued for " + shortID(archiveID) + "."
	}
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: batchNoticeHTML(prefix, batch),
	})
}
