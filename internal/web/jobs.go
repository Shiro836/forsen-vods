package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/jobs"
)

const (
	defaultJobsBatchesLimit = 50
	maxAPIBatchesLimit      = 100
)

var errJobControllerUnavailable = errors.New("job controller is not configured")

type jobsBatchesViewData struct {
	Batches          []*jobs.BatchSummary
	Filter           string // "all" | "active" | "failed"
	AllCount         int
	ActiveCount      int
	FailedCount      int
	HasJobController bool
	Error            string
}

type jobsPageViewData struct {
	baseViewData
	BatchesView jobsBatchesViewData
}

type jobsBatchViewData struct {
	Batch          *jobs.JobBatch
	Summary        jobs.BatchSummary
	Jobs           []*jobs.Job
	HasCancellable bool
	HasRetryable   bool
	ArchiveTitle   string
}

type jobsBatchPageViewData struct {
	baseViewData
	jobsBatchViewData
}

func normalizeJobsFilter(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "active":
		return "active"
	case "failed":
		return "failed"
	default:
		return "all"
	}
}

func (s *Server) buildJobsBatchesView(ctx context.Context, filter string, limit int) jobsBatchesViewData {
	filter = normalizeJobsFilter(filter)
	if s.jobs == nil {
		return jobsBatchesViewData{Filter: filter, HasJobController: false}
	}
	if limit <= 0 {
		limit = defaultJobsBatchesLimit
	}
	allBatches, err := s.jobs.ListBatches(ctx, limit)
	if err != nil {
		s.logger.Error("jobs list batches failed", "error", err)
		return jobsBatchesViewData{
			Filter:           filter,
			HasJobController: true,
			Error:            "Failed to load job batches.",
		}
	}

	filtered := make([]*jobs.BatchSummary, 0, len(allBatches))
	var activeCount, failedCount int
	for _, b := range allBatches {
		if b == nil {
			continue
		}
		if b.IsActive() {
			activeCount++
		}
		if b.HasFailed() {
			failedCount++
		}
		switch filter {
		case "active":
			if !b.IsActive() {
				continue
			}
		case "failed":
			if !b.HasFailed() {
				continue
			}
		}
		filtered = append(filtered, b)
	}

	return jobsBatchesViewData{
		Batches:          filtered,
		Filter:           filter,
		AllCount:         len(allBatches),
		ActiveCount:      activeCount,
		FailedCount:      failedCount,
		HasJobController: true,
	}
}

func (s *Server) buildJobsBatchView(ctx context.Context, batchID uuid.UUID) (*jobsBatchViewData, error) {
	if s.jobs == nil {
		return nil, errJobControllerUnavailable
	}

	batch, err := s.jobs.GetBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}

	// Preserve exact insertion order (created_at ASC, id ASC) so multi-VOD steps stay grouped per VOD.
	list, err := s.jobs.ListJobsByBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	summary := summarizeBatch(batch, list)

	var archiveTitle string
	if batch.ArchiveID != nil && s.db != nil {
		if arch, aErr := s.db.GetArchiveByID(ctx, *batch.ArchiveID); aErr == nil && arch != nil {
			archiveTitle = arch.Title
		}
	}

	return &jobsBatchViewData{
		Batch:          batch,
		Summary:        summary,
		Jobs:           list,
		HasCancellable: summary.IsActive(),
		HasRetryable:   summary.HasFailed(),
		ArchiveTitle:   archiveTitle,
	}, nil
}

func summarizeBatch(batch *jobs.JobBatch, list []*jobs.Job) jobs.BatchSummary {
	sum := jobs.BatchSummary{
		Total: len(list),
	}
	if batch != nil {
		sum.ID = batch.ID
		sum.Name = batch.Name
		sum.ArchiveID = batch.ArchiveID
		sum.CreatedBy = batch.CreatedBy
		sum.CreatedAt = batch.CreatedAt
	}
	for _, j := range list {
		if j == nil {
			continue
		}
		switch j.Status {
		case jobs.StatusPending:
			sum.Pending++
		case jobs.StatusBlocked:
			sum.Blocked++
		case jobs.StatusRunning:
			sum.Running++
		case jobs.StatusCompleted:
			sum.Completed++
		case jobs.StatusFailed:
			sum.Failed++
		case jobs.StatusCancelled:
			sum.Cancelled++
		}
	}
	return sum
}

func (s *Server) handleJobsPage(w http.ResponseWriter, r *http.Request) {
	filter := normalizeJobsFilter(r.URL.Query().Get("filter"))
	view := jobsPageViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "jobs",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		BatchesView: s.buildJobsBatchesView(r.Context(), filter, defaultJobsBatchesLimit),
	}
	s.renderPage(w, "jobs", http.StatusOK, view)
}

func (s *Server) handleJobsBatchesPartial(w http.ResponseWriter, r *http.Request) {
	filter := normalizeJobsFilter(r.URL.Query().Get("filter"))
	view := s.buildJobsBatchesView(r.Context(), filter, defaultJobsBatchesLimit)
	s.renderPartial(w, "jobs_batch_cards", http.StatusOK, view)
}

func (s *Server) handleJobsBatchDetail(w http.ResponseWriter, r *http.Request) {
	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	batchView, err := s.buildJobsBatchView(r.Context(), batchID)
	if err != nil {
		s.writeBatchLookupError(w, batchID, "jobs batch detail failed", err)
		return
	}

	view := jobsBatchPageViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ColorScheme:  themeColorScheme(r),
			ActiveNav:    "jobs",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		jobsBatchViewData: *batchView,
	}
	s.renderPage(w, "jobs_batch", http.StatusOK, view)
}

func (s *Server) handleJobsBatchJobsPartial(w http.ResponseWriter, r *http.Request) {
	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	batchView, err := s.buildJobsBatchView(r.Context(), batchID)
	if err != nil {
		s.writeBatchLookupError(w, batchID, "jobs batch partial failed", err)
		return
	}
	s.renderPartial(w, "jobs_batch_list", http.StatusOK, batchView)
}

func (s *Server) writeBatchLookupError(w http.ResponseWriter, batchID uuid.UUID, logMsg string, err error) {
	switch {
	case errors.Is(err, errJobControllerUnavailable):
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
	case errors.Is(err, jobs.ErrNotFound):
		http.Error(w, "Batch not found", http.StatusNotFound)
	default:
		s.logger.Error(logMsg, "batch_id", batchID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
	}
}

func (s *Server) handleAdminStitch(w http.ResponseWriter, r *http.Request) {
	rawID := strings.TrimSpace(r.PathValue("id"))
	if rawID == "" {
		if err := r.ParseForm(); err != nil {
			s.renderPartial(w, "admin_notice", http.StatusBadRequest, adminNoticeViewData{
				IsError: true,
				Message: "Invalid stitch form parameters.",
			})
			return
		}
		rawID = strings.TrimSpace(r.FormValue("archive_id"))
	}

	archiveID, err := uuid.Parse(rawID)
	if err != nil {
		s.renderPartial(w, "admin_notice", http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Please select a valid archive ID to stitch.",
		})
		return
	}

	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline controller is not configured.")
		return
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}

	batch, err := s.pipeline.TriggerStitchBatch(r.Context(), archiveID, adminLogin)
	if err != nil {
		s.logger.Error("admin stitch trigger failed", "archive_id", archiveID, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue stitch gaps batch."),
		})
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: batchNoticeHTML(
			fmt.Sprintf("Stitch gaps batch queued for archive %s.", shortID(archiveID)),
			batch,
		),
	})
}

func (s *Server) handleJobsBatchCancel(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	count, err := s.jobs.CancelBatch(r.Context(), batchID)
	if err != nil {
		s.logger.Error("cancel batch failed", "batch_id", batchID, "error", err)
		http.Error(w, "Failed to cancel batch", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Target") == "batch-jobs-panel" {
		if view, bErr := s.buildJobsBatchView(r.Context(), batchID); bErr == nil {
			s.renderPartial(w, "jobs_batch_list", http.StatusOK, view)
			return
		}
	}
	if r.Header.Get("HX-Request") == "true" {
		filter := normalizeJobsFilter(r.URL.Query().Get("filter"))
		s.renderPartial(w, "jobs_batch_cards", http.StatusOK, s.buildJobsBatchesView(r.Context(), filter, defaultJobsBatchesLimit))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"batch_id":  batchID,
		"cancelled": count,
	})
}

func (s *Server) handleJobsBatchRetry(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	retried, err := s.jobs.RetryBatch(r.Context(), batchID)
	if err != nil {
		s.logger.Error("retry batch failed", "batch_id", batchID, "error", err)
		http.Error(w, "Failed to retry batch", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Target") == "batch-jobs-panel" {
		if view, bErr := s.buildJobsBatchView(r.Context(), batchID); bErr == nil {
			s.renderPartial(w, "jobs_batch_list", http.StatusOK, view)
			return
		}
	}
	if r.Header.Get("HX-Request") == "true" {
		filter := normalizeJobsFilter(r.URL.Query().Get("filter"))
		s.renderPartial(w, "jobs_batch_cards", http.StatusOK, s.buildJobsBatchesView(r.Context(), filter, defaultJobsBatchesLimit))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"batch_id": batchID,
		"retried":  len(retried),
	})
}

func (s *Server) handleJobsJobCancel(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	jobID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid job ID", http.StatusBadRequest)
		return
	}

	var batchID *uuid.UUID
	if existing, gErr := s.jobs.GetJob(r.Context(), jobID); gErr == nil && existing != nil {
		batchID = existing.BatchID
	}

	cancelled, err := s.jobs.CancelJob(r.Context(), jobID)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			http.Error(w, "Job not found", http.StatusNotFound)
			return
		}
		s.logger.Error("cancel job failed", "job_id", jobID, "error", err)
		http.Error(w, "Failed to cancel job", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") == "true" {
		if r.Header.Get("HX-Target") == "batch-jobs-panel" && batchID != nil {
			if view, bErr := s.buildJobsBatchView(r.Context(), *batchID); bErr == nil {
				s.renderPartial(w, "jobs_batch_list", http.StatusOK, view)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":    jobID,
		"cancelled": cancelled,
	})
}

func (s *Server) handleJobsJobRetry(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	jobID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid job ID", http.StatusBadRequest)
		return
	}

	job, err := s.jobs.RetryJob(r.Context(), jobID)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			http.Error(w, "Job not found", http.StatusNotFound)
			return
		}
		s.logger.Error("retry job failed", "job_id", jobID, "error", err)
		http.Error(w, "Failed to retry job", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") == "true" {
		if r.Header.Get("HX-Target") == "batch-jobs-panel" && job != nil && job.BatchID != nil {
			if view, bErr := s.buildJobsBatchView(r.Context(), *job.BatchID); bErr == nil {
				s.renderPartial(w, "jobs_batch_list", http.StatusOK, view)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	status := ""
	if job != nil {
		status = job.Status
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"job_id": jobID,
		"status": status,
	})
}

func (s *Server) handleAPIBatches(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	limit := defaultJobsBatchesLimit
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > maxAPIBatchesLimit {
		limit = maxAPIBatchesLimit
	}

	batches, err := s.jobs.ListBatches(r.Context(), limit)
	if err != nil {
		s.logger.Error("api list batches failed", "error", err)
		http.Error(w, "Failed to list batches", http.StatusInternalServerError)
		return
	}
	if batches == nil {
		batches = []*jobs.BatchSummary{}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"batches": batches,
	})
}

func (s *Server) handleAPIBatchJobs(w http.ResponseWriter, r *http.Request) {
	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	batchView, err := s.buildJobsBatchView(r.Context(), batchID)
	if err != nil {
		s.writeBatchLookupError(w, batchID, "api batch jobs failed", err)
		return
	}

	jobsList := batchView.Jobs
	if jobsList == nil {
		jobsList = []*jobs.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"batch":   batchView.Batch,
		"summary": batchView.Summary,
		"jobs":    jobsList,
	})
}

func batchNoticeHTML(prefix string, batch *jobs.JobBatch) template.HTML {
	escapedPrefix := template.HTMLEscapeString(prefix)
	if batch == nil {
		return template.HTML(escapedPrefix)
	}
	href := "/jobs/batch/" + template.HTMLEscapeString(batch.ID.String())
	label := strings.TrimSpace(batch.Name)
	if label == "" {
		label = "View jobs"
	}
	return template.HTML(fmt.Sprintf(
		`%s <a class="admin-notice-link" href="%s">%s &rarr;</a>`,
		escapedPrefix,
		href,
		template.HTMLEscapeString(label),
	))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
