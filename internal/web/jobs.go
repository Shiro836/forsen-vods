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
	defaultAdminBatchesLimit = 25
	maxAPIBatchesLimit       = 100
)

type adminMetricsViewData struct {
	Live               LiveState
	TmpDir             string
	TmpFreeGiB         float64
	TmpMinFreeGiB      int
	TmpLow             bool
	TmpErr             bool
	TranscodeRunning   int
	ClipsRunning       int
	DBTranscodeRunning int
	DBClipsRunning     int
	JobsRunning        int
	HasJobController   bool
}

type adminBatchesViewData struct {
	Batches          []*jobs.BatchSummary
	HasJobController bool
	Error            string
}

type adminBatchJobsViewData struct {
	Batch          *jobs.JobBatch
	Summary        jobs.BatchSummary
	Jobs           []*jobs.Job
	JobMap         map[uuid.UUID]*jobs.Job
	HasCancellable bool
	HasRetryable   bool
	ArchiveTitle   string
}

type adminBatchPageViewData struct {
	baseViewData
	adminBatchJobsViewData
}

func (s *Server) buildAdminMetrics(ctx context.Context) adminMetricsViewData {
	m := adminMetricsViewData{
		Live:             s.ingest.LiveState(),
		TmpDir:           s.cfg.TmpDir,
		TmpMinFreeGiB:    s.cfg.TmpMinFreeGiB,
		TranscodeRunning: s.transcode.RunningCount(),
	}
	if s.cutter != nil {
		m.ClipsRunning = s.cutter.RunningCount()
	}

	if s.quota != nil {
		m.TmpDir = s.quota.BaseDir()
		m.TmpMinFreeGiB = s.quota.MinFreeGiB()
		freeGiB, err := s.quota.FreeGiB()
		if err != nil {
			m.TmpErr = true
		} else {
			m.TmpFreeGiB = freeGiB
			m.TmpLow = freeGiB < float64(s.quota.MinFreeGiB())
		}
	}

	if s.db != nil {
		if tRun, cRun, err := s.db.CountRunningJobs(ctx); err == nil {
			m.DBTranscodeRunning = tRun
			m.DBClipsRunning = cRun
		}
	}

	if jc := s.getJobs(); jc != nil {
		m.HasJobController = true
		if running, err := jc.CountRunning(ctx); err == nil {
			m.JobsRunning = running
		} else {
			s.logger.Warn("admin count running jobs failed", "error", err)
		}
	}

	return m
}

func (s *Server) buildAdminBatchesView(ctx context.Context, limit int) adminBatchesViewData {
	jc := s.getJobs()
	if jc == nil {
		return adminBatchesViewData{HasJobController: false}
	}
	if limit <= 0 {
		limit = defaultAdminBatchesLimit
	}
	batches, err := jc.ListBatches(ctx, limit)
	if err != nil {
		s.logger.Error("admin list job batches failed", "error", err)
		return adminBatchesViewData{
			HasJobController: true,
			Error:            "Failed to load job batches.",
		}
	}
	return adminBatchesViewData{
		Batches:          batches,
		HasJobController: true,
	}
}

func (s *Server) buildAdminBatchJobsView(ctx context.Context, batchID uuid.UUID) (*adminBatchJobsViewData, error) {
	jc := s.getJobs()
	if jc == nil {
		return nil, errJobControllerUnavailable
	}

	batch, err := jc.GetBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}

	rawJobs, err := jc.ListJobsByBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}

	sorted := sortBatchJobsTopological(rawJobs)
	jobMap := make(map[uuid.UUID]*jobs.Job, len(sorted))
	for _, j := range sorted {
		jobMap[j.ID] = j
	}
	summary := summarizeBatch(batch, sorted)

	var archiveTitle string
	if batch.ArchiveID != nil && s.db != nil {
		if arch, aErr := s.db.GetArchiveByID(ctx, *batch.ArchiveID); aErr == nil && arch != nil {
			archiveTitle = arch.Title
		}
	}

	return &adminBatchJobsViewData{
		Batch:          batch,
		Summary:        summary,
		Jobs:           sorted,
		JobMap:         jobMap,
		HasCancellable: summary.IsActive(),
		HasRetryable:   summary.HasFailed(),
		ArchiveTitle:   archiveTitle,
	}, nil
}

var errJobControllerUnavailable = errors.New("job controller is not configured")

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

// sortBatchJobsTopological orders jobs in DAG execution order (roots first,
// downstream dependents after all in-batch parents) while preserving original
// list order for siblings at the same level.
func sortBatchJobsTopological(list []*jobs.Job) []*jobs.Job {
	n := len(list)
	if n <= 1 {
		out := make([]*jobs.Job, n)
		copy(out, list)
		return out
	}

	indexByID := make(map[uuid.UUID]int, n)
	for i, j := range list {
		if j != nil {
			indexByID[j.ID] = i
		}
	}

	inDegree := make([]int, n)
	children := make([][]int, n)
	for i, j := range list {
		if j == nil {
			continue
		}
		seen := make(map[int]struct{}, len(j.DependsOn))
		for _, depID := range j.DependsOn {
			parentIdx, ok := indexByID[depID]
			if !ok || parentIdx == i {
				continue
			}
			if _, dup := seen[parentIdx]; dup {
				continue
			}
			seen[parentIdx] = struct{}{}
			inDegree[i]++
			children[parentIdx] = append(children[parentIdx], i)
		}
	}

	// Process level-by-level in index order for deterministic DAG ordering.
	queue := make([]int, 0, n)
	for i := 0; i < n; i++ {
		if inDegree[i] == 0 {
			queue = append(queue, i)
		}
	}

	visited := make([]bool, n)
	out := make([]*jobs.Job, 0, n)
	for head := 0; head < len(queue); head++ {
		idx := queue[head]
		visited[idx] = true
		out = append(out, list[idx])
		for _, childIdx := range children[idx] {
			inDegree[childIdx]--
			if inDegree[childIdx] == 0 {
				queue = append(queue, childIdx)
			}
		}
	}

	// Fallback: append any remaining nodes if input contained an unexpected cycle.
	for i := 0; i < n; i++ {
		if !visited[i] {
			out = append(out, list[i])
		}
	}
	return out
}

func (s *Server) handleAdminBatchDetail(w http.ResponseWriter, r *http.Request) {
	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	batchView, err := s.buildAdminBatchJobsView(r.Context(), batchID)
	if err != nil {
		switch {
		case errors.Is(err, errJobControllerUnavailable):
			http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		case errors.Is(err, jobs.ErrNotFound):
			http.Error(w, "Batch not found", http.StatusNotFound)
		default:
			s.logger.Error("admin batch detail failed", "batch_id", batchID, "error", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}

	view := adminBatchPageViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "admin",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		adminBatchJobsViewData: *batchView,
	}

	s.renderPage(w, "admin_batch", http.StatusOK, view)
}

func (s *Server) handleAdminBatchesPartial(w http.ResponseWriter, r *http.Request) {
	view := s.buildAdminBatchesView(r.Context(), defaultAdminBatchesLimit)
	s.renderPartial(w, "admin_batches", http.StatusOK, view)
}

func (s *Server) handleAdminBatchJobsPartial(w http.ResponseWriter, r *http.Request) {
	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	batchView, err := s.buildAdminBatchJobsView(r.Context(), batchID)
	if err != nil {
		switch {
		case errors.Is(err, errJobControllerUnavailable):
			http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		case errors.Is(err, jobs.ErrNotFound):
			http.Error(w, "Batch not found", http.StatusNotFound)
		default:
			s.logger.Error("admin batch jobs partial failed", "batch_id", batchID, "error", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}

	s.renderPartial(w, "admin_batch_jobs", http.StatusOK, batchView)
}

func (s *Server) handleAdminMetricsPartial(w http.ResponseWriter, r *http.Request) {
	view := s.buildAdminMetrics(r.Context())
	s.renderPartial(w, "admin_metrics", http.StatusOK, view)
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

	pc := s.getPipeline()
	if pc == nil {
		s.renderPartial(w, "admin_notice", http.StatusServiceUnavailable, adminNoticeViewData{
			IsError: true,
			Message: "Pipeline controller is not configured.",
		})
		return
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}

	batch, err := pc.TriggerStitchBatch(r.Context(), archiveID, adminLogin)
	if err != nil {
		s.logger.Error("admin stitch trigger failed", "archive_id", archiveID, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: err.Error(),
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

func (s *Server) handleAdminBatchCancel(w http.ResponseWriter, r *http.Request) {
	jc := s.getJobs()
	if jc == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	count, err := jc.CancelBatch(r.Context(), batchID)
	if err != nil {
		s.logger.Error("admin cancel batch failed", "batch_id", batchID, "error", err)
		http.Error(w, "Failed to cancel batch", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Target") == "batch-jobs-panel" {
		if view, bErr := s.buildAdminBatchJobsView(r.Context(), batchID); bErr == nil {
			s.renderPartial(w, "admin_batch_jobs", http.StatusOK, view)
			return
		}
	}
	if r.Header.Get("HX-Request") == "true" {
		s.renderPartial(w, "admin_batches", http.StatusOK, s.buildAdminBatchesView(r.Context(), defaultAdminBatchesLimit))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"batch_id":  batchID,
		"cancelled": count,
	})
}

func (s *Server) handleAdminBatchRetry(w http.ResponseWriter, r *http.Request) {
	jc := s.getJobs()
	if jc == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	batchID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid batch ID", http.StatusBadRequest)
		return
	}

	retried, err := jc.RetryBatch(r.Context(), batchID)
	if err != nil {
		s.logger.Error("admin retry batch failed", "batch_id", batchID, "error", err)
		http.Error(w, "Failed to retry batch", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Target") == "batch-jobs-panel" {
		if view, bErr := s.buildAdminBatchJobsView(r.Context(), batchID); bErr == nil {
			s.renderPartial(w, "admin_batch_jobs", http.StatusOK, view)
			return
		}
	}
	if r.Header.Get("HX-Request") == "true" {
		s.renderPartial(w, "admin_batches", http.StatusOK, s.buildAdminBatchesView(r.Context(), defaultAdminBatchesLimit))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"batch_id": batchID,
		"retried":  len(retried),
	})
}

func (s *Server) handleAdminJobCancel(w http.ResponseWriter, r *http.Request) {
	jc := s.getJobs()
	if jc == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	jobID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid job ID", http.StatusBadRequest)
		return
	}

	var batchID *uuid.UUID
	if existing, gErr := jc.GetJob(r.Context(), jobID); gErr == nil && existing != nil {
		batchID = existing.BatchID
	}

	cancelled, err := jc.CancelJob(r.Context(), jobID)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			http.Error(w, "Job not found", http.StatusNotFound)
			return
		}
		s.logger.Error("admin cancel job failed", "job_id", jobID, "error", err)
		http.Error(w, "Failed to cancel job", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") == "true" {
		if r.Header.Get("HX-Target") == "batch-jobs-panel" && batchID != nil {
			if view, bErr := s.buildAdminBatchJobsView(r.Context(), *batchID); bErr == nil {
				s.renderPartial(w, "admin_batch_jobs", http.StatusOK, view)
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

func (s *Server) handleAdminJobRetry(w http.ResponseWriter, r *http.Request) {
	jc := s.getJobs()
	if jc == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	jobID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid job ID", http.StatusBadRequest)
		return
	}

	job, err := jc.RetryJob(r.Context(), jobID)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			http.Error(w, "Job not found", http.StatusNotFound)
			return
		}
		s.logger.Error("admin retry job failed", "job_id", jobID, "error", err)
		http.Error(w, "Failed to retry job", http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") == "true" {
		if r.Header.Get("HX-Target") == "batch-jobs-panel" && job != nil && job.BatchID != nil {
			if view, bErr := s.buildAdminBatchJobsView(r.Context(), *job.BatchID); bErr == nil {
				s.renderPartial(w, "admin_batch_jobs", http.StatusOK, view)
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
	jc := s.getJobs()
	if jc == nil {
		http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		return
	}

	limit := defaultAdminBatchesLimit
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > maxAPIBatchesLimit {
		limit = maxAPIBatchesLimit
	}

	batches, err := jc.ListBatches(r.Context(), limit)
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

	batchView, err := s.buildAdminBatchJobsView(r.Context(), batchID)
	if err != nil {
		switch {
		case errors.Is(err, errJobControllerUnavailable):
			http.Error(w, "Job queue is unavailable", http.StatusServiceUnavailable)
		case errors.Is(err, jobs.ErrNotFound):
			http.Error(w, "Batch not found", http.StatusNotFound)
		default:
			s.logger.Error("api batch jobs failed", "batch_id", batchID, "error", err)
			http.Error(w, "Failed to load batch jobs", http.StatusInternalServerError)
		}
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
	href := "/admin/batches/" + template.HTMLEscapeString(batch.ID.String())
	label := batch.Name
	if strings.TrimSpace(label) == "" {
		label = "View batch " + shortID(batch.ID)
	}
	return template.HTML(fmt.Sprintf(
		`%s <a class="admin-notice-link" href="%s">Inspect batch (%s) &rarr;</a>`,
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
