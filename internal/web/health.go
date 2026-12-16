package web

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"time"
)

type healthRecorderSnapshot struct {
	State      string `json:"state"`
	ArchiveID  string `json:"archive_id"`
	DurationMS int64  `json:"duration_ms"`
}

type healthResponse struct {
	Status           string                 `json:"status"`
	DB               string                 `json:"db"`
	MinIO            string                 `json:"minio"`
	TmpfsFreeGiB     float64                `json:"tmpfs_free_gib"`
	Recorder         healthRecorderSnapshot `json:"recorder"`
	TranscodeRunning int                    `json:"transcode_running"`
	ClipsRunning     int                    `json:"clips_running"`
}

type healthCacheEntry struct {
	resp      healthResponse
	code      int
	expiresAt time.Time
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	if s.healthCacheTTL > 0 {
		s.healthMu.Lock()
		cached := s.healthCached
		s.healthMu.Unlock()
		if !cached.expiresAt.IsZero() && now.Before(cached.expiresAt) {
			writeHealthJSON(w, cached.code, cached.resp)
			return
		}
	}

	resp, code := s.probeHealth(r.Context())

	if s.healthCacheTTL > 0 {
		s.healthMu.Lock()
		s.healthCached = healthCacheEntry{
			resp:      resp,
			code:      code,
			expiresAt: time.Now().Add(s.healthCacheTTL),
		}
		s.healthMu.Unlock()
	}

	writeHealthJSON(w, code, resp)
}

func (s *Server) probeHealth(parentCtx context.Context) (healthResponse, int) {
	ctx, cancel := context.WithTimeout(parentCtx, 3*time.Second)
	defer cancel()

	healthy := true
	resp := healthResponse{
		Status: "ok",
		DB:     "ok",
		MinIO:  "ok",
	}

	if s.db == nil {
		resp.DB = "unconfigured"
		healthy = false
	} else if err := s.db.Ping(ctx); err != nil {
		s.logger.Warn("health probe database failed", "error", err)
		resp.DB = "unavailable"
		healthy = false
	}

	if s.store == nil {
		resp.MinIO = "unconfigured"
		healthy = false
	} else if err := s.store.EnsureBucket(ctx); err != nil {
		s.logger.Warn("health probe minio failed", "error", err)
		resp.MinIO = "unavailable"
		healthy = false
	}

	if s.quota != nil {
		freeGiB, err := s.quota.FreeGiB()
		if err != nil {
			s.logger.Warn("health probe tmpfs quota failed", "error", err)
			healthy = false
		} else {
			resp.TmpfsFreeGiB = math.Round(freeGiB*10) / 10
			if freeGiB < float64(s.quota.MinFreeGiB()) {
				healthy = false
			}
		}
	}

	live := s.ingest.LiveState()
	resp.Recorder = healthRecorderSnapshot{
		State:      live.State,
		ArchiveID:  live.ArchiveID,
		DurationMS: live.DurationMS,
	}
	resp.TranscodeRunning = s.transcode.RunningCount()
	if s.cutter != nil {
		resp.ClipsRunning = s.cutter.RunningCount()
	}

	code := http.StatusOK
	if !healthy {
		resp.Status = "degraded"
		code = http.StatusServiceUnavailable
	}
	return resp, code
}

func writeHealthJSON(w http.ResponseWriter, code int, resp healthResponse) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}
