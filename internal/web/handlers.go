package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	defaultArchivesPerPage = 24
	maxViewerChartPoints   = 120
	recentClipsLimit       = 50
	vodRecentClipsLimit    = 10
)

type baseViewData struct {
	AssetVersion string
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
}

type vodViewData struct {
	baseViewData
	Archive          *db.Archive
	Chapters         []db.ArchiveChapter
	ViewerSamples    []db.ViewerSample
	ViewerLinePoints string
	ViewerAreaPoints string
	PeakViewers      int
	AvgViewers       int
	RecentClips      []db.ClipJob
	ActiveHLSURL     string
	ThumbsVTTURL     string
	ChatManifestURL  string
	MaxCopySec       int
	MaxH264Sec       int
	PlayerConfig     vodPlayerConfig
}

type clipListItem struct {
	Job          db.ClipJob
	ArchiveTitle string
}

type clipsViewData struct {
	baseViewData
	Clips              []clipListItem
	ClipRetentionHours int
}

type clipStatusViewData struct {
	Job   *db.ClipJob
	Error string
}

type adminViewData struct {
	baseViewData
	TmpDir             string
	TmpFreeGiB         float64
	TmpMinFreeGiB      int
	TmpLow             bool
	TmpErr             bool
	TranscodeRunning   int
	ClipsRunning       int
	DBTranscodeRunning int
	DBClipsRunning     int
	FailedArchives     []db.ArchiveSummary
	TranscodeJobs      []db.TranscodeJob
}

type adminNoticeViewData struct {
	IsError bool
	Message string
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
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
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	view := indexViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "vods",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Result:      res,
		FilterQuery: q,
		FilterGame:  game,
		FilterCodec: codec,
	}

	if r.Header.Get("HX-Request") == "true" {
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
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid VOD ID", http.StatusNotFound)
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.Error(w, "VOD not found", http.StatusNotFound)
			return
		}
		s.logger.Error("get archive failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	chapters, err := s.db.ListChapters(ctx, archiveID)
	if err != nil {
		s.logger.Warn("list chapters failed", "archive_id", archiveID, "error", err)
	}
	if chapters == nil {
		chapters = []db.ArchiveChapter{}
	}

	rawSamples, err := s.db.ListViewerSamples(ctx, archiveID)
	if err != nil {
		s.logger.Warn("list viewer samples failed", "archive_id", archiveID, "error", err)
	}
	peakViewers, avgViewers := computeViewerStats(rawSamples)
	samples := downsampleViewerSamples(rawSamples, maxViewerChartPoints)
	linePts, areaPts := buildSparklinePoints(samples, archive.DurationMS, 600, 100)

	allClips, err := s.db.ListRecentClips(ctx, recentClipsLimit)
	if err != nil {
		s.logger.Warn("list recent clips for vod failed", "archive_id", archiveID, "error", err)
	}
	var vodClips []db.ClipJob
	for _, c := range allClips {
		if c.ArchiveID == archiveID {
			vodClips = append(vodClips, c)
			if len(vodClips) >= vodRecentClipsLimit {
				break
			}
		}
	}

	activeHLSURL := mediaURLForKey(archive.ActiveHLSKey())
	thumbsVTTURL := mediaURLForKey(archive.ThumbsVTTKey)
	chatManifestURL := mediaURLForKey(archive.EmoteManifestKey)

	bucketMS := s.cfg.ChatChunkDurationMS
	if bucketMS <= 0 {
		bucketMS = 300_000
	}
	maxCopySec := s.cfg.CutMaxDurationCopySec
	if maxCopySec <= 0 {
		maxCopySec = 3600
	}
	maxH264Sec := s.cfg.CutMaxDurationH264Sec
	if maxH264Sec <= 0 {
		maxH264Sec = 600
	}

	muted := archive.MutedSegments
	if muted == nil {
		muted = []db.MutedSegment{}
	}

	view := vodViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "vods",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		Archive:          archive,
		Chapters:         chapters,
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
		},
	}

	s.renderPage(w, "vod", http.StatusOK, view)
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

	job, err := s.cutter.SubmitClip(r.Context(), archiveID, startMS, endMS, mode)
	if err != nil {
		if errors.Is(err, cutter.ErrInvalidCutRequest) || errors.Is(err, db.ErrNotFound) {
			renderErr(err.Error(), http.StatusBadRequest)
			return
		}
		s.logger.Error("submit clip failed", "archive_id", archiveID, "error", err)
		renderErr("Failed to queue clip export. Please try again.", http.StatusInternalServerError)
		return
	}

	s.renderPartial(w, "clip_status", http.StatusOK, clipStatusViewData{Job: job})
}

func (s *Server) handleListClips(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	ctx := r.Context()
	jobs, err := s.db.ListRecentClips(ctx, recentClipsLimit)
	if err != nil {
		s.logger.Error("list recent clips failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	titleCache := make(map[uuid.UUID]string, len(jobs))
	items := make([]clipListItem, 0, len(jobs))
	for _, j := range jobs {
		title, ok := titleCache[j.ArchiveID]
		if !ok {
			if arch, aErr := s.db.GetArchiveByID(ctx, j.ArchiveID); aErr == nil && arch != nil {
				title = arch.Title
			}
			titleCache[j.ArchiveID] = title
		}
		items = append(items, clipListItem{
			Job:          j,
			ArchiveTitle: title,
		})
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

	job, err := s.db.GetClipJob(r.Context(), clipID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			s.renderPartial(w, "clip_status", http.StatusNotFound, clipStatusViewData{Error: "Clip job not found or expired."})
			return
		}
		s.logger.Error("get clip status failed", "clip_id", clipID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	s.renderPartial(w, "clip_status", http.StatusOK, clipStatusViewData{Job: job})
}

func (s *Server) handleLiveBanner(w http.ResponseWriter, _ *http.Request) {
	live := s.ingest.LiveState()
	s.renderPartial(w, "live_banner", http.StatusOK, live)
}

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

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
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
		resp.DB = "error: " + err.Error()
		healthy = false
	}

	if s.store == nil {
		resp.MinIO = "unconfigured"
		healthy = false
	} else if err := s.store.EnsureBucket(ctx); err != nil {
		resp.MinIO = "error: " + err.Error()
		healthy = false
	}

	if s.quota != nil {
		freeGiB, err := s.quota.FreeGiB()
		if err != nil {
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

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleAdmin(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	view := adminViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "admin",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		TmpDir:           s.cfg.TmpDir,
		TmpMinFreeGiB:    s.cfg.TmpMinFreeGiB,
		TranscodeRunning: s.transcode.RunningCount(),
	}
	if s.cutter != nil {
		view.ClipsRunning = s.cutter.RunningCount()
	}

	if s.quota != nil {
		view.TmpDir = s.quota.BaseDir()
		view.TmpMinFreeGiB = s.quota.MinFreeGiB()
		freeGiB, err := s.quota.FreeGiB()
		if err != nil {
			view.TmpErr = true
		} else {
			view.TmpFreeGiB = freeGiB
			view.TmpLow = freeGiB < float64(s.quota.MinFreeGiB())
		}
	}

	if s.db != nil {
		if tRun, cRun, err := s.db.CountRunningJobs(ctx); err == nil {
			view.DBTranscodeRunning = tRun
			view.DBClipsRunning = cRun
		}
		if jobs, err := s.db.ListRecentTranscodeJobs(ctx, 25); err == nil {
			view.TranscodeJobs = jobs
		} else {
			s.logger.Warn("admin list transcode jobs failed", "error", err)
		}
		if failed, err := s.db.ListArchives(ctx, db.ArchiveFilter{
			Status:  db.StatusFailed,
			Page:    1,
			PerPage: 20,
		}); err == nil && failed != nil {
			view.FailedArchives = failed.Items
		}
	}

	s.renderPage(w, "admin", http.StatusOK, view)
}

func (s *Server) handleAdminBackfill(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		s.renderPartial(w, "admin_notice", http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Invalid backfill form parameters.",
		})
		return
	}

	vodID := strings.TrimSpace(r.FormValue("vod_id"))
	limit := 5
	if rawLimit := strings.TrimSpace(r.FormValue("limit")); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > 50 {
		limit = 50
	}

	if err := s.ingest.TriggerBackfill(r.Context(), vodID, limit); err != nil {
		s.logger.Error("admin backfill trigger failed", "vod_id", vodID, "limit", limit, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: err.Error(),
		})
		return
	}

	msg := fmt.Sprintf("Backfill started for up to %d recent Twitch VOD(s).", limit)
	if vodID != "" {
		msg = fmt.Sprintf("Backfill started for Twitch VOD %s.", vodID)
	}
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: msg,
	})
}

func (s *Server) handleAdminTranscodeRetry(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderPartial(w, "admin_notice", http.StatusServiceUnavailable, adminNoticeViewData{
			IsError: true,
			Message: "Database unavailable.",
		})
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.renderPartial(w, "admin_notice", http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Invalid archive ID.",
		})
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		s.renderPartial(w, "admin_notice", http.StatusNotFound, adminNoticeViewData{
			IsError: true,
			Message: "Archive not found.",
		})
		return
	}

	if err := s.db.MarkArchiveRecordedForRetry(ctx, archiveID); err != nil {
		s.logger.Error("mark archive for retry failed", "archive_id", archiveID, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: "Failed to reset archive status: " + err.Error(),
		})
		return
	}

	preset := s.cfg.SVTAV1Preset
	if preset <= 0 {
		preset = 5
	}
	if _, err := s.db.EnqueueTranscodeJob(ctx, archiveID, db.CodecAV1, preset, archive.SourceSizeBytes); err != nil {
		s.logger.Error("enqueue retry transcode job failed", "archive_id", archiveID, "error", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: "Failed to enqueue transcode job: " + err.Error(),
		})
		return
	}

	s.transcode.Notify()
	s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
		Message: "Transcode job re-queued for " + archiveID.String()[:8] + ".",
	})
}

func mediaURLForKey(key string) string {
	key = strings.TrimLeft(strings.TrimSpace(key), "/")
	if key == "" {
		return ""
	}
	return "/media/" + key
}

func parseFormMS(msRaw, hmsRaw string) (int64, error) {
	if s := strings.TrimSpace(msRaw); s != "" {
		return strconv.ParseInt(s, 10, 64)
	}
	return parseHMSString(hmsRaw)
}

func parseHMSString(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty timestamp")
	}
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		sec, err := strconv.ParseFloat(s, 64)
		if err != nil || sec < 0 {
			return 0, fmt.Errorf("invalid timestamp %q", raw)
		}
		return int64(math.Round(sec * 1000)), nil
	}
	var totalSec float64
	for _, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || v < 0 {
			return 0, fmt.Errorf("invalid timestamp %q", raw)
		}
		totalSec = totalSec*60 + v
	}
	return int64(math.Round(totalSec * 1000)), nil
}

func computeViewerStats(samples []db.ViewerSample) (peak int, avg int) {
	if len(samples) == 0 {
		return 0, 0
	}
	var sum int64
	for _, s := range samples {
		if s.ViewerCount > peak {
			peak = s.ViewerCount
		}
		sum += int64(s.ViewerCount)
	}
	return peak, int(sum / int64(len(samples)))
}

func downsampleViewerSamples(samples []db.ViewerSample, maxPoints int) []db.ViewerSample {
	if len(samples) <= maxPoints || maxPoints < 2 {
		return samples
	}
	out := make([]db.ViewerSample, 0, maxPoints)
	step := float64(len(samples)-1) / float64(maxPoints-1)
	for i := 0; i < maxPoints; i++ {
		idx := int(math.Round(float64(i) * step))
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		out = append(out, samples[idx])
	}
	return out
}

func buildSparklinePoints(samples []db.ViewerSample, durationMS int64, width, height float64) (linePts, areaPts string) {
	if len(samples) < 2 {
		return "", ""
	}
	maxOffset := durationMS
	if last := samples[len(samples)-1].OffsetMS; last > maxOffset {
		maxOffset = last
	}
	if maxOffset <= 0 {
		maxOffset = int64(len(samples) - 1)
	}

	maxViewers := 1
	for _, s := range samples {
		if s.ViewerCount > maxViewers {
			maxViewers = s.ViewerCount
		}
	}

	padTop := 6.0
	usableH := height - padTop - 4.0
	var line strings.Builder
	for i, s := range samples {
		var x float64
		if durationMS > 0 || samples[len(samples)-1].OffsetMS > 0 {
			x = (float64(s.OffsetMS) / float64(maxOffset)) * width
		} else {
			x = (float64(i) / float64(len(samples)-1)) * width
		}
		y := height - 2.0 - (float64(s.ViewerCount)/float64(maxViewers))*usableH
		if i > 0 {
			line.WriteByte(' ')
		}
		fmt.Fprintf(&line, "%.1f,%.1f", x, y)
	}
	linePts = line.String()
	areaPts = fmt.Sprintf("0.0,%.1f %s %.1f,%.1f", height, linePts, width, height)
	return linePts, areaPts
}
