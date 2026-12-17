package web

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

const (
	maxRemoteBundleBytes   int64 = 64 << 30 // 64 GiB safety ceiling (e.g. 24h+ marathon VOD)
	maxRemoteBundleUploads       = 4
	remoteBundleReadWindow       = 2 * time.Hour
)

func isRemoteBundleUploadPath(p string) bool {
	return strings.HasPrefix(p, "/api/internal/archives/") && strings.HasSuffix(p, "/av1-bundle")
}

// handleUploadAV1Bundle accepts a streaming uncompressed .tar bundle produced by a standalone
// remote-transcode worker, authenticated with a short-lived single-archive HMAC bearer token.
func (s *Server) handleUploadAV1Bundle(w http.ResponseWriter, r *http.Request) {
	if s.bundleImporter == nil {
		http.Error(w, "remote bundle import is not configured", http.StatusServiceUnavailable)
		return
	}
	rawID := strings.TrimSpace(r.PathValue("id"))
	archiveID, err := uuid.Parse(rawID)
	if err != nil {
		http.Error(w, "invalid archive id", http.StatusBadRequest)
		return
	}

	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	scheme, token, ok := strings.Cut(authHeader, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return
	}
	if err := transcode.VerifyBundleToken(s.cfg.SessionSecret, token, archiveID, time.Now()); err != nil {
		http.Error(w, "invalid or expired token", http.StatusUnauthorized)
		return
	}

	// Bound concurrent multi-GB uploads so a burst of finishing workers queues cleanly
	// instead of saturating memory/sockets (workers retry 503 automatically).
	select {
	case s.bundleUploadSem <- struct{}{}:
		defer func() { <-s.bundleUploadSem }()
	default:
		w.Header().Set("Retry-After", "30")
		http.Error(w, "too many concurrent bundle uploads; retry shortly", http.StatusServiceUnavailable)
		return
	}

	// Clear the server-wide 30s ReadTimeout for this authenticated multi-GB stream.
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(remoteBundleReadWindow))
	r.Body = http.MaxBytesReader(w, r.Body, maxRemoteBundleBytes)

	res, err := s.bundleImporter.ImportAV1Bundle(r.Context(), archiveID, r.Body)
	if err != nil {
		s.logger.Error("remote AV1 bundle import failed", "archive_id", archiveID, "err", err)
		switch {
		case errors.Is(err, db.ErrNotFound):
			http.Error(w, "archive not found", http.StatusNotFound)
		case errors.Is(err, transcode.ErrInvalidPack):
			http.Error(w, err.Error(), http.StatusBadRequest)
		default:
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	if s.eventBus != nil {
		s.eventBus.Publish(events.TopicArchives, events.Event{
			Type:  events.ArchiveUpdated,
			Scope: map[string]string{"archive_id": archiveID.String()},
			Data: map[string]any{
				"archive_id":          archiveID,
				"status":              db.StatusReady,
				"active_codec":        db.CodecAV1,
				"archived_size_bytes": res.ArchivedBytes,
				"reason":              "remote_av1_imported",
			},
		})
	}

	if s.cfg.LinksExtractEnabled && s.pipeline != nil {
		if _, lErr := s.pipeline.TriggerExtractLinksBatch(r.Context(), archiveID, false, "remote-worker"); lErr != nil {
			s.logger.Warn("failed to enqueue extract_links after remote AV1 import", "archive_id", archiveID, "err", lErr)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(res)
}
