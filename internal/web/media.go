package web

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

var (
	// Strict media key allowlist regexes matching ARCHITECTURE.md Section 9.2.
	mediaArchiveStreamRe = regexp.MustCompile(`^archives/([0-9a-f-]{36})/(h264|av1)/(playlist\.m3u8|init\.mp4|segments\.json|(seg|stitch)_[0-9]{6}\.(ts|m4s))$`)
	mediaArchiveThumbsRe = regexp.MustCompile(`^archives/([0-9a-f-]{36})/thumbs/(thumbs\.vtt|poster\.webp|sprite_[0-9]{3}\.webp)$`)
	mediaArchiveLinksRe  = regexp.MustCompile(`^archives/([0-9a-f-]{36})/links/custom_[0-9a-f-]{36}\.jpg$`)
	mediaArchiveChatRe   = regexp.MustCompile(`^archives/([0-9a-f-]{36})/chat/(manifest\.json|chunk_([0-9]{4})\.json\.gz)$`)
	mediaAssetsRe        = regexp.MustCompile(`^assets/(emotes|badges|yt)/[a-zA-Z0-9_./-]+$`)

	// Strict internal clip path regex used only by /clips/{id}/download.
	clipObjectKeyRe = regexp.MustCompile(`^archives/[0-9a-f-]{36}/clips/[0-9a-f-]{36}\.mp4$`)
)

// ErrInvalidMediaKey is returned when a requested /media/ key fails validation.
var ErrInvalidMediaKey = errors.New("web: invalid media key")

// ValidateMediaKey rejects traversal sequences, control characters, backslashes,
// leading slashes, and any object key outside the strict public allowlist.
func ValidateMediaKey(rawKey string) (string, error) {
	if rawKey == "" {
		return "", fmt.Errorf("%w: empty key", ErrInvalidMediaKey)
	}
	if strings.HasPrefix(rawKey, "/") || strings.HasSuffix(rawKey, "/") {
		return "", fmt.Errorf("%w: invalid slash boundary", ErrInvalidMediaKey)
	}
	if strings.Contains(rawKey, "..") ||
		strings.Contains(rawKey, "//") ||
		strings.ContainsRune(rawKey, '\\') ||
		strings.ContainsRune(rawKey, 0) {
		return "", fmt.Errorf("%w: forbidden path characters", ErrInvalidMediaKey)
	}
	for _, r := range rawKey {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: control character", ErrInvalidMediaKey)
		}
	}
	for _, seg := range strings.Split(rawKey, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("%w: invalid path segment", ErrInvalidMediaKey)
		}
	}

	if mediaArchiveStreamRe.MatchString(rawKey) ||
		mediaArchiveThumbsRe.MatchString(rawKey) ||
		mediaArchiveLinksRe.MatchString(rawKey) ||
		mediaArchiveChatRe.MatchString(rawKey) ||
		mediaAssetsRe.MatchString(rawKey) {
		return rawKey, nil
	}

	return "", fmt.Errorf("%w: key not in allowlist", ErrInvalidMediaKey)
}

func hasRawTraversal(r *http.Request) bool {
	raw := r.URL.RawPath
	if raw == "" {
		raw = r.RequestURI
	}
	lower := strings.ToLower(raw)
	return strings.Contains(lower, "..") ||
		strings.Contains(lower, "%2e") ||
		strings.Contains(lower, "%5c") ||
		strings.Contains(lower, "%00") ||
		strings.ContainsRune(raw, '\\')
}

func (s *Server) isMutableMediaKey(ctx context.Context, key string) (mutable bool, cacheControl string) {
	live := s.ingest.LiveState()
	isLiveArchive := func(archiveID string) bool {
		if live.State != "idle" && live.ArchiveID != "" {
			return live.ArchiveID == archiveID
		}
		// Only consult Postgres during the brief startup window before live recovery
		// attaches live_hls; never query Postgres on steady-state offline media requests.
		startupWin := s.startupDBCheckWin
		if startupWin <= 0 {
			startupWin = 30 * time.Second
		}
		if s.db != nil && !s.startedAt.IsZero() && time.Since(s.startedAt) < startupWin {
			if id, err := uuid.Parse(archiveID); err == nil {
				if arch, err := s.db.GetArchiveByID(ctx, id); err == nil && arch != nil {
					return arch.Status == db.StatusRecording
				}
			}
		}
		return false
	}

	if m := mediaArchiveStreamRe.FindStringSubmatch(key); m != nil {
		archiveID := m[1]
		codec := m[2]
		filename := m[3]
		if strings.HasSuffix(filename, ".m3u8") {
			if isLiveArchive(archiveID) {
				return true, "no-store"
			}
			// H.264 playlists remain mutable across restarts/stitching; always revalidate.
			if codec == "h264" {
				return true, "no-cache"
			}
			// Route through nocache prefix so post-stream AV1 switches are immediate.
			return true, "public, max-age=3600"
		}
		if filename == "segments.json" {
			if isLiveArchive(archiveID) {
				return true, "no-store"
			}
			return true, "public, max-age=300"
		}
		return false, "public, max-age=31536000, immutable"
	}

	if m := mediaArchiveChatRe.FindStringSubmatch(key); m != nil {
		archiveID := m[1]
		filename := m[2]
		if isLiveArchive(archiveID) {
			// Keep all live-broadcast chat objects out of immutable caches so
			// post-stream gap stitching never leaves stale pre-stitch chunks cached.
			return true, "no-store"
		}
		if filename == "manifest.json" {
			return false, "public, max-age=3600"
		}
		return false, "public, max-age=31536000, immutable"
	}

	// Sprites, thumbs.vtt, emotes, and badges are immutable once written.
	return false, "public, max-age=31536000, immutable"
}

func (s *Server) handleMedia(w http.ResponseWriter, r *http.Request) {
	if hasRawTraversal(r) {
		metrics.MediaRejectedTotal.WithLabelValues("traversal").Inc()
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}

	key, err := ValidateMediaKey(r.PathValue("key"))
	if err != nil {
		metrics.MediaRejectedTotal.WithLabelValues("invalid_key").Inc()
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}

	mutable, cacheControl := s.isMutableMediaKey(r.Context(), key)
	var cacheVersion string
	if !mutable {
		if archiveID := archiveIDFromMediaKey(key); archiveID != "" {
			cacheVersion = s.verifiedMediaCacheVersion(archiveID, r.URL.Query().Get("v"))
		}
	}
	if cacheMode, ok := s.serveMinIOObject(w, r, key, mutable, cacheControl, "", cacheVersion); ok {
		kind, codec := metrics.ClassifyMediaKey(key)
		metrics.MediaRequestsTotal.WithLabelValues(kind, codec, cacheMode).Inc()
		if kind == "segment" && r.Method == http.MethodGet {
			switch codec {
			case "av1":
				s.pendingWatchedSec.Add(4)
			case "h264":
				s.pendingWatchedSec.Add(2)
			}
		}
	}
}

func (s *Server) handleVODChatChunk(w http.ResponseWriter, r *http.Request) {
	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid archive ID", http.StatusBadRequest)
		return
	}

	chunkIdx, err := strconv.Atoi(r.PathValue("chunk"))
	if err != nil || chunkIdx < 0 || chunkIdx > 9999 {
		http.Error(w, "Invalid chat chunk index", http.StatusBadRequest)
		return
	}

	key := fmt.Sprintf("archives/%s/chat/chunk_%04d.json.gz", archiveID.String(), chunkIdx)
	mutable, cacheControl := s.isMutableMediaKey(r.Context(), key)
	var cacheVersion string
	if !mutable {
		cacheVersion = s.verifiedMediaCacheVersion(archiveID.String(), r.URL.Query().Get("v"))
	}
	if cacheMode, ok := s.serveMinIOObject(w, r, key, mutable, cacheControl, "", cacheVersion); ok {
		metrics.MediaRequestsTotal.WithLabelValues("chat_chunk", "none", cacheMode).Inc()
	}
}

func (s *Server) handleClipDownload(w http.ResponseWriter, r *http.Request) {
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
			http.Error(w, "Clip not found", http.StatusNotFound)
			return
		}
		s.logger.Error("get clip for download failed", "clip_id", clipID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	if clip.Status != db.ClipReady || clip.FilePath == "" {
		http.Error(w, "Clip is not ready for download", http.StatusConflict)
		return
	}

	if !clipObjectKeyRe.MatchString(clip.FilePath) {
		s.logger.Error("clip has unexpected file path", "clip_id", clipID, "file_path", clip.FilePath)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	archive, err := s.db.GetArchiveByID(r.Context(), clip.ArchiveID)
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		s.logger.Warn("failed to load archive for clip filename", "archive_id", clip.ArchiveID, "error", err)
	}

	var filename string
	if s.cutter != nil {
		filename = s.cutter.DownloadFilename(archive, clip)
	} else {
		filename = cutter.DownloadFilename(archive, clip)
	}

	// Bypass /_minio_cache/ so large clip downloads do not evict hot HLS segments from Nginx tmpfs RAM cache.
	if _, ok := s.serveMinIOObject(w, r, clip.FilePath, true, "public, max-age=86400, immutable", filename, ""); ok && r.Method == http.MethodGet {
		format := clip.Format
		if format == "" {
			format = "unknown"
		}
		metrics.ClipDownloadsTotal.WithLabelValues(format).Inc()
		s.recordSiteCounter(r.Context(), db.SiteCounterClipDownloads, 1)
		if clip.FileSizeBytes > 0 {
			metrics.ClipDownloadBytesTotal.WithLabelValues(format).Add(float64(clip.FileSizeBytes))
			s.recordSiteCounter(r.Context(), db.SiteCounterClipDownloadBytes, clip.FileSizeBytes)
		}
	}
}

func archiveIDFromMediaKey(key string) string {
	for _, re := range []*regexp.Regexp{mediaArchiveChatRe, mediaArchiveStreamRe, mediaArchiveThumbsRe} {
		if m := re.FindStringSubmatch(key); m != nil {
			return m[1]
		}
	}
	return ""
}

func mediaCacheVersionHMAC(secret, archiveID, ts string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte("media-ver:"))
	_, _ = mac.Write([]byte(archiveID))
	_, _ = mac.Write([]byte(":"))
	_, _ = mac.Write([]byte(ts))
	sum := mac.Sum(nil)
	return hex.EncodeToString(sum[:5])
}

// signMediaCacheVersion produces a compact server-authenticated version token ("<unix>_<10hex>")
// bound to archiveID so bumping archives.updated_at busts both browser and Nginx /_minio_cache/
// entries without allowing arbitrary client query strings to pollute Nginx tmpfs cache.
func (s *Server) signMediaCacheVersion(archiveID string, updatedAt time.Time) string {
	if archiveID == "" || updatedAt.IsZero() || updatedAt.Unix() <= 0 {
		return ""
	}
	ts := strconv.FormatInt(updatedAt.Unix(), 10)
	return ts + "_" + mediaCacheVersionHMAC(s.cfg.SessionSecret, archiveID, ts)
}

func (s *Server) verifiedMediaCacheVersion(archiveID, raw string) string {
	if archiveID == "" || raw == "" {
		return ""
	}
	ts, sig, ok := strings.Cut(raw, "_")
	if !ok || len(ts) == 0 || len(ts) > 12 || len(sig) != 10 {
		return ""
	}
	for i := 0; i < len(ts); i++ {
		if ts[i] < '0' || ts[i] > '9' {
			return ""
		}
	}
	expected := mediaCacheVersionHMAC(s.cfg.SessionSecret, archiveID, ts)
	if !hmac.Equal([]byte(sig), []byte(expected)) {
		return ""
	}
	return ts + "_" + expected
}

func (s *Server) serveMinIOObject(
	w http.ResponseWriter,
	r *http.Request,
	key string,
	mutable bool,
	cacheControl string,
	downloadFilename string,
	cacheVersion string,
) (cacheMode string, served bool) {
	if s.store == nil {
		http.Error(w, "Object storage unavailable", http.StatusServiceUnavailable)
		return "", false
	}

	cachePrefix := strings.TrimRight(strings.TrimSpace(s.cfg.NginxAccelCachePrefix), "/")
	noCachePrefix := strings.TrimRight(strings.TrimSpace(s.cfg.NginxAccelNoCachePrefix), "/")

	if cachePrefix != "" {
		prefix := cachePrefix
		cacheMode = "cached"
		if mutable && noCachePrefix != "" {
			prefix = noCachePrefix
			cacheMode = "nocache"
		} else if !mutable && cacheVersion != "" {
			prefix = cachePrefix + "/v" + cacheVersion
		}

		presignedURI, err := s.store.PresignGetURI(r.Context(), key, s.cfg.MediaPresignTTL(), downloadFilename)
		if err != nil {
			metrics.MediaRejectedTotal.WithLabelValues("presign_error").Inc()
			s.logger.Error("presign media object failed", "key", key, "error", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return "", false
		}
		if !strings.HasPrefix(presignedURI, "/") {
			presignedURI = "/" + presignedURI
		}

		if cacheControl != "" {
			w.Header().Set("Cache-Control", cacheControl)
		}
		if downloadFilename != "" {
			w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, sanitizeHeaderFilename(downloadFilename)))
		}
		w.Header().Set("X-Accel-Redirect", prefix+presignedURI)
		w.WriteHeader(http.StatusOK)
		return cacheMode, true
	}

	// Explicit development direct proxy mode only (never silent fallback in production).
	if !strings.EqualFold(s.cfg.AppEnv, "development") {
		s.logger.Error("NGINX_ACCEL_CACHE_PREFIX is empty outside development mode", "app_env", s.cfg.AppEnv)
		http.Error(w, "Media proxy misconfigured", http.StatusInternalServerError)
		return "", false
	}

	rc, info, err := s.store.GetStream(r.Context(), key)
	if err != nil {
		s.logger.Warn("dev media proxy object fetch failed", "key", key, "err", err)
		http.Error(w, "Not Found", http.StatusNotFound)
		return "", false
	}
	defer rc.Close()

	if info.ContentType != "" {
		w.Header().Set("Content-Type", info.ContentType)
	}
	if info.ContentEncoding != "" {
		w.Header().Set("Content-Encoding", info.ContentEncoding)
	} else if strings.HasSuffix(key, ".json.gz") {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Encoding", "gzip")
	}
	if info.Size >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	}
	if cacheControl != "" {
		w.Header().Set("Cache-Control", cacheControl)
	}
	if downloadFilename != "" {
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, sanitizeHeaderFilename(downloadFilename)))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
	return "direct", true
}

func sanitizeHeaderFilename(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '.', r == '-', r == '_':
			b.WriteRune(r)
		}
	}
	out := b.String()
	if out == "" {
		return "clip.mp4"
	}
	return out
}
