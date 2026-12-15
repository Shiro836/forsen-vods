package web

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
)

var (
	// Strict media key allowlist regexes matching ARCHITECTURE.md Section 9.2.
	mediaArchiveStreamRe = regexp.MustCompile(`^archives/([0-9a-f-]{36})/(h264|av1)/(playlist\.m3u8|init\.mp4|segments\.json|(seg|stitch)_[0-9]{6}\.(ts|m4s))$`)
	mediaArchiveThumbsRe = regexp.MustCompile(`^archives/([0-9a-f-]{36})/thumbs/(thumbs\.vtt|sprite_[0-9]{3}\.webp)$`)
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

func (s *Server) isMutableMediaKey(key string) (mutable bool, cacheControl string) {
	live := s.ingest.LiveState()
	isLiveArchive := func(archiveID string) bool {
		return live.State != "idle" && live.ArchiveID != "" && live.ArchiveID == archiveID
	}

	if m := mediaArchiveStreamRe.FindStringSubmatch(key); m != nil {
		archiveID := m[1]
		filename := m[3]
		if strings.HasSuffix(filename, ".m3u8") {
			if isLiveArchive(archiveID) {
				return true, "no-store"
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
		chunkStr := m[3]
		if isLiveArchive(archiveID) {
			if filename == "manifest.json" {
				return true, "no-store"
			}
			if chunkStr != "" {
				chunkIdx, err := strconv.Atoi(chunkStr)
				bucketMS := s.cfg.ChatChunkDurationMS
				if bucketMS <= 0 {
					bucketMS = 300_000
				}
				liveChunkIdx := int(live.DurationMS / bucketMS)
				// Mark the active tail chunk (and immediate predecessor during bucket rollover) mutable.
				if err == nil && chunkIdx >= liveChunkIdx-1 {
					return true, "no-store"
				}
			}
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
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}

	key, err := ValidateMediaKey(r.PathValue("key"))
	if err != nil {
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}

	mutable, cacheControl := s.isMutableMediaKey(key)
	s.serveMinIOObject(w, r, key, mutable, cacheControl, "")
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
	mutable, cacheControl := s.isMutableMediaKey(key)
	s.serveMinIOObject(w, r, key, mutable, cacheControl, "")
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

	job, err := s.db.GetClipJob(r.Context(), clipID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.Error(w, "Clip not found", http.StatusNotFound)
			return
		}
		s.logger.Error("get clip job for download failed", "clip_id", clipID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	if job.Status != db.ClipReady || job.FilePath == "" {
		http.Error(w, "Clip is not ready for download", http.StatusConflict)
		return
	}

	if !clipObjectKeyRe.MatchString(job.FilePath) {
		s.logger.Error("clip job has unexpected file path", "clip_id", clipID, "file_path", job.FilePath)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	archive, err := s.db.GetArchiveByID(r.Context(), job.ArchiveID)
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		s.logger.Warn("failed to load archive for clip filename", "archive_id", job.ArchiveID, "error", err)
	}

	var filename string
	if s.cutter != nil {
		filename = s.cutter.DownloadFilename(archive, job)
	} else {
		filename = cutter.DownloadFilename(archive, job)
	}

	s.serveMinIOObject(w, r, job.FilePath, false, "public, max-age=86400, immutable", filename)
}

func (s *Server) serveMinIOObject(
	w http.ResponseWriter,
	r *http.Request,
	key string,
	mutable bool,
	cacheControl string,
	downloadFilename string,
) {
	if s.store == nil {
		http.Error(w, "Object storage unavailable", http.StatusServiceUnavailable)
		return
	}

	cachePrefix := strings.TrimRight(strings.TrimSpace(s.cfg.NginxAccelCachePrefix), "/")
	noCachePrefix := strings.TrimRight(strings.TrimSpace(s.cfg.NginxAccelNoCachePrefix), "/")

	if cachePrefix != "" {
		prefix := cachePrefix
		if mutable && noCachePrefix != "" {
			prefix = noCachePrefix
		}

		presignedURI, err := s.store.PresignGetURI(r.Context(), key, s.cfg.MediaPresignTTL(), downloadFilename)
		if err != nil {
			s.logger.Error("presign media object failed", "key", key, "error", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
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
		return
	}

	// Explicit development direct proxy mode only (never silent fallback in production).
	if !strings.EqualFold(s.cfg.AppEnv, "development") {
		s.logger.Error("NGINX_ACCEL_CACHE_PREFIX is empty outside development mode", "app_env", s.cfg.AppEnv)
		http.Error(w, "Media proxy misconfigured", http.StatusInternalServerError)
		return
	}

	rc, info, err := s.store.GetStream(r.Context(), key)
	if err != nil {
		s.logger.Debug("dev media proxy object fetch failed", "key", key, "error", err)
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}
	defer rc.Close()

	if info.ContentType != "" {
		w.Header().Set("Content-Type", info.ContentType)
	}
	if enc := info.Metadata.Get("Content-Encoding"); enc != "" {
		w.Header().Set("Content-Encoding", enc)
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
