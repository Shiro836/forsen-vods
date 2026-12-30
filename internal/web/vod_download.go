package web

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	fullVODCopyBufSize      = 256 * 1024
	vodDownloadWriteTimeout = 60 * time.Second
)

type rollingDeadlineWriter struct {
	w       io.Writer
	rc      *http.ResponseController
	timeout time.Duration
}

func (dw *rollingDeadlineWriter) Write(p []byte) (int, error) {
	if dw.rc != nil && dw.timeout > 0 {
		_ = dw.rc.SetWriteDeadline(time.Now().Add(dw.timeout))
	}
	return dw.w.Write(p)
}

type vodDownloadPart struct {
	Key    string
	Offset int64
	Size   int64
}

var errUnsatisfiableRange = errors.New("web: unsatisfiable byte range")

func (s *Server) handleVODDownload(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	if s.store == nil {
		http.Error(w, "Object storage unavailable", http.StatusServiceUnavailable)
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid archive ID", http.StatusBadRequest)
		return
	}

	if s.fullVODSem != nil {
		select {
		case s.fullVODSem <- struct{}{}:
			defer func() { <-s.fullVODSem }()
		default:
			if r.Method == http.MethodGet {
				metrics.VODDownloadsTotal.WithLabelValues("unknown", "full", "rejected_concurrency").Inc()
			}
			w.Header().Set("Retry-After", "10")
			http.Error(w, "Too many concurrent VOD downloads; please try again shortly.", http.StatusTooManyRequests)
			return
		}
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.Error(w, "Archive not found", http.StatusNotFound)
			return
		}
		s.logger.Error("get archive for full VOD download failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	if archive.Status == db.StatusRecording {
		http.Error(w, "Stream is still live; full VOD download is available after the stream ends.", http.StatusConflict)
		return
	}
	if archive.Status == db.StatusImporting {
		http.Error(w, "Archive is still importing; full VOD download is available after import finishes.", http.StatusConflict)
		return
	}
	if archive.SegmentIndexKey == "" {
		http.Error(w, "Archive media is not indexed yet.", http.StatusNotFound)
		return
	}

	segIdx, err := s.store.GetSegmentIndex(ctx, archive.SegmentIndexKey)
	if err != nil {
		if storage.IsNotFound(err) {
			http.Error(w, "Archive media index not found.", http.StatusNotFound)
			return
		}
		s.logger.Error("load segment index for full VOD download failed", "archive_id", archiveID, "key", archive.SegmentIndexKey, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	if len(segIdx.Segments) == 0 {
		http.Error(w, "Archive has no media segments.", http.StatusNotFound)
		return
	}

	var (
		parts       []vodDownloadPart
		contentType string
		ext         string
	)

	switch segIdx.Container {
	case "fmp4":
		if strings.TrimSpace(segIdx.InitKey) == "" {
			s.logger.Error("fmp4 segment index missing init_key", "archive_id", archiveID, "index_key", archive.SegmentIndexKey)
			http.Error(w, "Archive media index is incomplete.", http.StatusInternalServerError)
			return
		}
		initInfo, err := s.store.Head(ctx, segIdx.InitKey)
		if err != nil {
			if storage.IsNotFound(err) {
				http.Error(w, "Archive init segment not found.", http.StatusNotFound)
				return
			}
			s.logger.Error("head init segment for full VOD download failed", "archive_id", archiveID, "key", segIdx.InitKey, "error", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
		}
		parts = make([]vodDownloadPart, 0, 1+len(segIdx.Segments))
		parts = append(parts, vodDownloadPart{
			Key:  segIdx.InitKey,
			Size: initInfo.Size,
		})
		for _, seg := range segIdx.Segments {
			parts = append(parts, vodDownloadPart{
				Key:  seg.Key,
				Size: seg.Bytes,
			})
		}
		contentType = "video/mp4"
		ext = "mp4"

	case "mpegts":
		parts = make([]vodDownloadPart, 0, len(segIdx.Segments))
		for _, seg := range segIdx.Segments {
			parts = append(parts, vodDownloadPart{
				Key:  seg.Key,
				Size: seg.Bytes,
			})
		}
		contentType = "video/mp2t"
		ext = "ts"

	default:
		s.logger.Error("unsupported segment index container for full VOD download", "archive_id", archiveID, "container", segIdx.Container)
		http.Error(w, "Unsupported archive container.", http.StatusInternalServerError)
		return
	}

	knownTotalSize := len(parts) > 0
	var totalSize int64
	for i := range parts {
		if strings.TrimSpace(parts[i].Key) == "" {
			s.logger.Error("segment index entry missing object key", "archive_id", archiveID, "part_index", i)
			http.Error(w, "Archive media index is incomplete.", http.StatusInternalServerError)
			return
		}
		if parts[i].Size <= 0 {
			knownTotalSize = false
			continue
		}
		if knownTotalSize {
			parts[i].Offset = totalSize
			totalSize += parts[i].Size
		}
	}

	statusCode := http.StatusOK
	var (
		rangeStart int64
		rangeEnd   int64
	)

	if knownTotalSize {
		rangeStart = 0
		rangeEnd = totalSize - 1
		if rawRange := r.Header.Get("Range"); strings.TrimSpace(rawRange) != "" {
			start, end, hasRange, rangeErr := parseSingleByteRange(rawRange, totalSize)
			if rangeErr != nil {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", totalSize))
				http.Error(w, "Requested range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if hasRange {
				rangeStart = start
				rangeEnd = end
				statusCode = http.StatusPartialContent
			}
		}
	}

	codec := segIdx.Codec
	if strings.TrimSpace(codec) == "" {
		codec = archive.ActiveCodec
	}
	filename := fullVODDownloadFilename(s.cfg.TwitchChannelLogin, archive, codec, ext)

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, sanitizeHeaderFilename(filename)))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Accel-Buffering", "no")

	if knownTotalSize {
		w.Header().Set("Accept-Ranges", "bytes")
		if statusCode == http.StatusPartialContent {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rangeStart, rangeEnd, totalSize))
			w.Header().Set("Content-Length", strconv.FormatInt(rangeEnd-rangeStart+1, 10))
		} else {
			w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
		}
	}

	if r.Method == http.MethodHead {
		w.WriteHeader(statusCode)
		return
	}

	// Use rolling write deadlines per chunk so active multi-GB downloads succeed
	// while stalled clients time out cleanly.
	rcCtrl := http.NewResponseController(w)
	_ = rcCtrl.SetWriteDeadline(time.Now().Add(vodDownloadWriteTimeout))
	dstWriter := &rollingDeadlineWriter{w: w, rc: rcCtrl, timeout: vodDownloadWriteTimeout}

	w.WriteHeader(statusCode)

	codecLabel := strings.ToLower(strings.TrimSpace(codec))
	if codecLabel != db.CodecAV1 && codecLabel != db.CodecH264 {
		codecLabel = "unknown"
	}
	rangeLabel := "full"
	if statusCode == http.StatusPartialContent {
		rangeLabel = "partial"
	}

	dlStart := time.Now()
	metrics.VODDownloadsActive.Inc()
	dlResult := "completed"
	var totalWritten int64
	defer func() {
		metrics.VODDownloadsActive.Dec()
		metrics.VODDownloadsTotal.WithLabelValues(codecLabel, rangeLabel, dlResult).Inc()
		metrics.VODDownloadDurationSeconds.WithLabelValues(codecLabel, rangeLabel).Observe(time.Since(dlStart).Seconds())
		if dlResult == "completed" && rangeLabel == "full" {
			s.recordSiteCounter(ctx, db.SiteCounterVODDownloadsCompleted, 1)
		}
		if totalWritten > 0 {
			s.recordSiteCounter(ctx, db.SiteCounterVODDownloadBytes, totalWritten)
		}
	}()

	buf := make([]byte, fullVODCopyBufSize)
	if !knownTotalSize {
		for _, part := range parts {
			if ctx.Err() != nil {
				dlResult = "aborted"
				return
			}
			written, err := s.streamVODDownloadPart(ctx, dstWriter, part.Key, 0, -1, buf)
			if written > 0 {
				totalWritten += written
				metrics.VODDownloadBytesTotal.WithLabelValues(codecLabel).Add(float64(written))
			}
			if err != nil {
				if ctx.Err() != nil {
					dlResult = "aborted"
					return
				}
				dlResult = "error"
				s.logger.Warn("full VOD download stream aborted", "archive_id", archiveID, "key", part.Key, "error", err)
				return
			}
		}
		return
	}

	startIdx := sort.Search(len(parts), func(i int) bool {
		return parts[i].Offset+parts[i].Size > rangeStart
	})
	for i := startIdx; i < len(parts); i++ {
		if ctx.Err() != nil {
			dlResult = "aborted"
			return
		}
		part := parts[i]
		if part.Offset > rangeEnd {
			break
		}
		partStartOffset := max(int64(0), rangeStart-part.Offset)
		partEndInclusive := min(part.Size-1, rangeEnd-part.Offset)
		toWrite := partEndInclusive - partStartOffset + 1
		if toWrite <= 0 {
			continue
		}
		written, err := s.streamVODDownloadPart(ctx, dstWriter, part.Key, partStartOffset, toWrite, buf)
		if written > 0 {
			totalWritten += written
			metrics.VODDownloadBytesTotal.WithLabelValues(codecLabel).Add(float64(written))
		}
		if err != nil {
			if ctx.Err() != nil {
				dlResult = "aborted"
				return
			}
			dlResult = "error"
			s.logger.Warn("full VOD download stream aborted", "archive_id", archiveID, "key", part.Key, "error", err)
			return
		}
	}
}

func (s *Server) streamVODDownloadPart(
	ctx context.Context,
	w io.Writer,
	key string,
	skipBytes int64,
	limitBytes int64,
	buf []byte,
) (int64, error) {
	rc, _, err := s.store.GetStream(ctx, key)
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	if skipBytes > 0 {
		if _, err := io.CopyN(io.Discard, rc, skipBytes); err != nil {
			return 0, err
		}
	}

	if limitBytes >= 0 {
		n, err := io.CopyBuffer(w, io.LimitReader(rc, limitBytes), buf)
		if err != nil {
			return n, err
		}
		if n < limitBytes {
			return n, fmt.Errorf("short read on %q: wrote %d of %d bytes: %w", key, n, limitBytes, io.ErrUnexpectedEOF)
		}
		return n, nil
	}

	return io.CopyBuffer(w, rc, buf)
}

// parseSingleByteRange parses an RFC 9110 single byte-range header value
// ("bytes=start-end", "bytes=start-", or "bytes=-suffix") against totalSize.
func parseSingleByteRange(raw string, totalSize int64) (start, end int64, hasRange bool, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, totalSize - 1, false, nil
	}
	if totalSize <= 0 {
		return 0, 0, false, errUnsatisfiableRange
	}
	if len(trimmed) < 6 || !strings.EqualFold(trimmed[:6], "bytes=") {
		return 0, 0, false, errUnsatisfiableRange
	}
	spec := strings.TrimSpace(trimmed[6:])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, 0, false, errUnsatisfiableRange
	}

	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false, errUnsatisfiableRange
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)

	switch {
	case startStr == "" && endStr == "":
		return 0, 0, false, errUnsatisfiableRange

	case startStr == "":
		suffix, parseErr := strconv.ParseInt(endStr, 10, 64)
		if parseErr != nil || suffix <= 0 {
			return 0, 0, false, errUnsatisfiableRange
		}
		if suffix >= totalSize {
			return 0, totalSize - 1, true, nil
		}
		return totalSize - suffix, totalSize - 1, true, nil

	case endStr == "":
		s, parseErr := strconv.ParseInt(startStr, 10, 64)
		if parseErr != nil || s < 0 || s >= totalSize {
			return 0, 0, false, errUnsatisfiableRange
		}
		return s, totalSize - 1, true, nil

	default:
		s, err1 := strconv.ParseInt(startStr, 10, 64)
		e, err2 := strconv.ParseInt(endStr, 10, 64)
		if err1 != nil || err2 != nil || s < 0 || e < 0 || s > e || s >= totalSize {
			return 0, 0, false, errUnsatisfiableRange
		}
		if e >= totalSize {
			e = totalSize - 1
		}
		return s, e, true, nil
	}
}

func fullVODDownloadFilename(channel string, archive *db.Archive, codec, ext string) string {
	cleanChannel := sanitizeFilenameToken(strings.ToLower(channel), "forsen")

	dateStr := "unknown"
	if archive != nil && !archive.StartedAt.IsZero() {
		dateStr = archive.StartedAt.UTC().Format("2006-01-02")
	}

	cleanCodec := sanitizeFilenameToken(strings.ToLower(codec), "video")
	cleanExt := sanitizeFilenameToken(strings.ToLower(ext), "mp4")

	return fmt.Sprintf("%s_%s_full_%s.%s", cleanChannel, dateStr, cleanCodec, cleanExt)
}

func sanitizeFilenameToken(raw, fallback string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_':
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return fallback
	}
	return out
}
