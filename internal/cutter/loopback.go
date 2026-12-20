package cutter

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type streamStore interface {
	GetStream(ctx context.Context, key string) (io.ReadCloser, storage.ObjectInfo, error)
}

var _ streamStore = (*storage.Client)(nil)

// loopbackServer serves a bounded segment range from MinIO over 127.0.0.1 with
// a per-job random token so FFmpeg can stream HLS inputs directly without
// staging gigabytes of source segments on tmpfs. It also exposes an optional
// /verify route so ffprobe can inspect streamed H.264 outputs directly from S3.
type loopbackServer struct {
	store    streamStore
	segIdx   *mediautil.SegmentIndex
	startIdx int
	endIdx   int
	token    string

	ln  net.Listener
	srv *http.Server

	verifyMu  sync.RWMutex
	verifyKey string

	closeOnce sync.Once
	closeErr  error
}

func newLoopbackServer(store streamStore, segIdx *mediautil.SegmentIndex, startIdx, endIdx int) (*loopbackServer, error) {
	if store == nil {
		return nil, errors.New("cutter: loopback store is required")
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return nil, errors.New("cutter: loopback segment index is empty")
	}
	if startIdx < 0 || endIdx < startIdx || endIdx >= len(segIdx.Segments) {
		return nil, fmt.Errorf("cutter: invalid loopback segment range [%d, %d] for %d segments",
			startIdx, endIdx, len(segIdx.Segments))
	}

	var rawToken [16]byte
	if _, err := rand.Read(rawToken[:]); err != nil {
		return nil, fmt.Errorf("cutter: generate loopback token: %w", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("cutter: listen loopback: %w", err)
	}

	l := &loopbackServer{
		store:    store,
		segIdx:   segIdx,
		startIdx: startIdx,
		endIdx:   endIdx,
		token:    hex.EncodeToString(rawToken[:]),
		ln:       ln,
	}
	l.srv = &http.Server{
		Handler:           http.HandlerFunc(l.serveHTTP),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		_ = l.srv.Serve(ln)
	}()

	return l, nil
}

func (l *loopbackServer) BaseURL() string {
	return fmt.Sprintf("http://%s/%s", l.ln.Addr().String(), l.token)
}

func (l *loopbackServer) SetVerifyKey(key string) {
	l.verifyMu.Lock()
	l.verifyKey = strings.TrimSpace(key)
	l.verifyMu.Unlock()
}

func (l *loopbackServer) VerifyURL() string {
	return l.BaseURL() + "/verify"
}

// WritePlaylist writes a local VOD HLS playlist (cut.m3u8) referencing segments
// [startIdx..endIdx] via this loopback HTTP server.
func (l *loopbackServer) WritePlaylist(playlistPath string) error {
	return l.WriteRangePlaylist(playlistPath, l.startIdx, l.endIdx)
}

// WriteRangePlaylist writes a local VOD HLS playlist referencing a contiguous
// sub-range [rangeStart..rangeEnd] within [l.startIdx..l.endIdx].
func (l *loopbackServer) WriteRangePlaylist(playlistPath string, rangeStart, rangeEnd int) error {
	if l.segIdx.Container != containerFMP4 && l.segIdx.Container != containerMPEGTS {
		return fmt.Errorf("cutter: unsupported container %q for loopback playlist", l.segIdx.Container)
	}
	if l.segIdx.Container == containerFMP4 && strings.TrimSpace(l.segIdx.InitKey) == "" {
		return errors.New("cutter: fmp4 loopback playlist requires init_key")
	}
	if rangeStart < l.startIdx || rangeEnd < rangeStart || rangeEnd > l.endIdx {
		return fmt.Errorf("cutter: range [%d, %d] outside loopback bounds [%d, %d]",
			rangeStart, rangeEnd, l.startIdx, l.endIdx)
	}

	maxDurMS := int64(0)
	for i := rangeStart; i <= rangeEnd; i++ {
		if d := l.segIdx.Segments[i].DurationMS; d > maxDurMS {
			maxDurMS = d
		}
	}
	targetDur := int(math.Ceil(float64(maxDurMS) / 1000.0))
	if targetDur < 1 {
		targetDur = 1
	}

	baseURL := l.BaseURL()
	segCount := rangeEnd - rangeStart + 1

	var b strings.Builder
	b.Grow(256 + segCount*96)

	b.WriteString("#EXTM3U\n")
	if l.segIdx.Container == containerFMP4 {
		b.WriteString("#EXT-X-VERSION:7\n")
	} else {
		b.WriteString("#EXT-X-VERSION:3\n")
	}
	fmt.Fprintf(&b, "#EXT-X-TARGETDURATION:%d\n", targetDur)
	b.WriteString("#EXT-X-MEDIA-SEQUENCE:0\n")
	b.WriteString("#EXT-X-PLAYLIST-TYPE:VOD\n")

	segExt := ".ts"
	if l.segIdx.Container == containerFMP4 {
		segExt = ".m4s"
		fmt.Fprintf(&b, "#EXT-X-MAP:URI=%q\n", baseURL+"/init.mp4")
	}

	for i := rangeStart; i <= rangeEnd; i++ {
		seg := l.segIdx.Segments[i]
		if seg.Discontinuity && i > rangeStart {
			b.WriteString("#EXT-X-DISCONTINUITY\n")
		}
		durSec := float64(seg.DurationMS) / 1000.0
		if durSec <= 0 {
			durSec = 2.0
		}
		fmt.Fprintf(&b, "#EXTINF:%.3f,\n%s/seg/%d%s\n", durSec, baseURL, i, segExt)
	}
	b.WriteString("#EXT-X-ENDLIST\n")

	if err := os.WriteFile(playlistPath, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("cutter: write loopback playlist %q: %w", playlistPath, err)
	}
	return nil
}

func (l *loopbackServer) Close() error {
	l.closeOnce.Do(func() {
		l.closeErr = l.srv.Close()
	})
	return l.closeErr
}

func (l *loopbackServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	token, rest, ok := strings.Cut(trimmed, "/")
	if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(l.token)) != 1 {
		http.NotFound(w, r)
		return
	}

	switch {
	case rest == "init" || rest == "init.mp4":
		if l.segIdx.Container != containerFMP4 || strings.TrimSpace(l.segIdx.InitKey) == "" {
			http.NotFound(w, r)
			return
		}
		l.streamObject(w, r, l.segIdx.InitKey)

	case rest == "verify":
		l.verifyMu.RLock()
		key := l.verifyKey
		l.verifyMu.RUnlock()
		if key == "" {
			http.NotFound(w, r)
			return
		}
		l.streamObject(w, r, key)

	case strings.HasPrefix(rest, "seg/"):
		idxStr := strings.TrimPrefix(rest, "seg/")
		if idxStr == "" || strings.Contains(idxStr, "/") {
			http.NotFound(w, r)
			return
		}
		idxStr = strings.TrimSuffix(strings.TrimSuffix(idxStr, ".m4s"), ".ts")
		idx, err := strconv.Atoi(idxStr)
		if err != nil || idx < l.startIdx || idx > l.endIdx {
			http.NotFound(w, r)
			return
		}
		l.streamObject(w, r, l.segIdx.Segments[idx].Key)

	default:
		http.NotFound(w, r)
	}
}

func (l *loopbackServer) streamObject(w http.ResponseWriter, r *http.Request, key string) {
	rc, info, err := l.store.GetStream(r.Context(), key)
	if err != nil {
		if storage.IsNotFound(err) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "upstream storage error", http.StatusBadGateway)
		return
	}
	defer rc.Close()

	ct := info.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	if info.Size >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	// Client disconnect (e.g. ffprobe closing early after reading moov) is expected.
	_, _ = io.Copy(w, rc)
}
