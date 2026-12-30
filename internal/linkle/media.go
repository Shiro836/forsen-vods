package linkle

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	// ClueStoragePrefix is the mandatory MinIO key prefix for all opaque cached clue derivatives.
	ClueStoragePrefix = "linkle/clues/"

	defaultAssetTokenTTL       = 15 * time.Minute
	defaultMediaExtractTimeout = 45 * time.Second
	mediaDownloadConcurrency   = 4

	segIndexCacheMaxEntries   = 128
	segIndexCacheTTL          = 10 * time.Minute
	frameByteCacheMaxEntries  = 32
	frameByteCacheTTL         = 10 * time.Minute
	keyframeSnapMaxDistanceMS = 2200
)

// MediaObjectStore is the narrow consumer-side MinIO storage contract required by MediaClueService.
type MediaObjectStore interface {
	GetBytes(ctx context.Context, key string) ([]byte, error)
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
	PutFile(ctx context.Context, key, filePath, contentType string) (int64, error)
	DownloadToFile(ctx context.Context, key, dstPath string) (int64, error)
	Exists(ctx context.Context, key string) (bool, error)
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
}

var _ MediaObjectStore = (*storage.Client)(nil)

type assetTokenPayload struct {
	Key string `json:"k"`
	CT  string `json:"ct,omitempty"`
	Exp int64  `json:"exp"`
}

func isValidClueStorageKey(key string) bool {
	if !strings.HasPrefix(key, ClueStoragePrefix) {
		return false
	}
	if len(key) <= len(ClueStoragePrefix) {
		return false
	}
	if strings.Contains(key, "..") || strings.ContainsRune(key, '\\') || strings.ContainsRune(key, 0) {
		return false
	}
	return true
}

// ClueAssetKey computes an opaque content-addressed MinIO storage key under linkle/clues/<2hex>/<hmac64>.<ext>.
// Because it uses HMAC-SHA256 with the server secret, keys leak zero archive IDs, YouTube IDs, or offsets.
func ClueAssetKey(secret []byte, namespace, discriminator, ext string) string {
	ext = strings.TrimLeft(strings.ToLower(strings.TrimSpace(ext)), ".")
	if ext == "" {
		ext = "jpg"
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(namespace))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write([]byte(discriminator))
	digest := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("%s%s/%s.%s", ClueStoragePrefix, digest[:2], digest, ext)
}

// SignAssetToken issues an HMAC-SHA256 signed token granting short-lived access to a
// private MinIO object strictly under linkle/clues/.
func SignAssetToken(secret []byte, storageKey, contentType string, ttl time.Duration) (string, error) {
	if len(secret) == 0 {
		return "", fmt.Errorf("linkle: asset signing secret is empty")
	}
	if !isValidClueStorageKey(storageKey) {
		return "", fmt.Errorf("%w: storage key must reside under %s", ErrInvalidAssetToken, ClueStoragePrefix)
	}
	if ttl <= 0 {
		ttl = defaultAssetTokenTTL
	}
	payload := assetTokenPayload{
		Key: storageKey,
		CT:  strings.TrimSpace(contentType),
		Exp: time.Now().UTC().Add(ttl).Unix(),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("linkle: marshal asset token payload: %w", err)
	}
	enc := base64.RawURLEncoding.EncodeToString(raw)
	sig := computeTokenMAC(secret, enc)
	return enc + "." + sig, nil
}

// VerifyAssetToken validates an HMAC-SHA256 asset token, enforcing signature integrity,
// expiration, and strict linkle/clues/ prefix confinement.
func VerifyAssetToken(secret []byte, token string, now time.Time) (storageKey, contentType string, err error) {
	if len(secret) == 0 || strings.TrimSpace(token) == "" {
		return "", "", ErrInvalidAssetToken
	}
	enc, sig, ok := strings.Cut(token, ".")
	if !ok || enc == "" || sig == "" {
		return "", "", ErrInvalidAssetToken
	}
	expectedSig := computeTokenMAC(secret, enc)
	if !hmac.Equal([]byte(sig), []byte(expectedSig)) {
		return "", "", ErrInvalidAssetToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return "", "", ErrInvalidAssetToken
	}
	var payload assetTokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", "", ErrInvalidAssetToken
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if payload.Exp <= 0 || now.UTC().Unix() > payload.Exp {
		return "", "", ErrInvalidAssetToken
	}
	if !isValidClueStorageKey(payload.Key) {
		return "", "", ErrInvalidAssetToken
	}
	return payload.Key, payload.CT, nil
}

func computeTokenMAC(secret []byte, data string) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte("linkle-asset-v1:"))
	_, _ = mac.Write([]byte(data))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// MakeAssetSigner returns an AssetSigner func that turns a private linkle/clues/ key
// into a signed `/games/asset/{token}` URL.
func MakeAssetSigner(secret []byte, ttl time.Duration) AssetSigner {
	return func(storageKey, contentType string) string {
		if strings.TrimSpace(storageKey) == "" {
			return ""
		}
		tok, err := SignAssetToken(secret, storageKey, contentType, ttl)
		if err != nil {
			return ""
		}
		return "/games/asset/" + tok
	}
}

// singleflightGroup coalesces concurrent work by string key without pulling in external deps.
type singleflightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*sfCall[T]
}

type sfCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// StartOrJoin launches fn in a background goroutine if key is not already in-flight,
// returning the shared call handle and whether the call was already running.
func (g *singleflightGroup[T]) StartOrJoin(key string, fn func() (T, error)) (*sfCall[T], bool) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall[T])
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		return c, true
	}
	c := &sfCall[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				c.err = fmt.Errorf("linkle: singleflight panic for %q: %v", key, r)
			}
			close(c.done)
			g.mu.Lock()
			delete(g.calls, key)
			g.mu.Unlock()
		}()
		c.val, c.err = fn()
	}()

	return c, false
}

func (g *singleflightGroup[T]) Do(ctx context.Context, key string, fn func() (T, error)) (T, error) {
	c, _ := g.StartOrJoin(key, fn)
	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// boundedTTLCache is a small, thread-safe, bounded LRU-by-access cache with TTL expiration.
type boundedTTLCache[T any] struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	entries map[string]*cacheEntry[T]
	order   []string // oldest first
}

type cacheEntry[T any] struct {
	val       T
	expiresAt time.Time
}

func newBoundedTTLCache[T any](maxSize int, ttl time.Duration) *boundedTTLCache[T] {
	return &boundedTTLCache[T]{
		maxSize: maxSize,
		ttl:     ttl,
		entries: make(map[string]*cacheEntry[T], maxSize),
	}
}

func (c *boundedTTLCache[T]) Get(key string) (T, bool) {
	var zero T
	if c == nil || c.maxSize <= 0 {
		return zero, false
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.entries[key]
	if !ok {
		return zero, false
	}
	if !ent.expiresAt.IsZero() && now.After(ent.expiresAt) {
		delete(c.entries, key)
		c.removeOrderLocked(key)
		return zero, false
	}
	c.touchOrderLocked(key)
	return ent.val, true
}

func (c *boundedTTLCache[T]) Set(key string, val T) {
	if c == nil || c.maxSize <= 0 {
		return
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]*cacheEntry[T], c.maxSize)
	}
	exp := time.Time{}
	if c.ttl > 0 {
		exp = now.Add(c.ttl)
	}
	if _, exists := c.entries[key]; exists {
		c.entries[key] = &cacheEntry[T]{val: val, expiresAt: exp}
		c.touchOrderLocked(key)
		return
	}
	for len(c.order) >= c.maxSize {
		evictKey := c.order[0]
		c.order = c.order[1:]
		delete(c.entries, evictKey)
	}
	c.entries[key] = &cacheEntry[T]{val: val, expiresAt: exp}
	c.order = append(c.order, key)
}

func (c *boundedTTLCache[T]) touchOrderLocked(key string) {
	c.removeOrderLocked(key)
	c.order = append(c.order, key)
}

func (c *boundedTTLCache[T]) removeOrderLocked(key string) {
	for i, k := range c.order {
		if k == key {
			c.order = append(c.order[:i], c.order[i+1:]...)
			return
		}
	}
}

type cachedFrame struct {
	jpegBytes []byte
	width     int
	height    int
}

type mediaStorageDownloader struct {
	store MediaObjectStore
}

func (d mediaStorageDownloader) GetFile(ctx context.Context, key, dstPath string) error {
	_, err := d.store.DownloadToFile(ctx, key, dstPath)
	if err != nil {
		return fmt.Errorf("linkle: download %q: %w", key, err)
	}
	return nil
}

func isImmutableArchiveForCache(archive *db.Archive) bool {
	if archive == nil {
		return false
	}
	switch archive.Status {
	case db.StatusRecording, db.StatusImporting, db.StatusTranscoding:
		return false
	default:
		return true
	}
}

func (s *MediaClueService) loadArchiveSegmentIndex(ctx context.Context, archive *db.Archive) (*mediautil.SegmentIndex, error) {
	if archive == nil {
		return nil, fmt.Errorf("linkle: archive is nil")
	}
	cacheable := isImmutableArchiveForCache(archive) && s.segIdxCache != nil
	cacheKey := fmt.Sprintf("%s:%s:%s:%s", archive.ID.String(), archive.ActiveCodec, archive.HLSAV1Key, archive.SegmentIndexKey)
	if cacheable {
		if cached, ok := s.segIdxCache.Get(cacheKey); ok && cached != nil && len(cached.Segments) > 0 {
			return cached, nil
		}
	}

	candidates := make([]string, 0, 3)
	av1Key := fmt.Sprintf("archives/%s/av1/segments.json", archive.ID.String())
	h264Key := fmt.Sprintf("archives/%s/h264/segments.json", archive.ID.String())
	if archive.ActiveCodec == db.CodecAV1 || archive.HLSAV1Key != "" {
		candidates = append(candidates, av1Key)
	}
	if strings.TrimSpace(archive.SegmentIndexKey) != "" {
		candidates = append(candidates, strings.TrimSpace(archive.SegmentIndexKey))
	}
	candidates = append(candidates, av1Key, h264Key)

	seen := make(map[string]struct{}, len(candidates))
	var lastErr error
	for _, key := range candidates {
		if key == "" {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		idx, err := s.storage.GetSegmentIndex(ctx, key)
		if err == nil && idx != nil && len(idx.Segments) > 0 {
			if cacheable {
				s.segIdxCache.Set(cacheKey, idx)
			}
			return idx, nil
		}
		if err != nil {
			lastErr = err
		}
	}
	if lastErr != nil {
		return nil, fmt.Errorf("linkle: load segment index for archive %s: %w", archive.ID, lastErr)
	}
	return nil, fmt.Errorf("linkle: archive %s has no indexed media segments", archive.ID)
}

func (s *MediaClueService) ensureWorkDir(name string) (string, error) {
	if s.quota != nil {
		if err := s.quota.RequireFree(s.tmpMinFreeGiB); err != nil {
			return "", fmt.Errorf("linkle: scratch quota check failed: %w", err)
		}
		return s.quota.EnsureDir(filepath.Join("linkle", name))
	}
	base := s.tmpDir
	if strings.TrimSpace(base) == "" {
		base = filepath.Join(os.TempDir(), "forsen-vods")
	}
	dir := filepath.Join(base, "linkle", name)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("linkle: create scratch dir %q: %w", dir, err)
	}
	return dir, nil
}

func (s *MediaClueService) stageLocalPlaylist(
	ctx context.Context,
	workDir string,
	segIdx *mediautil.SegmentIndex,
	segs []mediautil.SegmentEntry,
) (string, error) {
	isFMP4 := strings.EqualFold(segIdx.Container, "fmp4")
	ext := ".ts"
	if isFMP4 {
		ext = ".m4s"
	}

	tasks := make([]mediautil.DownloadTask, 0, len(segs)+1)
	if isFMP4 {
		if strings.TrimSpace(segIdx.InitKey) == "" {
			return "", fmt.Errorf("linkle: fmp4 segment index missing init_key")
		}
		tasks = append(tasks, mediautil.DownloadTask{
			Key:     segIdx.InitKey,
			DstPath: filepath.Join(workDir, "init.mp4"),
		})
	}

	playlistSegs := make([]mediautil.PlaylistSegment, len(segs))
	for i, seg := range segs {
		name := fmt.Sprintf("seg_%06d%s", i, ext)
		tasks = append(tasks, mediautil.DownloadTask{
			Key:     seg.Key,
			DstPath: filepath.Join(workDir, name),
		})
		playlistSegs[i] = mediautil.PlaylistSegment{
			DurationSec:   float64(seg.DurationMS) / 1000.0,
			LocalName:     name,
			Discontinuity: seg.Discontinuity,
		}
	}

	if err := mediautil.DownloadFiles(ctx, mediaStorageDownloader{store: s.storage}, tasks, mediaDownloadConcurrency); err != nil {
		return "", err
	}

	playlistPath := filepath.Join(workDir, "playlist.m3u8")
	if err := mediautil.WriteLocalHLSPlaylist(playlistPath, isFMP4, playlistSegs); err != nil {
		return "", err
	}
	return playlistPath, nil
}

// extractFrameCached returns a 1080p JPEG for (archiveID, offsetMS), hitting the bounded
// in-memory byte cache first and deduplicating concurrent extractions via frameExtractSF
// so Vision prewarm, programmatic fast-path, and crop rendering never invoke FFmpeg twice.
func (s *MediaClueService) extractFrameCached(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (cachedFrame, error) {
	cacheKey := fmt.Sprintf("%s:%d", archiveID.String(), offsetMS)
	if s.frameCache != nil {
		if cf, ok := s.frameCache.Get(cacheKey); ok && len(cf.jpegBytes) > 0 {
			return cf, nil
		}
	}
	return s.frameExtractSF.Do(ctx, cacheKey, func() (cachedFrame, error) {
		if s.frameCache != nil {
			if cf, ok := s.frameCache.Get(cacheKey); ok && len(cf.jpegBytes) > 0 {
				return cf, nil
			}
		}
		sfCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.extractTimeout)
		defer cancel()

		archive, err := s.store.GetArchiveByID(sfCtx, archiveID)
		if err != nil {
			return cachedFrame{}, fmt.Errorf("linkle: get archive %s: %w", archiveID, err)
		}
		start := time.Now()
		data, w, h, err := s.extractFrame1080pJPEG(sfCtx, archive, offsetMS)
		if err != nil {
			return cachedFrame{}, err
		}
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("frame_extract").Observe(time.Since(start).Seconds())
		cf := cachedFrame{jpegBytes: data, width: w, height: h}
		if s.frameCache != nil && len(data) > 0 {
			s.frameCache.Set(cacheKey, cf)
		}
		return cf, nil
	})
}

// extractFrame1080pJPEG stages the minimal overlapping HLS segment(s) onto local tmpfs
// and extracts a single native-resolution (1920x1080) JPEG frame.
//
// Fast path: when the nearest segment boundary keyframe sits within 2.2s of offsetMS
// (true for standard 4s AV1 CMAF and 2s H.264 segments, strictly inside LinkSafeOffsets'
// 3s safety padding), we stage ONLY that single segment and decode its leading IDR frame
// with `-skip_frame nokey` (~175ms vs ~440-700ms for full-GOP software AV1 decode).
// Both Vision and Programmatic share this exact deterministic extraction so bounding
// boxes always match the cropped image pixel-for-pixel.
func (s *MediaClueService) extractFrame1080pJPEG(ctx context.Context, archive *db.Archive, offsetMS int64) ([]byte, int, int, error) {
	if s.frameExtractor != nil {
		return s.frameExtractor(ctx, archive.ID, offsetMS)
	}
	segIdx, err := s.loadArchiveSegmentIndex(ctx, archive)
	if err != nil {
		return nil, 0, 0, err
	}
	totalDur := segIdx.TotalDurationMS
	if totalDur <= 0 {
		totalDur = segIdx.Segments[len(segIdx.Segments)-1].EndMS()
	}
	if offsetMS < 0 {
		offsetMS = 0
	}
	if totalDur > 1000 && offsetMS >= totalDur {
		offsetMS = totalDur - 1000
	}

	firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(offsetMS, offsetMS+1000)
	if !ok {
		firstIdx = len(segIdx.Segments) - 1
		lastIdx = firstIdx
	}
	if lastIdx > firstIdx+1 {
		lastIdx = firstIdx + 1
	}

	workDir, err := s.ensureWorkDir("frame-" + uuid.NewString())
	if err != nil {
		return nil, 0, 0, err
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	outJPG := filepath.Join(workDir, "frame.jpg")
	isFMP4 := strings.EqualFold(segIdx.Container, "fmp4")

	// Choose nearest segment leading keyframe (distance <= 2.2s) for fast single-frame decode.
	bestSegIdx := firstIdx
	distFirst := absInt64(offsetMS - segIdx.Segments[firstIdx].StartMS)
	bestDist := distFirst
	if firstIdx+1 < len(segIdx.Segments) {
		distNext := absInt64(segIdx.Segments[firstIdx+1].StartMS - offsetMS)
		if distNext < bestDist {
			bestSegIdx = firstIdx + 1
			bestDist = distNext
		}
	}

	extracted := false
	if bestDist <= keyframeSnapMaxDistanceMS {
		if fastErr := s.extractSingleSegmentKeyframe(ctx, workDir, segIdx, segIdx.Segments[bestSegIdx], isFMP4, outJPG); fastErr == nil {
			if st, statErr := os.Stat(outJPG); statErr == nil && st.Size() > 0 {
				extracted = true
			}
		}
	}

	if !extracted {
		// Exact playlist fallback when segment exceeds keyframeSnapMaxDistanceMS or has no leading IDR.
		segs := segIdx.Segments[firstIdx : lastIdx+1]
		playlistPath, err := s.stageLocalPlaylist(ctx, workDir, segIdx, segs)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("linkle: stage frame playlist: %w", err)
		}
		relMS := max(int64(0), offsetMS-segs[0].StartMS)
		args := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-allowed_extensions", "ALL",
			"-i", playlistPath,
			"-ss", mediautil.FormatSecondsArg(relMS),
			"-frames:v", "1",
			"-an", "-sn", "-dn",
			"-q:v", "3",
			"-update", "1",
			outJPG,
		}
		if err := mediautil.RunFFmpeg(ctx, s.ffmpegBin, args); err != nil {
			return nil, 0, 0, fmt.Errorf("linkle: extract native 1080p frame: %w", err)
		}
	}

	data, err := os.ReadFile(outJPG)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("linkle: read extracted frame: %w", err)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return nil, 0, 0, fmt.Errorf("linkle: decode extracted frame config: %w", err)
	}
	return data, cfg.Width, cfg.Height, nil
}

func (s *MediaClueService) extractSingleSegmentKeyframe(
	ctx context.Context,
	workDir string,
	segIdx *mediautil.SegmentIndex,
	seg mediautil.SegmentEntry,
	isFMP4 bool,
	outJPG string,
) error {
	var inputPath string
	if isFMP4 {
		if strings.TrimSpace(segIdx.InitKey) == "" {
			return fmt.Errorf("linkle: fmp4 segment index missing init_key")
		}
		initPath := filepath.Join(workDir, "fast_init.mp4")
		segPath := filepath.Join(workDir, "fast_seg.m4s")
		tasks := []mediautil.DownloadTask{
			{Key: segIdx.InitKey, DstPath: initPath},
			{Key: seg.Key, DstPath: segPath},
		}
		if err := mediautil.DownloadFiles(ctx, mediaStorageDownloader{store: s.storage}, tasks, 2); err != nil {
			return err
		}
		inputPath = filepath.Join(workDir, "fast_clip.mp4")
		if err := concatTwoFiles(initPath, segPath, inputPath); err != nil {
			return err
		}
	} else {
		inputPath = filepath.Join(workDir, "fast_seg.ts")
		if _, err := s.storage.DownloadToFile(ctx, seg.Key, inputPath); err != nil {
			return err
		}
	}

	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-skip_frame", "nokey",
		"-i", inputPath,
		"-frames:v", "1",
		"-an", "-sn", "-dn",
		"-q:v", "3",
		"-update", "1",
		outJPG,
	}
	return mediautil.RunFFmpeg(ctx, s.ffmpegBin, args)
}

func concatTwoFiles(firstPath, secondPath, dstPath string) error {
	out, err := os.Create(dstPath)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()

	for _, p := range []string{firstPath, secondPath} {
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, in)
		closeErr := in.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return out.Close()
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// extractAudioSliceM4A stages the overlapping HLS segments onto tmpfs and losslessly
// stream-copies the AAC audio track into a faststart .m4a clip.
func (s *MediaClueService) extractAudioSliceM4A(ctx context.Context, archive *db.Archive, startMS, durationMS int64) ([]byte, error) {
	if s.audioExtractor != nil {
		return s.audioExtractor(ctx, archive.ID, startMS, durationMS)
	}
	segIdx, err := s.loadArchiveSegmentIndex(ctx, archive)
	if err != nil {
		return nil, err
	}
	if startMS < 0 {
		startMS = 0
	}
	if durationMS <= 0 {
		durationMS = 10_000
	}
	endMS := startMS + durationMS

	firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(startMS, endMS)
	if !ok {
		return nil, fmt.Errorf("linkle: audio slice [%d, %d) outside archive %s segment range", startMS, endMS, archive.ID)
	}

	workDir, err := s.ensureWorkDir("audio-" + uuid.NewString())
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	segs := segIdx.Segments[firstIdx : lastIdx+1]
	playlistPath, err := s.stageLocalPlaylist(ctx, workDir, segIdx, segs)
	if err != nil {
		return nil, fmt.Errorf("linkle: stage audio playlist: %w", err)
	}

	relMS := max(int64(0), startMS-segs[0].StartMS)
	outM4A := filepath.Join(workDir, "slice.m4a")
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-allowed_extensions", "ALL",
		"-i", playlistPath,
		"-ss", mediautil.FormatSecondsArg(relMS),
		"-t", mediautil.FormatSecondsArg(durationMS),
		"-vn", "-sn", "-dn",
		"-c:a", "copy",
		"-movflags", "+faststart",
		outM4A,
	}
	if err := mediautil.RunFFmpeg(ctx, s.ffmpegBin, args); err != nil {
		return nil, fmt.Errorf("linkle: extract audio slice: %w", err)
	}

	data, err := os.ReadFile(outM4A)
	if err != nil {
		return nil, fmt.Errorf("linkle: read extracted audio slice: %w", err)
	}
	if len(data) == 0 {
		return nil, errors.New("linkle: extracted audio slice is empty")
	}
	return data, nil
}
