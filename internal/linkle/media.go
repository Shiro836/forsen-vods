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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	// ClueStoragePrefix is the mandatory MinIO key prefix for all opaque cached clue derivatives.
	ClueStoragePrefix = "linkle/clues/"

	defaultAssetTokenTTL      = 15 * time.Minute
	defaultMediaExtractTimeout = 45 * time.Second
	mediaDownloadConcurrency  = 4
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

func (g *singleflightGroup[T]) Do(ctx context.Context, key string, fn func() (T, error)) (T, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall[T])
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		}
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

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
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

func (s *MediaClueService) loadArchiveSegmentIndex(ctx context.Context, archive *db.Archive) (*mediautil.SegmentIndex, error) {
	if archive == nil {
		return nil, fmt.Errorf("linkle: archive is nil")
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

// extractFrame1080pJPEG stages only the 1-2 overlapping HLS segments onto local tmpfs
// and extracts a single native-resolution (1920x1080) JPEG frame without any loopback server.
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
	// Stage at most 2 contiguous segments (e.g. when offset lands near a segment boundary).
	if lastIdx > firstIdx+1 {
		lastIdx = firstIdx + 1
	}

	workDir, err := s.ensureWorkDir("frame-" + uuid.NewString())
	if err != nil {
		return nil, 0, 0, err
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	segs := segIdx.Segments[firstIdx : lastIdx+1]
	playlistPath, err := s.stageLocalPlaylist(ctx, workDir, segIdx, segs)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("linkle: stage frame playlist: %w", err)
	}

	relMS := max(int64(0), offsetMS-segs[0].StartMS)
	outJPG := filepath.Join(workDir, "frame.jpg")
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
