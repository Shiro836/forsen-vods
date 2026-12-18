package transcode

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	bundleManifestMaxBytes = 64 << 10   // 64 KiB
	bundlePlaylistMaxBytes = 16 << 20   // 16 MiB
	bundleInitMaxBytes     = 4 << 20    // 4 MiB
	bundleSegmentMaxBytes  = 128 << 20  // 128 MiB
	bundleSpriteMaxBytes   = 16 << 20   // 16 MiB
	bundleVTTMaxBytes      = 8 << 20    // 8 MiB
	bundleUploadWorkers    = 8
	bundleCleanupTimeout   = 30 * time.Second
)

var (
	reAV1SegFile   = regexp.MustCompile(`^seg_[0-9]{6}\.m4s$`)
	reSpriteFile   = regexp.MustCompile(`^sprite_[0-9]{3}\.webp$`)
	ErrInvalidPack = errors.New("transcode: invalid remote AV1 bundle")
)

// BundleDB is the narrow DB contract required by ImportAV1Bundle.
// Satisfied directly by *db.Store.
type BundleDB interface {
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	UpdateArchiveThumbs(ctx context.Context, id uuid.UUID, thumbsVTTKey string) error
	PromoteAV1(ctx context.Context, params db.PromoteAV1Params) error
	MarkH264Deleted(ctx context.Context, id uuid.UUID) error
}

// BundleObjectStore is the narrow object storage contract required by ImportAV1Bundle.
// Satisfied directly by *storage.Client.
type BundleObjectStore interface {
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
	PutSegmentIndex(ctx context.Context, key string, idx *storage.SegmentIndex) error
	Head(ctx context.Context, key string) (storage.ObjectInfo, error)
	DeletePrefix(ctx context.Context, prefix string) (int, error)
}

var (
	_ BundleDB          = (*db.Store)(nil)
	_ BundleObjectStore = (*storage.Client)(nil)
)

// BundleImportResult summarizes a verified and promoted remote AV1 bundle upload.
type BundleImportResult struct {
	ArchiveID       uuid.UUID `json:"archive_id"`
	Segments        int       `json:"segments"`
	ArchivedBytes   int64     `json:"archived_bytes"`
	SourceSizeBytes int64     `json:"source_size_bytes"`
	HasSprites      bool      `json:"has_sprites"`
	ElapsedMS       int64     `json:"elapsed_ms"`
}

// BundleImporter validates, uploads, and promotes remote AV1 bundles for serv2.
type BundleImporter struct {
	cfg      config.Config
	db       BundleDB
	store    BundleObjectStore
	quota    *storage.QuotaGuard
	logger   *slog.Logger
	verifyFn func(ctx context.Context, jobDir, pkgDir string, av1Index *storage.SegmentIndex, w, h int, expectedDurMS int64) error
}

// NewBundleImporter constructs a BundleImporter wired to serv2's DB, MinIO, and scratch quota.
func NewBundleImporter(cfg config.Config, dbStore BundleDB, objStore BundleObjectStore, quota *storage.QuotaGuard, logger *slog.Logger) *BundleImporter {
	if logger == nil {
		logger = slog.Default()
	}
	w := &Worker{cfg: cfg, logger: logger}
	return &BundleImporter{
		cfg:      cfg,
		db:       dbStore,
		store:    objStore,
		quota:    quota,
		logger:   logger.With("component", "remote_import"),
		verifyFn: w.verifyPackagedCMAF,
	}
}

// ImportAV1Bundle consumes an uncompressed .tar stream uploaded by a remote worker,
// strictly allowlists paths and sizes, uploads segments concurrently to MinIO,
// independently rebuilds segments.json from playlist.m3u8 and uploaded byte counts,
// runs the mandatory ffprobe gate on init.mp4 + first/last segment, and atomically
// promotes the archive to AV1.
func (b *BundleImporter) ImportAV1Bundle(ctx context.Context, archiveID uuid.UUID, r io.Reader) (*BundleImportResult, error) {
	start := time.Now()
	if archiveID == uuid.Nil {
		return nil, fmt.Errorf("%w: archive_id is required", ErrInvalidPack)
	}
	archive, err := b.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("transcode: load archive %s: %w", archiveID, err)
	}
	if archive.Status == db.StatusRecording {
		return nil, fmt.Errorf("%w: archive %s is currently recording", ErrInvalidPack, archiveID)
	}
	if archive.ActiveCodec == db.CodecAV1 && archive.Status == db.StatusReady {
		return nil, fmt.Errorf("%w: archive %s is already promoted to AV1", ErrInvalidPack, archiveID)
	}

	var verifyBaseDir string
	if b.quota != nil {
		if err := b.quota.RequireFree(b.cfg.TmpMinFreeGiB); err != nil {
			return nil, fmt.Errorf("transcode: scratch quota check: %w", err)
		}
		verifyBaseDir, err = b.quota.EnsureDir(filepath.Join("transcode", "remote_verify_"+archiveID.String()))
		if err != nil {
			return nil, fmt.Errorf("transcode: create verify dir: %w", err)
		}
	} else {
		verifyBaseDir, err = os.MkdirTemp("", "forsen-remote-verify-*")
		if err != nil {
			return nil, fmt.Errorf("transcode: create temp verify dir: %w", err)
		}
	}
	defer func() { _ = os.RemoveAll(verifyBaseDir) }()

	pkgDir := filepath.Join(verifyBaseDir, "pkg")
	if err := os.MkdirAll(pkgDir, 0o750); err != nil {
		return nil, fmt.Errorf("transcode: create pkg verify dir: %w", err)
	}

	av1Prefix := fmt.Sprintf("archives/%s/av1/", archiveID)
	thumbsPrefix := fmt.Sprintf("archives/%s/thumbs/", archiveID)

	if _, delErr := b.store.DeletePrefix(ctx, av1Prefix); delErr != nil && !storage.IsNotFound(delErr) {
		b.logger.Warn("failed to clean stale av1 prefix before remote import", "archive_id", archiveID, "err", delErr)
	}

	promoted := false
	uploadedAny := false
	uploadedThumbs := false
	defer func() {
		if promoted || !uploadedAny {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), bundleCleanupTimeout)
		defer cancel()
		if _, delErr := b.store.DeletePrefix(cleanCtx, av1Prefix); delErr != nil && !storage.IsNotFound(delErr) {
			b.logger.Warn("failed to clean partial av1 prefix after failed remote import", "archive_id", archiveID, "err", delErr)
		}
		if uploadedThumbs {
			if _, delErr := b.store.DeletePrefix(cleanCtx, thumbsPrefix); delErr != nil && !storage.IsNotFound(delErr) {
				b.logger.Warn("failed to clean partial thumbs prefix after failed remote import", "archive_id", archiveID, "err", delErr)
			}
		}
	}()

	type uploadItem struct {
		key         string
		data        []byte
		contentType string
	}

	upCtx, cancelUp := context.WithCancel(ctx)
	defer cancelUp()

	upCh := make(chan uploadItem, bundleUploadWorkers*2)
	var (
		upWG    sync.WaitGroup
		errOnce sync.Once
		upErr   error
	)
	recordUpErr := func(e error) {
		errOnce.Do(func() {
			upErr = e
			cancelUp()
		})
	}
	for range bundleUploadWorkers {
		upWG.Add(1)
		go func() {
			defer upWG.Done()
			for item := range upCh {
				if upCtx.Err() != nil {
					return
				}
				if err := b.store.PutBytes(upCtx, item.key, item.data, item.contentType, ""); err != nil {
					recordUpErr(fmt.Errorf("upload %q: %w", item.key, err))
					return
				}
			}
		}()
	}

	tr := tar.NewReader(r)
	var (
		meta          *RemoteBundleManifest
		playlistBytes []byte
		initBytes     int64
		hasInit       bool
		hasVTT        bool
		firstSegName  string
		lastSegName   string
		av1SegSizes   = make(map[string]int64)
		readErr       error
	)

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			readErr = fmt.Errorf("%w: read tar header: %v", ErrInvalidPack, err)
			break
		}
		if hdr.Typeflag != tar.TypeReg {
			readErr = fmt.Errorf("%w: non-regular tar entry %q", ErrInvalidPack, hdr.Name)
			break
		}
		cleanName, contentType, maxBytes, kind, vErr := classifyBundleEntry(hdr.Name)
		if vErr != nil {
			readErr = vErr
			break
		}
		if hdr.Size < 0 || hdr.Size > maxBytes {
			readErr = fmt.Errorf("%w: entry %q size %d exceeds limit %d", ErrInvalidPack, cleanName, hdr.Size, maxBytes)
			break
		}

		data := make([]byte, hdr.Size)
		if _, err := io.ReadFull(tr, data); err != nil {
			readErr = fmt.Errorf("%w: read entry %q: %v", ErrInvalidPack, cleanName, err)
			break
		}

		switch kind {
		case "manifest":
			var m RemoteBundleManifest
			if err := json.Unmarshal(data, &m); err != nil {
				readErr = fmt.Errorf("%w: parse manifest.json: %v", ErrInvalidPack, err)
				break
			}
			if strings.TrimSpace(m.ArchiveID) != archiveID.String() {
				readErr = fmt.Errorf("%w: manifest archive_id %q does not match %s", ErrInvalidPack, m.ArchiveID, archiveID)
				break
			}
			meta = &m
		case "av1_segments_json":
			// Intentionally ignored: serv2 rebuilds segments.json from playlist.m3u8 + actual uploaded sizes.
			continue
		case "av1_playlist":
			playlistBytes = bytes.Clone(data)
			uploadedAny = true
			if !enqueueUpload(upCtx, upCh, uploadItem{key: av1Prefix + "playlist.m3u8", data: data, contentType: contentType}) {
				readErr = upCtx.Err()
			}
		case "av1_init":
			hasInit = true
			initBytes = int64(len(data))
			if err := os.WriteFile(filepath.Join(pkgDir, "init.mp4"), data, 0o600); err != nil {
				readErr = fmt.Errorf("write verify init.mp4: %w", err)
				break
			}
			uploadedAny = true
			if !enqueueUpload(upCtx, upCh, uploadItem{key: av1Prefix + "init.mp4", data: data, contentType: contentType}) {
				readErr = upCtx.Err()
			}
		case "av1_seg":
			base := path.Base(cleanName)
			av1SegSizes[base] = int64(len(data))
			if firstSegName == "" || base < firstSegName {
				if firstSegName != "" && firstSegName != lastSegName {
					_ = os.Remove(filepath.Join(pkgDir, firstSegName))
				}
				firstSegName = base
				if err := os.WriteFile(filepath.Join(pkgDir, base), data, 0o600); err != nil {
					readErr = fmt.Errorf("write verify first segment: %w", err)
					break
				}
			}
			if lastSegName == "" || base > lastSegName {
				if lastSegName != "" && lastSegName != firstSegName {
					_ = os.Remove(filepath.Join(pkgDir, lastSegName))
				}
				lastSegName = base
				if base != firstSegName {
					if err := os.WriteFile(filepath.Join(pkgDir, base), data, 0o600); err != nil {
						readErr = fmt.Errorf("write verify last segment: %w", err)
						break
					}
				}
			}
			uploadedAny = true
			if !enqueueUpload(upCtx, upCh, uploadItem{key: av1Prefix + base, data: data, contentType: contentType}) {
				readErr = upCtx.Err()
			}
		case "thumb":
			base := path.Base(cleanName)
			if base == "thumbs.vtt" {
				hasVTT = true
			}
			uploadedAny = true
			uploadedThumbs = true
			if !enqueueUpload(upCtx, upCh, uploadItem{key: thumbsPrefix + base, data: data, contentType: contentType}) {
				readErr = upCtx.Err()
			}
		}
		if readErr != nil {
			break
		}
	}

	close(upCh)
	upWG.Wait()

	if readErr != nil {
		return nil, readErr
	}
	if upErr != nil {
		return nil, upErr
	}
	if !hasInit || len(playlistBytes) == 0 || len(av1SegSizes) == 0 {
		return nil, fmt.Errorf("%w: bundle missing required init.mp4, playlist.m3u8, or segments", ErrInvalidPack)
	}

	fps := archive.FPS
	if fps <= 0 {
		fps = 60.0
	}
	av1Index, err := ParsePackagedPlaylist(playlistBytes, archiveID.String(), archive.Width, archive.Height, fps, func(filename string) (int64, error) {
		sz, ok := av1SegSizes[filename]
		if !ok {
			return 0, fmt.Errorf("playlist references missing segment %q", filename)
		}
		return sz, nil
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPack, err)
	}
	if len(av1Index.Segments) != len(av1SegSizes) {
		return nil, fmt.Errorf("%w: uploaded %d segment(s) but playlist references %d", ErrInvalidPack, len(av1SegSizes), len(av1Index.Segments))
	}

	expectedDurMS := archive.DurationMS
	if expectedDurMS <= 0 && meta != nil {
		expectedDurMS = meta.DurationMS
	}
	if err := b.verifyFn(ctx, verifyBaseDir, pkgDir, av1Index, archive.Width, archive.Height, expectedDurMS); err != nil {
		return nil, fmt.Errorf("transcode: mandatory AV1 verification gate failed: %w", err)
	}

	playlistKey := av1Prefix + "playlist.m3u8"
	segIndexKey := av1Prefix + "segments.json"
	if err := b.store.PutSegmentIndex(ctx, segIndexKey, av1Index); err != nil {
		return nil, fmt.Errorf("transcode: upload av1 segments.json: %w", err)
	}
	if _, err := b.store.Head(ctx, playlistKey); err != nil {
		return nil, fmt.Errorf("transcode: HEAD %q: %w", playlistKey, err)
	}
	segIdxInfo, err := b.store.Head(ctx, segIndexKey)
	if err != nil {
		return nil, fmt.Errorf("transcode: HEAD %q: %w", segIndexKey, err)
	}

	var segsTotal int64
	for _, seg := range av1Index.Segments {
		segsTotal += seg.Bytes
	}
	archivedBytes := initBytes + segsTotal + int64(len(playlistBytes)) + segIdxInfo.Size

	if hasVTT {
		if err := b.db.UpdateArchiveThumbs(ctx, archiveID, thumbsPrefix+"thumbs.vtt"); err != nil {
			return nil, fmt.Errorf("transcode: persist thumbs_vtt_key: %w", err)
		}
	}
	if err := b.db.PromoteAV1(ctx, db.PromoteAV1Params{
		ArchiveID:         archiveID,
		HLSAV1Key:         playlistKey,
		SegmentIndexKey:   segIndexKey,
		ArchivedSizeBytes: archivedBytes,
	}); err != nil {
		return nil, fmt.Errorf("transcode: atomic DB promotion to AV1 failed: %w", err)
	}
	promoted = true

	if archive.HLSH264Key == "" && archive.H264DeletedAt == nil {
		if err := b.db.MarkH264Deleted(ctx, archiveID); err != nil {
			b.logger.Warn("failed to mark absent H.264 deleted after remote AV1 import", "archive_id", archiveID, "err", err)
		}
	}

	var srcBytes int64
	if meta != nil {
		srcBytes = meta.SourceSizeBytes
	}
	metrics.TranscodeDurationSeconds.WithLabelValues("remote_import").Observe(time.Since(start).Seconds())
	if srcBytes > 0 {
		metrics.TranscodeBytesTotal.WithLabelValues("input_h264").Add(float64(srcBytes))
	}
	if archivedBytes > 0 {
		metrics.TranscodeBytesTotal.WithLabelValues("output_av1").Add(float64(archivedBytes))
	}
	b.logger.Info("imported and promoted remote AV1 bundle",
		"archive_id", archiveID,
		"segments", len(av1Index.Segments),
		"archived_bytes", archivedBytes,
		"source_bytes", srcBytes,
		"has_sprites", hasVTT,
		"elapsed_ms", time.Since(start).Milliseconds(),
	)

	return &BundleImportResult{
		ArchiveID:       archiveID,
		Segments:        len(av1Index.Segments),
		ArchivedBytes:   archivedBytes,
		SourceSizeBytes: srcBytes,
		HasSprites:      hasVTT,
		ElapsedMS:       time.Since(start).Milliseconds(),
	}, nil
}

func enqueueUpload[T any](ctx context.Context, ch chan<- T, item T) bool {
	select {
	case <-ctx.Done():
		return false
	case ch <- item:
		return true
	}
}

func classifyBundleEntry(rawName string) (clean, contentType string, maxBytes int64, kind string, err error) {
	if strings.Contains(rawName, `\`) || strings.HasPrefix(rawName, "/") {
		return "", "", 0, "", fmt.Errorf("%w: disallowed path %q", ErrInvalidPack, rawName)
	}
	clean = path.Clean(strings.TrimPrefix(rawName, "./"))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", "", 0, "", fmt.Errorf("%w: path traversal %q", ErrInvalidPack, rawName)
	}
	switch {
	case clean == "manifest.json":
		return clean, "application/json", bundleManifestMaxBytes, "manifest", nil
	case clean == "av1/init.mp4":
		return clean, "video/mp4", bundleInitMaxBytes, "av1_init", nil
	case clean == "av1/playlist.m3u8":
		return clean, "application/vnd.apple.mpegurl", bundlePlaylistMaxBytes, "av1_playlist", nil
	case clean == "av1/segments.json":
		return clean, "application/json", bundlePlaylistMaxBytes, "av1_segments_json", nil
	case strings.HasPrefix(clean, "av1/") && reAV1SegFile.MatchString(strings.TrimPrefix(clean, "av1/")):
		return clean, "video/iso.segment", bundleSegmentMaxBytes, "av1_seg", nil
	case clean == "thumbs/thumbs.vtt":
		return clean, "text/vtt; charset=utf-8", bundleVTTMaxBytes, "thumb", nil
	case clean == "thumbs/poster.webp":
		return clean, "image/webp", bundleSpriteMaxBytes, "thumb", nil
	case strings.HasPrefix(clean, "thumbs/") && reSpriteFile.MatchString(strings.TrimPrefix(clean, "thumbs/")):
		return clean, "image/webp", bundleSpriteMaxBytes, "thumb", nil
	default:
		return "", "", 0, "", fmt.Errorf("%w: unexpected bundle entry %q", ErrInvalidPack, rawName)
	}
}
