package links

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type unavailableFallbackCapture struct {
	ThumbnailKey   string
	YouTubeID      string
	FullTitle      string
	ChannelName    string
	NotYouTubePage bool
}

type unavailableFallbackFunc func(ctx context.Context, offsetMS int64, tabTitleHint string) (unavailableFallbackCapture, error)

type storageFileDownloader struct {
	c ExtractorObjectStore
}

func (d storageFileDownloader) GetFile(ctx context.Context, key, dstPath string) error {
	_, err := d.c.DownloadToFile(ctx, key, dstPath)
	if err != nil {
		return fmt.Errorf("download %q: %w", key, err)
	}
	return nil
}

func (e *Extractor) captureFrameFromIndex(
	ctx context.Context,
	archiveID uuid.UUID,
	segIdx *mediautil.SegmentIndex,
	offsetMS int64,
	tabTitleHint string,
	extractMetadata bool,
) (unavailableFallbackCapture, error) {
	if e.storage == nil && e.downloader == nil {
		return unavailableFallbackCapture{}, fmt.Errorf("%w: storage client is nil", ErrMissingDependency)
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return unavailableFallbackCapture{}, fmt.Errorf("%w: archive %s has no indexed segments", ErrEmptySegmentIndex, archiveID)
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

	firstIdx, _, ok := segIdx.FindOverlappingRange(offsetMS, offsetMS+1000)
	if !ok {
		firstIdx = len(segIdx.Segments) - 1
	}

	if e.quota != nil {
		if err := e.quota.RequireFree(e.cfg.TmpMinFreeGiB); err != nil {
			return unavailableFallbackCapture{}, fmt.Errorf("links: scratch quota check failed: %w", err)
		}
	}

	thumbID := uuid.New()
	workDir, err := e.ensureWorkDir(filepath.Join("links", "thumb-"+thumbID.String()))
	if err != nil {
		return unavailableFallbackCapture{}, err
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	seg := segIdx.Segments[firstIdx]
	playlistPath, err := e.prepareLocalPlaylist(ctx, workDir, segIdx, []mediautil.SegmentEntry{seg})
	if err != nil {
		return unavailableFallbackCapture{}, fmt.Errorf("links: prepare single-segment playlist: %w", err)
	}

	relMS := offsetMS - seg.StartMS
	if relMS < 0 {
		relMS = 0
	}
	if seg.DurationMS > 500 && relMS >= seg.DurationMS {
		relMS = seg.DurationMS - 500
	}

	ssArg := mediautil.FormatSecondsArg(relMS)
	outJPG := filepath.Join(workDir, "thumb.jpg")
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-allowed_extensions", "ALL",
		"-i", playlistPath,
		"-ss", ssArg,
		"-frames:v", "1",
		"-an", "-sn", "-dn",
		"-vf", "scale=480:270:force_original_aspect_ratio=decrease,pad=480:270:(ow-iw)/2:(oh-ih)/2,format=yuvj420p",
		"-strict", "unofficial",
		"-q:v", "3",
		"-update", "1",
		outJPG,
	}
	if err := mediautil.RunFFmpeg(ctx, e.ffmpegBin(), args); err != nil {
		return unavailableFallbackCapture{}, fmt.Errorf("links: capture frame thumbnail ffmpeg failed: %w", err)
	}

	var key string
	if e.storage != nil {
		key = fmt.Sprintf("archives/%s/links/custom_%s.jpg", archiveID.String(), thumbID.String())
		if _, err := e.storage.PutFile(ctx, key, outJPG, "image/jpeg"); err != nil {
			return unavailableFallbackCapture{}, fmt.Errorf("links: upload custom thumbnail %q: %w", key, err)
		}
	}

	res := unavailableFallbackCapture{ThumbnailKey: key}
	if !extractMetadata {
		return res, nil
	}

	// Unavailable-video metadata recovery (never runs for live YouTube videos or manual captures):
	// capture a native-resolution browser-region JPEG (x=0..1280 scaled) and read title/channel/ID
	// via Vision LLM.
	var visionFrameJPEG []byte
	if e.Vision != nil {
		visionJPG := filepath.Join(workDir, "vision.jpg")
		visionArgs := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-allowed_extensions", "ALL",
			"-i", playlistPath,
			"-ss", ssArg,
			"-frames:v", "1",
			"-an", "-sn", "-dn",
			"-vf", "crop=trunc(iw*1280/1920):ih:0:0,format=yuvj420p",
			"-strict", "unofficial",
			"-q:v", "3",
			"-update", "1",
			visionJPG,
		}
		if err := mediautil.RunFFmpeg(ctx, e.ffmpegBin(), visionArgs); err != nil {
			e.logger.Warn("links failed to capture vision fallback frame",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"error", err,
			)
		} else if data, readErr := os.ReadFile(visionJPG); readErr != nil {
			e.logger.Warn("links failed to read vision fallback frame",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"error", readErr,
			)
		} else {
			visionFrameJPEG = data
		}
	}

	visionID, fullTitle, channelName, notYouTube := e.recoverUnavailableMetaFromFrame(ctx, archiveID, offsetMS, visionFrameJPEG, tabTitleHint)

	res.YouTubeID = visionID
	res.FullTitle = fullTitle
	res.ChannelName = channelName
	res.NotYouTubePage = notYouTube
	return res, nil
}

// recoverUnavailableMetaFromFrame calls the configured Vision LLM to recover a video's
// ID, full title, and channel name from a captured browser screenshot of an unavailable video.
func (e *Extractor) recoverUnavailableMetaFromFrame(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	visionFrameJPEG []byte,
	tabTitleHint string,
) (visionYouTubeID string, fullTitle string, channelName string, notYouTubePage bool) {
	if e.Vision == nil || len(visionFrameJPEG) == 0 {
		return "", "", "", false
	}
	vMeta, err := e.Vision.ExtractYouTubeFrameMeta(ctx, visionFrameJPEG, tabTitleHint)
	if err != nil {
		e.logger.Warn("links vision metadata extraction failed",
			"archive_id", archiveID,
			"offset_ms", offsetMS,
			"error", err,
		)
		return "", "", "", false
	}
	if vMeta == nil {
		return "", "", "", false
	}
	e.logger.Info("links vision metadata extracted",
		"archive_id", archiveID,
		"offset_ms", offsetMS,
		"youtube_id", vMeta.YouTubeID,
		"title_present", vMeta.TitlePresent,
		"title", vMeta.Title,
		"channel_name", vMeta.ChannelName,
		"not_youtube_page", vMeta.NotYouTubePage,
	)
	if vMeta.NotYouTubePage {
		return "", "", "", true
	}
	if vid := strings.TrimSpace(vMeta.YouTubeID); IsValidYouTubeID(vid) {
		visionYouTubeID = vid
	}
	if vMeta.TitlePresent && strings.TrimSpace(vMeta.Title) != "" {
		return visionYouTubeID, strings.TrimSpace(vMeta.Title), strings.TrimSpace(vMeta.ChannelName), false
	}
	return visionYouTubeID, "", "", false
}

func (e *Extractor) loadSegmentIndex(ctx context.Context, archive *db.Archive) (*mediautil.SegmentIndex, error) {
	candidates := make([]string, 0, 3)
	if strings.TrimSpace(archive.SegmentIndexKey) != "" {
		candidates = append(candidates, archive.SegmentIndexKey)
	}
	av1Key := fmt.Sprintf("archives/%s/av1/segments.json", archive.ID.String())
	h264Key := fmt.Sprintf("archives/%s/h264/segments.json", archive.ID.String())
	if archive.ActiveCodec == db.CodecAV1 {
		candidates = append(candidates, av1Key, h264Key)
	} else {
		candidates = append(candidates, h264Key, av1Key)
	}

	seen := make(map[string]struct{}, len(candidates))
	var (
		lastErr     error
		allNotFound = true
	)
	for _, key := range candidates {
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		idx, err := e.storage.GetSegmentIndex(ctx, key)
		if err == nil && idx != nil {
			if len(idx.Segments) == 0 {
				return nil, jobs.NewPermanentError(fmt.Errorf("%w: archive %s key %q", ErrEmptySegmentIndex, archive.ID, key))
			}
			return idx, nil
		}
		if err != nil && !storage.IsNotFound(err) {
			allNotFound = false
		}
		lastErr = err
	}
	if lastErr != nil && allNotFound {
		return nil, jobs.NewPermanentError(fmt.Errorf("%w: archive %s: %w", ErrNoH264Segments, archive.ID, lastErr))
	}
	return nil, fmt.Errorf("links: load segment index for archive %s: %w", archive.ID, lastErr)
}

func (e *Extractor) prepareLocalPlaylist(
	ctx context.Context,
	dir string,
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
			return "", jobs.NewPermanentError(fmt.Errorf("%w: fmp4 segment index missing init_key", ErrEmptySegmentIndex))
		}
		tasks = append(tasks, mediautil.DownloadTask{
			Key:     segIdx.InitKey,
			DstPath: filepath.Join(dir, "init.mp4"),
		})
	}

	playlistSegs := make([]mediautil.PlaylistSegment, len(segs))
	for i, seg := range segs {
		name := fmt.Sprintf("seg_%06d%s", i, ext)
		tasks = append(tasks, mediautil.DownloadTask{
			Key:     seg.Key,
			DstPath: filepath.Join(dir, name),
		})
		playlistSegs[i] = mediautil.PlaylistSegment{
			DurationSec:   float64(seg.DurationMS) / 1000.0,
			LocalName:     name,
			Discontinuity: seg.Discontinuity,
		}
	}

	if err := mediautil.DownloadFiles(ctx, e.fileDownloader(), tasks, downloadConcurrency); err != nil {
		return "", err
	}

	playlistPath := filepath.Join(dir, "playlist.m3u8")
	if err := mediautil.WriteLocalHLSPlaylist(playlistPath, isFMP4, playlistSegs); err != nil {
		return "", err
	}
	return playlistPath, nil
}
