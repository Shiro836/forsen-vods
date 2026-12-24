package transcode

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

// packageChunksToCMAF concatenates encoded chunk MP4s into a CMAF fMP4 HLS playlist
// inside outDir and parses the resulting playlist into a SegmentIndex.
func packageChunksToCMAF(
	ctx context.Context,
	ffmpegBin string,
	ffprobeBin string,
	concatListPath string,
	chunkOutputs []string,
	outDir string,
	gopSec int,
	archiveID string,
	width, height int,
	fps float64,
) (string, *mediautil.SegmentIndex, error) {
	// Probe each chunk's exact video stream duration so ffmpeg -f concat advances by
	// video duration rather than max(video, audio) container duration (preventing
	// ~10-28ms per-chunk AAC overhang from inflating 6h VODs by +2.5s to +7.0s).
	chunkDurs, err := probeChunkVideoDurations(ctx, ffprobeBin, chunkOutputs)
	if err != nil {
		return "", nil, fmt.Errorf("transcode: probe chunk video durations: %w", err)
	}
	if err := mediautil.WriteConcatListWithDurations(concatListPath, chunkOutputs, chunkDurs); err != nil {
		return "", nil, fmt.Errorf("transcode: write chunk concat list: %w", err)
	}
	if gopSec <= 0 {
		gopSec = 4
	}
	playlistPath := filepath.Join(outDir, "playlist.m3u8")
	segPattern := filepath.Join(outDir, "seg_%06d.m4s")
	pkgArgs := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", concatListPath,
		"-c", "copy",
		"-f", "hls",
		"-hls_time", strconv.Itoa(gopSec),
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", segPattern,
		playlistPath,
	}
	if err := mediautil.RunFFmpeg(ctx, ffmpegBin, pkgArgs); err != nil {
		return "", nil, fmt.Errorf("transcode: CMAF fMP4 packaging failed: %w", err)
	}
	playlistBytes, err := os.ReadFile(playlistPath)
	if err != nil {
		return "", nil, fmt.Errorf("transcode: read packaged playlist.m3u8: %w", err)
	}
	av1Index, err := ParsePackagedPlaylist(
		playlistBytes,
		archiveID,
		width,
		height,
		fps,
		func(filename string) (int64, error) {
			st, statErr := os.Stat(filepath.Join(outDir, filename))
			if statErr != nil {
				return 0, statErr
			}
			return st.Size(), nil
		},
	)
	if err != nil {
		return "", nil, fmt.Errorf("transcode: parse packaged playlist.m3u8: %w", err)
	}
	return playlistPath, av1Index, nil
}

const chunkProbeConcurrency = 8

func probeChunkVideoDurations(ctx context.Context, ffprobeBin string, chunkOutputs []string) ([]float64, error) {
	if len(chunkOutputs) == 0 {
		return nil, fmt.Errorf("no chunks to probe")
	}
	type probeItem struct {
		idx  int
		path string
	}
	items := make([]probeItem, len(chunkOutputs))
	for i, p := range chunkOutputs {
		items[i] = probeItem{idx: i, path: p}
	}
	durs := make([]float64, len(chunkOutputs))
	err := mediautil.RunPool(ctx, items, min(chunkProbeConcurrency, len(items)), func(ctx context.Context, it probeItem) error {
		info, pErr := mediautil.ProbeVideoStream(ctx, ffprobeBin, it.path)
		if pErr != nil {
			return fmt.Errorf("chunk %d (%s): %w", it.idx, filepath.Base(it.path), pErr)
		}
		dur := info.StreamDurationSec
		if dur <= 0 {
			dur = info.DurationSec
		}
		if dur <= 0 {
			return fmt.Errorf("chunk %d (%s): missing positive video duration", it.idx, filepath.Base(it.path))
		}
		durs[it.idx] = dur
		return nil
	})
	if err != nil {
		return nil, err
	}
	return durs, nil
}

// ParsePackagedPlaylist parses a generated CMAF fMP4 HLS playlist.m3u8 into a mediautil.SegmentIndex.
// sizeLookup may be nil (leaving SegmentEntry.Bytes as 0) or return the local file byte size for each filename.
func ParsePackagedPlaylist(
	playlistData []byte,
	archiveID string,
	width, height int,
	fps float64,
	sizeLookup func(filename string) (int64, error),
) (*mediautil.SegmentIndex, error) {
	if strings.TrimSpace(archiveID) == "" {
		return nil, fmt.Errorf("archiveID is required")
	}

	prefix := fmt.Sprintf("archives/%s/av1/", archiveID)
	var (
		initURI        string
		segments       []mediautil.SegmentEntry
		pendingDurSec  float64
		hasPendingDur  bool
		pendingDiscont bool
		cumSec         float64
		prevEndMS      int64
	)

	scanner := bufio.NewScanner(bytes.NewReader(playlistData))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			switch {
			case strings.HasPrefix(line, "#EXT-X-MAP:"):
				uri := extractQuotedAttr(line, "URI")
				if uri != "" {
					initURI = uri
				}
			case strings.HasPrefix(line, "#EXTINF:"):
				rest := strings.TrimPrefix(line, "#EXTINF:")
				durPart, _, _ := strings.Cut(rest, ",")
				durSec, err := strconv.ParseFloat(strings.TrimSpace(durPart), 64)
				if err != nil || durSec < 0 || math.IsNaN(durSec) || math.IsInf(durSec, 0) {
					return nil, fmt.Errorf("invalid #EXTINF duration in line %q", line)
				}
				pendingDurSec = durSec
				hasPendingDur = true
			case line == "#EXT-X-DISCONTINUITY":
				pendingDiscont = true
			}
			continue
		}

		if !hasPendingDur {
			return nil, fmt.Errorf("segment URI %q without preceding #EXTINF", line)
		}

		filename := filepath.Base(line)
		var sizeBytes int64
		if sizeLookup != nil {
			sz, err := sizeLookup(filename)
			if err != nil {
				return nil, fmt.Errorf("stat segment %q: %w", filename, err)
			}
			sizeBytes = sz
		}

		cumSec += pendingDurSec
		nextEndMS := int64(math.Round(cumSec * 1000))
		durMS := max(int64(0), nextEndMS-prevEndMS)

		segments = append(segments, mediautil.SegmentEntry{
			Seq:           len(segments),
			Key:           prefix + filename,
			StartMS:       prevEndMS,
			DurationMS:    durMS,
			Bytes:         sizeBytes,
			Discontinuity: pendingDiscont,
		})

		prevEndMS = nextEndMS
		hasPendingDur = false
		pendingDiscont = false
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan playlist: %w", err)
	}

	if initURI == "" {
		return nil, fmt.Errorf("packaged playlist missing #EXT-X-MAP init URI")
	}
	if len(segments) == 0 {
		return nil, fmt.Errorf("packaged playlist contains zero segments")
	}

	return &mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       archiveID,
		Codec:           db.CodecAV1,
		Container:       "fmp4",
		Width:           width,
		Height:          height,
		FPS:             fps,
		InitKey:         prefix + filepath.Base(initURI),
		TotalDurationMS: prevEndMS,
		Segments:        segments,
	}, nil
}

func extractQuotedAttr(line, attr string) string {
	needle := attr + `="`
	idx := strings.Index(line, needle)
	if idx < 0 {
		return ""
	}
	rest := line[idx+len(needle):]
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		return ""
	}
	return rest[:end]
}
