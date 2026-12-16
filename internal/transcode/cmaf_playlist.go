package transcode

import (
	"bufio"
	"bytes"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

// ParsePackagedPlaylist parses a generated CMAF fMP4 HLS playlist.m3u8 into a storage.SegmentIndex.
// sizeLookup may be nil (leaving SegmentEntry.Bytes as 0) or return the local file byte size for each filename.
func ParsePackagedPlaylist(
	playlistData []byte,
	archiveID string,
	width, height int,
	fps float64,
	sizeLookup func(filename string) (int64, error),
) (*storage.SegmentIndex, error) {
	if strings.TrimSpace(archiveID) == "" {
		return nil, fmt.Errorf("archiveID is required")
	}

	prefix := fmt.Sprintf("archives/%s/av1/", archiveID)
	var (
		initURI        string
		segments       []storage.SegmentEntry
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

		segments = append(segments, storage.SegmentEntry{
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

	return &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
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
