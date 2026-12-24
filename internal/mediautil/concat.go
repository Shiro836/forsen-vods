package mediautil

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
)

const concatCopyBufSize = 256 * 1024

// WriteConcatList writes an FFmpeg concat demuxer playlist to listPath with
// resolved absolute paths and proper single-quote escaping.
func WriteConcatList(listPath string, filePaths []string) error {
	if len(filePaths) == 0 {
		return fmt.Errorf("mediautil: WriteConcatList requires at least one file")
	}

	var b strings.Builder
	for _, p := range filePaths {
		abs, err := filepath.Abs(p)
		if err != nil {
			return fmt.Errorf("mediautil: resolve abs path %q: %w", p, err)
		}
		escaped := strings.ReplaceAll(abs, "'", `'\''`)
		fmt.Fprintf(&b, "file '%s'\n", escaped)
	}

	if err := os.WriteFile(listPath, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("mediautil: write concat list %q: %w", listPath, err)
	}
	return nil
}

// WriteConcatListWithDurations writes an FFmpeg concat demuxer playlist with per-file
// `duration` directives (in seconds) so the concat demuxer advances each chunk strictly
// by its video stream duration instead of max(video, audio) container duration, avoiding
// cumulative AAC frame overhang drift across multi-chunk CMAF packaging.
func WriteConcatListWithDurations(listPath string, filePaths []string, durationsSec []float64) error {
	if len(filePaths) == 0 {
		return fmt.Errorf("mediautil: WriteConcatListWithDurations requires at least one file")
	}
	if len(durationsSec) != len(filePaths) {
		return fmt.Errorf("mediautil: WriteConcatListWithDurations file count (%d) != duration count (%d)", len(filePaths), len(durationsSec))
	}

	var b strings.Builder
	for i, p := range filePaths {
		abs, err := filepath.Abs(p)
		if err != nil {
			return fmt.Errorf("mediautil: resolve abs path %q: %w", p, err)
		}
		escaped := strings.ReplaceAll(abs, "'", `'\''`)
		fmt.Fprintf(&b, "file '%s'\n", escaped)
		if d := durationsSec[i]; d > 0 && !math.IsNaN(d) && !math.IsInf(d, 0) {
			fmt.Fprintf(&b, "duration %.6f\n", d)
		}
	}

	if err := os.WriteFile(listPath, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("mediautil: write concat list %q: %w", listPath, err)
	}
	return nil
}

// ConcatFilesBinary concatenates srcPaths in order into dstPath using a 256 KiB
// buffered copy, removing dstPath on any error so partial files are never left behind.
func ConcatFilesBinary(dstPath string, srcPaths ...string) error {
	if len(srcPaths) == 0 {
		return fmt.Errorf("mediautil: ConcatFilesBinary requires at least one source file")
	}

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("mediautil: create %q: %w", dstPath, err)
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = dst.Close()
			_ = os.Remove(dstPath)
		}
	}()

	bw := bufio.NewWriterSize(dst, concatCopyBufSize)
	buf := make([]byte, concatCopyBufSize)

	for _, srcPath := range srcPaths {
		if err := appendFileBytes(bw, srcPath, buf); err != nil {
			return fmt.Errorf("mediautil: append %q to %q: %w", srcPath, dstPath, err)
		}
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("mediautil: flush %q: %w", dstPath, err)
	}
	if err := dst.Close(); err != nil {
		return fmt.Errorf("mediautil: close %q: %w", dstPath, err)
	}
	cleanup = false
	return nil
}

func appendFileBytes(w io.Writer, srcPath string, buf []byte) error {
	f, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	_, copyErr := io.CopyBuffer(w, f, buf)
	closeErr := f.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

// PlaylistSegment describes a single media segment in a local VOD HLS playlist.
type PlaylistSegment struct {
	DurationSec   float64
	LocalName     string
	InitName      string
	Discontinuity bool
}

// WriteLocalHLSPlaylist writes a local VOD M3U8 playlist referencing local segment
// filenames. When isFMP4 is true it emits HLS v7 with #EXT-X-MAP tags (defaulting
// to "init.mp4" if InitName is empty); otherwise it emits HLS v3 for MPEG-TS.
func WriteLocalHLSPlaylist(path string, isFMP4 bool, segs []PlaylistSegment) error {
	if len(segs) == 0 {
		return fmt.Errorf("mediautil: WriteLocalHLSPlaylist requires at least one segment")
	}

	maxDurSec := 2
	for _, s := range segs {
		d := int(math.Ceil(s.DurationSec))
		if d > maxDurSec {
			maxDurSec = d
		}
	}

	var b strings.Builder
	b.WriteString("#EXTM3U\n")
	if isFMP4 {
		b.WriteString("#EXT-X-VERSION:7\n")
	} else {
		b.WriteString("#EXT-X-VERSION:3\n")
	}
	fmt.Fprintf(&b, "#EXT-X-TARGETDURATION:%d\n", maxDurSec)
	b.WriteString("#EXT-X-MEDIA-SEQUENCE:0\n")
	b.WriteString("#EXT-X-PLAYLIST-TYPE:VOD\n")

	lastInit := ""
	for i, s := range segs {
		if s.Discontinuity && i > 0 {
			b.WriteString("#EXT-X-DISCONTINUITY\n")
		}
		if isFMP4 {
			initURI := strings.TrimSpace(s.InitName)
			if initURI == "" && i == 0 {
				initURI = "init.mp4"
			}
			if initURI != "" && initURI != lastInit {
				fmt.Fprintf(&b, "#EXT-X-MAP:URI=%q\n", initURI)
				lastInit = initURI
			}
		}
		durSec := s.DurationSec
		if durSec <= 0 {
			durSec = 2.0
		}
		fmt.Fprintf(&b, "#EXTINF:%.3f,\n%s\n", durSec, s.LocalName)
	}
	b.WriteString("#EXT-X-ENDLIST\n")

	if err := os.WriteFile(path, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("mediautil: write local playlist %q: %w", path, err)
	}
	return nil
}
