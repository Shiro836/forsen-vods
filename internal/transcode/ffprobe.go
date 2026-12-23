package transcode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os/exec"
	"strconv"
	"strings"
)

// MinArchivalHeight is the non-negotiable minimum output vertical resolution.
const MinArchivalHeight = 1080

// ArchivalAV1PixFmt is the strictly enforced 8-bit 4:2:0 pixel format for archival AV1.
const ArchivalAV1PixFmt = "yuv420p"

// ProbeResult holds the parsed container and elementary stream metadata returned by ffprobe.
type ProbeResult struct {
	VideoCodec string
	AudioCodec string
	PixFmt     string
	Width      int
	Height     int
	FPS        float64
	DurationMS int64
	Bitrate    int64
}

type ffprobeOutput struct {
	Streams []ffprobeStream `json:"streams"`
	Format  ffprobeFormat   `json:"format"`
}

type ffprobeStream struct {
	CodecType    string `json:"codec_type"`
	CodecName    string `json:"codec_name"`
	PixFmt       string `json:"pix_fmt"`
	Width        int    `json:"width"`
	Height       int    `json:"height"`
	RFrameRate   string `json:"r_frame_rate"`
	AvgFrameRate string `json:"avg_frame_rate"`
	Duration     string `json:"duration"`
	BitRate      string `json:"bit_rate"`
}

type ffprobeFormat struct {
	Duration string `json:"duration"`
	BitRate  string `json:"bit_rate"`
}

// ProbeFile runs ffprobe on filePath and returns parsed video/audio stream properties.
func ProbeFile(ctx context.Context, ffprobeBin, filePath string) (*ProbeResult, error) {
	if strings.TrimSpace(ffprobeBin) == "" {
		ffprobeBin = "ffprobe"
	}
	if strings.TrimSpace(filePath) == "" {
		return nil, fmt.Errorf("transcode: ffprobe file path is required")
	}

	cmd := exec.CommandContext(
		ctx,
		ffprobeBin,
		"-v", "error",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		filePath,
	)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errOut := strings.TrimSpace(stderr.String())
		if errOut != "" {
			return nil, fmt.Errorf("transcode: ffprobe %q failed: %w: %s", filePath, err, errOut)
		}
		return nil, fmt.Errorf("transcode: ffprobe %q failed: %w", filePath, err)
	}

	return parseFFprobeJSON(stdout.Bytes(), filePath)
}

func parseFFprobeJSON(data []byte, filePath string) (*ProbeResult, error) {
	var parsed ffprobeOutput
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, fmt.Errorf("transcode: parse ffprobe output for %q: %w", filePath, err)
	}

	var (
		hasVideo       bool
		videoStream    ffprobeStream
		hasAudio       bool
		audioStream    ffprobeStream
		streamBitrates int64
	)

	for _, st := range parsed.Streams {
		switch strings.ToLower(strings.TrimSpace(st.CodecType)) {
		case "video":
			if !hasVideo {
				hasVideo = true
				videoStream = st
			}
			if br := parseInt64String(st.BitRate); br > 0 {
				streamBitrates += br
			}
		case "audio":
			if !hasAudio {
				hasAudio = true
				audioStream = st
			}
			if br := parseInt64String(st.BitRate); br > 0 {
				streamBitrates += br
			}
		}
	}

	if !hasVideo {
		return nil, fmt.Errorf("transcode: ffprobe %q: no video stream found", filePath)
	}

	fps := selectFPS(videoStream.RFrameRate, videoStream.AvgFrameRate)

	durationMS := parseDurationMS(parsed.Format.Duration)
	if durationMS <= 0 {
		durationMS = parseDurationMS(videoStream.Duration)
	}
	if durationMS <= 0 && hasAudio {
		durationMS = parseDurationMS(audioStream.Duration)
	}

	bitrate := parseInt64String(parsed.Format.BitRate)
	if bitrate <= 0 {
		bitrate = streamBitrates
	}

	res := &ProbeResult{
		VideoCodec: strings.ToLower(strings.TrimSpace(videoStream.CodecName)),
		PixFmt:     strings.ToLower(strings.TrimSpace(videoStream.PixFmt)),
		Width:      videoStream.Width,
		Height:     videoStream.Height,
		FPS:        fps,
		DurationMS: durationMS,
		Bitrate:    bitrate,
	}
	if hasAudio {
		res.AudioCodec = strings.ToLower(strings.TrimSpace(audioStream.CodecName))
	}

	return res, nil
}

// VerifyAV1Output probes filePath and enforces the non-negotiable archival AV1 invariants:
//   - VideoCodec == "av1"
//   - PixFmt == "yuv420p" (8-bit 4:2:0 only)
//   - AudioCodec == "aac"
//   - Width == expectedWidth (when expectedWidth > 0)
//   - Height == expectedHeight (when expectedHeight > 0)
//   - Height >= 1080 (always enforced; no silent downscale)
//   - Duration within max(2000ms, 0.5% of expectedDurationMS) when expectedDurationMS > 0
func VerifyAV1Output(ctx context.Context, ffprobeBin, filePath string, expectedWidth, expectedHeight int, expectedDurationMS int64) (*ProbeResult, error) {
	res, err := ProbeFile(ctx, ffprobeBin, filePath)
	if err != nil {
		return nil, err
	}
	if err := ValidateAV1Probe(res, expectedWidth, expectedHeight, expectedDurationMS); err != nil {
		return nil, fmt.Errorf("transcode: verify AV1 output %q: %w", filePath, err)
	}
	return res, nil
}

// ValidateAV1Probe asserts all non-negotiable archival AV1 output invariants against a ProbeResult.
func ValidateAV1Probe(res *ProbeResult, expectedWidth, expectedHeight int, expectedDurationMS int64) error {
	if res == nil {
		return fmt.Errorf("nil probe result")
	}
	if strings.ToLower(strings.TrimSpace(res.VideoCodec)) != "av1" {
		return fmt.Errorf("expected video codec \"av1\", got %q", res.VideoCodec)
	}
	if strings.ToLower(strings.TrimSpace(res.PixFmt)) != ArchivalAV1PixFmt {
		return fmt.Errorf("expected 8-bit pixel format %q, got %q", ArchivalAV1PixFmt, res.PixFmt)
	}
	if strings.ToLower(strings.TrimSpace(res.AudioCodec)) != "aac" {
		return fmt.Errorf("expected audio codec \"aac\", got %q", res.AudioCodec)
	}
	if res.Height < MinArchivalHeight {
		return fmt.Errorf("%w: output height %d < %d (resolution %dx%d)",
			ErrResolutionInvariant, res.Height, MinArchivalHeight, res.Width, res.Height)
	}
	if expectedWidth > 0 && res.Width != expectedWidth {
		return fmt.Errorf("width mismatch: got %d, expected %d", res.Width, expectedWidth)
	}
	if expectedHeight > 0 && res.Height != expectedHeight {
		return fmt.Errorf("height mismatch: got %d, expected %d", res.Height, expectedHeight)
	}
	if expectedDurationMS > 0 {
		if err := ValidateDurationParity(res.DurationMS, expectedDurationMS); err != nil {
			return err
		}
	}
	return nil
}

// ValidateDurationParity checks that actualMS matches expectedMS within max(2000ms, 0.1% of expectedMS).
func ValidateDurationParity(actualMS, expectedMS int64) error {
	if expectedMS <= 0 {
		return nil
	}
	tolerance := DurationToleranceMS(expectedMS)
	diff := actualMS - expectedMS
	if diff < 0 {
		diff = -diff
	}
	if diff > tolerance {
		return fmt.Errorf("duration mismatch: got %dms, expected %dms (diff %dms > tolerance %dms)",
			actualMS, expectedMS, diff, tolerance)
	}
	return nil
}

// DurationToleranceMS returns max(2000ms, 0.1% of expectedMS).
func DurationToleranceMS(expectedMS int64) int64 {
	pctTol := int64(math.Round(float64(expectedMS) * 0.001))
	if pctTol > 2000 {
		return pctTol
	}
	return 2000
}

func selectFPS(rFrameRate, avgFrameRate string) float64 {
	rFPS := parseFrameRate(rFrameRate)
	avgFPS := parseFrameRate(avgFrameRate)

	if rFPS > 0 && rFPS <= 240 {
		return rFPS
	}
	if avgFPS > 0 && avgFPS <= 240 {
		return avgFPS
	}
	if rFPS > 0 {
		return rFPS
	}
	return avgFPS
}

// parseFrameRate parses ffprobe rational frame rates such as "60/1" or "60000/1001"
// as well as plain floating-point strings.
func parseFrameRate(raw string) float64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "N/A" || s == "0/0" {
		return 0
	}
	if numStr, denStr, ok := strings.Cut(s, "/"); ok {
		num, err1 := strconv.ParseFloat(strings.TrimSpace(numStr), 64)
		den, err2 := strconv.ParseFloat(strings.TrimSpace(denStr), 64)
		if err1 != nil || err2 != nil || den <= 0 || num <= 0 {
			return 0
		}
		v := num / den
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0
		}
		return v
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func parseDurationMS(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "N/A" {
		return 0
	}
	sec, err := strconv.ParseFloat(s, 64)
	if err != nil || sec <= 0 || math.IsNaN(sec) || math.IsInf(sec, 0) {
		return 0
	}
	return int64(math.Round(sec * 1000))
}

func parseInt64String(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "N/A" {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0
	}
	return v
}
