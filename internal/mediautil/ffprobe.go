package mediautil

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

// VideoStreamInfo summarizes the primary video stream reported by ffprobe.
type VideoStreamInfo struct {
	Width             int
	Height            int
	FPS               float64
	Codec             string
	PixFmt            string
	DurationSec       float64
	StreamDurationSec float64
}

type ffprobeVideoOutput struct {
	Streams []ffprobeVideoStream `json:"streams"`
	Format  ffprobeFormat        `json:"format"`
}

type ffprobeVideoStream struct {
	CodecName    string `json:"codec_name"`
	Width        int    `json:"width"`
	Height       int    `json:"height"`
	PixFmt       string `json:"pix_fmt"`
	RFrameRate   string `json:"r_frame_rate"`
	AvgFrameRate string `json:"avg_frame_rate"`
	Duration     string `json:"duration"`
}

type ffprobeFormat struct {
	Duration string `json:"duration"`
}

// RunFFprobeJSON executes ffprobe with args and decodes its JSON stdout into dst.
func RunFFprobeJSON(ctx context.Context, bin string, args []string, dst any) error {
	if strings.TrimSpace(bin) == "" {
		bin = "ffprobe"
	}
	cmd := exec.CommandContext(ctx, bin, args...)

	var stdout bytes.Buffer
	stderr := &tailBuffer{limit: DefaultStderrLimit}
	cmd.Stdout = &stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("%s failed: %w: %s", bin, err, msg)
		}
		return fmt.Errorf("%s failed: %w", bin, err)
	}

	if err := json.Unmarshal(stdout.Bytes(), dst); err != nil {
		return fmt.Errorf("mediautil: decode %s JSON: %w", bin, err)
	}
	return nil
}

// ProbeVideoStream inspects the first video stream and container duration of filePath.
func ProbeVideoStream(ctx context.Context, bin, filePath string) (VideoStreamInfo, error) {
	if strings.TrimSpace(filePath) == "" {
		return VideoStreamInfo{}, fmt.Errorf("mediautil: ffprobe file path is required")
	}

	args := []string{
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "stream=codec_name,width,height,pix_fmt,r_frame_rate,avg_frame_rate,duration:format=duration",
		"-of", "json",
		filePath,
	}

	var parsed ffprobeVideoOutput
	if err := RunFFprobeJSON(ctx, bin, args, &parsed); err != nil {
		return VideoStreamInfo{}, fmt.Errorf("mediautil: probe %q: %w", filePath, err)
	}
	if len(parsed.Streams) == 0 {
		return VideoStreamInfo{}, fmt.Errorf("mediautil: probe %q: no video stream found", filePath)
	}

	st := parsed.Streams[0]
	streamDurSec := ParsePositiveFloat(st.Duration)
	durSec := ParsePositiveFloat(parsed.Format.Duration)
	if durSec <= 0 {
		durSec = streamDurSec
	}

	return VideoStreamInfo{
		Width:             st.Width,
		Height:            st.Height,
		FPS:               selectFPS(st.RFrameRate, st.AvgFrameRate),
		Codec:             strings.ToLower(strings.TrimSpace(st.CodecName)),
		PixFmt:            strings.TrimSpace(st.PixFmt),
		DurationSec:       durSec,
		StreamDurationSec: streamDurSec,
	}, nil
}

// VerifyMinHeight probes filePath and fails if its video height is below minHeight.
func VerifyMinHeight(ctx context.Context, bin, filePath string, minHeight int) error {
	info, err := ProbeVideoStream(ctx, bin, filePath)
	if err != nil {
		return err
	}
	if info.Height < minHeight {
		return fmt.Errorf("mediautil: video %q resolution %dx%d violates >=%dp invariant",
			filePath, info.Width, info.Height, minHeight)
	}
	return nil
}

func selectFPS(rFrameRate, avgFrameRate string) float64 {
	rFPS := ParseFrameRate(rFrameRate)
	avgFPS := ParseFrameRate(avgFrameRate)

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

// ParseFrameRate parses an ffprobe rational or decimal frame rate string (e.g. "60000/1001" or "60").
func ParseFrameRate(raw string) float64 {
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
	return ParsePositiveFloat(s)
}

// ParsePositiveFloat parses a strictly positive finite float from ffprobe string output.
func ParsePositiveFloat(raw string) float64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "N/A" {
		return 0
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}
