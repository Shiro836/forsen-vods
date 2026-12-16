package transcode

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

type vmafStats struct {
	Mean         float64
	HarmonicMean float64
	P5           float64
	P1           float64
}

type vmafJSONReport struct {
	Frames []struct {
		Metrics struct {
			VMAF float64 `json:"vmaf"`
		} `json:"metrics"`
	} `json:"frames"`
	PooledMetrics struct {
		VMAF struct {
			Mean         float64 `json:"mean"`
			HarmonicMean float64 `json:"harmonic_mean"`
		} `json:"vmaf"`
	} `json:"pooled_metrics"`
}

func computeVMAF(ctx context.Context, ffmpegBin, distortedPath, referencePath, logJSONPath string, threads int) (vmafStats, error) {
	if threads <= 0 {
		threads = 4
	}
	escapedLog := escapeFilterValue(logJSONPath)
	filter := fmt.Sprintf(
		"[0:v]setpts=PTS-STARTPTS,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv,format=yuv420p[dist];[1:v]setpts=PTS-STARTPTS,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv,format=yuv420p[ref];[dist][ref]libvmaf=log_path=%s:log_fmt=json:n_threads=%d:shortest=1",
		escapedLog, threads,
	)

	args := []string{
		"-hide_banner", "-loglevel", "error",
		"-i", distortedPath,
		"-i", referencePath,
		"-lavfi", filter,
		"-f", "null", "-",
	}
	if err := mediautil.RunFFmpeg(ctx, ffmpegBin, args); err != nil {
		return vmafStats{}, err
	}

	raw, err := os.ReadFile(logJSONPath)
	if err != nil {
		return vmafStats{}, fmt.Errorf("read libvmaf report %q: %w", logJSONPath, err)
	}
	return parseVMAFReport(raw)
}

func parseVMAFReport(data []byte) (vmafStats, error) {
	var rep vmafJSONReport
	if err := json.Unmarshal(data, &rep); err != nil {
		return vmafStats{}, fmt.Errorf("parse libvmaf json: %w", err)
	}

	scores := make([]float64, 0, len(rep.Frames))
	for _, fr := range rep.Frames {
		scores = append(scores, fr.Metrics.VMAF)
	}
	sort.Float64s(scores)

	stats := vmafStats{
		Mean:         rep.PooledMetrics.VMAF.Mean,
		HarmonicMean: rep.PooledMetrics.VMAF.HarmonicMean,
	}

	if len(scores) > 0 {
		if stats.Mean == 0 {
			var sum float64
			for _, s := range scores {
				sum += s
			}
			stats.Mean = sum / float64(len(scores))
		}
		if stats.HarmonicMean == 0 {
			var invSum float64
			valid := true
			for _, s := range scores {
				if s <= 0 {
					valid = false
					break
				}
				invSum += 1.0 / s
			}
			if valid && invSum > 0 {
				stats.HarmonicMean = float64(len(scores)) / invSum
			}
		}
		stats.P5 = percentileSorted(scores, 0.05)
		stats.P1 = percentileSorted(scores, 0.01)
	}

	return stats, nil
}

func percentileSorted(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Floor(p * float64(len(sorted)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func escapeFilterValue(val string) string {
	r := strings.NewReplacer(
		`\`, `\\`,
		`:`, `\:`,
		`'`, `\'`,
	)
	return r.Replace(val)
}
