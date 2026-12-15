package transcode

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// BenchOptions configures the empirical SVT-AV1 / av1_nvenc + libvmaf calibration suite.
type BenchOptions struct {
	SamplesDir   string
	Presets      []int
	CRFs         []int
	SCMs         []int // Optional explicit SCM list; when empty, react clips sweep [1,2] and others sweep [2].
	CompareNVENC bool
	NVENCGPU     int
	Workers      int
	LP           int
	GOPSeconds   int
	VMAFThreads  int
	FFmpegBin    string
	FFprobeBin   string
	TmpDir       string
	OutJSONPath  string
	Writer       io.Writer // Markdown table destination (defaults to os.Stdout).
}

// BenchRow captures measured throughput, compression, and libvmaf quality metrics for one run.
type BenchRow struct {
	Sample          string  `json:"sample"`
	Encoder         string  `json:"encoder"`
	Preset          string  `json:"preset"`
	CRF             int     `json:"crf"`
	SCM             int     `json:"scm"`
	Width           int     `json:"width"`
	Height          int     `json:"height"`
	SourceBitrateK  float64 `json:"source_bitrate_kbps"`
	EncodedBitrateK float64 `json:"encoded_bitrate_kbps"`
	SizeRatioPct    float64 `json:"size_ratio_pct"`
	SavingsPct      float64 `json:"savings_pct"`
	WallClockSec    float64 `json:"wall_clock_sec"`
	FPS             float64 `json:"fps"`
	Est6hMinutes    float64 `json:"est_6h_minutes"`
	VMAFMean        float64 `json:"vmaf_mean"`
	VMAFHarmonic    float64 `json:"vmaf_harmonic_mean"`
	VMAFP5          float64 `json:"vmaf_p5"`
	VMAFP1          float64 `json:"vmaf_p1"`
}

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

// RunBench executes the empirical codec sweep over sample clips in opts.SamplesDir,
// writes a formatted Markdown summary table to opts.Writer (default os.Stdout), and
// optionally writes a full JSON report to opts.OutJSONPath.
func RunBench(ctx context.Context, opts BenchOptions) ([]BenchRow, error) {
	if strings.TrimSpace(opts.SamplesDir) == "" {
		return nil, fmt.Errorf("transcode: bench samples directory is required")
	}

	samples, err := discoverBenchSamples(opts.SamplesDir)
	if err != nil {
		return nil, err
	}
	if len(samples) == 0 {
		return nil, fmt.Errorf("transcode: no sample clips (.mp4/.ts/.mkv) found in %q", opts.SamplesDir)
	}

	if len(opts.Presets) == 0 {
		opts.Presets = []int{5}
	}
	if len(opts.CRFs) == 0 {
		opts.CRFs = []int{25, 26, 29}
	}
	if opts.Workers <= 0 {
		opts.Workers = 12
	}
	if opts.LP < 0 {
		opts.LP = 2
	}
	if opts.GOPSeconds <= 0 {
		opts.GOPSeconds = 4
	}
	if opts.VMAFThreads <= 0 {
		opts.VMAFThreads = 8
	}
	if strings.TrimSpace(opts.FFmpegBin) == "" {
		opts.FFmpegBin = "ffmpeg"
	}
	if strings.TrimSpace(opts.FFprobeBin) == "" {
		opts.FFprobeBin = "ffprobe"
	}
	if strings.TrimSpace(opts.TmpDir) == "" {
		opts.TmpDir = "/tmp/forsen-vods"
	}
	if opts.Writer == nil {
		opts.Writer = os.Stdout
	}

	workDir := filepath.Join(opts.TmpDir, "bench", fmt.Sprintf("run_%d", time.Now().UnixNano()))
	if err := os.MkdirAll(workDir, 0o750); err != nil {
		return nil, fmt.Errorf("transcode: create bench scratch dir %q: %w", workDir, err)
	}
	defer func() {
		_ = os.RemoveAll(workDir)
	}()

	var rows []BenchRow

	for _, samplePath := range samples {
		if err := ctx.Err(); err != nil {
			return rows, err
		}

		sampleName := filepath.Base(samplePath)
		probe, err := ProbeFile(ctx, opts.FFprobeBin, samplePath)
		if err != nil {
			return rows, fmt.Errorf("transcode: probe bench sample %q: %w", sampleName, err)
		}

		srcStat, err := os.Stat(samplePath)
		if err != nil {
			return rows, fmt.Errorf("transcode: stat bench sample %q: %w", sampleName, err)
		}

		srcFPS := probe.FPS
		if srcFPS <= 0 {
			srcFPS = 60.0
		}
		durSec := float64(probe.DurationMS) / 1000.0
		if durSec <= 0 {
			return rows, fmt.Errorf("transcode: bench sample %q has invalid duration", sampleName)
		}
		srcBitrateK := (float64(srcStat.Size()) * 8.0) / durSec / 1000.0
		if probe.Bitrate > 0 {
			srcBitrateK = float64(probe.Bitrate) / 1000.0
		}

		keyint := int(math.Round(srcFPS)) * opts.GOPSeconds
		if keyint < 1 {
			keyint = 240
		}

		scms := opts.SCMs
		if len(scms) == 0 {
			lower := strings.ToLower(sampleName)
			if strings.Contains(lower, "react") || strings.Contains(lower, "chat") {
				scms = []int{1, 2}
			} else {
				scms = []int{2}
			}
		}

		// Sweep libsvtav1 matrix.
		for _, preset := range opts.Presets {
			for _, crf := range opts.CRFs {
				for _, scm := range scms {
					if err := ctx.Err(); err != nil {
						return rows, err
					}
					row, err := benchSVTAV1(ctx, opts, workDir, samplePath, sampleName, probe, srcStat.Size(), srcBitrateK, srcFPS, durSec, keyint, preset, crf, scm)
					if err != nil {
						return rows, err
					}
					rows = append(rows, row)
				}
			}
		}

		// Optional av1_nvenc comparison sweep.
		if opts.CompareNVENC {
			for _, crf := range opts.CRFs {
				if err := ctx.Err(); err != nil {
					return rows, err
				}
				row, err := benchAV1NVENC(ctx, opts, workDir, samplePath, sampleName, probe, srcStat.Size(), srcBitrateK, srcFPS, durSec, keyint, crf)
				if err != nil {
					return rows, err
				}
				rows = append(rows, row)
			}
		}
	}

	table := FormatBenchMarkdown(rows)
	if _, err := io.WriteString(opts.Writer, table); err != nil {
		return rows, fmt.Errorf("transcode: write bench markdown table: %w", err)
	}

	if strings.TrimSpace(opts.OutJSONPath) != "" {
		if err := os.MkdirAll(filepath.Dir(opts.OutJSONPath), 0o750); err != nil {
			return rows, fmt.Errorf("transcode: create bench report dir: %w", err)
		}
		payload, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			return rows, fmt.Errorf("transcode: marshal bench json: %w", err)
		}
		if err := os.WriteFile(opts.OutJSONPath, payload, 0o644); err != nil {
			return rows, fmt.Errorf("transcode: write bench json %q: %w", opts.OutJSONPath, err)
		}
	}

	return rows, nil
}

func benchSVTAV1(
	ctx context.Context,
	opts BenchOptions,
	workDir string,
	samplePath string,
	sampleName string,
	probe *ProbeResult,
	srcSizeBytes int64,
	srcBitrateK float64,
	srcFPS float64,
	durSec float64,
	keyint int,
	preset int,
	crf int,
	scm int,
) (BenchRow, error) {
	outPath := filepath.Join(workDir, fmt.Sprintf("svt_p%d_crf%d_scm%d.mp4", preset, crf, scm))
	vmafPath := filepath.Join(workDir, fmt.Sprintf("svt_p%d_crf%d_scm%d_vmaf.json", preset, crf, scm))
	defer func() {
		_ = os.Remove(outPath)
		_ = os.Remove(vmafPath)
	}()

	svtParams := fmt.Sprintf(
		"tune=0:scm=%d:fast-decode=1:film-grain=0:keyint=%d:irefresh-type=2:scd=1:lp=%d:pin=0:color-primaries=bt709:transfer-characteristics=bt709:matrix-coefficients=bt709:color-range=tv",
		scm, keyint, opts.LP,
	)

	args := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", samplePath,
		"-map", "0:v:0",
		"-pix_fmt", "yuv420p10le",
		"-c:v", "libsvtav1",
		"-preset", strconv.Itoa(preset),
		"-crf", strconv.Itoa(crf),
		"-svtav1-params", svtParams,
		"-an",
		outPath,
	}

	start := time.Now()
	if err := runFFmpeg(ctx, opts.FFmpegBin, args); err != nil {
		return BenchRow{}, fmt.Errorf("transcode: bench libsvtav1 sample=%s p=%d crf=%d scm=%d: %w",
			sampleName, preset, crf, scm, err)
	}
	wallSec := time.Since(start).Seconds()

	return finalizeBenchRow(ctx, opts, samplePath, sampleName, "libsvtav1", strconv.Itoa(preset), crf, scm, probe, srcSizeBytes, srcBitrateK, srcFPS, durSec, wallSec, opts.Workers, outPath, vmafPath)
}

func benchAV1NVENC(
	ctx context.Context,
	opts BenchOptions,
	workDir string,
	samplePath string,
	sampleName string,
	probe *ProbeResult,
	srcSizeBytes int64,
	srcBitrateK float64,
	srcFPS float64,
	durSec float64,
	keyint int,
	cq int,
) (BenchRow, error) {
	outPath := filepath.Join(workDir, fmt.Sprintf("nvenc_cq%d.mp4", cq))
	vmafPath := filepath.Join(workDir, fmt.Sprintf("nvenc_cq%d_vmaf.json", cq))
	defer func() {
		_ = os.Remove(outPath)
		_ = os.Remove(vmafPath)
	}()

	args := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", samplePath,
		"-map", "0:v:0",
		"-pix_fmt", "p010le",
		"-c:v", "av1_nvenc",
		"-preset", "p7",
		"-tune", "hq",
		"-rc", "vbr",
		"-cq", strconv.Itoa(cq),
		"-b:v", "0",
		"-multipass", "fullres",
		"-spatial-aq", "1",
		"-temporal-aq", "1",
		"-g", strconv.Itoa(keyint),
		"-an",
		outPath,
	}

	extraEnv := []string{fmt.Sprintf("CUDA_VISIBLE_DEVICES=%d", opts.NVENCGPU)}
	start := time.Now()
	if err := runFFmpeg(ctx, opts.FFmpegBin, args, extraEnv...); err != nil {
		return BenchRow{}, fmt.Errorf("transcode: bench av1_nvenc sample=%s cq=%d: %w", sampleName, cq, err)
	}
	wallSec := time.Since(start).Seconds()

	// serv2 has 3 NVENC engines (2x RTX 4090 + 1x RTX 4060 Ti).
	return finalizeBenchRow(ctx, opts, samplePath, sampleName, "av1_nvenc", "p7", cq, 0, probe, srcSizeBytes, srcBitrateK, srcFPS, durSec, wallSec, 3, outPath, vmafPath)
}

func finalizeBenchRow(
	ctx context.Context,
	opts BenchOptions,
	samplePath string,
	sampleName string,
	encoder string,
	presetLabel string,
	crf int,
	scm int,
	probe *ProbeResult,
	srcSizeBytes int64,
	srcBitrateK float64,
	srcFPS float64,
	durSec float64,
	wallSec float64,
	parallelism int,
	outPath string,
	vmafPath string,
) (BenchRow, error) {
	outStat, err := os.Stat(outPath)
	if err != nil {
		return BenchRow{}, fmt.Errorf("transcode: stat bench output %q: %w", outPath, err)
	}

	vmaf, err := computeVMAF(ctx, opts.FFmpegBin, outPath, samplePath, vmafPath, opts.VMAFThreads)
	if err != nil {
		return BenchRow{}, fmt.Errorf("transcode: compute libvmaf for %s %s crf=%d: %w", sampleName, encoder, crf, err)
	}

	encBitrateK := (float64(outStat.Size()) * 8.0) / durSec / 1000.0
	var sizeRatioPct float64
	if srcSizeBytes > 0 {
		sizeRatioPct = (float64(outStat.Size()) / float64(srcSizeBytes)) * 100.0
	} else if srcBitrateK > 0 {
		sizeRatioPct = (encBitrateK / srcBitrateK) * 100.0
	}
	savingsPct := 100.0 - sizeRatioPct

	var fps float64
	if wallSec > 0 {
		fps = (durSec * srcFPS) / wallSec
	}

	var est6hMin float64
	if fps > 0 && parallelism > 0 {
		total6hFrames := 6.0 * 3600.0 * srcFPS
		est6hMin = total6hFrames / (fps * float64(parallelism)) / 60.0
	}

	return BenchRow{
		Sample:          sampleName,
		Encoder:         encoder,
		Preset:          presetLabel,
		CRF:             crf,
		SCM:             scm,
		Width:           probe.Width,
		Height:          probe.Height,
		SourceBitrateK:  round2(srcBitrateK),
		EncodedBitrateK: round2(encBitrateK),
		SizeRatioPct:    round2(sizeRatioPct),
		SavingsPct:      round2(savingsPct),
		WallClockSec:    round2(wallSec),
		FPS:             round2(fps),
		Est6hMinutes:    round2(est6hMin),
		VMAFMean:        round2(vmaf.Mean),
		VMAFHarmonic:    round2(vmaf.HarmonicMean),
		VMAFP5:          round2(vmaf.P5),
		VMAFP1:          round2(vmaf.P1),
	}, nil
}

func computeVMAF(ctx context.Context, ffmpegBin, distortedPath, referencePath, logJSONPath string, threads int) (vmafStats, error) {
	if threads <= 0 {
		threads = 4
	}
	escapedLog := escapeFilterValue(logJSONPath)
	filter := fmt.Sprintf(
		"[0:v]setpts=PTS-STARTPTS[dist];[1:v]setpts=PTS-STARTPTS[ref];[dist][ref]libvmaf=log_path=%s:log_fmt=json:n_threads=%d:shortest=1",
		escapedLog, threads,
	)

	args := []string{
		"-hide_banner", "-loglevel", "error",
		"-i", distortedPath,
		"-i", referencePath,
		"-lavfi", filter,
		"-f", "null", "-",
	}
	if err := runFFmpeg(ctx, ffmpegBin, args); err != nil {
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

// FormatBenchMarkdown renders bench results as a GitHub-flavored Markdown table.
func FormatBenchMarkdown(rows []BenchRow) string {
	var b strings.Builder
	b.WriteString("| Sample | Encoder | Preset | CRF | SCM | Src kbps | Out kbps | Ratio % | Savings % | FPS | Est 6h (min) | VMAF Mean | VMAF Harm | VMAF p5 | VMAF p1 |\n")
	b.WriteString("| :--- | :--- | :---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %d | %.0f | %.0f | %.1f%% | %.1f%% | %.2f | %.1f | %.2f | %.2f | %.2f | %.2f |\n",
			r.Sample,
			r.Encoder,
			r.Preset,
			r.CRF,
			r.SCM,
			r.SourceBitrateK,
			r.EncodedBitrateK,
			r.SizeRatioPct,
			r.SavingsPct,
			r.FPS,
			r.Est6hMinutes,
			r.VMAFMean,
			r.VMAFHarmonic,
			r.VMAFP5,
			r.VMAFP1,
		)
	}
	return b.String()
}

func discoverBenchSamples(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("transcode: read samples dir %q: %w", dir, err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(e.Name()))
		switch ext {
		case ".mp4", ".ts", ".mkv", ".m4s":
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(out)
	return out, nil
}

func escapeFilterValue(val string) string {
	r := strings.NewReplacer(
		`\`, `\\`,
		`:`, `\:`,
		`'`, `\'`,
	)
	return r.Replace(val)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
