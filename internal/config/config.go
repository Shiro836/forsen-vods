package config

import (
	"bufio"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Mode identifies the CLI subcommand so Validate only requires settings
// relevant to the active command.
type Mode string

const (
	ModeServe        Mode = "serve"
	ModeMigrate      Mode = "migrate"
	ModeBackfill     Mode = "backfill"
	ModeTranscode    Mode = "transcode"
	ModeExtractLinks Mode = "extract-links"
	ModeBench        Mode = "bench"
	ModeReap         Mode = "reap"
)

// Config holds all runtime configuration for forsen-vods.
type Config struct {
	// Core Server & Logging
	AppEnv              string
	HTTPAddr            string
	MetricsAddr         string
	GrafanaDashboardURL string
	PublicBaseURL       string
	LogLevel            string
	AutoMigrate         bool
	SessionSecret       string

	// PostgreSQL 17
	DatabaseURL string
	DBMaxConns  int32
	DBMinConns  int32

	// MinIO S3 Object Storage
	MinIOEndpoint           string
	MinIOAccessKey          string
	MinIOSecretKey          string
	MinIOBucket             string
	MinIOUseSSL             bool
	MinIORegion             string
	MediaPresignTTLSec      int
	NginxAccelCachePrefix   string
	NginxAccelNoCachePrefix string

	// Ephemeral Scratch Directory
	TmpDir        string
	TmpMinFreeGiB int

	// Twitch API, Turbo Playback & Strict Invariants
	TwitchChannelLogin      string
	TwitchBroadcasterID     string
	TwitchClientID          string
	TwitchClientSecret      string
	TwitchGQLClientID       string
	TwitchTurboOAuthToken   string
	TwitchAssertTurboAdFree bool
	TwitchMinSourceHeight   int
	TwitchProxyURL          string

	// Live Capture & VOD Backfill
	PollerIntervalSec   int
	HLSPollIntervalMS   int
	TokenRefreshLeadSec int
	DisconnectGraceSec  int
	BackfillConcurrency int

	// Live Chat & Emote Mirroring
	ChatChunkDurationMS     int64
	ChatTailFlushSec        int
	EmoteRefreshIntervalMin int
	JustLogBaseURL          string

	// Post-Stream Processing (WebP Sprites & Chapter-Adaptive AV1)
	TranscodeEnabled        bool
	TranscodeEncoder        string // "nvenc" (Ada multi-head av1_nvenc) | "svtav1" (CPU libsvtav1)
	TranscodeWorkers        int
	TranscodeChunkTargetSec int
	NVENCSlots              []int  // e.g. [0, 0, 1] = 2 heads on RTX 4090 + 1 head on RTX 4060 Ti
	NVENCPreset             string // e.g. p5
	NVENCTune               string // e.g. hq
	NVENCMultipass          string // e.g. disabled
	NVENCCQReact            int
	NVENCCQGame2D           int
	NVENCCQGame3D           int
	SVTAV1Preset            int
	SVTAV1LP                int
	SVTAV1CRFReact          int
	SVTAV1CRFGame2D         int
	SVTAV1CRFGame3D         int
	SVTAV1GOPSeconds        int
	TranscodeSampleVMAF     bool
	DeleteH264AfterAV1      bool
	H264RetentionHours      int
	SpriteIntervalSec       int
	SpriteNVDECGPU          int

	// VOD Cutter Engine
	CutMaxConcurrentCopy  int
	CutMaxConcurrentNVENC int
	CutNVENCGPUs          []int
	CutMaxDurationCopySec int
	CutMaxDurationH264Sec int
	CutTimeoutSec         int
	ClipRetentionHours    int

	// Links & Custom Segments Extraction
	YouTubeAPIKey           string
	LinksExtractEnabled     bool
	LinksHideMergeWindowSec int
	LinksMinPresenceSec     int
	VisionLLMURL            string
	VisionLLMModel          string
	VisionLLMAPIKey         string

	// External Binaries
	FFmpegBin  string
	FFprobeBin string
}

// Defaults returns a Config populated with documented defaults from .env.example.
func Defaults() Config {
	return Config{
		AppEnv:                  "production",
		HTTPAddr:                "127.0.0.1:8180",
		MetricsAddr:             ":8188",
		GrafanaDashboardURL:     "",
		PublicBaseURL:           "https://vods.forsen.fun",
		LogLevel:                "info",
		AutoMigrate:             true,
		DBMaxConns:              20,
		DBMinConns:              2,
		MinIOEndpoint:           "127.0.0.1:9000",
		MinIOBucket:             "forsen-vods",
		MinIOUseSSL:             false,
		MinIORegion:             "us-east-1",
		MediaPresignTTLSec:      60,
		NginxAccelCachePrefix:   "/_minio_cache",
		NginxAccelNoCachePrefix: "/_minio_nocache",
		TmpDir:                  "/tmp/forsen-vods",
		TmpMinFreeGiB:           15,
		TwitchChannelLogin:      "forsen",
		TwitchBroadcasterID:     "22484632",
		TwitchGQLClientID:       "kimne78kx3ncx6brgo4mv6wki5h1ko",
		TwitchAssertTurboAdFree: true,
		TwitchMinSourceHeight:   1080,
		PollerIntervalSec:       15,
		HLSPollIntervalMS:       1200,
		TokenRefreshLeadSec:     120,
		DisconnectGraceSec:      300,
		BackfillConcurrency:     8,
		ChatChunkDurationMS:     300000,
		ChatTailFlushSec:        20,
		EmoteRefreshIntervalMin: 30,
		JustLogBaseURL:          "https://logs.ivr.fi",
		TranscodeEnabled:        true,
		TranscodeEncoder:        "nvenc",
		TranscodeWorkers:        12,
		TranscodeChunkTargetSec: 90,
		NVENCSlots:              []int{0, 0, 0, 0, 1, 1},
		NVENCPreset:             "p5",
		NVENCTune:               "hq",
		NVENCMultipass:          "disabled",
		NVENCCQReact:            40,
		NVENCCQGame2D:           40,
		NVENCCQGame3D:           40,
		SVTAV1Preset:            5,
		SVTAV1LP:                2,
		SVTAV1CRFReact:          29,
		SVTAV1CRFGame2D:         26,
		SVTAV1CRFGame3D:         25,
		SVTAV1GOPSeconds:        4,
		TranscodeSampleVMAF:     false,
		DeleteH264AfterAV1:      true,
		H264RetentionHours:      24,
		SpriteIntervalSec:       15,
		SpriteNVDECGPU:          1,
		CutMaxConcurrentCopy:    4,
		CutMaxConcurrentNVENC:   2,
		CutNVENCGPUs:            []int{0, 1},
		CutMaxDurationCopySec:   0,
		CutMaxDurationH264Sec:   0,
		CutTimeoutSec:           1800,
		ClipRetentionHours:      24,
		YouTubeAPIKey:           "",
		LinksExtractEnabled:     true,
		LinksHideMergeWindowSec: 300,
		LinksMinPresenceSec:     4,
		FFmpegBin:               "ffmpeg",
		FFprobeBin:              "ffprobe",
	}
}

// Load reads configuration from the process environment, falling back to a local
// ".env" file (if present) for keys not already set in the environment.
func Load() (Config, error) {
	return LoadFile(".env")
}

// LoadFile reads configuration from the process environment and an optional
// dotenv file at path (ignored if the file does not exist).
func LoadFile(path string) (Config, error) {
	fileVars := map[string]string{}
	if path != "" {
		parsed, err := parseDotEnvFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return Config{}, fmt.Errorf("config: read %s: %w", path, err)
		}
		fileVars = parsed
	}

	lookup := func(key string) (string, bool) {
		if val, ok := os.LookupEnv(key); ok {
			return val, true
		}
		val, ok := fileVars[key]
		return val, ok
	}

	return LoadFromLookup(lookup)
}

// LoadForMode loads configuration and validates it for the given CLI mode.
func LoadForMode(mode Mode) (Config, error) {
	cfg, err := Load()
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(mode); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// LoadFromLookup constructs a Config from an arbitrary key lookup function.
func LoadFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := Defaults()
	var errs []string

	getStr := func(key string, dst *string) {
		if v, ok := lookup(key); ok {
			*dst = strings.TrimSpace(v)
		}
	}
	getBool := func(key string, dst *bool) {
		v, ok := lookup(key)
		if !ok || strings.TrimSpace(v) == "" {
			return
		}
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid bool %q", key, v))
			return
		}
		*dst = b
	}
	getInt := func(key string, dst *int) {
		v, ok := lookup(key)
		if !ok || strings.TrimSpace(v) == "" {
			return
		}
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid int %q", key, v))
			return
		}
		*dst = n
	}
	getInt32 := func(key string, dst *int32) {
		v, ok := lookup(key)
		if !ok || strings.TrimSpace(v) == "" {
			return
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 32)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid int32 %q", key, v))
			return
		}
		*dst = int32(n)
	}
	getInt64 := func(key string, dst *int64) {
		v, ok := lookup(key)
		if !ok || strings.TrimSpace(v) == "" {
			return
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid int64 %q", key, v))
			return
		}
		*dst = n
	}
	getIntSlice := func(key string, dst *[]int) {
		v, ok := lookup(key)
		if !ok || strings.TrimSpace(v) == "" {
			return
		}
		parts := strings.Split(v, ",")
		out := make([]int, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			n, err := strconv.Atoi(p)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s: invalid int element %q", key, p))
				return
			}
			out = append(out, n)
		}
		*dst = out
	}

	// Core Server & Logging
	getStr("APP_ENV", &cfg.AppEnv)
	getStr("HTTP_ADDR", &cfg.HTTPAddr)
	getStr("METRICS_ADDR", &cfg.MetricsAddr)
	getStr("GRAFANA_DASHBOARD_URL", &cfg.GrafanaDashboardURL)
	getStr("PUBLIC_BASE_URL", &cfg.PublicBaseURL)
	getStr("LOG_LEVEL", &cfg.LogLevel)
	getBool("AUTO_MIGRATE", &cfg.AutoMigrate)
	getStr("SESSION_SECRET", &cfg.SessionSecret)

	// PostgreSQL 17
	getStr("DATABASE_URL", &cfg.DatabaseURL)
	getInt32("DB_MAX_CONNS", &cfg.DBMaxConns)
	getInt32("DB_MIN_CONNS", &cfg.DBMinConns)

	// MinIO
	getStr("MINIO_ENDPOINT", &cfg.MinIOEndpoint)
	getStr("MINIO_ACCESS_KEY", &cfg.MinIOAccessKey)
	getStr("MINIO_SECRET_KEY", &cfg.MinIOSecretKey)
	getStr("MINIO_BUCKET", &cfg.MinIOBucket)
	getBool("MINIO_USE_SSL", &cfg.MinIOUseSSL)
	getStr("MINIO_REGION", &cfg.MinIORegion)
	getInt("MEDIA_PRESIGN_TTL_SEC", &cfg.MediaPresignTTLSec)
	getStr("NGINX_ACCEL_CACHE_PREFIX", &cfg.NginxAccelCachePrefix)
	getStr("NGINX_ACCEL_NOCACHE_PREFIX", &cfg.NginxAccelNoCachePrefix)

	// Scratch
	getStr("TMP_DIR", &cfg.TmpDir)
	getInt("TMP_MIN_FREE_GIB", &cfg.TmpMinFreeGiB)

	// Twitch
	getStr("TWITCH_CHANNEL_LOGIN", &cfg.TwitchChannelLogin)
	getStr("TWITCH_BROADCASTER_ID", &cfg.TwitchBroadcasterID)
	getStr("TWITCH_CLIENT_ID", &cfg.TwitchClientID)
	getStr("TWITCH_CLIENT_SECRET", &cfg.TwitchClientSecret)
	getStr("TWITCH_GQL_CLIENT_ID", &cfg.TwitchGQLClientID)
	getStr("TWITCH_TURBO_OAUTH_TOKEN", &cfg.TwitchTurboOAuthToken)
	getBool("TWITCH_ASSERT_TURBO_AD_FREE", &cfg.TwitchAssertTurboAdFree)
	getInt("TWITCH_MIN_SOURCE_HEIGHT", &cfg.TwitchMinSourceHeight)
	getStr("TWITCH_PROXY_URL", &cfg.TwitchProxyURL)

	// Live Capture & Backfill
	getInt("POLLER_INTERVAL_SEC", &cfg.PollerIntervalSec)
	getInt("HLS_POLL_INTERVAL_MS", &cfg.HLSPollIntervalMS)
	getInt("TOKEN_REFRESH_LEAD_SEC", &cfg.TokenRefreshLeadSec)
	getInt("DISCONNECT_GRACE_SEC", &cfg.DisconnectGraceSec)
	getInt("BACKFILL_CONCURRENCY", &cfg.BackfillConcurrency)

	// Chat & Emotes
	getInt64("CHAT_CHUNK_DURATION_MS", &cfg.ChatChunkDurationMS)
	getInt("CHAT_TAIL_FLUSH_SEC", &cfg.ChatTailFlushSec)
	getInt("EMOTE_REFRESH_INTERVAL_MIN", &cfg.EmoteRefreshIntervalMin)
	getStr("JUSTLOG_BASE_URL", &cfg.JustLogBaseURL)

	// Post-Stream Processing
	getBool("TRANSCODE_ENABLED", &cfg.TranscodeEnabled)
	getStr("TRANSCODE_ENCODER", &cfg.TranscodeEncoder)
	getInt("TRANSCODE_WORKERS", &cfg.TranscodeWorkers)
	getInt("TRANSCODE_CHUNK_TARGET_SEC", &cfg.TranscodeChunkTargetSec)
	getIntSlice("NVENC_SLOTS", &cfg.NVENCSlots)
	getStr("NVENC_PRESET", &cfg.NVENCPreset)
	getStr("NVENC_TUNE", &cfg.NVENCTune)
	getStr("NVENC_MULTIPASS", &cfg.NVENCMultipass)
	getInt("NVENC_CQ_REACT", &cfg.NVENCCQReact)
	getInt("NVENC_CQ_GAME_2D", &cfg.NVENCCQGame2D)
	getInt("NVENC_CQ_GAME_3D", &cfg.NVENCCQGame3D)
	getInt("SVTAV1_PRESET", &cfg.SVTAV1Preset)
	getInt("SVTAV1_LP", &cfg.SVTAV1LP)
	getInt("SVTAV1_CRF_REACT", &cfg.SVTAV1CRFReact)
	getInt("SVTAV1_CRF_GAME_2D", &cfg.SVTAV1CRFGame2D)
	getInt("SVTAV1_CRF_GAME_3D", &cfg.SVTAV1CRFGame3D)
	getInt("SVTAV1_GOP_SECONDS", &cfg.SVTAV1GOPSeconds)
	getBool("TRANSCODE_SAMPLE_VMAF", &cfg.TranscodeSampleVMAF)
	getBool("DELETE_H264_AFTER_AV1", &cfg.DeleteH264AfterAV1)
	getInt("H264_RETENTION_HOURS", &cfg.H264RetentionHours)
	getInt("SPRITE_INTERVAL_SEC", &cfg.SpriteIntervalSec)
	getInt("SPRITE_NVDEC_GPU", &cfg.SpriteNVDECGPU)

	// Cutter
	getInt("CUT_MAX_CONCURRENT_COPY", &cfg.CutMaxConcurrentCopy)
	getInt("CUT_MAX_CONCURRENT_NVENC", &cfg.CutMaxConcurrentNVENC)
	getIntSlice("CUT_NVENC_GPUS", &cfg.CutNVENCGPUs)
	getInt("CUT_MAX_DURATION_COPY_SEC", &cfg.CutMaxDurationCopySec)
	getInt("CUT_MAX_DURATION_H264_SEC", &cfg.CutMaxDurationH264Sec)
	getInt("CUT_TIMEOUT_SEC", &cfg.CutTimeoutSec)
	getInt("CLIP_RETENTION_HOURS", &cfg.ClipRetentionHours)

	// Links & Custom Segments Extraction
	getStr("YOUTUBE_API_KEY", &cfg.YouTubeAPIKey)
	getBool("LINKS_EXTRACT_ENABLED", &cfg.LinksExtractEnabled)
	getInt("LINKS_HIDE_MERGE_WINDOW_SEC", &cfg.LinksHideMergeWindowSec)
	getInt("LINKS_MIN_PRESENCE_SEC", &cfg.LinksMinPresenceSec)
	getStr("VISION_LLM_URL", &cfg.VisionLLMURL)
	getStr("VISION_LLM_MODEL", &cfg.VisionLLMModel)
	getStr("VISION_LLM_API_KEY", &cfg.VisionLLMAPIKey)

	// External Binaries
	getStr("FFMPEG_BIN", &cfg.FFmpegBin)
	getStr("FFPROBE_BIN", &cfg.FFprobeBin)

	// Normalize common formatting quirks
	cfg.LogLevel = strings.ToLower(cfg.LogLevel)
	cfg.PublicBaseURL = strings.TrimRight(cfg.PublicBaseURL, "/")
	cfg.NginxAccelCachePrefix = strings.TrimRight(cfg.NginxAccelCachePrefix, "/")
	cfg.NginxAccelNoCachePrefix = strings.TrimRight(cfg.NginxAccelNoCachePrefix, "/")
	cfg.TwitchChannelLogin = strings.ToLower(cfg.TwitchChannelLogin)
	if strings.HasPrefix(cfg.TwitchTurboOAuthToken, "OAuth ") {
		cfg.TwitchTurboOAuthToken = strings.TrimSpace(strings.TrimPrefix(cfg.TwitchTurboOAuthToken, "OAuth "))
	}

	if len(errs) > 0 {
		return Config{}, fmt.Errorf("config parse errors: %s", strings.Join(errs, "; "))
	}
	return cfg, nil
}

// Validate checks invariants for the specified CLI mode. If mode is empty,
// ModeServe (full daemon validation) is assumed.
func (c Config) Validate(mode Mode) error {
	if mode == "" {
		mode = ModeServe
	}

	var errs []string
	isProd := strings.EqualFold(c.AppEnv, "production")

	requireNonEmpty := func(name, val string) {
		if strings.TrimSpace(val) == "" {
			errs = append(errs, fmt.Sprintf("%s is required", name))
			return
		}
		if isProd && strings.HasPrefix(val, "CHANGE_ME_") {
			errs = append(errs, fmt.Sprintf("%s still contains placeholder value", name))
		}
	}

	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Sprintf("LOG_LEVEL must be one of debug|info|warn|error, got %q", c.LogLevel))
	}

	validateDB := func() {
		requireNonEmpty("DATABASE_URL", c.DatabaseURL)
		if isProd && strings.Contains(c.DatabaseURL, "CHANGE_ME_") {
			errs = append(errs, "DATABASE_URL still contains placeholder password")
		}
		if c.DBMinConns < 0 {
			errs = append(errs, fmt.Sprintf("DB_MIN_CONNS must be >= 0, got %d", c.DBMinConns))
		}
		if c.DBMaxConns < 1 {
			errs = append(errs, fmt.Sprintf("DB_MAX_CONNS must be >= 1, got %d", c.DBMaxConns))
		}
		if c.DBMaxConns < c.DBMinConns {
			errs = append(errs, fmt.Sprintf("DB_MAX_CONNS (%d) must be >= DB_MIN_CONNS (%d)", c.DBMaxConns, c.DBMinConns))
		}
	}

	validateMinIO := func() {
		requireNonEmpty("MINIO_ENDPOINT", c.MinIOEndpoint)
		requireNonEmpty("MINIO_ACCESS_KEY", c.MinIOAccessKey)
		requireNonEmpty("MINIO_SECRET_KEY", c.MinIOSecretKey)
		requireNonEmpty("MINIO_BUCKET", c.MinIOBucket)
		requireNonEmpty("MINIO_REGION", c.MinIORegion)
		if c.MediaPresignTTLSec < 1 {
			errs = append(errs, fmt.Sprintf("MEDIA_PRESIGN_TTL_SEC must be >= 1, got %d", c.MediaPresignTTLSec))
		}
		if !strings.HasPrefix(c.NginxAccelCachePrefix, "/") {
			errs = append(errs, fmt.Sprintf("NGINX_ACCEL_CACHE_PREFIX must start with '/', got %q", c.NginxAccelCachePrefix))
		}
		if !strings.HasPrefix(c.NginxAccelNoCachePrefix, "/") {
			errs = append(errs, fmt.Sprintf("NGINX_ACCEL_NOCACHE_PREFIX must start with '/', got %q", c.NginxAccelNoCachePrefix))
		}
	}

	validateTmp := func() {
		if strings.TrimSpace(c.TmpDir) == "" {
			errs = append(errs, "TMP_DIR is required")
		} else {
			clean := filepath.Clean(c.TmpDir)
			if !filepath.IsAbs(clean) {
				errs = append(errs, fmt.Sprintf("TMP_DIR must be an absolute path, got %q", c.TmpDir))
			}
			if clean == "/" {
				errs = append(errs, "TMP_DIR must not be '/'")
			}
		}
		if c.TmpMinFreeGiB < 1 {
			errs = append(errs, fmt.Sprintf("TMP_MIN_FREE_GIB must be >= 1, got %d", c.TmpMinFreeGiB))
		}
	}

	validateTwitch := func(requireTurboToken bool) {
		requireNonEmpty("TWITCH_CHANNEL_LOGIN", c.TwitchChannelLogin)
		requireNonEmpty("TWITCH_BROADCASTER_ID", c.TwitchBroadcasterID)
		requireNonEmpty("TWITCH_CLIENT_ID", c.TwitchClientID)
		requireNonEmpty("TWITCH_CLIENT_SECRET", c.TwitchClientSecret)
		requireNonEmpty("TWITCH_GQL_CLIENT_ID", c.TwitchGQLClientID)
		if p := strings.TrimSpace(c.TwitchProxyURL); p != "" {
			u, err := url.Parse(p)
			if err != nil || u.Host == "" {
				errs = append(errs, fmt.Sprintf("TWITCH_PROXY_URL must be a valid proxy URL (e.g. http://host:port or socks5://host:port), got %q", p))
			} else {
				switch strings.ToLower(u.Scheme) {
				case "http", "https", "socks5", "socks5h":
				default:
					errs = append(errs, fmt.Sprintf("TWITCH_PROXY_URL scheme must be http, https, socks5, or socks5h, got %q", u.Scheme))
				}
			}
		}
		if requireTurboToken {
			if isProd && !c.TwitchAssertTurboAdFree {
				errs = append(errs, "TWITCH_ASSERT_TURBO_AD_FREE must be true in production")
			}
			if c.TwitchAssertTurboAdFree {
				requireNonEmpty("TWITCH_TURBO_OAUTH_TOKEN", c.TwitchTurboOAuthToken)
			}
		}
		if c.TwitchMinSourceHeight < 1080 {
			errs = append(errs, fmt.Sprintf("TWITCH_MIN_SOURCE_HEIGHT must be >= 1080, got %d", c.TwitchMinSourceHeight))
		}
		if c.ChatChunkDurationMS < 1000 {
			errs = append(errs, fmt.Sprintf("CHAT_CHUNK_DURATION_MS must be >= 1000, got %d", c.ChatChunkDurationMS))
		}
	}

	validateSVTAV1 := func() {
		if c.SVTAV1Preset < 0 || c.SVTAV1Preset > 13 {
			errs = append(errs, fmt.Sprintf("SVTAV1_PRESET must be in 0..13, got %d", c.SVTAV1Preset))
		}
		if c.SVTAV1LP < 0 || c.SVTAV1LP > 6 {
			errs = append(errs, fmt.Sprintf("SVTAV1_LP must be in 0..6, got %d", c.SVTAV1LP))
		}
		for name, crf := range map[string]int{
			"SVTAV1_CRF_REACT":   c.SVTAV1CRFReact,
			"SVTAV1_CRF_GAME_2D": c.SVTAV1CRFGame2D,
			"SVTAV1_CRF_GAME_3D": c.SVTAV1CRFGame3D,
		} {
			if crf < 1 || crf > 63 {
				errs = append(errs, fmt.Sprintf("%s must be in 1..63, got %d", name, crf))
			}
		}
		if c.SVTAV1GOPSeconds < 1 {
			errs = append(errs, fmt.Sprintf("SVTAV1_GOP_SECONDS must be >= 1, got %d", c.SVTAV1GOPSeconds))
		}
		requireNonEmpty("FFMPEG_BIN", c.FFmpegBin)
		requireNonEmpty("FFPROBE_BIN", c.FFprobeBin)
	}

	validateTranscode := func() {
		validateSVTAV1()
		switch strings.ToLower(strings.TrimSpace(c.TranscodeEncoder)) {
		case "nvenc", "svtav1":
		default:
			errs = append(errs, fmt.Sprintf("TRANSCODE_ENCODER must be 'nvenc' or 'svtav1', got %q", c.TranscodeEncoder))
		}
		if strings.EqualFold(strings.TrimSpace(c.TranscodeEncoder), "nvenc") {
			if len(c.NVENCSlots) == 0 {
				errs = append(errs, "NVENC_SLOTS must contain at least one GPU index when TRANSCODE_ENCODER=nvenc")
			}
			for _, g := range c.NVENCSlots {
				if g < 0 {
					errs = append(errs, fmt.Sprintf("NVENC_SLOTS contains negative GPU index %d", g))
				}
			}
			for name, cq := range map[string]int{
				"NVENC_CQ_REACT":   c.NVENCCQReact,
				"NVENC_CQ_GAME_2D": c.NVENCCQGame2D,
				"NVENC_CQ_GAME_3D": c.NVENCCQGame3D,
			} {
				if cq < 1 || cq > 63 {
					errs = append(errs, fmt.Sprintf("%s must be in 1..63, got %d", name, cq))
				}
			}
		}
		if c.TranscodeWorkers < 1 {
			errs = append(errs, fmt.Sprintf("TRANSCODE_WORKERS must be >= 1, got %d", c.TranscodeWorkers))
		}
		if c.TranscodeChunkTargetSec < 10 {
			errs = append(errs, fmt.Sprintf("TRANSCODE_CHUNK_TARGET_SEC must be >= 10, got %d", c.TranscodeChunkTargetSec))
		}
		if c.SpriteIntervalSec < 1 {
			errs = append(errs, fmt.Sprintf("SPRITE_INTERVAL_SEC must be >= 1, got %d", c.SpriteIntervalSec))
		}
		if c.SpriteNVDECGPU < -1 {
			errs = append(errs, fmt.Sprintf("SPRITE_NVDEC_GPU must be >= -1 (-1 = CPU keyframe decode), got %d", c.SpriteNVDECGPU))
		}
		if c.H264RetentionHours < 0 {
			errs = append(errs, fmt.Sprintf("H264_RETENTION_HOURS must be >= 0, got %d", c.H264RetentionHours))
		}
	}

	validateCutter := func() {
		if c.CutMaxConcurrentCopy < 1 {
			errs = append(errs, fmt.Sprintf("CUT_MAX_CONCURRENT_COPY must be >= 1, got %d", c.CutMaxConcurrentCopy))
		}
		if c.CutMaxConcurrentNVENC < 1 {
			errs = append(errs, fmt.Sprintf("CUT_MAX_CONCURRENT_NVENC must be >= 1, got %d", c.CutMaxConcurrentNVENC))
		}
		if len(c.CutNVENCGPUs) == 0 {
			errs = append(errs, "CUT_NVENC_GPUS must contain at least one GPU index")
		}
		for _, gpu := range c.CutNVENCGPUs {
			if gpu < 0 {
				errs = append(errs, fmt.Sprintf("CUT_NVENC_GPUS contains negative GPU index %d", gpu))
			}
		}
		if c.CutMaxDurationCopySec < 0 {
			errs = append(errs, fmt.Sprintf("CUT_MAX_DURATION_COPY_SEC must be >= 0 (0 = unlimited), got %d", c.CutMaxDurationCopySec))
		}
		if c.CutMaxDurationH264Sec < 0 {
			errs = append(errs, fmt.Sprintf("CUT_MAX_DURATION_H264_SEC must be >= 0 (0 = unlimited), got %d", c.CutMaxDurationH264Sec))
		}
		if c.CutTimeoutSec < 10 {
			errs = append(errs, fmt.Sprintf("CUT_TIMEOUT_SEC must be >= 10, got %d", c.CutTimeoutSec))
		}
		if c.ClipRetentionHours < 1 {
			errs = append(errs, fmt.Sprintf("CLIP_RETENTION_HOURS must be >= 1, got %d", c.ClipRetentionHours))
		}
	}

	validateVisionURL := func() {
		if raw := strings.TrimSpace(c.VisionLLMURL); raw != "" {
			u, err := url.Parse(raw)
			if err != nil || u.Host == "" {
				errs = append(errs, fmt.Sprintf("VISION_LLM_URL must be a valid http/https URL, got %q", raw))
			} else {
				switch strings.ToLower(u.Scheme) {
				case "http", "https":
				default:
					errs = append(errs, fmt.Sprintf("VISION_LLM_URL scheme must be http or https, got %q", u.Scheme))
				}
			}
		}
	}

	switch mode {
	case ModeMigrate:
		validateDB()
	case ModeBench:
		validateTmp()
		validateSVTAV1()
	case ModeReap:
		validateDB()
		validateMinIO()
		validateTmp()
		if c.H264RetentionHours < 0 {
			errs = append(errs, fmt.Sprintf("H264_RETENTION_HOURS must be >= 0, got %d", c.H264RetentionHours))
		}
		if c.ClipRetentionHours < 1 {
			errs = append(errs, fmt.Sprintf("CLIP_RETENTION_HOURS must be >= 1, got %d", c.ClipRetentionHours))
		}
	case ModeTranscode:
		validateDB()
		validateMinIO()
		validateTmp()
		validateTranscode()
	case ModeExtractLinks:
		validateDB()
		validateMinIO()
		validateTmp()
		requireNonEmpty("FFMPEG_BIN", c.FFmpegBin)
		if c.LinksHideMergeWindowSec < 0 {
			errs = append(errs, fmt.Sprintf("LINKS_HIDE_MERGE_WINDOW_SEC must be >= 0, got %d", c.LinksHideMergeWindowSec))
		}
		if c.LinksMinPresenceSec < 1 {
			errs = append(errs, fmt.Sprintf("LINKS_MIN_PRESENCE_SEC must be >= 1, got %d", c.LinksMinPresenceSec))
		}
		if c.LinksExtractEnabled {
			requireNonEmpty("VISION_LLM_URL", c.VisionLLMURL)
			requireNonEmpty("VISION_LLM_MODEL", c.VisionLLMModel)
		}
		validateVisionURL()
	case ModeBackfill:
		validateDB()
		validateMinIO()
		validateTmp()
		validateTwitch(false)
		if c.BackfillConcurrency < 1 {
			errs = append(errs, fmt.Sprintf("BACKFILL_CONCURRENCY must be >= 1, got %d", c.BackfillConcurrency))
		}
	case ModeServe:
		requireNonEmpty("HTTP_ADDR", c.HTTPAddr)
		requireNonEmpty("PUBLIC_BASE_URL", c.PublicBaseURL)
		requireNonEmpty("SESSION_SECRET", c.SessionSecret)
		if raw := strings.TrimSpace(c.GrafanaDashboardURL); raw != "" {
			u, err := url.Parse(raw)
			if err != nil || u.Host == "" {
				errs = append(errs, fmt.Sprintf("GRAFANA_DASHBOARD_URL must be a valid http/https URL, got %q", raw))
			} else {
				switch strings.ToLower(u.Scheme) {
				case "http", "https":
				default:
					errs = append(errs, fmt.Sprintf("GRAFANA_DASHBOARD_URL scheme must be http or https, got %q", u.Scheme))
				}
			}
		}
		validateDB()
		validateMinIO()
		validateTmp()
		validateTwitch(true)
		if c.PollerIntervalSec < 5 {
			errs = append(errs, fmt.Sprintf("POLLER_INTERVAL_SEC must be >= 5, got %d", c.PollerIntervalSec))
		}
		if c.HLSPollIntervalMS < 250 {
			errs = append(errs, fmt.Sprintf("HLS_POLL_INTERVAL_MS must be >= 250, got %d", c.HLSPollIntervalMS))
		}
		if c.TokenRefreshLeadSec < 15 {
			errs = append(errs, fmt.Sprintf("TOKEN_REFRESH_LEAD_SEC must be >= 15, got %d", c.TokenRefreshLeadSec))
		}
		if c.DisconnectGraceSec < 10 {
			errs = append(errs, fmt.Sprintf("DISCONNECT_GRACE_SEC must be >= 10, got %d", c.DisconnectGraceSec))
		}
		if c.BackfillConcurrency < 1 {
			errs = append(errs, fmt.Sprintf("BACKFILL_CONCURRENCY must be >= 1, got %d", c.BackfillConcurrency))
		}
		if c.ChatTailFlushSec < 1 {
			errs = append(errs, fmt.Sprintf("CHAT_TAIL_FLUSH_SEC must be >= 1, got %d", c.ChatTailFlushSec))
		}
		if c.EmoteRefreshIntervalMin < 1 {
			errs = append(errs, fmt.Sprintf("EMOTE_REFRESH_INTERVAL_MIN must be >= 1, got %d", c.EmoteRefreshIntervalMin))
		}
		validateTranscode()
		validateCutter()
		if c.LinksHideMergeWindowSec < 0 {
			errs = append(errs, fmt.Sprintf("LINKS_HIDE_MERGE_WINDOW_SEC must be >= 0, got %d", c.LinksHideMergeWindowSec))
		}
		if c.LinksMinPresenceSec < 1 {
			errs = append(errs, fmt.Sprintf("LINKS_MIN_PRESENCE_SEC must be >= 1, got %d", c.LinksMinPresenceSec))
		}
		if c.LinksExtractEnabled && isProd {
			requireNonEmpty("VISION_LLM_URL", c.VisionLLMURL)
			requireNonEmpty("VISION_LLM_MODEL", c.VisionLLMModel)
		}
		validateVisionURL()
	default:
		errs = append(errs, fmt.Sprintf("unknown validation mode %q", mode))
	}

	if len(errs) > 0 {
		return fmt.Errorf("invalid config for mode %q: %s", mode, strings.Join(errs, "; "))
	}
	return nil
}

// Duration helpers.
func (c Config) MediaPresignTTL() time.Duration      { return time.Duration(c.MediaPresignTTLSec) * time.Second }
func (c Config) PollerInterval() time.Duration       { return time.Duration(c.PollerIntervalSec) * time.Second }
func (c Config) HLSPollInterval() time.Duration      { return time.Duration(c.HLSPollIntervalMS) * time.Millisecond }
func (c Config) TokenRefreshLead() time.Duration     { return time.Duration(c.TokenRefreshLeadSec) * time.Second }
func (c Config) DisconnectGrace() time.Duration      { return time.Duration(c.DisconnectGraceSec) * time.Second }
func (c Config) ChatTailFlush() time.Duration        { return time.Duration(c.ChatTailFlushSec) * time.Second }
func (c Config) EmoteRefreshInterval() time.Duration { return time.Duration(c.EmoteRefreshIntervalMin) * time.Minute }
func (c Config) H264Retention() time.Duration        { return time.Duration(c.H264RetentionHours) * time.Hour }
func (c Config) CutTimeout() time.Duration           { return time.Duration(c.CutTimeoutSec) * time.Second }
func (c Config) ClipRetention() time.Duration        { return time.Duration(c.ClipRetentionHours) * time.Hour }
func (c Config) LinksHideMergeWindow() time.Duration { return time.Duration(c.LinksHideMergeWindowSec) * time.Second }
func (c Config) LinksMinPresence() time.Duration     { return time.Duration(c.LinksMinPresenceSec) * time.Second }

func parseDotEnvFile(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	out := make(map[string]string)
	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		idx := strings.IndexByte(line, '=')
		if idx <= 0 {
			return nil, fmt.Errorf("line %d: expected KEY=VALUE", lineNo)
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])

		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		} else if commentIdx := strings.Index(val, " #"); commentIdx >= 0 {
			val = strings.TrimSpace(val[:commentIdx])
		}
		out[key] = val
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
