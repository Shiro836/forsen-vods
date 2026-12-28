package config

import (
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
)

// Validate checks invariants for the specified CLI mode. If mode is empty,
// ModeServe (full daemon validation) is assumed.
func (c Config) Validate(mode Mode) error {
	if mode == "" {
		mode = ModeServe
	}

	isProd := strings.EqualFold(c.AppEnv, "production")
	var errs []string
	errs = append(errs, c.ServerConfig.validateLogLevel()...)

	switch mode {
	case ModeMigrate:
		errs = append(errs, c.DBConfig.validate(isProd)...)
	case ModeBench:
		errs = append(errs, c.ScratchConfig.validate()...)
		errs = append(errs, c.TranscodeConfig.validateSVTAV1()...)
		errs = append(errs, c.MediaToolsConfig.validate(isProd, true)...)
	case ModeReap:
		errs = append(errs, c.DBConfig.validate(isProd)...)
		errs = append(errs, c.StorageConfig.validate(isProd)...)
		errs = append(errs, c.ScratchConfig.validate()...)
		if c.H264RetentionHours < 0 {
			errs = append(errs, fmt.Sprintf("H264_RETENTION_HOURS must be >= 0, got %d", c.H264RetentionHours))
		}
		if c.ClipRetentionHours < 1 {
			errs = append(errs, fmt.Sprintf("CLIP_RETENTION_HOURS must be >= 1, got %d", c.ClipRetentionHours))
		}
	case ModeTranscode:
		errs = append(errs, c.DBConfig.validate(isProd)...)
		errs = append(errs, c.StorageConfig.validate(isProd)...)
		errs = append(errs, c.ScratchConfig.validate()...)
		errs = append(errs, c.TranscodeConfig.validateFull()...)
		errs = append(errs, c.MediaToolsConfig.validate(isProd, true)...)
	case ModeExtractLinks:
		errs = append(errs, c.DBConfig.validate(isProd)...)
		errs = append(errs, c.StorageConfig.validate(isProd)...)
		errs = append(errs, c.ScratchConfig.validate()...)
		errs = append(errs, c.MediaToolsConfig.validate(isProd, false)...)
		errs = append(errs, c.LinksConfig.validate(isProd, c.LinksExtractEnabled)...)
	case ModeBackfill:
		errs = append(errs, c.DBConfig.validate(isProd)...)
		errs = append(errs, c.StorageConfig.validate(isProd)...)
		errs = append(errs, c.ScratchConfig.validate()...)
		errs = append(errs, c.TwitchConfig.validateBase(isProd, false)...)
		errs = append(errs, c.TwitchTrackerConfig.validate()...)
		errs = append(errs, c.ChatConfig.validateBase()...)
		if c.BackfillConcurrency < 1 {
			errs = append(errs, fmt.Sprintf("BACKFILL_CONCURRENCY must be >= 1, got %d", c.BackfillConcurrency))
		}
	case ModeServe:
		errs = append(errs, c.ServerConfig.validateServe(isProd)...)
		errs = append(errs, c.DBConfig.validate(isProd)...)
		errs = append(errs, c.StorageConfig.validate(isProd)...)
		errs = append(errs, c.ScratchConfig.validate()...)
		errs = append(errs, c.TwitchConfig.validateBase(isProd, true)...)
		errs = append(errs, c.TwitchConfig.validateServeTimings()...)
		errs = append(errs, c.TwitchTrackerConfig.validate()...)
		errs = append(errs, c.ChatConfig.validateBase()...)
		errs = append(errs, c.ChatConfig.validateServe()...)
		errs = append(errs, c.TranscodeConfig.validateFull()...)
		errs = append(errs, c.MediaToolsConfig.validate(isProd, true)...)
		errs = append(errs, c.CutterConfig.validate()...)
		errs = append(errs, c.LinksConfig.validate(isProd, c.LinksExtractEnabled && isProd)...)
	default:
		errs = append(errs, fmt.Sprintf("unknown validation mode %q", mode))
	}

	if len(errs) > 0 {
		return fmt.Errorf("invalid config for mode %q: %s", mode, strings.Join(errs, "; "))
	}
	return nil
}

func requireNonEmpty(errs *[]string, isProd bool, name, val string) {
	if strings.TrimSpace(val) == "" {
		*errs = append(*errs, fmt.Sprintf("%s is required", name))
		return
	}
	if isProd && strings.HasPrefix(val, "CHANGE_ME_") {
		*errs = append(*errs, fmt.Sprintf("%s still contains placeholder value", name))
	}
}

func validateHTTPURL(errs *[]string, name, raw string) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		*errs = append(*errs, fmt.Sprintf("%s must be a valid http/https URL, got %q", name, raw))
		return
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
	default:
		*errs = append(*errs, fmt.Sprintf("%s scheme must be http or https, got %q", name, u.Scheme))
	}
}

func (c TwitchTrackerConfig) validate() []string {
	if !c.TwitchTrackerEnabled {
		return nil
	}
	if c.TwitchTrackerSolveTimeoutSec < 10 {
		return []string{fmt.Sprintf("TWITCHTRACKER_SOLVE_TIMEOUT_SEC must be >= 10, got %d", c.TwitchTrackerSolveTimeoutSec)}
	}
	return nil
}

func (c ServerConfig) validateLogLevel() []string {
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
		return nil
	default:
		return []string{fmt.Sprintf("LOG_LEVEL must be one of debug|info|warn|error, got %q", c.LogLevel)}
	}
}

func (c ServerConfig) validateServe(isProd bool) []string {
	var errs []string
	requireNonEmpty(&errs, isProd, "HTTP_ADDR", c.HTTPAddr)
	requireNonEmpty(&errs, isProd, "PUBLIC_BASE_URL", c.PublicBaseURL)
	validateHTTPURL(&errs, "PUBLIC_BASE_URL", c.PublicBaseURL)
	requireNonEmpty(&errs, isProd, "SESSION_SECRET", c.SessionSecret)
	if isProd && strings.TrimSpace(c.SessionSecret) != "" && len(strings.TrimSpace(c.SessionSecret)) < 32 {
		errs = append(errs, "SESSION_SECRET must be at least 32 characters in production")
	}
	validateHTTPURL(&errs, "GRAFANA_DASHBOARD_URL", c.GrafanaDashboardURL)
	return errs
}

func (c DBConfig) validate(isProd bool) []string {
	var errs []string
	requireNonEmpty(&errs, isProd, "DATABASE_URL", c.DatabaseURL)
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
	return errs
}

func (c StorageConfig) validate(isProd bool) []string {
	var errs []string
	requireNonEmpty(&errs, isProd, "MINIO_ENDPOINT", c.MinIOEndpoint)
	requireNonEmpty(&errs, isProd, "MINIO_ACCESS_KEY", c.MinIOAccessKey)
	requireNonEmpty(&errs, isProd, "MINIO_SECRET_KEY", c.MinIOSecretKey)
	requireNonEmpty(&errs, isProd, "MINIO_BUCKET", c.MinIOBucket)
	requireNonEmpty(&errs, isProd, "MINIO_REGION", c.MinIORegion)
	if c.MediaPresignTTLSec < 1 {
		errs = append(errs, fmt.Sprintf("MEDIA_PRESIGN_TTL_SEC must be >= 1, got %d", c.MediaPresignTTLSec))
	}
	if c.NginxAccelCachePrefix == "" {
		if isProd {
			errs = append(errs, "NGINX_ACCEL_CACHE_PREFIX is required in production")
		}
	} else if !strings.HasPrefix(c.NginxAccelCachePrefix, "/") {
		errs = append(errs, fmt.Sprintf("NGINX_ACCEL_CACHE_PREFIX must start with '/', got %q", c.NginxAccelCachePrefix))
	}
	if c.NginxAccelNoCachePrefix == "" {
		if isProd {
			errs = append(errs, "NGINX_ACCEL_NOCACHE_PREFIX is required in production")
		}
	} else if !strings.HasPrefix(c.NginxAccelNoCachePrefix, "/") {
		errs = append(errs, fmt.Sprintf("NGINX_ACCEL_NOCACHE_PREFIX must start with '/', got %q", c.NginxAccelNoCachePrefix))
	}
	return errs
}

func (c ScratchConfig) validate() []string {
	var errs []string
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
	return errs
}

func validateProxyURL(errs *[]string, name, raw string) {
	p := strings.TrimSpace(raw)
	if p == "" {
		return
	}
	u, err := url.Parse(p)
	if err != nil || u.Host == "" {
		*errs = append(*errs, fmt.Sprintf("%s must be a valid proxy URL (e.g. http://host:port or socks5://host:port), got %q", name, p))
		return
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https", "socks5", "socks5h":
	default:
		*errs = append(*errs, fmt.Sprintf("%s scheme must be http, https, socks5, or socks5h, got %q", name, u.Scheme))
	}
}

func validateProxyURLList(errs *[]string, name, raw string) {
	if strings.TrimSpace(raw) == "" {
		return
	}
	for _, entry := range strings.Split(raw, ",") {
		p := strings.TrimSpace(entry)
		if p == "" || strings.EqualFold(p, "direct") {
			continue
		}
		validateProxyURL(errs, name, p)
	}
}

func (c TwitchConfig) validateBase(isProd, requireTurboToken bool) []string {
	var errs []string
	requireNonEmpty(&errs, isProd, "TWITCH_CHANNEL_LOGIN", c.TwitchChannelLogin)
	requireNonEmpty(&errs, isProd, "TWITCH_BROADCASTER_ID", c.TwitchBroadcasterID)
	requireNonEmpty(&errs, isProd, "TWITCH_CLIENT_ID", c.TwitchClientID)
	requireNonEmpty(&errs, isProd, "TWITCH_CLIENT_SECRET", c.TwitchClientSecret)
	requireNonEmpty(&errs, isProd, "TWITCH_GQL_CLIENT_ID", c.TwitchGQLClientID)
	validateProxyURL(&errs, "TWITCH_PROXY_URL", c.TwitchProxyURL)
	validateProxyURLList(&errs, "ARCHIVE_ORG_PROXY_URLS", c.ArchiveOrgProxyURLs)
	if requireTurboToken {
		if isProd && !c.TwitchAssertTurboAdFree {
			errs = append(errs, "TWITCH_ASSERT_TURBO_AD_FREE must be true in production")
		}
		if c.TwitchAssertTurboAdFree {
			requireNonEmpty(&errs, isProd, "TWITCH_TURBO_OAUTH_TOKEN", c.TwitchTurboOAuthToken)
		}
	}
	if c.TwitchMinSourceHeight < 1080 {
		errs = append(errs, fmt.Sprintf("TWITCH_MIN_SOURCE_HEIGHT must be >= 1080, got %d", c.TwitchMinSourceHeight))
	}
	return errs
}

func (c TwitchConfig) validateServeTimings() []string {
	var errs []string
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
	return errs
}

func (c ChatConfig) validateBase() []string {
	var errs []string
	if c.ChatChunkDurationMS < 1000 {
		errs = append(errs, fmt.Sprintf("CHAT_CHUNK_DURATION_MS must be >= 1000, got %d", c.ChatChunkDurationMS))
	}
	if raw := strings.TrimSpace(c.JustLogBaseURL); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			u := strings.TrimSpace(part)
			if u == "" {
				errs = append(errs, "JUSTLOG_BASE_URL must not contain empty entries")
				continue
			}
			validateHTTPURL(&errs, "JUSTLOG_BASE_URL", u)
		}
	}
	return errs
}

func (c ChatConfig) validateServe() []string {
	var errs []string
	if c.ChatTailFlushSec < 1 {
		errs = append(errs, fmt.Sprintf("CHAT_TAIL_FLUSH_SEC must be >= 1, got %d", c.ChatTailFlushSec))
	}
	if c.EmoteRefreshIntervalMin < 1 {
		errs = append(errs, fmt.Sprintf("EMOTE_REFRESH_INTERVAL_MIN must be >= 1, got %d", c.EmoteRefreshIntervalMin))
	}
	return errs
}

func (c TranscodeConfig) validateSVTAV1() []string {
	var errs []string
	if c.SVTAV1Preset < 0 || c.SVTAV1Preset > 13 {
		errs = append(errs, fmt.Sprintf("SVTAV1_PRESET must be in 0..13, got %d", c.SVTAV1Preset))
	}
	if c.SVTAV1LP < 0 || c.SVTAV1LP > 6 {
		errs = append(errs, fmt.Sprintf("SVTAV1_LP must be in 0..6, got %d", c.SVTAV1LP))
	}
	for _, item := range []struct {
		name string
		val  int
	}{
		{"SVTAV1_CRF_REACT", c.SVTAV1CRFReact},
		{"SVTAV1_CRF_GAME_2D", c.SVTAV1CRFGame2D},
		{"SVTAV1_CRF_GAME_3D", c.SVTAV1CRFGame3D},
	} {
		if item.val < 1 || item.val > 63 {
			errs = append(errs, fmt.Sprintf("%s must be in 1..63, got %d", item.name, item.val))
		}
	}
	if c.SVTAV1GOPSeconds < 1 {
		errs = append(errs, fmt.Sprintf("SVTAV1_GOP_SECONDS must be >= 1, got %d", c.SVTAV1GOPSeconds))
	}
	return errs
}

func (c TranscodeConfig) validateFull() []string {
	var errs []string
	enc := strings.ToLower(strings.TrimSpace(c.TranscodeEncoder))
	switch enc {
	case "nvenc":
		if len(c.NVENCSlots) == 0 {
			errs = append(errs, "NVENC_SLOTS must contain at least one GPU index when TRANSCODE_ENCODER=nvenc")
		}
		for _, g := range c.NVENCSlots {
			if g < 0 {
				errs = append(errs, fmt.Sprintf("NVENC_SLOTS contains negative GPU index %d", g))
			}
		}
		switch strings.ToLower(strings.TrimSpace(c.NVENCPreset)) {
		case "p1", "p2", "p3", "p4", "p5", "p6", "p7":
		default:
			errs = append(errs, fmt.Sprintf("NVENC_PRESET must be one of p1..p7, got %q", c.NVENCPreset))
		}
		switch strings.ToLower(strings.TrimSpace(c.NVENCTune)) {
		case "hq", "ll", "ull", "lossless":
		default:
			errs = append(errs, fmt.Sprintf("NVENC_TUNE must be one of hq|ll|ull|lossless, got %q", c.NVENCTune))
		}
		switch strings.ToLower(strings.TrimSpace(c.NVENCMultipass)) {
		case "disabled", "qres", "fullres":
		default:
			errs = append(errs, fmt.Sprintf("NVENC_MULTIPASS must be one of disabled|qres|fullres, got %q", c.NVENCMultipass))
		}
		for _, item := range []struct {
			name string
			val  int
		}{
			{"NVENC_CQ_REACT", c.NVENCCQReact},
			{"NVENC_CQ_GAME_2D", c.NVENCCQGame2D},
			{"NVENC_CQ_GAME_3D", c.NVENCCQGame3D},
		} {
			if item.val < 1 || item.val > 63 {
				errs = append(errs, fmt.Sprintf("%s must be in 1..63, got %d", item.name, item.val))
			}
		}
	case "svtav1":
		errs = append(errs, c.validateSVTAV1()...)
	default:
		errs = append(errs, fmt.Sprintf("TRANSCODE_ENCODER must be 'nvenc' or 'svtav1', got %q", c.TranscodeEncoder))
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
	return errs
}

func (c CutterConfig) validate() []string {
	var errs []string
	enc := strings.ToLower(strings.TrimSpace(c.CutEncoder))
	switch enc {
	case "nvenc", "libx264":
	default:
		errs = append(errs, fmt.Sprintf("CUT_ENCODER must be 'nvenc' or 'libx264', got %q", c.CutEncoder))
	}
	if c.CutMaxConcurrentCopy < 1 {
		errs = append(errs, fmt.Sprintf("CUT_MAX_CONCURRENT_COPY must be >= 1, got %d", c.CutMaxConcurrentCopy))
	}
	if c.CutMaxConcurrentNVENC < 1 {
		errs = append(errs, fmt.Sprintf("CUT_MAX_CONCURRENT_NVENC must be >= 1, got %d", c.CutMaxConcurrentNVENC))
	}
	if enc == "nvenc" {
		if len(c.CutNVENCGPUs) == 0 {
			errs = append(errs, "CUT_NVENC_GPUS must contain at least one GPU index when CUT_ENCODER=nvenc")
		}
		for _, gpu := range c.CutNVENCGPUs {
			if gpu < 0 {
				errs = append(errs, fmt.Sprintf("CUT_NVENC_GPUS contains negative GPU index %d", gpu))
			}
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
	return errs
}

func (c LinksConfig) validate(isProd, requireVision bool) []string {
	var errs []string
	if c.LinksHideMergeWindowSec < 0 {
		errs = append(errs, fmt.Sprintf("LINKS_HIDE_MERGE_WINDOW_SEC must be >= 0, got %d", c.LinksHideMergeWindowSec))
	}
	if c.LinksMinPresenceSec < 1 {
		errs = append(errs, fmt.Sprintf("LINKS_MIN_PRESENCE_SEC must be >= 1, got %d", c.LinksMinPresenceSec))
	}
	for _, item := range []struct {
		name string
		val  int
	}{
		{"LINKS_URL_CROP_X", c.LinksURLCropX},
		{"LINKS_URL_CROP_Y", c.LinksURLCropY},
		{"LINKS_TAB_CROP_X", c.LinksTabCropX},
		{"LINKS_TAB_CROP_Y", c.LinksTabCropY},
	} {
		if item.val < 0 {
			errs = append(errs, fmt.Sprintf("%s must be >= 0, got %d", item.name, item.val))
		}
	}
	for _, item := range []struct {
		name string
		val  int
	}{
		{"LINKS_URL_CROP_W", c.LinksURLCropW},
		{"LINKS_URL_CROP_H", c.LinksURLCropH},
		{"LINKS_TAB_CROP_W", c.LinksTabCropW},
		{"LINKS_TAB_CROP_H", c.LinksTabCropH},
	} {
		if item.val <= 0 {
			errs = append(errs, fmt.Sprintf("%s must be > 0, got %d", item.name, item.val))
		}
	}
	if requireVision {
		requireNonEmpty(&errs, isProd, "VISION_LLM_URL", c.VisionLLMURL)
		requireNonEmpty(&errs, isProd, "VISION_LLM_MODEL", c.VisionLLMModel)
		requireNonEmpty(&errs, isProd, "YOUTUBE_API_KEY", c.YouTubeAPIKey)
	}
	validateHTTPURL(&errs, "VISION_LLM_URL", c.VisionLLMURL)
	return errs
}

func (c MediaToolsConfig) validate(isProd, requireFFprobe bool) []string {
	var errs []string
	requireNonEmpty(&errs, isProd, "FFMPEG_BIN", c.FFmpegBin)
	if requireFFprobe {
		requireNonEmpty(&errs, isProd, "FFPROBE_BIN", c.FFprobeBin)
	}
	return errs
}
