package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type envReader struct {
	lookup func(string) (string, bool)
	errs   []string
}

func (r *envReader) str(key string, dst *string) {
	if v, ok := r.lookup(key); ok {
		*dst = strings.TrimSpace(v)
	}
}

func (r *envReader) bool(key string, dst *bool) {
	v, ok := r.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		r.errs = append(r.errs, fmt.Sprintf("%s: invalid bool %q", key, v))
		return
	}
	*dst = b
}

func (r *envReader) int(key string, dst *int) {
	v, ok := r.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		r.errs = append(r.errs, fmt.Sprintf("%s: invalid int %q", key, v))
		return
	}
	*dst = n
}

func (r *envReader) int32(key string, dst *int32) {
	v, ok := r.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 32)
	if err != nil {
		r.errs = append(r.errs, fmt.Sprintf("%s: invalid int32 %q", key, v))
		return
	}
	*dst = int32(n)
}

func (r *envReader) int64(key string, dst *int64) {
	v, ok := r.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		r.errs = append(r.errs, fmt.Sprintf("%s: invalid int64 %q", key, v))
		return
	}
	*dst = n
}

func (r *envReader) intSlice(key string, dst *[]int) {
	v, ok := r.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return
	}
	out, err := parseIntCSV(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Sprintf("%s: %v", key, err))
		return
	}
	*dst = out
}

func parseIntCSV(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("invalid int element %q", p)
		}
		out = append(out, n)
	}
	return out, nil
}

// LoadFromLookup constructs a Config from an arbitrary key lookup function.
func LoadFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := Defaults()
	r := &envReader{lookup: lookup}

	// Core Server & Logging
	r.str("APP_ENV", &cfg.AppEnv)
	r.str("HTTP_ADDR", &cfg.HTTPAddr)
	r.str("METRICS_ADDR", &cfg.MetricsAddr)
	r.str("GRAFANA_DASHBOARD_URL", &cfg.GrafanaDashboardURL)
	r.str("PUBLIC_BASE_URL", &cfg.PublicBaseURL)
	r.str("LOG_LEVEL", &cfg.LogLevel)
	r.bool("AUTO_MIGRATE", &cfg.AutoMigrate)
	r.str("SESSION_SECRET", &cfg.SessionSecret)

	// PostgreSQL 17
	r.str("DATABASE_URL", &cfg.DatabaseURL)
	r.int32("DB_MAX_CONNS", &cfg.DBMaxConns)
	r.int32("DB_MIN_CONNS", &cfg.DBMinConns)

	// MinIO
	r.str("MINIO_ENDPOINT", &cfg.MinIOEndpoint)
	r.str("MINIO_ACCESS_KEY", &cfg.MinIOAccessKey)
	r.str("MINIO_SECRET_KEY", &cfg.MinIOSecretKey)
	r.str("MINIO_BUCKET", &cfg.MinIOBucket)
	r.bool("MINIO_USE_SSL", &cfg.MinIOUseSSL)
	r.str("MINIO_REGION", &cfg.MinIORegion)
	r.int("MEDIA_PRESIGN_TTL_SEC", &cfg.MediaPresignTTLSec)
	r.str("NGINX_ACCEL_CACHE_PREFIX", &cfg.NginxAccelCachePrefix)
	r.str("NGINX_ACCEL_NOCACHE_PREFIX", &cfg.NginxAccelNoCachePrefix)

	// Scratch
	r.str("TMP_DIR", &cfg.TmpDir)
	r.int("TMP_MIN_FREE_GIB", &cfg.TmpMinFreeGiB)

	// Twitch & Live Capture
	r.str("TWITCH_CHANNEL_LOGIN", &cfg.TwitchChannelLogin)
	r.str("TWITCH_BROADCASTER_ID", &cfg.TwitchBroadcasterID)
	r.str("TWITCH_CLIENT_ID", &cfg.TwitchClientID)
	r.str("TWITCH_CLIENT_SECRET", &cfg.TwitchClientSecret)
	r.str("TWITCH_GQL_CLIENT_ID", &cfg.TwitchGQLClientID)
	r.str("TWITCH_TURBO_OAUTH_TOKEN", &cfg.TwitchTurboOAuthToken)
	r.bool("TWITCH_ASSERT_TURBO_AD_FREE", &cfg.TwitchAssertTurboAdFree)
	r.int("TWITCH_MIN_SOURCE_HEIGHT", &cfg.TwitchMinSourceHeight)
	r.str("TWITCH_PROXY_URL", &cfg.TwitchProxyURL)
	r.str("ARCHIVE_ORG_PROXY_URLS", &cfg.ArchiveOrgProxyURLs)
	r.int("POLLER_INTERVAL_SEC", &cfg.PollerIntervalSec)
	r.int("HLS_POLL_INTERVAL_MS", &cfg.HLSPollIntervalMS)
	r.int("TOKEN_REFRESH_LEAD_SEC", &cfg.TokenRefreshLeadSec)
	r.int("DISCONNECT_GRACE_SEC", &cfg.DisconnectGraceSec)
	r.int("BACKFILL_CONCURRENCY", &cfg.BackfillConcurrency)

	// TwitchTracker Chapters
	r.bool("TWITCHTRACKER_ENABLED", &cfg.TwitchTrackerEnabled)
	r.str("TWITCHTRACKER_CHROME_BIN", &cfg.TwitchTrackerChromeBin)
	r.int("TWITCHTRACKER_SOLVE_TIMEOUT_SEC", &cfg.TwitchTrackerSolveTimeoutSec)

	// Chat & Emotes
	r.int64("CHAT_CHUNK_DURATION_MS", &cfg.ChatChunkDurationMS)
	r.int("CHAT_TAIL_FLUSH_SEC", &cfg.ChatTailFlushSec)
	r.int("EMOTE_REFRESH_INTERVAL_MIN", &cfg.EmoteRefreshIntervalMin)
	r.str("JUSTLOG_BASE_URL", &cfg.JustLogBaseURL)

	// Post-Stream Processing
	r.bool("TRANSCODE_ENABLED", &cfg.TranscodeEnabled)
	r.str("TRANSCODE_ENCODER", &cfg.TranscodeEncoder)
	r.int("TRANSCODE_WORKERS", &cfg.TranscodeWorkers)
	r.int("TRANSCODE_CHUNK_TARGET_SEC", &cfg.TranscodeChunkTargetSec)
	r.intSlice("NVENC_SLOTS", &cfg.NVENCSlots)
	r.str("NVENC_PRESET", &cfg.NVENCPreset)
	r.str("NVENC_TUNE", &cfg.NVENCTune)
	r.str("NVENC_MULTIPASS", &cfg.NVENCMultipass)
	r.int("NVENC_CQ_REACT", &cfg.NVENCCQReact)
	r.int("NVENC_CQ_GAME_2D", &cfg.NVENCCQGame2D)
	r.int("NVENC_CQ_GAME_3D", &cfg.NVENCCQGame3D)
	r.int("SVTAV1_PRESET", &cfg.SVTAV1Preset)
	r.int("SVTAV1_LP", &cfg.SVTAV1LP)
	r.int("SVTAV1_CRF_REACT", &cfg.SVTAV1CRFReact)
	r.int("SVTAV1_CRF_GAME_2D", &cfg.SVTAV1CRFGame2D)
	r.int("SVTAV1_CRF_GAME_3D", &cfg.SVTAV1CRFGame3D)
	r.int("SVTAV1_GOP_SECONDS", &cfg.SVTAV1GOPSeconds)
	r.bool("TRANSCODE_SAMPLE_VMAF", &cfg.TranscodeSampleVMAF)
	r.bool("DELETE_H264_AFTER_AV1", &cfg.DeleteH264AfterAV1)
	r.int("H264_RETENTION_HOURS", &cfg.H264RetentionHours)
	r.int("SPRITE_INTERVAL_SEC", &cfg.SpriteIntervalSec)
	r.int("SPRITE_NVDEC_GPU", &cfg.SpriteNVDECGPU)

	// Cutter
	r.str("CUT_ENCODER", &cfg.CutEncoder)
	r.int("CUT_MAX_CONCURRENT_COPY", &cfg.CutMaxConcurrentCopy)
	r.int("CUT_MAX_CONCURRENT_NVENC", &cfg.CutMaxConcurrentNVENC)
	r.intSlice("CUT_NVENC_GPUS", &cfg.CutNVENCGPUs)
	r.int("CUT_MAX_DURATION_COPY_SEC", &cfg.CutMaxDurationCopySec)
	r.int("CUT_MAX_DURATION_H264_SEC", &cfg.CutMaxDurationH264Sec)
	r.int("CUT_TIMEOUT_SEC", &cfg.CutTimeoutSec)
	r.int("CLIP_RETENTION_HOURS", &cfg.ClipRetentionHours)

	// Links & Custom Segments Extraction
	r.str("YOUTUBE_API_KEY", &cfg.YouTubeAPIKey)
	r.bool("LINKS_EXTRACT_ENABLED", &cfg.LinksExtractEnabled)
	r.int("LINKS_HIDE_MERGE_WINDOW_SEC", &cfg.LinksHideMergeWindowSec)
	r.int("LINKS_MIN_PRESENCE_SEC", &cfg.LinksMinPresenceSec)
	r.str("VISION_LLM_URL", &cfg.VisionLLMURL)
	r.str("VISION_LLM_MODEL", &cfg.VisionLLMModel)
	r.str("VISION_LLM_API_KEY", &cfg.VisionLLMAPIKey)
	r.bool("VISION_DISABLE_THINKING", &cfg.VisionDisableThinking)
	r.int("LINKS_URL_CROP_X", &cfg.LinksURLCropX)
	r.int("LINKS_URL_CROP_Y", &cfg.LinksURLCropY)
	r.int("LINKS_URL_CROP_W", &cfg.LinksURLCropW)
	r.int("LINKS_URL_CROP_H", &cfg.LinksURLCropH)
	r.int("LINKS_TAB_CROP_X", &cfg.LinksTabCropX)
	r.int("LINKS_TAB_CROP_Y", &cfg.LinksTabCropY)
	r.int("LINKS_TAB_CROP_W", &cfg.LinksTabCropW)
	r.int("LINKS_TAB_CROP_H", &cfg.LinksTabCropH)

	// External Binaries
	r.str("FFMPEG_BIN", &cfg.FFmpegBin)
	r.str("FFPROBE_BIN", &cfg.FFprobeBin)

	// Normalize common formatting quirks
	cfg.LogLevel = strings.ToLower(cfg.LogLevel)
	cfg.CutEncoder = strings.ToLower(cfg.CutEncoder)
	cfg.PublicBaseURL = strings.TrimRight(cfg.PublicBaseURL, "/")
	cfg.NginxAccelCachePrefix = strings.TrimRight(cfg.NginxAccelCachePrefix, "/")
	cfg.NginxAccelNoCachePrefix = strings.TrimRight(cfg.NginxAccelNoCachePrefix, "/")
	cfg.TwitchChannelLogin = strings.ToLower(cfg.TwitchChannelLogin)
	if strings.HasPrefix(cfg.TwitchTurboOAuthToken, "OAuth ") {
		cfg.TwitchTurboOAuthToken = strings.TrimSpace(strings.TrimPrefix(cfg.TwitchTurboOAuthToken, "OAuth "))
	}

	if len(r.errs) > 0 {
		return Config{}, fmt.Errorf("config parse errors: %s", strings.Join(r.errs, "; "))
	}
	return cfg, nil
}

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
