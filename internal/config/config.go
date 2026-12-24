package config

import (
	"errors"
	"fmt"
	"os"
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

// Config holds all runtime configuration for forsen-vods. Domain sub-configs are
// embedded so callers can either access cfg.FieldName directly or accept a
// narrow sub-config value.
type Config struct {
	ServerConfig
	DBConfig
	StorageConfig
	ScratchConfig
	TwitchConfig
	TwitchTrackerConfig
	ChatConfig
	TranscodeConfig
	CutterConfig
	LinksConfig
	MediaToolsConfig
}

// Defaults returns a Config populated with documented defaults from .env.example.
func Defaults() Config {
	return Config{
		ServerConfig: ServerConfig{
			AppEnv:              "production",
			HTTPAddr:            "127.0.0.1:8180",
			MetricsAddr:         ":8188",
			GrafanaDashboardURL: "",
			PublicBaseURL:       "https://vods.forsen.fun",
			LogLevel:            "info",
			AutoMigrate:         true,
		},
		DBConfig: DBConfig{
			DBMaxConns: 100,
			DBMinConns: 8,
		},
		StorageConfig: StorageConfig{
			MinIOEndpoint:           "127.0.0.1:9000",
			MinIOBucket:             "forsen-vods",
			MinIOUseSSL:             false,
			MinIORegion:             "us-east-1",
			MediaPresignTTLSec:      60,
			NginxAccelCachePrefix:   "/_minio_cache",
			NginxAccelNoCachePrefix: "/_minio_nocache",
		},
		ScratchConfig: ScratchConfig{
			TmpDir:        "/tmp/forsen-vods",
			TmpMinFreeGiB: 15,
		},
		TwitchConfig: TwitchConfig{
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
		},
		TwitchTrackerConfig: TwitchTrackerConfig{
			TwitchTrackerEnabled:         true,
			TwitchTrackerSolveTimeoutSec: 90,
		},
		ChatConfig: ChatConfig{
			ChatChunkDurationMS:     300000,
			ChatTailFlushSec:        20,
			EmoteRefreshIntervalMin: 30,
			JustLogBaseURL:          "https://logs.ivr.fi",
		},
		TranscodeConfig: TranscodeConfig{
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
		},
		CutterConfig: CutterConfig{
			CutEncoder:            "nvenc",
			CutMaxConcurrentCopy:  4,
			CutMaxConcurrentNVENC: 2,
			CutNVENCGPUs:          []int{0, 1},
			CutMaxDurationCopySec: 0,
			CutMaxDurationH264Sec: 0,
			CutTimeoutSec:         1800,
			ClipRetentionHours:    24,
		},
		LinksConfig: LinksConfig{
			YouTubeAPIKey:           "",
			LinksExtractEnabled:     true,
			LinksHideMergeWindowSec: 300,
			LinksMinPresenceSec:     4,
			VisionDisableThinking:   true,
			LinksURLCropX:           154,
			LinksURLCropY:           44,
			LinksURLCropW:           586,
			LinksURLCropH:           32,
			LinksTabCropX:           68,
			LinksTabCropY:           8,
			LinksTabCropW:           184,
			LinksTabCropH:           24,
		},
		MediaToolsConfig: MediaToolsConfig{
			FFmpegBin:  "ffmpeg",
			FFprobeBin: "ffprobe",
		},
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

// Duration helpers (defined on domain sub-configs and promoted onto Config).
func (c StorageConfig) MediaPresignTTL() time.Duration {
	return time.Duration(c.MediaPresignTTLSec) * time.Second
}
func (c TwitchConfig) PollerInterval() time.Duration {
	return time.Duration(c.PollerIntervalSec) * time.Second
}
func (c TwitchConfig) HLSPollInterval() time.Duration {
	return time.Duration(c.HLSPollIntervalMS) * time.Millisecond
}
func (c TwitchConfig) TokenRefreshLead() time.Duration {
	return time.Duration(c.TokenRefreshLeadSec) * time.Second
}
func (c TwitchConfig) DisconnectGrace() time.Duration {
	return time.Duration(c.DisconnectGraceSec) * time.Second
}
func (c TwitchTrackerConfig) SolveTimeout() time.Duration {
	return time.Duration(c.TwitchTrackerSolveTimeoutSec) * time.Second
}
func (c ChatConfig) ChatTailFlush() time.Duration {
	return time.Duration(c.ChatTailFlushSec) * time.Second
}
func (c ChatConfig) EmoteRefreshInterval() time.Duration {
	return time.Duration(c.EmoteRefreshIntervalMin) * time.Minute
}
func (c TranscodeConfig) H264Retention() time.Duration {
	return time.Duration(c.H264RetentionHours) * time.Hour
}
func (c CutterConfig) CutTimeout() time.Duration { return time.Duration(c.CutTimeoutSec) * time.Second }
func (c CutterConfig) ClipRetention() time.Duration {
	return time.Duration(c.ClipRetentionHours) * time.Hour
}
func (c LinksConfig) LinksHideMergeWindow() time.Duration {
	return time.Duration(c.LinksHideMergeWindowSec) * time.Second
}
func (c LinksConfig) LinksMinPresence() time.Duration {
	return time.Duration(c.LinksMinPresenceSec) * time.Second
}
