package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func validServeEnv() map[string]string {
	return map[string]string{
		"APP_ENV":                  "production",
		"SESSION_SECRET":           "0123456789abcdef0123456789abcdef",
		"DATABASE_URL":             "postgres://forsen_vods:secret@127.0.0.1:5440/forsen_vods?sslmode=disable",
		"MINIO_ACCESS_KEY":         "minioaccess",
		"MINIO_SECRET_KEY":         "miniosecret",
		"TWITCH_CLIENT_ID":         "twitch-client-id",
		"TWITCH_CLIENT_SECRET":     "twitch-client-secret",
		"TWITCH_TURBO_OAUTH_TOKEN": "OAuth turbo-secret-token",
		"CUT_NVENC_GPUS":           "0, 1",
		"VISION_LLM_URL":           "http://127.0.0.1:8080/v1",
		"VISION_LLM_MODEL":         "qwen36-hauhau",
		"YOUTUBE_API_KEY":          "test-youtube-api-key",
	}
}

func mapLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestDefaultsAndServeValidation(t *testing.T) {
	cfg, err := LoadFromLookup(mapLookup(validServeEnv()))
	if err != nil {
		t.Fatalf("LoadFromLookup failed: %v", err)
	}
	if err := cfg.Validate(ModeServe); err != nil {
		t.Fatalf("expected valid serve config, got: %v", err)
	}

	if cfg.HTTPAddr != "127.0.0.1:8180" {
		t.Errorf("HTTPAddr = %q, want 127.0.0.1:8180", cfg.HTTPAddr)
	}
	if cfg.DBMaxConns != 100 {
		t.Errorf("DBMaxConns = %d, want 100", cfg.DBMaxConns)
	}
	if cfg.DBMinConns != 8 {
		t.Errorf("DBMinConns = %d, want 8", cfg.DBMinConns)
	}
	if cfg.MetricsAddr != ":8188" {
		t.Errorf("MetricsAddr = %q, want :8188", cfg.MetricsAddr)
	}
	if cfg.GrafanaDashboardURL != "" {
		t.Errorf("GrafanaDashboardURL = %q, want empty default", cfg.GrafanaDashboardURL)
	}
	if cfg.NginxAccelCachePrefix != "/_minio_cache" {
		t.Errorf("NginxAccelCachePrefix = %q, want /_minio_cache", cfg.NginxAccelCachePrefix)
	}
	if cfg.NginxAccelNoCachePrefix != "/_minio_nocache" {
		t.Errorf("NginxAccelNoCachePrefix = %q, want /_minio_nocache", cfg.NginxAccelNoCachePrefix)
	}
	if !cfg.TwitchAssertTurboAdFree {
		t.Errorf("TwitchAssertTurboAdFree = false, want true")
	}
	if cfg.TwitchMinSourceHeight != 1080 {
		t.Errorf("TwitchMinSourceHeight = %d, want 1080", cfg.TwitchMinSourceHeight)
	}
	if cfg.TmpMinFreeGiB != 15 {
		t.Errorf("TmpMinFreeGiB = %d, want 15", cfg.TmpMinFreeGiB)
	}
	if cfg.TwitchTurboOAuthToken != "turbo-secret-token" {
		t.Errorf("expected OAuth prefix to be stripped, got %q", cfg.TwitchTurboOAuthToken)
	}
	if !reflect.DeepEqual(cfg.CutNVENCGPUs, []int{0, 1}) {
		t.Errorf("CutNVENCGPUs = %v, want [0 1]", cfg.CutNVENCGPUs)
	}
	if cfg.CutEncoder != "nvenc" {
		t.Errorf("CutEncoder = %q, want nvenc", cfg.CutEncoder)
	}
	if cfg.CutMaxDurationCopySec != 0 {
		t.Errorf("CutMaxDurationCopySec = %d, want 0 (unlimited)", cfg.CutMaxDurationCopySec)
	}
	if cfg.CutMaxDurationH264Sec != 0 {
		t.Errorf("CutMaxDurationH264Sec = %d, want 0 (unlimited)", cfg.CutMaxDurationH264Sec)
	}
	if !cfg.VisionDisableThinking {
		t.Errorf("VisionDisableThinking = false, want true")
	}
	if cfg.LinksURLCropX != 154 || cfg.LinksURLCropY != 44 || cfg.LinksURLCropW != 586 || cfg.LinksURLCropH != 32 {
		t.Errorf("LinksURLCrop = (%d,%d,%d,%d), want (154,44,586,32)",
			cfg.LinksURLCropX, cfg.LinksURLCropY, cfg.LinksURLCropW, cfg.LinksURLCropH)
	}
	if cfg.LinksTabCropX != 68 || cfg.LinksTabCropY != 8 || cfg.LinksTabCropW != 184 || cfg.LinksTabCropH != 24 {
		t.Errorf("LinksTabCrop = (%d,%d,%d,%d), want (68,8,184,24)",
			cfg.LinksTabCropX, cfg.LinksTabCropY, cfg.LinksTabCropW, cfg.LinksTabCropH)
	}
	// Embedded sub-configs expose the same values directly.
	if cfg.ServerConfig.HTTPAddr != cfg.HTTPAddr || cfg.CutterConfig.CutEncoder != cfg.CutEncoder {
		t.Errorf("embedded sub-config mismatch")
	}
}

func TestValidateModeScoping(t *testing.T) {
	// Bench mode should succeed with defaults alone (no DB/MinIO/Twitch secrets).
	cfg := Defaults()
	if err := cfg.Validate(ModeBench); err != nil {
		t.Fatalf("expected bench mode to pass with defaults, got: %v", err)
	}

	// Migrate mode should fail without DATABASE_URL and pass with only DATABASE_URL.
	if err := cfg.Validate(ModeMigrate); err == nil {
		t.Fatalf("expected migrate mode to fail without DATABASE_URL")
	}
	cfg.DatabaseURL = "postgres://u:p@127.0.0.1:5440/db"
	if err := cfg.Validate(ModeMigrate); err != nil {
		t.Fatalf("expected migrate mode to pass with DATABASE_URL, got: %v", err)
	}
}

func TestValidateInvariants(t *testing.T) {
	cases := []struct {
		name   string
		mode   Mode
		mutate func(*Config)
		want   string
	}{
		{
			name:   "reject source height below 1080",
			mode:   ModeServe,
			mutate: func(c *Config) { c.TwitchMinSourceHeight = 720 },
			want:   "TWITCH_MIN_SOURCE_HEIGHT",
		},
		{
			name:   "reject SVTAV1LP above 6",
			mode:   ModeBench,
			mutate: func(c *Config) { c.SVTAV1LP = 7 },
			want:   "SVTAV1_LP",
		},
		{
			name:   "reject SVTAV1LP below 0",
			mode:   ModeBench,
			mutate: func(c *Config) { c.SVTAV1LP = -1 },
			want:   "SVTAV1_LP",
		},
		{
			name:   "reject root TmpDir",
			mode:   ModeBench,
			mutate: func(c *Config) { c.TmpDir = "/" },
			want:   "TMP_DIR must not be '/'",
		},
		{
			name:   "reject relative TmpDir",
			mode:   ModeBench,
			mutate: func(c *Config) { c.TmpDir = "tmp/scratch" },
			want:   "TMP_DIR must be an absolute path",
		},
		{
			name:   "reject disabled turbo assert in prod",
			mode:   ModeServe,
			mutate: func(c *Config) { c.TwitchAssertTurboAdFree = false },
			want:   "TWITCH_ASSERT_TURBO_AD_FREE",
		},
		{
			name:   "reject placeholder secret in prod",
			mode:   ModeServe,
			mutate: func(c *Config) { c.MinIOSecretKey = "CHANGE_ME_MINIO_SECRET_KEY" },
			want:   "MINIO_SECRET_KEY",
		},
		{
			name:   "reject empty GPU list when CUT_ENCODER=nvenc",
			mode:   ModeServe,
			mutate: func(c *Config) { c.CutNVENCGPUs = nil },
			want:   "CUT_NVENC_GPUS",
		},
		{
			name:   "reject invalid CUT_ENCODER",
			mode:   ModeServe,
			mutate: func(c *Config) { c.CutEncoder = "quicksync" },
			want:   "CUT_ENCODER",
		},
		{
			name:   "reject bad nginx prefix",
			mode:   ModeServe,
			mutate: func(c *Config) { c.NginxAccelCachePrefix = "_minio_cache" },
			want:   "NGINX_ACCEL_CACHE_PREFIX",
		},
		{
			name:   "reject empty nginx cache prefix in production",
			mode:   ModeServe,
			mutate: func(c *Config) { c.NginxAccelCachePrefix = "" },
			want:   "NGINX_ACCEL_CACHE_PREFIX",
		},
		{
			name:   "reject empty nginx nocache prefix in production",
			mode:   ModeServe,
			mutate: func(c *Config) { c.NginxAccelNoCachePrefix = "" },
			want:   "NGINX_ACCEL_NOCACHE_PREFIX",
		},
		{
			name:   "reject non-positive link crop width",
			mode:   ModeExtractLinks,
			mutate: func(c *Config) { c.LinksURLCropW = 0 },
			want:   "LINKS_URL_CROP_W",
		},
		{
			name:   "reject non-positive link tab crop height",
			mode:   ModeServe,
			mutate: func(c *Config) { c.LinksTabCropH = -4 },
			want:   "LINKS_TAB_CROP_H",
		},
		{
			name:   "reject negative link crop X",
			mode:   ModeExtractLinks,
			mutate: func(c *Config) { c.LinksURLCropX = -1 },
			want:   "LINKS_URL_CROP_X",
		},
		{
			name:   "reject invalid grafana dashboard url",
			mode:   ModeServe,
			mutate: func(c *Config) { c.GrafanaDashboardURL = "not-a-url" },
			want:   "GRAFANA_DASHBOARD_URL",
		},
		{
			name:   "reject non-http grafana dashboard url scheme",
			mode:   ModeServe,
			mutate: func(c *Config) { c.GrafanaDashboardURL = "javascript:alert(1)" },
			want:   "GRAFANA_DASHBOARD_URL",
		},
		{
			name:   "reject missing VISION_LLM_URL in prod serve when links extract enabled",
			mode:   ModeServe,
			mutate: func(c *Config) { c.VisionLLMURL = "" },
			want:   "VISION_LLM_URL",
		},
		{
			name:   "reject missing VISION_LLM_MODEL in prod serve when links extract enabled",
			mode:   ModeServe,
			mutate: func(c *Config) { c.VisionLLMModel = "" },
			want:   "VISION_LLM_MODEL",
		},
		{
			name:   "reject missing VISION_LLM_URL in extract-links mode",
			mode:   ModeExtractLinks,
			mutate: func(c *Config) { c.VisionLLMURL = "" },
			want:   "VISION_LLM_URL",
		},
		{
			name:   "reject missing YOUTUBE_API_KEY in prod serve when links extract enabled",
			mode:   ModeServe,
			mutate: func(c *Config) { c.YouTubeAPIKey = "" },
			want:   "YOUTUBE_API_KEY",
		},
		{
			name:   "reject missing YOUTUBE_API_KEY in extract-links mode",
			mode:   ModeExtractLinks,
			mutate: func(c *Config) { c.YouTubeAPIKey = "" },
			want:   "YOUTUBE_API_KEY",
		},
		{
			name:   "reject invalid VISION_LLM_URL scheme",
			mode:   ModeExtractLinks,
			mutate: func(c *Config) { c.VisionLLMURL = "ftp://127.0.0.1:8080" },
			want:   "VISION_LLM_URL",
		},
		{
			name:   "reject invalid PUBLIC_BASE_URL",
			mode:   ModeServe,
			mutate: func(c *Config) { c.PublicBaseURL = "not-a-url" },
			want:   "PUBLIC_BASE_URL",
		},
		{
			name:   "reject invalid JUSTLOG_BASE_URL",
			mode:   ModeBackfill,
			mutate: func(c *Config) { c.JustLogBaseURL = "ftp://logs.ivr.fi" },
			want:   "JUSTLOG_BASE_URL",
		},
		{
			name:   "reject invalid secondary JUSTLOG_BASE_URL mirror",
			mode:   ModeBackfill,
			mutate: func(c *Config) { c.JustLogBaseURL = "https://logs.ivr.fi,ftp://bad.mirror" },
			want:   "JUSTLOG_BASE_URL",
		},
		{
			name:   "reject empty entry in JUSTLOG_BASE_URL list",
			mode:   ModeBackfill,
			mutate: func(c *Config) { c.JustLogBaseURL = "https://logs.ivr.fi," },
			want:   "JUSTLOG_BASE_URL",
		},
		{
			name:   "reject short SESSION_SECRET in production",
			mode:   ModeServe,
			mutate: func(c *Config) { c.SessionSecret = "too-short" },
			want:   "SESSION_SECRET",
		},
		{
			name:   "reject invalid NVENC_PRESET",
			mode:   ModeServe,
			mutate: func(c *Config) { c.NVENCPreset = "p9" },
			want:   "NVENC_PRESET",
		},
		{
			name:   "reject invalid NVENC_TUNE",
			mode:   ModeServe,
			mutate: func(c *Config) { c.NVENCTune = "turbo" },
			want:   "NVENC_TUNE",
		},
		{
			name:   "reject invalid NVENC_MULTIPASS",
			mode:   ModeServe,
			mutate: func(c *Config) { c.NVENCMultipass = "triple" },
			want:   "NVENC_MULTIPASS",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadFromLookup(mapLookup(validServeEnv()))
			if err != nil {
				t.Fatalf("LoadFromLookup: %v", err)
			}
			tc.mutate(&cfg)
			err = cfg.Validate(tc.mode)
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}

func TestLoadFilePrecedence(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	content := strings.Join([]string{
		"# comment line",
		"HTTP_ADDR=127.0.0.1:9999",
		`PUBLIC_BASE_URL="https://example.test/"`,
		"TRANSCODE_WORKERS=8 # inline comment",
		"export SVTAV1_LP=3",
	}, "\n")
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	// OS env must take precedence over .env file.
	t.Setenv("HTTP_ADDR", "127.0.0.1:8282")
	t.Setenv("TRANSCODE_WORKERS", "")

	cfg, err := LoadFile(envPath)
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if cfg.HTTPAddr != "127.0.0.1:8282" {
		t.Errorf("HTTPAddr = %q, want OS env 127.0.0.1:8282", cfg.HTTPAddr)
	}
	if cfg.PublicBaseURL != "https://example.test" {
		t.Errorf("PublicBaseURL = %q, want trimmed https://example.test", cfg.PublicBaseURL)
	}
	if cfg.SVTAV1LP != 3 {
		t.Errorf("SVTAV1LP = %d, want 3", cfg.SVTAV1LP)
	}
}

func TestLoadFromLookupParseError(t *testing.T) {
	_, err := LoadFromLookup(mapLookup(map[string]string{
		"TRANSCODE_WORKERS": "not-a-number",
		"CUT_NVENC_GPUS":    "0,bad",
	}))
	if err == nil {
		t.Fatalf("expected parse error, got nil")
	}
	if !strings.Contains(err.Error(), "TRANSCODE_WORKERS") || !strings.Contains(err.Error(), "CUT_NVENC_GPUS") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNoLegacyAdminEnvFields(t *testing.T) {
	cfgType := reflect.TypeOf(Config{})
	for _, forbidden := range []string{"AdminTwitchLogins", "AdminUsername", "AdminPassword"} {
		if _, exists := cfgType.FieldByName(forbidden); exists {
			t.Errorf("Config must not contain legacy env-auth field %q", forbidden)
		}
	}
}

func TestValidateVisionOptionalWhenLinksDisabled(t *testing.T) {
	cfg, err := LoadFromLookup(mapLookup(validServeEnv()))
	if err != nil {
		t.Fatalf("LoadFromLookup: %v", err)
	}
	cfg.LinksExtractEnabled = false
	cfg.VisionLLMURL = ""
	cfg.VisionLLMModel = ""
	cfg.YouTubeAPIKey = ""
	if err := cfg.Validate(ModeServe); err != nil {
		t.Fatalf("expected ModeServe to pass when LinksExtractEnabled=false without Vision LLM, got: %v", err)
	}
	if err := cfg.Validate(ModeExtractLinks); err != nil {
		t.Fatalf("expected ModeExtractLinks to pass when LinksExtractEnabled=false without Vision LLM, got: %v", err)
	}
}

func TestValidateCutterLibx264AndDurationOverrides(t *testing.T) {
	env := validServeEnv()
	env["CUT_ENCODER"] = "libx264"
	env["CUT_NVENC_GPUS"] = ""
	env["CUT_MAX_DURATION_COPY_SEC"] = "600"
	env["CUT_MAX_DURATION_H264_SEC"] = "180"
	env["VISION_DISABLE_THINKING"] = "false"
	env["LINKS_URL_CROP_X"] = "0"
	env["LINKS_URL_CROP_Y"] = "36"
	env["LINKS_URL_CROP_W"] = "600"
	env["LINKS_URL_CROP_H"] = "30"

	cfg, err := LoadFromLookup(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFromLookup: %v", err)
	}
	cfg.CutNVENCGPUs = nil
	if err := cfg.Validate(ModeServe); err != nil {
		t.Fatalf("expected libx264 without GPUs and explicit duration caps to pass, got: %v", err)
	}
	if cfg.CutEncoder != "libx264" {
		t.Errorf("CutEncoder = %q, want libx264", cfg.CutEncoder)
	}
	if cfg.CutMaxDurationCopySec != 600 || cfg.CutMaxDurationH264Sec != 180 {
		t.Errorf("duration caps = (%d, %d), want (600, 180)", cfg.CutMaxDurationCopySec, cfg.CutMaxDurationH264Sec)
	}
	if cfg.VisionDisableThinking {
		t.Errorf("VisionDisableThinking = true, want false")
	}
	if cfg.LinksURLCropX != 0 || cfg.LinksURLCropY != 36 || cfg.LinksURLCropW != 600 || cfg.LinksURLCropH != 30 {
		t.Errorf("LinksURLCrop = (%d,%d,%d,%d), want (0,36,600,30)",
			cfg.LinksURLCropX, cfg.LinksURLCropY, cfg.LinksURLCropW, cfg.LinksURLCropH)
	}
}

func TestValidateEmptyNginxPrefixAllowedInDevelopment(t *testing.T) {
	env := validServeEnv()
	env["APP_ENV"] = "development"
	env["NGINX_ACCEL_CACHE_PREFIX"] = ""
	env["NGINX_ACCEL_NOCACHE_PREFIX"] = ""

	cfg, err := LoadFromLookup(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFromLookup: %v", err)
	}
	if err := cfg.Validate(ModeServe); err != nil {
		t.Fatalf("expected empty nginx prefixes to be allowed in development, got: %v", err)
	}

	// Non-empty prefix without leading slash is still rejected in development.
	cfg.NginxAccelCachePrefix = "bad-prefix"
	if err := cfg.Validate(ModeServe); err == nil || !strings.Contains(err.Error(), "NGINX_ACCEL_CACHE_PREFIX") {
		t.Fatalf("expected invalid prefix error in development, got: %v", err)
	}
}

func TestValidateArchiveOrgProxyURLs(t *testing.T) {
	env := validServeEnv()
	env["ARCHIVE_ORG_PROXY_URLS"] = "direct,socks5://127.0.0.1:1080,socks5://127.0.0.1:10901"
	cfg, err := LoadFromLookup(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFromLookup: %v", err)
	}
	if cfg.ArchiveOrgProxyURLs != "direct,socks5://127.0.0.1:1080,socks5://127.0.0.1:10901" {
		t.Fatalf("ArchiveOrgProxyURLs = %q, want comma list", cfg.ArchiveOrgProxyURLs)
	}
	if err := cfg.Validate(ModeServe); err != nil {
		t.Fatalf("expected valid ARCHIVE_ORG_PROXY_URLS in ModeServe, got: %v", err)
	}
	if err := cfg.Validate(ModeBackfill); err != nil {
		t.Fatalf("expected valid ARCHIVE_ORG_PROXY_URLS in ModeBackfill, got: %v", err)
	}

	cfg.ArchiveOrgProxyURLs = "direct,ftp://127.0.0.1:21"
	if err := cfg.Validate(ModeServe); err == nil || !strings.Contains(err.Error(), "ARCHIVE_ORG_PROXY_URLS") {
		t.Fatalf("expected invalid scheme error for ARCHIVE_ORG_PROXY_URLS, got: %v", err)
	}

	cfg.ArchiveOrgProxyURLs = "socks5://127.0.0.1:1080,socks5://"
	if err := cfg.Validate(ModeBackfill); err == nil || !strings.Contains(err.Error(), "ARCHIVE_ORG_PROXY_URLS") {
		t.Fatalf("expected missing host error for ARCHIVE_ORG_PROXY_URLS, got: %v", err)
	}
}
