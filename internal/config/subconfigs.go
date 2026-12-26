package config

// ServerConfig holds HTTP server, logging, auth session, and Grafana settings.
type ServerConfig struct {
	AppEnv              string
	HTTPAddr            string
	MetricsAddr         string
	GrafanaDashboardURL string
	PublicBaseURL       string
	LogLevel            string
	AutoMigrate         bool
	SessionSecret       string
}

// DBConfig holds PostgreSQL connection pool configuration.
type DBConfig struct {
	DatabaseURL string
	DBMaxConns  int32
	DBMinConns  int32
}

// StorageConfig holds MinIO S3 object storage and Nginx X-Accel-Redirect settings.
type StorageConfig struct {
	MinIOEndpoint           string
	MinIOAccessKey          string
	MinIOSecretKey          string
	MinIOBucket             string
	MinIOUseSSL             bool
	MinIORegion             string
	MediaPresignTTLSec      int
	NginxAccelCachePrefix   string
	NginxAccelNoCachePrefix string
}

// ScratchConfig holds ephemeral scratch directory and quota guard settings.
type ScratchConfig struct {
	TmpDir        string
	TmpMinFreeGiB int
}

// TwitchConfig holds Twitch API, Turbo playback, live capture, and backfill settings.
type TwitchConfig struct {
	TwitchChannelLogin      string
	TwitchBroadcasterID     string
	TwitchClientID          string
	TwitchClientSecret      string
	TwitchGQLClientID       string
	TwitchTurboOAuthToken   string
	TwitchAssertTurboAdFree bool
	TwitchMinSourceHeight   int
	TwitchProxyURL          string
	ArchiveOrgProxyURLs     string

	PollerIntervalSec   int
	HLSPollIntervalMS   int
	TokenRefreshLeadSec int
	DisconnectGraceSec  int
	BackfillConcurrency int
}

// ChatConfig holds live IRC chat chunking, emote mirroring, and JustLog backfill settings.
type ChatConfig struct {
	ChatChunkDurationMS     int64
	ChatTailFlushSec        int
	EmoteRefreshIntervalMin int
	JustLogBaseURL          string
}

// TranscodeConfig holds WebP sprite and AV1 transcode encoder configuration.
type TranscodeConfig struct {
	TranscodeEnabled        bool
	TranscodeEncoder        string // "nvenc" (Ada multi-head av1_nvenc) | "svtav1" (CPU libsvtav1)
	TranscodeWorkers        int
	TranscodeChunkTargetSec int
	NVENCSlots              []int  // e.g. [0, 0, 0, 0, 1, 1]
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
}

// CutterConfig holds VOD clip cutter concurrency, encoder, and retention settings.
type CutterConfig struct {
	CutEncoder            string // "nvenc" | "libx264"
	CutMaxConcurrentCopy  int
	CutMaxConcurrentNVENC int
	CutNVENCGPUs          []int
	CutMaxDurationCopySec int
	CutMaxDurationH264Sec int
	CutTimeoutSec         int
	ClipRetentionHours    int
}

// LinksConfig holds Vision LLM, YouTube Data API, and top-chrome crop geometry settings.
type LinksConfig struct {
	YouTubeAPIKey           string
	LinksExtractEnabled     bool
	LinksHideMergeWindowSec int
	LinksMinPresenceSec     int
	VisionLLMURL            string
	VisionLLMModel          string
	VisionLLMAPIKey         string
	VisionDisableThinking   bool

	// Top-chrome crop coordinates calibrated at 1920x1080.
	LinksURLCropX int
	LinksURLCropY int
	LinksURLCropW int
	LinksURLCropH int
	LinksTabCropX int
	LinksTabCropY int
	LinksTabCropW int
	LinksTabCropH int
}

// TwitchTrackerConfig holds Cloudflare-solved TwitchTracker chapter backfill settings.
type TwitchTrackerConfig struct {
	TwitchTrackerEnabled         bool
	TwitchTrackerChromeBin       string
	TwitchTrackerSolveTimeoutSec int
}

// MediaToolsConfig holds external FFmpeg/FFprobe executable paths.
type MediaToolsConfig struct {
	FFmpegBin  string
	FFprobeBin string
}
