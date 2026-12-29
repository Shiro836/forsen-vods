package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
)

const (
	LinkOutcomeEarlySkip = "early_skip"
	LinkOutcomeMidSkip   = "mid_skip"
	LinkOutcomeDonoCap   = "dono_cap"
	LinkOutcomeFinished  = "finished"
	LinkOutcomeOvertime  = "overtime"
	LinkOutcomeUnknown   = "unknown"

	LinkBoxLayoutNone       = "none"
	LinkBoxLayoutDefault    = "default"
	LinkBoxLayoutShorts     = "shorts"
	LinkBoxLayoutTheater    = "theater"
	LinkBoxLayoutFullscreen = "fullscreen"

	LinkleVisibilityAdmin  = "admin"
	LinkleVisibilityMod    = "mod"
	LinkleVisibilityPublic = "public"

	LinkleModeDaily    = "daily"
	LinkleModePractice = "practice"
	LinkleModeCustom   = "custom"

	LinkleStatusActive    = "active"
	LinkleStatusWon       = "won"
	LinkleStatusLost      = "lost"
	LinkleStatusAbandoned = "abandoned"
)

// ErrSessionVersionConflict is returned by ApplyLinkleTurn when the session's
// optimistic lock version does not match expectedVersion (or the session is missing).
var ErrSessionVersionConflict = errors.New("db: linkle session version conflict")

type LinkSignal struct {
	LinkID                uuid.UUID `json:"link_id"`
	UniqueChatters        int       `json:"unique_chatters"`
	MsgCount              int       `json:"msg_count"`
	Peak5sOffsetMS        int64     `json:"peak_5s_offset_ms"`
	Peak10sMsgs           int       `json:"peak_10s_msgs"`
	PeakCleanMsgs         int       `json:"peak_clean_msgs"`
	DistinctiveEmoteCount int       `json:"distinctive_emote_count"`
	EffectiveRemMS        int64     `json:"effective_rem_ms"`
	Outcome               string    `json:"outcome"`
	IsMuted               bool      `json:"is_muted"`
	ComputedAt            time.Time `json:"computed_at"`
}

type EmoteStat struct {
	Code        string  `json:"code"`
	UniqueUsers int     `json:"unique_users"`
	MsgHits     int     `json:"msg_hits"`
	Share       float64 `json:"share"`
	Lift        float64 `json:"lift"`
	Rank        int     `json:"rank"`
	Asset       string  `json:"asset"`
}

type ChapterSignal struct {
	ChapterID             int64     `json:"chapter_id"`
	UniqueChatters        int       `json:"unique_chatters"`
	MsgCount              int       `json:"msg_count"`
	Peak5sOffsetMS        int64     `json:"peak_5s_offset_ms"`
	Peak10sMsgs           int       `json:"peak_10s_msgs"`
	PeakCleanMsgs         int       `json:"peak_clean_msgs"`
	DistinctiveEmoteCount int       `json:"distinctive_emote_count"`
	IsMuted               bool      `json:"is_muted"`
	ComputedAt            time.Time `json:"computed_at"`
}

type PixelRect struct {
	X int `json:"x"`
	Y int `json:"y"`
	W int `json:"w"`
	H int `json:"h"`
}

type GiveawayBox struct {
	Kind   string `json:"kind"`
	X      int    `json:"x"`
	Y      int    `json:"y"`
	W      int    `json:"w"`
	H      int    `json:"h"`
	Reason string `json:"reason"`
}

type FrameLayout struct {
	ArchiveID       uuid.UUID     `json:"archive_id"`
	OffsetMS        int64         `json:"offset_ms"`
	FrameWidth      int           `json:"frame_width"`
	FrameHeight     int           `json:"frame_height"`
	CamVisible      bool          `json:"cam_visible"`
	Cam             PixelRect     `json:"cam"`
	LinkBoxVisible  bool          `json:"link_box_visible"`
	LinkBoxLayout   string        `json:"link_box_layout"`
	LinkBox         PixelRect     `json:"link_box"`
	YTLogoVisible   bool          `json:"yt_logo_visible"`
	YTLogoIsPremium bool          `json:"yt_logo_is_premium"`
	YTLogo          PixelRect     `json:"yt_logo"`
	Giveaways       []GiveawayBox `json:"giveaways"`
	Model           string        `json:"model"`
	AnalyzedAt      time.Time     `json:"analyzed_at"`
}

type LinkPoolItem struct {
	ID                    uuid.UUID `json:"id"`
	ArchiveID             uuid.UUID `json:"archive_id"`
	ArchiveStartedAt      time.Time `json:"archive_started_at"`
	StartMS               int64     `json:"start_ms"`
	YouTubeID             string    `json:"youtube_id"`
	ChannelName           string    `json:"channel_name"`
	YTViewCount           *int64    `json:"yt_view_count,omitempty"`
	YTDurationMS          int64     `json:"yt_duration_ms"`
	WatchedMS             int64     `json:"watched_ms"`
	HasSignals            bool      `json:"has_signals"`
	UniqueChatters        int       `json:"unique_chatters"`
	PeakCleanMsgs         int       `json:"peak_clean_msgs"`
	DistinctiveEmoteCount int       `json:"distinctive_emote_count"`
	Outcome               string    `json:"outcome"`
	IsMuted               bool      `json:"is_muted"`
}

type ChapterPoolItem struct {
	ID                    int64     `json:"id"`
	ArchiveID             uuid.UUID `json:"archive_id"`
	ArchiveStartedAt      time.Time `json:"archive_started_at"`
	OffsetMS              int64     `json:"offset_ms"`
	DurationMS            int64     `json:"duration_ms"`
	GameID                string    `json:"game_id"`
	GameName              string    `json:"game_name"`
	HasSignals            bool      `json:"has_signals"`
	UniqueChatters        int       `json:"unique_chatters"`
	PeakCleanMsgs         int       `json:"peak_clean_msgs"`
	DistinctiveEmoteCount int       `json:"distinctive_emote_count"`
	IsMuted               bool      `json:"is_muted"`
}

type LinkCandidate struct {
	ID                    uuid.UUID       `json:"id"`
	ArchiveID             uuid.UUID       `json:"archive_id"`
	ArchiveTitle          string          `json:"archive_title"`
	ArchiveStartedAt      time.Time       `json:"archive_started_at"`
	ArchiveHasAV1         bool            `json:"archive_has_av1"`
	ArchiveChatChunks     int             `json:"archive_chat_chunks"`
	ArchiveMutedSegments  json.RawMessage `json:"archive_muted_segments"`
	Kind                  string          `json:"kind"`
	Source                string          `json:"source"`
	YouTubeID             string          `json:"youtube_id"`
	URL                   string          `json:"url"`
	Title                 string          `json:"title"`
	ChannelName           string          `json:"channel_name"`
	ChannelURL            string          `json:"channel_url"`
	ChannelAvatarKey      string          `json:"channel_avatar_key,omitempty"`
	ThumbnailKey          string          `json:"thumbnail_key"`
	Tag                   string          `json:"tag"`
	StartMS               int64           `json:"start_ms"`
	EndMS                 int64           `json:"end_ms"`
	WatchedMS             int64           `json:"watched_ms"`
	YTDurationMS          int64           `json:"yt_duration_ms"`
	YTStartSec            int             `json:"yt_start_sec"`
	YTViewCount           *int64          `json:"yt_view_count,omitempty"`
	HasSignals            bool            `json:"has_signals"`
	UniqueChatters        int             `json:"unique_chatters"`
	MsgCount              int             `json:"msg_count"`
	Peak5sOffsetMS        int64           `json:"peak_5s_offset_ms"`
	Peak10sMsgs           int             `json:"peak_10s_msgs"`
	PeakCleanMsgs         int             `json:"peak_clean_msgs"`
	DistinctiveEmoteCount int             `json:"distinctive_emote_count"`
	EffectiveRemMS        int64           `json:"effective_rem_ms"`
	Outcome               string          `json:"outcome"`
	IsMuted               bool            `json:"is_muted"`
	TopEmotes             []EmoteStat     `json:"top_emotes"`
}

type ChapterCandidate struct {
	ID                    int64           `json:"id"`
	ArchiveID             uuid.UUID       `json:"archive_id"`
	ArchiveTitle          string          `json:"archive_title"`
	ArchiveStartedAt      time.Time       `json:"archive_started_at"`
	ArchiveDurationMS     int64           `json:"archive_duration_ms"`
	ArchiveHasAV1         bool            `json:"archive_has_av1"`
	ArchiveChatChunks     int             `json:"archive_chat_chunks"`
	ArchiveMutedSegments  json.RawMessage `json:"archive_muted_segments"`
	OffsetMS              int64           `json:"offset_ms"`
	DurationMS            int64           `json:"duration_ms"`
	GameID                string          `json:"game_id"`
	GameName              string          `json:"game_name"`
	Title                 string          `json:"title"`
	BoxArtURL             string          `json:"box_art_url"`
	HasSignals            bool            `json:"has_signals"`
	UniqueChatters        int             `json:"unique_chatters"`
	MsgCount              int             `json:"msg_count"`
	Peak5sOffsetMS        int64           `json:"peak_5s_offset_ms"`
	Peak10sMsgs           int             `json:"peak_10s_msgs"`
	PeakCleanMsgs         int             `json:"peak_clean_msgs"`
	DistinctiveEmoteCount int             `json:"distinctive_emote_count"`
	IsMuted               bool            `json:"is_muted"`
	TopEmotes             []EmoteStat     `json:"top_emotes"`
}

type EmoteVocabItem struct {
	Code      string `json:"code"`
	Asset     string `json:"asset"`
	LinkCount int    `json:"link_count"`
}

type LinkleGameConfig struct {
	GameID           string    `json:"game_id"`
	Visibility       string    `json:"visibility"`
	DailyEnabled     bool      `json:"daily_enabled"`
	DefaultFilterDSL string    `json:"default_filter_dsl"`
	SortOrder        int       `json:"sort_order"`
	UpdatedBy        string    `json:"updated_by"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type LinkleDailyPuzzle struct {
	GameID       string          `json:"game_id"`
	PuzzleDate   time.Time       `json:"puzzle_date"`
	SeedKey      string          `json:"seed_key"`
	FilterDSL    string          `json:"filter_dsl"`
	InitialBoard json.RawMessage `json:"initial_board"`
	CreatedAt    time.Time       `json:"created_at"`
}

type LinkleSession struct {
	ID          uuid.UUID       `json:"id"`
	GameID      string          `json:"game_id"`
	Mode        string          `json:"mode"`
	DailyDate   *time.Time      `json:"daily_date,omitempty"`
	SeedKey     string          `json:"seed_key"`
	FilterDSL   string          `json:"filter_dsl"`
	UserID      *uuid.UUID      `json:"user_id,omitempty"`
	PlayerKey   string          `json:"player_key"`
	Status      string          `json:"status"`
	Score       int             `json:"score"`
	MaxScore    int             `json:"max_score"`
	RoundIndex  int             `json:"round_index"`
	RoundCount  int             `json:"round_count"`
	TurnCount   int             `json:"turn_count"`
	Version     int             `json:"version"`
	BoardState  json.RawMessage `json:"board_state"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
}

type LinkleTurn struct {
	SessionID     uuid.UUID       `json:"session_id"`
	TurnSeq       int             `json:"turn_seq"`
	RoundIndex    int             `json:"round_index"`
	ActionKind    string          `json:"action_kind"`
	ActionPayload json.RawMessage `json:"action_payload"`
	ScoreDelta    int             `json:"score_delta"`
	CreatedAt     time.Time       `json:"created_at"`
}

type LinkSignalsStats struct {
	ComputedLinks          int `json:"computed_links"`
	TotalLinks             int `json:"total_links"`
	ComputedChapters       int `json:"computed_chapters"`
	TotalChapters          int `json:"total_chapters"`
	ComputedArchives       int `json:"computed_archives"`
	TotalArchivesWithLinks int `json:"total_archives_with_links"`
	CachedFrameLayouts     int `json:"cached_frame_layouts"`
}

const candidateTopEmotesMaxRank = 12

var (
	linkSignalColumns = []string{
		"link_id", "unique_chatters", "msg_count", "peak_5s_offset_ms", "peak_10s_msgs",
		"peak_clean_msgs", "distinctive_emote_count", "effective_rem_ms", "outcome", "is_muted",
		"computed_at",
	}
	linkSignalUpsertConflict = OnConflictDoUpdate(
		[]string{"link_id"},
		"unique_chatters = EXCLUDED.unique_chatters",
		"msg_count = EXCLUDED.msg_count",
		"peak_5s_offset_ms = EXCLUDED.peak_5s_offset_ms",
		"peak_10s_msgs = EXCLUDED.peak_10s_msgs",
		"peak_clean_msgs = EXCLUDED.peak_clean_msgs",
		"distinctive_emote_count = EXCLUDED.distinctive_emote_count",
		"effective_rem_ms = EXCLUDED.effective_rem_ms",
		"outcome = EXCLUDED.outcome",
		"is_muted = EXCLUDED.is_muted",
		"computed_at = EXCLUDED.computed_at",
	)

	linkEmoteStatColumns = []string{
		"link_id", "emote_code", "unique_users", "msg_hits", "share", "lift", "rank", "emote_asset",
	}

	chapterSignalColumns = []string{
		"chapter_id", "unique_chatters", "msg_count", "peak_5s_offset_ms", "peak_10s_msgs",
		"peak_clean_msgs", "distinctive_emote_count", "is_muted", "computed_at",
	}
	chapterSignalUpsertConflict = OnConflictDoUpdate(
		[]string{"chapter_id"},
		"unique_chatters = EXCLUDED.unique_chatters",
		"msg_count = EXCLUDED.msg_count",
		"peak_5s_offset_ms = EXCLUDED.peak_5s_offset_ms",
		"peak_10s_msgs = EXCLUDED.peak_10s_msgs",
		"peak_clean_msgs = EXCLUDED.peak_clean_msgs",
		"distinctive_emote_count = EXCLUDED.distinctive_emote_count",
		"is_muted = EXCLUDED.is_muted",
		"computed_at = EXCLUDED.computed_at",
	)

	chapterEmoteStatColumns = []string{
		"chapter_id", "emote_code", "unique_users", "msg_hits", "share", "lift", "rank", "emote_asset",
	}

	frameLayoutColumns = []string{
		"archive_id", "offset_ms", "frame_width", "frame_height",
		"cam_visible", "cam_x", "cam_y", "cam_w", "cam_h",
		"link_box_visible", "link_box_layout", "link_box_x", "link_box_y", "link_box_w", "link_box_h",
		"yt_logo_visible", "yt_logo_is_premium", "yt_logo_x", "yt_logo_y", "yt_logo_w", "yt_logo_h",
		"giveaways", "model", "analyzed_at",
	}
	frameLayoutUpsertConflict = OnConflictDoUpdate(
		[]string{"archive_id", "offset_ms"},
		"frame_width = EXCLUDED.frame_width",
		"frame_height = EXCLUDED.frame_height",
		"cam_visible = EXCLUDED.cam_visible",
		"cam_x = EXCLUDED.cam_x",
		"cam_y = EXCLUDED.cam_y",
		"cam_w = EXCLUDED.cam_w",
		"cam_h = EXCLUDED.cam_h",
		"link_box_visible = EXCLUDED.link_box_visible",
		"link_box_layout = EXCLUDED.link_box_layout",
		"link_box_x = EXCLUDED.link_box_x",
		"link_box_y = EXCLUDED.link_box_y",
		"link_box_w = EXCLUDED.link_box_w",
		"link_box_h = EXCLUDED.link_box_h",
		"yt_logo_visible = EXCLUDED.yt_logo_visible",
		"yt_logo_is_premium = EXCLUDED.yt_logo_is_premium",
		"yt_logo_x = EXCLUDED.yt_logo_x",
		"yt_logo_y = EXCLUDED.yt_logo_y",
		"yt_logo_w = EXCLUDED.yt_logo_w",
		"yt_logo_h = EXCLUDED.yt_logo_h",
		"giveaways = EXCLUDED.giveaways",
		"model = EXCLUDED.model",
		"analyzed_at = EXCLUDED.analyzed_at",
	)

	linkPoolColumns = []string{
		"l.id", "l.archive_id", "a.started_at", "l.start_ms",
		"l.youtube_id", "l.channel_name", "l.yt_view_count", "l.yt_duration_ms", "l.watched_ms",
		"(s.link_id IS NOT NULL)",
		"COALESCE(s.unique_chatters, 0)",
		"COALESCE(s.peak_clean_msgs, 0)",
		"COALESCE(s.distinctive_emote_count, 0)",
		"COALESCE(s.outcome, 'unknown')",
		"COALESCE(s.is_muted, FALSE)",
	}

	chapterPoolColumns = []string{
		"c.id", "c.archive_id", "a.started_at", "c.offset_ms", "c.duration_ms",
		"c.game_id", "c.game_name",
		"(cs.chapter_id IS NOT NULL)",
		"COALESCE(cs.unique_chatters, 0)",
		"COALESCE(cs.peak_clean_msgs, 0)",
		"COALESCE(cs.distinctive_emote_count, 0)",
		"COALESCE(cs.is_muted, FALSE)",
	}

	linkCandidateColumns = []string{
		"l.id", "l.archive_id", "a.title", "a.started_at", "(a.hls_av1_key <> '')",
		"a.chat_chunk_count", "a.muted_segments",
		"l.kind", "l.source", "l.youtube_id", "l.url", "l.title",
		"l.channel_name", "l.channel_url", "l.channel_avatar_key", "l.thumbnail_key", "l.tag",
		"l.start_ms", "l.end_ms", "l.watched_ms", "l.yt_duration_ms", "l.yt_start_sec", "l.yt_view_count",
		"(s.link_id IS NOT NULL)",
		"COALESCE(s.unique_chatters, 0)",
		"COALESCE(s.msg_count, 0)",
		"COALESCE(s.peak_5s_offset_ms, 0)",
		"COALESCE(s.peak_10s_msgs, 0)",
		"COALESCE(s.peak_clean_msgs, 0)",
		"COALESCE(s.distinctive_emote_count, 0)",
		"COALESCE(s.effective_rem_ms, 0)",
		"COALESCE(s.outcome, 'unknown')",
		"COALESCE(s.is_muted, FALSE)",
	}

	chapterCandidateColumns = []string{
		"c.id", "c.archive_id", "a.title", "a.started_at", "a.duration_ms",
		"(a.hls_av1_key <> '')", "a.chat_chunk_count", "a.muted_segments",
		"c.offset_ms", "c.duration_ms", "c.game_id", "c.game_name", "c.title", "c.box_art_url",
		"(cs.chapter_id IS NOT NULL)",
		"COALESCE(cs.unique_chatters, 0)",
		"COALESCE(cs.msg_count, 0)",
		"COALESCE(cs.peak_5s_offset_ms, 0)",
		"COALESCE(cs.peak_10s_msgs, 0)",
		"COALESCE(cs.peak_clean_msgs, 0)",
		"COALESCE(cs.distinctive_emote_count, 0)",
		"COALESCE(cs.is_muted, FALSE)",
	}

	linkleGameColumns = []string{
		"game_id", "visibility", "daily_enabled", "default_filter_dsl",
		"sort_order", "updated_by", "updated_at",
	}

	linkleDailyPuzzleColumns = []string{
		"game_id", "puzzle_date", "seed_key", "filter_dsl", "initial_board", "created_at",
	}

	linkleSessionColumns = []string{
		"id", "game_id", "mode", "daily_date", "seed_key", "filter_dsl",
		"user_id", "player_key", "status", "score", "max_score",
		"round_index", "round_count", "turn_count", "version", "board_state",
		"created_at", "updated_at", "completed_at",
	}

	linkleTurnColumns = []string{
		"session_id", "turn_seq", "round_index", "action_kind",
		"action_payload", "score_delta", "created_at",
	}
)

type joinSubquery struct {
	kind  string
	alias string
	inner sq.Sqlizer
}

func (j joinSubquery) ToSql() (string, []any, error) {
	innerSQL, args, err := j.inner.ToSql()
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf("%s (%s) AS %s", j.kind, innerSQL, j.alias), args, nil
}

func normalizeUTCDate(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}

func normalizeJSONObject(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("{}")
	}
	return raw
}

func clampShare(v float64) float32 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return float32(v)
}

func clampLift(v float64) float32 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return float32(v)
}

func clampRank(rank, fallback int) int16 {
	r := rank
	if r < 1 {
		r = fallback
	}
	if r < 1 {
		r = 1
	}
	if r > math.MaxInt16 {
		r = math.MaxInt16
	}
	return int16(r)
}

func normalizeEmoteStats(stats []EmoteStat) []EmoteStat {
	if len(stats) == 0 {
		return nil
	}
	idxByCode := make(map[string]int, len(stats))
	out := make([]EmoteStat, 0, len(stats))
	for _, st := range stats {
		code := strings.TrimSpace(st.Code)
		if code == "" || st.UniqueUsers <= 0 {
			continue
		}
		st.Code = code
		st.MsgHits = max(0, st.MsgHits)
		st.Asset = strings.TrimSpace(st.Asset)
		if idx, exists := idxByCode[code]; exists {
			out[idx] = st
			continue
		}
		idxByCode[code] = len(out)
		out = append(out, st)
	}
	for i := range out {
		out[i].Rank = int(clampRank(out[i].Rank, i+1))
	}
	return out
}

func dedupeLinkSignals(signals []LinkSignal, now time.Time) ([]LinkSignal, error) {
	if len(signals) == 0 {
		return nil, nil
	}
	idxByID := make(map[uuid.UUID]int, len(signals))
	out := make([]LinkSignal, 0, len(signals))
	for _, sig := range signals {
		if sig.LinkID == uuid.Nil {
			return nil, fmt.Errorf("db: replace archive link signals: link_id is required")
		}
		sig.UniqueChatters = max(0, sig.UniqueChatters)
		sig.MsgCount = max(0, sig.MsgCount)
		sig.Peak5sOffsetMS = max(int64(0), sig.Peak5sOffsetMS)
		sig.Peak10sMsgs = max(0, sig.Peak10sMsgs)
		sig.PeakCleanMsgs = max(0, sig.PeakCleanMsgs)
		sig.DistinctiveEmoteCount = max(0, sig.DistinctiveEmoteCount)
		sig.EffectiveRemMS = max(int64(0), sig.EffectiveRemMS)
		sig.Outcome = strings.TrimSpace(sig.Outcome)
		if sig.Outcome == "" {
			sig.Outcome = LinkOutcomeUnknown
		}
		if sig.ComputedAt.IsZero() {
			sig.ComputedAt = now
		} else {
			sig.ComputedAt = sig.ComputedAt.UTC()
		}
		if idx, exists := idxByID[sig.LinkID]; exists {
			out[idx] = sig
			continue
		}
		idxByID[sig.LinkID] = len(out)
		out = append(out, sig)
	}
	return out, nil
}

func dedupeChapterSignals(signals []ChapterSignal, now time.Time) ([]ChapterSignal, error) {
	if len(signals) == 0 {
		return nil, nil
	}
	idxByID := make(map[int64]int, len(signals))
	out := make([]ChapterSignal, 0, len(signals))
	for _, sig := range signals {
		if sig.ChapterID <= 0 {
			return nil, fmt.Errorf("db: replace archive link signals: chapter_id (%d) must be > 0", sig.ChapterID)
		}
		sig.UniqueChatters = max(0, sig.UniqueChatters)
		sig.MsgCount = max(0, sig.MsgCount)
		sig.Peak5sOffsetMS = max(int64(0), sig.Peak5sOffsetMS)
		sig.Peak10sMsgs = max(0, sig.Peak10sMsgs)
		sig.PeakCleanMsgs = max(0, sig.PeakCleanMsgs)
		sig.DistinctiveEmoteCount = max(0, sig.DistinctiveEmoteCount)
		if sig.ComputedAt.IsZero() {
			sig.ComputedAt = now
		} else {
			sig.ComputedAt = sig.ComputedAt.UTC()
		}
		if idx, exists := idxByID[sig.ChapterID]; exists {
			out[idx] = sig
			continue
		}
		idxByID[sig.ChapterID] = len(out)
		out = append(out, sig)
	}
	return out, nil
}

func buildUpsertLinkSignalsUnnestQuery(signals []LinkSignal) sq.InsertBuilder {
	n := len(signals)
	linkIDs := make([]uuid.UUID, n)
	uniqueChatters := make([]int32, n)
	msgCounts := make([]int32, n)
	peak5s := make([]int64, n)
	peak10s := make([]int32, n)
	peakClean := make([]int32, n)
	distinctive := make([]int32, n)
	effectiveRem := make([]int64, n)
	outcomes := make([]string, n)
	muted := make([]bool, n)
	computedAt := make([]time.Time, n)
	for i, sig := range signals {
		linkIDs[i] = sig.LinkID
		uniqueChatters[i] = int32(sig.UniqueChatters)
		msgCounts[i] = int32(sig.MsgCount)
		peak5s[i] = sig.Peak5sOffsetMS
		peak10s[i] = int32(sig.Peak10sMsgs)
		peakClean[i] = int32(sig.PeakCleanMsgs)
		distinctive[i] = int32(sig.DistinctiveEmoteCount)
		effectiveRem[i] = sig.EffectiveRemMS
		outcomes[i] = sig.Outcome
		muted[i] = sig.IsMuted
		computedAt[i] = sig.ComputedAt
	}
	return Psql.Insert("link_signals").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "link_id", PGType: "uuid[]", Values: linkIDs},
			UnnestColumn{Name: "unique_chatters", PGType: "int[]", Values: uniqueChatters},
			UnnestColumn{Name: "msg_count", PGType: "int[]", Values: msgCounts},
			UnnestColumn{Name: "peak_5s_offset_ms", PGType: "bigint[]", Values: peak5s},
			UnnestColumn{Name: "peak_10s_msgs", PGType: "int[]", Values: peak10s},
			UnnestColumn{Name: "peak_clean_msgs", PGType: "int[]", Values: peakClean},
			UnnestColumn{Name: "distinctive_emote_count", PGType: "int[]", Values: distinctive},
			UnnestColumn{Name: "effective_rem_ms", PGType: "bigint[]", Values: effectiveRem},
			UnnestColumn{Name: "outcome", PGType: "text[]", Values: outcomes},
			UnnestColumn{Name: "is_muted", PGType: "boolean[]", Values: muted},
			UnnestColumn{Name: "computed_at", PGType: "timestamptz[]", Values: computedAt},
		)).
		Columns(linkSignalColumns...).
		Select(sq.Select(linkSignalColumns...).From("v")).
		Suffix(linkSignalUpsertConflict)
}

func buildUpsertChapterSignalsUnnestQuery(signals []ChapterSignal) sq.InsertBuilder {
	n := len(signals)
	chapterIDs := make([]int64, n)
	uniqueChatters := make([]int32, n)
	msgCounts := make([]int32, n)
	peak5s := make([]int64, n)
	peak10s := make([]int32, n)
	peakClean := make([]int32, n)
	distinctive := make([]int32, n)
	muted := make([]bool, n)
	computedAt := make([]time.Time, n)
	for i, sig := range signals {
		chapterIDs[i] = sig.ChapterID
		uniqueChatters[i] = int32(sig.UniqueChatters)
		msgCounts[i] = int32(sig.MsgCount)
		peak5s[i] = sig.Peak5sOffsetMS
		peak10s[i] = int32(sig.Peak10sMsgs)
		peakClean[i] = int32(sig.PeakCleanMsgs)
		distinctive[i] = int32(sig.DistinctiveEmoteCount)
		muted[i] = sig.IsMuted
		computedAt[i] = sig.ComputedAt
	}
	return Psql.Insert("chapter_signals").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "chapter_id", PGType: "bigint[]", Values: chapterIDs},
			UnnestColumn{Name: "unique_chatters", PGType: "int[]", Values: uniqueChatters},
			UnnestColumn{Name: "msg_count", PGType: "int[]", Values: msgCounts},
			UnnestColumn{Name: "peak_5s_offset_ms", PGType: "bigint[]", Values: peak5s},
			UnnestColumn{Name: "peak_10s_msgs", PGType: "int[]", Values: peak10s},
			UnnestColumn{Name: "peak_clean_msgs", PGType: "int[]", Values: peakClean},
			UnnestColumn{Name: "distinctive_emote_count", PGType: "int[]", Values: distinctive},
			UnnestColumn{Name: "is_muted", PGType: "boolean[]", Values: muted},
			UnnestColumn{Name: "computed_at", PGType: "timestamptz[]", Values: computedAt},
		)).
		Columns(chapterSignalColumns...).
		Select(sq.Select(chapterSignalColumns...).From("v")).
		Suffix(chapterSignalUpsertConflict)
}

func (s *Store) ReplaceArchiveLinkSignals(
	ctx context.Context,
	archiveID uuid.UUID,
	links []LinkSignal,
	linkEmotes map[uuid.UUID][]EmoteStat,
	chapters []ChapterSignal,
	chapEmotes map[int64][]EmoteStat,
) error {
	if archiveID == uuid.Nil {
		return fmt.Errorf("db: replace archive link signals: archive_id is required")
	}

	now := time.Now().UTC()
	cleanedLinks, err := dedupeLinkSignals(links, now)
	if err != nil {
		return err
	}
	cleanedChapters, err := dedupeChapterSignals(chapters, now)
	if err != nil {
		return err
	}

	// Collect touched link IDs in deterministic order for clean delete+reinsert of emote stats.
	linkIDSeen := make(map[uuid.UUID]struct{}, len(cleanedLinks)+len(linkEmotes))
	touchedLinkIDs := make([]uuid.UUID, 0, len(cleanedLinks)+len(linkEmotes))
	for _, sig := range cleanedLinks {
		if _, ok := linkIDSeen[sig.LinkID]; !ok {
			linkIDSeen[sig.LinkID] = struct{}{}
			touchedLinkIDs = append(touchedLinkIDs, sig.LinkID)
		}
	}
	for id := range linkEmotes {
		if id == uuid.Nil {
			continue
		}
		if _, ok := linkIDSeen[id]; !ok {
			linkIDSeen[id] = struct{}{}
			touchedLinkIDs = append(touchedLinkIDs, id)
		}
	}

	var (
		leLinkIDs     []uuid.UUID
		leCodes       []string
		leUniqueUsers []int32
		leMsgHits     []int32
		leShares      []float32
		leLifts       []float32
		leRanks       []int16
		leAssets      []string
	)
	for _, linkID := range touchedLinkIDs {
		for _, st := range normalizeEmoteStats(linkEmotes[linkID]) {
			leLinkIDs = append(leLinkIDs, linkID)
			leCodes = append(leCodes, st.Code)
			leUniqueUsers = append(leUniqueUsers, int32(st.UniqueUsers))
			leMsgHits = append(leMsgHits, int32(st.MsgHits))
			leShares = append(leShares, clampShare(st.Share))
			leLifts = append(leLifts, clampLift(st.Lift))
			leRanks = append(leRanks, int16(st.Rank))
			leAssets = append(leAssets, st.Asset)
		}
	}

	// Collect touched chapter IDs in deterministic order for clean delete+reinsert of emote stats.
	chapIDSeen := make(map[int64]struct{}, len(cleanedChapters)+len(chapEmotes))
	touchedChapterIDs := make([]int64, 0, len(cleanedChapters)+len(chapEmotes))
	for _, sig := range cleanedChapters {
		if _, ok := chapIDSeen[sig.ChapterID]; !ok {
			chapIDSeen[sig.ChapterID] = struct{}{}
			touchedChapterIDs = append(touchedChapterIDs, sig.ChapterID)
		}
	}
	for id := range chapEmotes {
		if id <= 0 {
			continue
		}
		if _, ok := chapIDSeen[id]; !ok {
			chapIDSeen[id] = struct{}{}
			touchedChapterIDs = append(touchedChapterIDs, id)
		}
	}

	var (
		ceChapterIDs  []int64
		ceCodes       []string
		ceUniqueUsers []int32
		ceMsgHits     []int32
		ceShares      []float32
		ceLifts       []float32
		ceRanks       []int16
		ceAssets      []string
	)
	for _, chapID := range touchedChapterIDs {
		for _, st := range normalizeEmoteStats(chapEmotes[chapID]) {
			ceChapterIDs = append(ceChapterIDs, chapID)
			ceCodes = append(ceCodes, st.Code)
			ceUniqueUsers = append(ceUniqueUsers, int32(st.UniqueUsers))
			ceMsgHits = append(ceMsgHits, int32(st.MsgHits))
			ceShares = append(ceShares, clampShare(st.Share))
			ceLifts = append(ceLifts, clampLift(st.Lift))
			ceRanks = append(ceRanks, int16(st.Rank))
			ceAssets = append(ceAssets, st.Asset)
		}
	}

	if len(cleanedLinks) == 0 && len(touchedLinkIDs) == 0 && len(cleanedChapters) == 0 && len(touchedChapterIDs) == 0 {
		return nil
	}

	return dbtx.Execute(ctx, s, dbtx.ReadCommitted, func(txCtx context.Context) error {
		if len(cleanedLinks) > 0 {
			if _, err := s.Exec(txCtx, buildUpsertLinkSignalsUnnestQuery(cleanedLinks)); err != nil {
				return fmt.Errorf("db: upsert %d link signals for archive %s: %w", len(cleanedLinks), archiveID, err)
			}
		}

		if len(touchedLinkIDs) > 0 {
			delQ := Psql.Delete("link_emote_stats").Where(sq.Expr("link_id = ANY(?::uuid[])", touchedLinkIDs))
			if _, err := s.Exec(txCtx, delQ); err != nil {
				return fmt.Errorf("db: delete link emote stats for archive %s: %w", archiveID, err)
			}
			if len(leLinkIDs) > 0 {
				insQ := Psql.Insert("link_emote_stats").
					PrefixExpr(UnnestCTE("v",
						UnnestColumn{Name: "link_id", PGType: "uuid[]", Values: leLinkIDs},
						UnnestColumn{Name: "emote_code", PGType: "text[]", Values: leCodes},
						UnnestColumn{Name: "unique_users", PGType: "int[]", Values: leUniqueUsers},
						UnnestColumn{Name: "msg_hits", PGType: "int[]", Values: leMsgHits},
						UnnestColumn{Name: "share", PGType: "real[]", Values: leShares},
						UnnestColumn{Name: "lift", PGType: "real[]", Values: leLifts},
						UnnestColumn{Name: "rank", PGType: "smallint[]", Values: leRanks},
						UnnestColumn{Name: "emote_asset", PGType: "text[]", Values: leAssets},
					)).
					Columns(linkEmoteStatColumns...).
					Select(sq.Select(linkEmoteStatColumns...).From("v"))
				if _, err := s.Exec(txCtx, insQ); err != nil {
					return fmt.Errorf("db: insert %d link emote stats for archive %s: %w", len(leLinkIDs), archiveID, err)
				}
			}
		}

		if len(cleanedChapters) > 0 {
			if _, err := s.Exec(txCtx, buildUpsertChapterSignalsUnnestQuery(cleanedChapters)); err != nil {
				return fmt.Errorf("db: upsert %d chapter signals for archive %s: %w", len(cleanedChapters), archiveID, err)
			}
		}

		if len(touchedChapterIDs) > 0 {
			delQ := Psql.Delete("chapter_emote_stats").Where(sq.Expr("chapter_id = ANY(?::bigint[])", touchedChapterIDs))
			if _, err := s.Exec(txCtx, delQ); err != nil {
				return fmt.Errorf("db: delete chapter emote stats for archive %s: %w", archiveID, err)
			}
			if len(ceChapterIDs) > 0 {
				insQ := Psql.Insert("chapter_emote_stats").
					PrefixExpr(UnnestCTE("v",
						UnnestColumn{Name: "chapter_id", PGType: "bigint[]", Values: ceChapterIDs},
						UnnestColumn{Name: "emote_code", PGType: "text[]", Values: ceCodes},
						UnnestColumn{Name: "unique_users", PGType: "int[]", Values: ceUniqueUsers},
						UnnestColumn{Name: "msg_hits", PGType: "int[]", Values: ceMsgHits},
						UnnestColumn{Name: "share", PGType: "real[]", Values: ceShares},
						UnnestColumn{Name: "lift", PGType: "real[]", Values: ceLifts},
						UnnestColumn{Name: "rank", PGType: "smallint[]", Values: ceRanks},
						UnnestColumn{Name: "emote_asset", PGType: "text[]", Values: ceAssets},
					)).
					Columns(chapterEmoteStatColumns...).
					Select(sq.Select(chapterEmoteStatColumns...).From("v"))
				if _, err := s.Exec(txCtx, insQ); err != nil {
					return fmt.Errorf("db: insert %d chapter emote stats for archive %s: %w", len(ceChapterIDs), archiveID, err)
				}
			}
		}

		return nil
	})
}

func buildGetLinkSignalsStatsQuery() sq.SelectBuilder {
	perArchive := sq.Select(
		"l.archive_id",
		"COUNT(s.link_id) AS computed_links",
		"COUNT(l.id) AS total_links",
	).From("archive_links l").
		LeftJoin("link_signals s ON s.link_id = l.id").
		GroupBy("l.archive_id")

	linkAgg := sq.Select(
		"COALESCE(SUM(computed_links), 0)::int AS computed_links",
		"COALESCE(SUM(total_links), 0)::int AS total_links",
		"COUNT(*) FILTER (WHERE computed_links = total_links)::int AS computed_archives",
		"COUNT(*)::int AS total_archives_with_links",
	).FromSelect(perArchive, "ls")

	chapAgg := sq.Select(
		"COUNT(cs.chapter_id)::int AS computed_chapters",
		"COUNT(c.id)::int AS total_chapters",
	).From("archive_chapters c").
		LeftJoin("chapter_signals cs ON cs.chapter_id = c.id")

	layoutAgg := sq.Select(
		"COUNT(*)::int AS cached_frame_layouts",
	).From("frame_layouts")

	return Psql.Select(
		"la.computed_links",
		"la.total_links",
		"ca.computed_chapters",
		"ca.total_chapters",
		"la.computed_archives",
		"la.total_archives_with_links",
		"fa.cached_frame_layouts",
	).FromSelect(linkAgg, "la").
		JoinClause(joinSubquery{kind: "CROSS JOIN", alias: "ca", inner: chapAgg}).
		JoinClause(joinSubquery{kind: "CROSS JOIN", alias: "fa", inner: layoutAgg})
}

func (s *Store) GetLinkSignalsStats(ctx context.Context) (*LinkSignalsStats, error) {
	var stats LinkSignalsStats
	if err := s.QueryRow(ctx, buildGetLinkSignalsStatsQuery()).Scan(
		&stats.ComputedLinks,
		&stats.TotalLinks,
		&stats.ComputedChapters,
		&stats.TotalChapters,
		&stats.ComputedArchives,
		&stats.TotalArchivesWithLinks,
		&stats.CachedFrameLayouts,
	); err != nil {
		return nil, fmt.Errorf("db: get link signals stats: %w", err)
	}
	return &stats, nil
}

func buildListArchiveIDsForLinkSignalsQuery(force bool) sq.SelectBuilder {
	hasLinks := sq.Select("1").
		From("archive_links l").
		Where("l.archive_id = a.id")
	if !force {
		hasLinks = hasLinks.Where(NotExistsExpr(
			sq.Select("1").
				From("link_signals s").
				Where("s.link_id = l.id"),
		))
	}

	hasChapters := sq.Select("1").
		From("archive_chapters c").
		Where("c.archive_id = a.id")
	if !force {
		hasChapters = hasChapters.Where(NotExistsExpr(
			sq.Select("1").
				From("chapter_signals cs").
				Where("cs.chapter_id = c.id"),
		))
	}

	return Psql.Select("a.id").
		From("archives a").
		Where(sq.Gt{"a.chat_chunk_count": 0}).
		Where(sq.Or{
			ExistsExpr(hasLinks),
			ExistsExpr(hasChapters),
		}).
		OrderBy("a.started_at DESC", "a.id DESC")
}

func (s *Store) ListArchiveIDsForLinkSignals(ctx context.Context, force bool) ([]uuid.UUID, error) {
	ids, err := CollectRows(ctx, s, buildListArchiveIDsForLinkSignalsQuery(force), func(r Row) (uuid.UUID, error) {
		var id uuid.UUID
		err := r.Scan(&id)
		return id, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list archive ids for link signals (force=%t): %w", force, err)
	}
	if ids == nil {
		return []uuid.UUID{}, nil
	}
	return ids, nil
}

func scanFrameLayout(row Row) (FrameLayout, error) {
	var fl FrameLayout
	var giveawaysRaw []byte
	err := row.Scan(
		&fl.ArchiveID, &fl.OffsetMS, &fl.FrameWidth, &fl.FrameHeight,
		&fl.CamVisible, &fl.Cam.X, &fl.Cam.Y, &fl.Cam.W, &fl.Cam.H,
		&fl.LinkBoxVisible, &fl.LinkBoxLayout, &fl.LinkBox.X, &fl.LinkBox.Y, &fl.LinkBox.W, &fl.LinkBox.H,
		&fl.YTLogoVisible, &fl.YTLogoIsPremium, &fl.YTLogo.X, &fl.YTLogo.Y, &fl.YTLogo.W, &fl.YTLogo.H,
		&giveawaysRaw, &fl.Model, &fl.AnalyzedAt,
	)
	if err != nil {
		return FrameLayout{}, err
	}
	if len(giveawaysRaw) > 0 {
		if err := json.Unmarshal(giveawaysRaw, &fl.Giveaways); err != nil {
			return FrameLayout{}, fmt.Errorf("db: unmarshal frame layout giveaways for archive %s offset %d: %w", fl.ArchiveID, fl.OffsetMS, err)
		}
	}
	if fl.Giveaways == nil {
		fl.Giveaways = []GiveawayBox{}
	}
	return fl, nil
}

func (s *Store) GetFrameLayout(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (*FrameLayout, error) {
	if archiveID == uuid.Nil || offsetMS < 0 {
		return nil, fmt.Errorf("db: get frame layout: %w", ErrNotFound)
	}
	q := Psql.Select(frameLayoutColumns...).
		From("frame_layouts").
		Where(sq.Eq{"archive_id": archiveID, "offset_ms": offsetMS})
	out, err := scanFrameLayout(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get frame layout archive %s offset %d: %w", archiveID, offsetMS, err)
	}
	return &out, nil
}

func (s *Store) UpsertFrameLayout(ctx context.Context, fl *FrameLayout) error {
	if fl == nil {
		return fmt.Errorf("db: upsert frame layout: layout is nil")
	}
	if fl.ArchiveID == uuid.Nil {
		return fmt.Errorf("db: upsert frame layout: archive_id is required")
	}
	if fl.OffsetMS < 0 {
		return fmt.Errorf("db: upsert frame layout: offset_ms (%d) must be >= 0", fl.OffsetMS)
	}

	frameWidth := fl.FrameWidth
	if frameWidth <= 0 {
		frameWidth = 1920
	}
	frameHeight := fl.FrameHeight
	if frameHeight <= 0 {
		frameHeight = 1080
	}
	linkBoxLayout := strings.TrimSpace(fl.LinkBoxLayout)
	if linkBoxLayout == "" {
		linkBoxLayout = LinkBoxLayoutNone
	}
	giveaways := fl.Giveaways
	if giveaways == nil {
		giveaways = []GiveawayBox{}
	}
	giveawaysBytes, err := json.Marshal(giveaways)
	if err != nil {
		return fmt.Errorf("db: marshal frame layout giveaways: %w", err)
	}

	var analyzedAt any = NowExpr
	if !fl.AnalyzedAt.IsZero() {
		analyzedAt = fl.AnalyzedAt.UTC()
	}

	q := Psql.Insert("frame_layouts").
		Columns(frameLayoutColumns...).
		Values(
			fl.ArchiveID, fl.OffsetMS, frameWidth, frameHeight,
			fl.CamVisible, fl.Cam.X, fl.Cam.Y, fl.Cam.W, fl.Cam.H,
			fl.LinkBoxVisible, linkBoxLayout, fl.LinkBox.X, fl.LinkBox.Y, fl.LinkBox.W, fl.LinkBox.H,
			fl.YTLogoVisible, fl.YTLogoIsPremium, fl.YTLogo.X, fl.YTLogo.Y, fl.YTLogo.W, fl.YTLogo.H,
			giveawaysBytes, strings.TrimSpace(fl.Model), analyzedAt,
		).
		Suffix(frameLayoutUpsertConflict + " " + Returning(frameLayoutColumns...))

	out, err := scanFrameLayout(s.QueryRow(ctx, q))
	if err != nil {
		return fmt.Errorf("db: upsert frame layout archive %s offset %d: %w", fl.ArchiveID, fl.OffsetMS, err)
	}
	*fl = out
	return nil
}

func buildListLinkPoolQueries(where sq.Sqlizer, limit int) (sq.SelectBuilder, sq.SelectBuilder) {
	countQ := Psql.Select("COUNT(*)").
		From("archive_links l").
		Join("archives a ON a.id = l.archive_id").
		LeftJoin("link_signals s ON s.link_id = l.id")

	listQ := Psql.Select(linkPoolColumns...).
		From("archive_links l").
		Join("archives a ON a.id = l.archive_id").
		LeftJoin("link_signals s ON s.link_id = l.id").
		OrderBy("a.started_at ASC", "l.start_ms ASC", "l.id ASC")

	if where != nil {
		countQ = countQ.Where(where)
		listQ = listQ.Where(where)
	}
	if limit > 0 {
		listQ = listQ.Limit(uint64(limit))
	}
	return countQ, listQ
}

func scanLinkPoolItem(row Row) (LinkPoolItem, error) {
	var item LinkPoolItem
	err := row.Scan(
		&item.ID, &item.ArchiveID, &item.ArchiveStartedAt, &item.StartMS,
		&item.YouTubeID, &item.ChannelName, &item.YTViewCount, &item.YTDurationMS, &item.WatchedMS,
		&item.HasSignals, &item.UniqueChatters, &item.PeakCleanMsgs, &item.DistinctiveEmoteCount,
		&item.Outcome, &item.IsMuted,
	)
	return item, err
}

func (s *Store) ListLinkPool(ctx context.Context, where sq.Sqlizer, limit int) ([]LinkPoolItem, int, error) {
	countQ, listQ := buildListLinkPoolQueries(where, limit)

	var totalCount int
	if err := s.QueryRow(ctx, countQ).Scan(&totalCount); err != nil {
		return nil, 0, fmt.Errorf("db: count link pool: %w", err)
	}
	if totalCount == 0 {
		return []LinkPoolItem{}, 0, nil
	}

	items, err := CollectRows(ctx, s, listQ, scanLinkPoolItem)
	if err != nil {
		return nil, 0, fmt.Errorf("db: list link pool: %w", err)
	}
	if items == nil {
		items = []LinkPoolItem{}
	}
	return items, totalCount, nil
}

func buildListChapterPoolQueries(where sq.Sqlizer, limit int) (sq.SelectBuilder, sq.SelectBuilder) {
	countQ := Psql.Select("COUNT(*)").
		From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		LeftJoin("chapter_signals cs ON cs.chapter_id = c.id")

	listQ := Psql.Select(chapterPoolColumns...).
		From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		LeftJoin("chapter_signals cs ON cs.chapter_id = c.id").
		OrderBy("a.started_at ASC", "c.offset_ms ASC", "c.id ASC")

	if where != nil {
		countQ = countQ.Where(where)
		listQ = listQ.Where(where)
	}
	if limit > 0 {
		listQ = listQ.Limit(uint64(limit))
	}
	return countQ, listQ
}

func scanChapterPoolItem(row Row) (ChapterPoolItem, error) {
	var item ChapterPoolItem
	err := row.Scan(
		&item.ID, &item.ArchiveID, &item.ArchiveStartedAt, &item.OffsetMS, &item.DurationMS,
		&item.GameID, &item.GameName,
		&item.HasSignals, &item.UniqueChatters, &item.PeakCleanMsgs, &item.DistinctiveEmoteCount,
		&item.IsMuted,
	)
	return item, err
}

func (s *Store) ListChapterPool(ctx context.Context, where sq.Sqlizer, limit int) ([]ChapterPoolItem, int, error) {
	countQ, listQ := buildListChapterPoolQueries(where, limit)

	var totalCount int
	if err := s.QueryRow(ctx, countQ).Scan(&totalCount); err != nil {
		return nil, 0, fmt.Errorf("db: count chapter pool: %w", err)
	}
	if totalCount == 0 {
		return []ChapterPoolItem{}, 0, nil
	}

	items, err := CollectRows(ctx, s, listQ, scanChapterPoolItem)
	if err != nil {
		return nil, 0, fmt.Errorf("db: list chapter pool: %w", err)
	}
	if items == nil {
		items = []ChapterPoolItem{}
	}
	return items, totalCount, nil
}

func scanLinkCandidate(row Row) (LinkCandidate, error) {
	var c LinkCandidate
	var mutedRaw []byte
	err := row.Scan(
		&c.ID, &c.ArchiveID, &c.ArchiveTitle, &c.ArchiveStartedAt, &c.ArchiveHasAV1,
		&c.ArchiveChatChunks, &mutedRaw,
		&c.Kind, &c.Source, &c.YouTubeID, &c.URL, &c.Title,
		&c.ChannelName, &c.ChannelURL, &c.ChannelAvatarKey, &c.ThumbnailKey, &c.Tag,
		&c.StartMS, &c.EndMS, &c.WatchedMS, &c.YTDurationMS, &c.YTStartSec, &c.YTViewCount,
		&c.HasSignals, &c.UniqueChatters, &c.MsgCount, &c.Peak5sOffsetMS, &c.Peak10sMsgs,
		&c.PeakCleanMsgs, &c.DistinctiveEmoteCount, &c.EffectiveRemMS, &c.Outcome, &c.IsMuted,
	)
	if err != nil {
		return LinkCandidate{}, err
	}
	if len(mutedRaw) > 0 {
		c.ArchiveMutedSegments = append(json.RawMessage(nil), mutedRaw...)
	} else {
		c.ArchiveMutedSegments = json.RawMessage("[]")
	}
	c.TopEmotes = []EmoteStat{}
	return c, nil
}

func (s *Store) GetLinkCandidatesByIDs(ctx context.Context, ids []uuid.UUID) ([]LinkCandidate, error) {
	if len(ids) == 0 {
		return []LinkCandidate{}, nil
	}

	uniqueIDs := make([]uuid.UUID, 0, len(ids))
	seen := make(map[uuid.UUID]struct{}, len(ids))
	for _, id := range ids {
		if id == uuid.Nil {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniqueIDs = append(uniqueIDs, id)
	}
	if len(uniqueIDs) == 0 {
		return []LinkCandidate{}, nil
	}

	q := Psql.Select(linkCandidateColumns...).
		From("archive_links l").
		Join("archives a ON a.id = l.archive_id").
		LeftJoin("link_signals s ON s.link_id = l.id").
		Where(sq.Expr("l.id = ANY(?::uuid[])", uniqueIDs))

	rows, err := CollectRows(ctx, s, q, scanLinkCandidate)
	if err != nil {
		return nil, fmt.Errorf("db: get link candidates by ids: %w", err)
	}
	if len(rows) == 0 {
		return []LinkCandidate{}, nil
	}

	foundIDs := make([]uuid.UUID, len(rows))
	byID := make(map[uuid.UUID]LinkCandidate, len(rows))
	for i, c := range rows {
		foundIDs[i] = c.ID
		byID[c.ID] = c
	}

	emotesByLink, err := s.ListLinkEmotesForLinks(ctx, foundIDs, candidateTopEmotesMaxRank)
	if err != nil {
		return nil, err
	}

	out := make([]LinkCandidate, 0, len(rows))
	for _, id := range uniqueIDs {
		c, ok := byID[id]
		if !ok {
			continue
		}
		if emotes := emotesByLink[id]; len(emotes) > 0 {
			c.TopEmotes = emotes
		}
		out = append(out, c)
	}
	return out, nil
}

func scanChapterCandidate(row Row) (ChapterCandidate, error) {
	var c ChapterCandidate
	var mutedRaw []byte
	err := row.Scan(
		&c.ID, &c.ArchiveID, &c.ArchiveTitle, &c.ArchiveStartedAt, &c.ArchiveDurationMS,
		&c.ArchiveHasAV1, &c.ArchiveChatChunks, &mutedRaw,
		&c.OffsetMS, &c.DurationMS, &c.GameID, &c.GameName, &c.Title, &c.BoxArtURL,
		&c.HasSignals, &c.UniqueChatters, &c.MsgCount, &c.Peak5sOffsetMS, &c.Peak10sMsgs,
		&c.PeakCleanMsgs, &c.DistinctiveEmoteCount, &c.IsMuted,
	)
	if err != nil {
		return ChapterCandidate{}, err
	}
	if len(mutedRaw) > 0 {
		c.ArchiveMutedSegments = append(json.RawMessage(nil), mutedRaw...)
	} else {
		c.ArchiveMutedSegments = json.RawMessage("[]")
	}
	c.TopEmotes = []EmoteStat{}
	return c, nil
}

func (s *Store) GetChapterCandidatesByIDs(ctx context.Context, ids []int64) ([]ChapterCandidate, error) {
	if len(ids) == 0 {
		return []ChapterCandidate{}, nil
	}

	uniqueIDs := make([]int64, 0, len(ids))
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniqueIDs = append(uniqueIDs, id)
	}
	if len(uniqueIDs) == 0 {
		return []ChapterCandidate{}, nil
	}

	q := Psql.Select(chapterCandidateColumns...).
		From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		LeftJoin("chapter_signals cs ON cs.chapter_id = c.id").
		Where(sq.Expr("c.id = ANY(?::bigint[])", uniqueIDs))

	rows, err := CollectRows(ctx, s, q, scanChapterCandidate)
	if err != nil {
		return nil, fmt.Errorf("db: get chapter candidates by ids: %w", err)
	}
	if len(rows) == 0 {
		return []ChapterCandidate{}, nil
	}

	foundIDs := make([]int64, len(rows))
	byID := make(map[int64]ChapterCandidate, len(rows))
	for i, c := range rows {
		foundIDs[i] = c.ID
		byID[c.ID] = c
	}

	type chapterEmoteRow struct {
		chapterID int64
		stat      EmoteStat
	}
	emoteQ := Psql.Select(chapterEmoteStatColumns...).
		From("chapter_emote_stats").
		Where(sq.Expr("chapter_id = ANY(?::bigint[])", foundIDs)).
		Where(sq.LtOrEq{"rank": candidateTopEmotesMaxRank}).
		OrderBy("chapter_id ASC", "rank ASC", "emote_code ASC")
	emoteRows, err := CollectRows(ctx, s, emoteQ, func(r Row) (chapterEmoteRow, error) {
		var row chapterEmoteRow
		err := r.Scan(
			&row.chapterID, &row.stat.Code, &row.stat.UniqueUsers, &row.stat.MsgHits,
			&row.stat.Share, &row.stat.Lift, &row.stat.Rank, &row.stat.Asset,
		)
		return row, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list chapter emotes for candidates: %w", err)
	}

	emotesByChapter := make(map[int64][]EmoteStat, len(foundIDs))
	for _, er := range emoteRows {
		emotesByChapter[er.chapterID] = append(emotesByChapter[er.chapterID], er.stat)
	}

	out := make([]ChapterCandidate, 0, len(rows))
	for _, id := range uniqueIDs {
		c, ok := byID[id]
		if !ok {
			continue
		}
		if emotes := emotesByChapter[id]; len(emotes) > 0 {
			c.TopEmotes = emotes
		}
		out = append(out, c)
	}
	return out, nil
}

func (s *Store) ListLinkEmotesForLinks(ctx context.Context, linkIDs []uuid.UUID, maxRank int) (map[uuid.UUID][]EmoteStat, error) {
	if len(linkIDs) == 0 {
		return map[uuid.UUID][]EmoteStat{}, nil
	}

	q := Psql.Select(linkEmoteStatColumns...).
		From("link_emote_stats").
		Where(sq.Expr("link_id = ANY(?::uuid[])", linkIDs)).
		OrderBy("link_id ASC", "rank ASC", "emote_code ASC")
	if maxRank > 0 {
		q = q.Where(sq.LtOrEq{"rank": maxRank})
	}

	type linkEmoteRow struct {
		linkID uuid.UUID
		stat   EmoteStat
	}
	rows, err := CollectRows(ctx, s, q, func(r Row) (linkEmoteRow, error) {
		var row linkEmoteRow
		err := r.Scan(
			&row.linkID, &row.stat.Code, &row.stat.UniqueUsers, &row.stat.MsgHits,
			&row.stat.Share, &row.stat.Lift, &row.stat.Rank, &row.stat.Asset,
		)
		return row, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list link emotes for %d links: %w", len(linkIDs), err)
	}

	out := make(map[uuid.UUID][]EmoteStat, len(linkIDs))
	for _, row := range rows {
		out[row.linkID] = append(out[row.linkID], row.stat)
	}
	return out, nil
}

func (s *Store) ListTopEmoteVocabulary(ctx context.Context, limit int) ([]EmoteVocabItem, error) {
	if limit <= 0 {
		limit = 24
	}
	q := Psql.Select(
		"emote_code",
		"COALESCE(MAX(emote_asset) FILTER (WHERE emote_asset <> ''), '') AS emote_asset",
		"COUNT(*)::int AS link_count",
	).
		From("link_emote_stats").
		Where(sq.LtOrEq{"rank": 10}).
		GroupBy("emote_code").
		OrderBy("link_count DESC", "SUM(unique_users) DESC", "emote_code ASC").
		Limit(uint64(limit))

	items, err := CollectRows(ctx, s, q, func(r Row) (EmoteVocabItem, error) {
		var item EmoteVocabItem
		err := r.Scan(&item.Code, &item.Asset, &item.LinkCount)
		return item, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list top emote vocabulary: %w", err)
	}
	if items == nil {
		return []EmoteVocabItem{}, nil
	}
	return items, nil
}

func buildGetArchiveDateBoundsQuery() sq.SelectBuilder {
	return Psql.Select("MIN(started_at)", "MAX(started_at)").
		From("archives").
		Where(sq.Eq{"status": StatusReady}).
		Where(sq.NotEq{"hls_av1_key": ""})
}

func (s *Store) GetArchiveDateBounds(ctx context.Context) (minDate, maxDate time.Time, err error) {
	var minPtr, maxPtr *time.Time
	if err := s.QueryRow(ctx, buildGetArchiveDateBoundsQuery()).Scan(&minPtr, &maxPtr); err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("db: get archive date bounds: %w", err)
	}
	if minPtr != nil {
		minDate = minPtr.UTC()
	}
	if maxPtr != nil {
		maxDate = maxPtr.UTC()
	}
	return minDate, maxDate, nil
}

func scanLinkleGameConfig(row Row) (LinkleGameConfig, error) {
	var cfg LinkleGameConfig
	err := row.Scan(
		&cfg.GameID, &cfg.Visibility, &cfg.DailyEnabled, &cfg.DefaultFilterDSL,
		&cfg.SortOrder, &cfg.UpdatedBy, &cfg.UpdatedAt,
	)
	return cfg, err
}

func (s *Store) ListLinkleGames(ctx context.Context) ([]LinkleGameConfig, error) {
	q := Psql.Select(linkleGameColumns...).
		From("linkle_games").
		OrderBy("sort_order ASC", "game_id ASC")
	items, err := CollectRows(ctx, s, q, scanLinkleGameConfig)
	if err != nil {
		return nil, fmt.Errorf("db: list linkle games: %w", err)
	}
	if items == nil {
		return []LinkleGameConfig{}, nil
	}
	return items, nil
}

func (s *Store) GetLinkleGame(ctx context.Context, gameID string) (*LinkleGameConfig, error) {
	gameID = strings.TrimSpace(gameID)
	if gameID == "" {
		return nil, fmt.Errorf("db: get linkle game: %w", ErrNotFound)
	}
	q := Psql.Select(linkleGameColumns...).
		From("linkle_games").
		Where(sq.Eq{"game_id": gameID})
	out, err := scanLinkleGameConfig(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get linkle game %q: %w", gameID, err)
	}
	return &out, nil
}

func (s *Store) UpdateLinkleGameConfig(ctx context.Context, cfg *LinkleGameConfig) error {
	if cfg == nil {
		return fmt.Errorf("db: update linkle game config: config is nil")
	}
	gameID := strings.TrimSpace(cfg.GameID)
	if gameID == "" {
		return fmt.Errorf("db: update linkle game config: game_id is required")
	}
	visibility := strings.TrimSpace(cfg.Visibility)
	if visibility == "" {
		visibility = LinkleVisibilityAdmin
	}

	q := Psql.Update("linkle_games").
		Set("visibility", visibility).
		Set("daily_enabled", cfg.DailyEnabled).
		Set("default_filter_dsl", cfg.DefaultFilterDSL).
		Set("sort_order", int16(cfg.SortOrder)).
		Set("updated_by", strings.TrimSpace(cfg.UpdatedBy)).
		Set("updated_at", NowExpr).
		Where(sq.Eq{"game_id": gameID}).
		Suffix(Returning(linkleGameColumns...))

	out, err := scanLinkleGameConfig(s.QueryRow(ctx, q))
	if err != nil {
		return fmt.Errorf("db: update linkle game config %q: %w", gameID, err)
	}
	*cfg = out
	return nil
}

func scanLinkleDailyPuzzle(row Row) (LinkleDailyPuzzle, error) {
	var p LinkleDailyPuzzle
	var boardRaw []byte
	err := row.Scan(
		&p.GameID, &p.PuzzleDate, &p.SeedKey, &p.FilterDSL, &boardRaw, &p.CreatedAt,
	)
	if err != nil {
		return LinkleDailyPuzzle{}, err
	}
	p.PuzzleDate = normalizeUTCDate(p.PuzzleDate)
	if len(boardRaw) > 0 {
		p.InitialBoard = append(json.RawMessage(nil), boardRaw...)
	} else {
		p.InitialBoard = json.RawMessage("{}")
	}
	return p, nil
}

func (s *Store) GetDailyPuzzle(ctx context.Context, gameID string, date time.Time) (*LinkleDailyPuzzle, error) {
	gameID = strings.TrimSpace(gameID)
	if gameID == "" || date.IsZero() {
		return nil, fmt.Errorf("db: get daily puzzle: %w", ErrNotFound)
	}
	puzzleDate := normalizeUTCDate(date)
	q := Psql.Select(linkleDailyPuzzleColumns...).
		From("linkle_daily_puzzles").
		Where(sq.Eq{"game_id": gameID, "puzzle_date": puzzleDate})
	out, err := scanLinkleDailyPuzzle(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get daily puzzle %q (%s): %w", gameID, puzzleDate.Format("2006-01-02"), err)
	}
	return &out, nil
}

func (s *Store) CreateDailyPuzzle(ctx context.Context, p *LinkleDailyPuzzle) error {
	if p == nil {
		return fmt.Errorf("db: create daily puzzle: puzzle is nil")
	}
	gameID := strings.TrimSpace(p.GameID)
	if gameID == "" {
		return fmt.Errorf("db: create daily puzzle: game_id is required")
	}
	if p.PuzzleDate.IsZero() {
		return fmt.Errorf("db: create daily puzzle: puzzle_date is required")
	}
	seedKey := strings.TrimSpace(p.SeedKey)
	if seedKey == "" {
		return fmt.Errorf("db: create daily puzzle: seed_key is required")
	}
	puzzleDate := normalizeUTCDate(p.PuzzleDate)
	boardBytes := []byte(normalizeJSONObject(p.InitialBoard))

	q := Psql.Insert("linkle_daily_puzzles").
		Columns("game_id", "puzzle_date", "seed_key", "filter_dsl", "initial_board").
		Values(gameID, puzzleDate, seedKey, p.FilterDSL, boardBytes).
		Suffix(OnConflictDoNothing("game_id", "puzzle_date") + " " + Returning(linkleDailyPuzzleColumns...))

	out, err := scanLinkleDailyPuzzle(s.QueryRow(ctx, q))
	if err == nil {
		*p = out
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("db: create daily puzzle %q (%s): %w", gameID, puzzleDate.Format("2006-01-02"), err)
	}

	// Another concurrent caller created the daily puzzle first; re-fetch canonical row.
	existing, err := s.GetDailyPuzzle(ctx, gameID, puzzleDate)
	if err != nil {
		return err
	}
	*p = *existing
	return nil
}

func scanLinkleSession(row Row) (LinkleSession, error) {
	var sess LinkleSession
	var boardRaw []byte
	err := row.Scan(
		&sess.ID, &sess.GameID, &sess.Mode, &sess.DailyDate, &sess.SeedKey, &sess.FilterDSL,
		&sess.UserID, &sess.PlayerKey, &sess.Status, &sess.Score, &sess.MaxScore,
		&sess.RoundIndex, &sess.RoundCount, &sess.TurnCount, &sess.Version, &boardRaw,
		&sess.CreatedAt, &sess.UpdatedAt, &sess.CompletedAt,
	)
	if err != nil {
		return LinkleSession{}, err
	}
	if sess.DailyDate != nil {
		d := normalizeUTCDate(*sess.DailyDate)
		sess.DailyDate = &d
	}
	if len(boardRaw) > 0 {
		sess.BoardState = append(json.RawMessage(nil), boardRaw...)
	} else {
		sess.BoardState = json.RawMessage("{}")
	}
	return sess, nil
}

func (s *Store) CreateLinkleSession(ctx context.Context, sess *LinkleSession) error {
	if sess == nil {
		return fmt.Errorf("db: create linkle session: session is nil")
	}
	gameID := strings.TrimSpace(sess.GameID)
	if gameID == "" {
		return fmt.Errorf("db: create linkle session: game_id is required")
	}
	playerKey := strings.TrimSpace(sess.PlayerKey)
	if playerKey == "" {
		return fmt.Errorf("db: create linkle session: player_key is required")
	}
	mode := strings.TrimSpace(sess.Mode)
	if mode == "" {
		mode = LinkleModePractice
	}
	status := strings.TrimSpace(sess.Status)
	if status == "" {
		status = LinkleStatusActive
	}
	roundIndex := max(0, sess.RoundIndex)
	roundCount := max(1, sess.RoundCount)
	turnCount := max(0, sess.TurnCount)
	version := max(1, sess.Version)

	var dailyDate *time.Time
	if sess.DailyDate != nil && !sess.DailyDate.IsZero() {
		d := normalizeUTCDate(*sess.DailyDate)
		dailyDate = &d
	}

	cols := []string{
		"game_id", "mode", "daily_date", "seed_key", "filter_dsl",
		"user_id", "player_key", "status", "score", "max_score",
		"round_index", "round_count", "turn_count", "version", "board_state", "completed_at",
	}
	vals := []any{
		gameID, mode, dailyDate, sess.SeedKey, sess.FilterDSL,
		sess.UserID, playerKey, status, sess.Score, sess.MaxScore,
		int16(roundIndex), int16(roundCount), turnCount, version,
		[]byte(normalizeJSONObject(sess.BoardState)), sess.CompletedAt,
	}
	if sess.ID != uuid.Nil {
		cols = append([]string{"id"}, cols...)
		vals = append([]any{sess.ID}, vals...)
	}

	q := Psql.Insert("linkle_sessions").
		Columns(cols...).
		Values(vals...).
		Suffix(Returning(linkleSessionColumns...))

	out, err := scanLinkleSession(s.QueryRow(ctx, q))
	if err != nil {
		return fmt.Errorf("db: create linkle session: %w", err)
	}
	*sess = out
	return nil
}

func (s *Store) GetLinkleSession(ctx context.Context, id uuid.UUID) (*LinkleSession, error) {
	if id == uuid.Nil {
		return nil, fmt.Errorf("db: get linkle session: %w", ErrNotFound)
	}
	q := Psql.Select(linkleSessionColumns...).
		From("linkle_sessions").
		Where(sq.Eq{"id": id})
	out, err := scanLinkleSession(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get linkle session %s: %w", id, err)
	}
	return &out, nil
}

func (s *Store) GetDailySession(ctx context.Context, playerKey, gameID string, date time.Time) (*LinkleSession, error) {
	playerKey = strings.TrimSpace(playerKey)
	gameID = strings.TrimSpace(gameID)
	if playerKey == "" || gameID == "" || date.IsZero() {
		return nil, fmt.Errorf("db: get daily session: %w", ErrNotFound)
	}
	dailyDate := normalizeUTCDate(date)
	q := Psql.Select(linkleSessionColumns...).
		From("linkle_sessions").
		Where(sq.Eq{
			"player_key": playerKey,
			"game_id":    gameID,
			"mode":       LinkleModeDaily,
			"daily_date": dailyDate,
		})
	out, err := scanLinkleSession(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get daily session %q/%q (%s): %w", playerKey, gameID, dailyDate.Format("2006-01-02"), err)
	}
	return &out, nil
}

func scanLinkleTurn(row Row) (LinkleTurn, error) {
	var turn LinkleTurn
	var payloadRaw []byte
	err := row.Scan(
		&turn.SessionID, &turn.TurnSeq, &turn.RoundIndex, &turn.ActionKind,
		&payloadRaw, &turn.ScoreDelta, &turn.CreatedAt,
	)
	if err != nil {
		return LinkleTurn{}, err
	}
	if len(payloadRaw) > 0 {
		turn.ActionPayload = append(json.RawMessage(nil), payloadRaw...)
	} else {
		turn.ActionPayload = json.RawMessage("{}")
	}
	return turn, nil
}

func (s *Store) ApplyLinkleTurn(ctx context.Context, sess *LinkleSession, expectedVersion int, turn *LinkleTurn) error {
	if sess == nil {
		return fmt.Errorf("db: apply linkle turn: session is nil")
	}
	if sess.ID == uuid.Nil {
		return fmt.Errorf("db: apply linkle turn: session id is required")
	}
	if expectedVersion < 1 {
		return fmt.Errorf("db: apply linkle turn: expected version (%d) must be >= 1", expectedVersion)
	}
	if turn != nil && strings.TrimSpace(turn.ActionKind) == "" {
		return fmt.Errorf("db: apply linkle turn: action_kind is required")
	}

	status := strings.TrimSpace(sess.Status)
	if status == "" {
		status = LinkleStatusActive
	}
	roundIndex := max(0, sess.RoundIndex)
	roundCount := max(1, sess.RoundCount)
	turnCount := max(0, sess.TurnCount)
	if turn != nil && turn.TurnSeq > turnCount {
		turnCount = turn.TurnSeq
	}

	var updatedSess LinkleSession
	var insertedTurn LinkleTurn

	err := dbtx.Execute(ctx, s, dbtx.ReadCommitted, func(txCtx context.Context) error {
		updQ := Psql.Update("linkle_sessions").
			Set("status", status).
			Set("score", sess.Score).
			Set("max_score", sess.MaxScore).
			Set("round_index", int16(roundIndex)).
			Set("round_count", int16(roundCount)).
			Set("turn_count", turnCount).
			Set("version", sq.Expr("version + 1")).
			Set("board_state", []byte(normalizeJSONObject(sess.BoardState))).
			Set("completed_at", sess.CompletedAt).
			Set("updated_at", NowExpr).
			Where(sq.Eq{"id": sess.ID, "version": expectedVersion}).
			Suffix(Returning(linkleSessionColumns...))

		out, err := scanLinkleSession(s.QueryRow(txCtx, updQ))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return fmt.Errorf("db: apply linkle turn session %s (expected version %d): %w", sess.ID, expectedVersion, ErrSessionVersionConflict)
			}
			return fmt.Errorf("db: update linkle session %s: %w", sess.ID, err)
		}
		updatedSess = out

		if turn != nil {
			turnSeq := turn.TurnSeq
			if turnSeq < 1 {
				turnSeq = max(1, updatedSess.TurnCount)
			}
			turnRound := max(0, turn.RoundIndex)
			insQ := Psql.Insert("linkle_turns").
				Columns("session_id", "turn_seq", "round_index", "action_kind", "action_payload", "score_delta").
				Values(
					updatedSess.ID,
					turnSeq,
					int16(turnRound),
					strings.TrimSpace(turn.ActionKind),
					[]byte(normalizeJSONObject(turn.ActionPayload)),
					turn.ScoreDelta,
				).
				Suffix(Returning(linkleTurnColumns...))

			outTurn, err := scanLinkleTurn(s.QueryRow(txCtx, insQ))
			if err != nil {
				return fmt.Errorf("db: insert linkle turn session %s seq %d: %w", updatedSess.ID, turnSeq, err)
			}
			insertedTurn = outTurn
		}
		return nil
	})
	if err != nil {
		return err
	}

	*sess = updatedSess
	if turn != nil {
		*turn = insertedTurn
	}
	return nil
}

func (s *Store) ListLinkleTurns(ctx context.Context, sessionID uuid.UUID) ([]LinkleTurn, error) {
	if sessionID == uuid.Nil {
		return []LinkleTurn{}, nil
	}
	q := Psql.Select(linkleTurnColumns...).
		From("linkle_turns").
		Where(sq.Eq{"session_id": sessionID}).
		OrderBy("turn_seq ASC")
	turns, err := CollectRows(ctx, s, q, scanLinkleTurn)
	if err != nil {
		return nil, fmt.Errorf("db: list linkle turns for session %s: %w", sessionID, err)
	}
	if turns == nil {
		return []LinkleTurn{}, nil
	}
	return turns, nil
}

func (s *Store) ListRecentLinkleSessions(ctx context.Context, playerKey, gameID string, limit int) ([]LinkleSession, error) {
	playerKey = strings.TrimSpace(playerKey)
	if playerKey == "" {
		return []LinkleSession{}, nil
	}
	if limit <= 0 {
		limit = 20
	}
	q := Psql.Select(linkleSessionColumns...).
		From("linkle_sessions").
		Where(sq.Eq{"player_key": playerKey})
	if trimmed := strings.TrimSpace(gameID); trimmed != "" {
		q = q.Where(sq.Eq{"game_id": trimmed})
	}
	q = q.OrderBy("created_at DESC", "id DESC").Limit(uint64(limit))

	out, err := CollectRows(ctx, s, q, scanLinkleSession)
	if err != nil {
		return nil, fmt.Errorf("db: list recent linkle sessions for %q: %w", playerKey, err)
	}
	if out == nil {
		return []LinkleSession{}, nil
	}
	return out, nil
}
