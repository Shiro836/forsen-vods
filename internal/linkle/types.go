package linkle

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// Canonical game IDs matching seeded rows in linkle_games (migrations 014-015).
const (
	GameForsGuesser = "forsguesser"
	GameLinkle      = "linkle"
	GameLinkGrid    = "linkgrid"
	GameEmotle      = "emotle"
	GameRankle      = "rankle"
	GameHearTheChat = "hear_the_chat"
)

// Board UI primitive types rendered by shared web templates.
const (
	BoardTypeTimeline = "timeline" // ForsGuesser date slider + progressive clues
	BoardTypeCards    = "cards"    // Linkle 8-card progressive deduction board
	BoardTypeWire     = "wire"     // Link Grid & Hear the Chat 4->6 Mastermind wiring
	BoardTypeKeypad   = "keypad"   // Emote-le 24-emote visual keypad
	BoardTypeOrder    = "order"    // Views Rankle 5-link tap-to-swap ordering
)

// Declarative clue kinds resolved by ClueProvider and rendered by ClueStage.
const (
	ClueKindLinkCard     = "link_card"
	ClueKindChapterCard  = "chapter_card"
	ClueKindEmoteProfile = "emote_profile"
	ClueKindChatBurst    = "chat_burst"
	ClueKindCamCrop      = "cam_crop"
	ClueKindYTLogoCrop   = "yt_logo_crop"
	ClueKindPlayerFrame  = "player_frame"
	ClueKindAudioSlice   = "audio_slice"
	ClueKindThumbCrop    = "thumb_crop"
	ClueKindVideoMeta    = "video_meta"
)

// Sentinel errors returned by the engine, pool, media, and plugins.
var (
	ErrUnknownGame        = errors.New("linkle: unknown game")
	ErrPoolTooNarrow      = errors.New("linkle: not enough eligible items match filter")
	ErrInvalidAction      = errors.New("linkle: invalid turn action")
	ErrSessionNotActive   = errors.New("linkle: session is no longer active")
	ErrVisionBusy         = errors.New("linkle: vision analyzer busy, retry shortly")
	ErrVisionUnavailable  = errors.New("linkle: vision analyzer not configured")
	ErrFrameOverMasked    = errors.New("linkle: frame over-masked by giveaways")
	ErrCamOccluded        = errors.New("linkle: webcam occluded by giveaways")
	ErrLayoutUnsatisfied  = errors.New("linkle: frame layout did not satisfy requirement")
	ErrInvalidAssetToken  = errors.New("linkle: invalid or expired asset token")
	ErrGameForbidden      = errors.New("linkle: game not accessible for caller role")
	ErrVersionConflict    = errors.New("linkle: concurrent turn conflict, please retry")
)

// GameSpec describes static metadata for a registered GamePlugin.
type GameSpec struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Tagline       string `json:"tagline"`
	Entity        string `json:"entity"`         // "link", "chapter", or "both"
	BoardType     string `json:"board_type"`     // BoardType*
	BaseFilterDSL string `json:"base_filter"`    // mandatory non-overridable safety filter
	DefaultFilter string `json:"default_filter"` // recommended playable default filter
	SupportsAudio bool   `json:"supports_audio"`
	SupportsDaily bool   `json:"supports_daily"`
}

// ClueAssetRef is an opaque reference to a MinIO-cached derivative clue object
// (under linkle/clues/...). Raw StorageKey is stored inside server-only board_state
// and converted into a short-lived HMAC-signed URL only inside ProjectView for unlocked clues.
type ClueAssetRef struct {
	StorageKey  string `json:"storage_key"`
	ContentType string `json:"content_type"`
	Width       int    `json:"width,omitempty"`
	Height      int    `json:"height,omitempty"`
	DurationMS  int64  `json:"duration_ms,omitempty"`
}

// EmoteBarItem is a sanitized emote display entry for ClueKindEmoteProfile and keypads.
type EmoteBarItem struct {
	Code        string  `json:"code"`
	AssetURL    string  `json:"asset_url"` // mirrored /media/assets/emotes/... (leaks zero archive/YT ID)
	UniqueUsers int     `json:"unique_users,omitempty"`
	Share       float64 `json:"share,omitempty"` // 0..1
	Lift        float64 `json:"lift,omitempty"`
	Rank        int     `json:"rank,omitempty"`
}

// ChatToken is a single rendered segment inside a ChatBurstMsg (either plain text or a mirrored emote).
type ChatToken struct {
	Text     string `json:"text,omitempty"`
	Emote    string `json:"emote,omitempty"`
	EmoteURL string `json:"emote_url,omitempty"`
	Masked   bool   `json:"masked,omitempty"`
}

// ChatBurstMsg is a sanitized chat message with mirrored 7TV/BTTV/FFZ/Twitch emotes.
type ChatBurstMsg struct {
	DtMS   int64       `json:"dt_ms"`
	User   string      `json:"user"`
	Color  string      `json:"color"`
	Tokens []ChatToken `json:"tokens"`
}

// LayoutRequirement specifies what visual elements must be valid in a FrameLayout
// for a round/clue to accept the sampled timestamp.
type LayoutRequirement struct {
	NeedCam        bool
	NeedLinkBox    bool
	NeedYTLogo     bool
	HideCamInFrame bool // mask cam_rect out of player/game frame so Clue 1 never spoils Clue 3
	GameName       string
}

// VisualClueSet holds opaque MinIO clue assets extracted from a single analyzed VOD frame.
type VisualClueSet struct {
	ArchiveID     uuid.UUID       `json:"archive_id"`
	OffsetMS      int64           `json:"offset_ms"`
	Layout        *db.FrameLayout `json:"layout,omitempty"`
	CamAsset      *ClueAssetRef   `json:"cam_asset,omitempty"`
	YTLogoAsset   *ClueAssetRef   `json:"yt_logo_asset,omitempty"`
	PlayerAsset   *ClueAssetRef   `json:"player_asset,omitempty"`
	MaskedCount   int             `json:"masked_count"`
	FallbackUsed  bool            `json:"fallback_used"`
}

// WarmTarget identifies a future round whose Vision layout + crops should be
// pre-warmed sequentially in the background after Round 1 launches.
type WarmTarget struct {
	ArchiveID  uuid.UUID         `json:"archive_id"`
	EntityKind string            `json:"entity_kind"` // "link" or "chapter"
	LinkID     *uuid.UUID        `json:"link_id,omitempty"`
	ChapterID  *int64            `json:"chapter_id,omitempty"`
	OffsetsMS  []int64           `json:"offsets_ms"`
	Req        LayoutRequirement `json:"req"`
	AudioStart int64             `json:"audio_start_ms,omitempty"`
	AudioDurMS int64             `json:"audio_dur_ms,omitempty"`
	ThumbKeys  []string          `json:"thumb_keys,omitempty"`
}

// PublicClue is the strictly zero-leak client projection of a single clue slot.
// Locked clues emit ONLY ID, Kind, Label, Cost, and Locked=true (zero URLs or text).
type PublicClue struct {
	ID          string         `json:"id"`
	Kind        string         `json:"kind"`
	Label       string         `json:"label"`
	Cost        int            `json:"cost,omitempty"`
	Locked      bool           `json:"locked"`
	AssetURL    string         `json:"asset_url,omitempty"`
	AudioURL    string         `json:"audio_url,omitempty"`
	Title       string         `json:"title,omitempty"`
	Subtitle    string         `json:"subtitle,omitempty"`
	MetaLine    string         `json:"meta_line,omitempty"`
	Emotes      []EmoteBarItem `json:"emotes,omitempty"`
	Chat        []ChatBurstMsg `json:"chat,omitempty"`
	IsPremium   *bool          `json:"is_premium,omitempty"`
	MaskedCount int            `json:"masked_count,omitempty"`
}

// PublicOptionCard is a candidate link/chapter card shown on boards (never leaks hidden secrets).
type PublicOptionCard struct {
	Key          string `json:"key"`           // opaque option key ("opt_0"..)
	Label        string `json:"label"`         // e.g. "A", "1"
	Title        string `json:"title"`
	Channel      string `json:"channel,omitempty"`
	ThumbURL     string `json:"thumb_url,omitempty"`
	DurationText string `json:"duration_text,omitempty"`
	ViewsText    string `json:"views_text,omitempty"`    // omitted in Views Rankle until revealed
	OutcomeText  string `json:"outcome_text,omitempty"`  // omitted if secret
	Eliminated   bool   `json:"eliminated,omitempty"`
	Feedback     string `json:"feedback,omitempty"`      // "exact", "near", "far", "warm", "cold", "wrong", "locked"
	LockedSlot   int    `json:"locked_slot,omitempty"`   // 1-based locked rank for OrderList
	AssignedTo   string `json:"assigned_to,omitempty"`   // dossier key for WireGrid
	WatchURL     string `json:"watch_url,omitempty"`     // populated ONLY on reveal
}

// RevealSummary holds the post-round / post-game truth & 1-click jump to the VOD moment.
type RevealSummary struct {
	Headline      string     `json:"headline"`
	Subline       string     `json:"subline,omitempty"`
	ActualDate    string     `json:"actual_date,omitempty"`
	GuessedDate   string     `json:"guessed_date,omitempty"`
	DaysOff       int        `json:"days_off,omitempty"`
	Score         int        `json:"score"`
	MaxScore      int        `json:"max_score"`
	WatchURL      string     `json:"watch_url,omitempty"`
	WatchLabel    string     `json:"watch_label,omitempty"`
	ActualPct     float64    `json:"actual_pct,omitempty"`  // 0..100 for timeline reveal bar
	GuessedPct    float64    `json:"guessed_pct,omitempty"` // 0..100 for timeline reveal bar
	ShareText     string     `json:"share_text,omitempty"`
	ShareOneLine  string     `json:"share_one_line,omitempty"`
	Facts         []string   `json:"facts,omitempty"`
	RevealedAt    *time.Time `json:"revealed_at,omitempty"`
}

// PublicBoardView is the unified view model rendered by web templates for ALL games.
type PublicBoardView struct {
	SessionID     uuid.UUID          `json:"session_id"`
	GameID        string             `json:"game_id"`
	GameName      string             `json:"game_name"`
	BoardType     string             `json:"board_type"`
	Mode          string             `json:"mode"`
	Status        string             `json:"status"` // active, won, lost
	FilterDSL     string             `json:"filter_dsl,omitempty"`
	RoundIndex    int                `json:"round_index"`
	RoundCount    int                `json:"round_count"`
	Attempt       int                `json:"attempt"`
	MaxAttempts   int                `json:"max_attempts"`
	Score         int                `json:"score"`
	MaxScore      int                `json:"max_score"`
	Version       int                `json:"version"`
	PromptTitle   string             `json:"prompt_title,omitempty"`
	PromptSub     string             `json:"prompt_sub,omitempty"`
	Clues         []PublicClue       `json:"clues,omitempty"`
	CanUnlockClue bool               `json:"can_unlock_clue,omitempty"`
	NextClueLabel string             `json:"next_clue_label,omitempty"`
	NextClueCost  int                `json:"next_clue_cost,omitempty"`
	Options       []PublicOptionCard `json:"options,omitempty"`

	// Game-specific strongly typed sub-views (populated only by the matching BoardType):
	Timeline *TimelineView `json:"timeline,omitempty"` // ForsGuesser
	Wire     *WireView     `json:"wire,omitempty"`     // Link Grid & Hear the Chat
	Keypad   *KeypadView   `json:"keypad,omitempty"`   // Emote-le
	Order    *OrderView    `json:"order,omitempty"`    // Views Rankle

	// Post-round (multi-round ForsGuesser) or final reveal:
	RoundRevealed bool           `json:"round_revealed,omitempty"`
	HasNextRound  bool           `json:"has_next_round,omitempty"`
	Reveal        *RevealSummary `json:"reveal,omitempty"`
	RoundHistory  []RevealSummary `json:"round_history,omitempty"`
	Notice        string         `json:"notice,omitempty"`
}

// TimelineView powers ForsGuesser's native date slider.
type TimelineView struct {
	MinDate     string `json:"min_date"`     // YYYY-MM-DD
	MaxDate     string `json:"max_date"`     // YYYY-MM-DD
	MinDay      int    `json:"min_day"`      // 0
	MaxDay      int    `json:"max_day"`      // total days span
	DefaultDay  int    `json:"default_day"`  // midpoint
	DefaultDate string `json:"default_date"` // YYYY-MM-DD
	EntityKind  string `json:"entity_kind"`  // "link" or "chapter"
}

// WireDossier is one left-hand/top-hand clue dossier in WireGrid (Link Grid & Hear the Chat).
type WireDossier struct {
	Key        string       `json:"key"`         // "d_0".."d_3"
	Badge      string       `json:"badge"`       // "A".."D"
	Locked     bool         `json:"locked"`
	LockedTo   string       `json:"locked_to,omitempty"`
	Clues      []PublicClue `json:"clues"`
	LastResult string       `json:"last_result,omitempty"` // "locked", "wrong"
}

// WireView powers both Link Grid (4 Reactions -> 6 Links) and Hear the Chat (4 Audio -> 6 Chats).
type WireView struct {
	Dossiers    []WireDossier      `json:"dossiers"`
	Targets     []PublicOptionCard `json:"targets"`      // Link Grid targets (6 links)
	ChatTargets []WireChatTarget   `json:"chat_targets"` // Hear the Chat targets (6 chat dossiers)
	IsAudioMode bool               `json:"is_audio_mode"`
}

// WireChatTarget is a right-hand candidate chat dossier for Hear the Chat.
type WireChatTarget struct {
	Key        string         `json:"key"` // "t_0".."t_5"
	Label      string         `json:"label"`
	Emotes     []EmoteBarItem `json:"emotes,omitempty"`
	Chat       []ChatBurstMsg `json:"chat,omitempty"`
	ThumbURL   string         `json:"thumb_url,omitempty"`
	LockedBy   string         `json:"locked_by,omitempty"`
	Title      string         `json:"title,omitempty"`     // populated ONLY once locked/revealed
	WatchURL   string         `json:"watch_url,omitempty"` // populated ONLY once locked/revealed
}

// KeypadCell is a single guess cell in Emote-le's 5x3 history grid.
type KeypadCell struct {
	Code     string `json:"code"`
	AssetURL string `json:"asset_url"`
	State    string `json:"state"` // "exact" (top3), "near" (rank 4-7), "miss" (rank 8+)
}

// KeypadKey is a single button on Emote-le's 24-emote visual keypad.
type KeypadKey struct {
	Code     string `json:"code"`
	AssetURL string `json:"asset_url"`
	State    string `json:"state"` // "", "exact", "near", "miss"
}

// KeypadView powers Emote-le.
type KeypadView struct {
	PromptCard PublicOptionCard `json:"prompt_card"`
	AudioURL   string           `json:"audio_url,omitempty"`
	Rows       [][]KeypadCell   `json:"rows"`
	Keys       []KeypadKey      `json:"keys"`
	TargetSize int              `json:"target_size"` // 3
}

// OrderRow represents a single previous ordering attempt in Views Rankle.
type OrderRow struct {
	Slots []OrderSlotFeedback `json:"slots"`
}

// OrderSlotFeedback gives per-position feedback for one attempt.
type OrderSlotFeedback struct {
	Key   string `json:"key"`
	Title string `json:"title"`
	State string `json:"state"` // "exact", "near", "far"
}

// OrderView powers Views Rankle (5-link ordering with locked green slots).
type OrderView struct {
	MetricLabel string             `json:"metric_label"` // e.g. "YouTube Views (Highest #1 -> Lowest #5)"
	Items       []PublicOptionCard `json:"items"`        // current working order
	LockedKeys  map[int]string     `json:"locked_keys"`  // 0-based index -> locked option key
	History     []OrderRow         `json:"history"`
}

// TurnAction is a user action submitted via POST /games/{slug}/sessions/{id}/turn.
type TurnAction struct {
	Kind       string            `json:"kind"`                  // "guess", "unlock_clue", "next_round"
	OptionKey  string            `json:"option_key,omitempty"`  // Linkle card pick
	DateISO    string            `json:"date_iso,omitempty"`    // ForsGuesser YYYY-MM-DD
	Pairs      map[string]string `json:"pairs,omitempty"`       // WireGrid dossierKey -> targetKey
	EmoteCodes []string          `json:"emote_codes,omitempty"` // Emote-le 3 picked emotes
	OrderKeys  []string          `json:"order_keys,omitempty"`  // Views Rankle 5 ordered keys
}

// ActionOutcome is returned by GamePlugin.ApplyAction.
type ActionOutcome struct {
	NextBoard  json.RawMessage
	Status     string // active, won, lost
	Score      int
	MaxScore   int
	ScoreDelta int
	RoundIndex int
	Notice     string
}
