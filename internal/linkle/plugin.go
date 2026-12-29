package linkle

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// AssetSigner turns a private MinIO clue storage key (or static thumbnail key)
// into a short-lived HMAC-signed URL served by GET /games/asset/{token}.
type AssetSigner func(storageKey, contentType string) string

// PoolProvider supplies deterministically ordered candidate pools and hydrated
// records backed by querydsl + PostgreSQL.
type PoolProvider interface {
	ListLinks(ctx context.Context, baseDSL, userDSL string) ([]db.LinkPoolItem, error)
	ListChapters(ctx context.Context, baseDSL, userDSL string) ([]db.ChapterPoolItem, error)
	GetLinks(ctx context.Context, ids []uuid.UUID) ([]db.LinkCandidate, error)
	GetChapters(ctx context.Context, ids []int64) ([]db.ChapterCandidate, error)
	ListLinkEmotes(ctx context.Context, ids []uuid.UUID, maxRank int) (map[uuid.UUID][]db.EmoteStat, error)
	TopEmoteVocab(ctx context.Context, limit int) ([]db.EmoteVocabItem, error)
	ArchiveDateBounds(ctx context.Context) (minDate, maxDate time.Time, err error)
	HasCachedFrameLayout(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (bool, error)
}

// ClueProvider extracts and caches spoiler-free visual, audio, and chat clues
// from MinIO archives + Vision FrameAnalyzer.
type ClueProvider interface {
	EnsureLinkVisualClues(ctx context.Context, link db.LinkCandidate, req LayoutRequirement) (*VisualClueSet, error)
	EnsureChapterVisualClues(ctx context.Context, ch db.ChapterCandidate, req LayoutRequirement) (*VisualClueSet, error)
	LoadCleanChatBurst(ctx context.Context, archiveID uuid.UUID, centerMS, windowMS int64, spoilerHints ...string) ([]ChatBurstMsg, error)
	EnsureAudioClipAsset(ctx context.Context, archiveID uuid.UUID, startMS, durationMS int64) (ClueAssetRef, error)
	EnsureThumbAsset(ctx context.Context, minioThumbKey string, crop bool) (ClueAssetRef, error)
}

// BuildParams carries inputs to GamePlugin.BuildBoard.
type BuildParams struct {
	Mode      string            // daily, practice, custom
	SeedKey   string            // deterministic seed string
	FilterDSL string            // user/default AST filter (composed with plugin BaseFilterDSL)
	Options   map[string]string // optional mode params (e.g. entity=link|chapter|mixed)
	RNG       *rand.Rand        // deterministic ChaCha8 RNG seeded from SeedKey
	Pool      PoolProvider
	Clues     ClueProvider
}

// BuildResult is returned by GamePlugin.BuildBoard.
type BuildResult struct {
	InitialBoard json.RawMessage
	RoundCount   int
	MaxScore     int
	WarmTargets  []WarmTarget
}

// ActionParams carries inputs to GamePlugin.ApplyAction.
type ActionParams struct {
	Board  json.RawMessage
	Action TurnAction
	// Clues is optional and ONLY used when advancing to a lazy multi-round target
	// (e.g. ForsGuesser Round 2..5 if background pre-warm hasn't materialized it yet).
	// Single-round turn grading is strictly pure and never touches Clues.
	Clues ClueProvider
}

// ViewParams carries inputs to GamePlugin.RenderPublicView.
type ViewParams struct {
	Session *db.LinkleSession
	Signer  AssetSigner
}

// GamePlugin is the pure modular contract implemented by every Linkle game.
type GamePlugin interface {
	Spec() GameSpec
	BuildBoard(ctx context.Context, p BuildParams) (*BuildResult, error)
	ApplyAction(ctx context.Context, p ActionParams) (*ActionOutcome, error)
	RenderPublicView(p ViewParams) (*PublicBoardView, error)
}

// FrameAnalyzer runs structured Vision LLM bounding-box detection on a native 1080p JPEG
// to detect Forsen's webcam (cam_pos), YouTube player viewport (link_box),
// YouTube masthead logo (yt_logo), and date/alert giveaways (clue_hider).
type FrameAnalyzer interface {
	AnalyzeFrame(ctx context.Context, jpegBytes []byte, width, height int) (*db.FrameLayout, error)
}
