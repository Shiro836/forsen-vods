package linkle

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/querydsl"
)

// LinkleStore is the narrow consumer-side persistence contract required by the
// Linkle engine, pool provider, signal computer, and media clue cache.
type LinkleStore interface {
	ListLinkPool(ctx context.Context, where sq.Sqlizer, limit int) ([]db.LinkPoolItem, int, error)
	ListChapterPool(ctx context.Context, where sq.Sqlizer, limit int) ([]db.ChapterPoolItem, int, error)
	GetLinkCandidatesByIDs(ctx context.Context, ids []uuid.UUID) ([]db.LinkCandidate, error)
	GetChapterCandidatesByIDs(ctx context.Context, ids []int64) ([]db.ChapterCandidate, error)
	ListLinkEmotesForLinks(ctx context.Context, linkIDs []uuid.UUID, maxRank int) (map[uuid.UUID][]db.EmoteStat, error)
	ListTopEmoteVocabulary(ctx context.Context, limit int) ([]db.EmoteVocabItem, error)
	GetArchiveDateBounds(ctx context.Context) (minDate, maxDate time.Time, err error)
	GetFrameLayout(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (*db.FrameLayout, error)
	UpsertFrameLayout(ctx context.Context, fl *db.FrameLayout) error
	ReplaceArchiveLinkSignals(
		ctx context.Context,
		archiveID uuid.UUID,
		links []db.LinkSignal,
		linkEmotes map[uuid.UUID][]db.EmoteStat,
		chapters []db.ChapterSignal,
		chapEmotes map[int64][]db.EmoteStat,
	) error
	GetLinkSignalsStats(ctx context.Context) (*db.LinkSignalsStats, error)
	ListArchiveIDsForLinkSignals(ctx context.Context, force bool) ([]uuid.UUID, error)
	ListLinkleGames(ctx context.Context) ([]db.LinkleGameConfig, error)
	GetLinkleGame(ctx context.Context, gameID string) (*db.LinkleGameConfig, error)
	UpdateLinkleGameConfig(ctx context.Context, cfg *db.LinkleGameConfig) error
	GetDailyPuzzle(ctx context.Context, gameID string, date time.Time) (*db.LinkleDailyPuzzle, error)
	CreateDailyPuzzle(ctx context.Context, p *db.LinkleDailyPuzzle) error
	CreateLinkleSession(ctx context.Context, sess *db.LinkleSession) error
	GetLinkleSession(ctx context.Context, id uuid.UUID) (*db.LinkleSession, error)
	GetDailySession(ctx context.Context, playerKey, gameID string, date time.Time) (*db.LinkleSession, error)
	ApplyLinkleTurn(ctx context.Context, sess *db.LinkleSession, expectedVersion int, turn *db.LinkleTurn) error
	ListLinkleTurns(ctx context.Context, sessionID uuid.UUID) ([]db.LinkleTurn, error)
	ListRecentLinkleSessions(ctx context.Context, playerKey, gameID string, limit int) ([]db.LinkleSession, error)
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	ListArchiveLinks(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error)
	ListChapters(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error)
}

var _ LinkleStore = (*db.Store)(nil)

// DBPool implements PoolProvider by compiling combined Filter DSL expressions into
// parameterized Squirrel WHERE predicates executed directly in PostgreSQL.
type DBPool struct {
	store LinkleStore
}

var _ PoolProvider = (*DBPool)(nil)

// NewDBPool constructs a PostgreSQL-backed PoolProvider.
func NewDBPool(store LinkleStore) *DBPool {
	return &DBPool{store: store}
}

func (p *DBPool) ListLinks(ctx context.Context, baseDSL, userDSL string) ([]db.LinkPoolItem, error) {
	if p == nil || p.store == nil {
		return nil, fmt.Errorf("linkle: pool store is nil")
	}
	compiled, err := querydsl.CompileCombinedSQL(querydsl.EntityLink, baseDSL, userDSL)
	if err != nil {
		return nil, fmt.Errorf("linkle: compile link filter: %w", err)
	}
	items, _, err := p.store.ListLinkPool(ctx, compiled.Where, 0)
	if err != nil {
		return nil, fmt.Errorf("linkle: list link pool: %w", err)
	}
	return items, nil
}

func (p *DBPool) ListChapters(ctx context.Context, baseDSL, userDSL string) ([]db.ChapterPoolItem, error) {
	if p == nil || p.store == nil {
		return nil, fmt.Errorf("linkle: pool store is nil")
	}
	compiled, err := querydsl.CompileCombinedSQL(querydsl.EntityChapter, baseDSL, userDSL)
	if err != nil {
		return nil, fmt.Errorf("linkle: compile chapter filter: %w", err)
	}
	items, _, err := p.store.ListChapterPool(ctx, compiled.Where, 0)
	if err != nil {
		return nil, fmt.Errorf("linkle: list chapter pool: %w", err)
	}
	return items, nil
}

func (p *DBPool) GetLinks(ctx context.Context, ids []uuid.UUID) ([]db.LinkCandidate, error) {
	if p == nil || p.store == nil {
		return nil, fmt.Errorf("linkle: pool store is nil")
	}
	return p.store.GetLinkCandidatesByIDs(ctx, ids)
}

func (p *DBPool) GetChapters(ctx context.Context, ids []int64) ([]db.ChapterCandidate, error) {
	if p == nil || p.store == nil {
		return nil, fmt.Errorf("linkle: pool store is nil")
	}
	return p.store.GetChapterCandidatesByIDs(ctx, ids)
}

func (p *DBPool) ListLinkEmotes(ctx context.Context, ids []uuid.UUID, maxRank int) (map[uuid.UUID][]db.EmoteStat, error) {
	if p == nil || p.store == nil {
		return nil, fmt.Errorf("linkle: pool store is nil")
	}
	return p.store.ListLinkEmotesForLinks(ctx, ids, maxRank)
}

func (p *DBPool) TopEmoteVocab(ctx context.Context, limit int) ([]db.EmoteVocabItem, error) {
	if p == nil || p.store == nil {
		return nil, fmt.Errorf("linkle: pool store is nil")
	}
	return p.store.ListTopEmoteVocabulary(ctx, limit)
}

func (p *DBPool) ArchiveDateBounds(ctx context.Context) (minDate, maxDate time.Time, err error) {
	if p == nil || p.store == nil {
		return time.Time{}, time.Time{}, fmt.Errorf("linkle: pool store is nil")
	}
	return p.store.GetArchiveDateBounds(ctx)
}

func (p *DBPool) HasCachedFrameLayout(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (bool, error) {
	if p == nil || p.store == nil {
		return false, fmt.Errorf("linkle: pool store is nil")
	}
	_, err := p.store.GetFrameLayout(ctx, archiveID, offsetMS)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, db.ErrNotFound) {
		return false, nil
	}
	return false, fmt.Errorf("linkle: check cached frame layout: %w", err)
}
