package linkle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/querydsl"
)

const (
	defaultPrewarmTimeout = 90 * time.Second
	defaultPreviewLimit   = 20
	maxPreviewLimit       = 100
)

// GameCatalogEntry pairs a registered plugin's static spec with its DB-backed visibility/config.
type GameCatalogEntry struct {
	Spec   GameSpec            `json:"spec"`
	Config db.LinkleGameConfig `json:"config"`
}

// StartSessionReq carries inputs for creating or resuming a game session.
type StartSessionReq struct {
	GameID     string
	Mode       string            // daily, practice, custom
	FilterDSL  string            // custom user filter (ignored for daily)
	Options    map[string]string // optional mode flags (e.g. entity=link|chapter|mixed)
	CallerRole string            // "", "user", "mod", "admin"
	UserID     *uuid.UUID
	PlayerKey  string
	Now        time.Time // optional clock override; defaults to time.Now().UTC()
}

// ASTPreviewSample is a human-readable matched item shown in the Admin AST Playground.
type ASTPreviewSample struct {
	ID        string    `json:"id"`
	ArchiveID uuid.UUID `json:"archive_id"`
	Title     string    `json:"title"`
	Subtitle  string    `json:"subtitle,omitempty"`
	Date      string    `json:"date"`
	Meta      string    `json:"meta,omitempty"`
}

// ASTPreviewResult is returned by Engine.PreviewAST for the Admin AST Playground.
type ASTPreviewResult struct {
	Entity     string             `json:"entity"`
	Input      string             `json:"input"`
	ASTString  string             `json:"ast_string"`
	SQL        string             `json:"sql"`
	Args       []any              `json:"args"`
	TotalCount int                `json:"total_count"`
	Samples    []ASTPreviewSample `json:"samples"`
}

// EngineConfig configures the core Linkle Engine.
type EngineConfig struct {
	Store          LinkleStore
	Pool           PoolProvider
	Clues          ClueProvider
	AssetSecret    []byte
	AssetTokenTTL  time.Duration
	PrewarmTimeout time.Duration
	Logger         *slog.Logger
}

// Engine orchestrates registered GamePlugins, RBAC visibility gating, daily puzzles,
// session lifecycle with optimistic version fencing, AST previews, and background pre-warming.
type Engine struct {
	store          LinkleStore
	pool           PoolProvider
	clues          ClueProvider
	assetSecret    []byte
	assetTokenTTL  time.Duration
	prewarmTimeout time.Duration
	logger         *slog.Logger

	mu          sync.RWMutex
	plugins     map[string]GamePlugin
	pluginOrder []string
}

// NewEngine constructs a Linkle Engine without importing concrete game implementations.
func NewEngine(cfg EngineConfig) *Engine {
	pool := cfg.Pool
	if pool == nil && cfg.Store != nil {
		pool = NewDBPool(cfg.Store)
	}
	ttl := cfg.AssetTokenTTL
	if ttl <= 0 {
		ttl = defaultAssetTokenTTL
	}
	prewarmTimeout := cfg.PrewarmTimeout
	if prewarmTimeout <= 0 {
		prewarmTimeout = defaultPrewarmTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		store:          cfg.Store,
		pool:           pool,
		clues:          cfg.Clues,
		assetSecret:    append([]byte(nil), cfg.AssetSecret...),
		assetTokenTTL:  ttl,
		prewarmTimeout: prewarmTimeout,
		logger:         logger,
		plugins:        make(map[string]GamePlugin),
	}
}

// Register registers one or more GamePlugins with the engine.
func (e *Engine) Register(plugins ...GamePlugin) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, p := range plugins {
		if p == nil {
			continue
		}
		id := strings.TrimSpace(p.Spec().ID)
		if id == "" {
			continue
		}
		if _, exists := e.plugins[id]; !exists {
			e.pluginOrder = append(e.pluginOrder, id)
		}
		e.plugins[id] = p
	}
}

func (e *Engine) lookupPlugin(gameID string) (GamePlugin, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	p, ok := e.plugins[strings.TrimSpace(gameID)]
	return p, ok
}

// CanAccessVisibility reports whether callerRole may view and play a game with the given visibility.
func CanAccessVisibility(visibility, callerRole string) bool {
	role := strings.ToLower(strings.TrimSpace(callerRole))
	switch strings.ToLower(strings.TrimSpace(visibility)) {
	case db.LinkleVisibilityPublic:
		return true
	case db.LinkleVisibilityMod:
		return role == db.RoleMod || role == db.RoleAdmin
	default:
		// Default closed: admin-only for "admin" or any unrecognized value.
		return role == db.RoleAdmin
	}
}

// ListGames returns all registered games accessible to callerRole, sorted by DB sort_order.
func (e *Engine) ListGames(ctx context.Context, callerRole string) ([]GameCatalogEntry, error) {
	if e == nil || e.store == nil {
		return nil, fmt.Errorf("linkle: engine store is nil")
	}
	cfgs, err := e.store.ListLinkleGames(ctx)
	if err != nil {
		return nil, fmt.Errorf("linkle: list game configs: %w", err)
	}
	cfgByID := make(map[string]db.LinkleGameConfig, len(cfgs))
	for _, c := range cfgs {
		cfgByID[c.GameID] = c
	}

	e.mu.RLock()
	order := append([]string(nil), e.pluginOrder...)
	plugins := make(map[string]GamePlugin, len(e.plugins))
	for k, v := range e.plugins {
		plugins[k] = v
	}
	e.mu.RUnlock()

	entries := make([]GameCatalogEntry, 0, len(order))
	for i, id := range order {
		p := plugins[id]
		cfg, ok := cfgByID[id]
		if !ok {
			cfg = db.LinkleGameConfig{
				GameID:     id,
				Visibility: db.LinkleVisibilityAdmin,
				SortOrder:  i + 1,
			}
		}
		if !CanAccessVisibility(cfg.Visibility, callerRole) {
			continue
		}
		entries = append(entries, GameCatalogEntry{
			Spec:   p.Spec(),
			Config: cfg,
		})
	}

	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Config.SortOrder != entries[j].Config.SortOrder {
			return entries[i].Config.SortOrder < entries[j].Config.SortOrder
		}
		return entries[i].Spec.ID < entries[j].Spec.ID
	})
	return entries, nil
}

// GetGame returns a registered game's spec and DB config, enforcing visibility gating.
func (e *Engine) GetGame(ctx context.Context, gameID, callerRole string) (*GameCatalogEntry, error) {
	if e == nil || e.store == nil {
		return nil, fmt.Errorf("linkle: engine store is nil")
	}
	p, ok := e.lookupPlugin(gameID)
	if !ok {
		return nil, ErrUnknownGame
	}
	cfg, err := e.store.GetLinkleGame(ctx, gameID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			cfg = &db.LinkleGameConfig{
				GameID:     p.Spec().ID,
				Visibility: db.LinkleVisibilityAdmin,
			}
		} else {
			return nil, fmt.Errorf("linkle: get game config %q: %w", gameID, err)
		}
	}
	if !CanAccessVisibility(cfg.Visibility, callerRole) {
		return nil, ErrGameForbidden
	}
	return &GameCatalogEntry{
		Spec:   p.Spec(),
		Config: *cfg,
	}, nil
}

// UpdateGameConfig validates and persists admin configuration updates for a registered game.
func (e *Engine) UpdateGameConfig(ctx context.Context, cfg *db.LinkleGameConfig) error {
	if e == nil || e.store == nil {
		return fmt.Errorf("linkle: engine store is nil")
	}
	if cfg == nil {
		return fmt.Errorf("%w: config is nil", ErrInvalidAction)
	}
	p, ok := e.lookupPlugin(cfg.GameID)
	if !ok {
		return ErrUnknownGame
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Visibility)) {
	case db.LinkleVisibilityAdmin, db.LinkleVisibilityMod, db.LinkleVisibilityPublic:
		cfg.Visibility = strings.ToLower(strings.TrimSpace(cfg.Visibility))
	default:
		return fmt.Errorf("%w: invalid visibility %q", ErrInvalidAction, cfg.Visibility)
	}
	spec := p.Spec()
	if strings.TrimSpace(cfg.DefaultFilterDSL) != "" {
		if spec.Entity == querydsl.EntityLink || spec.Entity == querydsl.EntityChapter {
			if _, err := querydsl.CompileCombinedSQL(spec.Entity, spec.BaseFilterDSL, cfg.DefaultFilterDSL); err != nil {
				return fmt.Errorf("%w: invalid default filter: %v", ErrInvalidAction, err)
			}
		}
	}
	return e.store.UpdateLinkleGameConfig(ctx, cfg)
}

// PreviewAST parses, type-checks, and executes a Filter DSL query against PostgreSQL,
// returning the formatted AST, parameterized $N SQL, total match count, and hydrated samples.
func (e *Engine) PreviewAST(ctx context.Context, entity, dsl string, limit int) (*ASTPreviewResult, error) {
	if e == nil || e.store == nil {
		return nil, fmt.Errorf("linkle: engine store is nil")
	}
	entity = strings.ToLower(strings.TrimSpace(entity))
	if entity != querydsl.EntityLink && entity != querydsl.EntityChapter {
		return nil, fmt.Errorf("%w: entity must be %q or %q", ErrInvalidAction, querydsl.EntityLink, querydsl.EntityChapter)
	}
	if limit <= 0 {
		limit = defaultPreviewLimit
	}
	if limit > maxPreviewLimit {
		limit = maxPreviewLimit
	}

	compiled, err := querydsl.CompileSQL(entity, dsl)
	if err != nil {
		return nil, err
	}

	res := &ASTPreviewResult{
		Entity:    entity,
		Input:     dsl,
		ASTString: compiled.ASTString,
		SQL:       compiled.PreviewSQL,
		Args:      compiled.PreviewArgs,
		Samples:   []ASTPreviewSample{},
	}

	if entity == querydsl.EntityLink {
		items, total, err := e.store.ListLinkPool(ctx, compiled.Where, limit)
		if err != nil {
			return nil, fmt.Errorf("linkle: preview link pool: %w", err)
		}
		res.TotalCount = total
		if len(items) == 0 {
			return res, nil
		}
		ids := make([]uuid.UUID, len(items))
		for i, it := range items {
			ids[i] = it.ID
		}
		cands, err := e.store.GetLinkCandidatesByIDs(ctx, ids)
		if err != nil {
			return nil, fmt.Errorf("linkle: hydrate preview links: %w", err)
		}
		byID := make(map[uuid.UUID]db.LinkCandidate, len(cands))
		for _, c := range cands {
			byID[c.ID] = c
		}
		for _, it := range items {
			if c, ok := byID[it.ID]; ok {
				metaParts := []string{
					fmt.Sprintf("%d chatters", c.UniqueChatters),
					fmt.Sprintf("watched %s", FormatDurationShort(c.WatchedMS)),
				}
				if c.YTViewCount != nil && *c.YTViewCount > 0 {
					metaParts = append(metaParts, FormatViewsShort(*c.YTViewCount)+" views")
				}
				res.Samples = append(res.Samples, ASTPreviewSample{
					ID:        c.ID.String(),
					ArchiveID: c.ArchiveID,
					Title:     c.Title,
					Subtitle:  c.ChannelName,
					Date:      c.ArchiveStartedAt.UTC().Format("2006-01-02"),
					Meta:      strings.Join(metaParts, " · "),
				})
			} else {
				res.Samples = append(res.Samples, ASTPreviewSample{
					ID:        it.ID.String(),
					ArchiveID: it.ArchiveID,
					Title:     it.YouTubeID,
					Subtitle:  it.ChannelName,
					Date:      it.ArchiveStartedAt.UTC().Format("2006-01-02"),
				})
			}
		}
		return res, nil
	}

	items, total, err := e.store.ListChapterPool(ctx, compiled.Where, limit)
	if err != nil {
		return nil, fmt.Errorf("linkle: preview chapter pool: %w", err)
	}
	res.TotalCount = total
	if len(items) == 0 {
		return res, nil
	}
	ids := make([]int64, len(items))
	for i, it := range items {
		ids[i] = it.ID
	}
	cands, err := e.store.GetChapterCandidatesByIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("linkle: hydrate preview chapters: %w", err)
	}
	byID := make(map[int64]db.ChapterCandidate, len(cands))
	for _, c := range cands {
		byID[c.ID] = c
	}
	for _, it := range items {
		if c, ok := byID[it.ID]; ok {
			res.Samples = append(res.Samples, ASTPreviewSample{
				ID:        fmt.Sprintf("%d", c.ID),
				ArchiveID: c.ArchiveID,
				Title:     c.GameName,
				Subtitle:  c.Title,
				Date:      c.ArchiveStartedAt.UTC().Format("2006-01-02"),
				Meta:      fmt.Sprintf("%s · %d chatters", FormatDurationShort(c.DurationMS), c.UniqueChatters),
			})
		} else {
			res.Samples = append(res.Samples, ASTPreviewSample{
				ID:        fmt.Sprintf("%d", it.ID),
				ArchiveID: it.ArchiveID,
				Title:     it.GameName,
				Date:      it.ArchiveStartedAt.UTC().Format("2006-01-02"),
				Meta:      FormatDurationShort(it.DurationMS),
			})
		}
	}
	return res, nil
}

// StartSession starts a daily, practice, or custom game session, handling daily puzzle
// creation, race-safe 23505 daily session deduplication, and sequential background pre-warming.
func (e *Engine) StartSession(ctx context.Context, req StartSessionReq) (*PublicBoardView, error) {
	if e == nil || e.store == nil {
		return nil, fmt.Errorf("linkle: engine store is nil")
	}
	entry, err := e.GetGame(ctx, req.GameID, req.CallerRole)
	if err != nil {
		return nil, err
	}
	plugin, ok := e.lookupPlugin(entry.Spec.ID)
	if !ok {
		return nil, ErrUnknownGame
	}

	playerKey := strings.TrimSpace(req.PlayerKey)
	if playerKey == "" {
		return nil, fmt.Errorf("%w: player_key is required", ErrInvalidAction)
	}

	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = db.LinkleModePractice
	}
	switch mode {
	case db.LinkleModeDaily, db.LinkleModePractice, db.LinkleModeCustom:
	default:
		return nil, fmt.Errorf("%w: invalid mode %q", ErrInvalidAction, mode)
	}

	now := req.Now
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	if mode == db.LinkleModeDaily {
		if !entry.Spec.SupportsDaily || (!entry.Config.DailyEnabled && !strings.EqualFold(req.CallerRole, db.RoleAdmin)) {
			return nil, ErrGameForbidden
		}
		return e.startDailySession(ctx, plugin, entry, req, playerKey, now)
	}

	filterDSL := effectiveFilterDSL(entry.Spec, entry.Config, req.FilterDSL)
	seedKey := fmt.Sprintf("%s:%s:%s", mode, entry.Spec.ID, uuid.NewString())
	buildRes, err := plugin.BuildBoard(ctx, BuildParams{
		Mode:      mode,
		SeedKey:   seedKey,
		FilterDSL: filterDSL,
		Options:   req.Options,
		RNG:       SeededRNG(seedKey),
		Pool:      e.pool,
		Clues:     e.clues,
	})
	if err != nil {
		return nil, err
	}

	sess := &db.LinkleSession{
		ID:         uuid.New(),
		GameID:     entry.Spec.ID,
		Mode:       mode,
		SeedKey:    seedKey,
		FilterDSL:  filterDSL,
		UserID:     req.UserID,
		PlayerKey:  playerKey,
		Status:     db.LinkleStatusActive,
		Score:      0,
		MaxScore:   buildRes.MaxScore,
		RoundIndex: 0,
		RoundCount: max(1, buildRes.RoundCount),
		TurnCount:  0,
		Version:    1,
		BoardState: buildRes.InitialBoard,
	}
	if err := e.store.CreateLinkleSession(ctx, sess); err != nil {
		return nil, fmt.Errorf("linkle: create session: %w", err)
	}

	e.launchPrewarm(buildRes.WarmTargets)
	return e.renderView(plugin, sess)
}

func (e *Engine) startDailySession(
	ctx context.Context,
	plugin GamePlugin,
	entry *GameCatalogEntry,
	req StartSessionReq,
	playerKey string,
	now time.Time,
) (*PublicBoardView, error) {
	puzzleDate := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	// Return existing daily session if the player already started today's puzzle.
	existing, err := e.store.GetDailySession(ctx, playerKey, entry.Spec.ID, puzzleDate)
	if err == nil && existing != nil {
		return e.renderView(plugin, existing)
	}
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		return nil, fmt.Errorf("linkle: lookup daily session: %w", err)
	}

	puzzle, warmTargets, roundCount, maxScore, err := e.getOrCreateDailyPuzzle(ctx, plugin, entry, puzzleDate)
	if err != nil {
		return nil, err
	}

	// If puzzle was loaded from DB cache, derive RoundCount and MaxScore cleanly via RenderPublicView.
	if roundCount <= 0 {
		probeSess := &db.LinkleSession{
			GameID:     entry.Spec.ID,
			Mode:       db.LinkleModeDaily,
			DailyDate:  &puzzleDate,
			SeedKey:    puzzle.SeedKey,
			FilterDSL:  puzzle.FilterDSL,
			Status:     db.LinkleStatusActive,
			RoundCount: 1,
			Version:    1,
			BoardState: puzzle.InitialBoard,
		}
		if probeView, pErr := plugin.RenderPublicView(ViewParams{Session: probeSess, Signer: e.SignAssetURL}); pErr == nil && probeView != nil {
			roundCount = max(1, probeView.RoundCount)
			maxScore = probeView.MaxScore
		} else {
			roundCount = 1
		}
	}

	sess := &db.LinkleSession{
		ID:         uuid.New(),
		GameID:     entry.Spec.ID,
		Mode:       db.LinkleModeDaily,
		DailyDate:  &puzzleDate,
		SeedKey:    puzzle.SeedKey,
		FilterDSL:  puzzle.FilterDSL,
		UserID:     req.UserID,
		PlayerKey:  playerKey,
		Status:     db.LinkleStatusActive,
		Score:      0,
		MaxScore:   maxScore,
		RoundIndex: 0,
		RoundCount: max(1, roundCount),
		TurnCount:  0,
		Version:    1,
		BoardState: puzzle.InitialBoard,
	}
	if err := e.store.CreateLinkleSession(ctx, sess); err != nil {
		// Handle concurrent double-click race on idx_linkle_sessions_daily_unique (SQLSTATE 23505).
		if isPGUniqueViolation(err) {
			raceSess, fetchErr := e.store.GetDailySession(ctx, playerKey, entry.Spec.ID, puzzleDate)
			if fetchErr == nil && raceSess != nil {
				return e.renderView(plugin, raceSess)
			}
		}
		return nil, fmt.Errorf("linkle: create daily session: %w", err)
	}

	e.launchPrewarm(warmTargets)
	return e.renderView(plugin, sess)
}

func (e *Engine) getOrCreateDailyPuzzle(
	ctx context.Context,
	plugin GamePlugin,
	entry *GameCatalogEntry,
	puzzleDate time.Time,
) (*db.LinkleDailyPuzzle, []WarmTarget, int, int, error) {
	existing, err := e.store.GetDailyPuzzle(ctx, entry.Spec.ID, puzzleDate)
	if err == nil && existing != nil {
		return existing, nil, 0, 0, nil
	}
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		return nil, nil, 0, 0, fmt.Errorf("linkle: get daily puzzle: %w", err)
	}

	seedKey := fmt.Sprintf("daily:%s:%s", entry.Spec.ID, puzzleDate.Format("2006-01-02"))
	filterDSL := effectiveFilterDSL(entry.Spec, entry.Config, "")
	var canonicalOpts map[string]string
	if entry.Spec.ID == GameForsGuesser {
		canonicalOpts = map[string]string{"entity": "mixed"}
	}
	buildRes, err := plugin.BuildBoard(ctx, BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   seedKey,
		FilterDSL: filterDSL,
		Options:   canonicalOpts,
		RNG:       SeededRNG(seedKey),
		Pool:      e.pool,
		Clues:     e.clues,
	})
	if err != nil {
		return nil, nil, 0, 0, err
	}

	puzzle := &db.LinkleDailyPuzzle{
		GameID:       entry.Spec.ID,
		PuzzleDate:   puzzleDate,
		SeedKey:      seedKey,
		FilterDSL:    filterDSL,
		InitialBoard: buildRes.InitialBoard,
	}
	if err := e.store.CreateDailyPuzzle(ctx, puzzle); err != nil {
		return nil, nil, 0, 0, fmt.Errorf("linkle: persist daily puzzle: %w", err)
	}
	return puzzle, buildRes.WarmTargets, max(1, buildRes.RoundCount), buildRes.MaxScore, nil
}

// GetSessionView loads a session, enforces ownership and game visibility, and projects a zero-leak PublicBoardView.
func (e *Engine) GetSessionView(ctx context.Context, sessionID uuid.UUID, callerRole, playerKey string) (*PublicBoardView, error) {
	if e == nil || e.store == nil {
		return nil, fmt.Errorf("linkle: engine store is nil")
	}
	sess, err := e.store.GetLinkleSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if !canAccessSession(sess, callerRole, playerKey) {
		return nil, ErrGameForbidden
	}
	if _, err := e.GetGame(ctx, sess.GameID, callerRole); err != nil {
		return nil, err
	}
	plugin, ok := e.lookupPlugin(sess.GameID)
	if !ok {
		return nil, ErrUnknownGame
	}
	return e.renderView(plugin, sess)
}

// SubmitTurn applies a player's TurnAction through the matching GamePlugin and persists the
// transition atomically with optimistic version locking.
func (e *Engine) SubmitTurn(
	ctx context.Context,
	sessionID uuid.UUID,
	callerRole, playerKey string,
	action TurnAction,
) (*PublicBoardView, error) {
	if e == nil || e.store == nil {
		return nil, fmt.Errorf("linkle: engine store is nil")
	}
	sess, err := e.store.GetLinkleSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if !canAccessSession(sess, callerRole, playerKey) {
		return nil, ErrGameForbidden
	}
	if _, err := e.GetGame(ctx, sess.GameID, callerRole); err != nil {
		return nil, err
	}
	if sess.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	plugin, ok := e.lookupPlugin(sess.GameID)
	if !ok {
		return nil, ErrUnknownGame
	}

	outcome, err := plugin.ApplyAction(ctx, ActionParams{
		Board:  sess.BoardState,
		Action: action,
		Clues:  e.clues,
	})
	if err != nil {
		return nil, err
	}

	actionPayload, err := json.Marshal(action)
	if err != nil {
		return nil, fmt.Errorf("linkle: marshal turn action: %w", err)
	}

	expectedVersion := sess.Version
	nextTurnSeq := sess.TurnCount + 1
	sess.BoardState = outcome.NextBoard
	if outcome.Status != "" {
		sess.Status = outcome.Status
	}
	sess.Score = outcome.Score
	if outcome.MaxScore > 0 {
		sess.MaxScore = outcome.MaxScore
	}
	sess.RoundIndex = outcome.RoundIndex
	sess.TurnCount = nextTurnSeq
	if sess.Status == db.LinkleStatusWon || sess.Status == db.LinkleStatusLost {
		now := time.Now().UTC()
		sess.CompletedAt = &now
	}

	actionKind := strings.TrimSpace(action.Kind)
	if actionKind == "" {
		actionKind = "guess"
	}
	turn := &db.LinkleTurn{
		SessionID:     sess.ID,
		TurnSeq:       nextTurnSeq,
		RoundIndex:    outcome.RoundIndex,
		ActionKind:    actionKind,
		ActionPayload: actionPayload,
		ScoreDelta:    outcome.ScoreDelta,
	}

	if err := e.store.ApplyLinkleTurn(ctx, sess, expectedVersion, turn); err != nil {
		if errors.Is(err, db.ErrSessionVersionConflict) {
			return nil, ErrVersionConflict
		}
		return nil, fmt.Errorf("linkle: apply turn: %w", err)
	}

	view, err := e.renderView(plugin, sess)
	if err != nil {
		return nil, err
	}
	if outcome.Notice != "" && view.Notice == "" {
		view.Notice = outcome.Notice
	}
	return view, nil
}

// SignAssetURL converts a private linkle/clues/ MinIO key into a signed `/games/asset/{token}` URL.
func (e *Engine) SignAssetURL(storageKey, contentType string) string {
	if e == nil || strings.TrimSpace(storageKey) == "" {
		return ""
	}
	tok, err := SignAssetToken(e.assetSecret, storageKey, contentType, e.assetTokenTTL)
	if err != nil {
		return ""
	}
	return "/games/asset/" + tok
}

// VerifyAssetToken verifies an incoming asset token using the engine's configured secret.
func (e *Engine) VerifyAssetToken(token string) (storageKey, contentType string, err error) {
	if e == nil {
		return "", "", ErrInvalidAssetToken
	}
	return VerifyAssetToken(e.assetSecret, token, time.Now().UTC())
}

func (e *Engine) renderView(plugin GamePlugin, sess *db.LinkleSession) (*PublicBoardView, error) {
	view, err := plugin.RenderPublicView(ViewParams{
		Session: sess,
		Signer:  e.SignAssetURL,
	})
	if err != nil {
		return nil, err
	}
	if view.SessionID == uuid.Nil {
		view.SessionID = sess.ID
	}
	if view.GameID == "" {
		view.GameID = sess.GameID
	}
	if view.Mode == "" {
		view.Mode = sess.Mode
	}
	if view.Status == "" {
		view.Status = sess.Status
	}
	view.Version = sess.Version
	return view, nil
}

func (e *Engine) launchPrewarm(targets []WarmTarget) {
	if len(targets) == 0 || e.clues == nil {
		return
	}
	copied := append([]WarmTarget(nil), targets...)
	go func() {
		warmCtx, cancel := context.WithTimeout(
			ContextWithVisionPriority(context.WithoutCancel(context.Background()), VisionPriorityLow),
			e.prewarmTimeout,
		)
		defer cancel()

		mcs, isMCS := e.clues.(*MediaClueService)

		var audioTargets []WarmTarget
		var visualTargets []WarmTarget
		var thumbKeys []string
		seenThumb := make(map[string]struct{})
		for _, t := range copied {
			if t.AudioDurMS > 0 {
				audioTargets = append(audioTargets, t)
			}
			if len(t.OffsetsMS) > 0 {
				visualTargets = append(visualTargets, t)
			}
			for _, tk := range t.ThumbKeys {
				tk = strings.TrimSpace(tk)
				if tk == "" {
					continue
				}
				if _, dup := seenThumb[tk]; dup {
					continue
				}
				seenThumb[tk] = struct{}{}
				thumbKeys = append(thumbKeys, tk)
			}
		}

		var tracksWG sync.WaitGroup

		// Track 1 (Fast local media track): warm Round 0's audio clips (e.g. 3.5s + 8s)
		// and primary raw 1080p frame IMMEDIATELY in parallel (~150-300ms) so fast players
		// never block on Vision LLM for audio clues or programmatic frame rendering, then
		// warm later rounds' audio, raw frames, and card thumbnails.
		if len(audioTargets) > 0 || len(thumbKeys) > 0 || (isMCS && len(visualTargets) > 0) {
			tracksWG.Add(1)
			go func() {
				defer tracksWG.Done()
				type fastJob func()
				var jobs []fastJob

				// Interleave Round 0 audio + Round 0 raw frame first so Round 0 finishes ASAP.
				round0AudioCount := min(2, len(audioTargets))
				for i := 0; i < round0AudioCount; i++ {
					t := audioTargets[i]
					jobs = append(jobs, func() {
						if _, err := e.clues.EnsureAudioClipAsset(warmCtx, t.ArchiveID, t.AudioStart, t.AudioDurMS); err != nil && warmCtx.Err() == nil {
							e.logger.Warn("linkle prewarm audio clue failed",
								"archive_id", t.ArchiveID,
								"audio_start_ms", t.AudioStart,
								"err", err,
							)
						}
					})
				}
				if isMCS && len(visualTargets) > 0 && len(visualTargets[0].OffsetsMS) > 0 {
					t0 := visualTargets[0]
					jobs = append(jobs, func() {
						if err := mcs.PrewarmRawFrame(warmCtx, t0.ArchiveID, t0.OffsetsMS[0]); err != nil && warmCtx.Err() == nil {
							e.logger.Warn("linkle prewarm raw frame failed",
								"archive_id", t0.ArchiveID,
								"offset_ms", t0.OffsetsMS[0],
								"err", err,
							)
						}
					})
				}
				for _, tk := range thumbKeys {
					key := tk
					jobs = append(jobs, func() {
						if _, err := e.clues.EnsureThumbAsset(warmCtx, key, false); err != nil && warmCtx.Err() == nil {
							e.logger.Warn("linkle prewarm thumb clue failed",
								"thumb_key", key,
								"err", err,
							)
						}
					})
				}
				for i := round0AudioCount; i < len(audioTargets); i++ {
					t := audioTargets[i]
					jobs = append(jobs, func() {
						if _, err := e.clues.EnsureAudioClipAsset(warmCtx, t.ArchiveID, t.AudioStart, t.AudioDurMS); err != nil && warmCtx.Err() == nil {
							e.logger.Warn("linkle prewarm audio clue failed",
								"archive_id", t.ArchiveID,
								"audio_start_ms", t.AudioStart,
								"err", err,
							)
						}
					})
				}
				if isMCS && len(visualTargets) > 1 {
					for i := 1; i < len(visualTargets); i++ {
						ti := visualTargets[i]
						if len(ti.OffsetsMS) == 0 {
							continue
						}
						jobs = append(jobs, func() {
							if err := mcs.PrewarmRawFrame(warmCtx, ti.ArchiveID, ti.OffsetsMS[0]); err != nil && warmCtx.Err() == nil {
								e.logger.Warn("linkle prewarm raw frame failed",
									"archive_id", ti.ArchiveID,
									"offset_ms", ti.OffsetsMS[0],
									"err", err,
								)
							}
						})
					}
				}

				// Run fast media jobs with bounded concurrency (2 workers) in priority order.
				jobCh := make(chan fastJob, len(jobs))
				for _, fn := range jobs {
					jobCh <- fn
				}
				close(jobCh)

				workers := min(2, len(jobs))
				var fastWG sync.WaitGroup
				for w := 0; w < workers; w++ {
					fastWG.Add(1)
					go func() {
						defer fastWG.Done()
						for fn := range jobCh {
							if warmCtx.Err() != nil {
								return
							}
							fn()
						}
					}()
				}
				fastWG.Wait()
			}()
		}

		// Track 2 (Authoritative Vision LLM track): runs concurrently with Track 1 so
		// Round 0 Vision starts immediately at t=0 without blocking Round 0 audio clips.
		if len(visualTargets) > 0 {
			tracksWG.Add(1)
			go func() {
				defer tracksWG.Done()
				for _, target := range visualTargets {
					if warmCtx.Err() != nil {
						return
					}
					if isMCS {
						if _, err := mcs.EnsureVisualCluesAtOffsets(warmCtx, target.ArchiveID, target.OffsetsMS, target.Req); err != nil && warmCtx.Err() == nil {
							e.logger.Warn("linkle prewarm visual clues failed",
								"archive_id", target.ArchiveID,
								"entity_kind", target.EntityKind,
								"err", err,
							)
						}
					} else if target.EntityKind == "link" && target.LinkID != nil && e.pool != nil {
						if cands, err := e.pool.GetLinks(warmCtx, []uuid.UUID{*target.LinkID}); err == nil && len(cands) > 0 {
							if _, err := e.clues.EnsureLinkVisualClues(warmCtx, cands[0], target.Req); err != nil && warmCtx.Err() == nil {
								e.logger.Warn("linkle prewarm link clues failed", "link_id", target.LinkID, "err", err)
							}
						}
					} else if target.EntityKind == "chapter" && target.ChapterID != nil && e.pool != nil {
						if cands, err := e.pool.GetChapters(warmCtx, []int64{*target.ChapterID}); err == nil && len(cands) > 0 {
							if _, err := e.clues.EnsureChapterVisualClues(warmCtx, cands[0], target.Req); err != nil && warmCtx.Err() == nil {
								e.logger.Warn("linkle prewarm chapter clues failed", "chapter_id", target.ChapterID, "err", err)
							}
						}
					}
				}
			}()
		}

		tracksWG.Wait()
	}()
}

func effectiveFilterDSL(spec GameSpec, cfg db.LinkleGameConfig, override string) string {
	if s := strings.TrimSpace(override); s != "" {
		return s
	}
	if s := strings.TrimSpace(cfg.DefaultFilterDSL); s != "" {
		return s
	}
	return strings.TrimSpace(spec.DefaultFilter)
}

func canAccessSession(sess *db.LinkleSession, callerRole, playerKey string) bool {
	if sess == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(callerRole), db.RoleAdmin) {
		return true
	}
	return strings.TrimSpace(playerKey) != "" && sess.PlayerKey == strings.TrimSpace(playerKey)
}

func isPGUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
