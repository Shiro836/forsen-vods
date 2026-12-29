package web

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/linkle"
	"github.com/Shiro836/forsen-vods/internal/querydsl"
)

const (
	guestCookieName      = "forsen_vods_guest"
	guestCookieTTL       = 365 * 24 * time.Hour
	defaultASTPreviewLim = 15

	defaultLinkPreviewDSL    = "ready && available && !muted && has_signals"
	defaultChapterPreviewDSL = "ready && !muted && has_signals && duration_ms >= 30min"
)

// GamesHubData is the view model for GET /games.
type GamesHubData struct {
	baseViewData
	Games       []linkle.GameCatalogEntry
	SignalStats *db.LinkSignalsStats
}

// GamePlayData is the view model for GET /games/{slug}.
type GamePlayData struct {
	baseViewData
	Game         linkle.GameSpec
	Config       db.LinkleGameConfig
	View         *linkle.PublicBoardView
	EntityMode   string
	CustomFilter string
	ErrorMsg     string
}

// GameStageData is the view model for the HTMX game_stage partial.
type GameStageData struct {
	Game     linkle.GameSpec
	View     *linkle.PublicBoardView
	ErrorMsg string
}

// AdminGamesData is the view model for GET /admin/games.
type AdminGamesData struct {
	baseViewData
	Games          []linkle.GameCatalogEntry
	SignalStats    *db.LinkSignalsStats
	Schemas        []querydsl.SchemaDoc
	SelectedEntity string
	DefaultDSL     string
	Preview        *linkle.ASTPreviewResult
	Notice         string
}

// ASTPreviewData is the view model for POST /admin/games/ast-preview.
type ASTPreviewData struct {
	Entity   string
	DSL      string
	Result   *linkle.ASTPreviewResult
	Games    []linkle.GameCatalogEntry
	ErrorMsg string
}

func callerRole(u *SessionUser) string {
	if u != nil && u.IsAdmin {
		return db.RoleAdmin
	}
	if u != nil && u.IsMod {
		return db.RoleMod
	}
	return db.LinkleVisibilityPublic
}

func (s *Server) resolvePlayerKey(w http.ResponseWriter, r *http.Request, u *SessionUser) string {
	if u != nil && strings.TrimSpace(u.TwitchID) != "" {
		return "u:" + strings.TrimSpace(u.TwitchID)
	}
	if r != nil {
		if cookie, err := r.Cookie(guestCookieName); err == nil && cookie.Value != "" {
			if raw, ok := s.verifyToken(cookie.Value); ok && len(raw) > 0 {
				sum := sha256.Sum256(raw)
				return "g:" + hex.EncodeToString(sum[:])
			}
		}
	}

	guestID, err := randomHex(16)
	if err != nil {
		guestID = uuid.NewString()
	}
	if w != nil {
		if signed, err := s.signToken([]byte(guestID)); err == nil {
			http.SetCookie(w, &http.Cookie{
				Name:     guestCookieName,
				Value:    signed,
				Path:     "/games",
				HttpOnly: true,
				Secure:   s.cookieSecure(),
				SameSite: http.SameSiteLaxMode,
				MaxAge:   int(guestCookieTTL.Seconds()),
			})
		}
	}
	sum := sha256.Sum256([]byte(guestID))
	return "g:" + hex.EncodeToString(sum[:])
}

func (s *Server) handleGamesForbidden(w http.ResponseWriter, r *http.Request, user *SessionUser) {
	if user == nil {
		loginURL := "/login"
		if nextPath := sanitizeNextPath(r.URL.RequestURI()); nextPath != "" {
			loginURL += "?next=" + url.QueryEscape(nextPath)
		}
		if r.Header.Get("HX-Request") == "true" {
			w.Header().Set("HX-Redirect", loginURL)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			http.Redirect(w, r, loginURL, http.StatusFound)
			return
		}
		http.Error(w, "Sign-in required", http.StatusUnauthorized)
		return
	}
	s.renderError(w, r, http.StatusForbidden, "Access Denied",
		"This game is not currently available for your account.")
}

func linkleUserError(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, linkle.ErrPoolTooNarrow):
		return "Not enough eligible stream links or chapters match this filter. Try loosening the filter or running signal backfill."
	case errors.Is(err, linkle.ErrVersionConflict):
		return "Another move was submitted at the same time. Refresh or try again."
	case errors.Is(err, linkle.ErrSessionNotActive):
		return "This game session is already finished."
	case errors.Is(err, linkle.ErrVisionBusy):
		return "Visual clue analyzer is temporarily busy. Please retry in a few seconds."
	case errors.Is(err, linkle.ErrVisionUnavailable):
		return "Visual clue analyzer is not configured on this server."
	case errors.Is(err, linkle.ErrInvalidAction):
		msg := strings.TrimSpace(strings.TrimPrefix(err.Error(), linkle.ErrInvalidAction.Error()))
		msg = strings.TrimPrefix(msg, ":")
		msg = strings.TrimSpace(msg)
		if msg != "" {
			return msg
		}
		return "Invalid move. Please check your selection and try again."
	case errors.Is(err, linkle.ErrGameForbidden):
		return "This game mode is not available for your account."
	default:
		return err.Error()
	}
}

func (s *Server) handleGamesHub(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Games Unavailable", "Game engine is not configured.")
		return
	}
	ctx := r.Context()
	user := s.currentUser(r)
	role := callerRole(user)

	games, err := s.games.ListGames(ctx, role)
	if err != nil {
		s.logger.Error("linkle list games failed", "role", role, "err", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load games.")
		return
	}
	if len(games) == 0 && (user == nil || !user.IsAdmin) {
		s.handleGamesForbidden(w, r, user)
		return
	}

	var stats *db.LinkSignalsStats
	if user != nil && user.IsAdmin && s.db != nil {
		if st, stErr := s.db.GetLinkSignalsStats(ctx); stErr != nil {
			s.logger.Warn("linkle load signal stats failed", "err", stErr)
		} else {
			stats = st
		}
	}

	s.renderPage(w, "games", http.StatusOK, GamesHubData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "games",
			Live:        s.ingest.LiveState(),
			User:        user,
		},
		Games:       games,
		SignalStats: stats,
	})
}

func (s *Server) handleGamePlay(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Games Unavailable", "Game engine is not configured.")
		return
	}
	ctx := r.Context()
	slug := strings.TrimSpace(r.PathValue("slug"))
	user := s.currentUser(r)
	role := callerRole(user)

	entry, err := s.games.GetGame(ctx, slug, role)
	if err != nil {
		switch {
		case errors.Is(err, linkle.ErrUnknownGame):
			s.renderError(w, r, http.StatusNotFound, "Game Not Found", "The requested game does not exist.")
		case errors.Is(err, linkle.ErrGameForbidden):
			s.handleGamesForbidden(w, r, user)
		default:
			s.logger.Error("linkle get game failed", "game_id", slug, "err", err)
			s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load game.")
		}
		return
	}

	q := r.URL.Query()
	sessionParam := strings.TrimSpace(q.Get("session"))
	forceNew := q.Get("new") == "1"
	mode := strings.ToLower(strings.TrimSpace(q.Get("mode")))
	customFilter := strings.TrimSpace(q.Get("filter"))
	entityMode := strings.ToLower(strings.TrimSpace(q.Get("entity")))

	playerKey := s.resolvePlayerKey(w, r, user)

	var (
		view   *linkle.PublicBoardView
		errMsg string
	)

	if !forceNew && sessionParam != "" {
		if sid, parseErr := uuid.Parse(sessionParam); parseErr == nil {
			v, vErr := s.games.GetSessionView(ctx, sid, role, playerKey)
			if vErr == nil && v != nil && v.GameID == entry.Spec.ID {
				view = v
				if customFilter == "" && v.Mode == db.LinkleModeCustom {
					customFilter = v.FilterDSL
				}
			} else if errors.Is(vErr, linkle.ErrGameForbidden) {
				s.handleGamesForbidden(w, r, user)
				return
			} else if vErr != nil && !errors.Is(vErr, db.ErrNotFound) {
				s.logger.Warn("linkle resume session failed", "session_id", sid, "game_id", entry.Spec.ID, "err", vErr)
			}
		}
	}

	if view == nil {
		if mode == "" {
			if customFilter != "" {
				mode = db.LinkleModeCustom
			} else {
				mode = db.LinkleModePractice
			}
		}
		opts := map[string]string{}
		if entityMode != "" {
			opts["entity"] = entityMode
		} else if entry.Spec.ID == linkle.GameForsGuesser {
			opts["entity"] = "mixed"
		}

		v, sErr := s.games.StartSession(ctx, linkle.StartSessionReq{
			GameID:     entry.Spec.ID,
			Mode:       mode,
			FilterDSL:  customFilter,
			Options:    opts,
			CallerRole: role,
			PlayerKey:  playerKey,
		})
		if sErr != nil {
			if errors.Is(sErr, linkle.ErrGameForbidden) {
				s.handleGamesForbidden(w, r, user)
				return
			}
			s.logger.Warn("linkle start session failed", "game_id", entry.Spec.ID, "mode", mode, "err", sErr)
			errMsg = linkleUserError(sErr)
		} else {
			view = v
		}
	}

	s.renderPage(w, "game_play", http.StatusOK, GamePlayData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "games",
			Live:        s.ingest.LiveState(),
			User:        user,
		},
		Game:         entry.Spec,
		Config:       entry.Config,
		View:         view,
		EntityMode:   entityMode,
		CustomFilter: customFilter,
		ErrorMsg:     errMsg,
	})
}

func (s *Server) handleGameCreateSession(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		http.Error(w, "Game engine unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	slug := strings.TrimSpace(r.PathValue("slug"))
	user := s.currentUser(r)
	role := callerRole(user)

	entry, err := s.games.GetGame(ctx, slug, role)
	if err != nil {
		switch {
		case errors.Is(err, linkle.ErrUnknownGame):
			http.Error(w, "Unknown game", http.StatusNotFound)
		case errors.Is(err, linkle.ErrGameForbidden):
			s.handleGamesForbidden(w, r, user)
		default:
			s.logger.Error("linkle create session get game failed", "game_id", slug, "err", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}

	if err := r.ParseForm(); err != nil {
		http.Error(w, "Invalid form data", http.StatusBadRequest)
		return
	}

	mode := strings.ToLower(strings.TrimSpace(r.FormValue("mode")))
	customFilter := strings.TrimSpace(r.FormValue("filter"))
	entityMode := strings.ToLower(strings.TrimSpace(r.FormValue("entity")))
	if mode == "" {
		if customFilter != "" {
			mode = db.LinkleModeCustom
		} else {
			mode = db.LinkleModePractice
		}
	}

	opts := map[string]string{}
	if entityMode != "" {
		opts["entity"] = entityMode
	} else if entry.Spec.ID == linkle.GameForsGuesser {
		opts["entity"] = "mixed"
	}

	playerKey := s.resolvePlayerKey(w, r, user)
	view, err := s.games.StartSession(ctx, linkle.StartSessionReq{
		GameID:     entry.Spec.ID,
		Mode:       mode,
		FilterDSL:  customFilter,
		Options:    opts,
		CallerRole: role,
		PlayerKey:  playerKey,
	})
	if err != nil {
		if errors.Is(err, linkle.ErrGameForbidden) {
			s.handleGamesForbidden(w, r, user)
			return
		}
		s.logger.Warn("linkle create session failed", "game_id", entry.Spec.ID, "mode", mode, "err", err)
		errMsg := linkleUserError(err)
		if r.Header.Get("HX-Request") == "true" {
			s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
				Game:     entry.Spec,
				ErrorMsg: errMsg,
			})
			return
		}
		s.renderPage(w, "game_play", http.StatusOK, GamePlayData{
			baseViewData: baseViewData{
				ColorScheme: themeColorScheme(r),
				ActiveNav:   "games",
				Live:        s.ingest.LiveState(),
				User:        user,
			},
			Game:         entry.Spec,
			Config:       entry.Config,
			EntityMode:   entityMode,
			CustomFilter: customFilter,
			ErrorMsg:     errMsg,
		})
		return
	}

	q := url.Values{}
	q.Set("session", view.SessionID.String())
	if entityMode != "" {
		q.Set("entity", entityMode)
	}
	if customFilter != "" {
		q.Set("filter", customFilter)
	}
	if mode != "" && mode != db.LinkleModePractice {
		q.Set("mode", mode)
	}
	target := "/games/" + url.PathEscape(entry.Spec.ID) + "?" + q.Encode()

	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("HX-Redirect", target)
		w.WriteHeader(http.StatusOK)
		return
	}
	http.Redirect(w, r, target, http.StatusSeeOther)
}

func (s *Server) handleGameSubmitTurn(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		http.Error(w, "Game engine unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	slug := strings.TrimSpace(r.PathValue("slug"))
	sessionID, err := uuid.Parse(strings.TrimSpace(r.PathValue("id")))
	if err != nil {
		http.Error(w, "Invalid session ID", http.StatusBadRequest)
		return
	}

	user := s.currentUser(r)
	role := callerRole(user)

	entry, err := s.games.GetGame(ctx, slug, role)
	if err != nil {
		switch {
		case errors.Is(err, linkle.ErrUnknownGame):
			http.Error(w, "Unknown game", http.StatusNotFound)
		case errors.Is(err, linkle.ErrGameForbidden):
			s.handleGamesForbidden(w, r, user)
		default:
			s.logger.Error("linkle submit turn get game failed", "game_id", slug, "err", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}

	playerKey := s.resolvePlayerKey(w, r, user)

	if err := r.ParseForm(); err != nil {
		curView, _ := s.games.GetSessionView(ctx, sessionID, role, playerKey)
		s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
			Game:     entry.Spec,
			View:     curView,
			ErrorMsg: "Invalid form payload.",
		})
		return
	}

	action, parseErr := parseTurnActionForm(r)
	if parseErr != nil {
		curView, _ := s.games.GetSessionView(ctx, sessionID, role, playerKey)
		s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
			Game:     entry.Spec,
			View:     curView,
			ErrorMsg: parseErr.Error(),
		})
		return
	}

	view, err := s.games.SubmitTurn(ctx, sessionID, role, playerKey, action)
	if err != nil {
		if errors.Is(err, linkle.ErrGameForbidden) {
			s.handleGamesForbidden(w, r, user)
			return
		}
		if errors.Is(err, db.ErrNotFound) {
			http.Error(w, "Session not found", http.StatusNotFound)
			return
		}
		s.logger.Warn("linkle submit turn failed",
			"game_id", entry.Spec.ID,
			"session_id", sessionID,
			"kind", action.Kind,
			"err", err,
		)
		curView, _ := s.games.GetSessionView(ctx, sessionID, role, playerKey)
		s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
			Game:     entry.Spec,
			View:     curView,
			ErrorMsg: linkleUserError(err),
		})
		return
	}

	s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
		Game: entry.Spec,
		View: view,
	})
}

func parseTurnActionForm(r *http.Request) (linkle.TurnAction, error) {
	action := linkle.TurnAction{
		Kind:      strings.TrimSpace(r.FormValue("kind")),
		OptionKey: strings.TrimSpace(r.FormValue("option_key")),
		DateISO:   strings.TrimSpace(r.FormValue("date_iso")),
	}
	if rawPairs := strings.TrimSpace(r.FormValue("pairs_json")); rawPairs != "" {
		var pairs map[string]string
		if err := json.Unmarshal([]byte(rawPairs), &pairs); err != nil {
			return action, errors.New("Invalid wire pairs payload.")
		}
		action.Pairs = pairs
	} else {
		pairs := map[string]string{}
		for k, vals := range r.Form {
			if dossierKey, ok := strings.CutPrefix(k, "pair_"); ok && dossierKey != "" && len(vals) > 0 {
				if v := strings.TrimSpace(vals[0]); v != "" {
					pairs[dossierKey] = v
				}
			}
		}
		if len(pairs) > 0 {
			action.Pairs = pairs
		}
	}

	if rawEmotes := strings.TrimSpace(r.FormValue("emote_codes_json")); rawEmotes != "" {
		var codes []string
		if err := json.Unmarshal([]byte(rawEmotes), &codes); err != nil {
			return action, errors.New("Invalid emote selection payload.")
		}
		action.EmoteCodes = codes
	} else if vals := r.Form["emote_codes"]; len(vals) > 0 {
		codes := make([]string, 0, len(vals))
		for _, v := range vals {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				codes = append(codes, trimmed)
			}
		}
		action.EmoteCodes = codes
	}

	if rawOrder := strings.TrimSpace(r.FormValue("order_keys_json")); rawOrder != "" {
		var keys []string
		if err := json.Unmarshal([]byte(rawOrder), &keys); err != nil {
			return action, errors.New("Invalid ordering payload.")
		}
		action.OrderKeys = keys
	} else if vals := r.Form["order_keys"]; len(vals) > 0 {
		keys := make([]string, 0, len(vals))
		for _, v := range vals {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				keys = append(keys, trimmed)
			}
		}
		action.OrderKeys = keys
	}

	return action, nil
}

func (s *Server) handleGameAsset(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		http.Error(w, "Game engine unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	user := s.currentUser(r)
	role := callerRole(user)

	games, err := s.games.ListGames(ctx, role)
	if err != nil {
		s.logger.Error("linkle asset visibility check failed", "role", role, "err", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	if len(games) == 0 {
		if user == nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		} else {
			http.Error(w, "Forbidden", http.StatusForbidden)
		}
		return
	}

	token := strings.TrimSpace(r.PathValue("token"))
	storageKey, contentType, err := s.games.VerifyAssetToken(token)
	if err != nil {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}

	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	s.serveMinIOObject(w, r, storageKey, false, "private, max-age=3600, immutable", "", "")
}

func (s *Server) handleAdminGames(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		s.renderError(w, r, http.StatusServiceUnavailable, "Games Unavailable", "Game engine is not configured.")
		return
	}
	ctx := r.Context()
	user := s.currentUser(r)

	games, err := s.games.ListGames(ctx, db.RoleAdmin)
	if err != nil {
		s.logger.Error("admin games list failed", "err", err)
		s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Failed to load games.")
		return
	}

	var stats *db.LinkSignalsStats
	if s.db != nil {
		if st, stErr := s.db.GetLinkSignalsStats(ctx); stErr != nil {
			s.logger.Warn("admin games signal stats failed", "err", stErr)
		} else {
			stats = st
		}
	}

	selectedEntity := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("entity")))
	if selectedEntity != querydsl.EntityLink && selectedEntity != querydsl.EntityChapter {
		selectedEntity = querydsl.EntityLink
	}
	defaultDSL := strings.TrimSpace(r.URL.Query().Get("dsl"))
	if defaultDSL == "" {
		if selectedEntity == querydsl.EntityChapter {
			defaultDSL = defaultChapterPreviewDSL
		} else {
			defaultDSL = defaultLinkPreviewDSL
		}
	}

	var preview *linkle.ASTPreviewResult
	if res, pErr := s.games.PreviewAST(ctx, selectedEntity, defaultDSL, defaultASTPreviewLim); pErr == nil {
		preview = res
	} else {
		s.logger.Warn("admin games initial ast preview failed", "entity", selectedEntity, "err", pErr)
	}

	s.renderPage(w, "admin_games", http.StatusOK, AdminGamesData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "admin_games",
			Live:        s.ingest.LiveState(),
			User:        user,
		},
		Games:          games,
		SignalStats:    stats,
		Schemas:        querydsl.SchemaDocs(),
		SelectedEntity: selectedEntity,
		DefaultDSL:     defaultDSL,
		Preview:        preview,
		Notice:         strings.TrimSpace(r.URL.Query().Get("notice")),
	})
}

func (s *Server) handleAdminASTPreview(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		http.Error(w, "Game engine unavailable", http.StatusServiceUnavailable)
		return
	}
	if err := r.ParseForm(); err != nil {
		s.renderPartial(w, "admin_ast_preview", http.StatusOK, ASTPreviewData{
			ErrorMsg: "Invalid form payload.",
		})
		return
	}

	ctx := r.Context()
	entity := strings.ToLower(strings.TrimSpace(r.FormValue("entity")))
	if entity == "" {
		entity = querydsl.EntityLink
	}
	dsl := strings.TrimSpace(r.FormValue("dsl"))

	games, gErr := s.games.ListGames(ctx, db.RoleAdmin)
	if gErr != nil {
		s.logger.Warn("admin ast preview list games failed", "err", gErr)
	}

	res, err := s.games.PreviewAST(ctx, entity, dsl, defaultASTPreviewLim)
	data := ASTPreviewData{
		Entity: entity,
		DSL:    dsl,
		Result: res,
		Games:  games,
	}
	if err != nil {
		data.ErrorMsg = err.Error()
	}
	s.renderPartial(w, "admin_ast_preview", http.StatusOK, data)
}

func (s *Server) handleAdminUpdateGameConfig(w http.ResponseWriter, r *http.Request) {
	if s.games == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Game engine unavailable.")
		return
	}
	ctx := r.Context()
	slug := strings.TrimSpace(r.PathValue("slug"))

	entry, err := s.games.GetGame(ctx, slug, db.RoleAdmin)
	if err != nil {
		if errors.Is(err, linkle.ErrUnknownGame) {
			s.renderAdminNoticeErr(w, r, http.StatusNotFound, "Unknown game.")
			return
		}
		s.logger.Error("admin update game config lookup failed", "game_id", slug, "err", err)
		s.renderAdminNoticeErr(w, r, http.StatusInternalServerError, "Failed to load game configuration.")
		return
	}

	if err := r.ParseForm(); err != nil {
		s.renderAdminNoticeErr(w, r, http.StatusBadRequest, "Invalid form data.")
		return
	}

	visibility := strings.ToLower(strings.TrimSpace(r.FormValue("visibility")))
	dailyRaw := strings.TrimSpace(r.FormValue("daily_enabled"))
	dailyEnabled := dailyRaw == "1" || strings.EqualFold(dailyRaw, "true") || strings.EqualFold(dailyRaw, "on")
	defaultDSL := strings.TrimSpace(r.FormValue("default_filter_dsl"))

	if defaultDSL != "" {
		if err := validateGameDefaultDSL(entry.Spec.Entity, defaultDSL); err != nil {
			msg := fmt.Sprintf("Invalid default filter DSL for %s: %v", entry.Spec.Name, err)
			if r.Header.Get("HX-Request") == "true" {
				s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
					IsError: true,
					Message: msg,
				})
				return
			}
			http.Redirect(w, r, "/admin/games?notice="+url.QueryEscape(msg), http.StatusSeeOther)
			return
		}
	}

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}

	cfg := entry.Config
	cfg.GameID = entry.Spec.ID
	cfg.Visibility = visibility
	cfg.DailyEnabled = dailyEnabled
	cfg.DefaultFilterDSL = defaultDSL
	cfg.UpdatedBy = adminLogin

	if err := s.games.UpdateGameConfig(ctx, &cfg); err != nil {
		s.logger.Warn("admin update game config failed", "game_id", entry.Spec.ID, "err", err)
		msg := linkleUserError(err)
		if r.Header.Get("HX-Request") == "true" {
			s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
				IsError: true,
				Message: msg,
			})
			return
		}
		http.Redirect(w, r, "/admin/games?notice="+url.QueryEscape(msg), http.StatusSeeOther)
		return
	}

	msg := fmt.Sprintf("Saved %s config (visibility: %s, daily: %t).", entry.Spec.Name, cfg.Visibility, cfg.DailyEnabled)
	if r.Header.Get("HX-Request") == "true" {
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			Message: msg,
		})
		return
	}
	http.Redirect(w, r, "/admin/games?notice="+url.QueryEscape(msg), http.StatusSeeOther)
}

func validateGameDefaultDSL(entity, dsl string) error {
	switch strings.ToLower(strings.TrimSpace(entity)) {
	case querydsl.EntityLink, querydsl.EntityChapter:
		_, err := querydsl.ParseAndCheck(entity, dsl)
		return err
	case "both":
		if _, err := querydsl.ParseAndCheck(querydsl.EntityLink, dsl); err == nil {
			return nil
		}
		if _, err := querydsl.ParseAndCheck(querydsl.EntityChapter, dsl); err == nil {
			return nil
		}
		_, err := querydsl.ParseAndCheck(querydsl.EntityLink, dsl)
		return err
	default:
		return nil
	}
}

func (s *Server) handleAdminSignalsBackfill(w http.ResponseWriter, r *http.Request) {
	if s.pipeline == nil {
		s.renderAdminNoticeErr(w, r, http.StatusServiceUnavailable, "Pipeline job controller unavailable.")
		return
	}
	_ = r.ParseForm()
	forceRaw := strings.TrimSpace(r.FormValue("force"))
	force := forceRaw == "1" || strings.EqualFold(forceRaw, "true") || strings.EqualFold(forceRaw, "on")

	adminLogin := ""
	if u := s.currentUser(r); u != nil {
		adminLogin = u.Login
	}
	batch, err := s.pipeline.TriggerComputeSignalsBatch(r.Context(), force, adminLogin)
	if err != nil {
		s.logger.Error("admin compute link signals trigger failed", "force", force, "err", err)
		s.renderPartial(w, "admin_notice", http.StatusOK, adminNoticeViewData{
			IsError: true,
			Message: pipelineUserError(err, "Failed to queue link signal computation batch."),
		})
		return
	}

	s.renderPartial(w, "admin_notice", http.StatusOK, batchNoticeData("Link & chapter signals batch queued.", batch))
}
