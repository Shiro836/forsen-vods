package web

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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

// TimelineTick is a precomputed SSR axis tick for ForsGuesser's date slider.
type TimelineTick struct {
	DayOffset int     `json:"day_offset"`
	Label     string  `json:"label"`
	Pct       float64 `json:"pct"`
}

// LinkleInitialState is serialized into game_play.html to bootstrap the client controller.
type LinkleInitialState struct {
	Game         linkle.GameSpec         `json:"game"`
	EntityMode   string                  `json:"entity_mode,omitempty"`
	CustomFilter string                  `json:"custom_filter,omitempty"`
	SessionURL   string                  `json:"session_url,omitempty"`
	View         *linkle.PublicBoardView `json:"view"`
	ErrorMsg     string                  `json:"error_msg,omitempty"`
}

// GamePlayData is the view model for GET /games/{slug}.
type GamePlayData struct {
	baseViewData
	Game          linkle.GameSpec
	Config        db.LinkleGameConfig
	View          *linkle.PublicBoardView
	EntityMode    string
	CustomFilter  string
	ErrorMsg      string
	TimelineTicks []TimelineTick
	InitialState  *LinkleInitialState
}

// GameStageData is the view model for the HTMX game_stage partial.
type GameStageData struct {
	Game          linkle.GameSpec
	View          *linkle.PublicBoardView
	ErrorMsg      string
	TimelineTicks []TimelineTick
}

type gameTurnJSONResponse struct {
	OK       bool                    `json:"ok"`
	View     *linkle.PublicBoardView `json:"view,omitempty"`
	Effect   *linkle.TurnEffect      `json:"effect,omitempty"`
	ErrorMsg string                  `json:"error_msg,omitempty"`
	Redirect string                  `json:"redirect,omitempty"`
}

type gameCreateSessionJSONRequest struct {
	Mode   string `json:"mode"`
	Entity string `json:"entity"`
	Filter string `json:"filter"`
}

type gameCreateSessionJSONResponse struct {
	OK         bool                    `json:"ok"`
	SessionURL string                  `json:"session_url,omitempty"`
	View       *linkle.PublicBoardView `json:"view,omitempty"`
	ErrorMsg   string                  `json:"error_msg,omitempty"`
	Redirect   string                  `json:"redirect,omitempty"`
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

func wantsJSON(r *http.Request) bool {
	return r != nil && strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/json")
}

func isJSONRequest(r *http.Request) bool {
	return r != nil && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/json")
}

func buildSSRTimelineTicks(minDateISO string, minDay, maxDay int) []TimelineTick {
	minDate, err := time.Parse("2006-01-02", strings.TrimSpace(minDateISO))
	if err != nil {
		return nil
	}
	if maxDay < minDay {
		maxDay = minDay
	}
	span := maxDay - minDay
	const count = 5

	formatTick := func(day int) TimelineTick {
		dt := minDate.AddDate(0, 0, day-minDay)
		pct := 0.0
		if span > 0 {
			pct = math.Round((float64(day-minDay)/float64(span))*1000) / 10
		}
		return TimelineTick{
			DayOffset: day,
			Label:     dt.UTC().Format("2006-01"),
			Pct:       pct,
		}
	}

	if span == 0 {
		return []TimelineTick{formatTick(minDay)}
	}

	ticks := make([]TimelineTick, 0, count)
	seen := make(map[int]struct{}, count)
	for i := 0; i < count; i++ {
		day := minDay + int(math.Round(float64(i*span)/float64(count-1)))
		if _, dup := seen[day]; dup {
			continue
		}
		seen[day] = struct{}{}
		ticks = append(ticks, formatTick(day))
	}
	return ticks
}

func timelineTicksForView(view *linkle.PublicBoardView) []TimelineTick {
	if view == nil || view.Timeline == nil {
		return nil
	}
	return buildSSRTimelineTicks(view.Timeline.MinDate, view.Timeline.MinDay, view.Timeline.MaxDay)
}

func buildGameSessionURL(gameID string, sessionID uuid.UUID, mode, entityMode, customFilter string) string {
	q := url.Values{}
	if sessionID != uuid.Nil {
		q.Set("session", sessionID.String())
	}
	if entityMode != "" {
		q.Set("entity", entityMode)
	}
	if customFilter != "" {
		q.Set("filter", customFilter)
	}
	if mode != "" && mode != db.LinkleModePractice {
		q.Set("mode", mode)
	}
	base := "/games/" + url.PathEscape(gameID)
	if enc := q.Encode(); enc != "" {
		return base + "?" + enc
	}
	return base
}

func linkleTurnErrorStatus(err error) int {
	switch {
	case errors.Is(err, linkle.ErrVersionConflict), errors.Is(err, linkle.ErrSessionNotActive):
		return http.StatusConflict
	case errors.Is(err, linkle.ErrInvalidAction):
		return http.StatusUnprocessableEntity
	case errors.Is(err, linkle.ErrVisionBusy), errors.Is(err, linkle.ErrVisionUnavailable):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func linkleStartErrorStatus(err error) int {
	switch {
	case errors.Is(err, linkle.ErrPoolTooNarrow), errors.Is(err, linkle.ErrInvalidAction):
		return http.StatusUnprocessableEntity
	case errors.Is(err, linkle.ErrVisionBusy), errors.Is(err, linkle.ErrVisionUnavailable):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func (s *Server) handleGamesForbidden(w http.ResponseWriter, r *http.Request, user *SessionUser) {
	if user == nil {
		loginURL := "/login"
		if nextPath := sanitizeNextPath(r.URL.RequestURI()); nextPath != "" {
			loginURL += "?next=" + url.QueryEscape(nextPath)
		}
		if wantsJSON(r) {
			writeJSON(w, http.StatusUnauthorized, gameTurnJSONResponse{
				OK:       false,
				Redirect: loginURL,
				ErrorMsg: "Sign-in required",
			})
			return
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
	if wantsJSON(r) {
		writeJSON(w, http.StatusForbidden, gameTurnJSONResponse{
			OK:       false,
			ErrorMsg: "Access denied",
		})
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

	var sessionURL string
	if view != nil {
		effectiveMode := view.Mode
		if effectiveMode == "" {
			effectiveMode = mode
		}
		sessionURL = buildGameSessionURL(entry.Spec.ID, view.SessionID, effectiveMode, entityMode, customFilter)
	}

	initialState := &LinkleInitialState{
		Game:         entry.Spec,
		EntityMode:   entityMode,
		CustomFilter: customFilter,
		SessionURL:   sessionURL,
		View:         view,
		ErrorMsg:     errMsg,
	}

	s.renderPage(w, "game_play", http.StatusOK, GamePlayData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "games",
			Live:        s.ingest.LiveState(),
			User:        user,
		},
		Game:          entry.Spec,
		Config:        entry.Config,
		View:          view,
		EntityMode:    entityMode,
		CustomFilter:  customFilter,
		ErrorMsg:      errMsg,
		TimelineTicks: timelineTicksForView(view),
		InitialState:  initialState,
	})
}

func (s *Server) handleGameCreateSession(w http.ResponseWriter, r *http.Request) {
	jsonResp := wantsJSON(r)
	if s.games == nil {
		if jsonResp {
			writeJSON(w, http.StatusServiceUnavailable, gameCreateSessionJSONResponse{
				OK:       false,
				ErrorMsg: "Game engine unavailable.",
			})
			return
		}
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
			if jsonResp {
				writeJSON(w, http.StatusNotFound, gameCreateSessionJSONResponse{
					OK:       false,
					ErrorMsg: "Unknown game.",
				})
				return
			}
			http.Error(w, "Unknown game", http.StatusNotFound)
		case errors.Is(err, linkle.ErrGameForbidden):
			s.handleGamesForbidden(w, r, user)
		default:
			s.logger.Error("linkle create session get game failed", "game_id", slug, "err", err)
			if jsonResp {
				writeJSON(w, http.StatusInternalServerError, gameCreateSessionJSONResponse{
					OK:       false,
					ErrorMsg: "Internal Server Error",
				})
				return
			}
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}

	var mode, customFilter, entityMode string
	if isJSONRequest(r) {
		var payload gameCreateSessionJSONRequest
		if decErr := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&payload); decErr != nil && !errors.Is(decErr, io.EOF) {
			if jsonResp {
				writeJSON(w, http.StatusBadRequest, gameCreateSessionJSONResponse{
					OK:       false,
					ErrorMsg: "Invalid JSON payload.",
				})
				return
			}
			http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
			return
		}
		mode = strings.ToLower(strings.TrimSpace(payload.Mode))
		customFilter = strings.TrimSpace(payload.Filter)
		entityMode = strings.ToLower(strings.TrimSpace(payload.Entity))
	} else {
		if err := r.ParseForm(); err != nil {
			if jsonResp {
				writeJSON(w, http.StatusBadRequest, gameCreateSessionJSONResponse{
					OK:       false,
					ErrorMsg: "Invalid form data.",
				})
				return
			}
			http.Error(w, "Invalid form data", http.StatusBadRequest)
			return
		}
		mode = strings.ToLower(strings.TrimSpace(r.FormValue("mode")))
		customFilter = strings.TrimSpace(r.FormValue("filter"))
		entityMode = strings.ToLower(strings.TrimSpace(r.FormValue("entity")))
	}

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
		if jsonResp {
			writeJSON(w, linkleStartErrorStatus(err), gameCreateSessionJSONResponse{
				OK:       false,
				ErrorMsg: errMsg,
			})
			return
		}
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
			InitialState: &LinkleInitialState{
				Game:         entry.Spec,
				EntityMode:   entityMode,
				CustomFilter: customFilter,
				ErrorMsg:     errMsg,
			},
		})
		return
	}

	target := buildGameSessionURL(entry.Spec.ID, view.SessionID, mode, entityMode, customFilter)

	if jsonResp {
		writeJSON(w, http.StatusOK, gameCreateSessionJSONResponse{
			OK:         true,
			SessionURL: target,
			View:       view,
		})
		return
	}
	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("HX-Redirect", target)
		w.WriteHeader(http.StatusOK)
		return
	}
	http.Redirect(w, r, target, http.StatusSeeOther)
}

func (s *Server) handleGameSubmitTurn(w http.ResponseWriter, r *http.Request) {
	jsonResp := wantsJSON(r)
	if s.games == nil {
		if jsonResp {
			writeJSON(w, http.StatusServiceUnavailable, gameTurnJSONResponse{
				OK:       false,
				ErrorMsg: "Game engine unavailable.",
			})
			return
		}
		http.Error(w, "Game engine unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	slug := strings.TrimSpace(r.PathValue("slug"))
	sessionID, err := uuid.Parse(strings.TrimSpace(r.PathValue("id")))
	if err != nil {
		if jsonResp {
			writeJSON(w, http.StatusBadRequest, gameTurnJSONResponse{
				OK:       false,
				ErrorMsg: "Invalid session ID.",
			})
			return
		}
		http.Error(w, "Invalid session ID", http.StatusBadRequest)
		return
	}

	user := s.currentUser(r)
	role := callerRole(user)

	entry, err := s.games.GetGame(ctx, slug, role)
	if err != nil {
		switch {
		case errors.Is(err, linkle.ErrUnknownGame):
			if jsonResp {
				writeJSON(w, http.StatusNotFound, gameTurnJSONResponse{
					OK:       false,
					ErrorMsg: "Unknown game.",
				})
				return
			}
			http.Error(w, "Unknown game", http.StatusNotFound)
		case errors.Is(err, linkle.ErrGameForbidden):
			s.handleGamesForbidden(w, r, user)
		default:
			s.logger.Error("linkle submit turn get game failed", "game_id", slug, "err", err)
			if jsonResp {
				writeJSON(w, http.StatusInternalServerError, gameTurnJSONResponse{
					OK:       false,
					ErrorMsg: "Internal Server Error",
				})
				return
			}
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}

	playerKey := s.resolvePlayerKey(w, r, user)

	var action linkle.TurnAction
	if isJSONRequest(r) {
		if decErr := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&action); decErr != nil {
			curView, _ := s.games.GetSessionView(ctx, sessionID, role, playerKey)
			if jsonResp {
				writeJSON(w, http.StatusBadRequest, gameTurnJSONResponse{
					OK:       false,
					View:     curView,
					ErrorMsg: "Invalid JSON payload.",
				})
				return
			}
			s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
				Game:          entry.Spec,
				View:          curView,
				ErrorMsg:      "Invalid JSON payload.",
				TimelineTicks: timelineTicksForView(curView),
			})
			return
		}
		action.Kind = strings.TrimSpace(action.Kind)
		action.OptionKey = strings.TrimSpace(action.OptionKey)
		action.DateISO = strings.TrimSpace(action.DateISO)
	} else {
		if err := r.ParseForm(); err != nil {
			curView, _ := s.games.GetSessionView(ctx, sessionID, role, playerKey)
			if jsonResp {
				writeJSON(w, http.StatusBadRequest, gameTurnJSONResponse{
					OK:       false,
					View:     curView,
					ErrorMsg: "Invalid form payload.",
				})
				return
			}
			s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
				Game:          entry.Spec,
				View:          curView,
				ErrorMsg:      "Invalid form payload.",
				TimelineTicks: timelineTicksForView(curView),
			})
			return
		}

		var parseErr error
		action, parseErr = parseTurnActionForm(r)
		if parseErr != nil {
			curView, _ := s.games.GetSessionView(ctx, sessionID, role, playerKey)
			if jsonResp {
				writeJSON(w, http.StatusBadRequest, gameTurnJSONResponse{
					OK:       false,
					View:     curView,
					ErrorMsg: parseErr.Error(),
				})
				return
			}
			s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
				Game:          entry.Spec,
				View:          curView,
				ErrorMsg:      parseErr.Error(),
				TimelineTicks: timelineTicksForView(curView),
			})
			return
		}
	}

	var prevView *linkle.PublicBoardView
	if jsonResp {
		// Best-effort pre-turn snapshot for TurnEffect diff; SubmitTurn enforces auth/existence below.
		prevView, _ = s.games.GetSessionView(ctx, sessionID, role, playerKey)
	}

	view, err := s.games.SubmitTurn(ctx, sessionID, role, playerKey, action)
	if err != nil {
		if errors.Is(err, linkle.ErrGameForbidden) {
			s.handleGamesForbidden(w, r, user)
			return
		}
		if errors.Is(err, db.ErrNotFound) {
			if jsonResp {
				writeJSON(w, http.StatusNotFound, gameTurnJSONResponse{
					OK:       false,
					ErrorMsg: "Session not found.",
				})
				return
			}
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
		errMsg := linkleUserError(err)
		if jsonResp {
			writeJSON(w, linkleTurnErrorStatus(err), gameTurnJSONResponse{
				OK:       false,
				View:     curView,
				ErrorMsg: errMsg,
			})
			return
		}
		s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
			Game:          entry.Spec,
			View:          curView,
			ErrorMsg:      errMsg,
			TimelineTicks: timelineTicksForView(curView),
		})
		return
	}

	if jsonResp {
		effect := linkle.DiffTurnEffect(prevView, view, action)
		writeJSON(w, http.StatusOK, gameTurnJSONResponse{
			OK:     true,
			View:   view,
			Effect: effect,
		})
		return
	}

	s.renderPartial(w, "game_stage", http.StatusOK, GameStageData{
		Game:          entry.Spec,
		View:          view,
		TimelineTicks: timelineTicksForView(view),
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
