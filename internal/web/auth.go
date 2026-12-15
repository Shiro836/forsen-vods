package web

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	sessionCookieName    = "forsen_vods_session"
	oauthStateCookieName = "forsen_vods_oauth_state"
	sessionTTL           = 7 * 24 * time.Hour
	oauthStateTTL        = 10 * time.Minute

	defaultTwitchAuthorizeURL = "https://id.twitch.tv/oauth2/authorize"
	defaultTwitchTokenURL     = "https://id.twitch.tv/oauth2/token"
	defaultTwitchUsersURL     = "https://api.twitch.tv/helix/users"
)

// SessionUser represents an authenticated Twitch user stored in the signed HttpOnly cookie.
type SessionUser struct {
	TwitchID    string `json:"id"`
	Login       string `json:"login"`
	DisplayName string `json:"display_name"`
	AvatarURL   string `json:"avatar_url"`
	IsAdmin     bool   `json:"is_admin"`
	ExpiresAt   int64  `json:"exp"`
}

type oauthStatePayload struct {
	State string `json:"s"`
	Next  string `json:"n"`
}

func (s *Server) oauthAuthorizeURL() string {
	if s.oauthAuthURL != "" {
		return s.oauthAuthURL
	}
	return defaultTwitchAuthorizeURL
}

func (s *Server) oauthTokenURL() string {
	if s.oauthTokURL != "" {
		return s.oauthTokURL
	}
	return defaultTwitchTokenURL
}

func (s *Server) oauthUsersURL() string {
	if s.oauthUserURL != "" {
		return s.oauthUserURL
	}
	return defaultTwitchUsersURL
}

func (s *Server) oauthRedirectURI() string {
	base := strings.TrimRight(strings.TrimSpace(s.cfg.PublicBaseURL), "/")
	return base + "/auth/twitch/callback"
}

func (s *Server) cookieSecure() bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(s.cfg.PublicBaseURL)), "https://")
}

func (s *Server) isAdminLogin(login string) bool {
	norm := strings.ToLower(strings.TrimSpace(login))
	if norm == "" {
		return false
	}
	for _, allowed := range s.cfg.AdminTwitchLogins {
		if strings.ToLower(strings.TrimSpace(allowed)) == norm {
			return true
		}
	}
	return false
}

func (s *Server) signToken(payload []byte) (string, error) {
	secret := strings.TrimSpace(s.cfg.SessionSecret)
	if secret == "" {
		return "", errors.New("SESSION_SECRET is not configured")
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(encoded))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return encoded + "." + sig, nil
}

func (s *Server) verifyToken(token string) ([]byte, bool) {
	secret := strings.TrimSpace(s.cfg.SessionSecret)
	if secret == "" {
		return nil, false
	}
	encoded, sigStr, ok := strings.Cut(token, ".")
	if !ok || encoded == "" || sigStr == "" {
		return nil, false
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigStr)
	if err != nil {
		return nil, false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(encoded))
	wantSig := mac.Sum(nil)
	if !hmac.Equal(gotSig, wantSig) {
		return nil, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, false
	}
	return payload, true
}

func (s *Server) signSession(u SessionUser) (string, error) {
	if u.ExpiresAt <= 0 {
		u.ExpiresAt = time.Now().UTC().Add(sessionTTL).Unix()
	}
	raw, err := json.Marshal(u)
	if err != nil {
		return "", err
	}
	return s.signToken(raw)
}

func (s *Server) currentUser(r *http.Request) *SessionUser {
	if r == nil {
		return nil
	}
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil || cookie.Value == "" {
		return nil
	}
	raw, ok := s.verifyToken(cookie.Value)
	if !ok {
		return nil
	}
	var u SessionUser
	if err := json.Unmarshal(raw, &u); err != nil {
		return nil
	}
	if u.TwitchID == "" || u.Login == "" || time.Now().UTC().Unix() >= u.ExpiresAt {
		return nil
	}
	// Always re-evaluate admin membership against current config so changes take effect immediately.
	u.IsAdmin = s.isAdminLogin(u.Login)
	return &u
}

func sanitizeNextPath(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "//") || strings.ContainsAny(raw, "\r\n\\") {
		return ""
	}
	return raw
}

func randomHex(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func (s *Server) handleTwitchLogin(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(s.cfg.TwitchClientID) == "" || strings.TrimSpace(s.cfg.TwitchClientSecret) == "" {
		http.Error(w, "Twitch OAuth is not configured", http.StatusServiceUnavailable)
		return
	}

	state, err := randomHex(24)
	if err != nil {
		s.logger.Error("generate oauth state failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	next := sanitizeNextPath(r.URL.Query().Get("next"))
	stateJSON, err := json.Marshal(oauthStatePayload{State: state, Next: next})
	if err != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	signedState, err := s.signToken(stateJSON)
	if err != nil {
		s.logger.Error("sign oauth state failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     oauthStateCookieName,
		Value:    signedState,
		Path:     "/auth/twitch/callback",
		HttpOnly: true,
		Secure:   s.cookieSecure(),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(oauthStateTTL.Seconds()),
	})

	q := url.Values{}
	q.Set("client_id", s.cfg.TwitchClientID)
	q.Set("redirect_uri", s.oauthRedirectURI())
	q.Set("response_type", "code")
	q.Set("state", state)

	http.Redirect(w, r, s.oauthAuthorizeURL()+"?"+q.Encode(), http.StatusFound)
}

func (s *Server) handleTwitchCallback(w http.ResponseWriter, r *http.Request) {
	// Always clear the one-time OAuth state cookie.
	clearStateCookie := func() {
		http.SetCookie(w, &http.Cookie{
			Name:     oauthStateCookieName,
			Value:    "",
			Path:     "/auth/twitch/callback",
			HttpOnly: true,
			Secure:   s.cookieSecure(),
			SameSite: http.SameSiteLaxMode,
			MaxAge:   -1,
		})
	}
	defer clearStateCookie()

	if errCode := strings.TrimSpace(r.URL.Query().Get("error")); errCode != "" {
		desc := strings.TrimSpace(r.URL.Query().Get("error_description"))
		s.logger.Warn("twitch oauth callback error", "error", errCode, "description", desc)
		http.Error(w, "Twitch login was cancelled or denied", http.StatusBadRequest)
		return
	}

	code := strings.TrimSpace(r.URL.Query().Get("code"))
	gotState := strings.TrimSpace(r.URL.Query().Get("state"))
	if code == "" || gotState == "" {
		http.Error(w, "Missing OAuth code or state", http.StatusBadRequest)
		return
	}

	stateCookie, err := r.Cookie(oauthStateCookieName)
	if err != nil || stateCookie.Value == "" {
		http.Error(w, "OAuth session state expired; please try logging in again", http.StatusBadRequest)
		return
	}
	stateRaw, ok := s.verifyToken(stateCookie.Value)
	if !ok {
		http.Error(w, "Invalid OAuth session state", http.StatusBadRequest)
		return
	}
	var st oauthStatePayload
	if err := json.Unmarshal(stateRaw, &st); err != nil || subtle.ConstantTimeCompare([]byte(gotState), []byte(st.State)) != 1 {
		http.Error(w, "OAuth state mismatch; please try logging in again", http.StatusBadRequest)
		return
	}

	accessToken, err := s.exchangeTwitchAuthCode(r.Context(), code)
	if err != nil {
		s.logger.Error("twitch oauth token exchange failed", "error", err)
		http.Error(w, "Failed to complete Twitch sign-in", http.StatusBadGateway)
		return
	}

	user, err := s.fetchTwitchIdentity(r.Context(), accessToken)
	if err != nil {
		s.logger.Error("twitch oauth user fetch failed", "error", err)
		http.Error(w, "Failed to fetch Twitch user profile", http.StatusBadGateway)
		return
	}

	user.IsAdmin = s.isAdminLogin(user.Login)
	user.ExpiresAt = time.Now().UTC().Add(sessionTTL).Unix()

	signedSession, err := s.signSession(*user)
	if err != nil {
		s.logger.Error("sign session cookie failed", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    signedSession,
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cookieSecure(),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(sessionTTL.Seconds()),
	})

	s.logger.Info("twitch user signed in",
		"twitch_id", user.TwitchID,
		"login", user.Login,
		"is_admin", user.IsAdmin,
	)

	target := sanitizeNextPath(st.Next)
	if target == "" {
		if user.IsAdmin {
			target = "/admin"
		} else {
			target = "/"
		}
	}
	http.Redirect(w, r, target, http.StatusFound)
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cookieSecure(),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *Server) oauthClient() *http.Client {
	if s.oauthHTTP != nil {
		return s.oauthHTTP
	}
	return &http.Client{Timeout: 15 * time.Second}
}

func (s *Server) exchangeTwitchAuthCode(ctx context.Context, code string) (string, error) {
	form := url.Values{}
	form.Set("client_id", s.cfg.TwitchClientID)
	form.Set("client_secret", s.cfg.TwitchClientSecret)
	form.Set("code", code)
	form.Set("grant_type", "authorization_code")
	form.Set("redirect_uri", s.oauthRedirectURI())

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.oauthTokenURL(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := s.oauthClient().Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("token endpoint HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tok struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return "", fmt.Errorf("decode token response: %w", err)
	}
	if tok.AccessToken == "" {
		return "", errors.New("empty access_token in response")
	}
	return tok.AccessToken, nil
}

func (s *Server) fetchTwitchIdentity(ctx context.Context, accessToken string) (*SessionUser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.oauthUsersURL(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Client-ID", s.cfg.TwitchClientID)
	req.Header.Set("Authorization", "Bearer "+accessToken)

	resp, err := s.oauthClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("helix users HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var payload struct {
		Data []struct {
			ID              string `json:"id"`
			Login           string `json:"login"`
			DisplayName     string `json:"display_name"`
			ProfileImageURL string `json:"profile_image_url"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode helix users: %w", err)
	}
	if len(payload.Data) == 0 {
		return nil, errors.New("helix users returned empty data")
	}
	u := payload.Data[0]
	display := u.DisplayName
	if display == "" {
		display = u.Login
	}
	return &SessionUser{
		TwitchID:    u.ID,
		Login:       strings.ToLower(u.Login),
		DisplayName: display,
		AvatarURL:   u.ProfileImageURL,
	}, nil
}

type loginViewData struct {
	baseViewData
	Next string
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if s.currentUser(r) == nil {
		s.handleLoginPage(w, r)
		return
	}
	s.handleIndex(w, r)
}

func (s *Server) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	next := sanitizeNextPath(r.URL.Query().Get("next"))
	if s.currentUser(r) != nil {
		if next == "" {
			next = "/"
		}
		http.Redirect(w, r, next, http.StatusFound)
		return
	}
	s.renderPage(w, "login", http.StatusOK, loginViewData{
		baseViewData: baseViewData{
			AssetVersion: s.assetVersion,
			ActiveNav:    "login",
		},
		Next: next,
	})
}

func (s *Server) requireLogin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.currentUser(r) != nil {
			next.ServeHTTP(w, r)
			return
		}
		loginURL := "/login"
		if nextPath := sanitizeNextPath(r.URL.RequestURI()); nextPath != "" {
			loginURL += "?next=" + url.QueryEscape(nextPath)
		}
		if r.Header.Get("HX-Request") == "true" {
			w.Header().Set("HX-Redirect", loginURL)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		isMediaOrAsset := strings.HasPrefix(r.URL.Path, "/media/") ||
			strings.HasPrefix(r.URL.Path, "/partials/") ||
			strings.HasSuffix(r.URL.Path, "/download") ||
			strings.Contains(r.URL.Path, "/chat/")
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) && !isMediaOrAsset {
			http.Redirect(w, r, loginURL, http.StatusFound)
			return
		}
		http.Error(w, "Twitch sign-in required", http.StatusUnauthorized)
	})
}

func (s *Server) requireAdminAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user := s.currentUser(r)
		if user == nil {
			loginURL := "/auth/twitch/login"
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
			http.Error(w, "Twitch admin sign-in required", http.StatusUnauthorized)
			return
		}
		if !user.IsAdmin {
			http.Error(w, fmt.Sprintf("Forbidden: Twitch account %q does not have admin access", user.Login), http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
