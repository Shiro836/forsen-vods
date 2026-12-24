package web

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

type permissionsViewData struct {
	Mods          []db.PermissionEntry
	Admins        []db.PermissionEntry
	CurrentUserID string
	Notice        *adminNoticeViewData
}

type modViewData struct {
	baseViewData
	LinkWarnings        []db.Archive
	RecentArchives      []db.ArchiveSummary
	SelectedArchiveID   string
	GrafanaDashboardURL string
	HasPipeline         bool
}

func (s *Server) buildPermissionsView(ctx context.Context, user *SessionUser, notice *adminNoticeViewData) permissionsViewData {
	view := permissionsViewData{
		Mods:   []db.PermissionEntry{},
		Admins: []db.PermissionEntry{},
		Notice: notice,
	}
	if user != nil {
		view.CurrentUserID = user.TwitchID
	}
	if s.db == nil {
		return view
	}
	if mods, err := s.db.ListGrantedRoles(ctx, db.RoleMod); err == nil {
		view.Mods = mods
	} else {
		s.logger.Warn("list granted mods failed", "error", err)
	}
	if admins, err := s.db.ListGrantedRoles(ctx, db.RoleAdmin); err == nil {
		view.Admins = admins
	} else {
		s.logger.Warn("list granted admins failed", "error", err)
	}
	return view
}

func (s *Server) publishPermissionsUpdated(targetUserID, role, action string) {
	if s.eventBus == nil {
		return
	}
	var scope map[string]string
	if strings.TrimSpace(targetUserID) != "" {
		scope = map[string]string{"user_id": targetUserID}
	}
	s.eventBus.Publish(events.TopicPermissions, events.Event{
		Type:  events.PermissionsUpdated,
		Scope: scope,
		Data: map[string]any{
			"user_id": targetUserID,
			"role":    role,
			"action":  action,
		},
	})
}

func (s *Server) handleMod(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	view := modViewData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "mod",
			Live:         s.ingest.LiveState(),
			User:         s.currentUser(r),
		},
		SelectedArchiveID:   strings.TrimSpace(r.URL.Query().Get("archive_id")),
		GrafanaDashboardURL: s.themedGrafanaDashboardURL(r),
		HasPipeline:         s.pipeline != nil,
	}

	if s.db != nil {
		if recent, err := s.db.ListArchives(ctx, db.ArchiveFilter{
			IncludeFailed: true,
			Page:          1,
			PerPage:       adminArchiveDropdownLimit,
		}); err == nil && recent != nil {
			view.RecentArchives = recent.Items
		}
		if warnings, err := s.db.ListArchivesWithLinkWarnings(ctx, 50); err == nil {
			view.LinkWarnings = warnings
		} else {
			s.logger.Warn("mod list link warnings failed", "error", err)
		}
	}

	s.renderPage(w, "mod", http.StatusOK, view)
}

func (s *Server) handleModLinkWarningsPartial(w http.ResponseWriter, r *http.Request) {
	var warnings []db.Archive
	if s.db != nil {
		if fetched, err := s.db.ListArchivesWithLinkWarnings(r.Context(), 50); err == nil {
			warnings = fetched
		} else {
			s.logger.Warn("mod link warnings partial query failed", "error", err)
		}
	}
	s.renderPartial(w, "mod_link_warnings", http.StatusOK, modViewData{
		LinkWarnings: warnings,
	})
}

func (s *Server) handleAdminPermissionsPartial(w http.ResponseWriter, r *http.Request) {
	view := s.buildPermissionsView(r.Context(), s.currentUser(r), nil)
	s.renderPartial(w, "admin_permissions", http.StatusOK, view)
}

func (s *Server) renderPermissionsResult(w http.ResponseWriter, r *http.Request, status int, notice adminNoticeViewData) {
	code := status
	if r.Header.Get("HX-Request") == "true" {
		// HTMX 2.x swaps 200 responses cleanly so inline validation errors render inside the panel.
		code = http.StatusOK
	}
	view := s.buildPermissionsView(r.Context(), s.currentUser(r), &notice)
	s.renderPartial(w, "admin_permissions", code, view)
}

func (s *Server) handleAdminGrantPermission(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderPermissionsResult(w, r, http.StatusServiceUnavailable, adminNoticeViewData{
			IsError: true,
			Message: "Database unavailable.",
		})
		return
	}
	if err := r.ParseForm(); err != nil {
		s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Invalid permission form parameters.",
		})
		return
	}

	role, err := db.NormalizeRole(r.FormValue("role"))
	if err != nil {
		s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Role must be mod or admin.",
		})
		return
	}

	login := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(r.FormValue("twitch_login")), "@"))
	if login == "" {
		s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Twitch username is required.",
		})
		return
	}

	if s.twitchUsers == nil {
		s.renderPermissionsResult(w, r, http.StatusServiceUnavailable, adminNoticeViewData{
			IsError: true,
			Message: "Twitch API user lookup is unavailable.",
		})
		return
	}

	twUser, err := s.twitchUsers.GetUserByLogin(r.Context(), login)
	if err != nil {
		if errors.Is(err, twitch.ErrNotFound) {
			s.renderPermissionsResult(w, r, http.StatusNotFound, adminNoticeViewData{
				IsError: true,
				Message: fmt.Sprintf("Twitch user %q was not found.", login),
			})
			return
		}
		s.logger.Error("resolve twitch user for grant failed", "login", login, "role", role, "error", err)
		s.renderPermissionsResult(w, r, http.StatusBadGateway, adminNoticeViewData{
			IsError: true,
			Message: "Failed to resolve Twitch user. Please try again.",
		})
		return
	}

	actor := s.currentUser(r)
	actorLogin := ""
	if actor != nil {
		actorLogin = actor.Login
	}

	if err := s.db.GrantRole(r.Context(), twUser.ID, twUser.Login, role, actorLogin); err != nil {
		s.logger.Error("grant role failed", "target_id", twUser.ID, "target_login", twUser.Login, "role", role, "error", err)
		s.renderPermissionsResult(w, r, http.StatusInternalServerError, adminNoticeViewData{
			IsError: true,
			Message: "Failed to grant role.",
		})
		return
	}

	s.publishPermissionsUpdated(twUser.ID, role, "grant")
	s.logger.Info("permission granted", "role", role, "target_id", twUser.ID, "target_login", twUser.Login, "granted_by", actorLogin)
	s.renderPermissionsResult(w, r, http.StatusOK, adminNoticeViewData{
		Message: fmt.Sprintf("Granted %s access to %s.", role, twUser.Login),
	})
}

func (s *Server) handleAdminRevokePermission(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		s.renderPermissionsResult(w, r, http.StatusServiceUnavailable, adminNoticeViewData{
			IsError: true,
			Message: "Database unavailable.",
		})
		return
	}
	if err := r.ParseForm(); err != nil {
		s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Invalid revoke form parameters.",
		})
		return
	}

	role, err := db.NormalizeRole(r.FormValue("role"))
	if err != nil {
		s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Role must be mod or admin.",
		})
		return
	}

	targetID := strings.TrimSpace(r.FormValue("twitch_user_id"))
	targetLogin := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(r.FormValue("twitch_login")), "@"))

	if targetID == "" && targetLogin == "" {
		s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
			IsError: true,
			Message: "Twitch user ID or login is required.",
		})
		return
	}

	if targetID == "" {
		// Resolve from current granted list first to avoid unnecessary Helix lookups.
		if entries, listErr := s.db.ListGrantedRoles(r.Context(), role); listErr == nil {
			for _, e := range entries {
				if strings.EqualFold(e.TwitchLogin, targetLogin) {
					targetID = e.TwitchUserID
					targetLogin = e.TwitchLogin
					break
				}
			}
		}
		if targetID == "" && s.twitchUsers != nil {
			if twUser, lookupErr := s.twitchUsers.GetUserByLogin(r.Context(), targetLogin); lookupErr == nil && twUser != nil {
				targetID = twUser.ID
				targetLogin = twUser.Login
			}
		}
		if targetID == "" {
			s.renderPermissionsResult(w, r, http.StatusNotFound, adminNoticeViewData{
				IsError: true,
				Message: fmt.Sprintf("No granted %s entry found for %q.", role, targetLogin),
			})
			return
		}
	}

	actor := s.currentUser(r)
	actorLogin := ""
	if actor != nil {
		actorLogin = actor.Login
		if role == db.RoleAdmin && actor.TwitchID == targetID {
			s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
				IsError: true,
				Message: "You cannot revoke your own admin role.",
			})
			return
		}
	}

	if err := s.db.RevokeRole(r.Context(), targetID, role, actorLogin); err != nil {
		switch {
		case errors.Is(err, db.ErrLastAdmin):
			s.renderPermissionsResult(w, r, http.StatusBadRequest, adminNoticeViewData{
				IsError: true,
				Message: "Cannot revoke the last remaining admin.",
			})
		case errors.Is(err, db.ErrNotFound):
			s.renderPermissionsResult(w, r, http.StatusNotFound, adminNoticeViewData{
				IsError: true,
				Message: "Permission entry not found.",
			})
		default:
			s.logger.Error("revoke role failed", "target_id", targetID, "role", role, "error", err)
			s.renderPermissionsResult(w, r, http.StatusInternalServerError, adminNoticeViewData{
				IsError: true,
				Message: "Failed to revoke role.",
			})
		}
		return
	}

	s.publishPermissionsUpdated(targetID, role, "revoke")
	label := targetLogin
	if label == "" {
		label = targetID
	}
	s.logger.Info("permission revoked", "role", role, "target_id", targetID, "target_login", targetLogin, "revoked_by", actorLogin)
	s.renderPermissionsResult(w, r, http.StatusOK, adminNoticeViewData{
		Message: fmt.Sprintf("Revoked %s access from %s.", role, label),
	})
}
