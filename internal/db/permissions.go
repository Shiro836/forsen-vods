package db

import (
	"context"
	"errors"
	"fmt"
	"strings"

	sq "github.com/Masterminds/squirrel"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
)

var (
	ErrInvalidRole = errors.New("db: invalid permission role")
	ErrLastAdmin   = errors.New("db: cannot revoke the last remaining admin")

	userColumns = []string{
		"id", "twitch_user_id", "twitch_login", "display_name", "avatar_url", "last_seen_at", "created_at", "updated_at",
	}
	permissionColumns = []string{
		"id", "twitch_user_id", "twitch_login", "role", "status",
		"granted_by", "revoked_by", "revoked_at", "created_at", "updated_at",
	}
)

func IsValidRole(role string) bool {
	return role == RoleMod || role == RoleAdmin
}

func NormalizeRole(raw string) (string, error) {
	role := strings.ToLower(strings.TrimSpace(raw))
	if !IsValidRole(role) {
		return "", fmt.Errorf("%w: %q (must be %q or %q)", ErrInvalidRole, raw, RoleMod, RoleAdmin)
	}
	return role, nil
}

func (s *Store) UpsertUser(ctx context.Context, twitchUserID, login, displayName, avatarURL string) (*User, error) {
	twitchUserID = strings.TrimSpace(twitchUserID)
	login = strings.ToLower(strings.TrimSpace(login))
	displayName = strings.TrimSpace(displayName)
	avatarURL = strings.TrimSpace(avatarURL)

	if twitchUserID == "" {
		return nil, errors.New("db: upsert user: twitch_user_id is required")
	}
	if login == "" {
		return nil, errors.New("db: upsert user: twitch_login is required")
	}
	if displayName == "" {
		displayName = login
	}

	conflict := OnConflictDoUpdate(
		[]string{"twitch_user_id"},
		"twitch_login = EXCLUDED.twitch_login",
		"display_name = EXCLUDED.display_name",
		"avatar_url = EXCLUDED.avatar_url",
		"last_seen_at = NOW()",
		"updated_at = NOW()",
	)
	q := Psql.Insert("users").
		Columns("twitch_user_id", "twitch_login", "display_name", "avatar_url", "last_seen_at").
		Values(twitchUserID, login, displayName, avatarURL, sq.Expr("NOW()")).
		Suffix(conflict + " " + Returning(userColumns...))

	var u User
	if err := s.QueryRow(ctx, q).Scan(
		&u.ID, &u.TwitchUserID, &u.TwitchLogin, &u.DisplayName, &u.AvatarURL, &u.LastSeenAt, &u.CreatedAt, &u.UpdatedAt,
	); err != nil {
		return nil, fmt.Errorf("db: upsert user %q: %w", login, err)
	}
	return &u, nil
}

// TouchUserLastSeen updates last_seen_at for an authenticated Twitch user.
func (s *Store) TouchUserLastSeen(ctx context.Context, twitchUserID string) error {
	twitchUserID = strings.TrimSpace(twitchUserID)
	if twitchUserID == "" {
		return nil
	}
	q := Psql.Update("users").
		Set("last_seen_at", sq.Expr("NOW()")).
		Where(sq.Eq{"twitch_user_id": twitchUserID})
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: touch user last_seen_at %q: %w", twitchUserID, err)
	}
	return nil
}

func (s *Store) GetUserRoles(ctx context.Context, twitchUserID string) (isMod bool, isAdmin bool, err error) {
	twitchUserID = strings.TrimSpace(twitchUserID)
	if twitchUserID == "" {
		return false, false, nil
	}

	q := Psql.Select("role").
		From("permissions").
		Where(sq.Eq{"twitch_user_id": twitchUserID, "status": PermissionStatusGranted})
	roles, err := CollectRows(ctx, s, q, scanString)
	if err != nil {
		return false, false, fmt.Errorf("db: get user roles for %q: %w", twitchUserID, err)
	}

	for _, role := range roles {
		switch role {
		case RoleMod:
			isMod = true
		case RoleAdmin:
			isAdmin = true
		}
	}
	if isAdmin {
		isMod = true
	}
	return isMod, isAdmin, nil
}

func (s *Store) GrantRole(ctx context.Context, twitchUserID, twitchLogin, role, grantedBy string) error {
	twitchUserID = strings.TrimSpace(twitchUserID)
	twitchLogin = strings.ToLower(strings.TrimSpace(twitchLogin))
	grantedBy = strings.ToLower(strings.TrimSpace(grantedBy))

	normRole, err := NormalizeRole(role)
	if err != nil {
		return fmt.Errorf("db: grant role: %w", err)
	}
	if twitchUserID == "" {
		return errors.New("db: grant role: twitch_user_id is required")
	}
	if twitchLogin == "" {
		return errors.New("db: grant role: twitch_login is required")
	}

	conflict := OnConflictDoUpdate(
		[]string{"twitch_user_id", "role"},
		"twitch_login = EXCLUDED.twitch_login",
		"status = ?",
		"granted_by = EXCLUDED.granted_by",
		"revoked_by = ''",
		"revoked_at = NULL",
		"updated_at = NOW()",
	)
	q := Psql.Insert("permissions").
		Columns("twitch_user_id", "twitch_login", "role", "status", "granted_by", "revoked_by", "revoked_at").
		Values(twitchUserID, twitchLogin, normRole, PermissionStatusGranted, grantedBy, "", nil).
		Suffix(conflict, PermissionStatusGranted)
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: grant role %q to %q: %w", normRole, twitchLogin, err)
	}
	return nil
}

func (s *Store) RevokeRole(ctx context.Context, twitchUserID, role, revokedBy string) error {
	twitchUserID = strings.TrimSpace(twitchUserID)
	revokedBy = strings.ToLower(strings.TrimSpace(revokedBy))

	normRole, err := NormalizeRole(role)
	if err != nil {
		return fmt.Errorf("db: revoke role: %w", err)
	}
	if twitchUserID == "" {
		return errors.New("db: revoke role: twitch_user_id is required")
	}

	return dbtx.Execute(ctx, s, dbtx.ReadCommitted, func(ctx context.Context) error {
		if normRole == RoleAdmin {
			// Lock granted admin rows to prevent concurrent revocation of the final admin.
			lockQ := Psql.Select("twitch_user_id").
				From("permissions").
				Where(sq.Eq{"role": RoleAdmin, "status": PermissionStatusGranted}).
				OrderBy("id ASC").
				Suffix("FOR UPDATE")
			adminIDs, err := CollectRows(ctx, s, lockQ, scanString)
			if err != nil {
				return fmt.Errorf("db: revoke role lock admins: %w", err)
			}

			var targetIsAdmin bool
			var otherAdmins int
			for _, uid := range adminIDs {
				if uid == twitchUserID {
					targetIsAdmin = true
				} else {
					otherAdmins++
				}
			}
			if !targetIsAdmin {
				return ErrNotFound
			}
			if otherAdmins == 0 {
				return ErrLastAdmin
			}
		}

		updQ := Psql.Update("permissions").
			Set("status", PermissionStatusDenied).
			Set("revoked_by", revokedBy).
			Set("revoked_at", NowExpr).
			Set("updated_at", NowExpr).
			Where(sq.Eq{
				"twitch_user_id": twitchUserID,
				"role":           normRole,
				"status":         PermissionStatusGranted,
			})
		if err := s.execRequired(ctx, updQ); err != nil {
			if errors.Is(err, ErrNotFound) {
				return ErrNotFound
			}
			return fmt.Errorf("db: revoke role %q for %q: %w", normRole, twitchUserID, err)
		}
		return nil
	})
}

func (s *Store) ListGrantedRoles(ctx context.Context, role string) ([]PermissionEntry, error) {
	normRole, err := NormalizeRole(role)
	if err != nil {
		return nil, fmt.Errorf("db: list granted roles: %w", err)
	}

	q := Psql.Select(permissionColumns...).
		From("permissions").
		Where(sq.Eq{"role": normRole, "status": PermissionStatusGranted}).
		OrderBy("lower(twitch_login) ASC")
	entries, err := CollectRows(ctx, s, q, func(r Row) (PermissionEntry, error) {
		var e PermissionEntry
		err := r.Scan(
			&e.ID, &e.TwitchUserID, &e.TwitchLogin, &e.Role, &e.Status,
			&e.GrantedBy, &e.RevokedBy, &e.RevokedAt, &e.CreatedAt, &e.UpdatedAt,
		)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list granted roles %q: %w", normRole, err)
	}
	if entries == nil {
		return []PermissionEntry{}, nil
	}
	return entries, nil
}
