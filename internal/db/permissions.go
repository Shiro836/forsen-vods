package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrInvalidRole is returned when an unknown permission role is requested.
	ErrInvalidRole = errors.New("db: invalid permission role")
	// ErrLastAdmin is returned when attempting to revoke the final remaining admin.
	ErrLastAdmin = errors.New("db: cannot revoke the last remaining admin")
)

// IsValidRole reports whether role is a supported permission role ("mod" or "admin").
func IsValidRole(role string) bool {
	return role == RoleMod || role == RoleAdmin
}

// NormalizeRole trims and lowercases a permission role and validates it.
func NormalizeRole(raw string) (string, error) {
	role := strings.ToLower(strings.TrimSpace(raw))
	if !IsValidRole(role) {
		return "", fmt.Errorf("%w: %q (must be %q or %q)", ErrInvalidRole, raw, RoleMod, RoleAdmin)
	}
	return role, nil
}

// UpsertUser inserts or updates a Twitch user record on OAuth sign-in.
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

	var u User
	err := s.pool.QueryRow(ctx, `
		INSERT INTO users (twitch_user_id, twitch_login, display_name, avatar_url)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (twitch_user_id) DO UPDATE SET
			twitch_login = EXCLUDED.twitch_login,
			display_name = EXCLUDED.display_name,
			avatar_url   = EXCLUDED.avatar_url,
			updated_at   = NOW()
		RETURNING id, twitch_user_id, twitch_login, display_name, avatar_url, created_at, updated_at
	`, twitchUserID, login, displayName, avatarURL).Scan(
		&u.ID,
		&u.TwitchUserID,
		&u.TwitchLogin,
		&u.DisplayName,
		&u.AvatarURL,
		&u.CreatedAt,
		&u.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("db: upsert user %q: %w", login, err)
	}
	return &u, nil
}

// GetUserRoles returns the live mod and admin flags for twitchUserID.
// Having the admin role implies mod access as well.
func (s *Store) GetUserRoles(ctx context.Context, twitchUserID string) (isMod bool, isAdmin bool, err error) {
	twitchUserID = strings.TrimSpace(twitchUserID)
	if twitchUserID == "" {
		return false, false, nil
	}

	rows, err := s.pool.Query(ctx, `
		SELECT role
		FROM permissions
		WHERE twitch_user_id = $1
		  AND status = $2
	`, twitchUserID, PermissionStatusGranted)
	if err != nil {
		return false, false, fmt.Errorf("db: get user roles for %q: %w", twitchUserID, err)
	}
	defer rows.Close()

	for rows.Next() {
		var role string
		if scanErr := rows.Scan(&role); scanErr != nil {
			return false, false, fmt.Errorf("db: scan user role: %w", scanErr)
		}
		switch role {
		case RoleMod:
			isMod = true
		case RoleAdmin:
			isAdmin = true
		}
	}
	if err := rows.Err(); err != nil {
		return false, false, fmt.Errorf("db: iterate user roles: %w", err)
	}

	if isAdmin {
		isMod = true
	}
	return isMod, isAdmin, nil
}

// GrantRole upserts a granted permission row for twitchUserID and role.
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

	_, err = s.pool.Exec(ctx, `
		INSERT INTO permissions (twitch_user_id, twitch_login, role, status, granted_by, revoked_by, revoked_at)
		VALUES ($1, $2, $3, $4, $5, '', NULL)
		ON CONFLICT (twitch_user_id, role) DO UPDATE SET
			twitch_login = EXCLUDED.twitch_login,
			status       = $4,
			granted_by   = EXCLUDED.granted_by,
			revoked_by   = '',
			revoked_at   = NULL,
			updated_at   = NOW()
	`, twitchUserID, twitchLogin, normRole, PermissionStatusGranted, grantedBy)
	if err != nil {
		return fmt.Errorf("db: grant role %q to %q: %w", normRole, twitchLogin, err)
	}
	return nil
}

// RevokeRole marks a granted permission row as denied. When revoking an admin,
// it refuses to remove the final remaining granted admin.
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

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: revoke role begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if normRole == RoleAdmin {
		// Lock currently granted admin rows to prevent concurrent revocation of the last admin.
		rows, qErr := tx.Query(ctx, `
			SELECT twitch_user_id
			FROM permissions
			WHERE role = $1 AND status = $2
			FOR UPDATE
		`, RoleAdmin, PermissionStatusGranted)
		if qErr != nil {
			return fmt.Errorf("db: revoke role lock admins: %w", qErr)
		}
		var targetIsAdmin bool
		var otherAdmins int
		for rows.Next() {
			var uid string
			if scanErr := rows.Scan(&uid); scanErr != nil {
				rows.Close()
				return fmt.Errorf("db: revoke role scan admin: %w", scanErr)
			}
			if uid == twitchUserID {
				targetIsAdmin = true
			} else {
				otherAdmins++
			}
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			rows.Close()
			return fmt.Errorf("db: revoke role iterate admins: %w", rowsErr)
		}
		rows.Close()

		if !targetIsAdmin {
			return ErrNotFound
		}
		if otherAdmins == 0 {
			return ErrLastAdmin
		}
	}

	tag, err := tx.Exec(ctx, `
		UPDATE permissions
		SET status     = $1,
		    revoked_by = $2,
		    revoked_at = NOW(),
		    updated_at = NOW()
		WHERE twitch_user_id = $3
		  AND role = $4
		  AND status = $5
	`, PermissionStatusDenied, revokedBy, twitchUserID, normRole, PermissionStatusGranted)
	if err != nil {
		return fmt.Errorf("db: revoke role %q for %q: %w", normRole, twitchUserID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: revoke role commit tx: %w", err)
	}
	return nil
}

// ListGrantedRoles returns all currently granted permission entries for role,
// ordered case-insensitively by Twitch login.
func (s *Store) ListGrantedRoles(ctx context.Context, role string) ([]PermissionEntry, error) {
	normRole, err := NormalizeRole(role)
	if err != nil {
		return nil, fmt.Errorf("db: list granted roles: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, twitch_user_id, twitch_login, role, status, granted_by, revoked_by, revoked_at, created_at, updated_at
		FROM permissions
		WHERE role = $1
		  AND status = $2
		ORDER BY lower(twitch_login) ASC
	`, normRole, PermissionStatusGranted)
	if err != nil {
		return nil, fmt.Errorf("db: list granted roles %q: %w", normRole, err)
	}
	defer rows.Close()

	entries := make([]PermissionEntry, 0)
	for rows.Next() {
		var e PermissionEntry
		if scanErr := rows.Scan(
			&e.ID,
			&e.TwitchUserID,
			&e.TwitchLogin,
			&e.Role,
			&e.Status,
			&e.GrantedBy,
			&e.RevokedBy,
			&e.RevokedAt,
			&e.CreatedAt,
			&e.UpdatedAt,
		); scanErr != nil {
			return nil, fmt.Errorf("db: scan permission entry: %w", scanErr)
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate permission entries: %w", err)
	}
	return entries, nil
}
