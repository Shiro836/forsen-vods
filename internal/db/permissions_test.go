package db

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
)

func TestEmbeddedPermissionsMigrationSQL(t *testing.T) {
	data, err := fs.ReadFile(migrationsFS, "migrations/005_users_and_permissions.sql")
	if err != nil {
		t.Fatalf("read embedded 005_users_and_permissions.sql: %v", err)
	}
	sqlText := string(data)

	required := []string{
		"CREATE TABLE IF NOT EXISTS users",
		"twitch_user_id TEXT NOT NULL UNIQUE",
		"idx_users_twitch_login",
		"CREATE TABLE IF NOT EXISTS permissions",
		"CHECK (role IN ('mod', 'admin'))",
		"CHECK (status IN ('granted', 'denied'))",
		"UNIQUE (twitch_user_id, role)",
		"idx_permissions_twitch_user_id",
		"idx_permissions_twitch_login",
		"idx_permissions_role_status",
	}
	for _, needle := range required {
		if !strings.Contains(sqlText, needle) {
			t.Errorf("005_users_and_permissions.sql missing expected DDL fragment %q", needle)
		}
	}
}

func TestNormalizeAndValidateRole(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "mod", want: RoleMod},
		{in: " MOD ", want: RoleMod},
		{in: "admin", want: RoleAdmin},
		{in: "Admin", want: RoleAdmin},
		{in: "", wantErr: true},
		{in: "streamer", wantErr: true},
		{in: "owner", wantErr: true},
	}

	for _, tc := range cases {
		got, err := NormalizeRole(tc.in)
		if tc.wantErr {
			if !errors.Is(err, ErrInvalidRole) {
				t.Errorf("NormalizeRole(%q) err = %v, want ErrInvalidRole", tc.in, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("NormalizeRole(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("NormalizeRole(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if !IsValidRole(got) {
			t.Errorf("IsValidRole(%q) = false, want true", got)
		}
	}
}

func TestPermissionsInputValidation(t *testing.T) {
	var s Store
	ctx := context.Background()

	if _, err := s.UpsertUser(ctx, "", "alice", "Alice", ""); err == nil {
		t.Error("UpsertUser with empty twitchUserID expected error")
	}
	if _, err := s.UpsertUser(ctx, "101", "   ", "Alice", ""); err == nil {
		t.Error("UpsertUser with empty login expected error")
	}
	if isMod, isAdmin, err := s.GetUserRoles(ctx, "   "); err != nil || isMod || isAdmin {
		t.Errorf("GetUserRoles(blank) = (%v, %v, %v), want (false, false, nil)", isMod, isAdmin, err)
	}
	if err := s.GrantRole(ctx, "101", "alice", "superuser", "cli"); !errors.Is(err, ErrInvalidRole) {
		t.Errorf("GrantRole invalid role err = %v, want ErrInvalidRole", err)
	}
	if err := s.GrantRole(ctx, "", "alice", RoleMod, "cli"); err == nil {
		t.Error("GrantRole with empty twitchUserID expected error")
	}
	if err := s.GrantRole(ctx, "101", "", RoleMod, "cli"); err == nil {
		t.Error("GrantRole with empty twitchLogin expected error")
	}
	if err := s.RevokeRole(ctx, "101", "invalid", "cli"); !errors.Is(err, ErrInvalidRole) {
		t.Errorf("RevokeRole invalid role err = %v, want ErrInvalidRole", err)
	}
	if err := s.RevokeRole(ctx, "", RoleAdmin, "cli"); err == nil {
		t.Error("RevokeRole with empty twitchUserID expected error")
	}
	if _, err := s.ListGrantedRoles(ctx, "invalid"); !errors.Is(err, ErrInvalidRole) {
		t.Errorf("ListGrantedRoles invalid role err = %v, want ErrInvalidRole", err)
	}
}
