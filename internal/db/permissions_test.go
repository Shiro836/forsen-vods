package db

import (
	"context"
	"errors"
	"io/fs"
	"os"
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

func TestPermissionsPostgresIntegration(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live PostgreSQL permissions integration test")
	}

	ctx := context.Background()
	store, err := Open(ctx, dsn, 1, 4)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	// Clean up test rows after run.
	testIDs := []string{"test-perm-u1", "test-perm-u2", "test-perm-u3"}
	defer func() {
		_, _ = execSQL(ctx, store.Pool(), psql.Delete("permissions").Where("twitch_user_id = ANY(?)", testIDs))
		_, _ = execSQL(ctx, store.Pool(), psql.Delete("users").Where("twitch_user_id = ANY(?)", testIDs))
	}()

	// Pre-grant mod before user ever logs in.
	if err := store.GrantRole(ctx, "test-perm-u1", "ModUser", RoleMod, "cli"); err != nil {
		t.Fatalf("GrantRole mod: %v", err)
	}
	isMod, isAdmin, err := store.GetUserRoles(ctx, "test-perm-u1")
	if err != nil || !isMod || isAdmin {
		t.Fatalf("GetUserRoles(mod) = (%v, %v, %v), want (true, false, nil)", isMod, isAdmin, err)
	}

	// Upsert user on OAuth sign-in.
	u, err := store.UpsertUser(ctx, "test-perm-u1", "ModUser", "ModUserDisplay", "https://example.test/a.png")
	if err != nil {
		t.Fatalf("UpsertUser: %v", err)
	}
	if u.TwitchLogin != "moduser" || u.DisplayName != "ModUserDisplay" {
		t.Errorf("unexpected user: %+v", u)
	}

	// Grant admin to u2 -> implies mod too.
	if err := store.GrantRole(ctx, "test-perm-u2", "AdminOne", RoleAdmin, "cli"); err != nil {
		t.Fatalf("GrantRole admin u2: %v", err)
	}
	isMod, isAdmin, err = store.GetUserRoles(ctx, "test-perm-u2")
	if err != nil || !isMod || !isAdmin {
		t.Fatalf("GetUserRoles(admin) = (%v, %v, %v), want (true, true, nil)", isMod, isAdmin, err)
	}

	// Grant second admin u3, then revoke u3 succeeds.
	if err := store.GrantRole(ctx, "test-perm-u3", "AdminTwo", RoleAdmin, "adminone"); err != nil {
		t.Fatalf("GrantRole admin u3: %v", err)
	}
	if err := store.RevokeRole(ctx, "test-perm-u3", RoleAdmin, "adminone"); err != nil {
		t.Fatalf("RevokeRole u3 admin: %v", err)
	}
	// Revoking u3 again returns ErrNotFound.
	if err := store.RevokeRole(ctx, "test-perm-u3", RoleAdmin, "adminone"); !errors.Is(err, ErrNotFound) {
		t.Errorf("second RevokeRole u3 err = %v, want ErrNotFound", err)
	}

	// Revoking mod u1 succeeds immediately.
	if err := store.RevokeRole(ctx, "test-perm-u1", RoleMod, "adminone"); err != nil {
		t.Fatalf("RevokeRole u1 mod: %v", err)
	}
	isMod, isAdmin, err = store.GetUserRoles(ctx, "test-perm-u1")
	if err != nil || isMod || isAdmin {
		t.Fatalf("GetUserRoles after revoke = (%v, %v, %v), want (false, false, nil)", isMod, isAdmin, err)
	}
}
