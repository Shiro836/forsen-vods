package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

func runMigrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeMigrate)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("migrate: open database: %w", err)
	}
	defer store.Close()

	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: apply migrations: %w", err)
	}
	logger.Info("database migrations applied successfully")
	return nil
}

func runGrantRole(args []string) error {
	return runRoleCommand("grant-role", true, args)
}

func runRevokeRole(args []string) error {
	return runRoleCommand("revoke-role", false, args)
}

func runRoleCommand(cmdName string, grant bool, args []string) error {
	fs := flag.NewFlagSet(cmdName, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	roleFlag := fs.String("role", "", "Role to grant or revoke: admin or mod (required)")
	loginFlag := fs.String("login", "", "Twitch login name (required unless --twitch-id is given for revoke-role)")
	twitchIDFlag := fs.String("twitch-id", "", "Twitch numeric user ID (optional; resolved via Helix API when omitted)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	role, err := db.NormalizeRole(*roleFlag)
	if err != nil {
		return fmt.Errorf("%s: invalid --role: %w", cmdName, err)
	}
	login := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(*loginFlag), "@"))
	twitchID := strings.TrimSpace(*twitchIDFlag)

	if grant && login == "" {
		return fmt.Errorf("%s: --login is required", cmdName)
	}
	if !grant && login == "" && twitchID == "" {
		return fmt.Errorf("%s: --login or --twitch-id is required", cmdName)
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if err := cfg.Validate(config.ModeMigrate); err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	if twitchID == "" {
		if strings.TrimSpace(cfg.TwitchClientID) == "" || strings.TrimSpace(cfg.TwitchClientSecret) == "" {
			return fmt.Errorf("%s: TWITCH_CLIENT_ID and TWITCH_CLIENT_SECRET are required to resolve --login via Helix (or pass --twitch-id explicitly)", cmdName)
		}
		twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
		if err != nil {
			return fmt.Errorf("%s: init twitch http client: %w", cmdName, err)
		}
		helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
			ClientID:     cfg.TwitchClientID,
			ClientSecret: cfg.TwitchClientSecret,
			HTTPClient:   twitchHTTP,
		})
		if err != nil {
			return fmt.Errorf("%s: init helix client: %w", cmdName, err)
		}
		u, err := helixClient.GetUserByLogin(ctx, login)
		if err != nil {
			return fmt.Errorf("%s: resolve twitch login %q: %w", cmdName, login, err)
		}
		twitchID = u.ID
		login = strings.ToLower(u.Login)
	}

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("%s: open database: %w", cmdName, err)
	}
	defer store.Close()

	if cfg.AutoMigrate {
		if err := store.Migrate(ctx); err != nil {
			return fmt.Errorf("%s: apply migrations: %w", cmdName, err)
		}
	}

	if grant {
		if err := store.GrantRole(ctx, twitchID, login, role, "cli"); err != nil {
			return fmt.Errorf("%s: %w", cmdName, err)
		}
		logger.Info("role granted", "role", role, "twitch_login", login, "twitch_user_id", twitchID)
		fmt.Fprintf(os.Stdout, "granted %s role to %s (twitch_user_id=%s)\n", role, login, twitchID)
		return nil
	}

	if err := store.RevokeRole(ctx, twitchID, role, "cli"); err != nil {
		return fmt.Errorf("%s: %w", cmdName, err)
	}
	logger.Info("role revoked", "role", role, "twitch_login", login, "twitch_user_id", twitchID)
	fmt.Fprintf(os.Stdout, "revoked %s role from %s (twitch_user_id=%s)\n", role, login, twitchID)
	return nil
}
