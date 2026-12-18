package db

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"

	sq "github.com/Masterminds/squirrel"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const migrationAdvisoryLockID int64 = 836202601

// Migrate applies all pending embedded SQL migrations in lexical order.
// It uses a PostgreSQL session advisory lock so concurrent startups are safe.
func (s *Store) Migrate(ctx context.Context) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("db migrate: acquire connection: %w", err)
	}
	defer conn.Release()

	if _, err := execSQL(ctx, conn, psql.Select().Column("pg_advisory_lock(?)", migrationAdvisoryLockID)); err != nil {
		return fmt.Errorf("db migrate: acquire advisory lock: %w", err)
	}
	defer func() {
		// Use background context for unlock in case caller ctx was cancelled.
		_, _ = execSQL(context.Background(), conn, psql.Select().Column("pg_advisory_unlock(?)", migrationAdvisoryLockID))
	}()

	const createTrackingTable = `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`
	if _, err := conn.Exec(ctx, createTrackingTable); err != nil {
		return fmt.Errorf("db migrate: ensure schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("db migrate: read embedded migrations: %w", err)
	}

	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		files = append(files, entry.Name())
	}
	sort.Strings(files)

	for _, name := range files {
		var alreadyApplied bool
		existsQ := sq.Select("1").From("schema_migrations").Where(sq.Eq{"version": name}).Prefix("SELECT EXISTS (").Suffix(")").PlaceholderFormat(sq.Dollar)
		if err := queryRowSQL(ctx, conn, existsQ).Scan(&alreadyApplied); err != nil {
			return fmt.Errorf("db migrate: check %s: %w", name, err)
		}
		if alreadyApplied {
			continue
		}

		sqlBytes, err := fs.ReadFile(migrationsFS, path.Join("migrations", name))
		if err != nil {
			return fmt.Errorf("db migrate: read %s: %w", name, err)
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("db migrate: begin tx for %s: %w", name, err)
		}

		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("db migrate: execute %s: %w", name, err)
		}
		if _, err := execSQL(ctx, tx, psql.Insert("schema_migrations").Columns("version").Values(name)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("db migrate: record %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("db migrate: commit %s: %w", name, err)
		}
	}

	return nil
}
