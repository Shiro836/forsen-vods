package db

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const migrationAdvisoryLockID int64 = 836202601

// Migrate applies pending embedded SQL migrations in lexical order under a
// PostgreSQL session advisory lock so concurrent startups serialize safely.
func (s *Store) Migrate(ctx context.Context) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("db migrate: acquire connection: %w", err)
	}
	defer conn.Release()

	if _, err := execWith(ctx, conn, Psql.Select().Column("pg_advisory_lock(?)", migrationAdvisoryLockID)); err != nil {
		return fmt.Errorf("db migrate: acquire advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, unlockErr := execWith(unlockCtx, conn, Psql.Select().Column("pg_advisory_unlock(?)", migrationAdvisoryLockID)); unlockErr != nil {
			// Never return an advisory-locked connection to the pool.
			_ = conn.Conn().Close(unlockCtx)
		}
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

	files, err := listMigrationFiles()
	if err != nil {
		return err
	}

	for _, name := range files {
		if err := applyMigration(ctx, conn, name); err != nil {
			return err
		}
	}
	return nil
}

func listMigrationFiles() ([]string, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("db migrate: read embedded migrations: %w", err)
	}

	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		files = append(files, entry.Name())
	}
	sort.Strings(files)
	return files, nil
}

func applyMigration(ctx context.Context, conn *pgxpool.Conn, name string) (err error) {
	var alreadyApplied bool
	existsQ := ExistsQuery(sq.Select("1").From("schema_migrations").Where(sq.Eq{"version": name}))
	if err := queryRowWith(ctx, conn, existsQ).Scan(&alreadyApplied); err != nil {
		return fmt.Errorf("db migrate: check %s: %w", name, err)
	}
	if alreadyApplied {
		return nil
	}

	sqlBytes, err := fs.ReadFile(migrationsFS, path.Join("migrations", name))
	if err != nil {
		return fmt.Errorf("db migrate: read %s: %w", name, err)
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db migrate: begin tx for %s: %w", name, err)
	}

	completed := false
	defer func() {
		if !completed || err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer rbCancel()
			if rbErr := tx.Rollback(rbCtx); rbErr != nil {
				err = errors.Join(err, rbErr)
			}
			return
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			err = fmt.Errorf("db migrate: commit %s: %w", name, commitErr)
		}
	}()

	if _, err = tx.Exec(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("db migrate: execute %s: %w", name, err)
	}
	if _, err = execWith(ctx, tx, Psql.Insert("schema_migrations").Columns("version").Values(name)); err != nil {
		return fmt.Errorf("db migrate: record %s: %w", name, err)
	}
	completed = true
	return nil
}
