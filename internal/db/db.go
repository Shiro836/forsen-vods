package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/sqlutil"
)

var ErrNotFound = sqlutil.ErrNotFound

type Row = sqlutil.Row
type Rows = sqlutil.Rows

type PoolStats struct {
	AcquiredConns           int32
	IdleConns               int32
	ConstructingConns       int32
	TotalConns              int32
	MaxConns                int32
	AcquireCount            int64
	AcquireDuration         time.Duration
	EmptyAcquireCount       int64
	CanceledAcquireCount    int64
	NewConnsCount           int64
	MaxLifetimeDestroyCount int64
	MaxIdleDestroyCount     int64
}

type queryExecer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

type mappedRow struct{ row pgx.Row }

func (r mappedRow) Scan(dest ...any) error {
	return mapNotFound(r.row.Scan(dest...))
}

type Store struct {
	pool *pgxpool.Pool
}

var _ dbtx.Transact = (*Store)(nil)

func buildPoolConfig(databaseURL string, minConns, maxConns int32) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("db: parse DATABASE_URL: %w", err)
	}
	if minConns >= 0 {
		cfg.MinConns = minConns
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnLifetimeJitter = 5 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	if _, ok := cfg.ConnConfig.RuntimeParams["application_name"]; !ok {
		cfg.ConnConfig.RuntimeParams["application_name"] = "forsen-vods"
	}
	return cfg, nil
}

func Open(ctx context.Context, databaseURL string, minConns, maxConns int32) (*Store, error) {
	cfg, err := buildPoolConfig(databaseURL, minConns, maxConns)
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: connect pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("db: ping database: %w", err)
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("db: ping: %w", err)
	}
	return nil
}

func (s *Store) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) PoolStats() PoolStats {
	if s == nil || s.pool == nil {
		return PoolStats{}
	}
	st := s.pool.Stat()
	return PoolStats{
		AcquiredConns:           st.AcquiredConns(),
		IdleConns:               st.IdleConns(),
		ConstructingConns:       st.ConstructingConns(),
		TotalConns:              st.TotalConns(),
		MaxConns:                st.MaxConns(),
		AcquireCount:            st.AcquireCount(),
		AcquireDuration:         st.AcquireDuration(),
		EmptyAcquireCount:       st.EmptyAcquireCount(),
		CanceledAcquireCount:    st.CanceledAcquireCount(),
		NewConnsCount:           st.NewConnsCount(),
		MaxLifetimeDestroyCount: st.MaxLifetimeDestroyCount(),
		MaxIdleDestroyCount:     st.MaxIdleDestroyCount(),
	}
}

func (s *Store) Begin(ctx context.Context, isoLevel dbtx.IsoLevel) (dbtx.Tx, error) {
	return s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: toPgxIsoLevel(isoLevel)})
}

func (s *Store) querier(ctx context.Context) queryExecer {
	if tx, ok := dbtx.CurrentTx[pgx.Tx](ctx, s); ok {
		return tx
	}
	return s.pool
}

func (s *Store) Exec(ctx context.Context, b sq.Sqlizer) (int64, error) {
	tag, err := execWith(ctx, s.querier(ctx), b)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (s *Store) Query(ctx context.Context, b sq.Sqlizer) (Rows, error) {
	return queryWith(ctx, s.querier(ctx), b)
}

func (s *Store) QueryRow(ctx context.Context, b sq.Sqlizer) Row {
	return queryRowWith(ctx, s.querier(ctx), b)
}

// Listen subscribes to a PostgreSQL LISTEN/NOTIFY channel on a dedicated pool
// connection until ctx is cancelled or the connection drops.
func (s *Store) Listen(ctx context.Context, channel string, onNotify func(payload string)) (retErr error) {
	if !isValidPGIdentifier(channel) {
		return fmt.Errorf("db: invalid listen channel %q", channel)
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("db: listen acquire connection: %w", err)
	}

	subscribed := false
	defer func() {
		if subscribed {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if retErr != nil {
				_ = conn.Conn().Close(cleanupCtx)
			} else if _, unlistenErr := conn.Exec(cleanupCtx, "UNLISTEN *"); unlistenErr != nil {
				_ = conn.Conn().Close(cleanupCtx)
			}
		}
		conn.Release()
	}()

	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return fmt.Errorf("db: LISTEN %s: %w", channel, err)
	}
	subscribed = true

	for ctx.Err() == nil {
		notif, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("db: wait notification on %s: %w", channel, err)
		}
		if notif != nil && onNotify != nil {
			onNotify(notif.Payload)
		}
	}
	return nil
}

func execWith(ctx context.Context, q queryExecer, b sq.Sqlizer) (pgconn.CommandTag, error) {
	query, args, err := b.ToSql()
	if err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("build sql: %w", err)
	}
	return q.Exec(ctx, query, args...)
}

func queryWith(ctx context.Context, q queryExecer, b sq.Sqlizer) (pgx.Rows, error) {
	query, args, err := b.ToSql()
	if err != nil {
		return nil, fmt.Errorf("build sql: %w", err)
	}
	return q.Query(ctx, query, args...)
}

func queryRowWith(ctx context.Context, q queryExecer, b sq.Sqlizer) Row {
	query, args, err := b.ToSql()
	if err != nil {
		return errRow{err: fmt.Errorf("build sql: %w", err)}
	}
	return mappedRow{row: q.QueryRow(ctx, query, args...)}
}

func mapNotFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func toPgxIsoLevel(level dbtx.IsoLevel) pgx.TxIsoLevel {
	switch level {
	case dbtx.Serializable:
		return pgx.Serializable
	case dbtx.RepeatableRead:
		return pgx.RepeatableRead
	case dbtx.ReadCommitted:
		return pgx.ReadCommitted
	case dbtx.ReadUncommitted:
		return pgx.ReadUncommitted
	default:
		return ""
	}
}

func isValidPGIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}
