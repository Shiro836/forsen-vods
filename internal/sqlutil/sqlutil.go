package sqlutil

import (
	"context"
	"errors"
	"fmt"
	"strings"

	sq "github.com/Masterminds/squirrel"
)

var (
	// ErrNotFound is returned when a required SQL query matches zero rows.
	ErrNotFound = errors.New("sqlutil: record not found")

	// Psql is the shared PostgreSQL ($1, $2, ...) Squirrel statement builder.
	Psql    = sq.StatementBuilder.PlaceholderFormat(sq.Dollar)
	NowExpr = sq.Expr("NOW()")
)

// Row is the minimal row scanner interface returned by QueryRow.
type Row interface {
	Scan(dest ...any) error
}

// Rows is the minimal result-set iterator interface returned by Query.
type Rows interface {
	Close()
	Err() error
	Next() bool
	Scan(dest ...any) error
}

// Querier executes a Squirrel query and returns Rows.
type Querier interface {
	Query(ctx context.Context, b sq.Sqlizer) (Rows, error)
}

// UnnestColumn describes one typed array column in a PostgreSQL unnest() CTE.
type UnnestColumn struct {
	Name   string
	PGType string
	Values any
}

type wrappedSQL struct {
	prefix string
	inner  sq.Sqlizer
	suffix string
}

func (w wrappedSQL) ToSql() (string, []any, error) {
	innerSQL, args, err := w.inner.ToSql()
	if err != nil {
		return "", nil, err
	}
	return w.prefix + innerSQL + w.suffix, args, nil
}

type recursiveCTE struct {
	name      string
	base      sq.Sqlizer
	recursive sq.Sqlizer
}

func (c recursiveCTE) ToSql() (string, []any, error) {
	baseSQL, baseArgs, err := c.base.ToSql()
	if err != nil {
		return "", nil, err
	}
	recSQL, recArgs, err := c.recursive.ToSql()
	if err != nil {
		return "", nil, err
	}
	args := make([]any, 0, len(baseArgs)+len(recArgs))
	args = append(args, baseArgs...)
	args = append(args, recArgs...)
	return fmt.Sprintf("WITH RECURSIVE %s AS (%s UNION %s)", c.name, baseSQL, recSQL), args, nil
}

type unnestCTE struct {
	alias string
	cols  []UnnestColumn
}

func (u unnestCTE) ToSql() (string, []any, error) {
	if len(u.cols) == 0 {
		return "", nil, fmt.Errorf("unnest cte %q requires at least one column", u.alias)
	}
	names := make([]string, len(u.cols))
	casts := make([]string, len(u.cols))
	args := make([]any, len(u.cols))
	for i, c := range u.cols {
		names[i] = c.Name
		casts[i] = "?::" + c.PGType
		args[i] = c.Values
	}
	query := fmt.Sprintf("WITH %s(%s) AS (SELECT * FROM unnest(%s))",
		u.alias,
		strings.Join(names, ", "),
		strings.Join(casts, ", "),
	)
	return query, args, nil
}

func ExistsQuery(inner sq.SelectBuilder) sq.SelectBuilder {
	return inner.Prefix("SELECT EXISTS (").Suffix(")").PlaceholderFormat(sq.Dollar)
}

func ExistsExpr(inner sq.Sqlizer) sq.Sqlizer {
	return wrappedSQL{prefix: "EXISTS (", inner: inner, suffix: ")"}
}

func NotExistsExpr(inner sq.Sqlizer) sq.Sqlizer {
	return wrappedSQL{prefix: "NOT EXISTS (", inner: inner, suffix: ")"}
}

func InSubquery(col string, inner sq.Sqlizer) sq.Sqlizer {
	return wrappedSQL{prefix: col + " IN (", inner: inner, suffix: ")"}
}

func WithCTE(name string, cte sq.Sqlizer) sq.Sqlizer {
	return wrappedSQL{prefix: "WITH " + name + " AS (", inner: cte, suffix: ")"}
}

func WithRecursiveCTE(name string, base, recursive sq.Sqlizer) sq.Sqlizer {
	return recursiveCTE{name: name, base: base, recursive: recursive}
}

func LateralJoin(alias string, inner sq.Sqlizer) sq.Sqlizer {
	return wrappedSQL{prefix: "LEFT JOIN LATERAL (", inner: inner, suffix: ") " + alias + " ON TRUE"}
}

func OrderSubquery(inner sq.Sqlizer, dir string) sq.Sqlizer {
	return wrappedSQL{prefix: "(", inner: inner, suffix: ") " + dir}
}

func UnnestCTE(alias string, cols ...UnnestColumn) sq.Sqlizer {
	return unnestCTE{alias: alias, cols: cols}
}

func Returning(cols ...string) string {
	return "RETURNING " + strings.Join(cols, ", ")
}

func PrefixColumns(alias string, cols []string) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = alias + "." + c
	}
	return out
}

func OnConflictDoNothing(cols ...string) string {
	return "ON CONFLICT (" + strings.Join(cols, ", ") + ") DO NOTHING"
}

func OnConflictDoUpdate(conflictCols []string, assignments ...string) string {
	return "ON CONFLICT (" + strings.Join(conflictCols, ", ") + ") DO UPDATE SET " + strings.Join(assignments, ", ")
}

func CollectRows[T any](ctx context.Context, q Querier, b sq.Sqlizer, scan func(Row) (T, error)) ([]T, error) {
	rows, err := q.Query(ctx, b)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []T
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func Paginate(page, perPage, defaultPerPage, maxPerPage int) (int, int, uint64) {
	if page < 1 {
		page = 1
	}
	if perPage < 1 {
		perPage = defaultPerPage
	}
	if perPage > maxPerPage {
		perPage = maxPerPage
	}
	return page, perPage, uint64((page - 1) * perPage)
}

func CalcTotalPages(totalCount, perPage int) int {
	if totalCount <= 0 || perPage <= 0 {
		return 0
	}
	return (totalCount + perPage - 1) / perPage
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// EscapeLike escapes PostgreSQL LIKE/ILIKE metacharacters (\, %, _) using the default backslash escape.
func EscapeLike(s string) string {
	return likeEscaper.Replace(s)
}
