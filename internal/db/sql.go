package db

import (
	"context"
	"strings"

	sq "github.com/Masterminds/squirrel"

	"github.com/Shiro836/forsen-vods/internal/sqlutil"
)

var (
	Psql    = sqlutil.Psql
	NowExpr = sqlutil.NowExpr
)

type Querier = sqlutil.Querier
type UnnestColumn = sqlutil.UnnestColumn

func ExistsQuery(inner sq.SelectBuilder) sq.SelectBuilder { return sqlutil.ExistsQuery(inner) }
func ExistsExpr(inner sq.Sqlizer) sq.Sqlizer              { return sqlutil.ExistsExpr(inner) }
func NotExistsExpr(inner sq.Sqlizer) sq.Sqlizer           { return sqlutil.NotExistsExpr(inner) }
func InSubquery(col string, inner sq.Sqlizer) sq.Sqlizer  { return sqlutil.InSubquery(col, inner) }
func WithCTE(name string, cte sq.Sqlizer) sq.Sqlizer      { return sqlutil.WithCTE(name, cte) }
func WithRecursiveCTE(name string, base, recursive sq.Sqlizer) sq.Sqlizer {
	return sqlutil.WithRecursiveCTE(name, base, recursive)
}
func LateralJoin(alias string, inner sq.Sqlizer) sq.Sqlizer { return sqlutil.LateralJoin(alias, inner) }
func OrderSubquery(inner sq.Sqlizer, dir string) sq.Sqlizer { return sqlutil.OrderSubquery(inner, dir) }
func UnnestCTE(alias string, cols ...UnnestColumn) sq.Sqlizer {
	return sqlutil.UnnestCTE(alias, cols...)
}
func Returning(cols ...string) string                    { return sqlutil.Returning(cols...) }
func PrefixColumns(alias string, cols []string) []string { return sqlutil.PrefixColumns(alias, cols) }
func OnConflictDoNothing(cols ...string) string          { return sqlutil.OnConflictDoNothing(cols...) }
func OnConflictDoUpdate(conflictCols []string, assignments ...string) string {
	return sqlutil.OnConflictDoUpdate(conflictCols, assignments...)
}
func CollectRows[T any](ctx context.Context, q Querier, b sq.Sqlizer, scan func(Row) (T, error)) ([]T, error) {
	return sqlutil.CollectRows(ctx, q, b, scan)
}
func Paginate(page, perPage, defaultPerPage, maxPerPage int) (int, int, uint64) {
	return sqlutil.Paginate(page, perPage, defaultPerPage, maxPerPage)
}
func CalcTotalPages(totalCount, perPage int) int { return sqlutil.CalcTotalPages(totalCount, perPage) }
func EscapeLike(s string) string                 { return sqlutil.EscapeLike(s) }

func (s *Store) execRequired(ctx context.Context, b sq.Sqlizer) error {
	affected, err := s.Exec(ctx, b)
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func SortDirection(dir string) string {
	if strings.EqualFold(strings.TrimSpace(dir), SortDirAsc) {
		return "ASC"
	}
	return "DESC"
}
