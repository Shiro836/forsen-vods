package sqlutil

import (
	"context"
	"errors"
	"strings"
	"testing"

	sq "github.com/Masterminds/squirrel"
)

type errSqlizer struct{ err error }

func (e errSqlizer) ToSql() (string, []any, error) { return "", nil, e.err }

type fakeRows struct {
	data    [][]any
	idx     int
	rowsErr error
	scanErr error
	closed  bool
}

func (f *fakeRows) Close() { f.closed = true }

func (f *fakeRows) Err() error { return f.rowsErr }

func (f *fakeRows) Next() bool {
	if f.idx >= len(f.data) {
		return false
	}
	f.idx++
	return true
}

func (f *fakeRows) Scan(dest ...any) error {
	if f.scanErr != nil {
		return f.scanErr
	}
	row := f.data[f.idx-1]
	for i := range dest {
		switch d := dest[i].(type) {
		case *int:
			*d = row[i].(int)
		case *string:
			*d = row[i].(string)
		default:
			return errors.New("unsupported dest type")
		}
	}
	return nil
}

type fakeQuerier struct {
	rows *fakeRows
	err  error
}

func (f *fakeQuerier) Query(_ context.Context, _ sq.Sqlizer) (Rows, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.rows, nil
}

func TestPsqlAndNowExpr(t *testing.T) {
	query, args, err := Psql.Select("id").From("archives").Where(sq.Eq{"status": "ready"}).ToSql()
	if err != nil {
		t.Fatalf("ToSql failed: %v", err)
	}
	if query != "SELECT id FROM archives WHERE status = $1" {
		t.Fatalf("query = %q", query)
	}
	if len(args) != 1 || args[0] != "ready" {
		t.Fatalf("args = %v", args)
	}

	nowSQL, nowArgs, err := NowExpr.ToSql()
	if err != nil {
		t.Fatalf("NowExpr ToSql failed: %v", err)
	}
	if nowSQL != "NOW()" || len(nowArgs) != 0 {
		t.Fatalf("NowExpr = (%q, %v)", nowSQL, nowArgs)
	}
}

func TestSubqueryAndCTEHelpers(t *testing.T) {
	inner := sq.Select("1").From("clips").Where(sq.Eq{"archive_id": "abc"})

	q, args, err := ExistsQuery(inner).ToSql()
	if err != nil {
		t.Fatalf("ExistsQuery failed: %v", err)
	}
	if q != "SELECT EXISTS ( SELECT 1 FROM clips WHERE archive_id = $1 )" {
		t.Fatalf("ExistsQuery = %q", q)
	}
	if len(args) != 1 || args[0] != "abc" {
		t.Fatalf("ExistsQuery args = %v", args)
	}

	cases := []struct {
		name     string
		expr     sq.Sqlizer
		wantSQL  string
		wantArgs int
	}{
		{
			name:     "ExistsExpr",
			expr:     ExistsExpr(sq.Select("1").From("t").Where(sq.Eq{"a": 1})),
			wantSQL:  "EXISTS (SELECT 1 FROM t WHERE a = ?)",
			wantArgs: 1,
		},
		{
			name:     "NotExistsExpr",
			expr:     NotExistsExpr(sq.Select("1").From("t").Where(sq.Eq{"a": 2})),
			wantSQL:  "NOT EXISTS (SELECT 1 FROM t WHERE a = ?)",
			wantArgs: 1,
		},
		{
			name:     "InSubquery",
			expr:     InSubquery("id", sq.Select("archive_id").From("clips")),
			wantSQL:  "id IN (SELECT archive_id FROM clips)",
			wantArgs: 0,
		},
		{
			name:     "WithCTE",
			expr:     WithCTE("recent", sq.Select("id").From("archives").Limit(5)),
			wantSQL:  "WITH recent AS (SELECT id FROM archives LIMIT 5)",
			wantArgs: 0,
		},
		{
			name: "WithRecursiveCTE",
			expr: WithRecursiveCTE(
				"tree",
				sq.Select("id").From("jobs").Where(sq.Eq{"id": "root"}),
				sq.Select("j.id").From("jobs j").Join("tree t ON t.id = j.parent_id"),
			),
			wantSQL:  "WITH RECURSIVE tree AS (SELECT id FROM jobs WHERE id = ? UNION SELECT j.id FROM jobs j JOIN tree t ON t.id = j.parent_id)",
			wantArgs: 1,
		},
		{
			name:     "LateralJoin",
			expr:     LateralJoin("lat", sq.Select("x").From("y").Where(sq.Eq{"z": 3})),
			wantSQL:  "LEFT JOIN LATERAL (SELECT x FROM y WHERE z = ?) lat ON TRUE",
			wantArgs: 1,
		},
		{
			name:     "OrderSubquery",
			expr:     OrderSubquery(sq.Select("COUNT(*)").From("clips"), "DESC"),
			wantSQL:  "(SELECT COUNT(*) FROM clips) DESC",
			wantArgs: 0,
		},
		{
			name: "UnnestCTE",
			expr: UnnestCTE("u",
				UnnestColumn{Name: "id", PGType: "uuid[]", Values: []string{"1"}},
				UnnestColumn{Name: "pos", PGType: "int[]", Values: []int{10}},
			),
			wantSQL:  "WITH u(id, pos) AS (SELECT * FROM unnest(?::uuid[], ?::int[]))",
			wantArgs: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotSQL, gotArgs, err := tc.expr.ToSql()
			if err != nil {
				t.Fatalf("ToSql failed: %v", err)
			}
			if gotSQL != tc.wantSQL {
				t.Fatalf("SQL = %q, want %q", gotSQL, tc.wantSQL)
			}
			if len(gotArgs) != tc.wantArgs {
				t.Fatalf("len(args) = %d, want %d", len(gotArgs), tc.wantArgs)
			}
		})
	}
}

func TestSubqueryAndCTEErrors(t *testing.T) {
	boom := errors.New("boom")

	if _, _, err := ExistsExpr(errSqlizer{err: boom}).ToSql(); !errors.Is(err, boom) {
		t.Fatalf("expected wrappedSQL error, got %v", err)
	}
	if _, _, err := WithRecursiveCTE("r", errSqlizer{err: boom}, sq.Select("1")).ToSql(); !errors.Is(err, boom) {
		t.Fatalf("expected recursive base error, got %v", err)
	}
	if _, _, err := WithRecursiveCTE("r", sq.Select("1"), errSqlizer{err: boom}).ToSql(); !errors.Is(err, boom) {
		t.Fatalf("expected recursive step error, got %v", err)
	}
	if _, _, err := UnnestCTE("empty").ToSql(); err == nil || !strings.Contains(err.Error(), "at least one column") {
		t.Fatalf("expected empty unnest error, got %v", err)
	}
}

func TestClauseHelpers(t *testing.T) {
	if got := Returning("id", "created_at"); got != "RETURNING id, created_at" {
		t.Fatalf("Returning = %q", got)
	}

	prefixed := PrefixColumns("a", []string{"id", "title"})
	if len(prefixed) != 2 || prefixed[0] != "a.id" || prefixed[1] != "a.title" {
		t.Fatalf("PrefixColumns = %v", prefixed)
	}

	if got := OnConflictDoNothing("archive_id", "user_id"); got != "ON CONFLICT (archive_id, user_id) DO NOTHING" {
		t.Fatalf("OnConflictDoNothing = %q", got)
	}

	if got := OnConflictDoUpdate([]string{"id"}, "name = EXCLUDED.name", "updated_at = NOW()"); got != "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, updated_at = NOW()" {
		t.Fatalf("OnConflictDoUpdate = %q", got)
	}
}

func TestCollectRows(t *testing.T) {
	type item struct {
		id   int
		name string
	}
	scanFn := func(r Row) (item, error) {
		var it item
		err := r.Scan(&it.id, &it.name)
		return it, err
	}

	q := &fakeQuerier{
		rows: &fakeRows{
			data: [][]any{
				{1, "one"},
				{2, "two"},
			},
		},
	}
	got, err := CollectRows(context.Background(), q, sq.Select("id", "name").From("t"), scanFn)
	if err != nil {
		t.Fatalf("CollectRows failed: %v", err)
	}
	if !q.rows.closed {
		t.Fatal("expected rows.Close to be called")
	}
	if len(got) != 2 || got[0] != (item{1, "one"}) || got[1] != (item{2, "two"}) {
		t.Fatalf("got = %+v", got)
	}

	// Query error
	qErr := errors.New("query failed")
	if _, err := CollectRows(context.Background(), &fakeQuerier{err: qErr}, sq.Select("1"), scanFn); !errors.Is(err, qErr) {
		t.Fatalf("expected query error, got %v", err)
	}

	// Scan error
	sErr := errors.New("scan failed")
	scanRows := &fakeRows{data: [][]any{{1, "one"}}, scanErr: sErr}
	if _, err := CollectRows(context.Background(), &fakeQuerier{rows: scanRows}, sq.Select("1"), scanFn); !errors.Is(err, sErr) {
		t.Fatalf("expected scan error, got %v", err)
	}
	if !scanRows.closed {
		t.Fatal("expected rows.Close on scan error")
	}

	// Rows.Err() error
	rErr := errors.New("rows err")
	iterRows := &fakeRows{data: [][]any{{1, "one"}}, rowsErr: rErr}
	if _, err := CollectRows(context.Background(), &fakeQuerier{rows: iterRows}, sq.Select("1"), scanFn); !errors.Is(err, rErr) {
		t.Fatalf("expected rows.Err(), got %v", err)
	}
	if !iterRows.closed {
		t.Fatal("expected rows.Close on rows.Err")
	}
}

func TestPaginateCalcTotalPagesAndEscapeLike(t *testing.T) {
	page, perPage, offset := Paginate(0, 0, 24, 100)
	if page != 1 || perPage != 24 || offset != 0 {
		t.Fatalf("Paginate defaults = (%d, %d, %d)", page, perPage, offset)
	}
	page, perPage, offset = Paginate(3, 500, 24, 100)
	if page != 3 || perPage != 100 || offset != 200 {
		t.Fatalf("Paginate clamp = (%d, %d, %d)", page, perPage, offset)
	}
	page, perPage, offset = Paginate(2, 10, 24, 100)
	if page != 2 || perPage != 10 || offset != 10 {
		t.Fatalf("Paginate normal = (%d, %d, %d)", page, perPage, offset)
	}

	if got := CalcTotalPages(0, 10); got != 0 {
		t.Fatalf("CalcTotalPages(0, 10) = %d, want 0", got)
	}
	if got := CalcTotalPages(10, 0); got != 0 {
		t.Fatalf("CalcTotalPages(10, 0) = %d, want 0", got)
	}
	if got := CalcTotalPages(20, 10); got != 2 {
		t.Fatalf("CalcTotalPages(20, 10) = %d, want 2", got)
	}
	if got := CalcTotalPages(21, 10); got != 3 {
		t.Fatalf("CalcTotalPages(21, 10) = %d, want 3", got)
	}

	if got := EscapeLike(`a\b%c_d`); got != `a\\b\%c\_d` {
		t.Fatalf("EscapeLike = %q", got)
	}
	if got := EscapeLike("plain"); got != "plain" {
		t.Fatalf("EscapeLike plain = %q", got)
	}
}
