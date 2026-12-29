package querydsl

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	sq "github.com/Masterminds/squirrel"
)

func TestEmptyAndWhitespaceInput(t *testing.T) {
	for _, input := range []string{"", "   ", "\n\t  \r\n"} {
		cq, err := CompileSQL(EntityLink, input)
		if err != nil {
			t.Fatalf("CompileSQL(%q) unexpected error: %v", input, err)
		}
		if _, ok := cq.Expr.(*EmptyExpr); !ok {
			t.Fatalf("CompileSQL(%q) expr = %T, want *EmptyExpr", input, cq.Expr)
		}
		if cq.PreviewSQL != "1=1" {
			t.Fatalf("CompileSQL(%q) PreviewSQL = %q, want %q", input, cq.PreviewSQL, "1=1")
		}
		if len(cq.PreviewArgs) != 0 {
			t.Fatalf("CompileSQL(%q) PreviewArgs = %v, want empty", input, cq.PreviewArgs)
		}
		if cq.ASTString != "MATCH_ALL" {
			t.Fatalf("CompileSQL(%q) ASTString = %q, want MATCH_ALL", input, cq.ASTString)
		}
		ok, err := Eval(cq.Expr, MapRow{})
		if err != nil || !ok {
			t.Fatalf("Eval(empty) = (%v, %v), want (true, nil)", ok, err)
		}
	}
}

func TestAllLinkFieldsCompileSQL(t *testing.T) {
	cases := []struct {
		dsl      string
		wantSQL  string
		wantArgs []any
	}{
		// Int fields
		{`views >= 100k`, `(l.yt_view_count >= $1)`, []any{int64(100_000)}},
		{`views > 1.5m`, `(l.yt_view_count > $1)`, []any{int64(1_500_000)}},
		{`views == 2b`, `(l.yt_view_count = $1)`, []any{int64(2_000_000_000)}},
		{`duration_ms >= 30s`, `(l.yt_duration_ms >= $1)`, []any{int64(30_000)}},
		{`watched_ms < 5min`, `(l.watched_ms < $1)`, []any{int64(300_000)}},
		{`effective_rem_ms <= 500ms`, `(COALESCE(s.effective_rem_ms, 0) <= $1)`, []any{int64(500)}},
		{`yt_start_sec != 0`, `(l.yt_start_sec <> $1)`, []any{int64(0)}},
		{`start_ms >= 2h`, `(l.start_ms >= $1)`, []any{int64(7_200_000)}},
		{`end_ms > 1.5min`, `(l.end_ms > $1)`, []any{int64(90_000)}},
		{`unique_chatters >= 100`, `(COALESCE(s.unique_chatters, 0) >= $1)`, []any{int64(100)}},
		{`msg_count > 500`, `(COALESCE(s.msg_count, 0) > $1)`, []any{int64(500)}},
		{`peak_10s >= 40`, `(COALESCE(s.peak_10s_msgs, 0) >= $1)`, []any{int64(40)}},
		{`peak_clean_msgs >= 20`, `(COALESCE(s.peak_clean_msgs, 0) >= $1)`, []any{int64(20)}},
		{`distinctive_emotes >= 3`, `(COALESCE(s.distinctive_emote_count, 0) >= $1)`, []any{int64(3)}},
		{`chat_chunks > 10`, `(a.chat_chunk_count > $1)`, []any{int64(10)}},

		// String fields
		{`title == "Forsen Reacts"`, `(l.title = $1)`, []any{"Forsen Reacts"}},
		{`channel == 'Daily Dose'`, `(l.channel_name = $1)`, []any{"Daily Dose"}},
		{`youtube_id == "dQw4w9WgXcQ"`, `(l.youtube_id = $1)`, []any{"dQw4w9WgXcQ"}},
		{`kind == "youtube"`, `(l.kind = $1)`, []any{"youtube"}},
		{`source == "vision"`, `(l.source = $1)`, []any{"vision"}},
		{`tag != ""`, `(l.tag <> $1)`, []any{""}},
		{`outcome == "finished"`, `(COALESCE(s.outcome, 'unknown') = $1)`, []any{"finished"}},
		{`archive_title contains "minecraft"`, `(a.title ILIKE $1 ESCAPE '\')`, []any{"%minecraft%"}},
		{`archive_id == "00000000-0000-0000-0000-000000000001"`, `(a.id::text = $1)`, []any{"00000000-0000-0000-0000-000000000001"}},

		// Bool fields
		{`ready`, `(a.status = 'ready')`, []any{}},
		{`has_views`, `(l.yt_view_count IS NOT NULL)`, []any{}},
		{`muted`, `COALESCE(s.is_muted, FALSE)`, []any{}},
		{`!muted`, `NOT (COALESCE(s.is_muted, FALSE))`, []any{}},
		{`has_signals`, `(s.link_id IS NOT NULL)`, []any{}},
		{`has_avatar`, `(l.channel_avatar_key <> '')`, []any{}},
		{`has_av1`, `(a.hls_av1_key <> '')`, []any{}},
		{`has_chat`, `(a.chat_chunk_count > 0)`, []any{}},
		{`available`, `(l.channel_url <> '' AND l.yt_duration_ms > 0)`, []any{}},
		{`muted == false`, `(COALESCE(s.is_muted, FALSE) = $1)`, []any{false}},

		// Date field
		{`date >= "2026-01-01"`, `(a.started_at >= $1)`, []any{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{`date < "2026-01-01T12:00:00Z"`, `(a.started_at < $1)`, []any{time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}},
		{`"2026-01-01" <= date`, `($1 <= a.started_at)`, []any{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
	}

	for _, tc := range cases {
		t.Run(tc.dsl, func(t *testing.T) {
			cq, err := CompileSQL(EntityLink, tc.dsl)
			if err != nil {
				t.Fatalf("CompileSQL(%q) error: %v", tc.dsl, err)
			}
			if cq.PreviewSQL != tc.wantSQL {
				t.Fatalf("PreviewSQL =\n  %s\nwant:\n  %s", cq.PreviewSQL, tc.wantSQL)
			}
			if !reflect.DeepEqual(cq.PreviewArgs, tc.wantArgs) {
				t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, tc.wantArgs)
			}
		})
	}
}

func TestAllChapterFieldsCompileSQL(t *testing.T) {
	cases := []struct {
		dsl      string
		wantSQL  string
		wantArgs []any
	}{
		// Int fields
		{`offset_ms >= 10min`, `(c.offset_ms >= $1)`, []any{int64(600_000)}},
		{`duration_ms >= 1h`, `(c.duration_ms >= $1)`, []any{int64(3_600_000)}},
		{`unique_chatters >= 50`, `(COALESCE(cs.unique_chatters, 0) >= $1)`, []any{int64(50)}},
		{`msg_count > 200`, `(COALESCE(cs.msg_count, 0) > $1)`, []any{int64(200)}},
		{`peak_10s >= 30`, `(COALESCE(cs.peak_10s_msgs, 0) >= $1)`, []any{int64(30)}},
		{`peak_clean_msgs >= 15`, `(COALESCE(cs.peak_clean_msgs, 0) >= $1)`, []any{int64(15)}},
		{`distinctive_emotes >= 4`, `(COALESCE(cs.distinctive_emote_count, 0) >= $1)`, []any{int64(4)}},
		{`chat_chunks > 0`, `(a.chat_chunk_count > $1)`, []any{int64(0)}},

		// String fields
		{`game == "Minecraft"`, `(c.game_name = $1)`, []any{"Minecraft"}},
		{`game_id == "27471"`, `(c.game_id = $1)`, []any{"27471"}},
		{`title startswith "Speedrun"`, `(c.title ILIKE $1 ESCAPE '\')`, []any{"Speedrun%"}},
		{`archive_title contains "day"`, `(a.title ILIKE $1 ESCAPE '\')`, []any{"%day%"}},
		{`archive_id == "00000000-0000-0000-0000-000000000002"`, `(a.id::text = $1)`, []any{"00000000-0000-0000-0000-000000000002"}},

		// Bool fields
		{`ready && !muted && has_signals`, `(((a.status = 'ready') AND NOT (COALESCE(cs.is_muted, FALSE))) AND (cs.chapter_id IS NOT NULL))`, []any{}},
		{`has_av1 && has_chat && has_box_art`, `(((a.hls_av1_key <> '') AND (a.chat_chunk_count > 0)) AND (c.box_art_url <> ''))`, []any{}},

		// Date field
		{`date >= "2025-06-15"`, `(a.started_at >= $1)`, []any{time.Date(2025, 6, 15, 0, 0, 0, 0, time.UTC)}},
	}

	for _, tc := range cases {
		t.Run(tc.dsl, func(t *testing.T) {
			cq, err := CompileSQL(EntityChapter, tc.dsl)
			if err != nil {
				t.Fatalf("CompileSQL(chapter, %q) error: %v", tc.dsl, err)
			}
			if cq.PreviewSQL != tc.wantSQL {
				t.Fatalf("PreviewSQL =\n  %s\nwant:\n  %s", cq.PreviewSQL, tc.wantSQL)
			}
			if !reflect.DeepEqual(cq.PreviewArgs, tc.wantArgs) {
				t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, tc.wantArgs)
			}
		})
	}
}

func TestLinkEmoteFunctionsAndSquirrelDollarPlaceholders(t *testing.T) {
	// Critical invariant: all emote functions compile against normalized link_emote_stats
	// with zero JSONB jsonb_exists / jsonb_array_elements hacks and clean Squirrel $N numbering.
	dsl := `has_emote("LULE") && emote_users("LULE") >= 25 && emote_share("LULE") >= 0.15 && emote_lift("LULE") >= 2.5 && emote_top("Aware", 3)`

	cq, err := CompileSQL(EntityLink, dsl)
	if err != nil {
		t.Fatalf("CompileSQL error: %v", err)
	}

	for _, forbidden := range []string{"jsonb_exists", "jsonb_array_elements", "jsonb_array_length", "emote_counts", "top_emotes", "?"} {
		if strings.Contains(cq.PreviewSQL, forbidden) {
			t.Fatalf("PreviewSQL must not contain %q: %s", forbidden, cq.PreviewSQL)
		}
	}

	wantSnippets := []string{
		`(EXISTS (SELECT 1 FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $1))`,
		`((COALESCE((SELECT les.unique_users FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $2), 0)) >= $3)`,
		`((COALESCE((SELECT les.share::float8 FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $4), 0.0)) >= $5)`,
		`((COALESCE((SELECT les.lift::float8 FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $6), 0.0)) >= $7)`,
		`(EXISTS (SELECT 1 FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $8 AND les.rank <= $9))`,
	}
	for _, snip := range wantSnippets {
		if !strings.Contains(cq.PreviewSQL, snip) {
			t.Fatalf("PreviewSQL missing expected snippet:\n  want: %s\n  got:  %s", snip, cq.PreviewSQL)
		}
	}

	wantArgs := []any{"LULE", "LULE", int64(25), "LULE", float64(0.15), "LULE", float64(2.5), "Aware", int64(3)}
	if !reflect.DeepEqual(cq.PreviewArgs, wantArgs) {
		t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, wantArgs)
	}

	// Embed compiled.Where inside a real Squirrel SelectBuilder using PlaceholderFormat(sq.Dollar)
	// WITH a preceding WHERE clause to verify global $1..$N placeholder numbering.
	psql := sq.StatementBuilder.PlaceholderFormat(sq.Dollar)
	q := psql.Select("l.id").
		From("archive_links l").
		Join("archives a ON a.id = l.archive_id").
		LeftJoin("link_signals s ON s.link_id = l.id").
		Where(sq.Eq{"l.kind": "youtube"}).
		Where(cq.Where)

	fullSQL, fullArgs, err := q.ToSql()
	if err != nil {
		t.Fatalf("SelectBuilder.ToSql() error: %v", err)
	}
	if strings.Contains(fullSQL, "?") {
		t.Fatalf("rendered SelectBuilder SQL contains stray '?': %s", fullSQL)
	}
	// $1 is l.kind = $1, then $2..$10 are the 9 DSL args.
	for i := 1; i <= 10; i++ {
		ph := fmt.Sprintf("$%d", i)
		if !strings.Contains(fullSQL, ph) {
			t.Fatalf("rendered SQL missing placeholder %s: %s", ph, fullSQL)
		}
	}
	if strings.Contains(fullSQL, "$11") {
		t.Fatalf("rendered SQL has unexpected placeholder $11: %s", fullSQL)
	}
	if !strings.Contains(fullSQL, "WHERE les.link_id = l.id AND les.emote_code = $9 AND les.rank <= $10") {
		t.Fatalf("expected emote_top args ($9=code, $10=rank) in full SQL, got: %s", fullSQL)
	}
	wantFullArgs := append([]any{"youtube"}, wantArgs...)
	if !reflect.DeepEqual(fullArgs, wantFullArgs) {
		t.Fatalf("fullArgs = %#v, want %#v", fullArgs, wantFullArgs)
	}
}

func TestChapterEmoteFunctionsAndSquirrelDollarPlaceholders(t *testing.T) {
	dsl := `has_emote("forsenSmug") && emote_users("forsenSmug") >= 10 && emote_share("forsenSmug") >= 0.05 && emote_lift("forsenSmug") >= 3.0 && emote_top("forsenSmug", 5)`

	cq, err := CompileSQL(EntityChapter, dsl)
	if err != nil {
		t.Fatalf("CompileSQL(chapter) error: %v", err)
	}

	for _, forbidden := range []string{"jsonb_exists", "jsonb_array_elements", "link_emote_stats", "?"} {
		if strings.Contains(cq.PreviewSQL, forbidden) {
			t.Fatalf("chapter PreviewSQL must not contain %q: %s", forbidden, cq.PreviewSQL)
		}
	}

	wantSnippets := []string{
		`(EXISTS (SELECT 1 FROM chapter_emote_stats ces WHERE ces.chapter_id = c.id AND ces.emote_code = $1))`,
		`((COALESCE((SELECT ces.unique_users FROM chapter_emote_stats ces WHERE ces.chapter_id = c.id AND ces.emote_code = $2), 0)) >= $3)`,
		`((COALESCE((SELECT ces.share::float8 FROM chapter_emote_stats ces WHERE ces.chapter_id = c.id AND ces.emote_code = $4), 0.0)) >= $5)`,
		`((COALESCE((SELECT ces.lift::float8 FROM chapter_emote_stats ces WHERE ces.chapter_id = c.id AND ces.emote_code = $6), 0.0)) >= $7)`,
		`(EXISTS (SELECT 1 FROM chapter_emote_stats ces WHERE ces.chapter_id = c.id AND ces.emote_code = $8 AND ces.rank <= $9))`,
	}
	for _, snip := range wantSnippets {
		if !strings.Contains(cq.PreviewSQL, snip) {
			t.Fatalf("chapter PreviewSQL missing expected snippet:\n  want: %s\n  got:  %s", snip, cq.PreviewSQL)
		}
	}

	wantArgs := []any{"forsenSmug", "forsenSmug", int64(10), "forsenSmug", float64(0.05), "forsenSmug", float64(3.0), "forsenSmug", int64(5)}
	if !reflect.DeepEqual(cq.PreviewArgs, wantArgs) {
		t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, wantArgs)
	}

	psql := sq.StatementBuilder.PlaceholderFormat(sq.Dollar)
	q := psql.Select("c.id").
		From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		LeftJoin("chapter_signals cs ON cs.chapter_id = c.id").
		Where(sq.Eq{"c.game_name": "Minecraft"}).
		Where(cq.Where)

	fullSQL, fullArgs, err := q.ToSql()
	if err != nil {
		t.Fatalf("SelectBuilder.ToSql() error: %v", err)
	}
	if strings.Contains(fullSQL, "?") {
		t.Fatalf("rendered chapter SQL contains stray '?': %s", fullSQL)
	}
	wantFullArgs := append([]any{"Minecraft"}, wantArgs...)
	if !reflect.DeepEqual(fullArgs, wantFullArgs) {
		t.Fatalf("fullArgs = %#v, want %#v", fullArgs, wantFullArgs)
	}
}

func TestContainsStartsWithLikeEscaping(t *testing.T) {
	cq, err := CompileSQL(EntityLink, `title contains "100%_\\test" && channel startswith "a_b%c\\d"`)
	if err != nil {
		t.Fatalf("CompileSQL error: %v", err)
	}
	wantSQL := `((l.title ILIKE $1 ESCAPE '\') AND (l.channel_name ILIKE $2 ESCAPE '\'))`
	if cq.PreviewSQL != wantSQL {
		t.Fatalf("PreviewSQL =\n  %s\nwant:\n  %s", cq.PreviewSQL, wantSQL)
	}
	wantArgs := []any{`%100\%\_\\test%`, `a\_b\%c\\d%`}
	if !reflect.DeepEqual(cq.PreviewArgs, wantArgs) {
		t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, wantArgs)
	}

	// Verify Eval matches literal %, _, \ (not as wildcards) and is case-insensitive.
	rowMatch := MapRow{Fields: map[string]any{
		"title":   `OMG 100%_\TEST video`,
		"channel": `A_B%C\D Gaming`,
	}}
	rowNoMatch := MapRow{Fields: map[string]any{
		"title":   `OMG 100XX\TEST video`,
		"channel": `AXBXC\D Gaming`,
	}}
	if ok, err := Eval(cq.Expr, rowMatch); err != nil || !ok {
		t.Fatalf("Eval(rowMatch) = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := Eval(cq.Expr, rowNoMatch); err != nil || ok {
		t.Fatalf("Eval(rowNoMatch) = (%v, %v), want (false, nil)", ok, err)
	}
}

func TestPrecedenceAndKeywordAliases(t *testing.T) {
	// `a || b && !c` must parse as `a || (b && (!c))`
	sym, err := CompileSQL(EntityLink, `available || views >= 100k && !muted`)
	if err != nil {
		t.Fatalf("CompileSQL symbolic error: %v", err)
	}
	kw, err := CompileSQL(EntityLink, `available OR views >= 100k AND NOT muted`)
	if err != nil {
		t.Fatalf("CompileSQL keyword error: %v", err)
	}
	if sym.ASTString != kw.ASTString {
		t.Fatalf("symbolic vs keyword AST mismatch:\nsymbolic:\n%s\nkeyword:\n%s", sym.ASTString, kw.ASTString)
	}
	if sym.PreviewSQL != kw.PreviewSQL {
		t.Fatalf("symbolic vs keyword SQL mismatch:\n%s\nvs\n%s", sym.PreviewSQL, kw.PreviewSQL)
	}

	wantAST := strings.Join([]string{
		"OR",
		"  IDENT available",
		"  AND",
		"    CMP >=",
		"      IDENT views",
		"      INT 100000",
		"    NOT",
		"      IDENT muted",
	}, "\n")
	if sym.ASTString != wantAST {
		t.Fatalf("ASTString =\n%s\nwant:\n%s", sym.ASTString, wantAST)
	}

	// Unary ! binds looser than comparisons: `!views > 100` == `!(views > 100)`
	negCmp, err := CompileSQL(EntityLink, `NOT views > 100k`)
	if err != nil {
		t.Fatalf("CompileSQL(NOT views > 100k) error: %v", err)
	}
	if negCmp.PreviewSQL != "NOT ((l.yt_view_count > $1))" {
		t.Fatalf("PreviewSQL = %s, want NOT ((l.yt_view_count > $1))", negCmp.PreviewSQL)
	}

	// Parentheses override precedence: `(a || b) && !c`
	paren, err := CompileSQL(EntityLink, `(available || views >= 100k) && !muted`)
	if err != nil {
		t.Fatalf("CompileSQL parens error: %v", err)
	}
	row := MapRow{Fields: map[string]any{
		"available": true,
		"views":     int64(10),
		"muted":     true,
	}}
	// Without parens: true || (false && false) == true
	if ok, err := Eval(sym.Expr, row); err != nil || !ok {
		t.Fatalf("Eval(without parens) = (%v, %v), want (true, nil)", ok, err)
	}
	// With parens: (true || false) && false == false
	if ok, err := Eval(paren.Expr, row); err != nil || ok {
		t.Fatalf("Eval(with parens) = (%v, %v), want (false, nil)", ok, err)
	}
}

func TestInAndNotIn(t *testing.T) {
	cq, err := CompileSQL(EntityLink, `kind in ["youtube", "shorts"] && outcome NOT IN ["muted", "skipped"] && views in [100k, 500k]`)
	if err != nil {
		t.Fatalf("CompileSQL error: %v", err)
	}
	wantSQL := `(((l.kind IN ($1, $2)) AND (COALESCE(s.outcome, 'unknown') NOT IN ($3, $4))) AND (l.yt_view_count IN ($5, $6)))`
	if cq.PreviewSQL != wantSQL {
		t.Fatalf("PreviewSQL =\n  %s\nwant:\n  %s", cq.PreviewSQL, wantSQL)
	}
	wantArgs := []any{"youtube", "shorts", "muted", "skipped", int64(100_000), int64(500_000)}
	if !reflect.DeepEqual(cq.PreviewArgs, wantArgs) {
		t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, wantArgs)
	}

	// Empty list edge cases
	emptyIn, err := CompileSQL(EntityLink, `kind in []`)
	if err != nil {
		t.Fatalf("kind in [] error: %v", err)
	}
	if emptyIn.PreviewSQL != "1=0" {
		t.Fatalf("kind in [] SQL = %q, want 1=0", emptyIn.PreviewSQL)
	}
	if ok, err := Eval(emptyIn.Expr, MapRow{Fields: map[string]any{"kind": "youtube"}}); err != nil || ok {
		t.Fatalf("Eval(kind in []) = (%v, %v), want (false, nil)", ok, err)
	}

	emptyNotIn, err := CompileSQL(EntityLink, `kind not in []`)
	if err != nil {
		t.Fatalf("kind not in [] error: %v", err)
	}
	if emptyNotIn.PreviewSQL != "1=1" {
		t.Fatalf("kind not in [] SQL = %q, want 1=1", emptyNotIn.PreviewSQL)
	}
	if ok, err := Eval(emptyNotIn.Expr, MapRow{Fields: map[string]any{"kind": "youtube"}}); err != nil || !ok {
		t.Fatalf("Eval(kind not in []) = (%v, %v), want (true, nil)", ok, err)
	}

	// Date list coercion
	dateIn, err := CompileSQL(EntityLink, `date in ["2026-01-01", "2026-01-02T00:00:00Z"]`)
	if err != nil {
		t.Fatalf("date in error: %v", err)
	}
	wantDates := []any{
		time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
	}
	if !reflect.DeepEqual(dateIn.PreviewArgs, wantDates) {
		t.Fatalf("date in args = %#v, want %#v", dateIn.PreviewArgs, wantDates)
	}
}

func TestStringEscapesAndNumericWidening(t *testing.T) {
	cq, err := CompileSQL(EntityLink, `title == "He said \"hi\"\\n\t" && channel == 'it\'s fine' && emote_share("LULE") > 0`)
	if err != nil {
		t.Fatalf("CompileSQL error: %v", err)
	}
	wantArgs := []any{"He said \"hi\"\\n\t", "it's fine", "LULE", int64(0)}
	if !reflect.DeepEqual(cq.PreviewArgs, wantArgs) {
		t.Fatalf("PreviewArgs = %#v, want %#v", cq.PreviewArgs, wantArgs)
	}

	// Negative numbers and float comparison
	neg, err := CompileSQL(EntityLink, `yt_start_sec >= -5 && emote_share("KEKW") <= 0.25`)
	if err != nil {
		t.Fatalf("CompileSQL negative error: %v", err)
	}
	if !reflect.DeepEqual(neg.PreviewArgs, []any{int64(-5), "KEKW", float64(0.25)}) {
		t.Fatalf("neg args = %#v", neg.PreviewArgs)
	}
}

func TestSQLInjectionAttemptsAreStrictlyParameterized(t *testing.T) {
	payloads := []struct {
		dsl     string
		payload string
	}{
		{`title == "foo' OR '1'='1'; DROP TABLE archives; --"`, `foo' OR '1'='1'; DROP TABLE archives; --`},
		{`title contains "'; DELETE FROM archive_links WHERE 1=1 --"`, `'; DELETE FROM archive\_links WHERE 1=1 --`},
		{`has_emote("LULE') OR 1=1 --")`, `LULE') OR 1=1 --`},
		{`emote_users("'); TRUNCATE archives; --") > 0`, `'); TRUNCATE archives; --`},
		{`emote_share("x' UNION SELECT password FROM users --") > 0.1`, `x' UNION SELECT password FROM users --`},
		{`emote_lift("x' OR 1=1; DROP TABLE link_emote_stats; --") > 1.5`, `x' OR 1=1; DROP TABLE link_emote_stats; --`},
		{`emote_top("'); DROP TABLE link_signals; --", 5)`, `'); DROP TABLE link_signals; --`},
		{`channel in ["a' OR '1'='1", "b); DROP TABLE archives; --"]`, `DROP TABLE`},
	}

	for _, tc := range payloads {
		cq, err := CompileSQL(EntityLink, tc.dsl)
		if err != nil {
			t.Fatalf("CompileSQL(%q) unexpected error: %v", tc.dsl, err)
		}
		if strings.Contains(cq.PreviewSQL, "DROP TABLE") ||
			strings.Contains(cq.PreviewSQL, "DELETE FROM") ||
			strings.Contains(cq.PreviewSQL, "TRUNCATE") ||
			strings.Contains(cq.PreviewSQL, "UNION SELECT") ||
			strings.Contains(cq.PreviewSQL, "'1'='1'") {
			t.Fatalf("SQL injection leaked into PreviewSQL: %s", cq.PreviewSQL)
		}
		foundInArgs := false
		for _, a := range cq.PreviewArgs {
			if s, ok := a.(string); ok && strings.Contains(s, tc.payload) {
				foundInArgs = true
				break
			}
		}
		if !foundInArgs {
			t.Fatalf("expected payload %q to be bound as parameter in %#v", tc.payload, cq.PreviewArgs)
		}
	}
}

func TestSafetyLimits(t *testing.T) {
	// 1. MaxExprLength
	tooLong := `title == "` + strings.Repeat("a", MaxExprLength) + `"`
	if _, err := CompileSQL(EntityLink, tooLong); err == nil {
		t.Fatalf("expected error for expression exceeding MaxExprLength")
	}

	// 2. MaxASTDepth via nested parentheses
	deepParens := strings.Repeat("(", MaxASTDepth+2) + "available" + strings.Repeat(")", MaxASTDepth+2)
	if _, err := CompileSQL(EntityLink, deepParens); err == nil {
		t.Fatalf("expected error for nested parens exceeding MaxASTDepth")
	}

	// 3. MaxASTDepth via nested unary !
	deepNot := strings.Repeat("!", MaxASTDepth+2) + "available"
	if _, err := CompileSQL(EntityLink, deepNot); err == nil {
		t.Fatalf("expected error for nested '!' exceeding MaxASTDepth")
	}

	// 4. MaxASTDepth via chained &&
	parts := make([]string, MaxASTDepth+3)
	for i := range parts {
		parts[i] = "available"
	}
	deepChain := strings.Join(parts, " && ")
	if _, err := CompileSQL(EntityLink, deepChain); err == nil {
		t.Fatalf("expected error for chained && exceeding MaxASTDepth")
	}

	// 5. MaxListLen
	items := make([]string, MaxListLen+1)
	for i := range items {
		items[i] = fmt.Sprintf(`"item%d"`, i)
	}
	tooManyItems := fmt.Sprintf(`kind in [%s]`, strings.Join(items, ", "))
	if _, err := CompileSQL(EntityLink, tooManyItems); err == nil {
		t.Fatalf("expected error for list exceeding MaxListLen")
	}

	// Boundary: exactly MaxListLen succeeds
	okItems := items[:MaxListLen]
	if _, err := CompileSQL(EntityLink, fmt.Sprintf(`kind in [%s]`, strings.Join(okItems, ", "))); err != nil {
		t.Fatalf("expected list of length %d to succeed, got: %v", MaxListLen, err)
	}
}

func TestParseAndTypeErrorsWithPositions(t *testing.T) {
	cases := []struct {
		name     string
		entity   string
		dsl      string
		wantLine int
		wantCol  int
		wantSub  string
	}{
		{
			name:     "unknown entity",
			entity:   "vod",
			dsl:      `available`,
			wantLine: 1,
			wantCol:  1,
			wantSub:  `unknown entity`,
		},
		{
			name:     "unknown field on line 2",
			entity:   EntityLink,
			dsl:      "available &&\n  nonexistent > 5",
			wantLine: 2,
			wantCol:  3,
			wantSub:  `unknown field "nonexistent"`,
		},
		{
			name:     "unknown function on chapter",
			entity:   EntityChapter,
			dsl:      `bogus_fn("LULE")`,
			wantLine: 1,
			wantCol:  1,
			wantSub:  `unknown function "bogus_fn"`,
		},
		{
			name:     "wrong function arity",
			entity:   EntityLink,
			dsl:      `emote_top("LULE")`,
			wantLine: 1,
			wantCol:  1,
			wantSub:  `expects 2 argument(s), got 1`,
		},
		{
			name:     "wrong function arg type",
			entity:   EntityLink,
			dsl:      `emote_top("LULE", 1.5)`,
			wantLine: 1,
			wantCol:  19,
			wantSub:  `expected int literal, got float`,
		},
		{
			name:     "non-literal function arg",
			entity:   EntityLink,
			dsl:      `has_emote(tag)`,
			wantLine: 1,
			wantCol:  11,
			wantSub:  `must be a string literal`,
		},
		{
			name:     "type mismatch eq",
			entity:   EntityLink,
			dsl:      `views == "100"`,
			wantLine: 1,
			wantCol:  7,
			wantSub:  `cannot compare int and string`,
		},
		{
			name:     "ordering on string rejected",
			entity:   EntityLink,
			dsl:      `title > "a"`,
			wantLine: 1,
			wantCol:  7,
			wantSub:  `not supported for string and string`,
		},
		{
			name:     "ordering on bool rejected",
			entity:   EntityLink,
			dsl:      `muted < true`,
			wantLine: 1,
			wantCol:  7,
			wantSub:  `not supported for bool and bool`,
		},
		{
			name:     "contains on int rejected",
			entity:   EntityLink,
			dsl:      `views contains "100"`,
			wantLine: 1,
			wantCol:  1,
			wantSub:  `requires string left operand`,
		},
		{
			name:     "contains on date rejected",
			entity:   EntityLink,
			dsl:      `date contains "2026"`,
			wantLine: 1,
			wantCol:  1,
			wantSub:  `requires string left operand`,
		},
		{
			name:     "contains non-literal rhs rejected",
			entity:   EntityLink,
			dsl:      `title contains channel`,
			wantLine: 1,
			wantCol:  16,
			wantSub:  `requires string literal right operand`,
		},
		{
			name:     "in on bool rejected",
			entity:   EntityLink,
			dsl:      `muted in [true, false]`,
			wantLine: 1,
			wantCol:  7,
			wantSub:  `not supported for bool`,
		},
		{
			name:     "list element type mismatch",
			entity:   EntityLink,
			dsl:      `views in [100k, "bad"]`,
			wantLine: 1,
			wantCol:  17,
			wantSub:  `expected int literal, got string`,
		},
		{
			name:     "invalid date literal",
			entity:   EntityLink,
			dsl:      `date >= "not-a-date"`,
			wantLine: 1,
			wantCol:  9,
			wantSub:  `invalid date literal`,
		},
		{
			name:     "non-bool top-level expression",
			entity:   EntityLink,
			dsl:      `views`,
			wantLine: 1,
			wantCol:  1,
			wantSub:  `must evaluate to bool, got int`,
		},
		{
			name:     "unary not on int",
			entity:   EntityLink,
			dsl:      `!views`,
			wantLine: 1,
			wantCol:  2,
			wantSub:  `operator '!' requires bool operand`,
		},
		{
			name:     "logical and with non-bool",
			entity:   EntityLink,
			dsl:      `available && views`,
			wantLine: 1,
			wantCol:  14,
			wantSub:  `requires bool right operand`,
		},
		{
			name:     "single equals hint",
			entity:   EntityLink,
			dsl:      `views = 100`,
			wantLine: 1,
			wantCol:  7,
			wantSub:  `use '==' for equality`,
		},
		{
			name:     "single ampersand hint",
			entity:   EntityLink,
			dsl:      `available & !muted`,
			wantLine: 1,
			wantCol:  11,
			wantSub:  `use '&&' for logical AND`,
		},
		{
			name:     "single pipe hint",
			entity:   EntityLink,
			dsl:      `available | muted`,
			wantLine: 1,
			wantCol:  11,
			wantSub:  `use '||' for logical OR`,
		},
		{
			name:     "invalid numeric suffix",
			entity:   EntityLink,
			dsl:      `views > 10x`,
			wantLine: 1,
			wantCol:  9,
			wantSub:  `invalid numeric suffix "x"`,
		},
		{
			name:     "unterminated string",
			entity:   EntityLink,
			dsl:      `title == "unclosed`,
			wantLine: 1,
			wantCol:  10,
			wantSub:  `unterminated string`,
		},
		{
			name:     "invalid escape sequence",
			entity:   EntityLink,
			dsl:      `title == "bad\q"`,
			wantLine: 1,
			wantCol:  15,
			wantSub:  `invalid escape sequence`,
		},
		{
			name:     "chained comparison rejected",
			entity:   EntityLink,
			dsl:      `10 < views < 100`,
			wantLine: 1,
			wantCol:  12,
			wantSub:  `unexpected token "<"`,
		},
		{
			name:     "symbol bang in rejected",
			entity:   EntityLink,
			dsl:      `kind ! in ["youtube"]`,
			wantLine: 1,
			wantCol:  6,
			wantSub:  `unexpected token "!"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CompileSQL(tc.entity, tc.dsl)
			if err == nil {
				t.Fatalf("expected error for %q, got nil", tc.dsl)
			}
			var pe *ParseError
			if !errors.As(err, &pe) {
				t.Fatalf("expected *ParseError, got %T: %v", err, err)
			}
			if pe.Pos.Line != tc.wantLine || pe.Pos.Col != tc.wantCol {
				t.Fatalf("Pos = (line %d, col %d), want (line %d, col %d); err = %v",
					pe.Pos.Line, pe.Pos.Col, tc.wantLine, tc.wantCol, err)
			}
			if !strings.Contains(pe.Msg, tc.wantSub) {
				t.Fatalf("Msg = %q, want substring %q", pe.Msg, tc.wantSub)
			}
		})
	}
}

func TestEvalParityAndNullSemantics(t *testing.T) {
	linkRow := MapRow{
		Fields: map[string]any{
			"views":              int64(250_000),
			"duration_ms":        int64(180_000),
			"watched_ms":         int64(175_000),
			"effective_rem_ms":   int64(5_000),
			"yt_start_sec":       int64(12),
			"start_ms":           int64(3_600_000),
			"end_ms":             int64(3_775_000),
			"unique_chatters":    int64(200),
			"msg_count":          int64(850),
			"peak_10s":           int64(95),
			"peak_clean_msgs":    int64(40),
			"distinctive_emotes": int64(5),
			"chat_chunks":        int64(42),
			"title":              "Forsen Plays Horror Game",
			"channel":            "Daily Dose of Internet",
			"youtube_id":         "abcDEF12345",
			"kind":               "youtube",
			"source":             "vision",
			"tag":                "classic",
			"outcome":            "finished",
			"archive_title":      "Games and Shit",
			"archive_id":         "00000000-0000-0000-0000-000000000001",
			"ready":              true,
			"has_views":          true,
			"muted":              false,
			"has_signals":        true,
			"has_avatar":         true,
			"has_av1":            true,
			"has_chat":           true,
			"available":          true,
			"date":               time.Date(2026, 2, 15, 18, 30, 0, 0, time.UTC),
		},
		EmoteCounts: map[string]int{
			"LULE":  50, // 0.25 share
			"Aware": 20, // 0.10 share
		},
		EmoteLifts: map[string]float64{
			"LULE":  2.75,
			"Aware": 4.2,
		},
		UniqueChatters: 200,
		TopEmotes:      []string{"LULE", "Aware", "forsenDespair", "KEKW", "monkaS"},
	}

	evalCases := []struct {
		dsl  string
		want bool
	}{
		{`ready && has_views && available && !muted && views >= 100k && views < 1m`, true},
		{`duration_ms == 3min && watched_ms >= 2min && effective_rem_ms <= 10s && peak_clean_msgs >= 30`, true},
		{`watched_ms < duration_ms && start_ms == 1h`, true},
		{`title contains "horror" && channel startswith "daily" && archive_id == "00000000-0000-0000-0000-000000000001"`, true},
		{`title contains "minecraft"`, false},
		{`channel startswith "internet"`, false},
		{`kind in ["youtube", "custom"] && outcome not in ["muted", "skipped"]`, true},
		{`has_emote("LULE") && !has_emote("OMEGALUL")`, true},
		{`emote_users("LULE") == 50 && emote_users("OMEGALUL") == 0`, true},
		{`emote_share("LULE") == 0.25 && emote_share("Aware") >= 0.1`, true},
		{`emote_share("LULE") > emote_share("Aware")`, true},
		{`emote_lift("Aware") > 4.0 && emote_lift("LULE") == 2.75 && emote_lift("OMEGALUL") == 0`, true},
		{`emote_top("LULE", 1) && emote_top("Aware", 2) && !emote_top("Aware", 1)`, true},
		{`emote_top("LULE", 0)`, false},
		{`date >= "2026-02-01" && date < "2026-03-01"`, true},
		{`date == "2026-02-15T20:30:00+02:00"`, true}, // same UTC instant
		{`date == "2026-02-15"`, false},
	}

	for _, tc := range evalCases {
		t.Run(tc.dsl, func(t *testing.T) {
			got, err := EvalString(EntityLink, tc.dsl, linkRow)
			if err != nil {
				t.Fatalf("EvalString(%q) error: %v", tc.dsl, err)
			}
			if got != tc.want {
				t.Fatalf("EvalString(%q) = %v, want %v", tc.dsl, got, tc.want)
			}
		})
	}

	// SQL 3-valued NULL semantics when LEFT JOIN signals or nullable fields are missing.
	var nilInt *int64
	nullRow := MapRow{
		Fields: map[string]any{
			"views":       nilInt,
			"has_signals": false,
			"muted":       false,
		},
	}
	nullCases := []struct {
		dsl  string
		want bool
	}{
		{`views > 100`, false},
		{`!(views > 100)`, false},                 // NOT UNKNOWN -> UNKNOWN -> false (matches SQL WHERE)
		{`views > 100 || !muted`, true},           // UNKNOWN OR TRUE -> TRUE
		{`views > 100 && !muted`, false},          // UNKNOWN AND TRUE -> UNKNOWN -> false
		{`has_emote("LULE")`, false},              // nil EmoteCounts -> false
		{`emote_users("LULE") == 0`, true},        // COALESCE -> 0
		{`emote_share("LULE") == 0`, true},        // 0 unique chatters -> 0.0
		{`emote_lift("LULE") == 0`, true},         // nil EmoteLifts -> 0.0
		{`emote_top("LULE", 3)`, false},           // empty top emotes -> false
		{`!has_signals && !has_emote("LULE")`, true},
	}
	for _, tc := range nullCases {
		t.Run("null/"+tc.dsl, func(t *testing.T) {
			got, err := EvalString(EntityLink, tc.dsl, nullRow)
			if err != nil {
				t.Fatalf("EvalString(%q) error: %v", tc.dsl, err)
			}
			if got != tc.want {
				t.Fatalf("EvalString(%q) = %v, want %v", tc.dsl, got, tc.want)
			}
		})
	}

	// Chapter Eval (including chapter signals and emote functions)
	chapRow := MapRow{
		Fields: map[string]any{
			"game":               "Minecraft",
			"game_id":            "27471",
			"title":              "Sub 15 today for sure",
			"archive_title":      "Minecraft Speedruns",
			"archive_id":         "00000000-0000-0000-0000-000000000002",
			"offset_ms":          int64(1_800_000),
			"duration_ms":        int64(5_400_000),
			"unique_chatters":    int64(400),
			"msg_count":          int64(3_500),
			"peak_10s":           int64(180),
			"peak_clean_msgs":    int64(90),
			"distinctive_emotes": int64(6),
			"chat_chunks":        int64(15),
			"ready":              true,
			"muted":              false,
			"has_signals":        true,
			"has_av1":            true,
			"has_chat":           true,
			"has_box_art":        true,
			"date":               time.Date(2025, 11, 1, 17, 0, 0, 0, time.UTC),
		},
		EmoteCounts: map[string]int{
			"forsenSmug": 100, // 0.25 share
		},
		EmoteLifts: map[string]float64{
			"forsenSmug": 3.5,
		},
		UniqueChatters: 400,
		TopEmotes:      []string{"forsenSmug", "LULE", "OMEGALUL"},
	}
	if ok, err := EvalString(EntityChapter, `ready && !muted && has_signals && game == "Minecraft" && duration_ms >= 1h && peak_clean_msgs >= 50 && has_emote("forsenSmug") && emote_lift("forsenSmug") >= 3.0 && emote_top("forsenSmug", 2)`, chapRow); err != nil || !ok {
		t.Fatalf("chapter eval = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestDescribeSchemaAndSchemaDocs(t *testing.T) {
	docs := SchemaDocs()
	if len(docs) != 2 {
		t.Fatalf("len(SchemaDocs()) = %d, want 2", len(docs))
	}

	linkDoc := DescribeSchema(EntityLink)
	if linkDoc.Entity != EntityLink {
		t.Fatalf("linkDoc.Entity = %q, want %q", linkDoc.Entity, EntityLink)
	}
	if len(linkDoc.Fields) != 31 {
		t.Fatalf("len(linkDoc.Fields) = %d, want 31", len(linkDoc.Fields))
	}
	if len(linkDoc.Functions) != 5 {
		t.Fatalf("len(linkDoc.Functions) = %d, want 5", len(linkDoc.Functions))
	}
	if len(linkDoc.Examples) == 0 {
		t.Fatalf("expected non-empty examples for link schema")
	}
	// Every documented example must compile cleanly and not reference invalid kind values!
	for _, ex := range linkDoc.Examples {
		if strings.Contains(ex, "shorts") {
			t.Fatalf("documented link example still contains invalid kind value: %q", ex)
		}
		if _, err := CompileSQL(EntityLink, ex); err != nil {
			t.Fatalf("documented link example %q failed to compile: %v", ex, err)
		}
	}

	chapDoc := DescribeSchema(EntityChapter)
	if chapDoc.Entity != EntityChapter {
		t.Fatalf("chapDoc.Entity = %q, want %q", chapDoc.Entity, EntityChapter)
	}
	if len(chapDoc.Fields) != 20 {
		t.Fatalf("len(chapDoc.Fields) = %d, want 20", len(chapDoc.Fields))
	}
	if len(chapDoc.Functions) != 5 {
		t.Fatalf("len(chapDoc.Functions) = %d, want 5", len(chapDoc.Functions))
	}
	for _, ex := range chapDoc.Examples {
		if _, err := CompileSQL(EntityChapter, ex); err != nil {
			t.Fatalf("documented chapter example %q failed to compile: %v", ex, err)
		}
	}

	// Verify duration/SI suffix rule is explicitly documented in SchemaDocs().
	hasDurationNote := false
	for _, note := range linkDoc.Literals {
		if note.Category == "Durations" && strings.Contains(note.Note, "min") {
			hasDurationNote = true
		}
	}
	if !hasDurationNote {
		t.Fatalf("expected Durations literal note explaining min vs m in SchemaDocs()")
	}

	// Unknown entity returns empty doc.
	if unknown := DescribeSchema("unknown"); unknown.Entity != "" {
		t.Fatalf("DescribeSchema(unknown).Entity = %q, want empty", unknown.Entity)
	}
}

func TestFormatASTAndCompileExprSQL(t *testing.T) {
	expr, err := ParseAndCheck(EntityLink, `duration_ms >= 5min && kind not in ["clip"] && emote_top("LULE", 3) && date >= "2026-01-01" && true`)
	if err != nil {
		t.Fatalf("ParseAndCheck error: %v", err)
	}
	// Re-checking an already-checked AST with coerced dates must be idempotent.
	if err := Check(EntityLink, expr); err != nil {
		t.Fatalf("second Check error: %v", err)
	}
	cq, err := CompileExprSQL(EntityLink, expr)
	if err != nil {
		t.Fatalf("CompileExprSQL error: %v", err)
	}
	for _, want := range []string{"INT 300000ms", "NOT_IN", "LIST", "CALL emote_top", `DATE "2026-01-01T00:00:00Z"`, "BOOL true"} {
		if !strings.Contains(cq.ASTString, want) {
			t.Fatalf("ASTString missing %q:\n%s", want, cq.ASTString)
		}
	}
	// Nil AST compiles to match-all 1=1
	nilCQ, err := CompileExprSQL(EntityChapter, nil)
	if err != nil {
		t.Fatalf("CompileExprSQL(nil) error: %v", err)
	}
	if nilCQ.PreviewSQL != "1=1" || nilCQ.ASTString != "MATCH_ALL" {
		t.Fatalf("CompileExprSQL(nil) = (%q, %q), want (1=1, MATCH_ALL)", nilCQ.PreviewSQL, nilCQ.ASTString)
	}
}

func TestAndAndCompileCombinedSQL(t *testing.T) {
	a := &IdentExpr{Name: "ready"}
	b := &IdentExpr{Name: "available"}
	empty := &EmptyExpr{}

	if got := And(nil, b); got != b {
		t.Fatalf("And(nil, b) = %v, want b", got)
	}
	if got := And(a, nil); got != a {
		t.Fatalf("And(a, nil) = %v, want a", got)
	}
	if got := And(empty, b); got != b {
		t.Fatalf("And(empty, b) = %v, want b", got)
	}
	if got := And(a, empty); got != a {
		t.Fatalf("And(a, empty) = %v, want a", got)
	}
	if got := And(nil, nil); got != nil {
		t.Fatalf("And(nil, nil) = %v, want nil", got)
	}
	both := And(a, b)
	bin, ok := both.(*BinaryExpr)
	if !ok || bin.Op != OpAnd || bin.Left != a || bin.Right != b {
		t.Fatalf("And(a, b) = %#v, want BinaryExpr{Op: OpAnd, Left: a, Right: b}", both)
	}

	// Both empty -> 1=1
	cqEmpty, err := CompileCombinedSQL(EntityLink, "", "   ")
	if err != nil {
		t.Fatalf("CompileCombinedSQL(empty, empty) error: %v", err)
	}
	if cqEmpty.PreviewSQL != "1=1" || len(cqEmpty.PreviewArgs) != 0 {
		t.Fatalf("CompileCombinedSQL(empty, empty) = (%q, %#v), want (1=1, [])", cqEmpty.PreviewSQL, cqEmpty.PreviewArgs)
	}

	// Base only -> compiles base without redundant 1=1
	cqBaseOnly, err := CompileCombinedSQL(EntityLink, `ready && available`, "")
	if err != nil {
		t.Fatalf("CompileCombinedSQL(base, empty) error: %v", err)
	}
	if cqBaseOnly.PreviewSQL != `((a.status = 'ready') AND (l.channel_url <> '' AND l.yt_duration_ms > 0))` {
		t.Fatalf("base-only PreviewSQL = %s", cqBaseOnly.PreviewSQL)
	}

	// User only -> compiles user without redundant 1=1
	cqUserOnly, err := CompileCombinedSQL(EntityLink, "  ", `views >= 100k`)
	if err != nil {
		t.Fatalf("CompileCombinedSQL(empty, user) error: %v", err)
	}
	if cqUserOnly.PreviewSQL != `(l.yt_view_count >= $1)` || !reflect.DeepEqual(cqUserOnly.PreviewArgs, []any{int64(100_000)}) {
		t.Fatalf("user-only = (%s, %#v)", cqUserOnly.PreviewSQL, cqUserOnly.PreviewArgs)
	}

	// Both non-empty with OR inside userDSL: verifies strict parenthesization & parameter order.
	cqBoth, err := CompileCombinedSQL(EntityLink, `ready && has_views && views >= 10k`, `has_emote("LULE") || emote_lift("Aware") >= 2.0`)
	if err != nil {
		t.Fatalf("CompileCombinedSQL(both) error: %v", err)
	}
	wantSQL := `((((a.status = 'ready') AND (l.yt_view_count IS NOT NULL)) AND (l.yt_view_count >= $1)) AND ((EXISTS (SELECT 1 FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $2)) OR ((COALESCE((SELECT les.lift::float8 FROM link_emote_stats les WHERE les.link_id = l.id AND les.emote_code = $3), 0.0)) >= $4)))`
	if cqBoth.PreviewSQL != wantSQL {
		t.Fatalf("combined PreviewSQL =\n  %s\nwant:\n  %s", cqBoth.PreviewSQL, wantSQL)
	}
	wantArgs := []any{int64(10_000), "LULE", "Aware", float64(2.0)}
	if !reflect.DeepEqual(cqBoth.PreviewArgs, wantArgs) {
		t.Fatalf("combined PreviewArgs = %#v, want %#v", cqBoth.PreviewArgs, wantArgs)
	}

	// Verify OR in userDSL cannot bypass baseDSL when evaluated in memory!
	rowBypass := MapRow{
		Fields: map[string]any{
			"ready":     false,
			"has_views": true,
			"views":     int64(50_000),
		},
		EmoteCounts: map[string]int{"LULE": 10},
	}
	if matched, err := Eval(cqBoth.Expr, rowBypass); err != nil || matched {
		t.Fatalf("Eval(rowBypass) = (%v, %v), want (false, nil)", matched, err)
	}
	rowPass := MapRow{
		Fields: map[string]any{
			"ready":     true,
			"has_views": true,
			"views":     int64(50_000),
		},
		EmoteLifts: map[string]float64{"Aware": 2.5},
	}
	if matched, err := Eval(cqBoth.Expr, rowPass); err != nil || !matched {
		t.Fatalf("Eval(rowPass) = (%v, %v), want (true, nil)", matched, err)
	}

	// Chapter combined query works too
	cqChap, err := CompileCombinedSQL(EntityChapter, `ready && !muted`, `game == "Minecraft" && has_emote("forsenSmug")`)
	if err != nil {
		t.Fatalf("CompileCombinedSQL(chapter) error: %v", err)
	}
	if !strings.Contains(cqChap.PreviewSQL, "chapter_emote_stats ces") {
		t.Fatalf("expected chapter_emote_stats in combined chapter SQL: %s", cqChap.PreviewSQL)
	}
	if !reflect.DeepEqual(cqChap.PreviewArgs, []any{"Minecraft", "forsenSmug"}) {
		t.Fatalf("chapter combined args = %#v", cqChap.PreviewArgs)
	}

	// Invalid baseDSL, userDSL, or entity must fail cleanly with *ParseError
	for _, tc := range []struct {
		name    string
		entity  string
		base    string
		user    string
		wantSub string
	}{
		{"invalid entity", "bogus", "ready", "", "unknown entity"},
		{"invalid base", EntityLink, "bad_field > 1", "ready", `unknown field "bad_field"`},
		{"invalid user", EntityLink, "ready", "views == \"nope\"", "cannot compare int and string"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CompileCombinedSQL(tc.entity, tc.base, tc.user)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			var pe *ParseError
			if !errors.As(err, &pe) {
				t.Fatalf("expected *ParseError, got %T: %v", err, err)
			}
			if !strings.Contains(pe.Msg, tc.wantSub) {
				t.Fatalf("err = %q, want substring %q", pe.Msg, tc.wantSub)
			}
		})
	}
}
