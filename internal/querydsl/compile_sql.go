package querydsl

import (
	"fmt"
	"strings"

	sq "github.com/Masterminds/squirrel"
)

// CompiledQuery holds the parsed, type-checked AST and parameterized Squirrel WHERE clause.
// Where emits `?` placeholders so it composes cleanly inside any Squirrel SelectBuilder
// using PlaceholderFormat(squirrel.Dollar). PreviewSQL renders the same clause with `$N`
// placeholders for display in the Admin AST Playground.
type CompiledQuery struct {
	Entity      string
	Input       string
	Expr        Expr
	ASTString   string
	Where       sq.Sqlizer
	PreviewSQL  string
	PreviewArgs []any
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// EscapeLike escapes PostgreSQL LIKE/ILIKE metacharacters (\, %, _) for ESCAPE '\'.
func EscapeLike(s string) string {
	return likeEscaper.Replace(s)
}

// CompileSQL parses, type-checks, and compiles input against the named entity schema
// into a parameterized Squirrel WHERE clause.
func CompileSQL(entity, input string) (*CompiledQuery, error) {
	expr, err := ParseAndCheck(entity, input)
	if err != nil {
		return nil, err
	}
	return compileCheckedSQL(entity, input, expr)
}

// CompileExprSQL type-checks and compiles an existing AST against the named entity schema.
func CompileExprSQL(entity string, expr Expr) (*CompiledQuery, error) {
	if err := Check(entity, expr); err != nil {
		return nil, err
	}
	if expr == nil {
		expr = &EmptyExpr{}
	}
	return compileCheckedSQL(entity, "", expr)
}

// CompileCombinedSQL parses and validates both baseDSL and userDSL against entity,
// combines them via And, and compiles the result into a single parameterized CompiledQuery.
func CompileCombinedSQL(entity, baseDSL, userDSL string) (*CompiledQuery, error) {
	baseExpr, err := ParseAndCheck(entity, baseDSL)
	if err != nil {
		return nil, err
	}
	userExpr, err := ParseAndCheck(entity, userDSL)
	if err != nil {
		return nil, err
	}

	combined := And(baseExpr, userExpr)
	if combined == nil {
		combined = &EmptyExpr{}
	}

	baseTrim := strings.TrimSpace(baseDSL)
	userTrim := strings.TrimSpace(userDSL)
	var combinedInput string
	switch {
	case baseTrim == "" && userTrim == "":
		combinedInput = ""
	case baseTrim == "":
		combinedInput = userDSL
	case userTrim == "":
		combinedInput = baseDSL
	default:
		combinedInput = fmt.Sprintf("(%s) && (%s)", baseTrim, userTrim)
	}

	return compileCheckedSQL(entity, combinedInput, combined)
}

func compileCheckedSQL(entity, input string, expr Expr) (*CompiledQuery, error) {
	schema, ok := LookupSchema(entity)
	if !ok {
		return nil, &ParseError{Pos: Pos{Line: 1, Col: 1}, Msg: fmt.Sprintf("unknown entity %q", entity)}
	}

	where, err := compileBoolExpr(schema, expr)
	if err != nil {
		return nil, err
	}

	rawSQL, args, err := where.ToSql()
	if err != nil {
		return nil, fmt.Errorf("querydsl: render sql: %w", err)
	}
	previewSQL, err := sq.Dollar.ReplacePlaceholders(rawSQL)
	if err != nil {
		return nil, fmt.Errorf("querydsl: format preview placeholders: %w", err)
	}
	if args == nil {
		args = []any{}
	}

	return &CompiledQuery{
		Entity:      entity,
		Input:       input,
		Expr:        expr,
		ASTString:   FormatAST(expr),
		Where:       where,
		PreviewSQL:  previewSQL,
		PreviewArgs: args,
	}, nil
}

type sqlFragment struct {
	sql  string
	args []any
}

func (f sqlFragment) ToSql() (string, []any, error) {
	return f.sql, f.args, nil
}

func compileBoolExpr(schema *Schema, expr Expr) (sq.Sqlizer, error) {
	switch n := expr.(type) {
	case *EmptyExpr:
		return sq.Expr("1=1"), nil

	case *BinaryExpr:
		left, err := compileBoolExpr(schema, n.Left)
		if err != nil {
			return nil, err
		}
		right, err := compileBoolExpr(schema, n.Right)
		if err != nil {
			return nil, err
		}
		if n.Op == OpAnd {
			return sq.And{left, right}, nil
		}
		return sq.Or{left, right}, nil

	case *UnaryExpr:
		inner, err := compileBoolExpr(schema, n.Expr)
		if err != nil {
			return nil, err
		}
		innerSQL, args, err := inner.ToSql()
		if err != nil {
			return nil, err
		}
		return sqlFragment{sql: "NOT (" + innerSQL + ")", args: args}, nil

	case *CompareExpr:
		return compileCompareExpr(schema, n)

	case *InExpr:
		return compileInExpr(schema, n)

	case *IdentExpr, *CallExpr:
		frag, err := compileValueExpr(schema, n)
		if err != nil {
			return nil, err
		}
		return frag, nil

	case *LiteralExpr:
		if n.Type != TypeBool {
			return nil, &ParseError{Pos: n.Pos, Msg: fmt.Sprintf("expected bool literal, got %s", n.Type)}
		}
		return sqlFragment{sql: "(?::boolean)", args: []any{n.Value}}, nil

	default:
		return nil, &ParseError{Pos: expr.Position(), Msg: fmt.Sprintf("cannot compile %T as boolean predicate", expr)}
	}
}

func compileCompareExpr(schema *Schema, n *CompareExpr) (sq.Sqlizer, error) {
	left, err := compileValueExpr(schema, n.Left)
	if err != nil {
		return nil, err
	}

	if n.Op == OpContains || n.Op == OpStartsWith {
		lit, ok := n.Right.(*LiteralExpr)
		if !ok || lit.Type != TypeString {
			return nil, &ParseError{Pos: n.Right.Position(), Msg: fmt.Sprintf("operator %q requires string literal", n.Op)}
		}
		escaped := EscapeLike(lit.Value.(string))
		pattern := escaped + "%"
		if n.Op == OpContains {
			pattern = "%" + pattern
		}
		args := make([]any, 0, len(left.args)+1)
		args = append(args, left.args...)
		args = append(args, pattern)
		return sqlFragment{
			sql:  fmt.Sprintf("(%s ILIKE ? ESCAPE '\\')", left.sql),
			args: args,
		}, nil
	}

	right, err := compileValueExpr(schema, n.Right)
	if err != nil {
		return nil, err
	}

	var sqlOp string
	switch n.Op {
	case OpEq:
		sqlOp = "="
	case OpNeq:
		sqlOp = "<>"
	case OpLt:
		sqlOp = "<"
	case OpLte:
		sqlOp = "<="
	case OpGt:
		sqlOp = ">"
	case OpGte:
		sqlOp = ">="
	default:
		return nil, &ParseError{Pos: n.Pos, Msg: fmt.Sprintf("unsupported SQL comparison operator %q", n.Op)}
	}

	args := make([]any, 0, len(left.args)+len(right.args))
	args = append(args, left.args...)
	args = append(args, right.args...)
	return sqlFragment{
		sql:  fmt.Sprintf("(%s %s %s)", left.sql, sqlOp, right.sql),
		args: args,
	}, nil
}

func compileInExpr(schema *Schema, n *InExpr) (sq.Sqlizer, error) {
	if len(n.Values) == 0 {
		if n.Negated {
			return sq.Expr("1=1"), nil
		}
		return sq.Expr("1=0"), nil
	}

	left, err := compileValueExpr(schema, n.Left)
	if err != nil {
		return nil, err
	}

	placeholders := make([]string, len(n.Values))
	args := make([]any, 0, len(left.args)+len(n.Values))
	args = append(args, left.args...)
	for i, v := range n.Values {
		placeholders[i] = "?"
		args = append(args, v.Value)
	}

	kw := "IN"
	if n.Negated {
		kw = "NOT IN"
	}
	return sqlFragment{
		sql:  fmt.Sprintf("(%s %s (%s))", left.sql, kw, strings.Join(placeholders, ", ")),
		args: args,
	}, nil
}

func compileValueExpr(schema *Schema, expr Expr) (sqlFragment, error) {
	switch n := expr.(type) {
	case *IdentExpr:
		field, ok := schema.Fields[n.Name]
		if !ok {
			return sqlFragment{}, &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("unknown field %q for entity %q", n.Name, schema.Entity),
			}
		}
		return sqlFragment{sql: field.SQLExpr}, nil

	case *LiteralExpr:
		return sqlFragment{sql: "?", args: []any{n.Value}}, nil

	case *CallExpr:
		fn, ok := schema.Functions[n.Name]
		if !ok {
			return sqlFragment{}, &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("unknown function %q for entity %q", n.Name, schema.Entity),
			}
		}
		argVals := make([]any, len(n.Args))
		for i, a := range n.Args {
			lit, ok := a.(*LiteralExpr)
			if !ok {
				return sqlFragment{}, &ParseError{
					Pos: a.Position(),
					Msg: fmt.Sprintf("argument %d of %q must be a literal", i+1, n.Name),
				}
			}
			argVals[i] = lit.Value
		}
		fragSQL, fragArgs, err := fn.BuildSQL(argVals)
		if err != nil {
			return sqlFragment{}, &ParseError{Pos: n.Pos, Msg: err.Error()}
		}
		return sqlFragment{sql: "(" + fragSQL + ")", args: fragArgs}, nil

	default:
		// Allow boolean sub-expressions as comparison operands (e.g. `(a && b) == true`).
		sub, err := compileBoolExpr(schema, expr)
		if err != nil {
			return sqlFragment{}, err
		}
		subSQL, subArgs, err := sub.ToSql()
		if err != nil {
			return sqlFragment{}, err
		}
		return sqlFragment{sql: "(" + subSQL + ")", args: subArgs}, nil
	}
}
