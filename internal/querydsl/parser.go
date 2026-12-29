package querydsl

import (
	"fmt"
	"strings"
	"time"
)

// Safety limits enforced on all parsed expressions.
const (
	MaxExprLength = 4096
	MaxASTDepth   = 24
	MaxListLen    = 64
)

// Parse parses a DSL filter string into an untyped AST, enforcing lexical,
// syntactic, and structural safety limits (MaxExprLength, MaxASTDepth, MaxListLen).
// Empty or whitespace-only input returns *EmptyExpr.
func Parse(input string) (Expr, error) {
	if len(input) > MaxExprLength {
		return nil, &ParseError{
			Pos: Pos{Line: 1, Col: 1, Offset: 0},
			Msg: fmt.Sprintf("expression length %d exceeds maximum of %d bytes", len(input), MaxExprLength),
		}
	}

	tokens, err := tokenize(input)
	if err != nil {
		return nil, err
	}

	if len(tokens) == 1 && tokens[0].kind == tokEOF {
		return &EmptyExpr{Pos: tokens[0].pos}, nil
	}

	p := &parser{tokens: tokens}
	expr, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.cur().kind != tokEOF {
		return nil, &ParseError{
			Pos: p.cur().pos,
			Msg: fmt.Sprintf("unexpected token %q", p.cur().raw),
		}
	}
	if d := astDepth(expr); d > MaxASTDepth {
		return nil, &ParseError{
			Pos: expr.Position(),
			Msg: fmt.Sprintf("expression nesting depth %d exceeds maximum of %d", d, MaxASTDepth),
		}
	}
	return expr, nil
}

// ParseAndCheck parses input and validates/type-checks it against the named entity schema.
func ParseAndCheck(entity, input string) (Expr, error) {
	expr, err := Parse(input)
	if err != nil {
		return nil, err
	}
	if err := Check(entity, expr); err != nil {
		return nil, err
	}
	return expr, nil
}

// Check validates and type-checks expr against the registered entity schema.
// Valid ISO date string literals compared against date fields are coerced in-place to TypeDate.
func Check(entity string, expr Expr) error {
	schema, ok := LookupSchema(entity)
	if !ok {
		return &ParseError{
			Pos: Pos{Line: 1, Col: 1},
			Msg: fmt.Sprintf("unknown entity %q", entity),
		}
	}
	if expr == nil {
		return nil
	}
	if _, ok := expr.(*EmptyExpr); ok {
		return nil
	}
	if d := astDepth(expr); d > MaxASTDepth {
		return &ParseError{
			Pos: expr.Position(),
			Msg: fmt.Sprintf("expression nesting depth %d exceeds maximum of %d", d, MaxASTDepth),
		}
	}
	t, err := checkExpr(schema, expr)
	if err != nil {
		return err
	}
	if t != TypeBool {
		return &ParseError{
			Pos: expr.Position(),
			Msg: fmt.Sprintf("filter expression must evaluate to bool, got %s", t),
		}
	}
	return nil
}

type parser struct {
	tokens     []token
	pos        int
	parenDepth int
	unaryDepth int
}

func (p *parser) cur() token {
	if p.pos >= len(p.tokens) {
		return p.tokens[len(p.tokens)-1]
	}
	return p.tokens[p.pos]
}

func (p *parser) peek(delta int) token {
	idx := p.pos + delta
	if idx < 0 || idx >= len(p.tokens) {
		return p.tokens[len(p.tokens)-1]
	}
	return p.tokens[idx]
}

func (p *parser) advance() token {
	tok := p.cur()
	if p.pos < len(p.tokens)-1 {
		p.pos++
	}
	return tok
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.cur().kind == tokOr {
		opTok := p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{
			Pos:   opTok.pos,
			Op:    OpOr,
			Left:  left,
			Right: right,
		}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.cur().kind == tokAnd {
		opTok := p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{
			Pos:   opTok.pos,
			Op:    OpAnd,
			Left:  left,
			Right: right,
		}
	}
	return left, nil
}

func (p *parser) parseUnary() (Expr, error) {
	if p.cur().kind == tokNot {
		opTok := p.advance()
		p.unaryDepth++
		if p.unaryDepth+p.parenDepth > MaxASTDepth {
			return nil, &ParseError{
				Pos: opTok.pos,
				Msg: fmt.Sprintf("expression nesting depth exceeds maximum of %d", MaxASTDepth),
			}
		}
		inner, err := p.parseUnary()
		p.unaryDepth--
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Pos: opTok.pos, Expr: inner}, nil
	}
	return p.parseCompare()
}

func (p *parser) parseCompare() (Expr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}

	cur := p.cur()
	switch cur.kind {
	case tokEq, tokNeq, tokLt, tokLte, tokGt, tokGte, tokContains, tokStartsWith:
		opTok := p.advance()
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		return &CompareExpr{
			Pos:   opTok.pos,
			Op:    tokenToCompareOp(opTok.kind),
			Left:  left,
			Right: right,
		}, nil

	case tokIn:
		opTok := p.advance()
		vals, err := p.parseListLiteral()
		if err != nil {
			return nil, err
		}
		return &InExpr{
			Pos:     opTok.pos,
			Negated: false,
			Left:    left,
			Values:  vals,
		}, nil

	case tokNot:
		if !cur.isSymbol && p.peek(1).kind == tokIn {
			opTok := p.advance() // consume NOT
			p.advance()          // consume IN
			vals, err := p.parseListLiteral()
			if err != nil {
				return nil, err
			}
			return &InExpr{
				Pos:     opTok.pos,
				Negated: true,
				Left:    left,
				Values:  vals,
			}, nil
		}
	}

	return left, nil
}

func (p *parser) parseListLiteral() ([]*LiteralExpr, error) {
	if p.cur().kind != tokLBracket {
		return nil, &ParseError{
			Pos: p.cur().pos,
			Msg: fmt.Sprintf("expected '[' to start list literal, got %s", describeTok(p.cur())),
		}
	}
	p.advance() // consume '['

	var vals []*LiteralExpr
	if p.cur().kind == tokRBracket {
		p.advance()
		return vals, nil
	}

	for {
		lit, err := p.parseLiteral()
		if err != nil {
			return nil, err
		}
		vals = append(vals, lit)
		if len(vals) > MaxListLen {
			return nil, &ParseError{
				Pos: lit.Pos,
				Msg: fmt.Sprintf("list length exceeds maximum of %d elements", MaxListLen),
			}
		}
		if p.cur().kind == tokComma {
			p.advance()
			continue
		}
		if p.cur().kind == tokRBracket {
			p.advance()
			return vals, nil
		}
		return nil, &ParseError{
			Pos: p.cur().pos,
			Msg: fmt.Sprintf("expected ',' or ']' in list literal, got %s", describeTok(p.cur())),
		}
	}
}

func (p *parser) parsePrimary() (Expr, error) {
	tok := p.cur()
	switch tok.kind {
	case tokLParen:
		openTok := p.advance()
		p.parenDepth++
		if p.unaryDepth+p.parenDepth > MaxASTDepth {
			return nil, &ParseError{
				Pos: openTok.pos,
				Msg: fmt.Sprintf("expression nesting depth exceeds maximum of %d", MaxASTDepth),
			}
		}
		inner, err := p.parseOr()
		p.parenDepth--
		if err != nil {
			return nil, err
		}
		if p.cur().kind != tokRParen {
			return nil, &ParseError{
				Pos: p.cur().pos,
				Msg: fmt.Sprintf("expected ')' to close '(' from %s, got %s", openTok.pos.String(), describeTok(p.cur())),
			}
		}
		p.advance()
		return inner, nil

	case tokIdent:
		identTok := p.advance()
		if p.cur().kind == tokLParen {
			return p.parseCall(identTok)
		}
		return &IdentExpr{Pos: identTok.pos, Name: identTok.raw}, nil

	case tokString, tokInt, tokFloat, tokBool, tokMinus:
		return p.parseLiteral()

	default:
		return nil, &ParseError{
			Pos: tok.pos,
			Msg: fmt.Sprintf("expected expression, got %s", describeTok(tok)),
		}
	}
}

func (p *parser) parseCall(nameTok token) (Expr, error) {
	p.advance() // consume '('
	var args []Expr
	if p.cur().kind == tokRParen {
		p.advance()
		return &CallExpr{Pos: nameTok.pos, Name: nameTok.raw, Args: args}, nil
	}
	for {
		arg, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
		if p.cur().kind == tokComma {
			p.advance()
			continue
		}
		if p.cur().kind == tokRParen {
			p.advance()
			return &CallExpr{Pos: nameTok.pos, Name: nameTok.raw, Args: args}, nil
		}
		return nil, &ParseError{
			Pos: p.cur().pos,
			Msg: fmt.Sprintf("expected ',' or ')' in call to %q, got %s", nameTok.raw, describeTok(p.cur())),
		}
	}
}

func (p *parser) parseLiteral() (*LiteralExpr, error) {
	tok := p.cur()
	switch tok.kind {
	case tokString:
		p.advance()
		return &LiteralExpr{Pos: tok.pos, Type: TypeString, Value: tok.strVal, Raw: tok.raw}, nil
	case tokInt:
		p.advance()
		return &LiteralExpr{Pos: tok.pos, Type: TypeInt, Value: tok.intVal, Raw: tok.raw, IsDuration: tok.isDuration}, nil
	case tokFloat:
		p.advance()
		return &LiteralExpr{Pos: tok.pos, Type: TypeFloat, Value: tok.floatVal, Raw: tok.raw}, nil
	case tokBool:
		p.advance()
		return &LiteralExpr{Pos: tok.pos, Type: TypeBool, Value: tok.boolVal, Raw: tok.raw}, nil
	case tokMinus:
		minusTok := p.advance()
		next := p.cur()
		switch next.kind {
		case tokInt:
			p.advance()
			return &LiteralExpr{
				Pos:        minusTok.pos,
				Type:       TypeInt,
				Value:      -next.intVal,
				Raw:        "-" + next.raw,
				IsDuration: next.isDuration,
			}, nil
		case tokFloat:
			p.advance()
			return &LiteralExpr{
				Pos:   minusTok.pos,
				Type:  TypeFloat,
				Value: -next.floatVal,
				Raw:   "-" + next.raw,
			}, nil
		default:
			return nil, &ParseError{
				Pos: next.pos,
				Msg: fmt.Sprintf("expected numeric literal after '-', got %s", describeTok(next)),
			}
		}
	default:
		return nil, &ParseError{
			Pos: tok.pos,
			Msg: fmt.Sprintf("expected literal value, got %s", describeTok(tok)),
		}
	}
}

func tokenToCompareOp(k tokenKind) CompareOp {
	switch k {
	case tokEq:
		return OpEq
	case tokNeq:
		return OpNeq
	case tokLt:
		return OpLt
	case tokLte:
		return OpLte
	case tokGt:
		return OpGt
	case tokGte:
		return OpGte
	case tokContains:
		return OpContains
	case tokStartsWith:
		return OpStartsWith
	default:
		return ""
	}
}

func describeTok(tok token) string {
	if tok.kind == tokEOF {
		return "end of input"
	}
	return fmt.Sprintf("%q", tok.raw)
}

func astDepth(expr Expr) int {
	switch n := expr.(type) {
	case nil, *EmptyExpr, *IdentExpr, *LiteralExpr:
		return 1
	case *UnaryExpr:
		return 1 + astDepth(n.Expr)
	case *BinaryExpr:
		l := astDepth(n.Left)
		r := astDepth(n.Right)
		if l > r {
			return 1 + l
		}
		return 1 + r
	case *CompareExpr:
		l := astDepth(n.Left)
		r := astDepth(n.Right)
		if l > r {
			return 1 + l
		}
		return 1 + r
	case *InExpr:
		return 1 + astDepth(n.Left)
	case *CallExpr:
		maxArg := 0
		for _, a := range n.Args {
			if d := astDepth(a); d > maxArg {
				maxArg = d
			}
		}
		return 1 + maxArg
	default:
		return 1
	}
}

func checkExpr(schema *Schema, expr Expr) (ValueType, error) {
	switch n := expr.(type) {
	case *BinaryExpr:
		lt, err := checkExpr(schema, n.Left)
		if err != nil {
			return "", err
		}
		if lt != TypeBool {
			return "", &ParseError{
				Pos: n.Left.Position(),
				Msg: fmt.Sprintf("operator %q requires bool left operand, got %s", n.Op, lt),
			}
		}
		rt, err := checkExpr(schema, n.Right)
		if err != nil {
			return "", err
		}
		if rt != TypeBool {
			return "", &ParseError{
				Pos: n.Right.Position(),
				Msg: fmt.Sprintf("operator %q requires bool right operand, got %s", n.Op, rt),
			}
		}
		return TypeBool, nil

	case *UnaryExpr:
		t, err := checkExpr(schema, n.Expr)
		if err != nil {
			return "", err
		}
		if t != TypeBool {
			return "", &ParseError{
				Pos: n.Expr.Position(),
				Msg: fmt.Sprintf("operator '!' requires bool operand, got %s", t),
			}
		}
		return TypeBool, nil

	case *IdentExpr:
		field, ok := schema.Fields[n.Name]
		if !ok {
			return "", &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("unknown field %q for entity %q", n.Name, schema.Entity),
			}
		}
		return field.Type, nil

	case *LiteralExpr:
		return n.Type, nil

	case *CallExpr:
		fn, ok := schema.Functions[n.Name]
		if !ok {
			return "", &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("unknown function %q for entity %q", n.Name, schema.Entity),
			}
		}
		if len(n.Args) != len(fn.Args) {
			return "", &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("function %q expects %d argument(s), got %d", n.Name, len(fn.Args), len(n.Args)),
			}
		}
		for i, spec := range fn.Args {
			lit, ok := n.Args[i].(*LiteralExpr)
			if !ok {
				return "", &ParseError{
					Pos: n.Args[i].Position(),
					Msg: fmt.Sprintf("argument %d (%s) of %q must be a %s literal", i+1, spec.Name, n.Name, spec.Type),
				}
			}
			if err := coerceLiteralToType(lit, spec.Type); err != nil {
				return "", err
			}
		}
		return fn.ReturnType, nil

	case *CompareExpr:
		lt, err := checkExpr(schema, n.Left)
		if err != nil {
			return "", err
		}
		rt, err := checkExpr(schema, n.Right)
		if err != nil {
			return "", err
		}

		if n.Op == OpContains || n.Op == OpStartsWith {
			if lt != TypeString {
				return "", &ParseError{
					Pos: n.Left.Position(),
					Msg: fmt.Sprintf("operator %q requires string left operand, got %s", n.Op, lt),
				}
			}
			rhsLit, ok := n.Right.(*LiteralExpr)
			if !ok || rhsLit.Type != TypeString {
				return "", &ParseError{
					Pos: n.Right.Position(),
					Msg: fmt.Sprintf("operator %q requires string literal right operand", n.Op),
				}
			}
			return TypeBool, nil
		}

		// Automatically coerce ISO date strings when compared against a date field.
		if lt == TypeDate && rt == TypeString {
			if lit, ok := n.Right.(*LiteralExpr); ok {
				if err := coerceDateLiteral(lit); err != nil {
					return "", err
				}
				rt = TypeDate
			}
		} else if rt == TypeDate && lt == TypeString {
			if lit, ok := n.Left.(*LiteralExpr); ok {
				if err := coerceDateLiteral(lit); err != nil {
					return "", err
				}
				lt = TypeDate
			}
		}

		switch n.Op {
		case OpEq, OpNeq:
			if lt == rt || (isNumeric(lt) && isNumeric(rt)) {
				return TypeBool, nil
			}
			return "", &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("cannot compare %s and %s with %q", lt, rt, n.Op),
			}
		case OpLt, OpLte, OpGt, OpGte:
			if (isNumeric(lt) && isNumeric(rt)) || (lt == TypeDate && rt == TypeDate) {
				return TypeBool, nil
			}
			return "", &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("operator %q is not supported for %s and %s", n.Op, lt, rt),
			}
		default:
			return "", &ParseError{Pos: n.Pos, Msg: fmt.Sprintf("unsupported comparison operator %q", n.Op)}
		}

	case *InExpr:
		lt, err := checkExpr(schema, n.Left)
		if err != nil {
			return "", err
		}
		if lt == TypeBool {
			return "", &ParseError{
				Pos: n.Pos,
				Msg: "operator 'in' is not supported for bool operands",
			}
		}
		if len(n.Values) > MaxListLen {
			return "", &ParseError{
				Pos: n.Pos,
				Msg: fmt.Sprintf("list length %d exceeds maximum of %d elements", len(n.Values), MaxListLen),
			}
		}
		for _, lit := range n.Values {
			if err := coerceLiteralToType(lit, lt); err != nil {
				return "", err
			}
		}
		return TypeBool, nil

	default:
		return "", &ParseError{Pos: expr.Position(), Msg: fmt.Sprintf("unexpected AST node %T", expr)}
	}
}

func isNumeric(t ValueType) bool {
	return t == TypeInt || t == TypeFloat
}

func coerceLiteralToType(lit *LiteralExpr, target ValueType) error {
	if lit.Type == target {
		return nil
	}
	if target == TypeDate && lit.Type == TypeString {
		return coerceDateLiteral(lit)
	}
	if target == TypeFloat && lit.Type == TypeInt {
		lit.Type = TypeFloat
		lit.Value = float64(lit.Value.(int64))
		return nil
	}
	return &ParseError{
		Pos: lit.Pos,
		Msg: fmt.Sprintf("expected %s literal, got %s", target, lit.Type),
	}
}

func coerceDateLiteral(lit *LiteralExpr) error {
	s, ok := lit.Value.(string)
	if !ok {
		return &ParseError{Pos: lit.Pos, Msg: "expected ISO date string literal"}
	}
	t, err := parseDateLiteral(s)
	if err != nil {
		return &ParseError{
			Pos: lit.Pos,
			Msg: fmt.Sprintf("invalid date literal %q (expected YYYY-MM-DD or RFC3339 timestamp)", s),
		}
	}
	lit.Type = TypeDate
	lit.Value = t
	return nil
}

func parseDateLiteral(s string) (time.Time, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return time.Time{}, fmt.Errorf("empty date")
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return t.UTC(), nil
	}
	for _, layout := range []string{
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.ParseInLocation(layout, trimmed, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized date format %q", s)
}
