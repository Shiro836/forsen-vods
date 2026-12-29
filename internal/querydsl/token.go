package querydsl

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Pos is a 1-based source position within a DSL expression.
type Pos struct {
	Line   int
	Col    int
	Offset int
}

func (p Pos) String() string {
	return fmt.Sprintf("line %d, col %d", p.Line, p.Col)
}

// ParseError reports a syntax, lexical, safety-limit, or type-checking error with position.
type ParseError struct {
	Pos Pos
	Msg string
}

func (e *ParseError) Error() string {
	if e.Pos.Line > 0 {
		return fmt.Sprintf("querydsl: %s: %s", e.Pos.String(), e.Msg)
	}
	return fmt.Sprintf("querydsl: %s", e.Msg)
}

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokIdent
	tokString
	tokInt
	tokFloat
	tokBool
	tokAnd        // && or AND
	tokOr         // || or OR
	tokNot        // ! or NOT
	tokEq         // ==
	tokNeq        // !=
	tokLt         // <
	tokLte        // <=
	tokGt         // >
	tokGte        // >=
	tokIn         // in
	tokContains   // contains
	tokStartsWith // startswith
	tokLParen     // (
	tokRParen     // )
	tokLBracket   // [
	tokRBracket   // ]
	tokComma      // ,
	tokMinus      // -
)

type token struct {
	kind       tokenKind
	raw        string
	pos        Pos
	strVal     string
	intVal     int64
	floatVal   float64
	boolVal    bool
	isSymbol   bool
	isDuration bool
}

type lexer struct {
	src    string
	offset int
	line   int
	col    int
}

func tokenize(src string) ([]token, error) {
	l := &lexer{
		src:  src,
		line: 1,
		col:  1,
	}
	var out []token
	for {
		tok, err := l.next()
		if err != nil {
			return nil, err
		}
		out = append(out, tok)
		if tok.kind == tokEOF {
			return out, nil
		}
	}
}

func (l *lexer) pos() Pos {
	return Pos{Line: l.line, Col: l.col, Offset: l.offset}
}

func (l *lexer) peek() (rune, int) {
	if l.offset >= len(l.src) {
		return 0, 0
	}
	return utf8.DecodeRuneInString(l.src[l.offset:])
}

func (l *lexer) advance() rune {
	r, size := l.peek()
	if size == 0 {
		return 0
	}
	l.offset += size
	if r == '\n' {
		l.line++
		l.col = 1
	} else {
		l.col++
	}
	return r
}

func (l *lexer) peekByte(delta int) byte {
	idx := l.offset + delta
	if idx < 0 || idx >= len(l.src) {
		return 0
	}
	return l.src[idx]
}

func (l *lexer) skipSpace() {
	for l.offset < len(l.src) {
		r, _ := l.peek()
		if !unicode.IsSpace(r) {
			break
		}
		l.advance()
	}
}

func (l *lexer) next() (token, error) {
	l.skipSpace()
	start := l.pos()
	if l.offset >= len(l.src) {
		return token{kind: tokEOF, pos: start}, nil
	}

	r, _ := l.peek()
	switch r {
	case '(':
		l.advance()
		return token{kind: tokLParen, raw: "(", pos: start}, nil
	case ')':
		l.advance()
		return token{kind: tokRParen, raw: ")", pos: start}, nil
	case '[':
		l.advance()
		return token{kind: tokLBracket, raw: "[", pos: start}, nil
	case ']':
		l.advance()
		return token{kind: tokRBracket, raw: "]", pos: start}, nil
	case ',':
		l.advance()
		return token{kind: tokComma, raw: ",", pos: start}, nil
	case '-':
		l.advance()
		return token{kind: tokMinus, raw: "-", pos: start}, nil
	case '&':
		if l.peekByte(1) == '&' {
			l.advance()
			l.advance()
			return token{kind: tokAnd, raw: "&&", pos: start, isSymbol: true}, nil
		}
		return token{}, &ParseError{Pos: start, Msg: "unexpected '&'; use '&&' for logical AND"}
	case '|':
		if l.peekByte(1) == '|' {
			l.advance()
			l.advance()
			return token{kind: tokOr, raw: "||", pos: start, isSymbol: true}, nil
		}
		return token{}, &ParseError{Pos: start, Msg: "unexpected '|'; use '||' for logical OR"}
	case '=':
		if l.peekByte(1) == '=' {
			l.advance()
			l.advance()
			return token{kind: tokEq, raw: "==", pos: start, isSymbol: true}, nil
		}
		return token{}, &ParseError{Pos: start, Msg: "unexpected '='; use '==' for equality"}
	case '!':
		if l.peekByte(1) == '=' {
			l.advance()
			l.advance()
			return token{kind: tokNeq, raw: "!=", pos: start, isSymbol: true}, nil
		}
		l.advance()
		return token{kind: tokNot, raw: "!", pos: start, isSymbol: true}, nil
	case '<':
		if l.peekByte(1) == '=' {
			l.advance()
			l.advance()
			return token{kind: tokLte, raw: "<=", pos: start, isSymbol: true}, nil
		}
		l.advance()
		return token{kind: tokLt, raw: "<", pos: start, isSymbol: true}, nil
	case '>':
		if l.peekByte(1) == '=' {
			l.advance()
			l.advance()
			return token{kind: tokGte, raw: ">=", pos: start, isSymbol: true}, nil
		}
		l.advance()
		return token{kind: tokGt, raw: ">", pos: start, isSymbol: true}, nil
	case '"', '\'':
		return l.scanString(start)
	}

	if r >= '0' && r <= '9' {
		return l.scanNumber(start)
	}
	if isIdentStart(r) {
		return l.scanIdentOrKeyword(start), nil
	}

	return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("unexpected character %q", r)}
}

func (l *lexer) scanString(start Pos) (token, error) {
	quote := l.advance()
	var b strings.Builder
	for l.offset < len(l.src) {
		r := l.advance()
		if r == quote {
			return token{
				kind:   tokString,
				raw:    l.src[start.Offset:l.offset],
				pos:    start,
				strVal: b.String(),
			}, nil
		}
		if r == '\n' || r == '\r' {
			return token{}, &ParseError{Pos: start, Msg: "unterminated string literal"}
		}
		if r == '\\' {
			if l.offset >= len(l.src) {
				return token{}, &ParseError{Pos: start, Msg: "unterminated escape sequence in string literal"}
			}
			escPos := l.pos()
			esc := l.advance()
			switch esc {
			case '\\':
				b.WriteByte('\\')
			case '"':
				b.WriteByte('"')
			case '\'':
				b.WriteByte('\'')
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			default:
				return token{}, &ParseError{Pos: escPos, Msg: fmt.Sprintf("invalid escape sequence '\\%c'", esc)}
			}
			continue
		}
		b.WriteRune(r)
	}
	return token{}, &ParseError{Pos: start, Msg: "unterminated string literal"}
}

func (l *lexer) scanNumber(start Pos) (token, error) {
	numStart := l.offset
	hasDot := false
	for l.offset < len(l.src) {
		b := l.src[l.offset]
		if b >= '0' && b <= '9' {
			l.advance()
			continue
		}
		if b == '.' && !hasDot && l.offset+1 < len(l.src) && l.src[l.offset+1] >= '0' && l.src[l.offset+1] <= '9' {
			hasDot = true
			l.advance()
			continue
		}
		break
	}
	numStr := l.src[numStart:l.offset]

	suffixStart := l.offset
	for l.offset < len(l.src) {
		r, _ := l.peek()
		if !isIdentPart(r) {
			break
		}
		l.advance()
	}
	suffix := l.src[suffixStart:l.offset]
	raw := l.src[start.Offset:l.offset]

	if suffix == "" {
		if hasDot {
			f, err := strconv.ParseFloat(numStr, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("invalid float literal %q", raw)}
			}
			return token{kind: tokFloat, raw: raw, pos: start, floatVal: f}, nil
		}
		v, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil {
			return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("integer literal %q overflows int64", raw)}
		}
		return token{kind: tokInt, raw: raw, pos: start, intVal: v}, nil
	}

	lowerSuffix := strings.ToLower(suffix)
	switch lowerSuffix {
	case "ms", "s", "min", "h":
		var mult float64
		switch lowerSuffix {
		case "ms":
			mult = 1
		case "s":
			mult = 1_000
		case "min":
			mult = 60_000
		case "h":
			mult = 3_600_000
		}
		v, err := scaleToInt64(numStr, mult, hasDot)
		if err != nil {
			return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("invalid duration literal %q: %v", raw, err)}
		}
		return token{kind: tokInt, raw: raw, pos: start, intVal: v, isDuration: true}, nil

	case "k", "m", "b":
		var mult float64
		switch lowerSuffix {
		case "k":
			mult = 1_000
		case "m":
			mult = 1_000_000
		case "b":
			mult = 1_000_000_000
		}
		f, err := strconv.ParseFloat(numStr, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("invalid numeric literal %q", raw)}
		}
		scaled := f * mult
		if math.IsInf(scaled, 0) || math.IsNaN(scaled) || scaled > float64(math.MaxInt64) || scaled < float64(math.MinInt64) {
			return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("numeric literal %q overflows int64", raw)}
		}
		rounded := math.Round(scaled)
		if math.Abs(scaled-rounded) < 1e-9 && rounded <= float64(math.MaxInt64) {
			if !hasDot {
				// Exact integer multiplication to avoid float64 precision loss for large ints.
				base, ierr := strconv.ParseInt(numStr, 10, 64)
				if ierr != nil {
					return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("numeric literal %q overflows int64", raw)}
				}
				imult := int64(mult)
				if base > math.MaxInt64/imult {
					return token{}, &ParseError{Pos: start, Msg: fmt.Sprintf("numeric literal %q overflows int64", raw)}
				}
				return token{kind: tokInt, raw: raw, pos: start, intVal: base * imult}, nil
			}
			return token{kind: tokInt, raw: raw, pos: start, intVal: int64(rounded)}, nil
		}
		return token{kind: tokFloat, raw: raw, pos: start, floatVal: scaled}, nil

	default:
		return token{}, &ParseError{
			Pos: start,
			Msg: fmt.Sprintf("invalid numeric suffix %q in %q (supported: k, m, b for numbers; ms, s, min, h for durations)", suffix, raw),
		}
	}
}

func scaleToInt64(numStr string, mult float64, hasDot bool) (int64, error) {
	if !hasDot {
		base, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("overflows int64")
		}
		imult := int64(mult)
		if base > math.MaxInt64/imult {
			return 0, fmt.Errorf("overflows int64")
		}
		return base * imult, nil
	}
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("invalid number")
	}
	scaled := math.Round(f * mult)
	if math.IsInf(scaled, 0) || math.IsNaN(scaled) || scaled > float64(math.MaxInt64) || scaled < float64(math.MinInt64) {
		return 0, fmt.Errorf("overflows int64")
	}
	return int64(scaled), nil
}

func (l *lexer) scanIdentOrKeyword(start Pos) token {
	for l.offset < len(l.src) {
		r, _ := l.peek()
		if !isIdentPart(r) {
			break
		}
		l.advance()
	}
	raw := l.src[start.Offset:l.offset]
	switch strings.ToLower(raw) {
	case "and":
		return token{kind: tokAnd, raw: raw, pos: start}
	case "or":
		return token{kind: tokOr, raw: raw, pos: start}
	case "not":
		return token{kind: tokNot, raw: raw, pos: start}
	case "in":
		return token{kind: tokIn, raw: raw, pos: start}
	case "contains":
		return token{kind: tokContains, raw: raw, pos: start}
	case "startswith":
		return token{kind: tokStartsWith, raw: raw, pos: start}
	case "true":
		return token{kind: tokBool, raw: raw, pos: start, boolVal: true}
	case "false":
		return token{kind: tokBool, raw: raw, pos: start, boolVal: false}
	default:
		return token{kind: tokIdent, raw: raw, pos: start}
	}
}

func isIdentStart(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
}

func isIdentPart(r rune) bool {
	return isIdentStart(r) || (r >= '0' && r <= '9')
}
