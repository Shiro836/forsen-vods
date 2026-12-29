package querydsl

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// LogicOp represents a binary logical operator.
type LogicOp string

const (
	OpAnd LogicOp = "&&"
	OpOr  LogicOp = "||"
)

// CompareOp represents a binary comparison operator.
type CompareOp string

const (
	OpEq         CompareOp = "=="
	OpNeq        CompareOp = "!="
	OpLt         CompareOp = "<"
	OpLte        CompareOp = "<="
	OpGt         CompareOp = ">"
	OpGte        CompareOp = ">="
	OpContains   CompareOp = "contains"
	OpStartsWith CompareOp = "startswith"
)

// Expr is a node in the Filter DSL abstract syntax tree.
type Expr interface {
	exprNode()
	Position() Pos
}

// EmptyExpr represents an empty/whitespace-only query that matches all rows.
type EmptyExpr struct {
	Pos Pos
}

func (*EmptyExpr) exprNode()       {}
func (e *EmptyExpr) Position() Pos { return e.Pos }

// BinaryExpr represents a logical AND or OR expression.
type BinaryExpr struct {
	Pos   Pos
	Op    LogicOp
	Left  Expr
	Right Expr
}

func (*BinaryExpr) exprNode()       {}
func (e *BinaryExpr) Position() Pos { return e.Pos }

// UnaryExpr represents a logical NOT expression.
type UnaryExpr struct {
	Pos  Pos
	Expr Expr
}

func (*UnaryExpr) exprNode()       {}
func (e *UnaryExpr) Position() Pos { return e.Pos }

// CompareExpr represents a binary comparison (==, !=, <, <=, >, >=, contains, startswith).
type CompareExpr struct {
	Pos   Pos
	Op    CompareOp
	Left  Expr
	Right Expr
}

func (*CompareExpr) exprNode()       {}
func (e *CompareExpr) Position() Pos { return e.Pos }

// InExpr represents an `in [...]` or `not in [...]` membership test.
type InExpr struct {
	Pos     Pos
	Negated bool
	Left    Expr
	Values  []*LiteralExpr
}

func (*InExpr) exprNode()       {}
func (e *InExpr) Position() Pos { return e.Pos }

// CallExpr represents a function invocation such as has_emote("LULE").
type CallExpr struct {
	Pos  Pos
	Name string
	Args []Expr
}

func (*CallExpr) exprNode()       {}
func (e *CallExpr) Position() Pos { return e.Pos }

// IdentExpr represents a field identifier reference.
type IdentExpr struct {
	Pos  Pos
	Name string
}

func (*IdentExpr) exprNode()       {}
func (e *IdentExpr) Position() Pos { return e.Pos }

// LiteralExpr represents a typed constant value.
// Value holds int64 (TypeInt), float64 (TypeFloat), string (TypeString),
// bool (TypeBool), or time.Time (TypeDate, coerced during type-checking).
type LiteralExpr struct {
	Pos        Pos
	Type       ValueType
	Value      any
	Raw        string
	IsDuration bool
}

func (*LiteralExpr) exprNode()       {}
func (e *LiteralExpr) Position() Pos { return e.Pos }

// FormatAST renders expr as a clean indented tree for the Admin AST Inspector UI.
func FormatAST(expr Expr) string {
	if expr == nil {
		return "MATCH_ALL"
	}
	var b strings.Builder
	writeAST(&b, expr, 0)
	return strings.TrimRight(b.String(), "\n")
}

func isEmptyExpr(e Expr) bool {
	if e == nil {
		return true
	}
	_, ok := e.(*EmptyExpr)
	return ok
}

// And composes two AST expressions with logical AND.
// If either operand is nil or *EmptyExpr, the other operand is returned.
func And(a, b Expr) Expr {
	if isEmptyExpr(a) {
		return b
	}
	if isEmptyExpr(b) {
		return a
	}
	return &BinaryExpr{
		Pos:   a.Position(),
		Op:    OpAnd,
		Left:  a,
		Right: b,
	}
}

func writeAST(b *strings.Builder, expr Expr, indent int) {
	prefix := strings.Repeat("  ", indent)
	switch n := expr.(type) {
	case *EmptyExpr:
		b.WriteString(prefix)
		b.WriteString("MATCH_ALL\n")
	case *BinaryExpr:
		b.WriteString(prefix)
		if n.Op == OpAnd {
			b.WriteString("AND\n")
		} else {
			b.WriteString("OR\n")
		}
		writeAST(b, n.Left, indent+1)
		writeAST(b, n.Right, indent+1)
	case *UnaryExpr:
		b.WriteString(prefix)
		b.WriteString("NOT\n")
		writeAST(b, n.Expr, indent+1)
	case *CompareExpr:
		b.WriteString(prefix)
		fmt.Fprintf(b, "CMP %s\n", n.Op)
		writeAST(b, n.Left, indent+1)
		writeAST(b, n.Right, indent+1)
	case *InExpr:
		b.WriteString(prefix)
		if n.Negated {
			b.WriteString("NOT_IN\n")
		} else {
			b.WriteString("IN\n")
		}
		writeAST(b, n.Left, indent+1)
		b.WriteString(strings.Repeat("  ", indent+1))
		b.WriteString("LIST\n")
		for _, v := range n.Values {
			writeAST(b, v, indent+2)
		}
	case *CallExpr:
		b.WriteString(prefix)
		fmt.Fprintf(b, "CALL %s\n", n.Name)
		for _, arg := range n.Args {
			writeAST(b, arg, indent+1)
		}
	case *IdentExpr:
		b.WriteString(prefix)
		fmt.Fprintf(b, "IDENT %s\n", n.Name)
	case *LiteralExpr:
		b.WriteString(prefix)
		fmt.Fprintf(b, "%s %s\n", strings.ToUpper(string(n.Type)), formatLiteral(n))
	default:
		b.WriteString(prefix)
		fmt.Fprintf(b, "UNKNOWN(%T)\n", expr)
	}
}

func formatLiteral(lit *LiteralExpr) string {
	switch lit.Type {
	case TypeString:
		return strconv.Quote(lit.Value.(string))
	case TypeInt:
		if lit.IsDuration {
			return fmt.Sprintf("%dms", lit.Value.(int64))
		}
		return strconv.FormatInt(lit.Value.(int64), 10)
	case TypeFloat:
		return strconv.FormatFloat(lit.Value.(float64), 'g', -1, 64)
	case TypeBool:
		return strconv.FormatBool(lit.Value.(bool))
	case TypeDate:
		if t, ok := lit.Value.(time.Time); ok {
			return strconv.Quote(t.UTC().Format(time.RFC3339))
		}
		return fmt.Sprint(lit.Value)
	default:
		return fmt.Sprint(lit.Value)
	}
}
