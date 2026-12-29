package querydsl

import (
	"fmt"
	"strings"
	"time"
)

// EvalRow provides field values and function evaluations for in-memory AST evaluation.
type EvalRow interface {
	// Field returns the value for a schema field name. Return (nil, false) for NULL/missing values.
	Field(name string) (any, bool)
	// Call evaluates a schema function such as has_emote, emote_users, emote_share, emote_lift, or emote_top.
	Call(name string, args []any) (any, error)
}

// MapRow is a convenience EvalRow backed by maps and slices, with built-in support
// for the standard emote functions (has_emote, emote_users, emote_share, emote_lift, emote_top).
type MapRow struct {
	Fields         map[string]any
	EmoteCounts    map[string]int
	EmoteLifts     map[string]float64
	UniqueChatters int
	TopEmotes      []string
	Funcs          map[string]func(args []any) (any, error)
}

func (m MapRow) Field(name string) (any, bool) {
	if m.Fields == nil {
		return nil, false
	}
	v, ok := m.Fields[name]
	if !ok || v == nil {
		return nil, false
	}
	return v, true
}

func (m MapRow) Call(name string, args []any) (any, error) {
	if m.Funcs != nil {
		if fn, ok := m.Funcs[name]; ok {
			return fn(args)
		}
	}
	switch name {
	case "has_emote":
		if len(args) != 1 {
			return nil, fmt.Errorf("has_emote expects 1 arg, got %d", len(args))
		}
		code, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("has_emote expects string arg")
		}
		if m.EmoteCounts == nil {
			return false, nil
		}
		_, exists := m.EmoteCounts[code]
		return exists, nil

	case "emote_users":
		if len(args) != 1 {
			return nil, fmt.Errorf("emote_users expects 1 arg, got %d", len(args))
		}
		code, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("emote_users expects string arg")
		}
		return int64(m.EmoteCounts[code]), nil

	case "emote_share":
		if len(args) != 1 {
			return nil, fmt.Errorf("emote_share expects 1 arg, got %d", len(args))
		}
		code, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("emote_share expects string arg")
		}
		uc := m.UniqueChatters
		if uc <= 0 && m.Fields != nil {
			if raw, exists := m.Fields["unique_chatters"]; exists {
				if n, ok := toInt64(raw); ok {
					uc = int(n)
				}
			}
		}
		if uc <= 0 {
			return 0.0, nil
		}
		return float64(m.EmoteCounts[code]) / float64(uc), nil

	case "emote_lift":
		if len(args) != 1 {
			return nil, fmt.Errorf("emote_lift expects 1 arg, got %d", len(args))
		}
		code, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("emote_lift expects string arg")
		}
		if m.EmoteLifts == nil {
			return 0.0, nil
		}
		return m.EmoteLifts[code], nil

	case "emote_top":
		if len(args) != 2 {
			return nil, fmt.Errorf("emote_top expects 2 args, got %d", len(args))
		}
		code, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("emote_top expects string first arg")
		}
		n, ok := toInt64(args[1])
		if !ok {
			return nil, fmt.Errorf("emote_top expects int second arg")
		}
		if n <= 0 || len(m.TopEmotes) == 0 {
			return false, nil
		}
		limit := int(n)
		if limit > len(m.TopEmotes) {
			limit = len(m.TopEmotes)
		}
		for i := 0; i < limit; i++ {
			if m.TopEmotes[i] == code {
				return true, nil
			}
		}
		return false, nil

	default:
		return nil, fmt.Errorf("querydsl: eval: unknown function %q", name)
	}
}

type triBool uint8

const (
	triFalse triBool = iota
	triTrue
	triUnknown
)

// Eval evaluates a parsed (and optionally type-checked) AST against row using
// SQL-consistent 3-valued NULL logic (UNKNOWN evaluates to false at top level).
func Eval(expr Expr, row EvalRow) (bool, error) {
	if expr == nil {
		return true, nil
	}
	res, err := evalBool(expr, row)
	if err != nil {
		return false, err
	}
	return res == triTrue, nil
}

// EvalString parses, type-checks against entity, and evaluates input against row.
func EvalString(entity, input string, row EvalRow) (bool, error) {
	expr, err := ParseAndCheck(entity, input)
	if err != nil {
		return false, err
	}
	return Eval(expr, row)
}

func evalBool(expr Expr, row EvalRow) (triBool, error) {
	switch n := expr.(type) {
	case *EmptyExpr:
		return triTrue, nil

	case *BinaryExpr:
		left, err := evalBool(n.Left, row)
		if err != nil {
			return triFalse, err
		}
		if n.Op == OpAnd {
			if left == triFalse {
				return triFalse, nil
			}
			right, err := evalBool(n.Right, row)
			if err != nil {
				return triFalse, err
			}
			if right == triFalse {
				return triFalse, nil
			}
			if left == triTrue && right == triTrue {
				return triTrue, nil
			}
			return triUnknown, nil
		}
		// OpOr
		if left == triTrue {
			return triTrue, nil
		}
		right, err := evalBool(n.Right, row)
		if err != nil {
			return triFalse, err
		}
		if right == triTrue {
			return triTrue, nil
		}
		if left == triFalse && right == triFalse {
			return triFalse, nil
		}
		return triUnknown, nil

	case *UnaryExpr:
		inner, err := evalBool(n.Expr, row)
		if err != nil {
			return triFalse, err
		}
		switch inner {
		case triTrue:
			return triFalse, nil
		case triFalse:
			return triTrue, nil
		default:
			return triUnknown, nil
		}

	case *CompareExpr:
		return evalCompare(n, row)

	case *InExpr:
		return evalIn(n, row)

	default:
		val, ok, err := evalValue(expr, row)
		if err != nil {
			return triFalse, err
		}
		if !ok || val == nil {
			return triUnknown, nil
		}
		b, ok := val.(bool)
		if !ok {
			return triFalse, fmt.Errorf("querydsl: eval: expected bool value, got %T", val)
		}
		if b {
			return triTrue, nil
		}
		return triFalse, nil
	}
}

func evalValue(expr Expr, row EvalRow) (any, bool, error) {
	switch n := expr.(type) {
	case *LiteralExpr:
		return n.Value, true, nil

	case *IdentExpr:
		if row == nil {
			return nil, false, nil
		}
		v, ok := row.Field(n.Name)
		if !ok || v == nil {
			return nil, false, nil
		}
		nv := normalizeValue(v)
		if nv == nil {
			return nil, false, nil
		}
		return nv, true, nil

	case *CallExpr:
		if row == nil {
			return nil, false, fmt.Errorf("querydsl: eval: nil row for function %q", n.Name)
		}
		args := make([]any, len(n.Args))
		for i, a := range n.Args {
			v, ok, err := evalValue(a, row)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				args[i] = nil
			} else {
				args[i] = v
			}
		}
		v, err := row.Call(n.Name, args)
		if err != nil {
			return nil, false, err
		}
		if v == nil {
			return nil, false, nil
		}
		return normalizeValue(v), true, nil

	default:
		res, err := evalBool(expr, row)
		if err != nil {
			return nil, false, err
		}
		if res == triUnknown {
			return nil, false, nil
		}
		return res == triTrue, true, nil
	}
}

func evalCompare(n *CompareExpr, row EvalRow) (triBool, error) {
	lv, lok, err := evalValue(n.Left, row)
	if err != nil {
		return triFalse, err
	}
	rv, rok, err := evalValue(n.Right, row)
	if err != nil {
		return triFalse, err
	}
	if !lok || !rok || lv == nil || rv == nil {
		return triUnknown, nil
	}

	if n.Op == OpContains || n.Op == OpStartsWith {
		ls, lok := lv.(string)
		rs, rok := rv.(string)
		if !lok || !rok {
			return triFalse, fmt.Errorf("querydsl: eval: %q requires strings, got %T and %T", n.Op, lv, rv)
		}
		lsLower := strings.ToLower(ls)
		rsLower := strings.ToLower(rs)
		var matched bool
		if n.Op == OpContains {
			matched = strings.Contains(lsLower, rsLower)
		} else {
			matched = strings.HasPrefix(lsLower, rsLower)
		}
		return boolToTri(matched), nil
	}

	// Support evaluating unchecked ASTs where ISO date strings weren't pre-coerced.
	if _, isTime := lv.(time.Time); isTime {
		if rs, ok := rv.(string); ok {
			t, perr := parseDateLiteral(rs)
			if perr != nil {
				return triFalse, perr
			}
			rv = t
		}
	} else if _, isTime := rv.(time.Time); isTime {
		if ls, ok := lv.(string); ok {
			t, perr := parseDateLiteral(ls)
			if perr != nil {
				return triFalse, perr
			}
			lv = t
		}
	}

	cmp, ordered, err := compareValues(lv, rv)
	if err != nil {
		return triFalse, err
	}

	switch n.Op {
	case OpEq:
		return boolToTri(cmp == 0), nil
	case OpNeq:
		return boolToTri(cmp != 0), nil
	case OpLt:
		if !ordered {
			return triFalse, fmt.Errorf("querydsl: eval: operator %q not supported for %T and %T", n.Op, lv, rv)
		}
		return boolToTri(cmp < 0), nil
	case OpLte:
		if !ordered {
			return triFalse, fmt.Errorf("querydsl: eval: operator %q not supported for %T and %T", n.Op, lv, rv)
		}
		return boolToTri(cmp <= 0), nil
	case OpGt:
		if !ordered {
			return triFalse, fmt.Errorf("querydsl: eval: operator %q not supported for %T and %T", n.Op, lv, rv)
		}
		return boolToTri(cmp > 0), nil
	case OpGte:
		if !ordered {
			return triFalse, fmt.Errorf("querydsl: eval: operator %q not supported for %T and %T", n.Op, lv, rv)
		}
		return boolToTri(cmp >= 0), nil
	default:
		return triFalse, fmt.Errorf("querydsl: eval: unsupported operator %q", n.Op)
	}
}

func evalIn(n *InExpr, row EvalRow) (triBool, error) {
	if len(n.Values) == 0 {
		if n.Negated {
			return triTrue, nil
		}
		return triFalse, nil
	}
	lv, lok, err := evalValue(n.Left, row)
	if err != nil {
		return triFalse, err
	}
	if !lok || lv == nil {
		return triUnknown, nil
	}

	found := false
	for _, lit := range n.Values {
		rv := lit.Value
		if _, isTime := lv.(time.Time); isTime {
			if rs, ok := rv.(string); ok {
				t, perr := parseDateLiteral(rs)
				if perr != nil {
					return triFalse, perr
				}
				rv = t
			}
		}
		cmp, _, err := compareValues(lv, rv)
		if err != nil {
			return triFalse, err
		}
		if cmp == 0 {
			found = true
			break
		}
	}
	if n.Negated {
		return boolToTri(!found), nil
	}
	return boolToTri(found), nil
}

func compareValues(a, b any) (int, bool, error) {
	// Numeric comparison (int64 / float64)
	if ai, aIsInt := toInt64(a); aIsInt {
		if bi, bIsInt := toInt64(b); bIsInt {
			switch {
			case ai < bi:
				return -1, true, nil
			case ai > bi:
				return 1, true, nil
			default:
				return 0, true, nil
			}
		}
		if bf, bIsFloat := toFloat64(b); bIsFloat {
			af := float64(ai)
			switch {
			case af < bf:
				return -1, true, nil
			case af > bf:
				return 1, true, nil
			default:
				return 0, true, nil
			}
		}
	}
	if af, aIsFloat := toFloat64(a); aIsFloat {
		if bf, bIsFloat := toFloat64(b); bIsFloat {
			switch {
			case af < bf:
				return -1, true, nil
			case af > bf:
				return 1, true, nil
			default:
				return 0, true, nil
			}
		}
	}

	// String comparison (equality only)
	if as, ok := a.(string); ok {
		if bs, ok := b.(string); ok {
			if as == bs {
				return 0, false, nil
			}
			return 1, false, nil
		}
	}

	// Bool comparison (equality only)
	if ab, ok := a.(bool); ok {
		if bb, ok := b.(bool); ok {
			if ab == bb {
				return 0, false, nil
			}
			return 1, false, nil
		}
	}

	// Date/Time comparison (ordered)
	if at, ok := a.(time.Time); ok {
		if bt, ok := b.(time.Time); ok {
			switch {
			case at.Before(bt):
				return -1, true, nil
			case at.After(bt):
				return 1, true, nil
			default:
				return 0, true, nil
			}
		}
	}

	return 0, false, fmt.Errorf("querydsl: eval: incompatible types %T and %T", a, b)
}

func normalizeValue(v any) any {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float32:
		return float64(x)
	case float64:
		return x
	case *int:
		if x == nil {
			return nil
		}
		return int64(*x)
	case *int64:
		if x == nil {
			return nil
		}
		return *x
	case *float64:
		if x == nil {
			return nil
		}
		return *x
	case *string:
		if x == nil {
			return nil
		}
		return *x
	case *bool:
		if x == nil {
			return nil
		}
		return *x
	case *time.Time:
		if x == nil {
			return nil
		}
		return x.UTC()
	case time.Time:
		return x.UTC()
	default:
		return v
	}
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		return int64(x), true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		return int64(x), true
	default:
		return 0, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float32:
		return float64(x), true
	case float64:
		return x, true
	default:
		if i, ok := toInt64(v); ok {
			return float64(i), true
		}
		return 0, false
	}
}

func boolToTri(b bool) triBool {
	if b {
		return triTrue
	}
	return triFalse
}
