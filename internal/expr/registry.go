package expr

import (
	"fmt"
	"iter"
	"math"
	"strings"

	"github.com/kelindar/table/internal/sql/function"
	sql "github.com/rqlite/sql"
)

type evaluatorFunc func([]any) (any, error)
type bindFunc func(*translator, string, []term) (term, error)
type scalarDef struct {
	min, max int
	kind     string
	eval     evaluatorFunc
	bind     bindFunc
	special  func(*translator, *sql.Call) (term, error)
	vector   bool
	clock    bool
}

var scalars function.Registry[scalarDef]

// ScalarFunctions exposes signatures without exposing mutable handlers.
func ScalarFunctions() iter.Seq[function.Signature] { return scalars.All() }
func VectorFunction(name string) bool               { f := scalars.Lookup(name); return f != nil && f.vector }

// A strict function receives non-NULL values and automatically propagates
// NULL. Use a binder for type-dependent results or lazy evaluation.
func strict(min, max int, eval evaluatorFunc) scalarDef {
	return scalarDef{min: min, max: max, eval: eval}
}
func bound(min, max int, bind bindFunc) scalarDef { return scalarDef{min: min, max: max, bind: bind} }
func named(name string, fn func(string, []any) (any, error)) evaluatorFunc {
	return func(a []any) (any, error) { return fn(name, a) }
}

func init() {
	add := func(name, args, returns string, f scalarDef) {
		f.kind = returns
		if returns == "real" {
			f.kind = "number"
		}
		if returns == "datetime" {
			f.kind = "date"
		}
		scalars.Add(name, args, returns, f)
	}
	// Families share an evaluator. Capture the operation once at registration.
	family := func(name, args, returns string, min, max int, fn func(string, []any) (any, error)) {
		f := strict(min, max, named(name, fn))
		add(name, args, returns, f)
	}
	clock := func(name, args, returns string, min int) {
		add(name, args, returns, scalarDef{min: min, max: -1, clock: true, eval: named(name, dateCall)})
	}
	add("abs", "number", "number", bound(1, 1, bindMath))
	add("acos", "number", "real", unaryMath(math.Acos))
	add("asin", "number", "real", unaryMath(math.Asin))
	add("atan", "number", "real", unaryMath(math.Atan))
	add("atan2", "number, number", "real", binaryMath(math.Atan2))
	family("base64", "text or blob", "text", 1, 1, stringCall)
	add("ceil", "number", "real", unaryMath(math.Ceil))
	add("ceiling", "number", "real", unaryMath(math.Ceil))
	add("coalesce", "value, ...", "value", scalarDef{min: 2, max: -1, special: (*translator).special})
	add("concat", "value, ...", "text", bound(1, -1, bindConcat))
	add("concat_ws", "separator, value, ...", "text", bound(2, -1, bindConcat))
	add("cos", "number", "real", unaryMath(math.Cos))
	add("cosine_distance", "vector, query", "real", scalarDef{vector: true})
	add("cosine_similarity", "vector, query", "real", scalarDef{vector: true})
	clock("date", "date, modifiers...", "text", 1)
	family("date_add", "unit, date, amount", "datetime", 3, 3, calendar)
	family("date_diff", "unit, start, end", "integer", 3, 3, calendar)
	family("date_part", "unit, date", "integer", 2, 2, calendar)
	family("date_trunc", "unit, date", "datetime", 2, 2, calendar)
	clock("datetime", "date, modifiers...", "datetime", 1)
	add("degrees", "number", "real", unaryMath(func(x float64) float64 { return x * 180 / math.Pi }))
	add("dot_product", "vector, query", "real", scalarDef{vector: true})
	add("exp", "number", "real", unaryMath(math.Exp))
	add("floor", "number", "real", unaryMath(math.Floor))
	add("greatest", "value, ...", "value", bound(1, -1, bindExtremum))
	family("hex", "text or blob", "text", 1, 1, stringCall)
	add("if", "boolean, value, fallback", "value", scalarDef{min: 3, max: 3, special: (*translator).special})
	add("ifnull", "value, value", "value", scalarDef{min: 2, max: 2, special: (*translator).special})
	add("iif", "boolean, value, fallback", "value", scalarDef{min: 3, max: 3, special: (*translator).special})
	family("instr", "text, substring", "integer", 2, 2, stringCall)
	add("json_array", "values...", "json", bound(0, -1, (*translator).document))
	family("json_array_length", "document [, path]", "integer", 1, 2, jsonCall)
	family("json_contains", "document, candidate", "boolean", 2, 2, jsonQuery)
	family("json_exists", "document, path", "boolean", 2, 2, jsonQuery)
	add("json_extract", "document, path", "scalar", bound(2, 2, func(t *translator, name string, args []term) (term, error) {
		return t.extract(name, "scalar", args), nil
	}))
	add("json_insert", "document, path, value, ...", "json", bound(3, -1, (*translator).document))
	family("json_keys", "document", "json", 1, 1, jsonQuery)
	add("json_object", "key, value, ...", "json", bound(0, -1, (*translator).document))
	add("json_patch", "document, patch", "json", bound(2, 2, (*translator).document))
	add("json_remove", "document, path, ...", "json", bound(2, -1, (*translator).document))
	add("json_replace", "document, path, value, ...", "json", bound(3, -1, (*translator).document))
	add("json_set", "document, path, value, ...", "json", bound(3, -1, (*translator).document))
	family("json_type", "document [, path]", "text", 1, 2, jsonCall)
	family("json_valid", "document", "boolean", 1, 1, jsonCall)
	clock("julianday", "date, modifiers...", "real", 1)
	add("l2_distance", "vector, query", "real", scalarDef{vector: true})
	add("least", "value, ...", "value", bound(1, -1, bindExtremum))
	family("left", "text, count", "text", 2, 2, stringCall)
	add("length", "text or blob", "integer", scalarDef{min: 1, max: 1, special: (*translator).special})
	add("ln", "number", "real", unaryMath(math.Log))
	add("log", "[base, ]number", "real", numericCall(1, 2, logarithm))
	add("log10", "number", "real", unaryMath(math.Log10))
	add("lower", "text", "text", scalarDef{min: 1, max: 1, special: (*translator).special})
	family("lpad", "text, length [, padding]", "text", 2, 3, stringCall)
	add("ltrim", "text [, characters]", "text", bound(1, 2, bindText))
	add("mod", "number, number", "real", binaryMath(math.Mod))
	add("nullif", "value, value", "value", scalarDef{min: 2, max: 2, special: (*translator).special})
	family("octet_length", "text or blob", "integer", 1, 1, stringCall)
	add("pi", "", "real", bound(0, 0, bindPi))
	add("pow", "number, number", "real", binaryMath(math.Pow))
	add("power", "number, number", "real", binaryMath(math.Pow))
	add("radians", "number", "real", unaryMath(func(x float64) float64 { return x * math.Pi / 180 }))
	family("repeat", "text, count", "text", 2, 2, stringCall)
	add("replace", "text, old, new", "text", bound(3, 3, bindText))
	family("reverse", "text", "text", 1, 1, stringCall)
	family("right", "text, count", "text", 2, 2, stringCall)
	add("round", "number [, digits]", "real", bound(1, 2, bindMath))
	family("rpad", "text, length [, padding]", "text", 2, 3, stringCall)
	add("rtrim", "text [, characters]", "text", bound(1, 2, bindText))
	add("sign", "number", "integer", strict(1, 1, signCall))
	add("sin", "number", "real", unaryMath(math.Sin))
	family("split_part", "text, separator, index", "text", 3, 3, stringCall)
	add("sqrt", "number", "real", unaryMath(math.Sqrt))
	clock("strftime", "format, date, modifiers...", "text", 2)
	add("substr", "text, start [, length]", "text", bound(2, 3, bindText))
	add("substring", "text, start [, length]", "text", bound(2, 3, bindText))
	add("tan", "number", "real", unaryMath(math.Tan))
	clock("time", "date, modifiers...", "text", 1)
	family("timediff", "date, date", "text", 2, 2, calendar)
	add("trim", "text [, characters]", "text", bound(1, 2, bindText))
	add("trunc", "number", "real", unaryMath(math.Trunc))
	add("try_cast", "value AS type", "type", scalarDef{min: 1, max: 1, special: (*translator).special})
	family("unbase64", "text", "blob", 1, 1, stringCall)
	family("unhex", "text", "blob", 1, 1, stringCall)
	clock("unixepoch", "date, modifiers...", "integer", 1)
	add("upper", "text", "text", scalarDef{min: 1, max: 1, special: (*translator).special})
	add("vector_dimensions", "vector", "integer", scalarDef{vector: true})
	add("vector_norm", "vector", "real", scalarDef{vector: true})
	add("vector_normalize", "vector", "vector", scalarDef{vector: true})
}

func (t *translator) function(n *sql.Call) (term, error) {
	name := strings.ToLower(n.Name.Name)
	if name == "__try_cast" {
		name = "try_cast"
	}
	f := scalars.Lookup(name)
	if f == nil || f.vector {
		var choices []string
		for def := range scalars.All() {
			choices = append(choices, def.Name)
		}
		return term{}, fmt.Errorf("unsupported function %q%s", name, Suggest(name, choices))
	}
	if len(n.Args) < f.min || f.max >= 0 && len(n.Args) > f.max {
		return term{}, fmt.Errorf("wrong argument count for %s", name)
	}
	if f.special != nil {
		return f.special(t, n)
	}
	args := make([]term, len(n.Args))
	for i, x := range n.Args {
		if f.clock {
			if lit, ok := x.(*sql.StringLit); ok && strings.EqualFold(lit.Value, "now") && (name == "strftime" && i == 1 || name != "strftime" && i == 0) {
				x = &sql.TimestampLit{Value: "CURRENT_TIMESTAMP"}
			}
		}
		v, err := t.translate(x)
		if err != nil {
			return term{}, err
		}
		args[i] = v
	}
	if f.bind != nil {
		return f.bind(t, name, args)
	}
	return t.invoke(f.kind, args, f.eval), nil
}

func bindPi(*translator, string, []term) (term, error) {
	return term{kind: "number", node: constant(float64(math.Pi))}, nil
}
