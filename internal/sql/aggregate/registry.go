package aggregate

import (
	"iter"

	"github.com/kelindar/table/internal/sql/function"
	"github.com/kelindar/table/internal/sql/record"
)

type inputKind uint8

const (
	anyInput inputKind = iota
	orderedInput
	numericInput
	boolInput
	pairInput
	quantileInput
	jsonInput
	concatInput
)

type reducer struct {
	op, returns string
	onEmpty     bool
	input       inputKind
	step        func(*accumulator, aggregate, record.Value) error
	finish      func(*accumulator, aggregate) any
}

var reducers function.Registry[reducer]

func Functions() iter.Seq[function.Signature] { return reducers.All() }
func Name(name string) string {
	if def := reducers.Lookup(name); def != nil {
		return def.op
	}
	return ""
}

// Nullable reports whether an aggregate can yield NULL on empty input.
func Nullable(name string) (bool, bool) {
	def := reducers.Lookup(name)
	if def == nil {
		return false, false
	}
	return !def.onEmpty, true
}

func init() {
	add := func(name, args, returns string, input inputKind, step func(*accumulator, aggregate, record.Value) error, finish func(*accumulator, aggregate) any) *reducer {
		reducers.Add(name, args, returns, reducer{op: name, returns: returns, input: input, step: step, finish: finish})
		return reducers.Lookup(name)
	}
	add("count", "* or value", "integer", anyInput, nil, finishCount).onEmpty = true
	add("count_if", "boolean", "integer", boolInput, nil, finishCount).onEmpty = true
	add("bool_and", "boolean", "boolean", boolInput, addBool, nil)
	add("bool_or", "boolean", "boolean", boolInput, addBool, nil)
	add("sum", "number", "number", numericInput, addSum, nil)
	add("avg", "number", "real", numericInput, addSum, finishAverage)
	add("total", "number", "real", numericInput, addSum, finishTotal).onEmpty = true
	add("variance", "number", "real", numericInput, addVariance, finishVariance)
	add("var_pop", "number", "real", numericInput, addVariance, finishVariance)
	add("var_samp", "number", "real", numericInput, addVariance, finishVariance)
	add("stddev", "number", "real", numericInput, addVariance, finishVariance)
	add("stddev_pop", "number", "real", numericInput, addVariance, finishVariance)
	add("stddev_samp", "number", "real", numericInput, addVariance, finishVariance)
	add("median", "number", "real", quantileInput, addSample, finishQuantile)
	add("percentile", "number, percent", "real", quantileInput, addSample, finishQuantile)
	add("percentile_disc", "number, fraction", "real", quantileInput, addSample, finishQuantile)
	add("percentile_cont", "number, fraction", "real", quantileInput, addSample, finishQuantile)
	add("group_concat", "value [, separator]", "text", concatInput, addText, finishText)
	reducers.Add("string_agg", "value [, separator]", "text", *reducers.Lookup("group_concat"))
	add("json_group_array", "value", "json", jsonInput, addJSON, finishJSON).onEmpty = true
	add("json_group_object", "key, value", "json", jsonInput, addJSON, finishJSON).onEmpty = true
	add("mode", "value", "value", anyInput, addMode, nil)
	add("any_value", "value", "value", anyInput, addFirst, nil)
	add("min", "value", "value", orderedInput, addExtremum, nil)
	add("max", "value", "value", orderedInput, addExtremum, nil)
	add("arg_max", "value, key", "value", pairInput, nil, nil)
	add("arg_min", "value, key", "value", pairInput, nil, nil)
	add("weighted_avg", "number, weight", "real", pairInput, nil, finishWeighted)
	add("corr", "number, number", "real", pairInput, nil, finishPair)
	add("covar_pop", "number, number", "real", pairInput, nil, finishPair)
	add("covar_samp", "number, number", "real", pairInput, nil, finishPair)
}
func finishCount(s *accumulator, _ aggregate) any   { return s.count }
func finishTotal(s *accumulator, _ aggregate) any   { return s.Real }
func finishText(s *accumulator, _ aggregate) any    { return string(s.data) }
func finishAverage(s *accumulator, _ aggregate) any { return s.Real / float64(s.count) }
