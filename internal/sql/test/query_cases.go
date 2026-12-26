package test

import (
	_ "embed"
	"fmt"
	"math/rand/v2"
	"regexp"
	"strings"
)

//go:embed testdata/queries.yaml
var fixtures []byte

type suite struct {
	Name, Data, Insert, Missing, Verify string
	Seeds                               []uint64
	Leaves, Branches                    []string
	Setup, Queries                      []query
}
type query struct {
	SQL, SQLite, Restore string
	Args                 []any
	Bindings             [][]any
	Repeat, Prepared     int
	Exec                 bool
}

var token = regexp.MustCompile(`\{[a-z]+\}`)

func (s suite) generate(rng *rand.Rand, text string) string {
	pick := func(a ...string) string { return a[rng.IntN(len(a))] }
	field := pick("n", "g", "cost")
	var tree func(int) string
	tree = func(depth int) string {
		if depth == 0 {
			return strings.ReplaceAll(pick(s.Leaves...), "{digit}", fmt.Sprint(rng.IntN(10)))
		}
		return strings.NewReplacer("{x}", tree(depth-1), "{y}", tree(depth-1)).Replace(pick(s.Branches...))
	}
	return token.ReplaceAllStringFunc(text, func(key string) string {
		switch key {
		case "{n}":
			return fmt.Sprint(rng.IntN(96))
		case "{id}":
			return fmt.Sprint(rng.IntN(56))
		case "{small}":
			return fmt.Sprint(rng.IntN(7) - 3)
		case "{digit}":
			return fmt.Sprint(rng.IntN(10))
		case "{op}":
			return pick("<", ">", "<=", ">=", "=", "!=")
		case "{field}":
			return field
		case "{set}":
			return pick("UNION", "UNION ALL", "EXCEPT", "INTERSECT")
		case "{fn}":
			return pick("sum(n)", "count(cost)", "avg(cost)", "max(n)", "min(cost)", "first_value(n)", "last_value(cost)")
		case "{tree}":
			return tree(2)
		case "{expr}":
			return tree(1)
		}
		return key
	})
}
