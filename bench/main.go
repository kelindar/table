package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"regexp"
	"strings"

	"github.com/kelindar/bench"
	"go.yaml.in/yaml/v3"
)

const usage = `Run from table/bench:
  go run .                          compare quick cases with bench.gob
  go run . -bench sql/ -n           filter by prefix without saving
  go run . list                     list cases, packages and SQL fixtures
  go run . go [pattern] [flags]     run Go benchmarks across modules
  go run . sqlite [prefix] [flags]  compare SQL fixtures with SQLite
  go run . all                      run all three suites`

func main() {
	log.SetFlags(0)
	flag.Usage = func() { fmt.Fprintln(os.Stderr, usage) }
	// kelindar/bench reads these flags from the command line.
	flag.String("bench", "", "quick case prefix")
	flag.Bool("n", false, "do not save results")
	flag.Parse()
	args := flag.Args()
	mode := flag.Arg(0)
	if len(args) > 1 && mode != "go" && mode != "sqlite" {
		log.Fatal(usage)
	}
	switch mode {
	case "":
		quick()
		fmt.Println("\nMore benchmarks: go run . list")
	case "list":
		fmt.Println("Quick")
		cases(nil, func(name string, _ func(int), _ ...int) { fmt.Println(" ", name) })
		for _, dir := range []string{".", ".."} {
			list(dir)
		}
		listSQLite()
	case "go":
		native(args[1:])
	case "sqlite":
		sqlite(args[1:])
	case "all":
		quick()
		native(nil)
		sqlite(nil)
	default:
		log.Fatal(usage)
	}
}

func quick() {
	withFixture(func(f *fixture) {
		bench.Run(func(b *bench.B) {
			cases(f, func(name string, op func(int), batch ...int) {
				if len(batch) == 0 {
					b.Run(name, op)
				} else {
					b.RunN(name, func(i int) int { op(i); return batch[0] })
				}
				check(f.store.Flush(f.ctx))
			})
		})
	})
}

func native(args []string) {
	pattern := "."
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		pattern, args = args[0], args[1:]
	}
	for _, dir := range []string{".", ".."} {
		goTest(dir, append([]string{"-p=1", "-run=^$", "-benchmem", "-timeout=30m", "-bench=" + pattern, "./..."}, args...)...)
	}
}

const referenceDir = "../internal/sql/test"

// Read just the fixture metadata. Listing needs no SQLite build.
func listSQLite() {
	var suites []struct {
		Name    string
		Seeds   []uint64
		Queries []struct{}
	}
	check(yaml.Unmarshal(must(os.ReadFile(referenceDir+"/testdata/queries.yaml")), &suites))
	fmt.Printf("\n  %-20s %7s  %s\n", "SQLite suite", "Queries", "Seeds")
	for _, s := range suites {
		if len(s.Seeds) == 0 {
			s.Seeds = []uint64{0}
		}
		fmt.Printf("  %-20s %7d  %v\n", s.Name, len(s.Queries), s.Seeds)
	}
}

func sqlite(args []string) {
	// Keep earlier statements in the suite. Writes can depend on their effects.
	pattern := "^TestSQLite$"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		suite, _, _ := strings.Cut(args[0], "/")
		pattern += "/^" + regexp.QuoteMeta(suite)
		args[0] = "-sqlfilter=" + args[0]
	}
	goTest(referenceDir, append([]string{"-run=" + pattern, "-count=1", "-timeout=30m", "-v", "-args", "-sqlbench"}, args...)...)
}

// Keep Go's native output, including workload-specific metrics for benchstat.
func goTest(dir string, args ...string) {
	cmd := exec.Command("go", append([]string{"test"}, args...)...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		log.Fatalf("go test in %s: %v", dir, err)
	}
}

// Ask Go which benchmarks are built on this platform. No second registry.
func list(dir string) {
	cmd := exec.Command("go", "test", "-json", "-list=^Benchmark", "./...")
	cmd.Dir, cmd.Stderr = dir, os.Stderr
	out, err := cmd.Output()
	if err != nil {
		log.Fatalf("%s: %v\n%s", dir, err, out)
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	var prev string
	for dec.More() {
		var event struct{ Package, Output string }
		check(dec.Decode(&event))
		name, ok := strings.CutPrefix(event.Output, "Benchmark")
		if !ok {
			continue
		}
		if event.Package != prev {
			fmt.Println("\n" + strings.TrimPrefix(event.Package, "github.com/kelindar/"))
			prev = event.Package
		}
		fmt.Print("  ", name)
	}
}
