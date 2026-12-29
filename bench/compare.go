package main

import (
	"fmt"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
)

const readPattern = "CachedPage|GroupedFilter|BlobDecode|Experiment|ArmBucket|ArmBucketWide|Directory|Direct"
const pairs = 12

// Alternate the first executable so a steady change in host load doesn't
// systematically favor either revision. Each run uses a fresh process.
func compare(base, head string) {
	results := make(map[string][]float64)
	for i := range pairs {
		var runs [2]map[string]float64
		for j := range 2 {
			k := (i + j) % 2
			path := [2]string{base, head}[k]
			cmd := exec.Command(path, "-test.run=^$", "-test.bench=^Benchmark("+readPattern+")$", "-test.benchtime=100ms", "-test.cpu=1")
			cmd.Stderr = os.Stderr
			runs[k] = timings(string(must(cmd.Output())))
		}
		if len(runs[0]) != len(runs[1]) {
			panic("benchmark sets differ")
		}
		for name, ns := range runs[0] {
			if runs[1][name] == 0 || len(results[name]) != i {
				panic("missing benchmark " + name)
			}
			results[name] = append(results[name], runs[1][name]/ns)
		}
	}
	fmt.Println("| Benchmark | Median change | Pairs over +10% |")
	fmt.Println("| --- | ---: | ---: |")
	for _, name := range slices.Sorted(maps.Keys(results)) {
		values := results[name]
		if len(values) != pairs {
			panic("incomplete benchmark " + name)
		}
		change, slower := comparison(values)
		fmt.Printf("| %s | %+.1f%% | %d/%d |\n", name, change, slower, pairs)
		// One-sided sign test. P(X >= 11) = 13/4096 under the null.
		if slower >= 11 {
			fmt.Fprintf(os.Stderr, "::warning::%s was over 10%% slower in %d of %d pairs (median %+.1f%%)\n", name, slower, pairs, change)
		}
	}
}

func timings(output string) map[string]float64 {
	times := make(map[string]float64)
	for line := range strings.Lines(output) {
		fields := strings.Fields(line)
		if len(fields) < 4 || !strings.HasPrefix(fields[0], "Benchmark") || fields[3] != "ns/op" {
			continue
		}
		name := strings.TrimPrefix(fields[0], "Benchmark")
		ns := must(strconv.ParseFloat(fields[2], 64))
		if ns <= 0 || times[name] != 0 {
			panic("invalid benchmark " + name)
		}
		times[name] = ns
	}
	if len(times) == 0 {
		panic("no benchmark samples")
	}
	return times
}

func comparison(values []float64) (float64, int) {
	slices.Sort(values)
	mid := len(values) / 2
	median := (values[mid-1] + values[mid]) / 2
	slower := 0
	for _, ratio := range values {
		if ratio > 1.10 {
			slower++
		}
	}
	return (median - 1) * 100, slower
}
