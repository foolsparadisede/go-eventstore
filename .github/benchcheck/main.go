// Command benchcheck fails when benchstat's CSV comparison of two benchmark
// runs shows a statistically significant regression above a threshold.
//
//	benchstat -format csv base.txt head.txt | go run ./.github/benchcheck
//
// benchstat reports a delta only when the difference is significant (it
// prints "~" otherwise), so noise below its p-value cut-off never fails.
package main

import (
	"bufio"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

func main() {
	timeLimit := flag.Float64("time", 20, "allowed sec/op increase in percent")
	memLimit := flag.Float64("mem", 10, "allowed B/op and allocs/op increase in percent")
	flag.Parse()
	limits := map[string]float64{"sec/op": *timeLimit, "B/op": *memLimit, "allocs/op": *memLimit}

	regressions, compared, err := check(os.Stdin, limits)
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchcheck:", err)
		os.Exit(2)
	}
	if compared == 0 {
		fmt.Fprintln(os.Stderr, "benchcheck: no benchmarks to compare")
		os.Exit(2)
	}
	if len(regressions) == 0 {
		fmt.Printf("No significant regression above the limits (sec/op +%.0f%%, B/op and allocs/op +%.0f%%) in %d comparisons.\n",
			*timeLimit, *memLimit, compared)
		return
	}
	fmt.Println("Performance regressions:")
	for _, r := range regressions {
		fmt.Println("  " + r)
	}
	os.Exit(1)
}

// check reads benchstat CSV: blocks separated by blank lines, each with
// optional configuration lines, a header row of file names, a row of units and one row per benchmark:
// name, old value, CI, new value, CI, delta ("~" or "+12.34%"), p-value.
func check(in io.Reader, limits map[string]float64) (regressions []string, compared int, err error) {
	scanner := bufio.NewScanner(in)
	var block []string
	flush := func() error {
		defer func() { block = block[:0] }()
		if len(block) < 3 {
			return nil
		}
		r := csv.NewReader(strings.NewReader(strings.Join(block, "\n")))
		r.FieldsPerRecord = -1
		rows, err := r.ReadAll()
		if err != nil {
			return err
		}
		// Skip the "goos: linux" style lines before the header: the header
		// row and the units row both start with an empty cell.
		start := -1
		for i := 0; i+1 < len(rows); i++ {
			if len(rows[i]) > 1 && rows[i][0] == "" && len(rows[i+1]) > 1 && rows[i+1][0] == "" {
				start = i
				break
			}
		}
		if start < 0 {
			return nil
		}
		unit := rows[start+1][1]
		limit, ok := limits[unit]
		if !ok {
			return nil
		}
		for _, row := range rows[start+2:] {
			if len(row) < 7 || row[0] == "geomean" {
				continue
			}
			compared++
			delta := row[5]
			if delta == "~" || delta == "" {
				continue
			}
			pct, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimPrefix(delta, "+"), "%"), 64)
			if err != nil {
				return fmt.Errorf("benchmark %s: bad delta %q", row[0], delta)
			}
			if pct > limit {
				regressions = append(regressions, fmt.Sprintf("%s %s: %s (limit +%.0f%%, %s)", row[0], unit, delta, limit, row[6]))
			}
		}
		return nil
	}
	for scanner.Scan() {
		line := scanner.Text()
		if strings.TrimSpace(line) == "" {
			if err := flush(); err != nil {
				return nil, 0, err
			}
			continue
		}
		block = append(block, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, err
	}
	if err := flush(); err != nil {
		return nil, 0, err
	}
	return regressions, compared, nil
}
