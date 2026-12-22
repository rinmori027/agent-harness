//go:build ignore

// Read only observed trial data. Pass eval_report.json paths on the command line.
package main

import (
	"context"
	"encoding/json"
	"github.com/secacy/agent-harness/internal/eval"
	"os"
	"strings"
)

func main() {
	cal, err := eval.RunTriageCalibration(context.Background(), strings.Join(os.Args[1:], ","), "")
	if err != nil {
		panic(err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(cal); err != nil {
		panic(err)
	}
}
