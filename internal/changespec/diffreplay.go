package changespec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// HTTPResponseSnapshot represents one HTTP response captured for differential replay.
type HTTPResponseSnapshot struct {
	StatusCode int
	Body       []byte
}

// LearnNoiseFields compares responses from TWO independent baseline instances
// given the same sequence of inputs and returns the sorted list of JSON field
// paths whose values differed between the two baseline runs (e.g. timestamps,
// random IDs, latency fields). Those paths are stripped before comparing
// baseline vs candidate in `preserve` clauses.
func LearnNoiseFields(baseRunA, baseRunB []HTTPResponseSnapshot) []string {
	noise := make(map[string]bool)
	n := min(len(baseRunA), len(baseRunB))
	for i := 0; i < n; i++ {
		var a, b any
		if json.Unmarshal(baseRunA[i].Body, &a) != nil || json.Unmarshal(baseRunB[i].Body, &b) != nil {
			continue
		}
		collectDiffPaths("", a, b, noise)
	}
	out := make([]string, 0, len(noise))
	for p := range noise {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// CompareDifferential compares a baseline response against a candidate response
// after filtering out learned noise JSON paths. Returns (equal, diffs).
func CompareDifferential(baseline, candidate HTTPResponseSnapshot, noisePaths []string) (bool, []string) {
	var diffs []string
	if baseline.StatusCode != candidate.StatusCode {
		diffs = append(diffs, fmt.Sprintf("status_code: baseline=%d candidate=%d", baseline.StatusCode, candidate.StatusCode))
	}

	var a, b any
	errA := json.Unmarshal(baseline.Body, &a)
	errB := json.Unmarshal(candidate.Body, &b)
	if errA == nil && errB == nil {
		noiseSet := make(map[string]bool, len(noisePaths))
		for _, p := range noisePaths {
			noiseSet[p] = true
		}
		aClean := stripNoisePaths("", a, noiseSet)
		bClean := stripNoisePaths("", b, noiseSet)
		diffMap := make(map[string]bool)
		collectDiffPaths("", aClean, bClean, diffMap)
		if len(diffMap) > 0 {
			paths := make([]string, 0, len(diffMap))
			for p := range diffMap {
				paths = append(paths, p)
			}
			slices.Sort(paths)
			for _, p := range paths {
				diffs = append(diffs, fmt.Sprintf("json.%s differs (baseline=%v candidate=%v)",
					p, lookupPath(aClean, p), lookupPath(bClean, p)))
			}
		}
		return len(diffs) == 0, diffs
	}

	if !bytes.Equal(bytes.TrimSpace(baseline.Body), bytes.TrimSpace(candidate.Body)) {
		diffs = append(diffs, fmt.Sprintf("body differs: baseline=%q candidate=%q",
			strings.TrimSpace(string(baseline.Body)), strings.TrimSpace(string(candidate.Body))))
	}
	return len(diffs) == 0, diffs
}

func collectDiffPaths(prefix string, a, b any, out map[string]bool) {
	if reflect.DeepEqual(a, b) {
		return
	}
	mapA, okA := a.(map[string]any)
	mapB, okB := b.(map[string]any)
	if okA && okB {
		keys := make(map[string]bool, len(mapA)+len(mapB))
		for k := range mapA {
			keys[k] = true
		}
		for k := range mapB {
			keys[k] = true
		}
		for k := range keys {
			sub := k
			if prefix != "" {
				sub = prefix + "." + k
			}
			va, hasA := mapA[k]
			vb, hasB := mapB[k]
			if !hasA || !hasB {
				out[sub] = true
				continue
			}
			collectDiffPaths(sub, va, vb, out)
		}
		return
	}
	sliceA, okSA := a.([]any)
	sliceB, okSB := b.([]any)
	if okSA && okSB && len(sliceA) == len(sliceB) {
		for i := range sliceA {
			sub := fmt.Sprintf("%s[%d]", prefix, i)
			collectDiffPaths(sub, sliceA[i], sliceB[i], out)
		}
		return
	}
	if prefix == "" {
		out["$"] = true
	} else {
		out[prefix] = true
	}
}

func stripNoisePaths(prefix string, v any, noise map[string]bool) any {
	if prefix != "" && noise[prefix] {
		return nil
	}
	switch typed := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, val := range typed {
			sub := k
			if prefix != "" {
				sub = prefix + "." + k
			}
			if noise[sub] {
				continue
			}
			out[k] = stripNoisePaths(sub, val, noise)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, val := range typed {
			sub := fmt.Sprintf("%s[%d]", prefix, i)
			out[i] = stripNoisePaths(sub, val, noise)
		}
		return out
	default:
		return v
	}
}

func lookupPath(v any, path string) any {
	if path == "$" || path == "" {
		return v
	}
	cur := v
	for _, part := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return "<missing>"
		}
		val, exists := m[part]
		if !exists {
			return "<missing>"
		}
		cur = val
	}
	return cur
}
