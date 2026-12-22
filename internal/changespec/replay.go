package changespec

import (
	"encoding/json"
	"fmt"
	"slices"
)

// Observation contains stable test results and optional boundary calls from
// the executable module. Raw evidence stays in CAS, outside repair feedback.
type Observation struct {
	Tests    map[string][]string
	Clauses  []ClauseResult
	Evidence []string
	Failed   bool
}

type ReplayReport struct {
	Baseline, Repeat, Candidate Observation
	Differences                 []string
}

func (o Observation) snapshots() map[string]HTTPResponseSnapshot {
	out := map[string]HTTPResponseSnapshot{}
	add := func(key string, status int, v any) {
		b, _ := json.Marshal(v)
		out[key] = HTTPResponseSnapshot{StatusCode: status, Body: b}
	}
	add("tests", 0, o.Tests)
	add("failed", 0, o.Failed)
	for _, c := range o.Clauses {
		add("clause/"+c.ClauseID, 0, []any{c.Passed, c.SamplesRun, c.SamplesPassed, c.Detail})
		for i, e := range c.Exchanges {
			key := fmt.Sprintf("%s/call/%d", c.ClauseID, i)
			add(key+"/request", 0, []any{e.Method, e.Path, e.Query, e.ReqHeaders, e.ReqBody})
			out[key+"/response"] = HTTPResponseSnapshot{StatusCode: e.StatusCode, Body: []byte(e.RespBody)}
		}
	}
	return out
}

// Replay compares identical probes on two baseline instances and one
// candidate. Learn response noise independently at each boundary.
func Replay(run func(candidate bool) (Observation, error)) (ReplayReport, error) {
	var r ReplayReport
	for _, dst := range []*Observation{&r.Baseline, &r.Repeat, &r.Candidate} {
		obs, err := run(dst == &r.Candidate)
		if err != nil {
			return r, err
		}
		*dst = obs
	}
	a, b, c := r.Baseline.snapshots(), r.Repeat.snapshots(), r.Candidate.snapshots()
	for key, x := range a {
		y, ok := b[key]
		if !ok || x.StatusCode != y.StatusCode {
			return r, fmt.Errorf("unstable baseline: %s", key)
		}
		z, ok := c[key]
		if !ok {
			r.Differences = append(r.Differences, key+" missing")
			continue
		}
		noise := LearnNoiseFields([]HTTPResponseSnapshot{x}, []HTTPResponseSnapshot{y})
		if same, _ := CompareDifferential(x, y, noise); !same {
			return r, fmt.Errorf("unstable baseline: %s", key)
		}
		if same, diffs := CompareDifferential(x, z, noise); !same {
			for _, d := range diffs {
				r.Differences = append(r.Differences, key+" "+d)
			}
		}
	}
	if len(b) != len(a) {
		return r, fmt.Errorf("unstable baseline observation count")
	}
	for key := range c {
		if _, ok := a[key]; !ok {
			r.Differences = append(r.Differences, key+" added")
		}
	}
	slices.Sort(r.Differences)
	return r, nil
}
