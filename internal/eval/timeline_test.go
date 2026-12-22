package eval

import (
	"testing"

	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

func TestTimelineCountsOnlyRetries(t *testing.T) {
	var events []workflow.Event
	add := func(typ workflow.EventType, p any) {
		ev, err := workflow.NewEvent(typ, p)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, ev)
	}
	gate := func(a, r int, pass bool) {
		add(workflow.EventNodeGateReported, workflow.NodeGateReportedPayload{RepoID: "svc", Attempt: a, Round: r, Passed: pass})
	}
	gate(1, 1, true)
	gate(2, 0, false)
	add(workflow.EventNodeReverifyFailed, workflow.NodeReverifyFailedPayload{RepoID: "svc"})
	gate(3, 1, false)
	gate(3, 2, true)
	gate(3, 2, true)
	gate(4, 1, true)
	gate(5, 1, false)
	tm := ComputeTimelineMetrics(events, workflow.State{}, runtime.TimingStats{})
	if tm.GateRuns != 7 || tm.TotalRepairRounds != 2 || tm.HandoffRepairRounds != 1 || tm.RepairRoundsByNode["svc"] != 2 {
		t.Fatalf("%+v", tm)
	}
}
