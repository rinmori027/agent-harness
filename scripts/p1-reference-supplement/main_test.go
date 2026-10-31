package main

import (
	"fmt"
	"github.com/secacy/agent-harness/scenarios/rpcx/l2/ablation"
	"testing"
)

func TestSelectionOnlyAllUnstartedInOriginalOrder(t *testing.T) {
	phase := ablation.ReferenceExecution{}
	plan := selection{}
	for i := 0; i < 36; i++ {
		s := ablation.Slot{ID: fmt.Sprintf("slot-%02d", i)}
		state := "finished"
		if i == 17 {
			state = "running"
		}
		if i >= 18 {
			state = "not_started"
			plan.SelectedSlots = append(plan.SelectedSlots, s)
		}
		phase.Outcomes = append(phase.Outcomes, ablation.ReferenceOutcome{Slot: s, State: state})
	}
	if e := selected(plan, phase); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"already-started", "reordered", "missing", "extra"} {
		t.Run(name, func(t *testing.T) {
			p := plan
			p.SelectedSlots = append([]ablation.Slot{}, plan.SelectedSlots...)
			switch name {
			case "already-started":
				p.SelectedSlots[0] = phase.Outcomes[17].Slot
			case "reordered":
				p.SelectedSlots[0], p.SelectedSlots[1] = p.SelectedSlots[1], p.SelectedSlots[0]
			case "missing":
				p.SelectedSlots = p.SelectedSlots[:17]
			case "extra":
				p.SelectedSlots = append(p.SelectedSlots, phase.Outcomes[0].Slot)
			}
			if selected(p, phase) == nil {
				t.Fatal("unsafe selection accepted")
			}
		})
	}
}
