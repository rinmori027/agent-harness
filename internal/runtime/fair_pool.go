package runtime

import (
	"context"
	"fmt"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/workflow"
)

// Fair model-call admission.
//
// The ChangeSet-wide call cap (ChangeSetSpec.MaxTotalModelCalls) is enforced
// from DURABLE state: every model request is admitted by appending a
// model_call_admitted event to the journal before the provider is called, and
// the policy below reads per-node counts from workflow.State.ModelCalls. A
// crash/resume therefore can never reset the shared pool (the previous
// in-memory counter silently granted a fresh budget on every reopen), and the
// count is replayable for audit.
//
// The policy reserves a minimum fair floor for every unfinished AgentManaged
// node, so an early or retrying node cannot exhaust the shared pool and starve
// downstream repositories; calls left unused by finished nodes flow into the
// shared burst surplus.

// fairShareFloor returns the per-node reserved floor for the given state.
// If floorPerNode <= 0 it defaults to 80% of the total spread evenly across
// managed nodes (leaving 20%+ as shared burst surplus), and it never lets
// floor*managed exceed the total.
func fairShareFloor(st workflow.State, totalBudget, floorPerNode int) (floor, managedTotal int) {
	for _, id := range st.TopoOrder {
		if n := st.Nodes[id]; n != nil && n.Kind == workflow.KindAgentManaged {
			managedTotal++
		}
	}
	floor = floorPerNode
	if floor <= 0 && managedTotal > 0 {
		floor = max(1, (totalBudget*4/5)/managedTotal)
	}
	if managedTotal > 0 && floor*managedTotal > totalBudget {
		floor = max(1, totalBudget/managedTotal)
	}
	return floor, managedTotal
}

// CheckFairShare decides, as a pure function of durable state, whether one more
// model request for repoID may be admitted. totalBudget <= 0 disables the cap.
func CheckFairShare(st workflow.State, repoID string, totalBudget, floorPerNode int) error {
	if totalBudget <= 0 {
		return nil
	}
	used := st.TotalModelCalls()
	if used >= totalBudget {
		return fmt.Errorf("%w: changeset model call budget (%d) exhausted", agent.ErrModelBudget, totalBudget)
	}
	floor, _ := fairShareFloor(st, totalBudget, floorPerNode)

	reservedForOthers, unfinishedOthers := 0, 0
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if id == repoID || n == nil || n.Kind != workflow.KindAgentManaged {
			continue
		}
		if n.Status == workflow.StatusVerified || n.Status == workflow.StatusReadyToMerge {
			continue
		}
		unfinishedOthers++
		if need := floor - st.ModelCalls[id]; need > 0 {
			reservedForOthers += need
		}
	}

	remaining := totalBudget - used
	if own := st.ModelCalls[repoID]; own >= floor && remaining <= reservedForOthers {
		return fmt.Errorf("%w: node %s reached fair call share (%d used; remaining %d/%d reserved for %d unfinished sibling/downstream node(s))",
			agent.ErrModelBudget, repoID, own, remaining, totalBudget, unfinishedOthers)
	}
	return nil
}

// admitModelCall atomically checks the fair-share policy against the current
// state and journals the admission. It is a no-op when no ChangeSet-wide cap is
// configured (admissions are only journaled when they constrain something).
func (c *Coordinator) admitModelCall(ctx context.Context, repoID string, attempt int) error {
	total := c.spec.MaxTotalModelCalls
	if total <= 0 {
		return nil
	}
	return c.appendEventChecked(ctx, workflow.EventModelCallAdmitted,
		workflow.ModelCallAdmittedPayload{RepoID: repoID, Attempt: attempt},
		func(st workflow.State) error {
			return CheckFairShare(st, repoID, total, c.spec.MinNodeModelCalls)
		})
}

// admittedModel gates every provider request on a durable admission.
type admittedModel struct {
	admit func(ctx context.Context) error
	inner agent.Model
}

func (m *admittedModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	if err := m.admit(ctx); err != nil {
		return agent.Reply{}, err
	}
	return m.inner.Complete(ctx, messages, tools)
}
