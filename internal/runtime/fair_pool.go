package runtime

import (
	"context"
	"fmt"
	"sync"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/workflow"
)

// FairCallPool enforces an optional ChangeSet-wide model call cap while
// reserving a minimum fair call floor for every unfinished AgentManaged node.
// This prevents an early or retrying node from exhausting the shared pool and
// starving downstream repositories (while still allowing unused calls from
// completed nodes to flow into the shared burst surplus).
type FairCallPool struct {
	mu           sync.Mutex
	totalBudget  int
	totalUsed    int
	floorPerNode int
	usedByNode   map[string]int
	stateFn      func() workflow.State
}

// NewFairCallPool creates a fair call-budget pool bound to stateFn.
// If floorPerNode <= 0, it defaults to min(10, totalBudget/managedCount) when
// managedCount > 0 (leaving shared burst headroom whenever possible).
func NewFairCallPool(totalBudget, floorPerNode int, stateFn func() workflow.State) *FairCallPool {
	return &FairCallPool{
		totalBudget:  totalBudget,
		floorPerNode: floorPerNode,
		usedByNode:   make(map[string]int),
		stateFn:      stateFn,
	}
}

// Wrap returns an agent.Model enforcing repoID's fair share of the pool.
func (p *FairCallPool) Wrap(repoID string, inner agent.Model) agent.Model {
	if p == nil || p.totalBudget <= 0 {
		return inner
	}
	return &fairPooledModel{pool: p, repoID: repoID, inner: inner}
}

// Used returns total calls consumed across all nodes.
func (p *FairCallPool) Used() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.totalUsed
}

func (p *FairCallPool) acquire(repoID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.totalUsed >= p.totalBudget {
		return fmt.Errorf("%w: changeset model call budget (%d) exhausted", agent.ErrModelBudget, p.totalBudget)
	}

	// Compute reserved floor needed by OTHER unfinished AgentManaged nodes.
	st := p.stateFn()
	var unfinishedOthers []string
	managedTotal := 0
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil || n.Kind != workflow.KindAgentManaged {
			continue
		}
		managedTotal++
		if id == repoID {
			continue
		}
		if n.Status == workflow.StatusVerified || n.Status == workflow.StatusReadyToMerge {
			continue
		}
		unfinishedOthers = append(unfinishedOthers, id)
	}

	floor := p.floorPerNode
	if floor <= 0 && managedTotal > 0 {
		// Reserve up to 80% of total budget evenly across managed nodes as a floor,
		// leaving 20%+ as shared burst surplus for harder nodes.
		floor = max(1, (p.totalBudget*4/5)/managedTotal)
	}
	// Never let floor * managedTotal exceed totalBudget.
	if managedTotal > 0 && floor*managedTotal > p.totalBudget {
		floor = max(1, p.totalBudget/managedTotal)
	}

	reservedForOthers := 0
	for _, otherID := range unfinishedOthers {
		if need := floor - p.usedByNode[otherID]; need > 0 {
			reservedForOthers += need
		}
	}

	remaining := p.totalBudget - p.totalUsed
	if p.usedByNode[repoID] >= floor && remaining <= reservedForOthers {
		return fmt.Errorf("%w: node %s reached fair call share (%d used; remaining %d/%d reserved for %d unfinished sibling/downstream node(s))",
			agent.ErrModelBudget, repoID, p.usedByNode[repoID], remaining, p.totalBudget, len(unfinishedOthers))
	}

	p.totalUsed++
	p.usedByNode[repoID]++
	return nil
}

type fairPooledModel struct {
	pool   *FairCallPool
	repoID string
	inner  agent.Model
}

func (m *fairPooledModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	if err := m.pool.acquire(m.repoID); err != nil {
		return agent.Reply{}, err
	}
	return m.inner.Complete(ctx, messages, tools)
}
