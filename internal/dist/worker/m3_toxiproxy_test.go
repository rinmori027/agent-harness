package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

// TestM3_E2_ToxiproxyCrossValidation cross-validates E2 network partition
// through a real Shopify Toxiproxy container (ghcr.io/shopify/toxiproxy:2.11.0)
// proxying local MySQL 8.4 (host.docker.internal:3306), confirming identical
// I1 and I6 guarantees to our built-in Go TCPFaultProxy.
func TestM3_E2_ToxiproxyCrossValidation(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not available")
	}
	if err := exec.Command("docker", "image", "inspect", "ghcr.io/shopify/toxiproxy:2.11.0").Run(); err != nil {
		t.Skip("toxiproxy docker image not present locally")
	}

	ctx := context.Background()
	containerName := fmt.Sprintf("harness-toxiproxy-%d", time.Now().UnixNano())
	const (
		apiPort   = 18474
		proxyPort = 13307
	)
	runCmd := exec.Command("docker", "run", "-d", "--rm",
		"--name", containerName,
		"--add-host=host.docker.internal:host-gateway",
		"-p", fmt.Sprintf("127.0.0.1:%d:8474", apiPort),
		"-p", fmt.Sprintf("127.0.0.1:%d:3307", proxyPort),
		"ghcr.io/shopify/toxiproxy:2.11.0",
	)
	if out, err := runCmd.CombinedOutput(); err != nil {
		t.Fatalf("start toxiproxy container: %v (%s)", err, string(out))
	}
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", containerName).Run()
	})

	apiURL := fmt.Sprintf("http://127.0.0.1:%d", apiPort)
	httpClient := &http.Client{Timeout: 2 * time.Second}

	// Wait for Toxiproxy API readiness.
	ready := false
	for i := 0; i < 40; i++ {
		resp, err := httpClient.Get(apiURL + "/version")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("toxiproxy API did not become ready on %s", apiURL)
	}

	// Create MySQL proxy: 0.0.0.0:3307 -> host.docker.internal:3306
	createBody, _ := json.Marshal(map[string]any{
		"name":     "mysql_dist",
		"listen":   "0.0.0.0:3307",
		"upstream": "host.docker.internal:3306",
		"enabled":  true,
	})
	resp, err := httpClient.Post(apiURL+"/proxies", "application/json", bytes.NewReader(createBody))
	if err != nil {
		t.Fatalf("create toxiproxy proxy: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create proxy HTTP %d", resp.StatusCode)
	}

	stDirect, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
	workRoot := filepath.Join(root, "work")

	cfgToxi := store.DefaultConfig("agent_harness_dist")
	cfgToxi.Host = "127.0.0.1"
	cfgToxi.Port = proxyPort
	cfgToxi.Timeout = 500 * time.Millisecond
	cfgToxi.ReadTimeout = 400 * time.Millisecond
	cfgToxi.WriteTimeout = 400 * time.Millisecond
	stToxi, err := store.Open(ctx, cfgToxi)
	if err != nil {
		t.Fatalf("open mysql through toxiproxy: %v", err)
	}
	defer stToxi.Close()

	payloadBytes, _ := json.Marshal(TaskPayload{
		InitialSnapshotHash: initSnap,
		Spec:                json.RawMessage(`{"total_steps":3}`),
	})
	const taskID = "e2-toxiproxy-task"
	if err := stDirect.EnqueueTask(ctx, store.TaskInput{
		ID: taskID, Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	const leaseTTL = 900 * time.Millisecond
	const pollInterval = 50 * time.Millisecond

	var (
		mu         sync.Mutex
		faultAt    time.Time
		reclaimed  time.Time
		faultFired atomic.Bool
		w1Err      error
	)

	injectDownstreamBlackhole := func() {
		// Downstream timeout toxic (timeout=0) stops all server->client data without closing socket!
		toxic, _ := json.Marshal(map[string]any{
			"name":       "s2c_timeout",
			"type":       "timeout",
			"stream":     "downstream",
			"toxicity":   1.0,
			"attributes": map[string]any{"timeout": 0},
		})
		r, err := httpClient.Post(apiURL+"/proxies/mysql_dist/toxics", "application/json", bytes.NewReader(toxic))
		if err == nil {
			_ = r.Body.Close()
		}
	}
	removeToxic := func() {
		req, _ := http.NewRequest(http.MethodDelete, apiURL+"/proxies/mysql_dist/toxics/s2c_timeout", nil)
		r, err := httpClient.Do(req)
		if err == nil {
			_ = r.Body.Close()
		}
	}

	w1, err := New(Config{
		WorkerID:     "w1-toxiproxy",
		Store:        stToxi,
		CAS:          casStore,
		WorkRoot:     workRoot,
		Executor:     makeStepExecutor(),
		LeaseTTL:     leaseTTL,
		PollInterval: pollInterval,
		BeforeStepCommit: func(_ string, _ int64, seq int) {
			if seq == 2 && faultFired.CompareAndSwap(false, true) {
				mu.Lock()
				faultAt = time.Now().UTC()
				mu.Unlock()
				injectDownstreamBlackhole()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	w2, err := New(Config{
		WorkerID:     "w2-direct",
		Store:        stDirect,
		CAS:          casStore,
		WorkRoot:     workRoot,
		Executor:     makeStepExecutor(),
		LeaseTTL:     leaseTTL,
		PollInterval: pollInterval,
		OnClaimed: func(c *store.ClaimedTask) {
			if c.WasExpiredLease {
				mu.Lock()
				reclaimed = time.Now().UTC()
				mu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, w1Err = w1.RunOnce(ctx)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for !faultFired.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !faultFired.Load() {
		t.Fatalf("toxiproxy fault never triggered")
	}

	w2Ctx, cancelW2 := context.WithTimeout(ctx, 5*time.Second)
	defer cancelW2()
	for {
		claimed, err := w2.RunOnce(w2Ctx)
		if err != nil {
			t.Fatalf("w2 RunOnce: %v", err)
		}
		if claimed {
			break
		}
		time.Sleep(pollInterval)
	}

	removeToxic()
	wg.Wait()

	// Late stale-epoch commit via healed Toxiproxy must be fenced!
	if _, err := stToxi.CommitStep(ctx, store.CommitStepInput{
		TaskID: taskID, Seq: 2, Epoch: 1, SnapshotHash: initSnap, PrevHash: "", StateJSON: "{}",
	}); !errors.Is(err, store.ErrOwnershipLost) {
		t.Fatalf("expected ErrOwnershipLost on late commit after toxiproxy heal, got %v", err)
	}

	ev, err := stDirect.ExportEvidence(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev.KnownSnapshots, _ = casStore.ListSnapshots()
	mu.Lock()
	fAt, rAt := faultAt, reclaimed
	mu.Unlock()
	ev.Takeovers = []verify.TakeoverRecord{
		{TaskID: taskID, OldOwner: "w1-toxiproxy", NewOwner: "w2-direct", OldEpoch: 1, NewEpoch: 2, FaultAt: fAt, ReclaimedAt: rAt},
	}
	rep := verify.CheckInvariants(ev, verify.CheckConfig{
		LeaseTTL:          leaseTTL,
		ClaimPollInterval: pollInterval,
		TakeoverSlack:     500 * time.Millisecond,
	})
	if !rep.Passed {
		t.Fatalf("Toxiproxy E2 cross-validation failed invariants: %+v", rep.Violations)
	}
	t.Logf("E2 Toxiproxy cross-validation PASS: w1_err=%v takeover_latency=%s steps=%d",
		w1Err, rAt.Sub(fAt).Round(time.Millisecond), len(ev.StepLogs))
}
