package gate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

const GateContract = "contract"

// ServiceRuntimeConfig describes how to build, launch, and health-check one
// runnable service declared in topology.json (no hardcoded repo names!).
type ServiceRuntimeConfig struct {
	MainPkg   string            `json:"main"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Port      int               `json:"port,omitempty"`
	ReadyHTTP string            `json:"ready_http,omitempty"` // e.g. "/healthz"
}

// CompatibilityPolicy controls how mixed-version rolling-upgrade outcomes
// (new->old and old->new) affect release verification.
type CompatibilityPolicy string

const (
	// CompatStrict requires new->new, new->old, AND old->new to all pass.
	CompatStrict CompatibilityPolicy = "strict"
	// CompatForwardOnly (default) requires new->new and new->old to pass; if
	// old->new fails (caller must upgrade before callee), it flags NeedsAttention
	// so operators explicitly confirm rollout order instead of silently passing.
	CompatForwardOnly CompatibilityPolicy = "forward_only"
	// CompatBreakingCoordinated requires new->new to pass and flags NeedsAttention
	// whenever either new->old or old->new fails (coordinated lockstep rollout).
	CompatBreakingCoordinated CompatibilityPolicy = "breaking_coordinated"
)

// ContractEdgeConfig declares one directed runtime edge (From -> To) together
// with an external Go probe directory (ProbeDir) compiled into an isolated
// black-box binary that exercises the live services over loopback.
type ContractEdgeConfig struct {
	From                string              `json:"from"`
	To                  string              `json:"to"`
	Protocol            string              `json:"protocol,omitempty"`
	Contract            string              `json:"contract,omitempty"`
	ProbeDir            string              `json:"probe_dir"`
	CompatibilityPolicy CompatibilityPolicy `json:"compatibility_policy,omitempty"`
}

// EvaluateCompatibility evaluates a MixedVersionMatrixResult against policy.
// Returns (blocked, needsAttention, reason).
func EvaluateCompatibility(policy CompatibilityPolicy, m MixedVersionMatrixResult) (blocked bool, needsAttention bool, reason string) {
	if policy == "" {
		policy = CompatForwardOnly
	}
	edge := m.Edge.From + "->" + m.Edge.To
	if !m.NewToNew.Passed {
		return true, false, fmt.Sprintf("contract %s new->new failed: %s", edge, m.NewToNew.Error)
	}
	switch policy {
	case CompatStrict:
		if !m.NewToOld.Passed {
			return true, false, fmt.Sprintf("contract %s strict policy violated: new->old failed: %s", edge, m.NewToOld.Error)
		}
		if !m.OldToNew.Passed {
			return true, false, fmt.Sprintf("contract %s strict policy violated: old->new failed: %s", edge, m.OldToNew.Error)
		}
		return false, false, ""
	case CompatBreakingCoordinated:
		if !m.NewToOld.Passed || !m.OldToNew.Passed {
			return false, true, fmt.Sprintf("contract %s breaks rolling compatibility (new->old=%v, old->new=%v): coordinated rollout approval required",
				edge, m.NewToOld.Passed, m.OldToNew.Passed)
		}
		return false, false, ""
	default: // CompatForwardOnly
		if !m.NewToOld.Passed {
			return true, false, fmt.Sprintf("contract %s forward_only policy violated: new->old failed: %s", edge, m.NewToOld.Error)
		}
		if !m.OldToNew.Passed {
			return false, true, fmt.Sprintf("contract %s old->new incompatible (%s): must deploy %s before %s (needs human approval)",
				edge, m.OldToNew.Error, m.Edge.From, m.Edge.To)
		}
		return false, false, ""
	}
}

// ContractRunSpec executes one directed edge (From -> To) with specific repo
// directories (allowing old/new mixed-version combinations!).
type ContractRunSpec struct {
	Backend        execution.Executor
	Name           string
	Edge           ContractEdgeConfig
	CallerService  ServiceRuntimeConfig
	CalleeService  ServiceRuntimeConfig
	CallerDir      string
	CalleeDir      string
	CallerUpstreams map[string]string // repoID -> dir for caller's go.work
	CalleeUpstreams map[string]string // repoID -> dir for callee's go.work
	GoCacheSeedDir string
}

// ContractRunResult captures the outcome of one black-box cross-service probe.
type ContractRunResult struct {
	Name   string `json:"name"`
	From   string `json:"from"`
	To     string `json:"to"`
	Passed bool   `json:"passed"`
	Output string `json:"output,omitempty"`
	Error  string `json:"error,omitempty"`
}

// MixedVersionMatrixResult captures new->new, new->old, and old->new outcomes
// automatically derived from a runtime topology edge.
type MixedVersionMatrixResult struct {
	Edge     ContractEdgeConfig `json:"edge"`
	NewToNew ContractRunResult  `json:"new_to_new"`
	NewToOld ContractRunResult  `json:"new_to_old"`
	OldToNew ContractRunResult  `json:"old_to_new"`
}

// RunContractProbe builds the callee service binary, caller service binary, and
// external black-box probe binary, launches both services strictly on loopback
// (inside --network=none Docker when Backend is *execution.Docker), waits for
// readiness, and executes the probe binary.
//
// Zero repository names, endpoints, or payload schemas are hardcoded here:
// everything comes from ServiceRuntimeConfig and the external ProbeDir.
func RunContractProbe(ctx context.Context, spec ContractRunSpec) ContractRunResult {
	res := ContractRunResult{
		Name: spec.Name,
		From: spec.Edge.From,
		To:   spec.Edge.To,
	}
	if spec.Backend == nil {
		spec.Backend = execution.Local{}
	}
	if spec.Edge.From == "" || spec.Edge.To == "" || spec.Edge.ProbeDir == "" {
		res.Error = "edge from, to, and probe_dir are required"
		return res
	}
	if spec.CallerService.MainPkg == "" || spec.CalleeService.MainPkg == "" {
		res.Error = "caller and callee MainPkg are required"
		return res
	}

	callerDir, err := resolveRealDir(spec.CallerDir)
	if err != nil {
		res.Error = fmt.Sprintf("resolve caller dir: %v", err)
		return res
	}
	calleeDir, err := resolveRealDir(spec.CalleeDir)
	if err != nil {
		res.Error = fmt.Sprintf("resolve callee dir: %v", err)
		return res
	}
	probeDir, err := resolveRealDir(spec.Edge.ProbeDir)
	if err != nil {
		res.Error = fmt.Sprintf("resolve probe dir: %v", err)
		return res
	}

	isDocker := spec.Backend.Info().Kind == execution.KindDocker

	calleePort := spec.CalleeService.Port
	if calleePort <= 0 {
		calleePort = 18081
	}
	callerPort := spec.CallerService.Port
	if callerPort <= 0 {
		callerPort = 18082
	}
	if !isDocker {
		// On host loopback (Local backend), pick ephemeral free ports so concurrent
		// contract probes do not collide on fixed ports.
		if p, err := allocateFreeLoopbackPort(); err == nil {
			calleePort = p
		}
		if p, err := allocateFreeLoopbackPort(); err == nil {
			callerPort = p
		}
	}
	if callerPort == calleePort {
		callerPort = calleePort + 1
	}

	// Build read-only mounts for caller, callee, probe, and their upstreams.
	mounts := []execution.ReadOnlyMount{
		{Name: "caller", HostDir: callerDir},
		{Name: "callee", HostDir: calleeDir},
		{Name: "probe", HostDir: probeDir},
	}
	mountPath := func(name, hostDir string) string {
		if isDocker {
			return "/workspace/" + name
		}
		return hostDir
	}

	callerWorkDirs := []string{mountPath("caller", callerDir)}
	calleeWorkDirs := []string{mountPath("callee", calleeDir)}

	seenUp := make(map[string]string) // mountName -> hostDir
	addUpstreams := func(prefix string, ups map[string]string, target *[]string) error {
		ids := make([]string, 0, len(ups))
		for id := range ups {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			dir, err := resolveRealDir(ups[id])
			if err != nil {
				return fmt.Errorf("resolve upstream %s: %w", id, err)
			}
			mName := prefix + "_" + sanitizeMountName(id)
			if _, exists := seenUp[mName]; !exists {
				seenUp[mName] = dir
				mounts = append(mounts, execution.ReadOnlyMount{Name: mName, HostDir: dir})
			}
			*target = append(*target, mountPath(mName, dir))
		}
		return nil
	}
	if err := addUpstreams("caller_up", spec.CallerUpstreams, &callerWorkDirs); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := addUpstreams("callee_up", spec.CalleeUpstreams, &calleeWorkDirs); err != nil {
		res.Error = err.Error()
		return res
	}

	tmpDir, err := os.MkdirTemp("", "harness-contract-*")
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	// Write caller/callee go.work files + orchestration shell script into a read-only harness mount.
	harnessDir := filepath.Join(tmpDir, "harness")
	if err := os.MkdirAll(harnessDir, 0o755); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := writeOverlayGoWork(filepath.Join(harnessDir, "caller.work"), callerWorkDirs); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := writeOverlayGoWork(filepath.Join(harnessDir, "callee.work"), calleeWorkDirs); err != nil {
		res.Error = err.Error()
		return res
	}

	harnessRoot := mountPath("harness", harnessDir)
	callerRoot := mountPath("caller", callerDir)
	calleeRoot := mountPath("callee", calleeDir)
	probeRoot := mountPath("probe", probeDir)

	calleeAddr := fmt.Sprintf("127.0.0.1:%d", calleePort)
	callerAddr := fmt.Sprintf("127.0.0.1:%d", callerPort)
	calleeURL := "http://" + calleeAddr
	callerURL := "http://" + callerAddr

	script := buildContractRunnerScript(contractScriptParams{
		CallerRoot:  callerRoot,
		CalleeRoot:  calleeRoot,
		ProbeRoot:   probeRoot,
		CallerWork:  filepath.ToSlash(filepath.Join(harnessRoot, "caller.work")),
		CalleeWork:  filepath.ToSlash(filepath.Join(harnessRoot, "callee.work")),
		CallerMain:  spec.CallerService.MainPkg,
		CalleeMain:  spec.CalleeService.MainPkg,
		CallerAddr:  callerAddr,
		CalleeAddr:  calleeAddr,
		CallerURL:   callerURL,
		CalleeURL:   calleeURL,
		CallerEnv:   expandServiceEnv(spec.CallerService.Env, callerAddr, calleeAddr, callerURL, calleeURL),
		CalleeEnv:   expandServiceEnv(spec.CalleeService.Env, callerAddr, calleeAddr, callerURL, calleeURL),
		CallerArgs:  expandServiceArgs(spec.CallerService.Args, callerAddr, calleeAddr, callerURL, calleeURL),
		CalleeArgs:  expandServiceArgs(spec.CalleeService.Args, callerAddr, calleeAddr, callerURL, calleeURL),
		CallerReady: spec.CallerService.ReadyHTTP,
		CalleeReady: spec.CalleeService.ReadyHTTP,
	})
	if err := os.WriteFile(filepath.Join(harnessDir, "run.sh"), []byte(script), 0o555); err != nil {
		res.Error = err.Error()
		return res
	}
	mounts = append(mounts, execution.ReadOnlyMount{Name: "harness", HostDir: harnessDir})

	req := execution.Request{
		Args:           []string{"/bin/sh", filepath.ToSlash(filepath.Join(harnessRoot, "run.sh"))},
		Directory:      harnessDir,
		ReadOnlyMounts: mounts,
		GoCacheSeedDir: spec.GoCacheSeedDir,
		MaxBytes:       4 << 20,
	}
	if !isDocker {
		if spec.GoCacheSeedDir != "" {
			req.CacheDir = spec.GoCacheSeedDir
		} else {
			req.CacheDir = filepath.Join(tmpDir, "local-cache")
		}
	}

	execRes, err := spec.Backend.Run(ctx, req)
	combined := strings.TrimSpace(string(combineOutput(execRes.Stdout, execRes.Stderr)))
	res.Output = combined
	if err != nil {
		res.Error = fmt.Sprintf("contract execution error: %v (%s)", err, combined)
		return res
	}
	if execRes.ExitCode != 0 {
		res.Error = combined
		if res.Error == "" {
			res.Error = fmt.Sprintf("contract probe exited %d", execRes.ExitCode)
		}
		return res
	}
	res.Passed = true
	return res
}

// RunMixedVersionMatrix runs new->new, new->old, and old->new contract checks
// for a single declared runtime edge.
func RunMixedVersionMatrix(ctx context.Context, backend execution.Executor, edge ContractEdgeConfig, callerSvc, calleeSvc ServiceRuntimeConfig, oldDirs, newDirs map[string]string, goCacheSeedDir string) MixedVersionMatrixResult {
	upstreamsExcluding := func(all map[string]string, exclude ...string) map[string]string {
		out := make(map[string]string, len(all))
		for k, v := range all {
			if !slices.Contains(exclude, k) {
				out[k] = v
			}
		}
		return out
	}

	newCallerUp := upstreamsExcluding(newDirs, edge.From, edge.To)
	newCalleeUp := upstreamsExcluding(newDirs, edge.To, edge.From)
	oldCallerUp := upstreamsExcluding(oldDirs, edge.From, edge.To)
	oldCalleeUp := upstreamsExcluding(oldDirs, edge.To, edge.From)

	return MixedVersionMatrixResult{
		Edge: edge,
		NewToNew: RunContractProbe(ctx, ContractRunSpec{
			Backend:         backend,
			Name:            fmt.Sprintf("new_%s->new_%s", edge.From, edge.To),
			Edge:            edge,
			CallerService:   callerSvc,
			CalleeService:   calleeSvc,
			CallerDir:       newDirs[edge.From],
			CalleeDir:       newDirs[edge.To],
			CallerUpstreams: newCallerUp,
			CalleeUpstreams: newCalleeUp,
			GoCacheSeedDir:  goCacheSeedDir,
		}),
		NewToOld: RunContractProbe(ctx, ContractRunSpec{
			Backend:         backend,
			Name:            fmt.Sprintf("new_%s->old_%s", edge.From, edge.To),
			Edge:            edge,
			CallerService:   callerSvc,
			CalleeService:   calleeSvc,
			CallerDir:       newDirs[edge.From],
			CalleeDir:       oldDirs[edge.To],
			CallerUpstreams: newCallerUp,
			CalleeUpstreams: oldCalleeUp,
			GoCacheSeedDir:  goCacheSeedDir,
		}),
		OldToNew: RunContractProbe(ctx, ContractRunSpec{
			Backend:         backend,
			Name:            fmt.Sprintf("old_%s->new_%s", edge.From, edge.To),
			Edge:            edge,
			CallerService:   callerSvc,
			CalleeService:   calleeSvc,
			CallerDir:       oldDirs[edge.From],
			CalleeDir:       newDirs[edge.To],
			CallerUpstreams: oldCallerUp,
			CalleeUpstreams: newCalleeUp,
			GoCacheSeedDir:  goCacheSeedDir,
		}),
	}
}

type contractScriptParams struct {
	CallerRoot  string
	CalleeRoot  string
	ProbeRoot   string
	CallerWork  string
	CalleeWork  string
	CallerMain  string
	CalleeMain  string
	CallerAddr  string
	CalleeAddr  string
	CallerURL   string
	CalleeURL   string
	CallerEnv   map[string]string
	CalleeEnv   map[string]string
	CallerArgs  []string
	CalleeArgs  []string
	CallerReady string
	CalleeReady string
}

func buildContractRunnerScript(p contractScriptParams) string {
	var b strings.Builder
	b.WriteString("#!/bin/sh\nset -eu\n")
	b.WriteString("BIN_DIR=$(mktemp -d /tmp/contract-bins.XXXXXX)\n")
	b.WriteString("CALLEE_PID=\"\"\nCALLER_PID=\"\"\n")
	b.WriteString("cleanup() {\n  [ -n \"$CALLER_PID\" ] && kill \"$CALLER_PID\" 2>/dev/null || true\n  [ -n \"$CALLEE_PID\" ] && kill \"$CALLEE_PID\" 2>/dev/null || true\n  rm -rf \"$BIN_DIR\" 2>/dev/null || true\n}\ntrap cleanup EXIT\n\n")

	fmt.Fprintf(&b, "(cd %q && GOWORK=%q go build -o \"$BIN_DIR/callee\" %q)\n", p.CalleeRoot, p.CalleeWork, p.CalleeMain)
	fmt.Fprintf(&b, "(cd %q && GOWORK=%q go build -o \"$BIN_DIR/caller\" %q)\n", p.CallerRoot, p.CallerWork, p.CallerMain)
	fmt.Fprintf(&b, "(cd %q && GOWORK=off go build -o \"$BIN_DIR/probe\" .)\n\n", p.ProbeRoot)

	// Launch callee
	b.WriteString(formatEnvAssignments(p.CalleeEnv))
	b.WriteString("\"$BIN_DIR/callee\"")
	for _, a := range p.CalleeArgs {
		fmt.Fprintf(&b, " %q", a)
	}
	b.WriteString(" >\"$BIN_DIR/callee.log\" 2>&1 &\nCALLEE_PID=$!\n")

	// Launch caller
	b.WriteString(formatEnvAssignments(p.CallerEnv))
	b.WriteString("\"$BIN_DIR/caller\"")
	for _, a := range p.CallerArgs {
		fmt.Fprintf(&b, " %q", a)
	}
	b.WriteString(" >\"$BIN_DIR/caller.log\" 2>&1 &\nCALLER_PID=$!\n\n")

	// Execute probe binary (probe handles readiness polling or receives CALLER_URL/CALLEE_URL).
	fmt.Fprintf(&b, "CALLER_URL=%q CALLEE_URL=%q CALLER_READY=%q CALLEE_READY=%q \"$BIN_DIR/probe\"\n",
		p.CallerURL, p.CalleeURL, p.CallerReady, p.CalleeReady)
	return b.String()
}

func allocateFreeLoopbackPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = ln.Close() }()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		return 0, errors.New("unexpected listener addr type")
	}
	return addr.Port, nil
}

func expandServiceEnv(raw map[string]string, callerAddr, calleeAddr, callerURL, calleeURL string) map[string]string {
	out := make(map[string]string, len(raw)+4)
	out["CALLER_ADDR"] = callerAddr
	out["CALLEE_ADDR"] = calleeAddr
	out["CALLER_URL"] = callerURL
	out["CALLEE_URL"] = calleeURL
	replacer := strings.NewReplacer(
		"${CALLER_ADDR}", callerAddr,
		"${CALLEE_ADDR}", calleeAddr,
		"${CALLER_URL}", callerURL,
		"${CALLEE_URL}", calleeURL,
	)
	for k, v := range raw {
		out[k] = replacer.Replace(v)
	}
	return out
}

func expandServiceArgs(args []string, callerAddr, calleeAddr, callerURL, calleeURL string) []string {
	if len(args) == 0 {
		return nil
	}
	replacer := strings.NewReplacer(
		"${CALLER_ADDR}", callerAddr,
		"${CALLEE_ADDR}", calleeAddr,
		"${CALLER_URL}", callerURL,
		"${CALLEE_URL}", calleeURL,
	)
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = replacer.Replace(a)
	}
	return out
}

func formatEnvAssignments(env map[string]string) string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=%q ", k, env[k])
	}
	return b.String()
}

func sanitizeMountName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "repo"
	}
	return out
}

// ValidateContractEdge ensures JSON config deserializes cleanly.
func ValidateContractEdge(raw []byte) (ContractEdgeConfig, error) {
	var e ContractEdgeConfig
	if err := json.Unmarshal(raw, &e); err != nil {
		return ContractEdgeConfig{}, err
	}
	if e.From == "" || e.To == "" {
		return ContractEdgeConfig{}, errors.New("contract edge requires from and to")
	}
	return e, nil
}
