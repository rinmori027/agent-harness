package gate

import (
	"context"
	"fmt"
	"strings"
)

const GateGoCompile = "go_compile"

// CompileGate type-checks, vets and links every package and test binary of the
// candidate WITHOUT running any test (`go test -vet=all -count=1 -run=^$ ./...`).
// It is the acceptance gate of a SPECULATIVE attempt: the upstream it is built
// against is only a published interface, so the contract it can check is type
// compatibility; behavior is checked by the full pipeline once the upstream is
// final.
type CompileGate struct{}

func (CompileGate) Name() string { return GateGoCompile }

func (CompileGate) Run(ctx context.Context, in Input) (Outcome, error) {
	opts := OverlayOptions{
		AcceptanceMode:        true,
		DisableGoWork:         in.DisableGoWork,
		GoCacheSeedDir:        in.GoCacheSeedDir,
		PersistentGoCacheDir:  in.PersistentGoCacheDir,
		PersistentGoCacheRO:   in.PersistentGoCacheRO,
		ReadOnlyGoModCacheDir: in.ReadOnlyGoModCacheDir,
		MaxOutputBytes:        in.MaxOutputBytes,
	}
	spec := OverlaySpec{TargetRepoID: in.TargetRepoID, TargetDir: in.CandidateDir, UpstreamDirs: in.UpstreamDirs}
	req, cleanup, err := PrepareOverlayRequest(in.Backend, spec, []string{"go", "test", "-vet=all", "-count=1", "-run=^$", "./..."}, opts)
	if err != nil {
		return Outcome{}, err
	}
	defer cleanup()
	res, err := in.Backend.Run(ctx, req)
	if err != nil {
		return Outcome{}, fmt.Errorf("go_compile execution failed: %w", err)
	}
	combined := combineOutput(res.Stdout, res.Stderr)
	evRef, err := storeEvidence(ctx, in.Blobs, combined)
	if err != nil {
		return Outcome{}, err
	}
	if res.ExitCode == 0 {
		return Outcome{Gate: GateGoCompile, Status: StatusPass, Detail: "build, vet and test compilation passed (tests not run)", EvidenceRef: evRef}, nil
	}
	msg := strings.TrimSpace(string(combined))
	if prefix := mountPrefixFor(in.Backend, in.TargetRepoID, in.CandidateDir); prefix != "" {
		msg = strings.ReplaceAll(msg, prefix, "")
	}
	if len(msg) > 2000 {
		msg = msg[:2000]
	}
	if msg == "" {
		msg = fmt.Sprintf("go test -run=^$ exited %d", res.ExitCode)
	}
	return Outcome{
		Gate:        GateGoCompile,
		Status:      StatusFail,
		Detail:      fmt.Sprintf("build/vet/test compilation failed (exit %d)", res.ExitCode),
		Diagnostics: []Diagnostic{{Stage: GateGoCompile, Message: msg}},
		EvidenceRef: evRef,
	}, nil
}

// SpeculativeGates is the gate pipeline of a speculative attempt.
func SpeculativeGates() []Gate {
	return []Gate{PurityGate{}, CompileGate{}}
}
