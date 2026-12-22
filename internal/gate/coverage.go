package gate

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// EvidenceTarget is a function whose execution by the candidate's tests is the
// evidence that a behavior change it is exposed to was exercised. File is the
// coverage-profile file name (import path + "/" + base name).
type EvidenceTarget struct {
	Key         string
	File        string
	StartColumn int
	StartLine   int
	EndLine     int
}

// EvidenceResult reports which targets the candidate's tests executed.
type EvidenceResult struct {
	Covered     map[string]bool
	TestsPassed bool
	EvidenceRef string
}

var coverPkgPattern = regexp.MustCompile(`^[A-Za-z0-9._~/-]+$`)

// CoverageEvidence runs the candidate's tests once with cross-module coverage
// instrumentation of coverPkgs and reports, per target, whether any of its
// statements executed. It is not a pass/fail gate by itself: "the tests pass"
// does not mean "the tests exercised what changed upstream", and this is the
// check for the latter (see runtime graded invalidation).
func CoverageEvidence(ctx context.Context, in Input, coverPkgs []string, targets []EvidenceTarget) (EvidenceResult, error) {
	if len(coverPkgs) == 0 || len(targets) == 0 {
		return EvidenceResult{}, fmt.Errorf("coverage evidence needs packages and targets")
	}
	for _, p := range coverPkgs {
		if !coverPkgPattern.MatchString(p) {
			return EvidenceResult{}, fmt.Errorf("refusing coverage package path %q", p)
		}
	}
	// The profile goes to a private temp file and is then printed alone on
	// stdout (test output goes to stderr), so it is parsed without guessing.
	script := fmt.Sprintf(`p="${TMPDIR:-/tmp}/harness-cover-$$.out"; go test -count=1 -coverpkg=%s -coverprofile="$p" ./... >&2; rc=$?; cat "$p" 2>/dev/null; rm -f "$p"; exit $rc`,
		strings.Join(coverPkgs, ","))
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
	req, cleanup, err := PrepareOverlayRequest(in.Backend, spec, []string{"/bin/sh", "-c", script}, opts)
	if err != nil {
		return EvidenceResult{}, err
	}
	defer cleanup()
	res, err := in.Backend.Run(ctx, req)
	if err != nil {
		return EvidenceResult{}, fmt.Errorf("coverage evidence execution failed: %w", err)
	}
	evRef, err := storeEvidence(ctx, in.Blobs, combineOutput(res.Stdout, res.Stderr))
	if err != nil {
		return EvidenceResult{}, err
	}
	blocks, err := ParseCoverProfile(res.Stdout)
	if err != nil {
		return EvidenceResult{}, err
	}
	return EvidenceResult{Covered: CoveredTargets(blocks, targets), TestsPassed: res.ExitCode == 0, EvidenceRef: evRef}, nil
}

// CoverBlock is one line of a Go coverage profile.
type CoverBlock struct {
	File        string
	StartColumn int
	StartLine   int
	EndLine     int
	EndColumn   int
	Count       int
}

// ParseCoverProfile parses `go test -coverprofile` output ("mode:" header
// followed by "file:sl.sc,el.ec stmts count" lines).
func ParseCoverProfile(data []byte) ([]CoverBlock, error) {
	var out []CoverBlock
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	sawMode := false
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "mode:") {
			sawMode = true
			continue
		}
		colon := strings.LastIndex(line, ":")
		fields := strings.Fields(line[colon+1:])
		if colon < 0 || len(fields) != 3 {
			return nil, fmt.Errorf("malformed coverage line %q", line)
		}
		start, end, ok := strings.Cut(fields[0], ",")
		if !ok {
			return nil, fmt.Errorf("malformed coverage range %q", fields[0])
		}
		slStr, scStr, _ := strings.Cut(start, ".")
		elStr, ecStr, _ := strings.Cut(end, ".")
		sl, err1 := strconv.Atoi(slStr)
		startCol, err4 := strconv.Atoi(scStr)
		endCol, err5 := strconv.Atoi(ecStr)
		el, err2 := strconv.Atoi(elStr)
		cnt, err3 := strconv.Atoi(fields[2])
		if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || startCol < 1 || endCol < 1 {
			return nil, fmt.Errorf("malformed coverage line %q", line)
		}
		out = append(out, CoverBlock{File: line[:colon], StartLine: sl, EndLine: el, StartColumn: startCol, EndColumn: endCol, Count: cnt})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if !sawMode {
		return nil, fmt.Errorf("no coverage profile produced")
	}
	return out, nil
}

// CoveredTargets marks a target covered when an executed block lies within its
// line range.
func CoveredTargets(blocks []CoverBlock, targets []EvidenceTarget) map[string]bool {
	out := make(map[string]bool, len(targets))
	for _, t := range targets {
		out[t.Key] = false
		for _, b := range blocks {
			if t.StartColumn > 0 && ((b.StartLine == t.StartLine && b.StartColumn > t.StartColumn) || (b.EndLine == t.StartLine && b.EndColumn <= t.StartColumn)) {
				continue
			}
			if b.Count > 0 && b.File == t.File && b.StartLine <= t.EndLine && b.EndLine >= t.StartLine {
				out[t.Key] = true
				break
			}
		}
	}
	return out
}
