package main

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/stepresume"
)

type envInfo struct {
	CapturedAt   time.Time `json:"captured_at"`
	GOOS         string    `json:"goos"`
	GOARCH       string    `json:"goarch"`
	GoVersion    string    `json:"go_version"`
	NumCPU       int       `json:"num_cpu"`
	CPUModel     string    `json:"cpu_model,omitempty"`
	MemoryBytes  int64     `json:"memory_bytes,omitempty"`
	OSVersion    string    `json:"os_version,omitempty"`
	Kernel       string    `json:"kernel,omitempty"`
	GitCommit    string    `json:"git_commit,omitempty"`
	GitDirty     bool      `json:"git_dirty"`
}

type payloadStats struct {
	CheckpointCount         int     `json:"checkpoint_count"`
	TotalWorkspaceRawBytes  int64   `json:"total_workspace_raw_bytes"`
	UniqueWorkspaceRawBytes int64   `json:"unique_workspace_raw_bytes"`
	UniqueBlobCount         int     `json:"unique_blob_count"`
	TotalFileEntries        int     `json:"total_file_entries"`
	WorkspaceRedundancyPct  float64 `json:"workspace_redundancy_pct"`
	TotalContinuationBytes  int64   `json:"total_continuation_bytes"`
	TotalBudgetBytes        int64   `json:"total_budget_bytes"`
	MinMessages             int     `json:"min_messages"`
	MaxMessages             int     `json:"max_messages"`
	HeadWorkspaceFiles      int     `json:"head_workspace_files"`
	HeadWorkspaceBytes      int64   `json:"head_workspace_bytes"`
}

type latencyStats struct {
	Count   int     `json:"count"`
	TotalMS float64 `json:"total_ms"`
	MinMS   float64 `json:"min_ms"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	MaxMS   float64 `json:"max_ms"`
	MeanMS  float64 `json:"mean_ms"`
}

type fsyncStats struct {
	TotalCommits int     `json:"total_commits"`
	TotalFsyncs  int     `json:"total_fsyncs"`
	MeanPerStep  float64 `json:"mean_per_step"`
	P50PerStep   float64 `json:"p50_per_step"`
	P95PerStep   float64 `json:"p95_per_step"`
	P99PerStep   float64 `json:"p99_per_step"`
	MaxPerStep   int     `json:"max_per_step"`
	NewBlobs     int     `json:"new_blobs"`
}

type stepSample struct {
	Run            int     `json:"run"`
	Sequence       int     `json:"sequence"`
	Phase          string  `json:"phase"`
	Messages       int     `json:"messages"`
	WorkspaceFiles int     `json:"workspace_files"`
	CommitMS       float64 `json:"commit_ms"`
	FsyncCount     int     `json:"fsync_count"`
	NewBlobs       int     `json:"new_blobs"`
	DeltaDiskBytes int64   `json:"delta_disk_bytes"`
	TotalDiskBytes int64   `json:"total_disk_bytes"`
}

type replayRunSummary struct {
	Run            int          `json:"run"`
	CommitLatency  latencyStats `json:"commit_latency"`
	Fsyncs         fsyncStats   `json:"fsyncs"`
	FinalDiskBytes int64        `json:"final_disk_bytes"`
	FinalFileCount int          `json:"final_file_count"`
	HeadSHA256     string       `json:"head_sha256"`
}

type recoverySummary struct {
	Iterations       int          `json:"iterations"`
	LoadHeadOnly     latencyStats `json:"load_head_only"`
	LoadFullChain    latencyStats `json:"load_full_chain"`
	WorkspaceRestore latencyStats `json:"workspace_restore"`
	WorkspaceMatches latencyStats `json:"workspace_matches"`
	WorkspaceCapture latencyStats `json:"workspace_capture"`
}

type checkpointReplayReport struct {
	StoreKind       string             `json:"store_kind"`
	SourceDir       string             `json:"source_dir"`
	GeneratedAt     time.Time          `json:"generated_at"`
	Environment     envInfo            `json:"environment"`
	Payload         payloadStats       `json:"payload"`
	ReplayRuns      []replayRunSummary `json:"replay_runs"`
	AllCommits      latencyStats       `json:"all_commits_combined"`
	Recovery        recoverySummary    `json:"recovery"`
}

func newStore(kind, dir string) (stepresume.CheckpointStore, error) {
	switch kind {
	case "legacy", "file":
		return stepresume.NewFileCheckpointStore(dir), nil
	case "legacy-compact":
		return &compactLegacyStore{dir: dir}, nil
	case "cas-journal":
		return stepresume.NewJournalCASStore(dir), nil
	default:
		return nil, fmt.Errorf("unknown store kind %q (supported: legacy, legacy-compact, cas-journal)", kind)
	}
}

func runCheckpointReplay(args []string) error {
	fs := flag.NewFlagSet("checkpoint-replay", flag.ContinueOnError)
	source := fs.String("source", "runs/p3-formal-v0.1.0-2026-11-02/remark42-02/host/session", "source session directory")
	storeKind := fs.String("store", "legacy", "checkpoint store implementation (legacy)")
	runs := fs.Int("runs", 3, "number of full replay runs")
	recoveryRuns := fs.Int("recovery-runs", 5, "number of recovery benchmark iterations")
	workParent := fs.String("work-dir", "", "optional parent directory for temporary replay stores")
	outJSON := fs.String("out-json", "", "optional JSON summary output path")
	outCSV := fs.String("out-csv", "", "optional per-step CSV output path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *runs < 1 || *recoveryRuns < 1 {
		return fmt.Errorf("runs and recovery-runs must be >= 1")
	}

	ctx := context.Background()
	srcStore := stepresume.NewFileCheckpointStore(*source)
	srcHead, chain, err := stepresume.LoadChain(ctx, srcStore)
	if err != nil {
		return fmt.Errorf("load source chain: %w", err)
	}
	fmt.Printf("Loaded %d checkpoints from %s (head seq=%d sha=%s)\n", len(chain), *source, srcHead.Sequence, srcHead.SHA256[:12])

	pStats := computePayloadStats(chain)
	env := collectEnv()

	var allStepSamples []stepSample
	var allCommitMS []float64
	var runSummaries []replayRunSummary
	var lastDir string
	var cleanupDirs []string
	defer func() {
		for _, d := range cleanupDirs {
			_ = os.RemoveAll(d)
		}
	}()

	for r := 1; r <= *runs; r++ {
		dir, err := os.MkdirTemp(*workParent, fmt.Sprintf("stepbench-%s-run%d-", *storeKind, r))
		if err != nil {
			return err
		}
		cleanupDirs = append(cleanupDirs, dir)
		lastDir = dir

		store, err := newStore(*storeKind, dir)
		if err != nil {
			return err
		}
		if err := store.Init(); err != nil {
			return err
		}

		var runCommitMS []float64
		var runFsyncs []float64
		var totalFsyncs, totalNewBlobs, maxFsync int
		var prevDisk int64
		var finalHead stepresume.Head
		prevSHA := ""
		for _, cp := range chain {
			cpCopy := cp
			cpCopy.Previous = prevSHA
			start := time.Now()
			h, err := store.Commit(ctx, cpCopy, nil)
			elapsedMS := time.Since(start).Seconds() * 1000
			if err != nil {
				return fmt.Errorf("run %d seq %d commit: %w", r, cp.Sequence, err)
			}
			finalHead = h
			prevSHA = h.SHA256
			fsyncs := 4
			newBlobs := 0
			if cas, ok := store.(*stepresume.JournalCASStore); ok {
				st := cas.LastCommitStats()
				fsyncs = st.FsyncCount
				newBlobs = st.NewBlobs
			}
			totalFsyncs += fsyncs
			totalNewBlobs += newBlobs
			if fsyncs > maxFsync {
				maxFsync = fsyncs
			}
			runFsyncs = append(runFsyncs, float64(fsyncs))
			diskBytes, _ := dirStats(dir)
			delta := diskBytes - prevDisk
			prevDisk = diskBytes

			runCommitMS = append(runCommitMS, elapsedMS)
			allCommitMS = append(allCommitMS, elapsedMS)
			allStepSamples = append(allStepSamples, stepSample{
				Run:            r,
				Sequence:       cp.Sequence,
				Phase:          string(cp.Continuation.Phase),
				Messages:       len(cp.Continuation.Result.Messages),
				WorkspaceFiles: len(cp.Workspace),
				CommitMS:       elapsedMS,
				FsyncCount:     fsyncs,
				NewBlobs:       newBlobs,
				DeltaDiskBytes: delta,
				TotalDiskBytes: diskBytes,
			})
		}
		if closer, ok := store.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
		finalBytes, finalFiles := dirStats(dir)
		fLat := calcLatencyStats(runFsyncs)
		rs := replayRunSummary{
			Run:           r,
			CommitLatency: calcLatencyStats(runCommitMS),
			Fsyncs: fsyncStats{
				TotalCommits: len(runFsyncs),
				TotalFsyncs:  totalFsyncs,
				MeanPerStep:  fLat.MeanMS,
				P50PerStep:   fLat.P50MS,
				P95PerStep:   fLat.P95MS,
				P99PerStep:   fLat.P99MS,
				MaxPerStep:   maxFsync,
				NewBlobs:     totalNewBlobs,
			},
			FinalDiskBytes: finalBytes,
			FinalFileCount: finalFiles,
			HeadSHA256:     finalHead.SHA256,
		}
		runSummaries = append(runSummaries, rs)
		fmt.Printf("Replay run %d/%d (%s): total=%.1fms p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms | fsyncs=%d (mean=%.2f p99=%.0f max=%d) | disk=%.2f MiB (%d files)\n",
			r, *runs, *storeKind, rs.CommitLatency.TotalMS, rs.CommitLatency.P50MS, rs.CommitLatency.P95MS, rs.CommitLatency.P99MS, rs.CommitLatency.MaxMS,
			rs.Fsyncs.TotalFsyncs, rs.Fsyncs.MeanPerStep, rs.Fsyncs.P99PerStep, rs.Fsyncs.MaxPerStep,
			float64(finalBytes)/(1024*1024), finalFiles)
	}

	// Recovery benchmarks on the last replayed store.
	recStore, err := newStore(*storeKind, lastDir)
	if err != nil {
		return err
	}
	rec, err := benchmarkRecovery(ctx, recStore, *workParent, *recoveryRuns)
	if err != nil {
		return fmt.Errorf("benchmark recovery: %w", err)
	}
	fmt.Printf("Recovery (%d iters): load_head_only p50=%.2fms | load_full_chain(113) p50=%.2fms | ws_restore p50=%.2fms | ws_matches p50=%.2fms | ws_capture p50=%.2fms\n",
		rec.Iterations, rec.LoadHeadOnly.P50MS, rec.LoadFullChain.P50MS, rec.WorkspaceRestore.P50MS, rec.WorkspaceMatches.P50MS, rec.WorkspaceCapture.P50MS)

	report := checkpointReplayReport{
		StoreKind:   *storeKind,
		SourceDir:   *source,
		GeneratedAt: time.Now().UTC(),
		Environment: env,
		Payload:     pStats,
		ReplayRuns:  runSummaries,
		AllCommits:  calcLatencyStats(allCommitMS),
		Recovery:    rec,
	}

	if *outJSON != "" {
		if err := writePrettyJSON(*outJSON, report); err != nil {
			return err
		}
	}
	if *outCSV != "" {
		if err := writeStepCSV(*outCSV, allStepSamples); err != nil {
			return err
		}
	}
	return nil
}

func benchmarkRecovery(ctx context.Context, store stepresume.CheckpointStore, workParent string, iters int) (recoverySummary, error) {
	var headOnlyMS, fullChainMS, restoreMS, matchesMS, captureMS []float64
	var headCP stepresume.Checkpoint

	for i := 0; i < iters; i++ {
		t0 := time.Now()
		h, err := store.LoadHead(ctx)
		if err != nil {
			return recoverySummary{}, err
		}
		cp, err := store.LoadCheckpoint(ctx, h.SHA256)
		if err != nil {
			return recoverySummary{}, err
		}
		headOnlyMS = append(headOnlyMS, time.Since(t0).Seconds()*1000)
		headCP = cp

		t1 := time.Now()
		if v, ok := store.(stepresume.ChainVerifier); ok {
			if _, _, _, err := v.VerifyChain(ctx); err != nil {
				return recoverySummary{}, err
			}
		} else {
			_, chain, err := stepresume.LoadChain(ctx, store)
			if err != nil {
				return recoverySummary{}, err
			}
			for _, c := range chain {
				if err := agent.ValidateContinuation(c.Continuation); err != nil {
					return recoverySummary{}, err
				}
				if err := c.Workspace.Validate(); err != nil {
					return recoverySummary{}, err
				}
				if err := budget.ValidateSnapshot(c.Budget); err != nil {
					return recoverySummary{}, err
				}
			}
		}
		fullChainMS = append(fullChainMS, time.Since(t1).Seconds()*1000)
	}

	// Materialize workspace and measure Restore, Matches, Capture.
	wsParent, err := os.MkdirTemp(workParent, "stepbench-ws-")
	if err != nil {
		return recoverySummary{}, err
	}
	defer os.RemoveAll(wsParent)
	wsDir := filepath.Join(wsParent, "workspace")
	if err := os.Mkdir(wsDir, 0755); err != nil {
		return recoverySummary{}, err
	}

	for i := 0; i < iters; i++ {
		t0 := time.Now()
		if err := headCP.Workspace.Restore(ctx, wsDir); err != nil {
			return recoverySummary{}, err
		}
		restoreMS = append(restoreMS, time.Since(t0).Seconds()*1000)

		t1 := time.Now()
		if err := headCP.Workspace.Matches(ctx, wsDir); err != nil {
			return recoverySummary{}, err
		}
		matchesMS = append(matchesMS, time.Since(t1).Seconds()*1000)

		t2 := time.Now()
		if _, err := stepresume.Capture(ctx, wsDir); err != nil {
			return recoverySummary{}, err
		}
		captureMS = append(captureMS, time.Since(t2).Seconds()*1000)
	}

	return recoverySummary{
		Iterations:       iters,
		LoadHeadOnly:     calcLatencyStats(headOnlyMS),
		LoadFullChain:    calcLatencyStats(fullChainMS),
		WorkspaceRestore: calcLatencyStats(restoreMS),
		WorkspaceMatches: calcLatencyStats(matchesMS),
		WorkspaceCapture: calcLatencyStats(captureMS),
	}, nil
}

func computePayloadStats(chain []stepresume.Checkpoint) payloadStats {
	s := payloadStats{CheckpointCount: len(chain)}
	if len(chain) == 0 {
		return s
	}
	s.MinMessages = len(chain[0].Continuation.Result.Messages)
	uniqueBlobs := map[string]int64{}
	for _, cp := range chain {
		m := len(cp.Continuation.Result.Messages)
		if m < s.MinMessages {
			s.MinMessages = m
		}
		if m > s.MaxMessages {
			s.MaxMessages = m
		}
		if b, err := json.Marshal(cp.Continuation); err == nil {
			s.TotalContinuationBytes += int64(len(b))
		}
		if b, err := json.Marshal(cp.Budget); err == nil {
			s.TotalBudgetBytes += int64(len(b))
		}
		for _, f := range cp.Workspace {
			if f.Directory {
				continue
			}
			s.TotalFileEntries++
			s.TotalWorkspaceRawBytes += int64(len(f.Data))
			sum := sha256.Sum256(f.Data)
			h := hex.EncodeToString(sum[:])
			if _, ok := uniqueBlobs[h]; !ok {
				uniqueBlobs[h] = int64(len(f.Data))
			}
		}
	}
	s.UniqueBlobCount = len(uniqueBlobs)
	for _, n := range uniqueBlobs {
		s.UniqueWorkspaceRawBytes += n
	}
	if s.TotalWorkspaceRawBytes > 0 {
		s.WorkspaceRedundancyPct = (1 - float64(s.UniqueWorkspaceRawBytes)/float64(s.TotalWorkspaceRawBytes)) * 100
	}
	head := chain[len(chain)-1]
	for _, f := range head.Workspace {
		if !f.Directory {
			s.HeadWorkspaceFiles++
			s.HeadWorkspaceBytes += int64(len(f.Data))
		}
	}
	return s
}

func calcLatencyStats(vals []float64) latencyStats {
	if len(vals) == 0 {
		return latencyStats{}
	}
	cp := append([]float64(nil), vals...)
	slices.Sort(cp)
	var sum float64
	for _, v := range cp {
		sum += v
	}
	return latencyStats{
		Count:   len(cp),
		TotalMS: sum,
		MinMS:   cp[0],
		P50MS:   percentile(cp, 0.50),
		P95MS:   percentile(cp, 0.95),
		P99MS:   percentile(cp, 0.99),
		MaxMS:   cp[len(cp)-1],
		MeanMS:  sum / float64(len(cp)),
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1)*p + 0.5)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func dirStats(root string) (int64, int) {
	var total int64
	var count int
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
			count++
		}
		return nil
	})
	return total, count
}

func runEnv(args []string) error {
	fs := flag.NewFlagSet("env", flag.ContinueOnError)
	outJSON := fs.String("out-json", "", "optional JSON output path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	info := collectEnv()
	raw, _ := json.MarshalIndent(info, "", "  ")
	fmt.Println(string(raw))
	if *outJSON != "" {
		return writePrettyJSON(*outJSON, info)
	}
	return nil
}

func collectEnv() envInfo {
	e := envInfo{
		CapturedAt: time.Now().UTC(),
		GOOS:       runtime.GOOS,
		GOARCH:     runtime.GOARCH,
		GoVersion:  runtime.Version(),
		NumCPU:     runtime.NumCPU(),
		CPUModel:   cmdOutput("sysctl", "-n", "machdep.cpu.brand_string"),
		Kernel:     cmdOutput("uname", "-srm"),
		GitCommit:  cmdOutput("git", "rev-parse", "HEAD"),
		GitDirty:   cmdOutput("git", "status", "--porcelain") != "",
	}
	if mem := cmdOutput("sysctl", "-n", "hw.memsize"); mem != "" {
		e.MemoryBytes, _ = strconv.ParseInt(mem, 10, 64)
	}
	if prod := cmdOutput("sw_vers", "-productName"); prod != "" {
		ver := cmdOutput("sw_vers", "-productVersion")
		build := cmdOutput("sw_vers", "-buildVersion")
		e.OSVersion = strings.TrimSpace(fmt.Sprintf("%s %s (%s)", prod, ver, build))
	}
	return e
}

func cmdOutput(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func writePrettyJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0644)
}

func writeStepCSV(path string, samples []stepSample) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write([]string{"run", "sequence", "phase", "messages", "workspace_files", "commit_ms", "fsync_count", "new_blobs", "delta_disk_bytes", "total_disk_bytes"}); err != nil {
		return err
	}
	for _, s := range samples {
		if err := w.Write([]string{
			strconv.Itoa(s.Run),
			strconv.Itoa(s.Sequence),
			s.Phase,
			strconv.Itoa(s.Messages),
			strconv.Itoa(s.WorkspaceFiles),
			fmt.Sprintf("%.3f", s.CommitMS),
			strconv.Itoa(s.FsyncCount),
			strconv.Itoa(s.NewBlobs),
			strconv.FormatInt(s.DeltaDiskBytes, 10),
			strconv.FormatInt(s.TotalDiskBytes, 10),
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
