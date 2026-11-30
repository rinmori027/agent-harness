package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"time"
)

var activeP2Cases = []string{
	"L1", "L2", "L3", "L4",
	"T1", "T2", "T3",
	"C1", "C2", "C3", "C4",
	"D1", "D2", "D3", "D4",
	"P1", "P2", "P4",
}

type p2ArmRecord struct {
	CaseID           string `json:"case_id"`
	Arm              string `json:"arm"`
	WallMS           int64  `json:"wall_ms"`
	PostFaultMS      int64  `json:"post_fault_ms"`
	IncrementalCalls int    `json:"incremental_calls"`
	CheckpointBytes  int64  `json:"checkpoint_bytes"`
}

type traceLine struct {
	Sequence int64           `json:"sequence"`
	Kind     string          `json:"kind"`
	Phase    string          `json:"phase"`
	Status   string          `json:"status"`
	At       time.Time       `json:"at"`
	Data     json.RawMessage `json:"data"`
}

type armBreakdown struct {
	WallMS            int64   `json:"wall_ms"`
	PostFaultMS       int64   `json:"post_fault_ms"`
	IncrementalCalls  int     `json:"incremental_calls"`
	CheckpointBytes   int64   `json:"checkpoint_bytes"`
	TraceEvents       int     `json:"trace_events"`
	TraceTotalMS      float64 `json:"trace_total_ms"`
	NonTraceMS        float64 `json:"non_trace_ms"`
	CheckpointMS      float64 `json:"checkpoint_ms"`
	CheckpointCount   int     `json:"checkpoint_count"`
	BudgetMS          float64 `json:"budget_ms"`
	ModelMS           float64 `json:"model_ms"`
	ToolLocalMS       float64 `json:"tool_local_ms"`
	ToolDockerMS      float64 `json:"tool_docker_ms"`
	DockerCreateMS    float64 `json:"docker_create_ms,omitempty"`
	DockerRunCleanMS  float64 `json:"docker_run_and_clean_ms,omitempty"`
	GoTestInnerMS     float64 `json:"go_test_inner_ms,omitempty"`
	TraceSyncMS       float64 `json:"trace_sync_ms"`
}

type caseComparison struct {
	CaseID          string       `json:"case_id"`
	Category        string       `json:"category"`
	SlowerThanR     bool         `json:"slower_than_r"`
	WallDiffRMinusS int64        `json:"wall_diff_r_minus_s_ms"`
	PostDiffRMinusS int64        `json:"post_diff_r_minus_s_ms"`
	S               armBreakdown `json:"s"`
	R               armBreakdown `json:"r"`
}

type groupSummary struct {
	Name            string  `json:"name"`
	Count           int     `json:"count"`
	AvgWallDiffMS   float64 `json:"avg_wall_diff_r_minus_s_ms"`
	AvgPostDiffMS   float64 `json:"avg_post_diff_r_minus_s_ms"`
	AvgSCheckpoint  float64 `json:"avg_s_checkpoint_ms"`
	AvgSBudget      float64 `json:"avg_s_budget_ms"`
	AvgSModel       float64 `json:"avg_s_model_ms"`
	AvgSToolLocal   float64 `json:"avg_s_tool_local_ms"`
	AvgSToolDocker  float64 `json:"avg_s_tool_docker_ms"`
	AvgSTraceSync   float64 `json:"avg_s_trace_sync_ms"`
	AvgSNonTrace    float64 `json:"avg_s_non_trace_ms"`
	AvgRBudget      float64 `json:"avg_r_budget_ms"`
	AvgRModel       float64 `json:"avg_r_model_ms"`
	AvgRToolDocker  float64 `json:"avg_r_tool_docker_ms"`
	AvgRTraceSync   float64 `json:"avg_r_trace_sync_ms"`
	AvgRNonTrace    float64 `json:"avg_r_non_trace_ms"`
}

type p2BreakdownReport struct {
	SourceDir   string           `json:"source_dir"`
	GeneratedAt time.Time        `json:"generated_at"`
	ActiveCases int              `json:"active_cases"`
	SlowerCount int              `json:"slower_count"`
	FasterCount int              `json:"faster_count"`
	Groups      []groupSummary   `json:"groups"`
	Cases       []caseComparison `json:"cases"`
}

var goTestSecRe = regexp.MustCompile(`ok\s+\S+\s+([0-9.]+)s`)

func runP2Breakdown(args []string) error {
	fs := flag.NewFlagSet("p2-breakdown", flag.ContinueOnError)
	source := fs.String("source", "runs/p2-formal-v0.1.0-2026-11-01", "P2 controlled experiment root directory")
	outJSON := fs.String("out-json", "", "optional JSON output path")
	outCSV := fs.String("out-csv", "", "optional CSV output path")
	if err := fs.Parse(args); err != nil {
		return err
	}

	report := p2BreakdownReport{
		SourceDir:   *source,
		GeneratedAt: time.Now().UTC(),
		ActiveCases: len(activeP2Cases),
	}

	var slowerGroup, fasterNonDockerGroup, dockerGroup []caseComparison
	for _, cid := range activeP2Cases {
		sArm, err := analyzeArm(*source, cid, "S")
		if err != nil {
			return fmt.Errorf("%s-S: %w", cid, err)
		}
		rArm, err := analyzeArm(*source, cid, "R")
		if err != nil {
			return fmt.Errorf("%s-R: %w", cid, err)
		}
		diffWall := rArm.WallMS - sArm.WallMS
		diffPost := rArm.PostFaultMS - sArm.PostFaultMS
		comp := caseComparison{
			CaseID:          cid,
			Category:        caseCategory(cid),
			SlowerThanR:     diffWall < 0,
			WallDiffRMinusS: diffWall,
			PostDiffRMinusS: diffPost,
			S:               sArm,
			R:               rArm,
		}
		report.Cases = append(report.Cases, comp)
		if comp.SlowerThanR {
			report.SlowerCount++
			slowerGroup = append(slowerGroup, comp)
		} else {
			report.FasterCount++
			if comp.Category == "docker" {
				dockerGroup = append(dockerGroup, comp)
			} else {
				fasterNonDockerGroup = append(fasterNonDockerGroup, comp)
			}
		}
	}

	report.Groups = []groupSummary{
		summarizeGroup("slower_s_than_r (7/18)", slowerGroup),
		summarizeGroup("faster_non_docker (7/18)", fasterNonDockerGroup),
		summarizeGroup("faster_docker (4/18)", dockerGroup),
		summarizeGroup("all_active (18/18)", report.Cases),
	}

	printP2Table(report)

	if *outJSON != "" {
		if err := writePrettyJSON(*outJSON, report); err != nil {
			return err
		}
	}
	if *outCSV != "" {
		if err := writeP2CSV(*outCSV, report.Cases); err != nil {
			return err
		}
	}
	return nil
}

func caseCategory(cid string) string {
	switch cid[0] {
	case 'L':
		return "llm_in_flight"
	case 'T':
		return "tool_exec"
	case 'C':
		return "checkpoint_write"
	case 'D':
		return "docker"
	case 'P':
		return "process_kill"
	default:
		return "other"
	}
}

func analyzeArm(root, cid, arm string) (armBreakdown, error) {
	dir := filepath.Join(root, cid+"-"+arm)
	raw, err := os.ReadFile(filepath.Join(dir, "arm.json"))
	if err != nil {
		return armBreakdown{}, err
	}
	var rec p2ArmRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return armBreakdown{}, err
	}
	var tracePath string
	if arm == "S" {
		matches, err := filepath.Glob(filepath.Join(dir, "session", "generations", "*", "trace.jsonl"))
		if err != nil || len(matches) == 0 {
			return armBreakdown{}, fmt.Errorf("missing S trace in %s", dir)
		}
		sort.Strings(matches)
		tracePath = matches[len(matches)-1]
	} else {
		tracePath = filepath.Join(dir, "comparison-restart", "trace.jsonl")
	}
	events, err := readTraceLines(tracePath)
	if err != nil {
		return armBreakdown{}, err
	}
	b := armBreakdown{
		WallMS:           rec.WallMS,
		PostFaultMS:      rec.PostFaultMS,
		IncrementalCalls: rec.IncrementalCalls,
		CheckpointBytes:  rec.CheckpointBytes,
		TraceEvents:      len(events),
	}
	if len(events) >= 2 {
		b.TraceTotalMS = events[len(events)-1].At.Sub(events[0].At).Seconds() * 1000
		b.NonTraceMS = float64(rec.PostFaultMS) - b.TraceTotalMS
	}
	for i := 1; i < len(events); i++ {
		prev, cur := events[i-1], events[i]
		dt := cur.At.Sub(prev.At).Seconds() * 1000
		pk, pp := prev.Kind, prev.Phase
		ck, cp := cur.Kind, cur.Phase
		switch {
		case pk == "budget_reserve" && pp == "begin" && ck == "budget_reserve" && cp == "end":
			b.BudgetMS += dt
		case pk == "budget_settle" && pp == "begin" && ck == "budget_settle" && cp == "end":
			b.BudgetMS += dt
		case pk == "budget_reserve" && pp == "end" && ck == "budget_settle" && cp == "begin":
			b.ModelMS += dt
		case pk == "tool_call" && pp == "begin" && ck == "tool_call" && cp == "end":
			name := toolNameFromBegin(prev.Data)
			if name == "go_check" {
				b.ToolDockerMS += dt
				if inner := parseGoTestInnerMS(cur.Data); inner > 0 {
					b.GoTestInnerMS += inner
				}
			} else {
				b.ToolLocalMS += dt
			}
		case arm == "S" && isCheckpointGap(pk, pp, ck, cp) && dt > 12.0:
			b.CheckpointMS += dt
			b.CheckpointCount++
		default:
			b.TraceSyncMS += dt
		}
	}
	if b.ToolDockerMS > 0 {
		createMS, runCleanMS := measureDockerResources(dir, events[0].At)
		b.DockerCreateMS = createMS
		b.DockerRunCleanMS = runCleanMS
	}
	return b, nil
}

func isCheckpointGap(pk, pp, ck, cp string) bool {
	if pk == "agent_boundary" && pp == "end" && (ck == "llm_call" || ck == "tool_call" || ck == "agent_boundary") {
		return true
	}
	if (pk == "llm_call" || pk == "tool_call") && pp == "end" && (ck == "agent_boundary" || ck == "agent") {
		return true
	}
	return false
}

func toolNameFromBegin(raw json.RawMessage) string {
	var payload struct {
		Call struct {
			Name string `json:"Name"`
		} `json:"Call"`
	}
	if json.Unmarshal(raw, &payload) == nil && payload.Call.Name != "" {
		return payload.Call.Name
	}
	var lower struct {
		Call struct {
			Name string `json:"name"`
		} `json:"call"`
	}
	_ = json.Unmarshal(raw, &lower)
	return lower.Call.Name
}

func parseGoTestInnerMS(raw json.RawMessage) float64 {
	var payload struct {
		Result struct {
			Content string `json:"Content"`
		} `json:"Result"`
	}
	if json.Unmarshal(raw, &payload) != nil {
		return 0
	}
	m := goTestSecRe.FindStringSubmatch(payload.Result.Content)
	if len(m) != 2 {
		return 0
	}
	sec, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0
	}
	return sec * 1000
}

func measureDockerResources(armDir string, traceStart time.Time) (createMS, runCleanMS float64) {
	resDir := filepath.Join(armDir, "resources")
	entries, err := os.ReadDir(resDir)
	if err != nil {
		return 0, 0
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		p := filepath.Join(resDir, e.Name())
		disp, err1 := os.Stat(filepath.Join(p, "dispatch.json"))
		created, err2 := os.Stat(filepath.Join(p, "created.json"))
		removed, err3 := os.Stat(filepath.Join(p, "removed.json"))
		if err1 != nil || err2 != nil || err3 != nil {
			continue
		}
		if disp.ModTime().Before(traceStart.Add(-100 * time.Millisecond)) {
			continue
		}
		createMS += created.ModTime().Sub(disp.ModTime()).Seconds() * 1000
		runCleanMS += removed.ModTime().Sub(created.ModTime()).Seconds() * 1000
	}
	return createMS, runCleanMS
}

func readTraceLines(path string) ([]traceLine, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var lines []traceLine
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for sc.Scan() {
		var tl traceLine
		if err := json.Unmarshal(sc.Bytes(), &tl); err != nil {
			return nil, err
		}
		lines = append(lines, tl)
	}
	return lines, sc.Err()
}

func summarizeGroup(name string, items []caseComparison) groupSummary {
	g := groupSummary{Name: name, Count: len(items)}
	if len(items) == 0 {
		return g
	}
	n := float64(len(items))
	for _, c := range items {
		g.AvgWallDiffMS += float64(c.WallDiffRMinusS) / n
		g.AvgPostDiffMS += float64(c.PostDiffRMinusS) / n
		g.AvgSCheckpoint += c.S.CheckpointMS / n
		g.AvgSBudget += c.S.BudgetMS / n
		g.AvgSModel += c.S.ModelMS / n
		g.AvgSToolLocal += c.S.ToolLocalMS / n
		g.AvgSToolDocker += c.S.ToolDockerMS / n
		g.AvgSTraceSync += c.S.TraceSyncMS / n
		g.AvgSNonTrace += c.S.NonTraceMS / n
		g.AvgRBudget += c.R.BudgetMS / n
		g.AvgRModel += c.R.ModelMS / n
		g.AvgRToolDocker += c.R.ToolDockerMS / n
		g.AvgRTraceSync += c.R.TraceSyncMS / n
		g.AvgRNonTrace += c.R.NonTraceMS / n
	}
	return g
}

func printP2Table(r p2BreakdownReport) {
	fmt.Printf("P2 Active Continuation Breakdown (%d cases: %d S<R faster, %d S>R slower)\n", r.ActiveCases, r.FasterCount, r.SlowerCount)
	fmt.Printf("%-4s %6s %6s %6s | %6s %6s %5s %5s %6s %5s %6s | %6s %5s %6s %5s %6s\n",
		"Case", "S_wall", "R_wall", "R-S",
		"S_ckpt", "S_budg", "S_mod", "S_loc", "S_dock", "S_trc", "S_nonT",
		"R_budg", "R_mod", "R_dock", "R_trc", "R_nonT")
	for _, c := range r.Cases {
		flag := " "
		if c.SlowerThanR {
			flag = "*"
		}
		fmt.Printf("%-4s %6d %6d %+5d%s| %6.0f %6.0f %5.0f %5.0f %6.0f %5.0f %6.0f | %6.0f %5.0f %6.0f %5.0f %6.0f\n",
			c.CaseID, c.S.WallMS, c.R.WallMS, c.WallDiffRMinusS, flag,
			c.S.CheckpointMS, c.S.BudgetMS, c.S.ModelMS, c.S.ToolLocalMS, c.S.ToolDockerMS, c.S.TraceSyncMS, c.S.NonTraceMS,
			c.R.BudgetMS, c.R.ModelMS, c.R.ToolDockerMS, c.R.TraceSyncMS, c.R.NonTraceMS)
	}
	fmt.Println("\nGroup averages (ms):")
	for _, g := range r.Groups {
		fmt.Printf("  %-26s n=%2d R-S=%+6.1f post=%+6.1f | S(ckpt=%5.1f budg=%4.1f mod=%4.1f dock=%6.1f trc=%5.1f nonT=%5.1f) | R(budg=%4.1f mod=%4.1f dock=%6.1f trc=%5.1f nonT=%5.1f)\n",
			g.Name, g.Count, g.AvgWallDiffMS, g.AvgPostDiffMS,
			g.AvgSCheckpoint, g.AvgSBudget, g.AvgSModel, g.AvgSToolDocker, g.AvgSTraceSync, g.AvgSNonTrace,
			g.AvgRBudget, g.AvgRModel, g.AvgRToolDocker, g.AvgRTraceSync, g.AvgRNonTrace)
	}
}

func writeP2CSV(path string, cases []caseComparison) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	header := []string{
		"case_id", "category", "slower_than_r", "s_wall_ms", "r_wall_ms", "wall_diff_r_minus_s_ms",
		"s_post_ms", "r_post_ms", "post_diff_r_minus_s_ms",
		"s_ckpt_count", "s_ckpt_ms", "s_budget_ms", "s_model_ms", "s_tool_local_ms", "s_tool_docker_ms", "s_docker_create_ms", "s_docker_run_clean_ms", "s_go_test_inner_ms", "s_trace_sync_ms", "s_non_trace_ms",
		"r_budget_ms", "r_model_ms", "r_tool_local_ms", "r_tool_docker_ms", "r_trace_sync_ms", "r_non_trace_ms",
	}
	if err := w.Write(header); err != nil {
		return err
	}
	for _, c := range cases {
		row := []string{
			c.CaseID, c.Category, strconv.FormatBool(c.SlowerThanR),
			strconv.FormatInt(c.S.WallMS, 10), strconv.FormatInt(c.R.WallMS, 10), strconv.FormatInt(c.WallDiffRMinusS, 10),
			strconv.FormatInt(c.S.PostFaultMS, 10), strconv.FormatInt(c.R.PostFaultMS, 10), strconv.FormatInt(c.PostDiffRMinusS, 10),
			strconv.Itoa(c.S.CheckpointCount),
			fmtMS(c.S.CheckpointMS), fmtMS(c.S.BudgetMS), fmtMS(c.S.ModelMS), fmtMS(c.S.ToolLocalMS), fmtMS(c.S.ToolDockerMS),
			fmtMS(c.S.DockerCreateMS), fmtMS(c.S.DockerRunCleanMS), fmtMS(c.S.GoTestInnerMS), fmtMS(c.S.TraceSyncMS), fmtMS(c.S.NonTraceMS),
			fmtMS(c.R.BudgetMS), fmtMS(c.R.ModelMS), fmtMS(c.R.ToolLocalMS), fmtMS(c.R.ToolDockerMS), fmtMS(c.R.TraceSyncMS), fmtMS(c.R.NonTraceMS),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func fmtMS(v float64) string { return fmt.Sprintf("%.2f", v) }
