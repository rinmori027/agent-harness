package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

type p3SlotBreakdown struct {
	Slot              string  `json:"slot"`
	TraceEvents       int     `json:"trace_events"`
	TotalMS           float64 `json:"total_ms"`
	ModelMS           float64 `json:"model_ms"`
	ToolDockerMS      float64 `json:"tool_docker_ms"`
	ToolLocalMS       float64 `json:"tool_local_ms"`
	CheckpointMS      float64 `json:"checkpoint_ms"`
	BudgetMS          float64 `json:"budget_ms"`
	TraceSyncMS       float64 `json:"trace_sync_ms"`
	PersistenceTotal  float64 `json:"persistence_total_ms"`
	CheckpointPct     float64 `json:"checkpoint_pct"`
	PersistencePct    float64 `json:"persistence_pct"`
	DockerPct         float64 `json:"docker_pct"`
	ModelPct          float64 `json:"model_pct"`
	CheckpointCount   int     `json:"checkpoint_count"`
	ModelCalls        int     `json:"model_calls"`
	DockerCalls       int     `json:"docker_calls"`
	EstimatedFsyncs   int     `json:"estimated_fsyncs"`
}

type p3BreakdownReport struct {
	SourceDir   string            `json:"source_dir"`
	GeneratedAt time.Time         `json:"generated_at"`
	Slots       []p3SlotBreakdown `json:"slots"`
}

func runP3Breakdown(args []string) error {
	fs := flag.NewFlagSet("p3-breakdown", flag.ContinueOnError)
	source := fs.String("source", "runs/p3-formal-v0.1.0-2026-11-02", "P3 formal experiment root directory")
	outJSON := fs.String("out-json", "", "optional JSON output path")
	outCSV := fs.String("out-csv", "", "optional CSV output path")
	if err := fs.Parse(args); err != nil {
		return err
	}

	matches, err := filepath.Glob(filepath.Join(*source, "*", "host", "session", "generations", "*", "trace.jsonl"))
	if err != nil {
		return err
	}
	sort.Strings(matches)

	rep := p3BreakdownReport{
		SourceDir:   *source,
		GeneratedAt: time.Now().UTC(),
	}

	for _, p := range matches {
		rel, _ := filepath.Rel(*source, p)
		slot := strings.Split(rel, string(filepath.Separator))[0]
		events, err := readTraceLines(p)
		if err != nil {
			return fmt.Errorf("%s: %w", slot, err)
		}
		if len(events) < 2 {
			continue
		}
		s := p3SlotBreakdown{
			Slot:        slot,
			TraceEvents: len(events),
			TotalMS:     events[len(events)-1].At.Sub(events[0].At).Seconds() * 1000,
		}
		for i := 1; i < len(events); i++ {
			prev, cur := events[i-1], events[i]
			dt := cur.At.Sub(prev.At).Seconds() * 1000
			pk, pp := prev.Kind, prev.Phase
			ck, cp := cur.Kind, cur.Phase
			switch {
			case pk == "budget_reserve" && pp == "begin" && ck == "budget_reserve" && cp == "end":
				s.BudgetMS += dt
			case pk == "budget_settle" && pp == "begin" && ck == "budget_settle" && cp == "end":
				s.BudgetMS += dt
			case pk == "budget_reserve" && pp == "end" && ck == "budget_settle" && cp == "begin":
				s.ModelMS += dt
				s.ModelCalls++
			case pk == "tool_call" && pp == "begin" && ck == "tool_call" && cp == "end":
				name := toolNameFromBegin(prev.Data)
				if name == "go_check" || name == "run_command" || name == "go_test" {
					s.ToolDockerMS += dt
					s.DockerCalls++
				} else {
					s.ToolLocalMS += dt
				}
			case isCheckpointGap(pk, pp, ck, cp) && dt > 12.0:
				s.CheckpointMS += dt
				s.CheckpointCount++
			default:
				s.TraceSyncMS += dt
			}
		}
		s.PersistenceTotal = s.CheckpointMS + s.BudgetMS + s.TraceSyncMS
		if s.TotalMS > 0 {
			s.CheckpointPct = s.CheckpointMS / s.TotalMS * 100
			s.PersistencePct = s.PersistenceTotal / s.TotalMS * 100
			s.DockerPct = s.ToolDockerMS / s.TotalMS * 100
			s.ModelPct = s.ModelMS / s.TotalMS * 100
		}
		// 4 fsyncs per checkpoint + 4 fsyncs per model call (reserve+settle) + 1 fsync per trace event
		s.EstimatedFsyncs = s.CheckpointCount*4 + s.ModelCalls*4 + s.TraceEvents
		rep.Slots = append(rep.Slots, s)
	}

	fmt.Printf("%-14s %7s %7s %7s %6s %6s %6s | %6s %7s %6s | %5s %4s %4s %6s\n",
		"Slot", "Total_s", "Mod_s", "Dock_s", "Ckpt_s", "Budg_s", "Trc_s",
		"Ckpt%", "Pers%", "Dock%", "nCkpt", "nMod", "nDoc", "fsyncs")
	for _, s := range rep.Slots {
		fmt.Printf("%-14s %7.2f %7.2f %7.2f %6.2f %6.2f %6.2f | %5.2f%% %6.2f%% %5.1f%% | %5d %4d %4d %6d\n",
			s.Slot, s.TotalMS/1000, s.ModelMS/1000, s.ToolDockerMS/1000, s.CheckpointMS/1000, s.BudgetMS/1000, s.TraceSyncMS/1000,
			s.CheckpointPct, s.PersistencePct, s.DockerPct, s.CheckpointCount, s.ModelCalls, s.DockerCalls, s.EstimatedFsyncs)
	}

	if *outJSON != "" {
		if err := writePrettyJSON(*outJSON, rep); err != nil {
			return err
		}
	}
	if *outCSV != "" {
		if err := writeP3CSV(*outCSV, rep.Slots); err != nil {
			return err
		}
	}
	return nil
}

func writeP3CSV(path string, slots []p3SlotBreakdown) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write([]string{
		"slot", "total_ms", "model_ms", "tool_docker_ms", "tool_local_ms",
		"checkpoint_ms", "budget_ms", "trace_sync_ms", "persistence_total_ms",
		"checkpoint_pct", "persistence_pct", "docker_pct", "model_pct",
		"checkpoint_count", "model_calls", "docker_calls", "trace_events", "estimated_fsyncs",
	}); err != nil {
		return err
	}
	for _, s := range slots {
		if err := w.Write([]string{
			s.Slot, fmtMS(s.TotalMS), fmtMS(s.ModelMS), fmtMS(s.ToolDockerMS), fmtMS(s.ToolLocalMS),
			fmtMS(s.CheckpointMS), fmtMS(s.BudgetMS), fmtMS(s.TraceSyncMS), fmtMS(s.PersistenceTotal),
			fmtMS(s.CheckpointPct), fmtMS(s.PersistencePct), fmtMS(s.DockerPct), fmtMS(s.ModelPct),
			strconv.Itoa(s.CheckpointCount), strconv.Itoa(s.ModelCalls), strconv.Itoa(s.DockerCalls),
			strconv.Itoa(s.TraceEvents), strconv.Itoa(s.EstimatedFsyncs),
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
