package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"strings"

	"github.com/secacy/agent-harness/internal/runtime"
)

func cmdAudit(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		printAuditUsage()
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list":
		return cmdAuditList(ctx, rest)
	case "record":
		return cmdAuditRecord(ctx, rest)
	default:
		printAuditUsage()
		return fmt.Errorf("unknown audit subcommand %q", sub)
	}
}

func printAuditUsage() {
	fmt.Print(`harness audit — Inspect and record sampling audits for auto-approved changes

Usage:
  harness audit list   --spec <changeset.json>
  harness audit record --spec <changeset.json> --repo <id> (--pass | --fail) --auditor <name> [--note <msg>]
`)
}

func cmdAuditList(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("audit list", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" {
		return errors.New("--spec is required")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	st := coord.State()
	sum := runtime.SummarizeAudits(st.Audits)
	fmt.Printf("Sampling Audits for ChangeSet %s | sampled=%d completed=%d pending=%d failed=%d\n",
		st.ChangeSetID, sum.SampledTotal, sum.CompletedTotal, sum.PendingTotal, sum.FailedAudits)
	if sum.CompletedTotal > 0 {
		fmt.Printf("Unbiased Empirical Miss Rate Estimate: %.1f%% (95%% Wilson CI [%.1f%%, %.1f%%])\n",
			sum.EmpiricalMissEst*100, sum.CI95Low*100, sum.CI95High*100)
	}
	if len(st.Audits) == 0 {
		fmt.Println("No sampling audits recorded yet.")
		return nil
	}
	fmt.Printf("%-18s %-14s %-10s %-10s %-12s %s\n", "REPO", "ARTIFACT", "RISK_TIER", "STATUS", "AUDITOR", "NOTE")
	for _, a := range st.Audits {
		status := "pending"
		if a.Completed {
			if a.Passed {
				status = "PASS"
			} else {
				status = "FAIL"
			}
		}
		art := a.ArtifactID
		if len(art) > 12 {
			art = art[:12]
		}
		fmt.Printf("%-18s %-14s %-10s %-10s %-12s %s\n", a.RepoID, art, a.RiskTier, status, a.Auditor, a.Note)
	}
	return nil
}

func cmdAuditRecord(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("audit record", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	repoID := fs.String("repo", "", "target repository ID")
	passFlag := fs.Bool("pass", false, "mark sampled artifact as correct")
	failFlag := fs.Bool("fail", false, "mark sampled artifact as erroneous (escaped bug)")
	auditor := fs.String("auditor", "operator", "auditor identity")
	note := fs.String("note", "", "optional audit note")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" || strings.TrimSpace(*repoID) == "" {
		return errors.New("--spec and --repo are required")
	}
	if *passFlag == *failFlag {
		return errors.New("specify exactly one of --pass or --fail")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	st := coord.State()
	n := st.Nodes[*repoID]
	if n == nil {
		return fmt.Errorf("unknown repo %q", *repoID)
	}
	if err := coord.RecordAudit(ctx, *repoID, n.ActiveArtifactID, strings.TrimSpace(*auditor), *passFlag, strings.TrimSpace(*note)); err != nil {
		return err
	}
	sum := runtime.SummarizeAudits(coord.State().Audits)
	fmt.Printf("Recorded audit for %s (passed=%v). Completed=%d, Empirical Miss Rate=%.1f%% [%.1f%%, %.1f%%]\n",
		*repoID, *passFlag, sum.CompletedTotal, sum.EmpiricalMissEst*100, sum.CI95Low*100, sum.CI95High*100)
	return nil
}
