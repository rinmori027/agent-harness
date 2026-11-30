package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/secacy/agent-harness/internal/stepresume"
)

type commitProfileReport struct {
	SourceDir       string       `json:"source_dir"`
	Runs            int          `json:"runs"`
	TotalCommits    int          `json:"total_commits"`
	FsyncsPerCommit int          `json:"fsyncs_per_commit"`
	GeneratedAt     time.Time    `json:"generated_at"`
	Environment     envInfo      `json:"environment"`
	Total           latencyStats `json:"total"`
	CPDigest        latencyStats `json:"cp_digest"`
	CPMarshal       latencyStats `json:"cp_marshal"`
	CPWrite         latencyStats `json:"cp_write"`
	CPFileFsync     latencyStats `json:"cp_file_fsync"`
	CPLink          latencyStats `json:"cp_link"`
	CPDirFsync      latencyStats `json:"cp_dir_fsync"`
	HeadWrite       latencyStats `json:"head_marshal_write"`
	HeadFileFsync   latencyStats `json:"head_file_fsync"`
	HeadRename      latencyStats `json:"head_rename"`
	HeadDirFsync    latencyStats `json:"head_dir_fsync"`
	// Grouped rollups for quick reading.
	SerializeTotal latencyStats `json:"rollup_serialize_digest_marshal"`
	WriteLinkTotal latencyStats `json:"rollup_write_link_rename"`
	FsyncTotal     latencyStats `json:"rollup_all_4_fsyncs"`
}

func runCommitProfile(args []string) error {
	fs := flag.NewFlagSet("commit-profile", flag.ContinueOnError)
	source := fs.String("source", "runs/p3-formal-v0.1.0-2026-11-02/remark42-02/host/session", "source session directory")
	runs := fs.Int("runs", 3, "number of full 113-step passes")
	workParent := fs.String("work-dir", "", "optional parent dir for temp stores")
	outJSON := fs.String("out-json", "", "optional JSON output path")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx := context.Background()
	_, chain, err := stepresume.LoadChain(ctx, stepresume.NewFileCheckpointStore(*source))
	if err != nil {
		return fmt.Errorf("load chain: %w", err)
	}

	var (
		totV, digV, marV, wV, cfsV, lnkV, cdsV []float64
		hwV, hfsV, hrnV, hdsV                  []float64
		serV, ioV, fsyncV                      []float64
	)

	for r := 1; r <= *runs; r++ {
		dir, err := os.MkdirTemp(*workParent, fmt.Sprintf("stepbench-prof-run%d-", r))
		if err != nil {
			return err
		}
		cpDir := filepath.Join(dir, "checkpoints")
		if err := os.Mkdir(cpDir, 0700); err != nil {
			_ = os.RemoveAll(dir)
			return err
		}
		for _, cp := range chain {
			tStart := time.Now()

			t0 := time.Now()
			sha := cp.Digest()
			dDigest := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			b, err := json.MarshalIndent(cp, "", "  ")
			if err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			b = append(b, '\n')
			dMarshal := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			f, err := os.CreateTemp(cpDir, ".step-pending-")
			if err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			tmpName := f.Name()
			if err := f.Chmod(0600); err != nil {
				_ = f.Close()
				_ = os.RemoveAll(dir)
				return err
			}
			if _, err := f.Write(b); err != nil {
				_ = f.Close()
				_ = os.RemoveAll(dir)
				return err
			}
			dWrite := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			if err := f.Sync(); err != nil {
				_ = f.Close()
				_ = os.RemoveAll(dir)
				return err
			}
			if err := f.Close(); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			dCPFileSync := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			dst := filepath.Join(cpDir, sha+".json")
			if err := os.Link(tmpName, dst); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			if err := os.Remove(tmpName); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			dCPLink := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			if err := benchSyncDir(cpDir); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			dCPDirSync := time.Since(t0).Seconds() * 1000

			// Head publish
			t0 = time.Now()
			hb, err := json.MarshalIndent(stepresume.Head{Version: 1, Sequence: cp.Sequence, SHA256: sha}, "", "  ")
			if err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			hb = append(hb, '\n')
			hf, err := os.CreateTemp(dir, ".step-pending-")
			if err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			hTmp := hf.Name()
			if err := hf.Chmod(0600); err != nil {
				_ = hf.Close()
				_ = os.RemoveAll(dir)
				return err
			}
			if _, err := hf.Write(hb); err != nil {
				_ = hf.Close()
				_ = os.RemoveAll(dir)
				return err
			}
			dHeadWrite := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			if err := hf.Sync(); err != nil {
				_ = hf.Close()
				_ = os.RemoveAll(dir)
				return err
			}
			if err := hf.Close(); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			dHeadFileSync := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			if err := os.Rename(hTmp, filepath.Join(dir, "head.json")); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			dHeadRename := time.Since(t0).Seconds() * 1000

			t0 = time.Now()
			if err := benchSyncDir(dir); err != nil {
				_ = os.RemoveAll(dir)
				return err
			}
			dHeadDirSync := time.Since(t0).Seconds() * 1000

			dTotal := time.Since(tStart).Seconds() * 1000

			totV = append(totV, dTotal)
			digV = append(digV, dDigest)
			marV = append(marV, dMarshal)
			wV = append(wV, dWrite)
			cfsV = append(cfsV, dCPFileSync)
			lnkV = append(lnkV, dCPLink)
			cdsV = append(cdsV, dCPDirSync)
			hwV = append(hwV, dHeadWrite)
			hfsV = append(hfsV, dHeadFileSync)
			hrnV = append(hrnV, dHeadRename)
			hdsV = append(hdsV, dHeadDirSync)

			serV = append(serV, dDigest+dMarshal)
			ioV = append(ioV, dWrite+dCPLink+dHeadWrite+dHeadRename)
			fsyncV = append(fsyncV, dCPFileSync+dCPDirSync+dHeadFileSync+dHeadDirSync)
		}
		_ = os.RemoveAll(dir)
	}

	rep := commitProfileReport{
		SourceDir:       *source,
		Runs:            *runs,
		TotalCommits:    len(totV),
		FsyncsPerCommit: 4,
		GeneratedAt:     time.Now().UTC(),
		Environment:     collectEnv(),
		Total:           calcLatencyStats(totV),
		CPDigest:        calcLatencyStats(digV),
		CPMarshal:       calcLatencyStats(marV),
		CPWrite:         calcLatencyStats(wV),
		CPFileFsync:     calcLatencyStats(cfsV),
		CPLink:          calcLatencyStats(lnkV),
		CPDirFsync:      calcLatencyStats(cdsV),
		HeadWrite:       calcLatencyStats(hwV),
		HeadFileFsync:   calcLatencyStats(hfsV),
		HeadRename:      calcLatencyStats(hrnV),
		HeadDirFsync:    calcLatencyStats(hdsV),
		SerializeTotal:  calcLatencyStats(serV),
		WriteLinkTotal:  calcLatencyStats(ioV),
		FsyncTotal:      calcLatencyStats(fsyncV),
	}

	totMean := rep.Total.MeanMS
	fmt.Printf("Commit Internal Breakdown (%d commits, %d fsyncs/commit):\n", rep.TotalCommits, rep.FsyncsPerCommit)
	fmt.Printf("  %-26s mean=%6.2fms  p50=%6.2fms  p99=%6.2fms  share=%5.1f%%\n", "Total", rep.Total.MeanMS, rep.Total.P50MS, rep.Total.P99MS, 100.0)
	fmt.Printf("  %-26s mean=%6.2fms  p50=%6.2fms  p99=%6.2fms  share=%5.1f%%\n", "Serialize (digest+marshal)", rep.SerializeTotal.MeanMS, rep.SerializeTotal.P50MS, rep.SerializeTotal.P99MS, rep.SerializeTotal.MeanMS/totMean*100)
	fmt.Printf("    cp_digest                mean=%6.2fms  p50=%6.2fms\n", rep.CPDigest.MeanMS, rep.CPDigest.P50MS)
	fmt.Printf("    cp_marshal_indent        mean=%6.2fms  p50=%6.2fms\n", rep.CPMarshal.MeanMS, rep.CPMarshal.P50MS)
	fmt.Printf("  %-26s mean=%6.2fms  p50=%6.2fms  p99=%6.2fms  share=%5.1f%%\n", "Write+Link+Rename", rep.WriteLinkTotal.MeanMS, rep.WriteLinkTotal.P50MS, rep.WriteLinkTotal.P99MS, rep.WriteLinkTotal.MeanMS/totMean*100)
	fmt.Printf("    cp_write (~1MiB)         mean=%6.2fms  p50=%6.2fms\n", rep.CPWrite.MeanMS, rep.CPWrite.P50MS)
	fmt.Printf("    cp_link+unlink           mean=%6.2fms  p50=%6.2fms\n", rep.CPLink.MeanMS, rep.CPLink.P50MS)
	fmt.Printf("    head_write+rename        mean=%6.2fms  p50=%6.2fms\n", rep.HeadWrite.MeanMS+rep.HeadRename.MeanMS, rep.HeadWrite.P50MS+rep.HeadRename.P50MS)
	fmt.Printf("  %-26s mean=%6.2fms  p50=%6.2fms  p99=%6.2fms  share=%5.1f%%\n", "All 4 fsyncs", rep.FsyncTotal.MeanMS, rep.FsyncTotal.P50MS, rep.FsyncTotal.P99MS, rep.FsyncTotal.MeanMS/totMean*100)
	fmt.Printf("    cp_file_fsync            mean=%6.2fms  p50=%6.2fms\n", rep.CPFileFsync.MeanMS, rep.CPFileFsync.P50MS)
	fmt.Printf("    cp_dir_fsync             mean=%6.2fms  p50=%6.2fms\n", rep.CPDirFsync.MeanMS, rep.CPDirFsync.P50MS)
	fmt.Printf("    head_file_fsync          mean=%6.2fms  p50=%6.2fms\n", rep.HeadFileFsync.MeanMS, rep.HeadFileFsync.P50MS)
	fmt.Printf("    head_dir_fsync           mean=%6.2fms  p50=%6.2fms\n", rep.HeadDirFsync.MeanMS, rep.HeadDirFsync.P50MS)

	if *outJSON != "" {
		return writePrettyJSON(*outJSON, rep)
	}
	return nil
}

func benchSyncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	err1 := d.Sync()
	err2 := d.Close()
	if err1 != nil {
		return err1
	}
	return err2
}
