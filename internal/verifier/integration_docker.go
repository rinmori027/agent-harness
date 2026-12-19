package verifier

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

type containerProbeConfig struct {
	Name          string   `json:"name"`
	OrderDir      string   `json:"order_dir"`
	BillingDir    string   `json:"billing_dir"`
	OrderWorkDirs []string `json:"order_work_dirs,omitempty"`
	BillWorkDirs  []string `json:"bill_work_dirs,omitempty"`
	DisableGoWork bool     `json:"disable_go_work"`
	TenantID      string   `json:"tenant_id"`
	TraceID       string   `json:"trace_id"`
	OrderID       string   `json:"order_id"`
	SKU           string   `json:"sku"`
	Quantity      int      `json:"quantity"`
	AmountCent    int64    `json:"amount_cent"`
}

// runOrderBillingIntegrationInDocker executes the full cross-service build,
// loopback process startup (127.0.0.1), and HTTP POST /v1/orders -> POST /v1/charge
// verification strictly inside a single --network=none --read-only Docker container,
// ensuring untrusted candidate binaries NEVER execute on the host.
func runOrderBillingIntegrationInDocker(ctx context.Context, name string, spec ServiceIntegrationSpec, orderUps, billingUps map[string]string) ServiceIntegrationResult {
	res := ServiceIntegrationResult{Name: name}

	probeDir, err := os.MkdirTemp("", "harness-docker-probe-*")
	if err != nil {
		res.Error = fmt.Sprintf("mktemp probe dir: %v", err)
		return res
	}
	defer os.RemoveAll(probeDir)

	orderAbs, err := resolveRealDir(spec.OrderDir)
	if err != nil {
		res.Error = fmt.Sprintf("resolve order dir: %v", err)
		return res
	}
	billingAbs, err := resolveRealDir(spec.BillingDir)
	if err != nil {
		res.Error = fmt.Sprintf("resolve billing dir: %v", err)
		return res
	}

	mounts := []execution.ReadOnlyMount{
		{Name: "harness-probe", HostDir: probeDir},
		{Name: "order-svc", HostDir: orderAbs},
		{Name: "billing-svc", HostDir: billingAbs},
	}

	var orderWorkDirs, billWorkDirs []string
	if !spec.DisableGoWork {
		orderWorkDirs = append(orderWorkDirs, "/workspace/order-svc")
		billWorkDirs = append(billWorkDirs, "/workspace/billing-svc")

		addUpstreams := func(prefix string, ups map[string]string, dst *[]string) error {
			ids := make([]string, 0, len(ups))
			for id := range ups {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			for _, id := range ids {
				abs, err := resolveRealDir(ups[id])
				if err != nil {
					return fmt.Errorf("resolve upstream %s: %w", id, err)
				}
				mountName := prefix + "-" + id
				mounts = append(mounts, execution.ReadOnlyMount{Name: mountName, HostDir: abs})
				*dst = append(*dst, "/workspace/"+mountName)
			}
			return nil
		}
		if err := addUpstreams("oup", orderUps, &orderWorkDirs); err != nil {
			res.Error = err.Error()
			return res
		}
		if err := addUpstreams("bup", billingUps, &billWorkDirs); err != nil {
			res.Error = err.Error()
			return res
		}
	}

	probeCfg := containerProbeConfig{
		Name:          name,
		OrderDir:      "/workspace/order-svc",
		BillingDir:    "/workspace/billing-svc",
		OrderWorkDirs: orderWorkDirs,
		BillWorkDirs:  billWorkDirs,
		DisableGoWork: spec.DisableGoWork,
		TenantID:      spec.TenantID,
		TraceID:       spec.TraceID,
		OrderID:       spec.OrderID,
		SKU:           spec.SKU,
		Quantity:      spec.Quantity,
		AmountCent:    spec.AmountCent,
	}
	cfgBytes, err := json.Marshal(probeCfg)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	if err := os.WriteFile(filepath.Join(probeDir, "go.mod"), []byte("module harnessprobe\n\ngo 1.25.0\n"), 0o444); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := os.WriteFile(filepath.Join(probeDir, "probe.json"), cfgBytes, 0o444); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := os.WriteFile(filepath.Join(probeDir, "main.go"), []byte(dockerProbeMainSource), 0o444); err != nil {
		res.Error = err.Error()
		return res
	}

	execReq := execution.Request{
		Args:                      []string{"go", "run", "/workspace/harness-probe/main.go", "/workspace/harness-probe/probe.json"},
		Directory:                 probeDir,
		ReadOnlyMounts:            mounts,
		ReadOnlyGoModCacheDir:     spec.GoModCacheDir,
		PersistentGoCacheDir:      spec.GoCacheDir,
		PersistentGoCacheReadOnly: spec.GoCacheDir != "",
	}
	execRes, err := spec.Backend.Run(ctx, execReq)
	if err != nil {
		res.Error = fmt.Sprintf("docker integration runner failed: %v (stderr: %s)", err, strings.TrimSpace(string(execRes.Stderr)))
		return res
	}

	// Parse the final JSON result line emitted by the in-container probe.
	var parsed ServiceIntegrationResult
	lines := strings.Split(strings.TrimSpace(string(execRes.Stdout)), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if strings.HasPrefix(line, "{") && json.Unmarshal([]byte(line), &parsed) == nil && parsed.Name != "" {
			return parsed
		}
	}
	res.Error = fmt.Sprintf("container probe produced no valid result (exit=%d stdout=%q stderr=%q)",
		execRes.ExitCode, strings.TrimSpace(string(execRes.Stdout)), strings.TrimSpace(string(execRes.Stderr)))
	return res
}

const dockerProbeMainSource = `package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type probeConfig struct {
	Name          string   ` + "`json:\"name\"`" + `
	OrderDir      string   ` + "`json:\"order_dir\"`" + `
	BillingDir    string   ` + "`json:\"billing_dir\"`" + `
	OrderWorkDirs []string ` + "`json:\"order_work_dirs\"`" + `
	BillWorkDirs  []string ` + "`json:\"bill_work_dirs\"`" + `
	DisableGoWork bool     ` + "`json:\"disable_go_work\"`" + `
	TenantID      string   ` + "`json:\"tenant_id\"`" + `
	TraceID       string   ` + "`json:\"trace_id\"`" + `
	OrderID       string   ` + "`json:\"order_id\"`" + `
	SKU           string   ` + "`json:\"sku\"`" + `
	Quantity      int      ` + "`json:\"quantity\"`" + `
	AmountCent    int64    ` + "`json:\"amount_cent\"`" + `
}

type probeResult struct {
	Name             string ` + "`json:\"name\"`" + `
	Passed           bool   ` + "`json:\"passed\"`" + `
	HTTPStatus       int    ` + "`json:\"http_status,omitempty\"`" + `
	ReservationToken string ` + "`json:\"reservation_token,omitempty\"`" + `
	BillingReceipt   string ` + "`json:\"billing_receipt,omitempty\"`" + `
	Error            string ` + "`json:\"error,omitempty\"`" + `
}

func emit(r probeResult) {
	b, _ := json.Marshal(r)
	fmt.Println(string(b))
}

func writeWork(path string, dirs []string) error {
	var b strings.Builder
	b.WriteString("go 1.25.0\n\nuse (\n")
	for _, d := range dirs {
		b.WriteString("\t" + d + "\n")
	}
	b.WriteString(")\n")
	return os.WriteFile(path, []byte(b.String()), 0o600)
}

func buildBin(ctx context.Context, repoDir, workFile, pkgPath, outBin string) error {
	cmd := exec.CommandContext(ctx, "go", "build", "-o", outBin, pkgPath)
	cmd.Dir = repoDir
	env := append([]string(nil), os.Environ()...)
	if workFile != "" {
		env = append(env, "GOWORK="+workFile)
	} else {
		env = append(env, "GOWORK=off")
	}
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func startProc(ctx context.Context, bin string, args ...string) (string, func(), error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	stop := func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}
	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if strings.HasPrefix(line, "READY ") {
				addrCh <- strings.TrimSpace(strings.TrimPrefix(line, "READY "))
				return
			}
		}
		if err := sc.Err(); err != nil {
			errCh <- err
			return
		}
		errCh <- errors.New("exited before READY")
	}()
	select {
	case a := <-addrCh:
		return a, stop, nil
	case e := <-errCh:
		stop()
		return "", nil, fmt.Errorf("%w (stderr: %s)", e, strings.TrimSpace(stderr.String()))
	case <-time.After(8 * time.Second):
		stop()
		return "", nil, fmt.Errorf("timeout waiting for READY (stderr: %s)", strings.TrimSpace(stderr.String()))
	}
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		emit(probeResult{Name: "probe", Error: err.Error()})
		return
	}
	var cfg probeConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		emit(probeResult{Name: "probe", Error: err.Error()})
		return
	}
	res := probeResult{Name: cfg.Name}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	var orderWork, billWork string
	if !cfg.DisableGoWork {
		orderWork = filepath.Join("/tmp", "order.work")
		billWork = filepath.Join("/tmp", "billing.work")
		if err := writeWork(orderWork, cfg.OrderWorkDirs); err != nil {
			res.Error = err.Error()
			emit(res)
			return
		}
		if err := writeWork(billWork, cfg.BillWorkDirs); err != nil {
			res.Error = err.Error()
			emit(res)
			return
		}
	}

	billBin := "/tmp/billing-svc-bin"
	orderBin := "/tmp/order-svc-bin"
	if err := buildBin(ctx, cfg.BillingDir, billWork, "./cmd/billing-svc", billBin); err != nil {
		res.Error = "build billing-svc: " + err.Error()
		emit(res)
		return
	}
	if err := buildBin(ctx, cfg.OrderDir, orderWork, "./cmd/order-svc", orderBin); err != nil {
		res.Error = "build order-svc: " + err.Error()
		emit(res)
		return
	}

	billAddr, stopBill, err := startProc(ctx, billBin, "-addr", "127.0.0.1:0")
	if err != nil {
		res.Error = "start billing-svc: " + err.Error()
		emit(res)
		return
	}
	defer stopBill()

	orderAddr, stopOrder, err := startProc(ctx, orderBin, "-addr", "127.0.0.1:0", "-billing-url", "http://"+billAddr)
	if err != nil {
		res.Error = "start order-svc: " + err.Error()
		emit(res)
		return
	}
	defer stopOrder()

	payload, _ := json.Marshal(map[string]any{
		"TenantID":   cfg.TenantID,
		"TraceID":    cfg.TraceID,
		"OrderID":    cfg.OrderID,
		"SKU":        cfg.SKU,
		"Quantity":   cfg.Quantity,
		"AmountCent": cfg.AmountCent,
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+orderAddr+"/v1/orders", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", cfg.TenantID)
	req.Header.Set("X-Trace-ID", cfg.TraceID)

	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		res.Error = "POST /v1/orders failed: " + err.Error()
		emit(res)
		return
	}
	defer resp.Body.Close()
	res.HTTPStatus = resp.StatusCode
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		res.Error = fmt.Sprintf("order-svc returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		emit(res)
		return
	}
	var out struct {
		ReservationToken string ` + "`json:\"reservation_token\"`" + `
		BillingReceipt   string ` + "`json:\"billing_receipt\"`" + `
	}
	if err := json.Unmarshal(body, &out); err != nil {
		res.Error = "decode response: " + err.Error()
		emit(res)
		return
	}
	if out.ReservationToken == "" || out.BillingReceipt == "" {
		res.Error = fmt.Sprintf("incomplete response: %+v", out)
		emit(res)
		return
	}
	res.Passed = true
	res.ReservationToken = out.ReservationToken
	res.BillingReceipt = out.BillingReceipt
	emit(res)
}
`
