package verifier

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

	"github.com/secacy/agent-harness/internal/execution"
)

// ServiceIntegrationSpec configures a real cross-process HTTP integration check
// between order-svc (caller) and billing-svc (callee). When Backend is a Docker
// executor, the entire build + loopback HTTP probe runs inside a single
// --network=none --read-only container (zero untrusted host execution).
type ServiceIntegrationSpec struct {
	Backend      execution.Executor
	OrderDir     string
	BillingDir   string
	UpstreamDirs map[string]string // optional compile upstreams for GOWORK build
	// OrderUpstreamDirs and BillingUpstreamDirs allow mixed-version builds where
	// order-svc and billing-svc compile against different upstream snapshots.
	OrderUpstreamDirs   map[string]string
	BillingUpstreamDirs map[string]string
	DisableGoWork bool
	GoModCacheDir string
	// GoCacheDir optionally reuses a clean per-verification build cache across
	// binary builds (avoiding repeated cold stdlib compiles).
	GoCacheDir string
	// Probe request payload sent to order-svc POST /v1/orders.
	TenantID   string
	TraceID    string
	OrderID    string
	SKU        string
	Quantity   int
	AmountCent int64
}

// ServiceIntegrationResult records the outcome of one cross-service HTTP probe.
type ServiceIntegrationResult struct {
	Name             string `json:"name"`
	Passed           bool   `json:"passed"`
	HTTPStatus       int    `json:"http_status,omitempty"`
	ReservationToken string `json:"reservation_token,omitempty"`
	BillingReceipt   string `json:"billing_receipt,omitempty"`
	Error            string `json:"error,omitempty"`
}

// MixedVersionSpec configures the 3-cell rolling-upgrade compatibility matrix:
//   - new_order -> new_billing
//   - old_order -> new_billing
//   - new_order -> old_billing
type MixedVersionSpec struct {
	Backend       execution.Executor
	OldOrderDir   string
	NewOrderDir   string
	OldBillingDir string
	NewBillingDir string
	OldUpstreams  map[string]string
	NewUpstreams  map[string]string
}

// MixedVersionReport summarizes all 3 cells of the mixed-version compatibility check.
type MixedVersionReport struct {
	NewToNew ServiceIntegrationResult `json:"new_to_new"`
	OldToNew ServiceIntegrationResult `json:"old_to_new"`
	NewToOld ServiceIntegrationResult `json:"new_to_old"`
}

// AllPassed returns true only if all 3 mixed-version combinations succeeded.
func (r MixedVersionReport) AllPassed() bool {
	return r.NewToNew.Passed && r.OldToNew.Passed && r.NewToOld.Passed
}

// VerifyOrderBillingIntegration compiles real cmd/billing-svc and cmd/order-svc
// binaries, starts both processes on ephemeral localhost ports, sends a real
// POST /v1/orders request to order-svc (which invokes billing-svc POST /v1/charge),
// and verifies the end-to-end response.
func VerifyOrderBillingIntegration(ctx context.Context, name string, spec ServiceIntegrationSpec) ServiceIntegrationResult {
	res := ServiceIntegrationResult{Name: name}
	if spec.OrderDir == "" || spec.BillingDir == "" {
		res.Error = "order and billing directories are required"
		return res
	}
	if spec.TenantID == "" {
		spec.TenantID = "tenant-integ"
	}
	if spec.TraceID == "" {
		spec.TraceID = "trace-integ-1"
	}
	if spec.OrderID == "" {
		spec.OrderID = "ord-integ-1"
	}
	if spec.SKU == "" {
		spec.SKU = "sku-integ"
	}
	if spec.Quantity <= 0 {
		spec.Quantity = 2
	}
	if spec.AmountCent <= 0 {
		spec.AmountCent = 500
	}

	orderUps := spec.OrderUpstreamDirs
	if len(orderUps) == 0 {
		orderUps = spec.UpstreamDirs
	}
	billingUps := spec.BillingUpstreamDirs
	if len(billingUps) == 0 {
		billingUps = spec.UpstreamDirs
	}

	// If a Docker execution backend is provided, run the entire build + loopback
	// cross-service HTTP probe strictly inside --network=none Docker!
	if spec.Backend != nil && spec.Backend.Info().Kind == execution.KindDocker {
		return runOrderBillingIntegrationInDocker(ctx, name, spec, orderUps, billingUps)
	}

	tmpDir, err := os.MkdirTemp("", "harness-integ-*")
	if err != nil {
		res.Error = fmt.Sprintf("mktemp: %v", err)
		return res
	}
	defer os.RemoveAll(tmpDir)

	goCache := spec.GoCacheDir
	if goCache == "" {
		goCache = filepath.Join(tmpDir, "gocache")
	}
	billingBin := filepath.Join(tmpDir, "billing-svc")
	if err := buildServiceBinary(ctx, spec.BillingDir, billingUps, spec.DisableGoWork, spec.GoModCacheDir, goCache, "./cmd/billing-svc", billingBin); err != nil {
		res.Error = fmt.Sprintf("build billing-svc: %v", err)
		return res
	}
	orderBin := filepath.Join(tmpDir, "order-svc")
	if err := buildServiceBinary(ctx, spec.OrderDir, orderUps, spec.DisableGoWork, spec.GoModCacheDir, goCache, "./cmd/order-svc", orderBin); err != nil {
		res.Error = fmt.Sprintf("build order-svc: %v", err)
		return res
	}

	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	billingAddr, stopBilling, err := startServiceProcess(runCtx, billingBin, "-addr", "127.0.0.1:0")
	if err != nil {
		res.Error = fmt.Sprintf("start billing-svc: %v", err)
		return res
	}
	defer stopBilling()

	orderAddr, stopOrder, err := startServiceProcess(runCtx, orderBin, "-addr", "127.0.0.1:0", "-billing-url", "http://"+billingAddr)
	if err != nil {
		res.Error = fmt.Sprintf("start order-svc: %v", err)
		return res
	}
	defer stopOrder()

	payload, _ := json.Marshal(map[string]any{
		"TenantID":   spec.TenantID,
		"TraceID":    spec.TraceID,
		"OrderID":    spec.OrderID,
		"SKU":        spec.SKU,
		"Quantity":   spec.Quantity,
		"AmountCent": spec.AmountCent,
	})
	req, err := http.NewRequestWithContext(runCtx, http.MethodPost, "http://"+orderAddr+"/v1/orders", bytes.NewReader(payload))
	if err != nil {
		res.Error = fmt.Sprintf("create request: %v", err)
		return res
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", spec.TenantID)
	req.Header.Set("X-Trace-ID", spec.TraceID)

	hc := &http.Client{Timeout: 5 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		res.Error = fmt.Sprintf("POST /v1/orders failed: %v", err)
		return res
	}
	defer resp.Body.Close()

	res.HTTPStatus = resp.StatusCode
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		res.Error = fmt.Sprintf("order-svc returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
		return res
	}

	var decoded struct {
		OrderID          string `json:"order_id"`
		ReservationToken string `json:"reservation_token"`
		BillingReceipt   string `json:"billing_receipt"`
	}
	if err := json.Unmarshal(bodyBytes, &decoded); err != nil {
		res.Error = fmt.Sprintf("decode order-svc response: %v (%s)", err, string(bodyBytes))
		return res
	}
	if decoded.ReservationToken == "" || decoded.BillingReceipt == "" {
		res.Error = fmt.Sprintf("incomplete cross-service response: %+v", decoded)
		return res
	}
	res.Passed = true
	res.ReservationToken = decoded.ReservationToken
	res.BillingReceipt = decoded.BillingReceipt
	return res
}

// VerifyMixedVersionMatrix runs real cross-process HTTP integration tests across
// new->new, old->new, and new->old combinations to catch breaking wire/header
// changes during rolling microservice deployments.
func VerifyMixedVersionMatrix(ctx context.Context, spec MixedVersionSpec) MixedVersionReport {
	sharedCache, err := os.MkdirTemp("", "harness-mixed-gocache-*")
	if err == nil {
		defer os.RemoveAll(sharedCache)
	}
	return MixedVersionReport{
		NewToNew: VerifyOrderBillingIntegration(ctx, "new_order->new_billing", ServiceIntegrationSpec{
			Backend:             spec.Backend,
			OrderDir:            spec.NewOrderDir,
			BillingDir:          spec.NewBillingDir,
			OrderUpstreamDirs:   spec.NewUpstreams,
			BillingUpstreamDirs: spec.NewUpstreams,
			GoCacheDir:          sharedCache,
		}),
		OldToNew: VerifyOrderBillingIntegration(ctx, "old_order->new_billing", ServiceIntegrationSpec{
			Backend:             spec.Backend,
			OrderDir:            spec.OldOrderDir,
			BillingDir:          spec.NewBillingDir,
			OrderUpstreamDirs:   spec.OldUpstreams,
			BillingUpstreamDirs: spec.NewUpstreams,
			GoCacheDir:          sharedCache,
		}),
		NewToOld: VerifyOrderBillingIntegration(ctx, "new_order->old_billing", ServiceIntegrationSpec{
			Backend:             spec.Backend,
			OrderDir:            spec.NewOrderDir,
			BillingDir:          spec.OldBillingDir,
			OrderUpstreamDirs:   spec.NewUpstreams,
			BillingUpstreamDirs: spec.OldUpstreams,
			GoCacheDir:          sharedCache,
		}),
	}
}

func buildServiceBinary(ctx context.Context, repoDir string, upstreamDirs map[string]string, disableGoWork bool, goModCacheDir, goCacheDir, pkgPath, outBin string) error {
	resolvedRepo, err := resolveRealDir(repoDir)
	if err != nil {
		return err
	}
	tmpDir, err := os.MkdirTemp("", "harness-build-svc-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	goWork := "off"
	if !disableGoWork {
		dirs := []string{resolvedRepo}
		for _, up := range upstreamDirs {
			r, err := resolveRealDir(up)
			if err != nil {
				return err
			}
			dirs = append(dirs, r)
		}
		workPath := filepath.Join(tmpDir, "go.work")
		if err := writeOverlayGoWork(workPath, dirs); err != nil {
			return err
		}
		goWork = workPath
	}

	if goCacheDir == "" {
		goCacheDir = filepath.Join(tmpDir, "gocache")
	}
	_ = os.MkdirAll(goCacheDir, 0o700)

	cmd := exec.CommandContext(ctx, "go", "build", "-o", outBin, pkgPath)
	cmd.Dir = resolvedRepo
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + filepath.Join(tmpDir, "home"),
		"TMPDIR=" + filepath.Join(tmpDir, "tmp"),
		"GOCACHE=" + goCacheDir,
		"GOPATH=" + filepath.Join(tmpDir, "gopath"),
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOWORK=" + goWork,
		"GOENV=off",
		"GOTOOLCHAIN=local",
		"GOFLAGS=-mod=readonly",
		"GOTELEMETRY=off",
		"CGO_ENABLED=0",
	}
	if goModCacheDir != "" {
		env = append(env, "GOMODCACHE="+goModCacheDir)
	} else {
		env = append(env, "GOMODCACHE="+filepath.Join(tmpDir, "gomodcache"))
	}
	for _, sub := range []string{"home", "tmp", "gopath", "gomodcache"} {
		_ = os.MkdirAll(filepath.Join(tmpDir, sub), 0o700)
	}
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func startServiceProcess(ctx context.Context, binPath string, args ...string) (string, func(), error) {
	cmd := exec.CommandContext(ctx, binPath, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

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
		errCh <- errors.New("process exited before READY")
	}()

	select {
	case addr := <-addrCh:
		return addr, stop, nil
	case err := <-errCh:
		stop()
		return "", nil, fmt.Errorf("%w (stderr: %s)", err, strings.TrimSpace(stderrBuf.String()))
	case <-time.After(5 * time.Second):
		stop()
		return "", nil, fmt.Errorf("timed out waiting for READY (stderr: %s)", strings.TrimSpace(stderrBuf.String()))
	case <-ctx.Done():
		stop()
		return "", nil, ctx.Err()
	}
}
