package specrunner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

type Clause struct {
	Input     json.RawMessage `json:"-"`
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	Boundary  string          `json:"boundary"`
	Summary   string          `json:"summary"`
	Generator string          `json:"generator"`
	Check     string          `json:"check"`
	Scope     []string        `json:"scope"`
	Samples   int             `json:"samples,omitempty"`
}

type ServiceConfig struct {
	MainPkg string            `json:"main"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

type RunConfig struct {
	RecordExchanges bool                     `json:"record_exchanges,omitempty"`
	ProposalKind    string                   `json:"proposal_kind"`
	ProposalInput   json.RawMessage          `json:"proposal_input"`
	SpecID          string                   `json:"spec_id"`
	TaskID          string                   `json:"task_id,omitempty"`
	Mode            string                   `json:"mode"`
	Seed            int64                    `json:"seed"`
	Samples         int                      `json:"samples"`
	Clauses         []Clause                 `json:"clauses"`
	BaselineRepos   map[string]string        `json:"baseline_repos"`
	CandidateRepos  map[string]string        `json:"candidate_repos"`
	Services        map[string]ServiceConfig `json:"services,omitempty"`
	GoCacheDir      string                   `json:"go_cache_dir,omitempty"`
}

type Counterexample struct {
	Input              any    `json:"input"`
	Expected           string `json:"expected"`
	Actual             string `json:"actual"`
	ObservedDownstream any    `json:"observed_downstream,omitempty"`
}

type ClauseResult struct {
	Exchanges       []recordedExchange `json:"exchanges,omitempty"`
	ResponsibleRepo string             `json:"responsible_repo,omitempty"`
	ClauseID        string             `json:"clause_id"`
	Kind            string             `json:"kind"`
	Passed          bool               `json:"passed"`
	SamplesRun      int                `json:"samples_run"`
	SamplesPassed   int                `json:"samples_passed"`
	Seed            int64              `json:"seed"`
	Counterexample  *Counterexample    `json:"counterexample,omitempty"`
	Detail          string             `json:"detail,omitempty"`
	NoiseFields     []string           `json:"noise_fields,omitempty"`
}

type SpecRunResult struct {
	SpecID        string         `json:"spec_id"`
	Seed          int64          `json:"seed"`
	Mode          string         `json:"mode"`
	Passed        bool           `json:"passed"`
	Clauses       []ClauseResult `json:"clauses"`
	SamplesRun    int            `json:"samples_run"`
	SamplesPassed int            `json:"samples_passed"`
}

type recordedExchange struct {
	Query      string              `json:"query,omitempty"`
	Method     string              `json:"method"`
	Path       string              `json:"path"`
	ReqHeaders map[string][]string `json:"req_headers"`
	ReqBody    string              `json:"req_body"`
	StatusCode int                 `json:"status_code"`
	RespBody   string              `json:"resp_body"`
}

func (e recordedExchange) Header(name string) string {
	for k, vals := range e.ReqHeaders {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

type recordingProxy struct {
	ln      net.Listener
	srv     *http.Server
	mu      sync.Mutex
	rec     []recordedExchange
	capture *[]recordedExchange
}

func startProxy(target string) (*recordingProxy, error) {
	u, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &recordingProxy{ln: ln}
	rp := httputil.NewSingleHostReverseProxy(u)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		hdr := make(map[string][]string, len(r.Header))
		for k, v := range r.Header {
			hdr[k] = append([]string(nil), v...)
		}
		capW := &respCap{ResponseWriter: w, status: 200}
		rp.ServeHTTP(capW, r)
		p.mu.Lock()
		exchange := recordedExchange{
			Query:      r.URL.RawQuery,
			Method:     r.Method,
			Path:       r.URL.Path,
			ReqHeaders: hdr,
			ReqBody:    string(body),
			StatusCode: capW.status,
			RespBody:   capW.buf.String(),
		}
		p.rec = append(p.rec, exchange)
		if p.capture != nil {
			*p.capture = append(*p.capture, exchange)
		}
		p.mu.Unlock()
	})
	p.srv = &http.Server{Handler: mux}
	go func() { _ = p.srv.Serve(ln) }()
	return p, nil
}

func (p *recordingProxy) url() string { return "http://" + p.ln.Addr().String() }
func (p *recordingProxy) Reset() {
	p.mu.Lock()
	p.rec = nil
	p.mu.Unlock()
}
func (p *recordingProxy) Recorded() []recordedExchange {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedExchange, len(p.rec))
	copy(out, p.rec)
	return out
}
func (p *recordingProxy) close() {
	if p.srv != nil {
		_ = p.srv.Close()
	}
}

type respCap struct {
	http.ResponseWriter
	status int
	buf    bytes.Buffer
}

func (c *respCap) WriteHeader(code int) {
	c.status = code
	c.ResponseWriter.WriteHeader(code)
}
func (c *respCap) Write(b []byte) (int, error) {
	c.buf.Write(b)
	return c.ResponseWriter.Write(b)
}

// ServicePair describes two HTTP processes connected by the recording proxy.
type ServicePair struct {
	Caller, Callee         string
	CallerMain, CalleeMain string
	DownstreamFlag         string
}
type LiveServices struct {
	tmpDir    string
	calleeCmd *exec.Cmd
	callerCmd *exec.Cmd
	CalleeURL string
	CallerURL string
	Proxy     *recordingProxy
}

func (pair ServicePair) launch(ctx context.Context, repos map[string]string, cacheDir string) (*LiveServices, error) {
	tmpDir, err := os.MkdirTemp("", "spec-svcs-*")
	if err != nil {
		return nil, err
	}
	ls := &LiveServices{tmpDir: tmpDir}

	workPath := filepath.Join(tmpDir, "go.work")
	if err := writeGoWork(workPath, repos); err != nil {
		ls.close()
		return nil, err
	}

	buildBin := func(repoID, mainPkg, outName string) (string, error) {
		if repos[repoID] == "" {
			return "", fmt.Errorf("service %s absent from candidate", repoID)
		}
		bin := filepath.Join(tmpDir, outName)
		cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, mainPkg)
		cmd.Dir = repos[repoID]
		cmd.Env = goEnv(workPath, cacheDir)
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("build %s (%s): %v: %s", repoID, mainPkg, err, strings.TrimSpace(string(out)))
		}
		return bin, nil
	}

	calleeBin, err := buildBin(pair.Callee, pair.CalleeMain, "callee")
	if err != nil {
		ls.close()
		return nil, err
	}
	callerBin, err := buildBin(pair.Caller, pair.CallerMain, "caller")
	if err != nil {
		ls.close()
		return nil, err
	}

	calleePort, err := freePort()
	if err != nil {
		ls.close()
		return nil, err
	}
	calleeAddr := fmt.Sprintf("127.0.0.1:%d", calleePort)
	ls.CalleeURL = "http://" + calleeAddr
	ls.calleeCmd = exec.CommandContext(ctx, calleeBin, "-addr", calleeAddr)
	if err := ls.calleeCmd.Start(); err != nil {
		ls.close()
		return nil, err
	}
	if err := waitTCP(calleeAddr, 5*time.Second); err != nil {
		ls.close()
		return nil, fmt.Errorf("callee not ready: %w", err)
	}

	proxy, err := startProxy(ls.CalleeURL)
	if err != nil {
		ls.close()
		return nil, err
	}
	ls.Proxy = proxy

	callerPort, err := freePort()
	if err != nil {
		ls.close()
		return nil, err
	}
	callerAddr := fmt.Sprintf("127.0.0.1:%d", callerPort)
	ls.CallerURL = "http://" + callerAddr
	ls.callerCmd = exec.CommandContext(ctx, callerBin, "-addr", callerAddr, pair.DownstreamFlag, proxy.url())
	if err := ls.callerCmd.Start(); err != nil {
		ls.close()
		return nil, err
	}
	if err := waitTCP(callerAddr, 5*time.Second); err != nil {
		ls.close()
		return nil, fmt.Errorf("caller not ready: %w", err)
	}
	return ls, nil
}

func (ls *LiveServices) close() {
	if ls == nil {
		return
	}
	if ls.callerCmd != nil && ls.callerCmd.Process != nil {
		_ = ls.callerCmd.Process.Kill()
		_, _ = ls.callerCmd.Process.Wait()
	}
	if ls.calleeCmd != nil && ls.calleeCmd.Process != nil {
		_ = ls.calleeCmd.Process.Kill()
		_, _ = ls.calleeCmd.Process.Wait()
	}
	if ls.Proxy != nil {
		ls.Proxy.close()
	}
	if ls.tmpDir != "" {
		_ = os.RemoveAll(ls.tmpDir)
	}
}

// Each module binds a generator and checker to a declared boundary.
type Check struct {
	Generator, InputKind string
	Validate             func(json.RawMessage) error
	HTTP                 func(Clause, int64, int, *LiveServices) ClauseResult
	Diff                 func(Clause, int64, int, *LiveServices, *LiveServices, *LiveServices) ClauseResult
	Staged               func(context.Context, RunConfig, Clause, int64, int) ClauseResult
}

func Run(pair ServicePair, checks map[string]Check) {
	cfgPath := os.Getenv("SPEC_CONFIG_PATH")
	if cfgPath == "" {
		fmt.Fprintln(os.Stderr, "SPEC_CONFIG_PATH is required")
		os.Exit(2)
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read config: %v\n", err)
		os.Exit(2)
	}
	var cfg RunConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "parse config: %v\n", err)
		os.Exit(2)
	}
	if cfg.Samples <= 0 {
		cfg.Samples = 10
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Determine whether any clause needs live HTTP services.
	needCandHTTP := false
	needBaseHTTP := false
	for _, c := range cfg.Clauses {
		check, ok := checks[c.Check]
		if !ok || check.Generator != c.Generator {
			fmt.Fprintf(os.Stderr, "unregistered generator/check %s/%s", c.Generator, c.Check)
			os.Exit(2)
		}
		if cfg.ProposalKind != "" {
			if check.InputKind != cfg.ProposalKind || check.Validate == nil || check.Validate(cfg.ProposalInput) != nil {
				fmt.Fprintln(os.Stderr, "invalid proposed input for "+c.ID)
				os.Exit(2)
			}
		}
		if check.HTTP != nil || check.Diff != nil {
			needCandHTTP = true
		}
		if check.Diff != nil {
			needBaseHTTP = true
		}
	}

	var candSvc *LiveServices
	var candSvcErr error
	if needCandHTTP {
		candSvc, candSvcErr = pair.launch(ctx, cfg.CandidateRepos, cfg.GoCacheDir)
		defer candSvc.close()
	}

	var baseSvcA, baseSvcB *LiveServices
	if needBaseHTTP {
		var errA, errB error
		baseSvcA, errA = pair.launch(ctx, cfg.BaselineRepos, cfg.GoCacheDir)
		defer baseSvcA.close()
		if errA == nil {
			baseSvcB, errB = pair.launch(ctx, cfg.BaselineRepos, cfg.GoCacheDir)
			defer baseSvcB.close()
		}
		if errA != nil || errB != nil {
			baseSvcA = nil
			baseSvcB = nil
		}
	}

	res := SpecRunResult{
		SpecID: cfg.SpecID,
		Seed:   cfg.Seed,
		Mode:   cfg.Mode,
		Passed: true,
	}

	for idx, c := range cfg.Clauses {
		clauseSeed := cfg.Seed + int64(idx+1)*7919
		samples := c.Samples
		if samples <= 0 {
			samples = cfg.Samples
		}
		if cfg.ProposalKind != "" {
			c.Input = cfg.ProposalInput
			samples = 1
		}
		// Individual probes may reset their per-sample buffer. Keep the
		// complete sequence separately only for differential replay.
		var exchanges []recordedExchange
		record := cfg.RecordExchanges && candSvcErr == nil && candSvc != nil && candSvc.Proxy != nil
		if record {
			candSvc.Proxy.mu.Lock()
			candSvc.Proxy.capture = &exchanges
			candSvc.Proxy.mu.Unlock()
		}
		cr := runClause(checks[c.Check], ctx, cfg, c, clauseSeed, samples, candSvc, candSvcErr, baseSvcA, baseSvcB)
		if record {
			candSvc.Proxy.mu.Lock()
			candSvc.Proxy.capture = nil
			cr.Exchanges = exchanges
			candSvc.Proxy.mu.Unlock()
		}
		res.Clauses = append(res.Clauses, cr)
		res.SamplesRun += cr.SamplesRun
		res.SamplesPassed += cr.SamplesPassed
		if !cr.Passed {
			res.Passed = false
		}
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(res)

}

func runClause(check Check,
	ctx context.Context,
	cfg RunConfig,
	c Clause,
	seed int64,
	samples int,
	candSvc *LiveServices,
	candSvcErr error,
	baseSvcA, baseSvcB *LiveServices,
) ClauseResult {
	cr := ClauseResult{
		ClauseID: c.ID,
		Kind:     c.Kind,
		Seed:     seed,
	}
	if (check.HTTP != nil || check.Diff != nil) && candSvcErr != nil {
		cr.SamplesRun = 1
		cr.Detail = fmt.Sprintf("failed to build/start candidate services: %v", candSvcErr)
		return cr
	}
	if check.HTTP != nil {
		return check.HTTP(c, seed, samples, candSvc)
	}
	if check.Diff != nil {
		return check.Diff(c, seed, samples, candSvc, baseSvcA, baseSvcB)
	}
	return check.Staged(ctx, cfg, c, seed, samples)
}
func PostJSON(client *http.Client, url string, headers map[string]string, payload any) (int, []byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, nil
}

func RunStagedModuleCheck(ctx context.Context, cfg RunConfig, repoID, pkgRel, testFileRel, testSrc string, seed int64, samples int) (int, int, *Counterexample, string) {
	stageDir, err := os.MkdirTemp("", "spec-mod-*")
	if err != nil {
		return 1, 0, nil, err.Error()
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	targetStage := filepath.Join(stageDir, repoID)
	if err := copyDir(cfg.CandidateRepos[repoID], targetStage); err != nil {
		return 1, 0, nil, err.Error()
	}
	if realStage, err := filepath.EvalSymlinks(targetStage); err == nil {
		targetStage = realStage
	}
	dst := filepath.Join(targetStage, filepath.FromSlash(testFileRel))
	if err := os.WriteFile(dst, []byte(testSrc), 0o644); err != nil {
		return 1, 0, nil, err.Error()
	}

	repos := make(map[string]string, len(cfg.CandidateRepos))
	for k, v := range cfg.CandidateRepos {
		repos[k] = v
	}
	repos[repoID] = targetStage
	workPath := filepath.Join(stageDir, "go.work")
	if err := writeGoWork(workPath, repos); err != nil {
		return 1, 0, nil, err.Error()
	}

	cmd := exec.CommandContext(ctx, "go", "test", "-v", "-count=1", "-run", "^TestSpecCheck_", pkgRel)
	cmd.Dir = targetStage
	cmd.Env = append(goEnv(workPath, cfg.GoCacheDir),
		fmt.Sprintf("SPEC_SEED=%d", seed),
		fmt.Sprintf("SPEC_SAMPLES=%d", samples),
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return samples, samples, nil, ""
	}
	outStr := strings.TrimSpace(string(out))
	// Extract COUNTEREXAMPLE_JSON line if emitted by the test harness.
	var ce *Counterexample
	for _, line := range strings.Split(outStr, "\n") {
		if _, after, ok := strings.Cut(line, "COUNTEREXAMPLE_JSON:"); ok {
			var parsed Counterexample
			if json.Unmarshal([]byte(strings.TrimSpace(after)), &parsed) == nil {
				ce = &parsed
				break
			}
		}
	}
	detail := outStr
	if len(detail) > 400 {
		detail = detail[:400] + "..."
	}
	if ce != nil {
		detail = fmt.Sprintf("expected %s, got %s", ce.Expected, ce.Actual)
	}
	return samples, 0, ce, detail
}

func writeGoWork(path string, repos map[string]string) error {
	keys := make([]string, 0, len(repos))
	for k := range repos {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	b.WriteString("go 1.25.0\n\nuse (\n")
	for _, k := range keys {
		dir := repos[k]
		if realDir, err := filepath.EvalSymlinks(dir); err == nil {
			dir = realDir
		}
		b.WriteString("\t" + dir + "\n")
	}
	b.WriteString(")\n")
	return os.WriteFile(path, []byte(b.String()), 0o600)
}

func goEnv(workPath, cacheDir string) []string {
	var env []string
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "PATH", "HOME", "GOROOT", "GOPATH", "GOMODCACHE", "TMPDIR", "USER":
			env = append(env, kv)
		}
	}
	env = append(env,
		"GOWORK="+workPath,
		"CGO_ENABLED=0",
		"GOTOOLCHAIN=local",
		"GOPROXY=off",
	)
	if cacheDir != "" {
		env = append(env, "GOCACHE="+cacheDir)
	}
	return env
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

func waitTCP(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, raw, 0o644)
	})
}

func CollectJSONDiffs(prefix string, a, b any, out map[string]bool) {
	if reflect.DeepEqual(a, b) {
		return
	}
	ma, okA := a.(map[string]any)
	mb, okB := b.(map[string]any)
	if okA && okB {
		keys := map[string]bool{}
		for k := range ma {
			keys[k] = true
		}
		for k := range mb {
			keys[k] = true
		}
		for k := range keys {
			sub := k
			if prefix != "" {
				sub = prefix + "." + k
			}
			va, ha := ma[k]
			vb, hb := mb[k]
			if !ha || !hb {
				out[sub] = true
				continue
			}
			CollectJSONDiffs(sub, va, vb, out)
		}
		return
	}
	if prefix == "" {
		out["$"] = true
	} else {
		out[prefix] = true
	}
}

func StripNoise(prefix string, v any, noise map[string]bool) any {
	if prefix != "" && noise[prefix] {
		return nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	out := make(map[string]any, len(m))
	for k, val := range m {
		sub := k
		if prefix != "" {
			sub = prefix + "." + k
		}
		if noise[sub] {
			continue
		}
		out[k] = StripNoise(sub, val, noise)
	}
	return out
}

func SortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
