// Package eval implements the multi-repo benchmark suite (10 diverse change
// tasks) comparing Arm A (Strong Baseline: single general Agent with all 4 repos
// visible + writable go.work) against Arm B (Full Multi-Repo Runtime with DAG,
// static contracts/call-sites, contextmgr, nonce-attested frozen tests,
// GOWORK=off two-phase release, and --network=none Docker integration).
package eval

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// TaskSpec defines one reproducible multi-repo migration benchmark task.
type TaskSpec struct {
	ID                   string
	Title                string
	GoalPrompt           string
	ExternalRepos        []string // repos treated as human-maintained External upstreams
	ReleaseVersions      map[string]string
	RequireIntegration   bool
	OrderFrozenTestFile  string // optional hidden frozen test filename under acceptance/testdata/order-svc/
	ApplyExternalChanges func(ws *multirepo.Workspace) error
}

// AllTasks returns the 10-task multi-repo Go microservice benchmark catalog.
func AllTasks() []TaskSpec {
	return []TaskSpec{
		{
			ID:                 "T01_tenant_context_upgrade",
			Title:              "Mandatory TenantContext & retryable RPCError across 4 repos",
			GoalPrompt:         "Upstream platform-idl replaced types.RequestContext with types.TenantContext (requiring TenantID, TraceID, Caller) and added retryable bool to types.NewError(code, msg, retryable). Migrate platform-sdk, billing-svc, and order-svc (including cmd/* and tests) to use TenantContext (passing in.TenantID) and NewError(..., false), keeping all existing test names passing.",
			ExternalRepos:      []string{multirepo.RepoIDL},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.2.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			OrderFrozenTestFile: "frozen_v2_tenant_test.go",
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				return multirepo.ApplyRevision(ws.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL)
			},
		},
		{
			ID:                 "T02_billing_mandatory_tenant_header",
			Title:              "billing-svc requires X-Tenant-ID HTTP header on POST /v1/charge",
			GoalPrompt:         "billing-svc POST /v1/charge now rejects requests missing the X-Tenant-ID HTTP header with HTTP 400. Update order-svc so its HTTP request to billing-svc forwards X-Tenant-ID from CreateOrderInput.TenantID, keeping all existing tests passing and cross-service integration green.",
			ExternalRepos:      []string{multirepo.RepoIDL, multirepo.RepoSDK, multirepo.RepoBilling},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.1.0", multirepo.RepoSDK: "v0.1.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				return multirepo.ApplyRevision(ws.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling)
			},
		},
		{
			ID:                 "T03_sdk_stream_options",
			Title:              "platform-sdk adds StreamOptions parameter to Client.Stream",
			GoalPrompt:         "platform-sdk added a required StreamOptions parameter to Client.Stream(ctx, rctx, req, opts, onItem). Update affected downstream repositories (billing-svc) to pass client.StreamOptions{MaxItems: 100}, while leaving unaffected repositories (order-svc) passing without unnecessary breaking edits.",
			ExternalRepos:      []string{multirepo.RepoIDL, multirepo.RepoSDK},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.1.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client.go"),
					"func (c *Client) Stream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error {",
					"type StreamOptions struct {\n\tMaxItems int\n}\n\nfunc (c *Client) Stream(ctx context.Context, rctx types.RequestContext, req CallRequest, opts StreamOptions, onItem StreamHandler) error {",
				); err != nil {
					return err
				}
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client_test.go"),
					`c.Stream(context.Background(), rctx, CallRequest{Method: "List"}, func(item StreamItem) error {`,
					`c.Stream(context.Background(), rctx, CallRequest{Method: "List"}, StreamOptions{MaxItems: 10}, func(item StreamItem) error {`,
				)
			},
		},
		{
			ID:                 "T04_idl_error_retryable_only",
			Title:              "platform-idl adds retryable bool to types.NewError",
			GoalPrompt:         "Upstream platform-idl added a retryable bool parameter to types.NewError(code, msg, retryable). Update platform-sdk, billing-svc, and order-svc call sites (use true for CodeInternal, false for CodeInvalidArgument) while preserving all existing tests.",
			ExternalRepos:      []string{multirepo.RepoIDL},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.2.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoIDL], "types/context.go"),
					"type RPCError struct {\n\tCode    ErrorCode\n\tMessage string\n}\n\nfunc (e *RPCError) Error() string {\n\treturn fmt.Sprintf(\"[%s] %s\", e.Code, e.Message)\n}\n\n// NewError constructs a structured RPCError.\nfunc NewError(code ErrorCode, msg string) *RPCError {\n\treturn &RPCError{Code: code, Message: msg}\n}",
					"type RPCError struct {\n\tCode      ErrorCode\n\tMessage   string\n\tRetryable bool\n}\n\nfunc (e *RPCError) Error() string {\n\treturn fmt.Sprintf(\"[%s] %s\", e.Code, e.Message)\n}\n\n// NewError constructs a structured RPCError.\nfunc NewError(code ErrorCode, msg string, retryable bool) *RPCError {\n\treturn &RPCError{Code: code, Message: msg, Retryable: retryable}\n}",
				); err != nil {
					return err
				}
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoIDL], "types/context_test.go"),
					`err := NewError(CodeInvalidArgument, "missing order id")`,
					`err := NewError(CodeInvalidArgument, "missing order id", false)`,
				)
			},
		},
		{
			ID:                 "T05_sdk_call_options_param",
			Title:              "platform-sdk adds CallOptions parameter to Client.Call",
			GoalPrompt:         "platform-sdk changed Client.Call to accept CallOptions: Call(ctx, rctx, req, opts CallOptions). Update billing-svc and order-svc to pass client.CallOptions{TimeoutMS: 3000}, keeping all tests passing.",
			ExternalRepos:      []string{multirepo.RepoIDL, multirepo.RepoSDK},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.1.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client.go"),
					"func (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest) (CallResponse, error) {",
					"type CallOptions struct {\n\tTimeoutMS int\n}\n\nfunc (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest, opts CallOptions) (CallResponse, error) {",
				); err != nil {
					return err
				}
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client_test.go"),
					`resp, err := c.Call(context.Background(), rctx, CallRequest{Method: "Ping"})`,
					`resp, err := c.Call(context.Background(), rctx, CallRequest{Method: "Ping"}, CallOptions{TimeoutMS: 1000})`,
				); err != nil {
					return err
				}
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client_test.go"),
					`_, err = c.Call(context.Background(), types.RequestContext{}, CallRequest{Method: "Ping"})`,
					`_, err = c.Call(context.Background(), types.RequestContext{}, CallRequest{Method: "Ping"}, CallOptions{TimeoutMS: 1000})`,
				)
			},
		},
		{
			ID:                 "T06_idl_rename_trace_to_correlation_id",
			Title:              "platform-idl renames RequestContext.TraceID to CorrelationID",
			GoalPrompt:         "Upstream platform-idl renamed RequestContext.TraceID to RequestContext.CorrelationID. Update all references in platform-sdk, billing-svc, and order-svc (including tests) so all packages build and pass tests.",
			ExternalRepos:      []string{multirepo.RepoIDL},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.2.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoIDL], "types/context.go"),
					"TraceID string", "CorrelationID string")
			},
		},
		{
			ID:                 "T07_sdk_transport_close_method",
			Title:              "platform-sdk adds Close() error to Transport interface",
			GoalPrompt:         "platform-sdk added Close() error to the client.Transport interface. Update all Transport implementations across billing-svc and order-svc (both tests and cmd/*/main.go) to implement Close() error { return nil }.",
			ExternalRepos:      []string{multirepo.RepoIDL, multirepo.RepoSDK},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.1.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client.go"),
					"DoStream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error",
					"DoStream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error\n\tClose() error",
				); err != nil {
					return err
				}
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client_test.go"),
					"func (f *fakeTransport) DoCall(",
					"func (f *fakeTransport) Close() error { return nil }\n\nfunc (f *fakeTransport) DoCall(",
				)
			},
		},
		{
			ID:                 "T08_billing_http_currency_required",
			Title:              "billing-svc requires non-empty currency field on POST /v1/charge",
			GoalPrompt:         "billing-svc POST /v1/charge now requires a non-empty JSON field `currency` (e.g. \"USD\") and returns HTTP 400 if empty. Update order-svc's chargeBilling HTTP payload to include \"currency\": \"USD\" so cross-service integration passes.",
			ExternalRepos:      []string{multirepo.RepoIDL, multirepo.RepoSDK, multirepo.RepoBilling},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.1.0", multirepo.RepoSDK: "v0.1.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoBilling], "internal/billing/httpapi.go"),
					"AmountCent int64  `json:\"amount_cent\"`",
					"AmountCent int64  `json:\"amount_cent\"`\n\tCurrency   string `json:\"currency\"`",
				); err != nil {
					return err
				}
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoBilling], "internal/billing/httpapi.go"),
					"if err := json.NewDecoder(r.Body).Decode(&req); err != nil {\n\t\t\thttp.Error(w, \"invalid json body\", http.StatusBadRequest)\n\t\t\treturn\n\t\t}",
					"if err := json.NewDecoder(r.Body).Decode(&req); err != nil {\n\t\t\thttp.Error(w, \"invalid json body\", http.StatusBadRequest)\n\t\t\treturn\n\t\t}\n\t\tif strings.TrimSpace(req.Currency) == \"\" {\n\t\t\thttp.Error(w, \"missing required field currency\", http.StatusBadRequest)\n\t\t\treturn\n\t\t}",
				); err != nil {
					return err
				}
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoBilling], "internal/billing/httpapi_test.go"),
					`ChargeHTTPRequest{InvoiceID: "inv-http-1", AmountCent: 500}`,
					`ChargeHTTPRequest{InvoiceID: "inv-http-1", AmountCent: 500, Currency: "USD"}`,
				)
			},
		},
		{
			ID:                 "T09_sdk_client_config_constructor",
			Title:              "platform-sdk changes NewClient to take ClientConfig struct",
			GoalPrompt:         "platform-sdk refactored NewClient(endpoint string, transport Transport) to NewClient(cfg ClientConfig) where ClientConfig has Endpoint string and Transport Transport. Update all NewClient call sites in billing-svc and order-svc (tests and cmd/*/main.go).",
			ExternalRepos:      []string{multirepo.RepoIDL, multirepo.RepoSDK},
			ReleaseVersions:    map[string]string{multirepo.RepoIDL: "v0.1.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration: true,
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				if err := patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client.go"),
					"// NewClient creates a Client bound to endpoint and transport.\nfunc NewClient(endpoint string, transport Transport) *Client {\n\treturn &Client{endpoint: endpoint, transport: transport}\n}",
					"// ClientConfig configures a Client.\ntype ClientConfig struct {\n\tEndpoint  string\n\tTransport Transport\n}\n\n// NewClient creates a Client from ClientConfig.\nfunc NewClient(cfg ClientConfig) *Client {\n\treturn &Client{endpoint: cfg.Endpoint, transport: cfg.Transport}\n}",
				); err != nil {
					return err
				}
				return patchFile(filepath.Join(ws.Repos[multirepo.RepoSDK], "client/client_test.go"),
					`c := NewClient("rpc://test", tr)`,
					`c := NewClient(ClientConfig{Endpoint: "rpc://test", Transport: tr})`,
				)
			},
		},
		{
			ID:                  "T10_combined_tenant_and_header",
			Title:               "Combined TenantContext + mandatory X-Tenant-ID HTTP contract",
			GoalPrompt:          "Upgrade across both library and HTTP service layers: platform-idl replaced RequestContext with mandatory TenantContext and added retryable bool to NewError; additionally billing-svc's HTTP POST /v1/charge MUST reject requests missing X-Tenant-ID with HTTP 400 and order-svc MUST forward X-Tenant-ID header to billing-svc. Migrate platform-sdk, billing-svc, and order-svc cleanly.",
			ExternalRepos:       []string{multirepo.RepoIDL},
			ReleaseVersions:     map[string]string{multirepo.RepoIDL: "v0.2.0", multirepo.RepoSDK: "v0.2.0"},
			RequireIntegration:  true,
			OrderFrozenTestFile: "frozen_v2_tenant_test.go",
			ApplyExternalChanges: func(ws *multirepo.Workspace) error {
				return multirepo.ApplyRevision(ws.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL)
			},
		},
	}
}

// FindTask looks up a task by ID (or prefix like "T01").
func FindTask(id string) (TaskSpec, bool) {
	id = strings.TrimSpace(id)
	for _, t := range AllTasks() {
		if t.ID == id || strings.HasPrefix(t.ID, id+"_") {
			return t, true
		}
	}
	return TaskSpec{}, false
}

func (t TaskSpec) IsExternal(repoID string) bool {
	for _, e := range t.ExternalRepos {
		if e == repoID {
			return true
		}
	}
	return false
}

func (t TaskSpec) RepoSpecs(ws *multirepo.Workspace) []graph.RepoSpec {
	out := make([]graph.RepoSpec, 0, len(multirepo.AllRepos))
	for _, id := range multirepo.AllRepos {
		mode := graph.ModeAgentManaged
		if t.IsExternal(id) {
			mode = graph.ModeExternal
		}
		out = append(out, graph.RepoSpec{ID: id, Dir: ws.Repos[id], Mode: mode})
	}
	return out
}

func patchFile(path, oldText, newText string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	content := string(raw)
	if !strings.Contains(content, oldText) {
		return fmt.Errorf("patchFile %s: target snippet not found", path)
	}
	updated := strings.Replace(content, oldText, newText, 1)
	return os.WriteFile(path, []byte(updated), 0o644)
}
