package stepresume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/deepseek"
)

// Live validation is a separate six-arm protocol. It is never enabled by the
// controlled batch and requires an explicit model opt-in after authorization.
func p2JobModel(job p2Job, active bool, round int) (budget.ProfiledModel, error) {
	if !job.RealModel {
		return p2Model{job, active, round}, nil
	}
	u, err := url.Parse(job.Profile.Endpoint)
	if err != nil {
		return nil, err
	}
	ip := net.ParseIP(u.Hostname())
	local := u.Scheme == "http" && ip != nil && ip.IsLoopback()
	if !local && os.Getenv("HARNESS_P2_ALLOW_PAID") != "deepseek-flash" {
		return nil, errors.New("live P2 generation requires separately authorized HARNESS_P2_ALLOW_PAID=deepseek-flash")
	}
	if !local && job.Profile.Model != "deepseek-flash" {
		return nil, errors.New("live P2 model is outside the planned authorization")
	}
	client, err := deepseek.New(deepseek.Config{APIKey: os.Getenv("DEEPSEEK_API_KEY"), Model: job.Profile.Model, Endpoint: job.Profile.Endpoint, MaxTokens: int(job.Profile.MaxOutputTokens), BudgetProfile: &job.Profile})
	if err != nil {
		return nil, err
	}
	return p2LiveModel{client, job, active, round}, nil
}

type p2LiveModel struct {
	*deepseek.Client
	job    p2Job
	active bool
	round  int
}

type p2UsageWitness struct {
	CallID      string       `json:"call_id"`
	InputSHA256 string       `json:"input_sha256"`
	Usage       *agent.Usage `json:"usage,omitempty"`
	Failure     string       `json:"failure,omitempty"`
	StartedAt   time.Time    `json:"started_at"`
	FinishedAt  time.Time    `json:"finished_at"`
}

func (m p2LiveModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	input := digest(struct {
		Messages []agent.Message
		Tools    []agent.ToolSpec
	}{messages, tools})
	var current budget.Snapshot
	var err error
	mode := os.Getenv("HARNESS_P2_WORKER_MODE")
	if mode == "restart" {
		err = readRecord(filepath.Join(m.job.Root, "comparison-restart", "budget", "budget.json"), &current)
	} else {
		current, _, err = p2Latest(m.job.Root)
	}
	if err != nil {
		return agent.Reply{}, err
	}
	callID := ""
	for _, call := range current.Calls {
		if call.State == budget.StateReserved && call.InputSHA256 == input {
			if callID != "" {
				return agent.Reply{}, errors.New("ambiguous provider witness admission")
			}
			callID = call.ID
		}
	}
	if callID == "" {
		return agent.Reply{}, errors.New("provider call has no durable admission")
	}
	started := time.Now().UTC()
	reply, callErr := m.Client.Complete(ctx, messages, tools)
	w := p2UsageWitness{CallID: callID, InputSHA256: input, Usage: reply.Usage, StartedAt: started, FinishedAt: time.Now().UTC()}
	if callErr != nil {
		w.Failure = callErr.Error()
	}
	dir := filepath.Join(m.job.Root, "provider-usage")
	if _, err = os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		err = mkdir(dir)
	}
	if err != nil {
		return reply, errors.Join(callErr, err)
	}
	if err = publish(filepath.Join(dir, callID+".json"), w, false, nil); err != nil {
		return reply, errors.Join(callErr, err)
	}
	// The witness is auxiliary provider evidence, never authority to refund a
	// lost reservation. The budget wrapper has not settled this response yet.
	requests := 0
	for _, msg := range messages {
		if msg.Role == agent.RoleUser && strings.HasPrefix(msg.Content, "Harness budget (current run):") {
			requests++
		}
	}
	if m.active && m.job.Case.ID == "L2" && requests == 2 && callErr == nil {
		p2Block(m.job, m.round, "live_reply_before_settlement")
	}
	return reply, callErr
}

func p2LiveMessages() []agent.Message {
	return []agent.Message{
		{Role: agent.RoleSystem, Content: "Use repository tools on workspace. Read value.txt, change zero to one, inspect that intermediate value, then change one to two. Preserve other files. Submit a final response after completing the changes. Use the budget notices to finish within the available calls."},
		{Role: agent.RoleUser, Content: "Complete the two successive replacements and intermediate inspection in value.txt. The final entire file must contain exactly two, without extra whitespace."},
	}
}

func p2LiveCases() []p2Case {
	var out []p2Case
	for _, cas := range p2Cases() {
		if cas.ID == "L2" || cas.ID == "C4" {
			out = append(out, cas)
		}
	}
	return out
}

type p2PricePlan struct {
	Model                     string  `json:"model"`
	MaxAdmittedCalls          int64   `json:"max_admitted_calls"`
	MaxCumulativeTokens       int64   `json:"max_cumulative_tokens"`
	PeakInputPerMillionUSD    float64 `json:"peak_input_per_million_usd"`
	PeakOutputPerMillionUSD   float64 `json:"peak_output_per_million_usd"`
	FrozenPriceUpperUSD       float64 `json:"frozen_price_upper_usd"`
	RequestedAuthorizationUSD float64 `json:"requested_authorization_usd"`
	Source                    string  `json:"source"`
	Note                      string  `json:"note"`
}

func TestP2LiveFreeze(t *testing.T) {
	root := os.Getenv("HARNESS_P2_LIVE_FREEZE")
	if root == "" {
		t.Skip("live protocol preparation is opt-in and sends only capability GET")
	}
	if !filepath.IsAbs(root) {
		t.Fatal("new absolute live freeze directory required")
	}
	b, err := exec.Command("git", "status", "--porcelain", "--untracked-files=all").Output()
	if err != nil || len(b) > 0 {
		t.Fatalf("clean source required: %s %v", b, err)
	}
	b, err = exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := p2BinaryHash()
	if err != nil {
		t.Fatal(err)
	}
	client, err := deepseek.New(deepseek.Config{APIKey: os.Getenv("DEEPSEEK_API_KEY"), Model: "deepseek-flash", MaxTokens: 1024})
	if err != nil {
		t.Fatal(err)
	}
	capabilities, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	q := capabilities.Profile.ContextTokens + capabilities.Profile.MaxOutputTokens
	if q > 1100000 || q > 2140000/2 {
		t.Fatal("discovered reservation does not fit the fixed live budget plan")
	}
	p := p2Protocol{Version: 1, ID: "p2-live-v0.1.0", SourceCommit: strings.TrimSpace(string(b)), BinarySHA256: binary, Profile: capabilities.Profile, Cases: p2LiveCases(), Arms: []string{"N", "S", "R"}, CreatedAt: time.Now().UTC(), RealModel: true}
	price := p2PricePlan{Model: "deepseek-flash", MaxAdmittedCalls: 48, MaxCumulativeTokens: 8680000, PeakInputPerMillionUSD: .3, PeakOutputPerMillionUSD: 1.2, FrozenPriceUpperUSD: 10.416, RequestedAuthorizationUSD: 11, Source: "https://api-docs.deepseek.com/quick_start/pricing/", Note: "Fresh authorization required; P1 grant is not carried over. Upper estimate applies frozen peak prices to all cumulative tokens; provider invoice and host/agent costs are separate. Price changes require rechecking before launch."}
	if err = mkdir(root); err != nil {
		t.Fatal(err)
	}
	if err = publish(filepath.Join(root, "protocol.json"), p, false, nil); err != nil {
		t.Fatal(err)
	}
	if err = publish(filepath.Join(root, "price-plan.json"), price, false, nil); err != nil {
		t.Fatal(err)
	}
	if err = p2PublishRaw(filepath.Join(root, "models.json"), capabilities.Response); err != nil {
		t.Fatal(err)
	}
	t.Log("prepared live protocol without generation:", root, "protocol sha256", digest(p))
}

func p2PublishRaw(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".p2-freeze-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	if err = errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err = os.Link(name, path); err != nil {
		return err
	}
	if err = os.Remove(name); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func TestP2LiveRun(t *testing.T) {
	path, root := os.Getenv("HARNESS_P2_LIVE_PROTOCOL"), os.Getenv("HARNESS_P2_LIVE_OUTPUT")
	if path == "" && root == "" {
		t.Skip("separately authorized live validation is opt-in")
	}
	if os.Getenv("HARNESS_P2_ALLOW_PAID") != "deepseek-flash" {
		t.Fatal("new model/fee authorization must precede live execution")
	}
	var p p2Protocol
	if err := readRecord(path, &p); err != nil {
		t.Fatal(err)
	}
	hash, err := p2BinaryHash()
	if err != nil || hash != p.BinarySHA256 || !p.RealModel || p.ID != "p2-live-v0.1.0" || digest(p.Cases) != digest(p2LiveCases()) || digest(p.Arms) != digest([]string{"N", "S", "R"}) || p.Profile.Model != "deepseek-flash" {
		t.Fatal("live protocol identity does not match fixed driver", err)
	}
	client, err := deepseek.New(deepseek.Config{APIKey: os.Getenv("DEEPSEEK_API_KEY"), Model: p.Profile.Model, Endpoint: p.Profile.Endpoint, MaxTokens: 1024})
	if err != nil {
		t.Fatal(err)
	}
	now, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	now.Profile.VerifiedAt = p.Profile.VerifiedAt
	if digest(now.Profile) != digest(p.Profile) {
		t.Fatal("model capabilities changed after freeze")
	}
	var price p2PricePlan
	if err = readRecord(filepath.Join(filepath.Dir(path), "price-plan.json"), &price); err != nil {
		t.Fatal(err)
	}
	if price.MaxAdmittedCalls != 48 || price.MaxCumulativeTokens != 8680000 || price.RequestedAuthorizationUSD != 11 || price.FrozenPriceUpperUSD != 10.416 {
		t.Fatal("live authorization scope changed")
	}
	p2RunBatch(t, p, root)
}

func TestP2LiveProviderRequiresExplicitRemoteAuthorization(t *testing.T) {
	t.Setenv("HARNESS_P2_ALLOW_PAID", "")
	p := fixtureProfile()
	p.Provider = "deepseek"
	p.Model = "deepseek-flash"
	p.Endpoint = "https://api.deepseek.com/chat/completions"
	if _, err := p2JobModel(p2Job{RealModel: true, Profile: p}, false, 1); err == nil {
		t.Fatal("remote paid provider was constructed without opt-in")
	}
	if fmt.Sprintf("%.3f", float64(8680000)*1.2/1000000) != "10.416" {
		t.Fatal("fee upper bound arithmetic")
	}
}

func TestP2LiveTransportCalibration(t *testing.T) {
	t.Setenv("DEEPSEEK_API_KEY", "p2-live-fixture")
	t.Setenv("HARNESS_P2_ALLOW_PAID", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer p2-live-fixture" {
			t.Error("unexpected live calibration request")
			w.WriteHeader(400)
			return
		}
		var wire struct {
			Messages []struct {
				Role       string `json:"role"`
				Content    string `json:"content"`
				ToolCallID string `json:"tool_call_id"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		var messages []agent.Message
		for _, m := range wire.Messages {
			messages = append(messages, agent.Message{Role: agent.Role(m.Role), Content: m.Content, ToolCallID: m.ToolCallID})
		}
		reply, err := (fixtureModel{}).Complete(r.Context(), messages, nil)
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		message := map[string]any{"role": "assistant", "content": reply.Content}
		if len(reply.ToolCalls) > 0 {
			var calls []any
			for _, c := range reply.ToolCalls {
				calls = append(calls, map[string]any{"id": c.ID, "type": "function", "function": map[string]any{"name": c.Name, "arguments": c.Arguments}})
			}
			message["tool_calls"] = calls
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": message, "finish_reason": reply.Finish}}, "usage": map[string]any{"prompt_tokens": 6, "completion_tokens": 4, "total_tokens": 10}})
	}))
	defer server.Close()
	profile := fixtureProfile()
	profile.Provider = "deepseek"
	profile.Endpoint = server.URL + "/chat/completions"
	profile.Model = "p2-http-fixture"
	binary, err := p2BinaryHash()
	if err != nil {
		t.Fatal(err)
	}
	p := p2Protocol{Version: 1, ID: "live-transport-calibration", BinarySHA256: binary, Profile: profile, RealModel: true}
	for _, cas := range p2LiveCases() {
		t.Run(cas.ID, func(t *testing.T) {
			for _, arm := range []string{"N", "S", "R"} {
				root := filepath.Join(t.TempDir(), cas.ID+"-"+arm)
				r := p2RunArm(t, p, root, cas, arm)
				if !r.MetExpectation {
					t.Fatalf("%s %+v", arm, r)
				}
				files, err := os.ReadDir(filepath.Join(root, "provider-usage"))
				if err != nil || int64(len(files)) != r.Outcome.Budget.Totals.Calls {
					t.Fatalf("provider response witnesses incomplete: %v %v", files, err)
				}
				for _, f := range files {
					var usage p2UsageWitness
					if err = readRecord(filepath.Join(root, "provider-usage", f.Name()), &usage); err != nil {
						t.Fatal(err)
					}
					if usage.Usage == nil || usage.Usage.TotalTokens != 10 {
						t.Fatal("missing actual HTTP usage witness")
					}
				}
			}
		})
	}
}
