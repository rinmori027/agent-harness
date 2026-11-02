package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/budget"
)

func TestStepCLIExplicitEOFRecoveryRetainsOldFailureAndUnknownUsage(t *testing.T) {
	testStepExplicitEOFRecovery(t, false)
}
func TestStepDockerExplicitEOFRecovery(t *testing.T) {
	if os.Getenv("HARNESS_DOCKER_TEST") != "1" {
		t.Skip("explicit real Docker integration opt-in")
	}
	testStepExplicitEOFRecovery(t, true)
}
func testStepExplicitEOFRecovery(t *testing.T, docker bool) {
	f := newStepFixture(t)
	f.config.Execution.GoCheck = docker
	if docker {
		for name, content := range map[string]string{
			"go.mod": "module example.test/eof-control\n\ngo 1.23.0\n",
			"value_test.go": `package control
import ("os";"testing")
func TestValue(t *testing.T){b,e:=os.ReadFile("hello.txt");if e!=nil||string(b)!="new"{t.Fatal(string(b),e)}}
`,
		} {
			if err := os.WriteFile(filepath.Join(f.config.Workspace, name), []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	f.write(t)
	f.truncateSecond.Store(true)
	if code, _, errout := f.run(t); code != 1 || !strings.Contains(errout, "unexpected EOF") {
		t.Fatalf("not an actual truncated HTTP failure: %d %s", code, errout)
	}
	root := filepath.Join(f.config.RootDirectory, "session/generations")
	paths := []string{"000001/result.json", "000001/budget/budget.json", "000001/trace.jsonl"}
	originals := map[string][]byte{}
	for _, p := range paths {
		b, err := os.ReadFile(filepath.Join(root, p))
		if err != nil {
			t.Fatal(err)
		}
		originals[p] = b
	}
	if code, _, errout := f.run(t, "--resume"); code != 1 || !strings.Contains(errout, "recorded session failure") || f.posts.Load() != 2 {
		t.Fatal("ordinary resume retried a terminal error", code, errout, f.posts.Load())
	}
	if code, out, errout := f.run(t, "--resume", "--retry-model-error"); code != 0 || errout != "" || !strings.Contains(out, fmt.Sprintf("cumulative model attempts=3 tool attempts=%d", map[bool]int{false: 2, true: 3}[docker])) {
		t.Fatalf("explicit recovery %d %s %s", code, out, errout)
	}
	var ledger budget.Snapshot
	if err := stepReadJSON(filepath.Join(root, "000002/budget/budget.json"), &ledger); err != nil {
		t.Fatal(err)
	}
	if ledger.Totals.Calls != 3 || ledger.Totals.KnownTokens != 24 || ledger.Totals.UnknownTokens != 116 || ledger.Totals.ReservedTokens != 0 {
		t.Fatalf("lost/double-counted actual HTTP attempts: %+v", ledger.Totals)
	}
	var activation struct {
		Resolution   string `json:"resolution"`
		SourceResult string `json:"source_result_sha256"`
	}
	data, readErr := os.ReadFile(filepath.Join(root, "000002/activation.json"))
	if err := json.Unmarshal(data, &activation); readErr != nil || err != nil || activation.Resolution != "retry_returned_model_transport" || activation.SourceResult == "" {
		t.Fatal("no bound retry provenance", activation, err)
	}
	for p, b := range originals {
		now, err := os.ReadFile(filepath.Join(root, p))
		if err != nil || !bytes.Equal(now, b) {
			t.Fatal("old failure overwritten", p, err)
		}
	}
	if code, _, errout := f.run(t, "--resume"); code != 0 || errout != "" || f.posts.Load() != 3 {
		t.Fatal("completed recovery not idempotent", code, errout)
	}
	if code, _, _ := f.run(t, "--resume", "--retry-model-error"); code == 0 || f.posts.Load() != 3 {
		t.Fatal("explicit retry reopened completed result")
	}
}

func TestStepCLIModelRetryRequiresResumeAndTypedTransportFailure(t *testing.T) {
	f := newStepFixture(t)
	if code, _, _ := f.run(t, "--retry-model-error"); code != 2 || f.gets.Load() != 0 || f.posts.Load() != 0 {
		t.Fatal("retry without resume performed work")
	}
	f.malformedSecond.Store(true)
	if code, _, errout := f.run(t); code != 1 || !strings.Contains(errout, "decode") {
		t.Fatal("not a complete malformed response failure", code, errout)
	}
	if code, _, errout := f.run(t, "--resume", "--retry-model-error"); code == 0 || !strings.Contains(errout, "no retryable returned model transport failure") || f.posts.Load() != 2 {
		t.Fatal("protocol error retried as transport", code, errout)
	}
}
