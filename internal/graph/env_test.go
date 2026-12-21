package graph_test

import (
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/graph"
)

func TestSanitizedGoEnv_StripsSecretsAndHardensToolchain(t *testing.T) {
	t.Setenv("DEEPSEEK_API_KEY", "sk-secret-deepseek-test")
	t.Setenv("GITHUB_TOKEN", "ghp_secret_github_test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-secret-test")

	env := graph.SanitizedGoEnv(t.TempDir(), "/tmp/fake.work")
	joined := strings.Join(env, "\n")

	for _, secret := range []string{"DEEPSEEK_API_KEY", "GITHUB_TOKEN", "AWS_SECRET_ACCESS_KEY", "sk-secret", "ghp_secret"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("SanitizedGoEnv leaked host secret %q", secret)
		}
	}
	for _, required := range []string{"CGO_ENABLED=0", "GOTOOLCHAIN=local", "GOPROXY=off", "GOSUMDB=off", "GOFLAGS=-mod=readonly"} {
		if !strings.Contains(joined, required) {
			t.Fatalf("SanitizedGoEnv missing required hardening flag %q in:\n%s", required, joined)
		}
	}
}
