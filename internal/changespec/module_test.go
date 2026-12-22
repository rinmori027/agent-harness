package changespec

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestModuleOnlyRevisionAndExecutionLevels(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.org/spec\n")
	write("main.go", "package main\nfunc main(){}")
	original := Manifest{ModuleDir: dir, Clauses: []Clause{{ID: "local", Scope: []string{"a"}}, {ID: "cross", Scope: []string{"a", "b"}}}}
	if err := original.PinModule(); err != nil {
		t.Fatal(err)
	}
	if cls := SelectClauses(original, "judge", nil, "a"); len(cls) != 1 || cls[0].ID != "local" {
		t.Fatal(cls)
	}
	write("main.go", "package main\nfunc main(){println(1)}")
	if err := original.PinModule(); err == nil {
		t.Fatal("modified executable accepted")
	}
	next := original
	next.ModuleDigest = ""
	if err := next.PinModule(); err != nil {
		t.Fatal(err)
	}
	if ids := ChangedScopeBetween(original, next); !slices.Equal(ids, []string{"a", "b"}) {
		t.Fatal(ids)
	}
}

func TestRejectIncompleteSpecEvidence(t *testing.T) {
	cfg := RunConfig{SpecID: "s", Clauses: []Clause{{ID: "a", Kind: KindDelta}}}
	for _, raw := range []string{`{"passed":true}`, `{"passed":true,"clauses":[{"clause_id":"a","kind":"delta","passed":true}]}`, `{"passed":true,"clauses":[{"clause_id":"a","kind":"preserve","passed":true,"samples_run":1,"samples_passed":1}]}`} {
		if _, _, err := parseSpecResult(cfg, []byte(raw), nil, nil); err == nil {
			t.Fatal(raw)
		}
	}
}
