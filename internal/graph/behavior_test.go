package graph

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeModule(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

const sdkV1 = `package sdk

// Limit is the request cap.
const Limit = 100

func rate() int { return 10 }

// Rate returns the price rate.
func Rate() int { return rate() }

func Unused() int { return 1 }

type client struct{}

func (c *client) Do() int    { return Limit }
func (c *client) Close() int { return 0 }

// NewClient returns a client.
func NewClient() interface{ Do() int } { return &client{} }
`

// behaviorFixture: sdk (upstream) <- billing (pass-through) <- order (downstream).
func behaviorFixture(t *testing.T) (root string, ws func(sdkDir string) []RepoSpec) {
	t.Helper()
	root = t.TempDir()
	writeModule(t, filepath.Join(root, "sdk"), map[string]string{"go.mod": "module example.com/sdk\n\ngo 1.25.0\n", "sdk.go": sdkV1})
	writeModule(t, filepath.Join(root, "billing"), map[string]string{
		"go.mod": "module example.com/billing\n\ngo 1.25.0\n\nrequire example.com/sdk v0.1.0\n",
		"billing.go": `package billing

import "example.com/sdk"

func Total(n int) int { return n * sdk.Rate() }
`,
	})
	writeModule(t, filepath.Join(root, "order"), map[string]string{
		"go.mod": "module example.com/order\n\ngo 1.25.0\n\nrequire (\n\texample.com/billing v0.1.0\n\texample.com/sdk v0.1.0\n)\n",
		"order.go": `package order

import (
	"example.com/billing"
	"example.com/sdk"
)

func Checkout(n int) int { return billing.Total(n) + sdk.NewClient().Do() }
`,
		"order_test.go": "package order\n\nimport \"testing\"\n\nfunc TestCheckout(t *testing.T) { _ = Checkout(1) }\n",
	})
	ws = func(sdkDir string) []RepoSpec {
		return []RepoSpec{
			{ID: "sdk", Dir: sdkDir},
			{ID: "billing", Dir: filepath.Join(root, "billing")},
			{ID: "order", Dir: filepath.Join(root, "order")},
		}
	}
	return root, ws
}

func sdkVariant(t *testing.T, root, name, from, to string) string {
	t.Helper()
	if !strings.Contains(sdkV1, from) {
		t.Fatalf("fixture does not contain %q", from)
	}
	dir := filepath.Join(root, "sdk-"+name)
	writeModule(t, dir, map[string]string{"go.mod": "module example.com/sdk\n\ngo 1.25.0\n", "sdk.go": strings.Replace(sdkV1, from, to, 1)})
	return dir
}

func TestBehaviorGraph_ChangedSymbolsAndCrossRepoReach(t *testing.T) {
	ctx := context.Background()
	root, ws := behaviorFixture(t)
	sdkOld := filepath.Join(root, "sdk")
	before, err := BuildBehaviorGraph(ctx, RepoSpec{ID: "sdk", Dir: sdkOld}, ws(sdkOld), true)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name, from, to string
		changed        []string
		reached        []string // changed symbols order can reach
		target         string   // evidence target for the first reached symbol
		pathContains   string
	}{
		{name: "comment-only", from: "// Rate returns the price rate.", to: "// Rate returns the current price rate.", changed: nil},
		{name: "unexported-body", from: "func rate() int { return 10 }", to: "func rate() int { return 20 }",
			changed: []string{"example.com/sdk.rate"}, reached: []string{"example.com/sdk.rate"}, target: "example.com/sdk.rate",
			pathContains: "example.com/billing.Total"},
		{name: "unreachable-body", from: "func Unused() int { return 1 }", to: "func Unused() int { return 2 }",
			changed: []string{"example.com/sdk.Unused"}, reached: nil},
		{name: "const-value", from: "const Limit = 100", to: "const Limit = 10",
			changed: []string{"example.com/sdk.Limit"}, reached: []string{"example.com/sdk.Limit"}, target: "example.com/sdk.client.Do"},
		{name: "dynamic-dispatch", from: "func (c *client) Close() int { return 0 }", to: "func (c *client) Close() int { return 1 }",
			changed: []string{"example.com/sdk.client.Close"}, reached: []string{"example.com/sdk.client.Close"}, target: "example.com/sdk.client.Close"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			newDir := sdkVariant(t, root, tc.name, tc.from, tc.to)
			after, err := BuildBehaviorGraph(ctx, RepoSpec{ID: "sdk", Dir: newDir}, ws(newDir), true)
			if err != nil {
				t.Fatal(err)
			}
			changed := ChangedSymbols(before, after, "example.com/sdk")
			if !reflect.DeepEqual(changed, tc.changed) && !(len(changed) == 0 && len(tc.changed) == 0) {
				t.Fatalf("changed = %v, want %v", changed, tc.changed)
			}
			down, err := BuildBehaviorGraph(ctx, RepoSpec{ID: "order", Dir: filepath.Join(root, "order")}, ws(newDir), false)
			if err != nil {
				t.Fatal(err)
			}
			reach := down.Reach("example.com/order", changed)
			var got []string
			for _, r := range reach {
				got = append(got, r.Changed)
			}
			if !reflect.DeepEqual(got, tc.reached) && !(len(got) == 0 && len(tc.reached) == 0) {
				t.Fatalf("reached = %v, want %v (paths %+v)", got, tc.reached, reach)
			}
			if len(reach) == 0 {
				return
			}
			if reach[0].Target != tc.target {
				t.Fatalf("evidence target = %q, want %q (path %v)", reach[0].Target, tc.target, reach[0].Path)
			}
			if !reflect.DeepEqual(reach[0].Alternatives, []string{tc.target}) {
				t.Fatalf("evidence alternatives = %v, want [%s]", reach[0].Alternatives, tc.target)
			}
			if reach[0].Path[0] != "example.com/order.Checkout" {
				t.Fatalf("path must start at the downstream root: %v", reach[0].Path)
			}
			if tc.pathContains != "" && !strings.Contains(strings.Join(reach[0].Path, " "), tc.pathContains) {
				t.Fatalf("path %v must pass through %s", reach[0].Path, tc.pathContains)
			}
		})
	}
}

func TestBehaviorGraph_FunctionPositionsMatchCoverageFileNames(t *testing.T) {
	root, ws := behaviorFixture(t)
	sdkDir := filepath.Join(root, "sdk")
	g, err := BuildBehaviorGraph(context.Background(), RepoSpec{ID: "sdk", Dir: sdkDir}, ws(sdkDir), true)
	if err != nil {
		t.Fatal(err)
	}
	s := g.Symbols["example.com/sdk.rate"]
	if s == nil || s.File != "example.com/sdk/sdk.go" || s.StartLine != 6 || s.EndLine != 6 || !s.IsFunc() {
		t.Fatalf("rate symbol = %+v", s)
	}
}

func TestDefinitionAndConcreteDispatch(t *testing.T) {
	root, ws := behaviorFixture(t)
	dir := filepath.Join(root, "sdk")
	build := func(src string) *BehaviorGraph {
		writeModule(t, dir, map[string]string{"sdk.go": sdkV1 + src})
		g, err := BuildBehaviorGraph(context.Background(), ws(dir)[2], ws(dir), false)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	writeModule(t, filepath.Join(root, "order"), map[string]string{"order.go": "package order\nimport \"example.com/sdk\"\nfunc Use(c *sdk.Concrete) int { return c.Run(1) }"})
	src := `
type Concrete struct{}
func (*Concrete) Unused() int {return 1}
func (*Concrete) Run(input int) int {
 local := input + Limit
 return local
}
`
	a := build(src)
	b := build(strings.NewReplacer("input", "arg", "local", "result", " return local", " // comment\n return result").Replace(src))
	if diff := ChangedSymbols(a, b, "example.com/sdk"); len(diff) != 0 {
		t.Fatalf("renaming or comments changed %v", diff)
	}
	c := build(strings.Replace(src, "return 1", "return 2", 1))
	diff := ChangedSymbols(a, c, "example.com/sdk")
	if len(diff) != 1 || len(c.Reach("example.com/order", diff)) != 0 {
		t.Fatalf("unused method reached: %v", diff)
	}
	if len(c.Reach("example.com/order", []string{"example.com/sdk.Concrete.Run"})) != 1 {
		t.Fatal("missing direct call")
	}
}

func TestChangedStatementTargetsOnlyErrorBranch(t *testing.T) {
	root, ws := behaviorFixture(t)
	get := func(msg string) *BehaviorSymbol {
		dir := sdkVariant(t, root, msg, "return 10", `if Limit == 0 { panic("`+msg+`") }; return 10`)
		g, err := BuildBehaviorGraph(context.Background(), ws(dir)[0], ws(dir), true)
		if err != nil {
			t.Fatal(err)
		}
		return g.Symbols["example.com/sdk.rate"]
	}
	a, b := get("old"), get("new")
	got := ChangedStatements(a, b)
	if len(got) != 1 || got[0] != b.StatementKey(1) {
		t.Fatalf("%v %+v", got, b.Statements)
	}
}

func TestChangedStatementsAlignSeparatedEdits(t *testing.T) {
	symbol := func(hashes ...string) *BehaviorSymbol {
		s := &BehaviorSymbol{Key: "F", Kind: "func"}
		for _, h := range hashes {
			s.Statements = append(s.Statements, Statement{Hash: h})
		}
		return s
	}
	old := symbol("start", "guard", "error", "return")
	cur := symbol("start", "inserted", "guard", "changed", "return")
	if got := ChangedStatements(old, cur); !reflect.DeepEqual(got, []string{cur.StatementKey(1), cur.StatementKey(3)}) {
		t.Fatalf("unchanged guard must not be targeted: %v", got)
	}
	for _, v := range []*BehaviorSymbol{
		symbol("start", "error", "return", "added"),
		symbol("start", "guard", "guard", "error", "return"),
	} {
		if got := ChangedStatements(old, v); len(got) != 0 {
			t.Fatalf("deleted or ambiguous target: %v", got)
		}
	}
}
