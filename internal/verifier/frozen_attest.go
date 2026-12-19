package verifier

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strings"
)

const frozenAttestPrefix = "HARNESS_FROZEN_ATTEST:"

// generateRunNonce returns a fresh 128-bit cryptographic random hex nonce for
// one independent frozen-test verification run.
func generateRunNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func frozenAttestToken(nonce, testName string) string {
	sum := sha256.Sum256([]byte(nonce + "|" + testName))
	return hex.EncodeToString(sum[:16])
}

func frozenAttestMarker(nonce, testName string) string {
	return frozenAttestPrefix + testName + ":" + frozenAttestToken(nonce, testName)
}

// instrumentFrozenTestSource injects an unforgeable per-run nonce t.Cleanup
// attestation into every top-level Test* function (excluding TestMain) in raw
// Go test source without adding any extra imports.
//
// Because the Agent cannot read hidden frozen test files or predict the random
// nonce generated per run, forging `go test -json` "Action":"pass" lines from
// init()/TestMain + os.Exit(0) cannot produce the expected attestation marker.
func instrumentFrozenTestSource(filename string, raw []byte, nonce string) ([]byte, []string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, raw, parser.ParseComments)
	if err != nil {
		return nil, nil, err
	}

	type injection struct {
		offset int
		snippet string
		name   string
	}
	var injs []injection
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name == nil || fn.Body == nil {
			continue
		}
		name := fn.Name.Name
		if !strings.HasPrefix(name, "Test") || name == "TestMain" {
			continue
		}
		if fn.Type == nil || fn.Type.Params == nil || len(fn.Type.Params.List) == 0 {
			continue
		}
		param := fn.Type.Params.List[0]
		if len(param.Names) == 0 || param.Names[0].Name == "" || param.Names[0].Name == "_" {
			continue
		}
		tVar := param.Names[0].Name
		lbraceOffset := fset.Position(fn.Body.Lbrace).Offset + 1
		marker := frozenAttestMarker(nonce, name)
		snippet := fmt.Sprintf("\n\t%s.Cleanup(func() { if !%s.Failed() && !%s.Skipped() { %s.Log(%q) } })\n",
			tVar, tVar, tVar, tVar, marker)
		injs = append(injs, injection{offset: lbraceOffset, snippet: snippet, name: name})
	}

	// Apply injections from highest offset to lowest so earlier offsets stay valid.
	slices.SortFunc(injs, func(a, b injection) int { return b.offset - a.offset })
	out := string(raw)
	names := make([]string, 0, len(injs))
	for _, inj := range injs {
		if inj.offset < 0 || inj.offset > len(out) {
			return nil, nil, fmt.Errorf("invalid AST offset %d in %s", inj.offset, filename)
		}
		out = out[:inj.offset] + inj.snippet + out[inj.offset:]
		names = append(names, inj.name)
	}
	slices.Sort(names)
	return []byte(out), names, nil
}
