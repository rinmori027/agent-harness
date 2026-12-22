package changespec

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// A specification is a standalone Go module. The fixture modules also use
// two reviewed sibling libraries. Never mount their entire parent directory.
func moduleLibraries(dir string) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return nil, err
	}
	var libs []string
	for _, name := range []string{"specrunner", "orderchecks"} {
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 || fields[len(fields)-2] != "=>" || fields[len(fields)-1] != "../"+name {
				continue
			}
			info, err := os.Lstat(filepath.Join(filepath.Dir(dir), name))
			if err != nil || !info.IsDir() {
				return nil, fmt.Errorf("invalid specification library %s", name)
			}
			libs = append(libs, name)
			break
		}
	}
	return libs, nil
}

// PinModule binds the reviewed executable sources to the specification
// revision. A code-only revision conservatively affects the whole scope.
func (m *Manifest) PinModule() error {
	dir, err := filepath.Abs(m.ResolvedModuleDir())
	if err != nil {
		return err
	}
	libs, err := moduleLibraries(dir)
	if err != nil {
		return err
	}
	hash := sha256.New()
	for _, name := range append([]string{"."}, libs...) {
		root := dir
		if name != "." {
			root = filepath.Join(filepath.Dir(dir), name)
		}
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") && d.Name() != "go.mod" && d.Name() != "go.sum" {
				return nil
			}
			if !d.Type().IsRegular() {
				return fmt.Errorf("invalid module file %s", path)
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			fmt.Fprintf(hash, "%s/%s\x00%x\n", name, rel, sha256.Sum256(data))
			return nil
		})
		if err != nil {
			return err
		}
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if m.ModuleDigest != "" && m.ModuleDigest != digest {
		return fmt.Errorf("specification module %s changed after approval", m.ID)
	}
	m.ModuleDigest = digest
	return nil
}
