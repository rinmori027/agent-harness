package fixture

import (
	"os"
	"strings"
	"testing"
)

func TestValue(t *testing.T) {
	data, err := os.ReadFile("hello.txt")
	if err != nil || strings.TrimSpace(string(data)) != "new" {
		t.Fatalf("expected new, got %q: %v", data, err)
	}
}
