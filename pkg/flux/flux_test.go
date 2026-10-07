package flux

import "testing"

func TestPackageLoads(t *testing.T) {
	if Version == "" {
		t.Fatal("Version must be non-empty")
	}
}
