// SPDX-License-Identifier: MPL-2.0

package native

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRuntimeMatchesRepositoryCoreVersion fails when the loaded libzlink is not
// the repository's Core version. An empty bindings/go/native/<platform> RUNPATH
// otherwise lets the loader fall back to whatever libzlink the system has.
func TestRuntimeMatchesRepositoryCoreVersion(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "VERSION"))
	if os.IsNotExist(err) {
		t.Skip("repository VERSION not present (module used outside the repository)")
	}
	if err != nil {
		t.Fatalf("read repository VERSION: %v", err)
	}
	var want string
	for _, line := range strings.Fields(string(data)) {
		if v, ok := strings.CutPrefix(line, "LIBZLINK_VERSION="); ok {
			want = v
		}
	}
	if want == "" {
		t.Fatal("LIBZLINK_VERSION missing from repository VERSION")
	}
	v := RuntimeVersion()
	if got := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch); got != want {
		t.Fatalf("loaded libzlink %s, repository Core %s: put the %s runtime in bindings/go/native/<platform> or on LD_LIBRARY_PATH", got, want, want)
	}
}
