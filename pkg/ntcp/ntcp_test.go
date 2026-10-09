package ntcp

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// writeFiles creates n files of the given size in dir, returning their names and
// a name->sha256 map so a test can verify byte-identical fetches.
func writeFiles(t *testing.T, dir string, n, size int) ([]string, map[string]string) {
	t.Helper()
	names := make([]string, n)
	want := map[string]string{}
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("range-%02d", i)
		buf := make([]byte, size)
		for j := range buf {
			buf[j] = byte((i*7 + j) % 251)
		}
		if err := os.WriteFile(filepath.Join(dir, name), buf, 0o644); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(buf)
		names[i] = name
		want[name] = fmt.Sprintf("%x", sum)
	}
	return names, want
}

func shaOf(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func TestFetchAllPullsEveryFileByteIdentical(t *testing.T) {
	srcDir := t.TempDir()
	names, want := writeFiles(t, srcDir, 12, 64*1024)
	srv := httptest.NewServer(http.FileServer(http.Dir(srcDir)))
	defer srv.Close()

	outDir := t.TempDir()
	res, err := FetchAll(srv.URL+"/", names, outDir, 4, 2)
	if err != nil {
		t.Fatalf("FetchAll: %v", err)
	}
	if res.Files != len(names) {
		t.Fatalf("fetched %d files, want %d", res.Files, len(names))
	}
	if len(res.Failed) != 0 {
		t.Fatalf("unexpected failures: %v", res.Failed)
	}
	for _, name := range names {
		if got := shaOf(t, filepath.Join(outDir, name)); got != want[name] {
			t.Fatalf("%s sha mismatch", name)
		}
	}
}

func TestFetchAllRetriesTransientFailures(t *testing.T) {
	srcDir := t.TempDir()
	names, want := writeFiles(t, srcDir, 1, 4096)
	files := http.FileServer(http.Dir(srcDir))

	var hits int32
	// Fail the first attempt with 503, then serve normally.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		files.ServeHTTP(w, r)
	}))
	defer srv.Close()

	outDir := t.TempDir()
	res, err := FetchAll(srv.URL+"/", names, outDir, 1, 3)
	if err != nil {
		t.Fatalf("FetchAll: %v", err)
	}
	if res.Retries != 1 {
		t.Fatalf("retries=%d, want 1", res.Retries)
	}
	if got := shaOf(t, filepath.Join(outDir, names[0])); got != want[names[0]] {
		t.Fatalf("sha mismatch after retry")
	}
}

func TestFetchAllReportsExhaustedFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	outDir := t.TempDir()
	res, err := FetchAll(srv.URL+"/", []string{"missing"}, outDir, 1, 2)
	if err == nil {
		t.Fatal("expected error for exhausted retries")
	}
	if len(res.Failed) != 1 || res.Failed[0] != "missing" {
		t.Fatalf("Failed=%v, want [missing]", res.Failed)
	}
}
