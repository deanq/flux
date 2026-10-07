package flux

import (
	"os"
	"path/filepath"
	"testing"

	"lukechampine.com/blake3"
)

func TestChunkCount(t *testing.T) {
	cases := []struct {
		size, chunk int64
		want        uint64
	}{
		{0, 4, 0},
		{4, 4, 1},
		{5, 4, 2},
		{8, 4, 2},
		{1, 4, 1},
	}
	for _, c := range cases {
		if got := ChunkCount(c.size, c.chunk); got != c.want {
			t.Errorf("ChunkCount(%d,%d)=%d want %d", c.size, c.chunk, got, c.want)
		}
	}
}

func TestChunkBounds(t *testing.T) {
	// size 10, chunk 4 → chunks: [0,4),[4,8),[8,10)
	off, n := ChunkBounds(0, 10, 4)
	if off != 0 || n != 4 {
		t.Errorf("chunk 0 = (%d,%d) want (0,4)", off, n)
	}
	off, n = ChunkBounds(2, 10, 4)
	if off != 8 || n != 2 {
		t.Errorf("chunk 2 (last partial) = (%d,%d) want (8,2)", off, n)
	}
}

func TestBuildManifest(t *testing.T) {
	root := t.TempDir()
	// a/empty.txt (empty file), a/b/data.bin (6 bytes)
	mustWrite(t, filepath.Join(root, "a", "empty.txt"), nil)
	data := []byte("abcdef")
	mustWrite(t, filepath.Join(root, "a", "b", "data.bin"), data)

	m, err := BuildManifest(root, []string{"a"}, 4)
	if err != nil {
		t.Fatal(err)
	}
	if m.Version != ProtocolVersion {
		t.Errorf("version=%d want %d", m.Version, ProtocolVersion)
	}
	if m.ChunkSize != 4 || m.HashAlgo != "blake3" {
		t.Errorf("chunkSize=%d algo=%q", m.ChunkSize, m.HashAlgo)
	}

	byPath := map[string]FileEntry{}
	for _, f := range m.Files {
		byPath[filepath.ToSlash(f.RelPath)] = f
	}

	empty, ok := byPath["a/empty.txt"]
	if !ok {
		t.Fatalf("missing a/empty.txt; got %v", keys(byPath))
	}
	if empty.Size != 0 {
		t.Errorf("empty size=%d want 0", empty.Size)
	}
	wantEmptyHash := blake3.Sum256(nil)
	if string(empty.Hash) != string(wantEmptyHash[:]) {
		t.Errorf("empty hash mismatch")
	}

	df, ok := byPath["a/b/data.bin"]
	if !ok {
		t.Fatalf("missing a/b/data.bin; got %v", keys(byPath))
	}
	if df.Size != 6 {
		t.Errorf("data size=%d want 6", df.Size)
	}
	wantHash := blake3.Sum256(data)
	if string(df.Hash) != string(wantHash[:]) {
		t.Errorf("data hash mismatch")
	}

	// indices are unique and dense
	seen := map[uint32]bool{}
	for _, f := range m.Files {
		if seen[f.Index] {
			t.Errorf("duplicate index %d", f.Index)
		}
		seen[f.Index] = true
	}
}

func mustWrite(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
