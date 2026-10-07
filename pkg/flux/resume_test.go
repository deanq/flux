package flux

import (
	"os"
	"testing"
)

func TestResumeLoadAbsent(t *testing.T) {
	dir := t.TempDir()
	rec, err := LoadResume(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rec != nil {
		t.Fatalf("expected nil for absent record, got %+v", rec)
	}
}

func TestResumeSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	bm := NewBitmap(5)
	bm.Set(0)
	bm.Set(3)
	rec := &ResumeRecord{
		Version:   ProtocolVersion,
		ChunkSize: 4,
		HashAlgo:  "blake3",
		Files: []ResumeFile{
			{RelPath: "a.bin", Size: 20, Hash: []byte{9, 9}, Received: bm},
		},
	}
	if err := rec.Save(dir); err != nil {
		t.Fatal(err)
	}
	got, err := LoadResume(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || len(got.Files) != 1 {
		t.Fatalf("bad load: %+v", got)
	}
	f := got.Files[0]
	if f.RelPath != "a.bin" || f.Size != 20 || f.Received.Count() != 2 || !f.Received.Get(3) {
		t.Errorf("round-trip mismatch: %+v", f)
	}
}

func TestResumeDelete(t *testing.T) {
	dir := t.TempDir()
	rec := &ResumeRecord{Version: ProtocolVersion, ChunkSize: 4, HashAlgo: "blake3"}
	if err := rec.Save(dir); err != nil {
		t.Fatal(err)
	}
	if err := rec.Delete(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(resumePath(dir)); !os.IsNotExist(err) {
		t.Fatalf("resume file should be gone, stat err=%v", err)
	}
}

func TestResumeReconcile(t *testing.T) {
	// Existing record: unchanged.bin (hash matches, keep bitmap),
	// changed.bin (hash differs, reset bitmap).
	keep := NewBitmap(5)
	keep.Set(1)
	keep.Set(2)
	stale := NewBitmap(5)
	stale.Set(0)
	old := &ResumeRecord{
		Version: ProtocolVersion, ChunkSize: 4, HashAlgo: "blake3",
		Files: []ResumeFile{
			{RelPath: "unchanged.bin", Size: 20, Hash: []byte{1}, Received: keep},
			{RelPath: "changed.bin", Size: 20, Hash: []byte{2}, Received: stale},
		},
	}
	m := Manifest{
		Version: ProtocolVersion, ChunkSize: 4, HashAlgo: "blake3",
		Files: []FileEntry{
			{Index: 0, RelPath: "unchanged.bin", Size: 20, Hash: []byte{1}},
			{Index: 1, RelPath: "changed.bin", Size: 20, Hash: []byte{99}}, // different hash
			{Index: 2, RelPath: "new.bin", Size: 8, Hash: []byte{3}},       // new file
			{Index: 3, RelPath: "adir", Mode: os.ModeDir},                  // dir, skipped
		},
	}
	got := old.Reconcile(m)
	byPath := map[string]ResumeFile{}
	for _, f := range got.Files {
		byPath[f.RelPath] = f
	}
	if byPath["unchanged.bin"].Received.Count() != 2 {
		t.Errorf("unchanged should keep 2 chunks, got %d", byPath["unchanged.bin"].Received.Count())
	}
	if byPath["changed.bin"].Received.Count() != 0 {
		t.Errorf("changed should reset to 0, got %d", byPath["changed.bin"].Received.Count())
	}
	if nf, ok := byPath["new.bin"]; !ok || nf.Received.Count() != 0 || nf.Received.Len() != 2 {
		t.Errorf("new file should have fresh 2-chunk bitmap, got %+v", nf)
	}
	if _, ok := byPath["adir"]; ok {
		t.Errorf("directories should not appear in resume record")
	}
}
