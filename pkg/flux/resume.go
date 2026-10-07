package flux

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

const resumeFileName = ".flux-resume"

// ResumeFile tracks received chunks for one file across runs.
type ResumeFile struct {
	RelPath  string
	Size     int64
	Hash     []byte
	Received *Bitmap
}

// ResumeRecord is the receiver's persisted progress for a transfer.
type ResumeRecord struct {
	Version   uint8
	ChunkSize int64
	HashAlgo  string
	Files     []ResumeFile
}

func resumePath(dir string) string { return filepath.Join(dir, resumeFileName) }

// on-disk form: Bitmap is serialized as raw bytes (base64 via json).
type resumeFileWire struct {
	RelPath  string `json:"relpath"`
	Size     int64  `json:"size"`
	Hash     []byte `json:"hash"`
	Received []byte `json:"received"`
}

type resumeRecordWire struct {
	Version   uint8            `json:"version"`
	ChunkSize int64            `json:"chunksize"`
	HashAlgo  string           `json:"hashalgo"`
	Files     []resumeFileWire `json:"files"`
}

// LoadResume reads the resume record from dir, returning (nil, nil) if absent.
func LoadResume(dir string) (*ResumeRecord, error) {
	data, err := os.ReadFile(resumePath(dir))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("flux: reading resume record: %w", err)
	}
	var wire resumeRecordWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, fmt.Errorf("flux: decoding resume record: %w", err)
	}
	rec := &ResumeRecord{Version: wire.Version, ChunkSize: wire.ChunkSize, HashAlgo: wire.HashAlgo}
	for _, f := range wire.Files {
		bm := &Bitmap{}
		if err := bm.UnmarshalBinary(f.Received); err != nil {
			return nil, fmt.Errorf("flux: decoding resume bitmap for %q: %w", f.RelPath, err)
		}
		rec.Files = append(rec.Files, ResumeFile{RelPath: f.RelPath, Size: f.Size, Hash: f.Hash, Received: bm})
	}
	return rec, nil
}

// Save atomically writes the resume record into dir.
func (r *ResumeRecord) Save(dir string) error {
	wire := resumeRecordWire{Version: r.Version, ChunkSize: r.ChunkSize, HashAlgo: r.HashAlgo}
	for _, f := range r.Files {
		raw, err := f.Received.MarshalBinary()
		if err != nil {
			return err
		}
		wire.Files = append(wire.Files, resumeFileWire{RelPath: f.RelPath, Size: f.Size, Hash: f.Hash, Received: raw})
	}
	data, err := json.Marshal(wire)
	if err != nil {
		return fmt.Errorf("flux: encoding resume record: %w", err)
	}
	tmp := resumePath(dir) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("flux: writing resume record: %w", err)
	}
	return os.Rename(tmp, resumePath(dir))
}

// Delete removes the resume record; a missing file is not an error.
func (r *ResumeRecord) Delete(dir string) error {
	err := os.Remove(resumePath(dir))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// Reconcile rebuilds the record against a fresh manifest: files whose hash and
// size still match keep their received bitmap; changed files reset; new files
// get an empty bitmap; files absent from the manifest (and directories) are
// dropped.
func (r *ResumeRecord) Reconcile(m Manifest) *ResumeRecord {
	existing := map[string]ResumeFile{}
	for _, f := range r.Files {
		existing[f.RelPath] = f
	}
	out := &ResumeRecord{Version: m.Version, ChunkSize: m.ChunkSize, HashAlgo: m.HashAlgo}
	for _, fe := range m.Files {
		if fe.IsDir() {
			continue
		}
		chunks := ChunkCount(fe.Size, m.ChunkSize)
		rf := ResumeFile{RelPath: fe.RelPath, Size: fe.Size, Hash: fe.Hash}
		if prev, ok := existing[fe.RelPath]; ok &&
			prev.Size == fe.Size && bytes.Equal(prev.Hash, fe.Hash) &&
			prev.Received.Len() == chunks {
			rf.Received = prev.Received
		} else {
			rf.Received = NewBitmap(chunks)
		}
		out.Files = append(out.Files, rf)
	}
	return out
}
