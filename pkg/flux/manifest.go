package flux

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	"lukechampine.com/blake3"
)

// FileEntry describes one file or directory in a transfer.
type FileEntry struct {
	Index   uint32      // stable index assigned during manifest build
	RelPath string      // path relative to the transfer root, OS-native separators
	Size    int64       // file size in bytes; 0 for directories and empty files
	Mode    os.FileMode // file mode; IsDir() distinguishes directories
	Hash    []byte      // BLAKE3-256 of the file contents; empty for directories
}

// IsDir reports whether the entry is a directory.
func (e FileEntry) IsDir() bool { return e.Mode.IsDir() }

// Manifest is the sender's description of a transfer, exchanged on the control
// stream before any data flows.
type Manifest struct {
	Version   uint8
	ChunkSize int64
	HashAlgo  string
	Files     []FileEntry
}

// ChunkCount returns the number of chunks needed to cover size bytes with the
// given chunk size. A zero-length file has zero chunks.
func ChunkCount(size, chunkSize int64) uint64 {
	if size <= 0 {
		return 0
	}
	return uint64((size + chunkSize - 1) / chunkSize)
}

// ChunkBounds returns the byte offset and length of chunk index within a file
// of the given size. The final chunk may be short.
func ChunkBounds(index uint64, size, chunkSize int64) (off, length int64) {
	off = int64(index) * chunkSize
	length = chunkSize
	if off+length > size {
		length = size - off
	}
	return off, length
}

// BuildManifest walks the given paths (relative to root), recording every file
// and directory and computing a BLAKE3-256 hash per file. Paths are relative to
// root; entries are sorted by RelPath for a stable, deterministic index order.
func BuildManifest(root string, paths []string, chunkSize int64) (Manifest, error) {
	if chunkSize <= 0 {
		return Manifest{}, fmt.Errorf("flux: chunkSize must be positive, got %d", chunkSize)
	}
	var entries []FileEntry
	for _, p := range paths {
		abs := filepath.Join(root, p)
		err := filepath.WalkDir(abs, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, rerr := filepath.Rel(root, path)
			if rerr != nil {
				return rerr
			}
			info, ierr := d.Info()
			if ierr != nil {
				return ierr
			}
			entry := FileEntry{RelPath: rel, Mode: info.Mode()}
			if d.IsDir() {
				entries = append(entries, entry)
				return nil
			}
			h, herr := hashFile(path)
			if herr != nil {
				return herr
			}
			entry.Size = info.Size()
			entry.Hash = h
			entries = append(entries, entry)
			return nil
		})
		if err != nil {
			return Manifest{}, fmt.Errorf("flux: building manifest for %q: %w", p, err)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].RelPath < entries[j].RelPath })
	for i := range entries {
		entries[i].Index = uint32(i)
	}
	return Manifest{
		Version:   ProtocolVersion,
		ChunkSize: chunkSize,
		HashAlgo:  "blake3",
		Files:     entries,
	}, nil
}

func hashFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	h := blake3.New(32, nil)
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}
