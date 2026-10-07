# Flux SP1 — Transport Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Go library that transfers files/folders over an already-established QUIC connection with parallel streams, resume, and integrity verification.

**Architecture:** Multi-stream over one QUIC connection (Approach A). Sender pushes chunks the receiver's need-bitmap asked for, across N data streams pulled from a shared work queue; a control stream carries manifest/needlist/completion. Receiver `pwrite`s chunks at offset, verifies CRC32C per chunk and BLAKE3 per file, atomically promotes `.part` → final.

**Tech Stack:** Go 1.27, `github.com/quic-go/quic-go`, `lukechampine.com/blake3`, stdlib `hash/crc32` (Castagnoli).

**Spec:** `docs/superpowers/specs/2026-10-07-flux-design.md`

## Global Constraints
- Module path: `github.com/runpod/flux`.
- Go 1.27+.
- Errors are values; wrap with context (file, chunk, peer role); never swallow.
- Protocol messages carry a 1-byte version prefix.
- Default chunk size 4 MiB; default stream count 8; both configurable via Option.
- SP1 owns no rendezvous/NAT/auth — entry point takes an established `*quic.Conn`.

## Review Focus
- **Zero-byte and empty-dir inputs:** sending an empty file or empty directory must produce a correct (empty) file/dir on the receiver, not an error. → Task 2/8 tests.
- **Last partial chunk:** a file whose size isn't a multiple of chunkSize must transfer the final short chunk correctly. → Task 2 tests.
- **Resume after source file changed:** if a source file's content changed between runs (hash differs), that file must restart, not silently merge. → Task 6 tests.
- **Corrupt/truncated frame on the wire:** receiver must return a typed error, never panic. → Task 4 tests.
- **Context cancellation mid-transfer:** must unwind cleanly, flush resume record, leave no promoted `.part`. → Task 8 tests.

---

### Task 1: Module scaffold + CI-able test entry

**Files:**
- Create: `go.mod`, `pkg/flux/doc.go`
- Test: `pkg/flux/flux_test.go`

- [ ] **Step 1:** `go mod init github.com/runpod/flux` (Go 1.27).
- [ ] **Step 2:** Add `doc.go` with package comment for `package flux`.
- [ ] **Step 3:** Write a trivial `TestPackageLoads` that asserts a version const.
- [ ] **Step 4:** `go test ./...` passes.
- [ ] **Step 5:** Commit `chore: scaffold flux module`.

### Task 2: Chunker + manifest

**Files:**
- Create: `pkg/flux/manifest.go`
- Test: `pkg/flux/manifest_test.go`

**Interfaces:**
- Produces:
  - `type FileEntry struct { Index uint32; RelPath string; Size int64; Mode os.FileMode; Hash []byte }`
  - `type Manifest struct { Version uint8; ChunkSize int64; HashAlgo string; Files []FileEntry }`
  - `func BuildManifest(root string, paths []string, chunkSize int64) (Manifest, error)` — walks paths (files + dirs), computes BLAKE3 per file, assigns indices. Empty files allowed (Size 0, Hash of empty). Dirs recorded as entries with Mode dir and Size 0.
  - `func ChunkCount(size, chunkSize int64) uint64` — `0` for size 0; `ceil(size/chunkSize)` otherwise.
  - `func ChunkBounds(index uint64, size, chunkSize int64) (off, length int64)` — last chunk is short.

- [ ] **Step 1:** Tests: `ChunkCount(0,4)==0`, `ChunkCount(4,4)==1`, `ChunkCount(5,4)==2`; `ChunkBounds` last-partial math; `BuildManifest` over a temp tree incl. an empty file and a nested dir → correct entries + stable indices + BLAKE3 hashes.
- [ ] **Step 2:** Run, verify fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run, verify pass.
- [ ] **Step 5:** Commit `feat: manifest + chunk math`.

### Task 3: Need-bitmap

**Files:**
- Create: `pkg/flux/bitmap.go`
- Test: `pkg/flux/bitmap_test.go`

**Interfaces:**
- Produces:
  - `type Bitmap struct { ... }` with `NewBitmap(n uint64)`, `Set(i uint64)`, `Get(i uint64) bool`, `Count() uint64`, `Complete() bool`, `MarshalBinary`/`UnmarshalBinary`.
  - `func NeededChunks(have *Bitmap, total uint64) []uint64` — indices not yet set.

- [ ] **Step 1:** Tests: set/get, count, complete at full, round-trip marshal, `NeededChunks` returns the gaps; n=0 → complete, no needed.
- [ ] **Step 2–4:** Fail → implement → pass.
- [ ] **Step 5:** Commit `feat: chunk bitmap`.

### Task 4: Frame + control codec

**Files:**
- Create: `pkg/flux/frame.go`, `pkg/flux/control.go`
- Test: `pkg/flux/frame_test.go`, `pkg/flux/control_test.go`

**Interfaces:**
- Produces:
  - `type Frame struct { FileIndex uint32; ChunkIndex uint64; Data []byte }`
  - `func WriteFrame(w io.Writer, f Frame) error` — emits `{fileIndex,chunkIndex,dataLen,crc32c,data}` LE, length-prefixed.
  - `func ReadFrame(r io.Reader) (Frame, error)` — verifies CRC32C; returns `*ProtocolError` on bad CRC/truncation.
  - Control messages: `Manifest`, `NeedList{ Files []struct{Index uint32; Need []uint64} }`, `FileDone{Index uint32; OK bool; Err string}`, `AllDone{OK bool}`. `func WriteControl(w, msg) error` / `func ReadControl(r) (any, error)` with a 1-byte type tag + version. Use gob or length-prefixed JSON (JSON for debuggability).
  - `type ProtocolError struct { Op string; Err error }` implementing `error`.

- [ ] **Step 1:** Tests: frame round-trip incl. empty data; corrupt CRC → `*ProtocolError`; truncated reader → `*ProtocolError` (no panic); control round-trip for each message type; version mismatch rejected.
- [ ] **Step 2–4:** Fail → implement → pass.
- [ ] **Step 5:** Commit `feat: wire frame + control codec`.

### Task 5: Resume record

**Files:**
- Create: `pkg/flux/resume.go`
- Test: `pkg/flux/resume_test.go`

**Interfaces:**
- Produces:
  - `type ResumeFile struct { RelPath string; Size int64; Hash []byte; Received *Bitmap }`
  - `type ResumeRecord struct { Version uint8; ChunkSize int64; HashAlgo string; Files []ResumeFile }`
  - `func LoadResume(dir string) (*ResumeRecord, error)` — returns `(nil,nil)` if absent.
  - `func (r *ResumeRecord) Save(dir string) error` — atomic write to `.flux-resume`.
  - `func (r *ResumeRecord) Delete(dir string) error`
  - `func (r *ResumeRecord) Reconcile(m Manifest) *ResumeRecord` — per file: if hash matches keep bitmap; else reset bitmap (restart that file); add new files; drop absent.

- [ ] **Step 1:** Tests: save/load round-trip; absent → nil; reconcile keeps matching-hash bitmap, resets changed-hash file, adds new file.
- [ ] **Step 2–4:** Fail → implement → pass.
- [ ] **Step 5:** Commit `feat: resume record`.

### Task 6: Receiver

**Files:**
- Create: `pkg/flux/receiver.go`
- Test: `pkg/flux/receiver_test.go` (uses a `net.Pipe`-backed fake or in-mem streams; real QUIC covered in Task 8)

**Interfaces:**
- Consumes: Manifest, NeedList, Frame codec, ResumeRecord, Bitmap.
- Produces:
  - internal `type receiver struct { dest string; cfg config }`
  - `func (r *receiver) run(ctx, control io.ReadWriter, dataStreams []io.Reader) (<-chan Progress, error)` — reads Manifest, reconciles resume, sends NeedList, spawns one reader per data stream `pwrite`-ing into `.part` files, updates bitmaps, verifies BLAKE3 per file on completion, atomically renames `.part`→final, emits Progress, writes AllDone.

- [ ] **Step 1:** Test with in-memory streams: feed a manifest + frames for a 2-file tree (one empty, one multi-chunk w/ short last chunk) → assert files written byte-identical, hashes verified, `.part` promoted, Progress emitted. Corrupt one frame's data (break CRC) → that chunk not marked, surfaced as needing re-send (reader loop requeues or errors per design). Source-changed resume handled via reconcile (covered in Task 5 + Task 8).
- [ ] **Step 2–4:** Fail → implement → pass.
- [ ] **Step 5:** Commit `feat: receiver`.

### Task 7: Sender + scheduler

**Files:**
- Create: `pkg/flux/sender.go`, `pkg/flux/scheduler.go`
- Test: `pkg/flux/sender_test.go`

**Interfaces:**
- Consumes: Manifest, NeedList, Frame codec.
- Produces:
  - `type scheduler struct { ... }` with a work queue of `{fileIndex,chunkIndex}`, `seed(needlist)`, `next() (item, ok)`, `requeue(item)`.
  - internal `type sender struct { root string; manifest Manifest; cfg config }`
  - `func (s *sender) run(ctx, control io.ReadWriter, openData func() (io.Writer, error)) (<-chan Progress, error)` — writes Manifest, reads NeedList, seeds scheduler, N workers each `ReadAt` chunk + `WriteFrame`, requeue on stream error (bounded), emits Progress, reads AllDone.

- [ ] **Step 1:** Test: scheduler seed/next/requeue ordering + termination; sender over in-memory streams paired with a stub receiver that records frames → all needed chunks delivered exactly once; requeue on injected write error re-delivers.
- [ ] **Step 2–4:** Fail → implement → pass.
- [ ] **Step 5:** Commit `feat: sender + scheduler`.

### Task 8: Session API + real-QUIC integration

**Files:**
- Create: `pkg/flux/session.go`, `pkg/flux/options.go`, `pkg/flux/quicutil/quicutil.go` (test helper: localhost QUIC pair w/ self-signed certs)
- Test: `pkg/flux/session_integration_test.go`

**Interfaces:**
- Consumes: sender, receiver.
- Produces:
  - `func NewSession(conn *quic.Conn, opts ...Option) *Session`
  - `func (s *Session) Send(ctx, paths []string) (<-chan Progress, error)` — opens control + N unidirectional streams, runs sender.
  - `func (s *Session) Receive(ctx, dest string) (<-chan Progress, error)` — accepts control + data streams, runs receiver.
  - Options: `WithChunkSize`, `WithStreams`, `WithHashAlgo`, `WithResumeDir`.
  - `quicutil.Pair(t) (client, server *quic.Conn)` for tests.

- [ ] **Step 1 (happy path):** Over a real localhost QUIC pair, Send a temp tree (empty file + nested dir + multi-MiB file) while Receive into a dest → assert byte-identical tree + hashes + resume record deleted.
- [ ] **Step 2 (resume):** Start transfer, cancel ctx partway (large file), assert `.part` not promoted + resume record present; re-run Receive → only missing chunks re-sent (assert via a counting wrapper), final tree correct.
- [ ] **Step 3 (source changed):** Modify a source file between runs → that file restarts, others resume; final matches new content.
- [ ] **Step 4 (corrupt frame):** Inject a bit flip on a data stream → receiver returns typed `*ProtocolError`, no panic.
- [ ] **Step 5:** Run all; verify pass.
- [ ] **Step 6:** Commit `feat: session API + real-QUIC integration`.

## Self-Review Notes
- Every spec SP1 section maps to a task: wire protocol→T4, data flow→T6/T7, resume→T5/T8, integrity→T4(CRC)+T6(BLAKE3), API→T8, testing→T2–T8.
- Review Focus items each pinned to a task above.
- Types consistent across tasks (Manifest/FileEntry/Bitmap/Frame/ResumeRecord reused by name).
