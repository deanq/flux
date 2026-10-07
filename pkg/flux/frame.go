package flux

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

// ProtocolError marks a malformed or unverifiable message on the wire. It is
// returned (never panicked) for corrupt CRCs, truncated reads, and bad headers.
type ProtocolError struct {
	Op  string
	Err error
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("flux: protocol error in %s: %v", e.Op, e.Err)
}
func (e *ProtocolError) Unwrap() error { return e.Err }

func protoErr(op string, err error) *ProtocolError { return &ProtocolError{Op: op, Err: err} }

// crcTable is the Castagnoli (CRC32C) polynomial table.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Frame is a single chunk of file data carried on a data stream.
type Frame struct {
	FileIndex  uint32
	ChunkIndex uint64
	Data       []byte
}

// frameHeaderSize is fileIndex(4) + chunkIndex(8) + dataLen(4) + crc32c(4).
const frameHeaderSize = 20

// WriteFrame serializes f as {fileIndex, chunkIndex, dataLen, crc32c, data},
// little-endian, with crc32c computed over data.
func WriteFrame(w io.Writer, f Frame) error {
	hdr := make([]byte, frameHeaderSize)
	binary.LittleEndian.PutUint32(hdr[0:], f.FileIndex)
	binary.LittleEndian.PutUint64(hdr[4:], f.ChunkIndex)
	binary.LittleEndian.PutUint32(hdr[12:], uint32(len(f.Data)))
	binary.LittleEndian.PutUint32(hdr[16:], crc32.Checksum(f.Data, crcTable))
	if _, err := w.Write(hdr); err != nil {
		return protoErr("WriteFrame.header", err)
	}
	if _, err := w.Write(f.Data); err != nil {
		return protoErr("WriteFrame.data", err)
	}
	return nil
}

// ReadFrame reads one frame and verifies its CRC32C. A truncated read, bad
// header, or CRC mismatch yields a *ProtocolError.
func ReadFrame(r io.Reader) (Frame, error) {
	hdr := make([]byte, frameHeaderSize)
	if _, err := io.ReadFull(r, hdr); err != nil {
		// A clean stream close at a frame boundary (zero bytes read) is io.EOF
		// and is returned verbatim so callers can distinguish "stream done"
		// from truncation (io.ErrUnexpectedEOF → ProtocolError).
		if err == io.EOF {
			return Frame{}, io.EOF
		}
		return Frame{}, protoErr("ReadFrame.header", err)
	}
	f := Frame{
		FileIndex:  binary.LittleEndian.Uint32(hdr[0:]),
		ChunkIndex: binary.LittleEndian.Uint64(hdr[4:]),
	}
	dataLen := binary.LittleEndian.Uint32(hdr[12:])
	wantCRC := binary.LittleEndian.Uint32(hdr[16:])
	if dataLen > 0 {
		f.Data = make([]byte, dataLen)
		if _, err := io.ReadFull(r, f.Data); err != nil {
			return Frame{}, protoErr("ReadFrame.data", err)
		}
	}
	if got := crc32.Checksum(f.Data, crcTable); got != wantCRC {
		return Frame{}, protoErr("ReadFrame.crc", fmt.Errorf("crc mismatch: got %08x want %08x", got, wantCRC))
	}
	return f, nil
}
