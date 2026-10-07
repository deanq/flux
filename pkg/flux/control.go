package flux

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
)

// Control message type tags.
const (
	ctrlTypeManifest uint8 = 1
	ctrlTypeNeedList uint8 = 2
	ctrlTypeFileDone uint8 = 3
	ctrlTypeAllDone  uint8 = 4
)

// FileNeed lists the chunk indices a receiver still needs for one file.
type FileNeed struct {
	Index uint32   `json:"index"`
	Need  []uint64 `json:"need"`
}

// NeedList is the receiver's reply to a Manifest: per file, which chunks it
// still needs. A file absent from the list (or with an empty Need) is complete.
type NeedList struct {
	Files []FileNeed `json:"files"`
}

// FileDone reports the outcome of one file after whole-file hash verification.
type FileDone struct {
	Index uint32 `json:"index"`
	OK    bool   `json:"ok"`
	Err   string `json:"err,omitempty"`
}

// AllDone reports the overall transfer outcome.
type AllDone struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

func ctrlTag(msg any) (uint8, error) {
	switch msg.(type) {
	case Manifest, *Manifest:
		return ctrlTypeManifest, nil
	case NeedList, *NeedList:
		return ctrlTypeNeedList, nil
	case FileDone, *FileDone:
		return ctrlTypeFileDone, nil
	case AllDone, *AllDone:
		return ctrlTypeAllDone, nil
	default:
		return 0, fmt.Errorf("flux: unknown control message type %T", msg)
	}
}

// WriteControl serializes a control message as
// [version uint8][type uint8][len uint32][json payload].
func WriteControl(w io.Writer, msg any) error {
	tag, err := ctrlTag(msg)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("flux: marshaling control message: %w", err)
	}
	hdr := make([]byte, 6)
	hdr[0] = ProtocolVersion
	hdr[1] = tag
	binary.LittleEndian.PutUint32(hdr[2:], uint32(len(payload)))
	if _, err := w.Write(hdr); err != nil {
		return protoErr("WriteControl.header", err)
	}
	if _, err := w.Write(payload); err != nil {
		return protoErr("WriteControl.payload", err)
	}
	return nil
}

// ReadControl reads one control message and returns a pointer to the decoded
// value (*Manifest, *NeedList, *FileDone, *AllDone). A bad version, unknown
// type, or truncated read yields a *ProtocolError.
func ReadControl(r io.Reader) (any, error) {
	hdr := make([]byte, 6)
	if _, err := io.ReadFull(r, hdr); err != nil {
		return nil, protoErr("ReadControl.header", err)
	}
	if hdr[0] != ProtocolVersion {
		return nil, protoErr("ReadControl.version", fmt.Errorf("unsupported version %d", hdr[0]))
	}
	length := binary.LittleEndian.Uint32(hdr[2:])
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, protoErr("ReadControl.payload", err)
	}
	var dst any
	switch hdr[1] {
	case ctrlTypeManifest:
		dst = new(Manifest)
	case ctrlTypeNeedList:
		dst = new(NeedList)
	case ctrlTypeFileDone:
		dst = new(FileDone)
	case ctrlTypeAllDone:
		dst = new(AllDone)
	default:
		return nil, protoErr("ReadControl.type", fmt.Errorf("unknown control type %d", hdr[1]))
	}
	if err := json.Unmarshal(payload, dst); err != nil {
		return nil, protoErr("ReadControl.unmarshal", err)
	}
	return dst, nil
}
