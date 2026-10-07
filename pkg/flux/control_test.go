package flux

import (
	"bytes"
	"errors"
	"testing"
)

func TestControlRoundTripManifest(t *testing.T) {
	m := Manifest{Version: ProtocolVersion, ChunkSize: 4, HashAlgo: "blake3", Files: []FileEntry{
		{Index: 0, RelPath: "a.txt", Size: 6, Hash: []byte{1, 2, 3}},
	}}
	got := roundTripControl(t, m)
	gm, ok := got.(*Manifest)
	if !ok {
		t.Fatalf("got %T want *Manifest", got)
	}
	if gm.ChunkSize != 4 || len(gm.Files) != 1 || gm.Files[0].RelPath != "a.txt" {
		t.Errorf("manifest mismatch: %+v", gm)
	}
}

func TestControlRoundTripNeedList(t *testing.T) {
	nl := NeedList{Files: []FileNeed{{Index: 0, Need: []uint64{0, 2, 4}}, {Index: 1, Need: nil}}}
	got := roundTripControl(t, nl)
	gn, ok := got.(*NeedList)
	if !ok {
		t.Fatalf("got %T want *NeedList", got)
	}
	if len(gn.Files) != 2 || len(gn.Files[0].Need) != 3 || gn.Files[0].Need[1] != 2 {
		t.Errorf("needlist mismatch: %+v", gn)
	}
}

func TestControlRoundTripFileDoneAndAllDone(t *testing.T) {
	fd := roundTripControl(t, FileDone{Index: 2, OK: false, Err: "hash mismatch"})
	if g, ok := fd.(*FileDone); !ok || g.Index != 2 || g.OK || g.Err != "hash mismatch" {
		t.Errorf("filedone mismatch: %+v", fd)
	}
	ad := roundTripControl(t, AllDone{OK: true})
	if g, ok := ad.(*AllDone); !ok || !g.OK {
		t.Errorf("alldone mismatch: %+v", ad)
	}
}

func TestControlVersionMismatch(t *testing.T) {
	var buf bytes.Buffer
	// hand-craft a message with a bad version byte
	buf.WriteByte(ProtocolVersion + 1)
	buf.WriteByte(ctrlTypeAllDone)
	buf.Write([]byte{0, 0, 0, 2, '{', '}'})
	_, err := ReadControl(&buf)
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("want *ProtocolError on version mismatch, got %v", err)
	}
}

func roundTripControl(t *testing.T, msg any) any {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteControl(&buf, msg); err != nil {
		t.Fatalf("WriteControl: %v", err)
	}
	got, err := ReadControl(&buf)
	if err != nil {
		t.Fatalf("ReadControl: %v", err)
	}
	return got
}
