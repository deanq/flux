package flux

import (
	"bytes"
	"errors"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	cases := []Frame{
		{FileIndex: 3, ChunkIndex: 7, Data: []byte("hello world")},
		{FileIndex: 0, ChunkIndex: 0, Data: nil}, // empty chunk
	}
	for _, f := range cases {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, f); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		if got.FileIndex != f.FileIndex || got.ChunkIndex != f.ChunkIndex {
			t.Errorf("header mismatch: got %+v want %+v", got, f)
		}
		if !bytes.Equal(got.Data, f.Data) {
			t.Errorf("data mismatch: got %q want %q", got.Data, f.Data)
		}
	}
}

func TestFrameCorruptCRC(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, Frame{FileIndex: 1, ChunkIndex: 2, Data: []byte("payload")}); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()
	b[len(b)-1] ^= 0xFF // flip a data byte; CRC no longer matches
	_, err := ReadFrame(bytes.NewReader(b))
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("want *ProtocolError, got %v", err)
	}
}

func TestFrameTruncated(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, Frame{FileIndex: 1, ChunkIndex: 2, Data: []byte("payload")}); err != nil {
		t.Fatal(err)
	}
	truncated := buf.Bytes()[:10] // cut mid-header/data
	_, err := ReadFrame(bytes.NewReader(truncated))
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("want *ProtocolError on truncation, got %v", err)
	}
}
