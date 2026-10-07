package signalproto

import "testing"

func TestRoundTrip(t *testing.T) {
	cases := []any{
		Hello{Code: "abc", Role: RoleSender, Fingerprint: "ff00"},
		Paired{Fingerprint: "aa11"},
		Candidate{SDP: "candidate:1 1 udp ..."},
		Ready{},
		Error{Reason: "nope"},
	}
	for _, msg := range cases {
		data, err := Encode(msg)
		if err != nil {
			t.Fatalf("encode %T: %v", msg, err)
		}
		got, err := Decode(data)
		if err != nil {
			t.Fatalf("decode %T: %v", msg, err)
		}
		switch m := got.(type) {
		case Hello:
			if m.Code != "abc" || m.Role != RoleSender || m.Fingerprint != "ff00" {
				t.Errorf("hello mismatch: %+v", m)
			}
		case Paired:
			if m.Fingerprint != "aa11" {
				t.Errorf("paired mismatch: %+v", m)
			}
		case Candidate:
			if m.SDP == "" {
				t.Errorf("candidate empty")
			}
		case Ready, Error:
			// ok
		default:
			t.Errorf("unexpected type %T", m)
		}
	}
}

func TestDecodeUnknownType(t *testing.T) {
	_, err := Decode([]byte(`{"type":"bogus","payload":{}}`))
	if err == nil {
		t.Fatal("expected error for unknown type")
	}
}
