package signalserver

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/runpod/flux/pkg/signalproto"
)

type fakeValidator struct{ ids map[string]string }

func (f fakeValidator) Validate(_ context.Context, key string) (string, error) {
	if id, ok := f.ids[key]; ok {
		return id, nil
	}
	return "", errors.New("bad key")
}

func startServer(t *testing.T, ids map[string]string) string {
	t.Helper()
	srv := httptest.NewServer(New(fakeValidator{ids: ids}).Handler())
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func dial(t *testing.T, url, key string) *websocket.Conn {
	t.Helper()
	// Use background contexts throughout: coder/websocket closes the connection
	// when a context passed to Dial/Read/Write is canceled, so per-op timeouts
	// would tear down the healthy conn. Timeouts are enforced out-of-band.
	c, _, err := websocket.Dial(context.Background(), url, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + key}},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close(websocket.StatusNormalClosure, "") })
	return c
}

func sendMsg(t *testing.T, c *websocket.Conn, msg any) {
	t.Helper()
	b, err := signalproto.Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Write(context.Background(), websocket.MessageText, b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func recvMsg(t *testing.T, c *websocket.Conn, timeout time.Duration) (any, error) {
	t.Helper()
	type res struct {
		msg any
		err error
	}
	ch := make(chan res, 1)
	go func() {
		_, b, err := c.Read(context.Background())
		if err != nil {
			ch <- res{nil, err}
			return
		}
		m, derr := signalproto.Decode(b)
		ch <- res{m, derr}
	}()
	select {
	case r := <-ch:
		return r.msg, r.err
	case <-time.After(timeout):
		return nil, context.DeadlineExceeded
	}
}

func TestPairsSameAccountAndRelaysCandidate(t *testing.T) {
	url := startServer(t, map[string]string{"k1": "acct", "k2": "acct"})
	snd := dial(t, url, "k1")
	rcv := dial(t, url, "k2")
	sendMsg(t, snd, signalproto.Hello{Code: "room", Role: signalproto.RoleSender, Fingerprint: "FP-SND"})
	sendMsg(t, rcv, signalproto.Hello{Code: "room", Role: signalproto.RoleReceiver, Fingerprint: "FP-RCV"})

	ms, err := recvMsg(t, snd, 3*time.Second)
	if err != nil {
		t.Fatalf("sender recv: %v", err)
	}
	if p, ok := ms.(signalproto.Paired); !ok || p.Fingerprint != "FP-RCV" {
		t.Fatalf("sender expected Paired{FP-RCV}, got %#v", ms)
	}
	mr, err := recvMsg(t, rcv, 3*time.Second)
	if err != nil {
		t.Fatalf("receiver recv: %v", err)
	}
	if p, ok := mr.(signalproto.Paired); !ok || p.Fingerprint != "FP-SND" {
		t.Fatalf("receiver expected Paired{FP-SND}, got %#v", mr)
	}

	// Relay a candidate sender→receiver.
	sendMsg(t, snd, signalproto.Candidate{SDP: "cand-A"})
	got, err := recvMsg(t, rcv, 3*time.Second)
	if err != nil {
		t.Fatalf("receiver candidate recv: %v", err)
	}
	if c, ok := got.(signalproto.Candidate); !ok || c.SDP != "cand-A" {
		t.Fatalf("expected relayed candidate cand-A, got %#v", got)
	}
}

func TestDifferentAccountsDoNotPair(t *testing.T) {
	url := startServer(t, map[string]string{"k1": "acctA", "k2": "acctB"})
	snd := dial(t, url, "k1")
	rcv := dial(t, url, "k2")
	sendMsg(t, snd, signalproto.Hello{Code: "room", Role: signalproto.RoleSender, Fingerprint: "A"})
	sendMsg(t, rcv, signalproto.Hello{Code: "room", Role: signalproto.RoleReceiver, Fingerprint: "B"})
	if _, err := recvMsg(t, snd, 400*time.Millisecond); err == nil {
		t.Fatal("peers in different accounts must not pair")
	}
}

func TestDuplicateRoleRejected(t *testing.T) {
	url := startServer(t, map[string]string{"k": "acct"})
	s1 := dial(t, url, "k")
	s2 := dial(t, url, "k")
	sendMsg(t, s1, signalproto.Hello{Code: "room", Role: signalproto.RoleSender, Fingerprint: "1"})
	sendMsg(t, s2, signalproto.Hello{Code: "room", Role: signalproto.RoleSender, Fingerprint: "2"})
	// Whichever handler joins second is rejected; the ordering is not
	// deterministic, so assert that exactly one of the two gets an Error.
	errors := 0
	for _, c := range []*websocket.Conn{s1, s2} {
		got, err := recvMsg(t, c, time.Second)
		if err != nil {
			continue // accepted peer: no message, times out
		}
		if _, ok := got.(signalproto.Error); ok {
			errors++
		}
	}
	if errors != 1 {
		t.Fatalf("expected exactly one duplicate-role rejection, got %d", errors)
	}
}

func TestCandidateDoesNotCrossRooms(t *testing.T) {
	url := startServer(t, map[string]string{"k": "acct"})
	// Room 1 fully paired.
	a1 := dial(t, url, "k")
	a2 := dial(t, url, "k")
	sendMsg(t, a1, signalproto.Hello{Code: "r1", Role: signalproto.RoleSender, Fingerprint: "a1"})
	sendMsg(t, a2, signalproto.Hello{Code: "r1", Role: signalproto.RoleReceiver, Fingerprint: "a2"})
	recvMsg(t, a1, 3*time.Second)
	recvMsg(t, a2, 3*time.Second)
	// Room 2 receiver waiting.
	b2 := dial(t, url, "k")
	sendMsg(t, b2, signalproto.Hello{Code: "r2", Role: signalproto.RoleReceiver, Fingerprint: "b2"})

	sendMsg(t, a1, signalproto.Candidate{SDP: "secret"})
	if _, err := recvMsg(t, b2, 400*time.Millisecond); err == nil {
		t.Fatal("candidate leaked across rooms")
	}
}
