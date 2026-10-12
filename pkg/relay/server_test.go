package relay

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/runpod/flux/pkg/signalproto"
)

type fakeValidator struct{ ids map[string]string }

func (f fakeValidator) Validate(_ context.Context, key string) (string, error) {
	if id, ok := f.ids[key]; ok {
		return id, nil
	}
	return "", errors.New("bad key")
}

func startRelay(t *testing.T, ids map[string]string) string {
	t.Helper()
	srv := httptest.NewServer(New(fakeValidator{ids: ids}).Handler())
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestRelayForwardsBetweenPairedPeers(t *testing.T) {
	url := startRelay(t, map[string]string{"k1": "acct", "k2": "acct"})
	a, err := Dial(context.Background(), url, "k1", "room", signalproto.RoleSender)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Dial(context.Background(), url, "k2", "room", signalproto.RoleReceiver)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()

	pa := a.Path(7)
	pb := b.Path(7)
	if _, err := pa.WriteTo([]byte("hello-floor"), nil); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 64)
	pb.SetReadDeadline(time.Now().Add(3 * time.Second))
	n, _, err := pb.ReadFrom(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf[:n]) != "hello-floor" {
		t.Fatalf("got %q", buf[:n])
	}
}

func TestRelayDropsWhenPartnerAbsent(t *testing.T) {
	url := startRelay(t, map[string]string{"k": "acct"})
	a, err := Dial(context.Background(), url, "k", "lonely", signalproto.RoleSender)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	done := make(chan error, 1)
	go func() { _, e := a.Path(1).WriteTo([]byte("x"), nil); done <- e }()
	select {
	case e := <-done:
		if e != nil {
			t.Fatalf("write to absent partner should not error: %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WriteTo blocked with no partner")
	}
}

func TestRelayDoesNotCrossRooms(t *testing.T) {
	url := startRelay(t, map[string]string{"k1": "acct", "k2": "acct", "k3": "acct", "k4": "acct"})
	dial := func(key, code string, role signalproto.Role) *Client {
		t.Helper()
		c, err := Dial(context.Background(), url, key, code, role)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	r1s := dial("k1", "r1", signalproto.RoleSender)
	r1r := dial("k2", "r1", signalproto.RoleReceiver)
	r2s := dial("k3", "r2", signalproto.RoleSender)
	r2r := dial("k4", "r2", signalproto.RoleReceiver)
	_ = r2s

	if _, err := r1s.Path(3).WriteTo([]byte("room1-only"), nil); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 64)
	p2 := r2r.Path(3)
	p2.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	if n, _, err := p2.ReadFrom(buf); err == nil {
		t.Fatalf("room 2 peer received cross-room frame %q", buf[:n])
	}

	p1 := r1r.Path(3)
	p1.SetReadDeadline(time.Now().Add(3 * time.Second))
	n, _, err := p1.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "room1-only" {
		t.Fatalf("room 1 peer: n=%d err=%v", n, err)
	}
}

func TestRelayClientAuthFailure(t *testing.T) {
	url := startRelay(t, map[string]string{"good": "acct"})
	if _, err := Dial(context.Background(), url, "bad-key", "room", signalproto.RoleSender); err == nil {
		t.Fatal("Dial with an invalid API key must return an actionable error, not a usable client")
	}
}

func TestRelayDoesNotPairAcrossAccounts(t *testing.T) {
	url := startRelay(t, map[string]string{"k1": "acctA", "k2": "acctB"})
	a, err := Dial(context.Background(), url, "k1", "same-code", signalproto.RoleSender)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Dial(context.Background(), url, "k2", "same-code", signalproto.RoleReceiver)
	if err != nil {
		t.Fatalf("different account should get its own room, not an error: %v", err)
	}
	defer b.Close()

	if _, err := a.Path(1).WriteTo([]byte("secret"), nil); err != nil {
		t.Fatal(err)
	}
	pb := b.Path(1)
	pb.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	buf := make([]byte, 64)
	if n, _, err := pb.ReadFrom(buf); err == nil {
		t.Fatalf("cross-account peer received %q", buf[:n])
	}
}

func TestRelayRoleAlreadyTaken(t *testing.T) {
	url := startRelay(t, map[string]string{"k1": "acct", "k2": "acct"})
	a, err := Dial(context.Background(), url, "k1", "room", signalproto.RoleSender)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if b, err := Dial(context.Background(), url, "k2", "room", signalproto.RoleSender); err == nil {
		b.Close()
		t.Fatal("second sender in the same room must be rejected")
	}
}
