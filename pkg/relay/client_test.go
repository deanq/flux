package relay

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/runpod/flux/pkg/signalproto"
)

func TestPathReadDeadlineAndClose(t *testing.T) {
	url := startRelay(t, map[string]string{"k": "acct"})
	c, err := Dial(context.Background(), url, "k", "room", signalproto.RoleSender)
	if err != nil {
		t.Fatal(err)
	}
	p := c.Path(1)
	p.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, _, err = p.ReadFrom(make([]byte, 8))
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("want timeout error, got %v", err)
	}

	p.SetReadDeadline(time.Time{})
	errc := make(chan error, 1)
	go func() { _, _, e := p.ReadFrom(make([]byte, 8)); errc <- e }()
	time.Sleep(50 * time.Millisecond)
	c.Close()
	select {
	case e := <-errc:
		if e == nil {
			t.Fatal("read after Close must error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ReadFrom not unblocked by Close")
	}
}
