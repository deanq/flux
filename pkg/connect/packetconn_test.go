package connect

import (
	"net"
	"testing"
	"time"
)

func TestPacketConnRoundTrip(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9}
	pc := newPacketConn(a, remote)

	go func() { b.Write([]byte("ping")) }()
	buf := make([]byte, 16)
	n, addr, err := pc.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if string(buf[:n]) != "ping" {
		t.Errorf("read %q want ping", buf[:n])
	}
	if addr != remote {
		t.Errorf("addr=%v want %v", addr, remote)
	}

	done := make(chan []byte, 1)
	go func() {
		rb := make([]byte, 16)
		n, _ := b.Read(rb)
		done <- rb[:n]
	}()
	if _, err := pc.WriteTo([]byte("pong"), remote); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	select {
	case got := <-done:
		if string(got) != "pong" {
			t.Errorf("peer read %q want pong", got)
		}
	case <-time.After(time.Second):
		t.Fatal("WriteTo did not reach peer")
	}
}
