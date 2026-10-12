package connect

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/flux"
)

// testPipe is an in-process point-to-point PacketConn whose forwarding can be
// switched off, standing in for a relay or direct path.
type testPipe struct {
	in      chan []byte
	closed  chan struct{}
	forward func(p *testPipe, b []byte)
	dead    atomic.Bool  // when set, drops traffic in both directions
	rx      atomic.Int64 // datagrams delivered to the client side
}

func (p *testPipe) ReadFrom(b []byte) (int, net.Addr, error) {
	select {
	case d := <-p.in:
		p.rx.Add(1)
		return copy(b, d), nil, nil
	case <-p.closed:
		return 0, nil, net.ErrClosed
	}
}

func (p *testPipe) WriteTo(b []byte, _ net.Addr) (int, error) {
	if !p.dead.Load() {
		p.forward(p, append([]byte(nil), b...))
	}
	return len(b), nil
}

func (p *testPipe) Close() error {
	select {
	case <-p.closed:
	default:
		close(p.closed)
	}
	return nil
}
func (p *testPipe) LocalAddr() net.Addr              { return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)} }
func (p *testPipe) SetDeadline(time.Time) error      { return nil }
func (p *testPipe) SetReadDeadline(time.Time) error  { return nil }
func (p *testPipe) SetWriteDeadline(time.Time) error { return nil }

// newPipePair builds a "relay" and a "direct" pipe that both reach serverAddr
// through one shared hub socket, so the server sees a single stable peer.
// Replies return via whichever pipe carried the client's most recent datagram.
func newPipePair(t *testing.T, serverAddr string) (relay, direct *testPipe) {
	t.Helper()
	up, err := net.ResolveUDPAddr("udp", serverAddr)
	if err != nil {
		t.Fatal(err)
	}
	hub, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hub.Close() })

	var last atomic.Pointer[testPipe]
	forward := func(p *testPipe, b []byte) {
		last.Store(p)
		hub.WriteToUDP(b, up)
	}
	mk := func() *testPipe {
		return &testPipe{in: make(chan []byte, 1024), closed: make(chan struct{}), forward: forward}
	}
	relay, direct = mk(), mk()

	go func() {
		buf := make([]byte, switchReadBuf)
		for {
			n, _, err := hub.ReadFromUDP(buf)
			if err != nil {
				return
			}
			p := last.Load()
			if p == nil || p.dead.Load() {
				continue
			}
			select {
			case p.in <- append([]byte(nil), buf[:n]...):
			default: // full queue == network loss
			}
		}
	}()
	return relay, direct
}

// runSwitchTransfer runs a flux transfer with the client QUIC conn over sc and
// calls mid() once the transfer is in flight (after `after` datagrams arrived
// on `watch`). It fails the test unless the file arrives byte-identical.
func runSwitchTransfer(t *testing.T, sc *switchConn, serverAddr string, watch *testPipe, after int64, mid func()) {
	t.Helper()
	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	type res struct {
		conn *quic.Conn
		err  error
	}
	srvCh := make(chan res, 1)
	go func() { c, e := ListenDirect(ctx, serverAddr, cert, fp); srvCh <- res{c, e} }()

	tr := &quic.Transport{Conn: sc}
	defer tr.Close()
	virtual := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
	// Retry-free dial: the listener may not be bound yet, but QUIC Initial
	// retransmits until it is.
	cli, err := tr.Dial(ctx, virtual, clientTLS(cert, fp), quicConfig())
	if err != nil {
		t.Fatalf("dial over switchConn: %v", err)
	}
	srv := <-srvCh
	if srv.err != nil {
		t.Fatalf("listen/accept: %v", srv.err)
	}
	defer cli.CloseWithError(0, "")
	defer srv.conn.CloseWithError(0, "")

	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("switchconn!"), 1<<20) // ~11 MiB keeps it in flight
	if err := os.WriteFile(filepath.Join(srcRoot, "f.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	sSess := flux.NewSession(cli)
	rSess := flux.NewSession(srv.conn)
	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, []string{"f.bin"})

	midDone := make(chan struct{})
	go func() {
		defer close(midDone)
		for watch.rx.Load() < after {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
		mid()
	}()
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	<-midDone
	if sSess.Err() != nil || rSess.Err() != nil {
		t.Fatalf("transfer: send=%v recv=%v", sSess.Err(), rSess.Err())
	}
	got, _ := os.ReadFile(filepath.Join(dest, "f.bin"))
	if !bytes.Equal(got, content) {
		t.Fatal("content mismatch after path switch")
	}
}

func TestSwitchConnSurvivesPromote(t *testing.T) {
	serverAddr := freeUDPAddr(t)
	relay, direct := newPipePair(t, serverAddr)
	sc := newSwitchConn(relay, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1})
	defer sc.Close()
	sc.addDirect(direct)

	var promoted atomic.Bool
	runSwitchTransfer(t, sc, serverAddr, relay, 50, func() {
		sc.promote()
		promoted.Store(true)
	})
	if !promoted.Load() || !sc.onDirect() {
		t.Fatal("expected promote mid-transfer and active path to be direct")
	}
	if direct.rx.Load() == 0 {
		t.Error("no datagrams arrived over the direct path after promote")
	}
}

func TestSwitchConnRevertsOnDirectSilence(t *testing.T) {
	serverAddr := freeUDPAddr(t)
	relay, direct := newPipePair(t, serverAddr)
	sc := newSwitchConn(relay, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1})
	defer sc.Close()

	// Fake clock: silence is a function of the test, not wall time.
	var offset atomic.Int64
	base := time.Now()
	sc.now = func() time.Time { return base.Add(time.Duration(offset.Load())) }
	sc.addDirect(direct)

	const window = 5 * time.Second
	var reverted atomic.Bool
	// Promote early, then once traffic has flowed over direct, kill it.
	sc.promote()
	runSwitchTransfer(t, sc, serverAddr, direct, 50, func() {
		if sc.revertOnSilence(window) {
			t.Error("reverted while direct path was still fresh")
		}
		direct.dead.Store(true)
		offset.Add(int64(2 * window))
		reverted.Store(sc.revertOnSilence(window))
	})
	if !reverted.Load() || sc.onDirect() {
		t.Fatal("expected revert to relay after direct silence")
	}
	if relay.rx.Load() == 0 {
		t.Error("no datagrams arrived over relay after revert")
	}
}
