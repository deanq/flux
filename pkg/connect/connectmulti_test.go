package connect

import (
	"bytes"
	"context"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/flux"
	"github.com/runpod/flux/pkg/relay"
	"github.com/runpod/flux/pkg/signalproto"
)

// smallChunk makes a modest payload span many chunks, so striping has to
// distribute work across every connection.
const multiChunk = 16 << 10

func startRelayServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(relay.New(anyAccount{}).Handler())
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// freeConsecutiveBase finds a base host:port such that n consecutive UDP ports
// are all free, then releases them (mirrors freeUDPAddr in wansim_test.go but
// for a run of ports). Avoids hard-coding ports that another test or a prior
// run might still hold.
func freeConsecutiveBase(t *testing.T, n int) string {
	t.Helper()
	for attempt := 0; attempt < 50; attempt++ {
		c0, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		base := c0.LocalAddr().(*net.UDPAddr).Port
		held := []*net.UDPConn{c0}
		ok := true
		for i := 1; i < n; i++ {
			c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: base + i})
			if err != nil {
				ok = false
				break
			}
			held = append(held, c)
		}
		for _, c := range held {
			c.Close()
		}
		if ok {
			return net.JoinHostPort("127.0.0.1", strconv.Itoa(base))
		}
	}
	t.Fatalf("could not find %d consecutive free UDP ports", n)
	return ""
}

// assertAllCarriedData fails unless every conn sent at least minBytes, proving
// the transfer's striping kept all N connections live (a dropped or idle conn
// would fall below the threshold, which excludes handshake/control overhead).
func assertAllCarriedData(t *testing.T, conns []*quic.Conn, minBytes uint64) {
	t.Helper()
	for i, c := range conns {
		if got := c.ConnectionStats().BytesSent; got < minBytes {
			t.Errorf("conn %d sent only %d bytes (< %d): striping left a conn idle/dead", i, got, minBytes)
		}
	}
}

// driveTransfer runs a full flux transfer from cli → srv and asserts the file
// arrives byte-identical.
func driveTransfer(t *testing.T, ctx context.Context, cli, srv []*quic.Conn, content []byte) {
	t.Helper()
	srcRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcRoot, "blob.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()

	sSess := flux.NewSessionMulti(cli, flux.WithChunkSize(multiChunk))
	rSess := flux.NewSessionMulti(srv, flux.WithChunkSize(multiChunk))
	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, []string{"blob.bin"})
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	if sSess.Err() != nil || rSess.Err() != nil {
		t.Fatalf("transfer: send=%v recv=%v", sSess.Err(), rSess.Err())
	}
	got, _ := os.ReadFile(filepath.Join(dest, "blob.bin"))
	if !bytes.Equal(got, content) {
		t.Fatalf("content mismatch: got %d bytes want %d", len(got), len(content))
	}

	// Every sender conn must have carried real transfer data (one chunk's worth
	// at minimum), proving the stripe distributed across all N conns.
	assertAllCarriedData(t, cli, multiChunk)
}

func TestDirectMultiTransfers(t *testing.T) {
	const n = 3
	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := freeConsecutiveBase(t, n)
	srvCh := make(chan []*quic.Conn, 1)
	go func() {
		c, _ := ListenDirectMulti(ctx, base, cert, fp, n)
		srvCh <- c
	}()
	// No sleep: ListenDirectMulti binds all ports before accepting, and QUIC
	// Initials retransmit until the listener is up, so the dial self-synchronizes.
	cli, err := DialDirectMulti(ctx, base, cert, fp, n)
	if err != nil {
		t.Fatalf("dial multi: %v", err)
	}
	srv := <-srvCh
	if len(cli) != n || len(srv) != n {
		t.Fatalf("want %d conns each, got cli=%d srv=%d", n, len(cli), len(srv))
	}

	// ~1 MiB over 16 KiB chunks → ~64 chunks striped across the 3 conns.
	content := bytes.Repeat([]byte("direct-multi!"), 80000)
	driveTransfer(t, ctx, cli, srv, content)
}

// TestDialDirectAddrsExplicitNonConsecutive proves the explicit-list dial path:
// listeners on arbitrary (non-consecutive) ports, dialed by an explicit list.
func TestDialDirectAddrsExplicitNonConsecutive(t *testing.T) {
	const n = 3
	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	addrs := make([]string, n)
	lns := make([]*directListener, n)
	for i := range addrs {
		addrs[i] = freeUDPAddr(t)
		ln, lerr := listenDirectUDP(addrs[i], cert, fp)
		if lerr != nil {
			t.Fatalf("listen %s: %v", addrs[i], lerr)
		}
		lns[i] = ln
	}
	srv := make([]*quic.Conn, n)
	var wg sync.WaitGroup
	for i := range lns {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			srv[i], _ = lns[i].Accept(ctx)
		}(i)
	}
	cli, err := DialDirectAddrs(ctx, addrs, cert, fp)
	if err != nil {
		t.Fatalf("dial addrs: %v", err)
	}
	wg.Wait()
	for i, c := range srv {
		if c == nil {
			t.Fatalf("listener %d accepted nothing", i)
		}
		defer lns[i].Close()
	}
	driveTransfer(t, ctx, cli, srv, bytes.Repeat([]byte("explicit-list"), 80000))
}

func TestDialDirectAddrsEmpty(t *testing.T) {
	cert, fp, _ := GenerateSharedCert()
	if _, err := DialDirectAddrs(context.Background(), nil, cert, fp); err == nil {
		t.Fatal("want error for empty addr list")
	}
}

func TestConnectMultiCompletesOverRelayOnly(t *testing.T) {
	sigURL := startSignaling(t)
	relayURL := startRelayServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const n = 3
	// No STUN: the background direct probe can never validate a path, so the
	// whole transfer is forced onto the relay floor. This is the Runpod case.
	sndCfg := Config{SignalURL: sigURL, RelayURL: relayURL, APIKey: "k1", Code: "room", Role: signalproto.RoleSender, Conns: n}
	rcvCfg := Config{SignalURL: sigURL, RelayURL: relayURL, APIKey: "k2", Code: "room", Role: signalproto.RoleReceiver, Conns: n}

	type result struct {
		conns []*quic.Conn
		err   error
	}
	sndCh := make(chan result, 1)
	rcvCh := make(chan result, 1)
	go func() { c, err := ConnectMulti(ctx, sndCfg, n); sndCh <- result{c, err} }()
	go func() { c, err := ConnectMulti(ctx, rcvCfg, n); rcvCh <- result{c, err} }()
	snd := <-sndCh
	rcv := <-rcvCh
	if snd.err != nil || rcv.err != nil {
		t.Fatalf("ConnectMulti: sender=%v receiver=%v", snd.err, rcv.err)
	}
	if len(snd.conns) != n || len(rcv.conns) != n {
		t.Fatalf("want %d conns each, got sender=%d receiver=%d", n, len(snd.conns), len(rcv.conns))
	}
	defer func() {
		for _, c := range snd.conns {
			c.CloseWithError(0, "")
		}
		for _, c := range rcv.conns {
			c.CloseWithError(0, "")
		}
	}()

	// Modest payload, small chunks → many chunks striped over the relay-backed conns.
	content := bytes.Repeat([]byte("relay-floor!"), 40000) // ~480 KiB
	driveTransfer(t, ctx, snd.conns, rcv.conns, content)
}
