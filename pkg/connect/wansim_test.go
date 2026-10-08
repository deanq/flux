package connect

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/runpod/flux/pkg/flux"
)

// TestWANSim reproduces the Runpod cross-DC behavior locally: it runs a real
// flux transfer over QUIC through a UDP relay that injects one-way delay and
// packet loss, so we can see throughput vs RTT and behavior under loss without
// provisioning pods. Gated behind FLUX_WANSIM to keep it out of the normal suite.
//
//	FLUX_WANSIM=1 go test -run TestWANSim -v ./pkg/connect/
//	WAN_RTT_MS=100 WAN_LOSS=0.01 WAN_MIB=64 FLUX_WANSIM=1 go test -run TestWANSim -v ./pkg/connect/
func TestWANSim(t *testing.T) {
	if os.Getenv("FLUX_WANSIM") == "" {
		t.Skip("set FLUX_WANSIM=1 to run the WAN simulation")
	}
	rttMS := envInt("WAN_RTT_MS", 100)
	loss := envFloat("WAN_LOSS", 0.0)
	mib := envInt("WAN_MIB", 64)
	oneWay := time.Duration(rttMS/2) * time.Millisecond

	cert, fp, err := GenerateSharedCert()
	if err != nil {
		t.Fatal(err)
	}

	serverAddr := freeUDPAddr(t)
	relayAddr := startRelay(t, serverAddr, oneWay, loss)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	type res struct {
		conn *quic.Conn
		err  error
	}
	srvCh := make(chan res, 1)
	go func() { c, e := ListenDirect(ctx, serverAddr, cert, fp); srvCh <- res{c, e} }()
	time.Sleep(200 * time.Millisecond)

	cli, err := DialDirect(ctx, relayAddr, cert, fp) // dial via the lossy relay
	if err != nil {
		t.Fatalf("dial via relay: %v", err)
	}
	srv := <-srvCh
	if srv.err != nil {
		t.Fatalf("listen/accept: %v", srv.err)
	}
	defer cli.CloseWithError(0, "")
	defer srv.conn.CloseWithError(0, "")

	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("flux-wan-benchmark!"), mib*1024*1024/19+1)[:mib*1024*1024]
	if err := os.WriteFile(filepath.Join(srcRoot, "blob"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()

	sSess := flux.NewSession(cli)
	rSess := flux.NewSession(srv.conn)
	rprog, _ := rSess.Receive(ctx, dest)
	sprog, _ := sSess.Send(ctx, srcRoot, []string{"blob"})

	start := time.Now()
	go func() {
		for range sprog {
		}
	}()
	for range rprog {
	}
	elapsed := time.Since(start)

	sErr, rErr := sSess.Err(), rSess.Err()
	got, _ := os.ReadFile(filepath.Join(dest, "blob"))
	ok := bytes.Equal(got, content)
	mibps := float64(mib) / elapsed.Seconds()
	t.Logf("WANSIM rtt=%dms loss=%.3f size=%dMiB => %.1fs  %.1f MiB/s  ok=%v sErr=%v rErr=%v",
		rttMS, loss, mib, elapsed.Seconds(), mibps, ok, sErr, rErr)
	if sErr != nil || rErr != nil || !ok {
		t.Fatalf("transfer failed: sErr=%v rErr=%v ok=%v", sErr, rErr, ok)
	}
}

// startRelay runs a bidirectional UDP relay on an ephemeral port forwarding to
// upstream, injecting per-packet one-way delay and drop probability loss.
func startRelay(t *testing.T, upstream string, delay time.Duration, loss float64) string {
	t.Helper()
	up, err := net.ResolveUDPAddr("udp", upstream)
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	// Large socket buffers so the relay itself doesn't drop under load and
	// confound the measurement with spurious loss.
	_ = pc.SetReadBuffer(16 << 20)
	_ = pc.SetWriteBuffer(16 << 20)
	t.Cleanup(func() { pc.Close() })

	var mu sync.Mutex
	var client *net.UDPAddr
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	// One ordered, delayed queue per direction: a single goroutine drains each,
	// sleeping until each packet's release time, so packets keep their order
	// (concurrent per-packet timers would reorder and QUIC would read that as
	// loss — a measurement artifact, not transport behavior).
	type timed struct {
		at  time.Time
		pkt []byte
		dst *net.UDPAddr
	}
	mkQueue := func() chan timed {
		q := make(chan timed, 65536)
		go func() {
			for it := range q {
				if d := time.Until(it.at); d > 0 {
					time.Sleep(d)
				}
				pc.WriteToUDP(it.pkt, it.dst)
			}
		}()
		return q
	}
	toServer := mkQueue()
	toClient := mkQueue()

	go func() {
		buf := make([]byte, 2048)
		for {
			n, src, err := pc.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if rng.Float64() < loss {
				continue // drop
			}
			pkt := append([]byte(nil), buf[:n]...)
			rel := time.Now().Add(delay)
			if src.String() == up.String() { // from server → to client
				mu.Lock()
				dst := client
				mu.Unlock()
				if dst != nil {
					toClient <- timed{rel, pkt, dst}
				}
			} else { // from client → to server
				mu.Lock()
				client = src
				mu.Unlock()
				toServer <- timed{rel, pkt, up}
			}
		}
	}()
	return pc.LocalAddr().String()
}

func freeUDPAddr(t *testing.T) string {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	addr := c.LocalAddr().String()
	c.Close() // free it for ListenDirect to rebind
	return addr
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		var n int
		fmt.Sscanf(v, "%d", &n)
		return n
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		var f float64
		fmt.Sscanf(v, "%f", &f)
		return f
	}
	return def
}
