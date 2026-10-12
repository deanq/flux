package connect

import (
	"bytes"
	"net"
	"testing"
	"time"
)

const batchTestDatagrams = 100

func newLoopbackUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	return pc
}

// roundTripBatch sends batchTestDatagrams distinct-size datagrams from a to b
// and asserts each arrives intact (boundaries preserved) and in order.
func roundTripBatch(t *testing.T, batch int) {
	t.Helper()
	a := newBatchConn(newLoopbackUDP(t), batch)
	b := newBatchConn(newLoopbackUDP(t), batch)
	defer a.Close()
	defer b.Close()

	payload := func(i int) []byte {
		return bytes.Repeat([]byte{byte(i)}, i+1)
	}
	for i := 0; i < batchTestDatagrams; i++ {
		if _, err := a.WriteTo(payload(i), b.LocalAddr()); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	b.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 2048)
	for i := 0; i < batchTestDatagrams; i++ {
		n, from, err := b.ReadFrom(buf)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if !bytes.Equal(buf[:n], payload(i)) {
			t.Fatalf("datagram %d: got len %d, want len %d (reordered or corrupted)", i, n, i+1)
		}
		if from.String() != a.LocalAddr().String() {
			t.Fatalf("datagram %d from %v, want %v", i, from, a.LocalAddr())
		}
	}
}

func TestBatchConnRoundTrip(t *testing.T) {
	roundTripBatch(t, 16)
}

func TestBatchConnFallbackRoundTrip(t *testing.T) {
	roundTripBatch(t, 1)
}

func TestBatchConnHonorsGSODisableIndependently(t *testing.T) {
	t.Setenv("QUIC_GO_DISABLE_GSO", "true")
	if !gsoDisabled() {
		t.Fatal("QUIC_GO_DISABLE_GSO=true must be observed even with batching active")
	}
	roundTripBatch(t, 16)

	t.Setenv("QUIC_GO_DISABLE_GSO", "")
	if gsoDisabled() {
		t.Fatal("unset QUIC_GO_DISABLE_GSO must not report disabled")
	}
}
