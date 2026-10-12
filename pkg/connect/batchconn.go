package connect

import (
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/ipv4"
)

const (
	// defaultUDPBatch is the receive batch size used when FLUX_UDP_BATCH is unset.
	defaultUDPBatch = 8
	// batchBufSize bounds a single datagram; large enough for jumbo frames.
	batchBufSize = 9216
)

// udpBatchSize reads FLUX_UDP_BATCH (<=1 disables batching).
func udpBatchSize() int {
	v := os.Getenv("FLUX_UDP_BATCH")
	if v == "" {
		return defaultUDPBatch
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return defaultUDPBatch
	}
	return n
}

// gsoDisabled reports whether QUIC_GO_DISABLE_GSO asks quic-go to avoid UDP
// GSO. It is read-only and independent of batching: batching never changes it.
func gsoDisabled() bool {
	b, err := strconv.ParseBool(os.Getenv("QUIC_GO_DISABLE_GSO"))
	return err == nil && b
}

// batchConn is a net.PacketConn that receives up to a batch of datagrams per
// syscall (recvmmsg on Linux) and hands them out one ReadFrom at a time.
//
// Writes go out immediately (one datagram per call): a PacketConn has no flush
// point, so deferring writes would add unbounded latency to QUIC's ACK/PTO
// timers. On platforms where x/net cannot batch (everything but Linux) the
// ring has a single slot, which is still correct.
//
// It deliberately does not expose ReadMsgUDP/SyscallConn, so quic-go treats it
// as a generic PacketConn and routes all I/O through ReadFrom/WriteTo.
type batchConn struct {
	udp *net.UDPConn
	// pc is nil when batching is off; ReadFrom/WriteTo then use udp directly.
	pc *ipv4.PacketConn

	rmu   sync.Mutex // guards ring state; serializes readers
	msgs  []ipv4.Message
	ready []ipv4.Message // unread slice of msgs from the last ReadBatch

	wmu  sync.Mutex // guards wmsg
	wmsg []ipv4.Message
}

// newBatchConn wraps pc. batch<=1 returns a transparent pass-through to pc.
func newBatchConn(pc *net.UDPConn, batch int) net.PacketConn {
	if batch <= 1 {
		return pc
	}
	if !isIPv4Socket(pc) {
		// ipv4.PacketConn cannot address IPv4 peers over a dual-stack/IPv6 socket.
		return pc
	}
	if runtime.GOOS != "linux" {
		batch = 1 // x/net only batches on Linux; keep a one-slot ring.
	}
	bc := &batchConn{
		udp:  pc,
		pc:   ipv4.NewPacketConn(pc),
		msgs: make([]ipv4.Message, batch),
		wmsg: make([]ipv4.Message, 1),
	}
	for i := range bc.msgs {
		bc.msgs[i].Buffers = [][]byte{make([]byte, batchBufSize)}
	}
	bc.wmsg[0].Buffers = make([][]byte, 1)
	return bc
}

func isIPv4Socket(pc *net.UDPConn) bool {
	la, ok := pc.LocalAddr().(*net.UDPAddr)
	return ok && la.IP.To4() != nil
}

func (c *batchConn) ReadFrom(p []byte) (int, net.Addr, error) {
	c.rmu.Lock()
	defer c.rmu.Unlock()
	if len(c.ready) == 0 {
		// Refill the ring; ReadBatch sets only N/Addr, so buffers are reused as-is.
		n, err := c.pc.ReadBatch(c.msgs, 0)
		if err != nil {
			return 0, nil, err
		}
		c.ready = c.msgs[:n]
	}
	m := c.ready[0]
	c.ready = c.ready[1:]
	n := copy(p, m.Buffers[0][:m.N])
	return n, m.Addr, nil
}

func (c *batchConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.wmsg[0].Buffers[0] = p
	c.wmsg[0].Addr = addr
	_, err := c.pc.WriteBatch(c.wmsg, 0)
	c.wmsg[0].Buffers[0] = nil
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *batchConn) Close() error                       { return c.udp.Close() }
func (c *batchConn) LocalAddr() net.Addr                { return c.udp.LocalAddr() }
func (c *batchConn) SetDeadline(t time.Time) error      { return c.udp.SetDeadline(t) }
func (c *batchConn) SetReadDeadline(t time.Time) error  { return c.udp.SetReadDeadline(t) }
func (c *batchConn) SetWriteDeadline(t time.Time) error { return c.udp.SetWriteDeadline(t) }
func (c *batchConn) SetReadBuffer(n int) error          { return c.udp.SetReadBuffer(n) }
func (c *batchConn) SetWriteBuffer(n int) error         { return c.udp.SetWriteBuffer(n) }

// SyscallConn lets quic-go inspect/size socket buffers. It does not make the
// conn OOB-capable (no ReadMsgUDP/WriteMsgUDP), so I/O still uses ReadFrom/WriteTo.
func (c *batchConn) SyscallConn() (syscall.RawConn, error) { return c.udp.SyscallConn() }
