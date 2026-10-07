package connect

import "net"

// packetConn adapts a point-to-point net.Conn (such as a pion *ice.Conn) into a
// net.PacketConn with a single fixed remote address, so quic-go can run over it.
type packetConn struct {
	net.Conn
	remote net.Addr
}

func newPacketConn(c net.Conn, remote net.Addr) *packetConn {
	return &packetConn{Conn: c, remote: remote}
}

// ReadFrom reads a datagram; the source is always the fixed remote peer.
func (p *packetConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, err := p.Conn.Read(b)
	return n, p.remote, err
}

// WriteTo writes a datagram to the peer; the address argument is ignored because
// the underlying connection is already point-to-point.
func (p *packetConn) WriteTo(b []byte, _ net.Addr) (int, error) {
	return p.Conn.Write(b)
}
