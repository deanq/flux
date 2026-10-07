// Package flux is the transport core of the Flux P2P file transfer toolkit.
//
// It transfers files and folders over an already-established QUIC connection
// using multiple parallel streams, with resumable transfers and end-to-end
// integrity verification. It owns no rendezvous, NAT traversal, or
// authentication; callers inject an established *quic.Conn via NewSession.
package flux

// Version is the Flux library version.
const Version = "0.1.0"

// ProtocolVersion is the wire protocol version carried on control and data
// messages. Bump when the wire format changes incompatibly.
const ProtocolVersion uint8 = 1
