// Command flux is the CLI for the Flux P2P file transfer toolkit.
//
//	flux send <paths...> --code CODE     send files/folders to a peer
//	flux recv <dest>     --code CODE     receive into a directory (resumes)
//	flux signal          [--addr ...]    run the signaling (+ optional TURN) server
//	flux relay           --listen ADDR   run the WebSocket relay server
//
// The Runpod API key is read from the RUNPOD_API_KEY environment variable and
// is sent only to the signaling server.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "send":
		err = runSend(ctx, os.Args[2:])
	case "recv":
		err = runRecv(ctx, os.Args[2:])
	case "signal":
		err = runSignal(ctx, os.Args[2:])
	case "relay":
		err = runRelay(ctx, os.Args[2:])
	case "keygen":
		err = runKeygen(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "flux: unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "flux: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `flux — peer-to-peer file transfer

Usage:
  flux send <paths...> --code CODE [--signal URL] [--stun URL]... [--turn URL]...
  flux recv <dest>     --code CODE [--signal URL] [--stun URL]... [--turn URL]...
  flux keygen <cert.pem> <key.pem>
  flux send <paths...> --direct --peer HOST:PORT  --cert cert.pem --key key.pem
  flux recv <dest>     --direct --listen ADDR     --cert cert.pem --key key.pem
  flux signal [--addr ADDR] [--turn-addr ADDR] [--graphql-url URL]
  flux relay  [--listen ADDR] [--graphql-url URL] [--dev]

Transfer tuning (send/recv):
  --relay-url URL  relay WebSocket (env FLUX_RELAY_URL), tried before ICE
  --conns N        parallel QUIC connections (env FLUX_CONNS, default 4)
  --udp-buffer-bytes N, --max-streams-per-conn N

Environment:
  RUNPOD_API_KEY   API key presented to the signaling server (required for send/recv)
`)
}
