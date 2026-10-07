package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"

	"github.com/pion/turn/v4"
	"github.com/runpod/flux/pkg/runpodauth"
	"github.com/runpod/flux/pkg/signalserver"
)

// devValidator accepts any non-empty API key and maps every peer to one
// account, so a single operator can test locally without real credentials.
type devValidator struct{}

func (devValidator) Validate(_ context.Context, apiKey string) (string, error) {
	if apiKey == "" {
		return "", fmt.Errorf("empty API key")
	}
	return "dev-account", nil
}

func runSignal(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("signal", flag.ContinueOnError)
	addr := fs.String("addr", ":8080", "address for the signaling HTTP server")
	turnAddr := fs.String("turn-addr", "", "address for an embedded TURN server (e.g. :3478); empty disables it")
	graphqlURL := fs.String("graphql-url", envOr("RUNPOD_GRAPHQL_URL", runpodauth.DefaultEndpoint), "Runpod GraphQL endpoint for API-key validation")
	publicIP := fs.String("turn-public-ip", envOr("FLUX_TURN_PUBLIC_IP", ""), "public IP the TURN relay advertises (required with --turn-addr)")
	dev := fs.Bool("dev", false, "LOCAL TESTING ONLY: accept any API key and pair all peers in one account (no GraphQL validation)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var validator runpodauth.Validator = runpodauth.GraphQLValidator{Endpoint: *graphqlURL}
	if *dev {
		fmt.Fprintln(os.Stderr, "flux: WARNING: --dev accepts any API key (local testing only)")
		validator = devValidator{}
	}
	srv := signalserver.New(validator)
	httpSrv := &http.Server{Addr: *addr, Handler: srv.Handler()}

	if *turnAddr != "" {
		closeTURN, err := startTURN(*turnAddr, *publicIP)
		if err != nil {
			return err
		}
		defer closeTURN()
		fmt.Fprintf(os.Stderr, "flux: TURN relay on %s (public IP %s)\n", *turnAddr, *publicIP)
	}

	go func() {
		<-ctx.Done()
		httpSrv.Close()
	}()
	fmt.Fprintf(os.Stderr, "flux: signaling server on %s (GraphQL %s)\n", *addr, *graphqlURL)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// startTURN runs an embedded TURN relay authenticating a single static user
// taken from FLUX_TURN_USER / FLUX_TURN_PASSWORD (defaults flux/flux).
func startTURN(addr, publicIP string) (func(), error) {
	if publicIP == "" {
		return nil, fmt.Errorf("--turn-public-ip is required when --turn-addr is set")
	}
	relayIP := net.ParseIP(publicIP)
	if relayIP == nil {
		return nil, fmt.Errorf("--turn-public-ip %q is not a valid IP address", publicIP)
	}
	udp, err := net.ListenPacket("udp4", addr)
	if err != nil {
		return nil, fmt.Errorf("turn listen on %q: %w", addr, err)
	}

	realm := "flux"
	user := envOr("FLUX_TURN_USER", "flux")
	pass := envOr("FLUX_TURN_PASSWORD", "flux")
	key := turn.GenerateAuthKey(user, realm, pass)

	server, err := turn.NewServer(turn.ServerConfig{
		Realm: realm,
		AuthHandler: func(username, _ string, _ net.Addr) ([]byte, bool) {
			if strings.EqualFold(username, user) {
				return key, true
			}
			return nil, false
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn: udp,
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{
				RelayAddress: relayIP,
				Address:      "0.0.0.0",
			},
		}},
	})
	if err != nil {
		udp.Close()
		return nil, fmt.Errorf("turn server: %w", err)
	}
	return func() { server.Close(); udp.Close() }, nil
}
