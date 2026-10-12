package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/runpod/flux/pkg/relay"
	"github.com/runpod/flux/pkg/runpodauth"
)

func runRelay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("relay", flag.ContinueOnError)
	listen := fs.String("listen", ":8081", "address for the relay HTTP/WebSocket server")
	graphqlURL := fs.String("graphql-url", envOr("RUNPOD_GRAPHQL_URL", runpodauth.DefaultEndpoint), "Runpod GraphQL endpoint for API-key validation")
	dev := fs.Bool("dev", false, "LOCAL TESTING ONLY: accept any API key (no GraphQL validation)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var validator runpodauth.Validator = runpodauth.GraphQLValidator{Endpoint: *graphqlURL}
	if *dev {
		fmt.Fprintln(os.Stderr, "flux: WARNING: --dev accepts any API key (local testing only)")
		validator = devValidator{}
	}
	httpSrv := &http.Server{Addr: *listen, Handler: relay.New(validator).Handler()}

	go func() {
		<-ctx.Done()
		httpSrv.Close()
	}()
	fmt.Fprintf(os.Stderr, "flux: relay server on %s\n", *listen)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}
