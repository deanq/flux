package main

import (
	"fmt"
	"os"

	"github.com/runpod/flux/pkg/connect"
)

// runKeygen writes a shared self-signed cert/key PEM pair for --direct mode.
// Both peers use the same pair, pinning each other to its fingerprint.
func runKeygen(args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: flux keygen <cert.pem> <key.pem>")
	}
	fp, err := connect.WriteSharedCertPEM(args[0], args[1])
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "flux: wrote shared cert %s / key %s (fingerprint %s)\n", args[0], args[1], fp)
	return nil
}
