package main

import (
	"flag"
	"os"
	"testing"

	"github.com/runpod/flux/pkg/signalproto"
)

func parseTF(t *testing.T, args ...string) *transferFlags {
	t.Helper()
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	tf := bindTransferFlags(fs)
	if err := fs.Parse(reorderArgs(args)); err != nil {
		t.Fatalf("parse: %v", err)
	}
	return tf
}

func TestTransferFlagsConns(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "k")
	tf := parseTF(t, "--relay-url", "wss://r/relay", "--conns", "6", "--code", "x")
	if tf.conns != 6 {
		t.Fatalf("conns=%d", tf.conns)
	}
	if tf.relayURL != "wss://r/relay" {
		t.Fatalf("relayURL=%q", tf.relayURL)
	}
	cfg, err := tf.config(signalproto.RoleSender)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Conns != 6 || cfg.RelayURL != "wss://r/relay" {
		t.Fatalf("cfg Conns=%d RelayURL=%q", cfg.Conns, cfg.RelayURL)
	}
}

func TestTransferFlagsDefaultsAndEnv(t *testing.T) {
	t.Setenv("FLUX_CONNS", "")
	t.Setenv("FLUX_RELAY_URL", "")
	tf := parseTF(t)
	if tf.conns != 4 || tf.relayURL != "" || tf.udpBufferBytes != 8<<20 || tf.maxStreams != 0 {
		t.Fatalf("defaults: %+v", tf)
	}
	t.Setenv("FLUX_CONNS", "3")
	t.Setenv("FLUX_RELAY_URL", "wss://env/relay")
	tf = parseTF(t)
	if tf.conns != 3 || tf.relayURL != "wss://env/relay" {
		t.Fatalf("env: conns=%d relayURL=%q", tf.conns, tf.relayURL)
	}
}

func TestTransferFlagsUDPBufferAndStreams(t *testing.T) {
	t.Setenv("FLUX_UDP_BUFFER_BYTES", "") // restored on cleanup
	tf := parseTF(t, "--udp-buffer-bytes", "1048576", "--max-streams-per-conn", "8")
	if tf.udpBufferBytes != 1048576 || tf.maxStreams != 8 {
		t.Fatalf("udp=%d streams=%d", tf.udpBufferBytes, tf.maxStreams)
	}
	if got := len(tf.sessionOptions()); got != 1 {
		t.Fatalf("options=%d, want 1 (WithStreams)", got)
	}
	if got := len(parseTF(t).sessionOptions()); got != 0 {
		t.Fatalf("default options=%d, want 0", got)
	}
	tf.applyUDPBuffer()
	if got := os.Getenv("FLUX_UDP_BUFFER_BYTES"); got != "1048576" {
		t.Fatalf("FLUX_UDP_BUFFER_BYTES=%q", got)
	}
}

func TestSignalingConnsNeedsRelay(t *testing.T) {
	if n := parseTF(t, "--conns", "6").signalingConns(); n != 1 {
		t.Fatalf("no relay: conns=%d, want 1", n)
	}
	if n := parseTF(t, "--conns", "6", "--relay-url", "wss://r").signalingConns(); n != 6 {
		t.Fatalf("relay: conns=%d, want 6", n)
	}
}
