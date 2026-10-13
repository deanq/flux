package main

import (
	"context"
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
	if tf.conns != 0 || tf.relayURL != "" || tf.udpBufferBytes != 8<<20 || tf.maxStreams != 0 {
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
	tf := parseTF(t, "--udp-buffer-bytes", "1048576", "--max-streams-per-conn", "8", "--direct")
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

func TestEffectiveConns(t *testing.T) {
	t.Setenv("FLUX_CONNS", "")
	cases := []struct {
		args []string
		want int
	}{
		{nil, 4},
		{[]string{"--direct"}, 1},
		{[]string{"--conns", "6"}, 6},
		{[]string{"--direct", "--conns", "3"}, 3},
		{[]string{"--conns", "-2"}, 4},
	}
	for _, c := range cases {
		if got := parseTF(t, c.args...).effectiveConns(); got != c.want {
			t.Errorf("%v: got %d want %d", c.args, got, c.want)
		}
	}
	t.Setenv("FLUX_CONNS", "5")
	if got := parseTF(t, "--direct").effectiveConns(); got != 5 {
		t.Errorf("env explicit: got %d want 5", got)
	}
	t.Setenv("FLUX_CONNS", "abc")
	if got := parseTF(t).effectiveConns(); got != 4 {
		t.Errorf("bad env: got %d want 4", got)
	}
}

func TestNonRelayDefaultIsSingleConn(t *testing.T) {
	t.Setenv("FLUX_CONNS", "")
	if n := parseTF(t, "--code", "x").signalingConns(); n != 1 {
		t.Fatalf("conns=%d, want 1", n)
	}
}

func TestUDPBufferAppliedBothRoles(t *testing.T) {
	for _, role := range []string{"sender", "receiver"} {
		t.Setenv("FLUX_UDP_BUFFER_BYTES", "")
		tf := parseTF(t, "--direct", "--udp-buffer-bytes", "123456")
		// Both fail early (no cert) but must set the env first.
		if role == "sender" {
			tf.senderConn(context.Background())
		} else {
			tf.receiverConn(context.Background())
		}
		if got := os.Getenv("FLUX_UDP_BUFFER_BYTES"); got != "123456" {
			t.Errorf("%s: FLUX_UDP_BUFFER_BYTES=%q", role, got)
		}
	}
}

func TestSplitPeers(t *testing.T) {
	got, err := splitPeers("1.2.3.4:10, 1.2.3.4:55 ,1.2.3.4:7")
	if err != nil || len(got) != 3 || got[0] != "1.2.3.4:10" || got[1] != "1.2.3.4:55" || got[2] != "1.2.3.4:7" {
		t.Fatalf("got %v, %v (order must be preserved, not sorted)", got, err)
	}
	if _, err := splitPeers(" , "); err == nil {
		t.Fatal("want error for empty list")
	}
}

func TestDirectRoleByPeerPresence(t *testing.T) {
	// Connection role (dial vs listen) is decided by --peer presence, not by
	// send/recv, so a NAT'd client can dial to receive and a pod can listen to send.
	if r := parseTF(t, "--direct", "--peer", "1.2.3.4:7000").directRole(); r != roleDial {
		t.Errorf("--peer set: got %v, want roleDial", r)
	}
	if r := parseTF(t, "--direct").directRole(); r != roleListen {
		t.Errorf("no --peer: got %v, want roleListen", r)
	}
}

func TestMaxStreamsPerConnScalesByConns(t *testing.T) {
	t.Setenv("FLUX_CONNS", "")
	cases := []struct {
		name string
		args []string
		want int
	}{
		{"unset", []string{"--direct"}, 0},
		{"explicit conns", []string{"--direct", "--max-streams-per-conn", "4", "--conns", "3"}, 12},
		{"direct default 1 conn", []string{"--direct", "--max-streams-per-conn", "4"}, 4},
		{"relay default 4 conns", []string{"--relay-url", "wss://r/relay", "--max-streams-per-conn", "2"}, 8},
	}
	for _, c := range cases {
		if got := parseTF(t, c.args...).totalStreams(); got != c.want {
			t.Errorf("%s: totalStreams=%d, want %d", c.name, got, c.want)
		}
	}
}
