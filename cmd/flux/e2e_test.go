package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestE2ELocalSubprocess builds the flux binary and runs signal + recv + send
// as separate processes over loopback, transferring a real file end-to-end.
func TestE2ELocalSubprocess(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping subprocess E2E in -short mode")
	}

	// Mock Runpod GraphQL: every key resolves to the same account.
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":{"myself":{"id":"acct"}}}`)
	}))
	defer gql.Close()

	bin := filepath.Join(t.TempDir(), "flux")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build flux: %v", err)
	}

	port := freePort(t)
	signalAddr := fmt.Sprintf("127.0.0.1:%d", port)
	signalURL := fmt.Sprintf("ws://%s/ws", signalAddr)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	sig := exec.CommandContext(ctx, bin, "signal", "--addr", signalAddr, "--graphql-url", gql.URL)
	sig.Stderr = os.Stderr
	if err := sig.Start(); err != nil {
		t.Fatalf("start signal: %v", err)
	}
	defer sig.Process.Kill()
	waitForTCP(t, signalAddr)

	// Prepare a source file and destination dir.
	srcRoot := t.TempDir()
	content := bytes.Repeat([]byte("end-to-end!"), 5000) // ~55 KB
	srcFile := filepath.Join(srcRoot, "payload.bin")
	if err := os.WriteFile(srcFile, content, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()

	env := append(os.Environ(), "RUNPOD_API_KEY=test-key")

	recv := exec.CommandContext(ctx, bin, "recv", dest, "--code", "e2e", "--signal", signalURL)
	recv.Env = env
	recv.Stderr = os.Stderr
	if err := recv.Start(); err != nil {
		t.Fatalf("start recv: %v", err)
	}
	time.Sleep(300 * time.Millisecond) // let the receiver reach the signaling server first

	send := exec.CommandContext(ctx, bin, "send", srcFile, "--code", "e2e", "--signal", signalURL)
	send.Env = env
	send.Stderr = os.Stderr
	if err := send.Run(); err != nil {
		t.Fatalf("send failed: %v", err)
	}
	if err := recv.Wait(); err != nil {
		t.Fatalf("recv failed: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dest, "payload.bin"))
	if err != nil {
		t.Fatalf("read transferred file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("transferred content mismatch: got %d bytes want %d", len(got), len(content))
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func waitForTCP(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			c.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("signaling server never came up on %s", addr)
}
