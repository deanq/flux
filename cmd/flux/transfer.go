package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/runpod/flux/pkg/connect"
	"github.com/runpod/flux/pkg/flux"
	"github.com/runpod/flux/pkg/signalproto"
)

// stringSlice collects a repeatable string flag.
type stringSlice []string

func (s *stringSlice) String() string     { return strings.Join(*s, ",") }
func (s *stringSlice) Set(v string) error { *s = append(*s, v); return nil }

type transferFlags struct {
	code      string
	signalURL string
	stun      stringSlice
	turn      stringSlice
}

func bindTransferFlags(fs *flag.FlagSet) *transferFlags {
	tf := &transferFlags{}
	fs.StringVar(&tf.code, "code", "", "transfer code shared by both peers (required)")
	fs.StringVar(&tf.signalURL, "signal", envOr("FLUX_SIGNAL_URL", "ws://localhost:8080/ws"), "signaling server URL")
	fs.Var(&tf.stun, "stun", "STUN server URL (repeatable)")
	fs.Var(&tf.turn, "turn", "TURN server URL as turn:host:port?user:pass (repeatable)")
	return tf
}

func (tf *transferFlags) config(role signalproto.Role) (connect.Config, error) {
	apiKey := os.Getenv("RUNPOD_API_KEY")
	if apiKey == "" {
		return connect.Config{}, fmt.Errorf("RUNPOD_API_KEY is not set")
	}
	if tf.code == "" {
		return connect.Config{}, fmt.Errorf("--code is required")
	}
	turns, err := parseTURN(tf.turn)
	if err != nil {
		return connect.Config{}, err
	}
	return connect.Config{
		SignalURL: tf.signalURL,
		APIKey:    apiKey,
		Code:      tf.code,
		Role:      role,
		STUN:      tf.stun,
		TURN:      turns,
	}, nil
}

func runSend(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	tf := bindTransferFlags(fs)
	if err := fs.Parse(reorderArgs(args)); err != nil {
		return err
	}
	paths := fs.Args()
	if len(paths) == 0 {
		return fmt.Errorf("send: no paths given")
	}
	cfg, err := tf.config(signalproto.RoleSender)
	if err != nil {
		return err
	}

	root, rels, err := splitRoot(paths)
	if err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "flux: connecting (code %q)…\n", cfg.Code)
	conn, err := connect.Connect(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.CloseWithError(0, "bye")

	sess := flux.NewSession(conn)
	prog, err := sess.Send(ctx, root, rels)
	if err != nil {
		return err
	}
	renderProgress(prog, "sent")
	if err := sess.Err(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "flux: done")
	return nil
}

func runRecv(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("recv", flag.ContinueOnError)
	tf := bindTransferFlags(fs)
	if err := fs.Parse(reorderArgs(args)); err != nil {
		return err
	}
	dest := fs.Arg(0)
	if dest == "" {
		return fmt.Errorf("recv: no destination directory given")
	}
	cfg, err := tf.config(signalproto.RoleReceiver)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "flux: connecting (code %q)…\n", cfg.Code)
	conn, err := connect.Connect(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.CloseWithError(0, "bye")

	sess := flux.NewSession(conn)
	prog, err := sess.Receive(ctx, dest)
	if err != nil {
		return err
	}
	renderProgress(prog, "received")
	if err := sess.Err(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "flux: done")
	return nil
}

// renderProgress draws a single updating progress line until the channel closes.
func renderProgress(prog <-chan flux.Progress, verb string) {
	start := time.Now()
	var last flux.Progress
	for p := range prog {
		last = p
		printProgress(p, verb, start)
	}
	if last.BytesTotal > 0 {
		printProgress(last, verb, start)
	}
	fmt.Fprintln(os.Stderr)
}

func printProgress(p flux.Progress, verb string, start time.Time) {
	pct := 0.0
	if p.BytesTotal > 0 {
		pct = 100 * float64(p.BytesDone) / float64(p.BytesTotal)
	}
	elapsed := time.Since(start).Seconds()
	var rate float64
	if elapsed > 0 {
		rate = float64(p.BytesDone) / elapsed / (1 << 20)
	}
	fmt.Fprintf(os.Stderr, "\rflux: %s %5.1f%% (%d/%d files, %s/%s, %.1f MiB/s)   ",
		verb, pct, p.FilesDone, p.FilesTotal, humanBytes(p.BytesDone), humanBytes(p.BytesTotal), rate)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
