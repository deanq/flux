// Command httpntcp is the benchmark's stand-in for xet-dc-cache's peer transport:
// a plaintext HTTP/1.1 file server and an N-parallel-TCP range fetcher. It lets
// the bench pit Flux's single multi-stream QUIC connection against the
// N-independent-connection TCP design the cache actually uses.
//
//	httpntcp serve <dir> --listen :8080
//	httpntcp fetch --from host:8080 --out <dir> --conns 32 --retries 3 name1 name2 ...
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/runpod/flux/pkg/ntcp"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: httpntcp serve|fetch ...")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		serve(os.Args[2:])
	case "fetch":
		fetch(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
}

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", ":8080", "listen address")
	// Accept the dir either before or after flags: Go's flag parser stops at the
	// first positional, so pull a leading dir out before parsing the rest.
	var dir string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		dir, args = args[0], args[1:]
	}
	fs.Parse(args)
	if dir == "" {
		dir = fs.Arg(0)
	}
	if dir == "" {
		fmt.Fprintln(os.Stderr, "usage: httpntcp serve <dir> --listen :8080")
		os.Exit(2)
	}
	srv := &http.Server{Addr: *listen, Handler: http.FileServer(http.Dir(dir))}
	// HTTP/1.1 only — no h2c; matches peer_transport's deliberate HTTP/2-off stance.
	fmt.Fprintf(os.Stderr, "httpntcp serving %s on %s\n", dir, *listen)
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func fetch(args []string) {
	fs := flag.NewFlagSet("fetch", flag.ExitOnError)
	from := fs.String("from", "", "server host:port")
	out := fs.String("out", ".", "output directory")
	conns := fs.Int("conns", 32, "parallel TCP connections")
	retries := fs.Int("retries", 3, "retries per range")
	fs.Parse(args)
	names := fs.Args()
	if *from == "" || len(names) == 0 {
		fmt.Fprintln(os.Stderr, "usage: httpntcp fetch --from host:port --out dir [--conns N] name...")
		os.Exit(2)
	}
	base := *from
	if !strings.HasPrefix(base, "http://") {
		base = "http://" + base
	}
	if !strings.HasSuffix(base, "/") {
		base += "/"
	}
	t0 := time.Now()
	res, err := ntcp.FetchAll(base, names, *out, *conns, *retries)
	dt := time.Since(t0)
	fmt.Printf("fetched=%d retries=%d failed=%d seconds=%.3f\n",
		res.Files, res.Retries, len(res.Failed), dt.Seconds())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
