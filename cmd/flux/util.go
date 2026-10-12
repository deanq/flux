package main

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/runpod/flux/pkg/connect"
)

// splitRoot resolves the given paths to a common root directory and the paths
// relative to it, so the receiver reconstructs the same layout.
func splitRoot(paths []string) (root string, rels []string, err error) {
	abs := make([]string, len(paths))
	for i, p := range paths {
		a, aerr := filepath.Abs(p)
		if aerr != nil {
			return "", nil, aerr
		}
		abs[i] = filepath.Clean(a)
	}
	if len(abs) == 1 {
		return filepath.Dir(abs[0]), []string{filepath.Base(abs[0])}, nil
	}
	root = filepath.Dir(abs[0])
	for _, a := range abs[1:] {
		root = commonDir(root, filepath.Dir(a))
	}
	rels = make([]string, len(abs))
	for i, a := range abs {
		r, rerr := filepath.Rel(root, a)
		if rerr != nil {
			return "", nil, rerr
		}
		rels[i] = r
	}
	return root, rels, nil
}

func commonDir(a, b string) string {
	as := strings.Split(a, string(filepath.Separator))
	bs := strings.Split(b, string(filepath.Separator))
	var common []string
	for i := 0; i < len(as) && i < len(bs); i++ {
		if as[i] != bs[i] {
			break
		}
		common = append(common, as[i])
	}
	joined := strings.Join(common, string(filepath.Separator))
	if joined == "" {
		return string(filepath.Separator)
	}
	return joined
}

// parseTURN parses "turn:host:port?user:pass" entries into TURNServer configs.
func parseTURN(entries []string) ([]connect.TURNServer, error) {
	var out []connect.TURNServer
	for _, e := range entries {
		ts := connect.TURNServer{URL: e}
		if i := strings.LastIndex(e, "?"); i >= 0 {
			ts.URL = e[:i]
			creds := e[i+1:]
			user, pass, ok := strings.Cut(creds, ":")
			if !ok {
				return nil, fmt.Errorf("turn %q: credentials must be user:pass", e)
			}
			ts.Username, ts.Credential = user, pass
		}
		out = append(out, ts)
	}
	return out, nil
}

// reorderArgs moves flags ahead of positional arguments so the stdlib flag
// package (which stops at the first non-flag) accepts flags in any position.
func reorderArgs(args []string) []string {
	valueFlags := map[string]bool{
		"-code": true, "--code": true,
		"-signal": true, "--signal": true,
		"-stun": true, "--stun": true,
		"-turn": true, "--turn": true,
		"-listen": true, "--listen": true,
		"-peer": true, "--peer": true,
		"-cert": true, "--cert": true,
		"-key": true, "--key": true,
		"-relay-url": true, "--relay-url": true,
		"-conns": true, "--conns": true,
		"-udp-buffer-bytes": true, "--udp-buffer-bytes": true,
		"-max-streams-per-conn": true, "--max-streams-per-conn": true,
	}
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") {
			flags = append(flags, a)
			if valueFlags[a] && !strings.Contains(a, "=") && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}
	div, exp := int64(unit), 0
	for x := n / unit; x >= unit; x /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
