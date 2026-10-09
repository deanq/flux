// Package ntcp is a faithful stand-in for xet-dc-cache's peer transport
// (shim-go/peer_transport.go): plaintext HTTP/1.1, HTTP/2 disabled, N byte-ranges
// pulled across N independent TCP connections for parallel congestion windows.
// It exists so the benchmark can measure Flux's single multi-stream QUIC
// connection against the transport the cache actually uses, not against scp.
package ntcp

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Result summarizes a FetchAll run.
type Result struct {
	Files   int      // files fetched successfully
	Retries int      // total retry attempts across all files
	Failed  []string // names that never succeeded (sorted)
}

// client builds an HTTP/1.1-only client whose connection pool matches the
// requested parallelism, mirroring the shim's warm pool.
func client(conns int) *http.Client {
	return &http.Client{
		Timeout: 30 * time.Minute,
		Transport: &http.Transport{
			ForceAttemptHTTP2:   false, // HTTP/2 deliberately disabled, like peer_transport
			MaxIdleConns:        conns,
			MaxIdleConnsPerHost: conns,
			MaxConnsPerHost:     conns,
			IdleConnTimeout:     90 * time.Second,
		},
	}
}

// FetchAll pulls every name from base into outDir using `conns` parallel workers,
// retrying each name up to `retries` times. It returns a Result and a non-nil
// error if any name was ultimately unreachable.
func FetchAll(base string, names []string, outDir string, conns, retries int) (Result, error) {
	if conns < 1 {
		conns = 1
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return Result{}, err
	}
	hc := client(conns)
	defer hc.CloseIdleConnections()

	var (
		mu  sync.Mutex
		res Result
		sem = make(chan struct{}, conns)
		wg  sync.WaitGroup
	)
	for _, name := range names {
		wg.Add(1)
		sem <- struct{}{}
		go func(name string) {
			defer wg.Done()
			defer func() { <-sem }()
			tries, err := fetchOne(hc, base+name, filepath.Join(outDir, name), retries)
			mu.Lock()
			res.Retries += tries
			if err != nil {
				res.Failed = append(res.Failed, name)
			} else {
				res.Files++
			}
			mu.Unlock()
		}(name)
	}
	wg.Wait()

	sort.Strings(res.Failed)
	if len(res.Failed) > 0 {
		return res, fmt.Errorf("ntcp: %d of %d ranges failed: %v", len(res.Failed), len(names), res.Failed)
	}
	return res, nil
}

// fetchOne GETs url into dst, retrying up to `retries` times. It returns the
// number of retries consumed (0 if the first attempt succeeded).
func fetchOne(hc *http.Client, url, dst string, retries int) (int, error) {
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if attempt > 0 {
			time.Sleep(200 * time.Millisecond)
		}
		err := getToFile(hc, url, dst)
		if err == nil {
			return attempt, nil
		}
		lastErr = err
	}
	return retries, lastErr
}

func getToFile(hc *http.Client, url, dst string) error {
	resp, err := hc.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		return errors.Join(err, os.Remove(dst))
	}
	return f.Close()
}
