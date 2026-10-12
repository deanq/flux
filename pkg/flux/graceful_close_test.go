package flux

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/quic-go/quic-go"
)

type errReadWriter struct{ err error }

func (e errReadWriter) Read([]byte) (int, error)    { return 0, e.err }
func (e errReadWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestIsGracefulClose(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"code0", &quic.ApplicationError{ErrorCode: 0, Remote: true, ErrorMessage: "bye"}, true},
		{"wrapped code0", fmt.Errorf("x: %w", &quic.ApplicationError{ErrorCode: 0}), true},
		{"code1", &quic.ApplicationError{ErrorCode: 1}, false},
		{"plain", errors.New("boom"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := isGracefulClose(c.err); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func TestAwaitAllDoneGracefulClose(t *testing.T) {
	ctrl := errReadWriter{fmt.Errorf("wrap: %w", &quic.ApplicationError{ErrorCode: 0, Remote: true})}
	if err := awaitAllDone(context.Background(), ctrl); err != nil {
		t.Fatalf("graceful close should be success, got %v", err)
	}
}

func TestAwaitAllDoneNonGracefulClose(t *testing.T) {
	ctrl := errReadWriter{fmt.Errorf("wrap: %w", &quic.ApplicationError{ErrorCode: 1, Remote: true})}
	if err := awaitAllDone(context.Background(), ctrl); err == nil {
		t.Fatal("code-1 close must be an error")
	}
}
