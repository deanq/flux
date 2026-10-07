package runpodauth

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestValidateSuccess(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "myself") {
			t.Errorf("query missing myself: %s", body)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"data":{"myself":{"id":"acct_123"}}}`)
	}))
	defer srv.Close()

	v := GraphQLValidator{Endpoint: srv.URL, HTTP: srv.Client()}
	id, err := v.Validate(context.Background(), "secret-key")
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if id != "acct_123" {
		t.Errorf("accountID=%q want acct_123", id)
	}
	if !strings.Contains(gotAuth, "secret-key") {
		t.Errorf("api key not forwarded in Authorization: %q", gotAuth)
	}
}

func TestValidateUnauthorized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	v := GraphQLValidator{Endpoint: srv.URL, HTTP: srv.Client()}
	if _, err := v.Validate(context.Background(), "bad"); err == nil {
		t.Fatal("expected error for 401")
	}
}

func TestValidateMissingID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":{"myself":null}}`)
	}))
	defer srv.Close()
	v := GraphQLValidator{Endpoint: srv.URL, HTTP: srv.Client()}
	if _, err := v.Validate(context.Background(), "key"); err == nil {
		t.Fatal("expected error for missing id")
	}
}
