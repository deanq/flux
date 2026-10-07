// Package runpodauth validates Runpod API keys by resolving them to an account
// identity via the Runpod GraphQL API. The signaling server uses the returned
// account id to enforce same-account pairing.
package runpodauth

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// DefaultEndpoint is the production Runpod GraphQL endpoint.
const DefaultEndpoint = "https://api.runpod.io/graphql"

// Validator resolves an API key to a stable account identifier.
type Validator interface {
	Validate(ctx context.Context, apiKey string) (accountID string, err error)
}

// GraphQLValidator validates keys against a Runpod GraphQL endpoint.
type GraphQLValidator struct {
	Endpoint string       // defaults to DefaultEndpoint when empty
	HTTP     *http.Client // defaults to a 10s-timeout client when nil
}

const myselfQuery = `{"query":"query{myself{id}}"}`

type myselfResponse struct {
	Data struct {
		Myself *struct {
			ID string `json:"id"`
		} `json:"myself"`
	} `json:"data"`
}

// Validate posts the myself query with the API key and returns the account id.
func (v GraphQLValidator) Validate(ctx context.Context, apiKey string) (string, error) {
	endpoint := v.Endpoint
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	client := v.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader([]byte(myselfQuery)))
	if err != nil {
		return "", fmt.Errorf("runpodauth: building request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("runpodauth: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("runpodauth: unexpected status %d validating key", resp.StatusCode)
	}

	var out myselfResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("runpodauth: decoding response: %w", err)
	}
	if out.Data.Myself == nil || out.Data.Myself.ID == "" {
		return "", fmt.Errorf("runpodauth: API key did not resolve to an account")
	}
	return out.Data.Myself.ID, nil
}
