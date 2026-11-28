// pattern: Imperative Shell
package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/backoff"
)

type LabelerView struct {
	ID              int64           `json:"id"`
	DID             string          `json:"did"`
	CreatedAt       string          `json:"createdAt"`
	UpdatedAt       string          `json:"updatedAt"`
	Endpoint        string          `json:"endpoint"`
	Enabled         bool            `json:"enabled"`
	LastUpstreamSeq *int64          `json:"last_upstream_seq"`
	Declarations    json.RawMessage `json:"declarations"`
}

type SkippedLabeler struct{ DID, Reason string }

// ResolveLabelers retries the complete registry snapshot until it succeeds or ctx ends.
func ResolveLabelers(ctx context.Context, client *http.Client, relayHost string, dids []string, retry *backoff.Retry) ([]ResolvedLabeler, []SkippedLabeler, error) {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	if retry == nil {
		retry = backoff.New(backoff.Config{Jitter: 0.2}, nil)
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		registry, err := readRegistry(ctx, client, relayHost)
		if err == nil {
			var resolved []ResolvedLabeler
			var skipped []SkippedLabeler
			for _, did := range dids {
				entry, ok := registry[did]
				switch {
				case !ok:
					skipped = append(skipped, SkippedLabeler{did, "not registered with relay"})
				case !entry.Enabled:
					skipped = append(skipped, SkippedLabeler{did, "disabled in relay registry"})
				case entry.Endpoint == "":
					skipped = append(skipped, SkippedLabeler{did, "missing endpoint in relay registry"})
				default:
					resolved = append(resolved, ResolvedLabeler{DID: did, Endpoint: entry.Endpoint, LastUpstreamSeq: entry.LastUpstreamSeq})
				}
			}
			return resolved, skipped, nil
		}
		log.Printf("[%s] failed to resolve labelers: %v", relayHost, err)
		if err := retry.Wait(ctx); err != nil {
			return nil, nil, err
		}
	}
}

func readRegistry(ctx context.Context, client *http.Client, host string) (map[string]LabelerView, error) {
	registry := make(map[string]LabelerView)
	u := url.URL{Scheme: "https", Host: host, Path: "/xrpc/community.labeler.sync.getLabelers"}
	q := url.Values{"limit": {"100"}}
	seen := make(map[int64]bool)
	for {
		u.RawQuery = q.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		var page struct {
			Labelers []LabelerView `json:"labelers"`
			Cursor   *int64        `json:"cursor"`
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, fmt.Errorf("registry returned HTTP %d", resp.StatusCode)
		}
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("decoding registry: %w", err)
		}
		for _, entry := range page.Labelers {
			registry[entry.DID] = entry
		}
		if page.Cursor == nil || len(page.Labelers) == 0 {
			return registry, nil
		}
		if seen[*page.Cursor] {
			return nil, fmt.Errorf("registry repeated pagination cursor %d", *page.Cursor)
		}
		seen[*page.Cursor] = true
		q.Set("cursor", strconv.FormatInt(*page.Cursor, 10))
	}
}
