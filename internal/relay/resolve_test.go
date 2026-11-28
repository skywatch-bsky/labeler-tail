package relay

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/backoff"
)

func instantRetry() *backoff.Retry {
	return backoff.New(backoff.Config{Base: time.Millisecond, Factor: 2, Cap: time.Second}, func(ctx context.Context, _ time.Duration) error { return ctx.Err() })
}

func TestResolveFollowsPagination(t *testing.T) {
	var cursors []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/community.labeler.sync.getLabelers" || r.URL.Query().Get("limit") != "100" {
			t.Errorf("unexpected URL %s", r.URL)
		}
		cursor := r.URL.Query().Get("cursor")
		cursors = append(cursors, cursor)
		if cursor == "" {
			fmt.Fprint(w, `{"labelers":[{"did":"a","endpoint":"a.example","enabled":true,"last_upstream_seq":42}],"cursor":7}`)
		} else {
			fmt.Fprint(w, `{"labelers":[{"did":"b","endpoint":"b.example","enabled":true}]}`)
		}
	}))
	defer srv.Close()
	got, skipped, err := ResolveLabelers(context.Background(), srv.Client(), strings.TrimPrefix(srv.URL, "https://"), []string{"a", "b"}, instantRetry())
	if err != nil || len(got) != 2 || len(skipped) != 0 {
		t.Fatalf("got=%v skipped=%v err=%v", got, skipped, err)
	}
	if !reflect.DeepEqual(cursors, []string{"", "7"}) || got[0].LastUpstreamSeq == nil || *got[0].LastUpstreamSeq != 42 {
		t.Fatalf("cursors=%v got=%v", cursors, got)
	}
}

func TestResolveStopsOnEmptyPage(t *testing.T) {
	calls := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; fmt.Fprint(w, `{"labelers":[],"cursor":99}`) }))
	defer srv.Close()
	_, skipped, err := ResolveLabelers(context.Background(), srv.Client(), strings.TrimPrefix(srv.URL, "https://"), []string{"missing"}, instantRetry())
	if err != nil || calls != 1 || len(skipped) != 1 {
		t.Fatalf("calls=%d skipped=%v err=%v", calls, skipped, err)
	}
}

func TestResolveReportsMissingAndDisabledDIDs(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"labelers":[{"did":"off","enabled":false,"endpoint":"off.example"},{"did":"on","enabled":true,"endpoint":"on.example","last_upstream_seq":null}]}`)
	}))
	defer srv.Close()
	got, skipped, err := ResolveLabelers(context.Background(), srv.Client(), strings.TrimPrefix(srv.URL, "https://"), []string{"missing", "off", "on"}, instantRetry())
	want := []SkippedLabeler{{"missing", "not registered with relay"}, {"off", "disabled in relay registry"}}
	if err != nil || !reflect.DeepEqual(skipped, want) || len(got) != 1 || got[0].LastUpstreamSeq != nil {
		t.Fatalf("got=%v skipped=%v err=%v", got, skipped, err)
	}
}

func TestResolveRetriesWholePaginationSequence(t *testing.T) {
	var cursors []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cursor := r.URL.Query().Get("cursor")
		cursors = append(cursors, cursor)
		if len(cursors) == 2 {
			http.Error(w, "try again", 500)
			return
		}
		if cursor == "" {
			fmt.Fprint(w, `{"labelers":[{"did":"a","enabled":true,"endpoint":"a.example"}],"cursor":2}`)
		} else {
			fmt.Fprint(w, `{"labelers":[]}`)
		}
	}))
	defer srv.Close()
	_, _, err := ResolveLabelers(context.Background(), srv.Client(), strings.TrimPrefix(srv.URL, "https://"), []string{"a"}, instantRetry())
	if err != nil || !reflect.DeepEqual(cursors, []string{"", "2", "", "2"}) {
		t.Fatalf("cursors=%v err=%v", cursors, err)
	}
}

func TestResolveCtxCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { cancel(); http.Error(w, "unavailable", 500) }))
	defer srv.Close()
	_, _, err := ResolveLabelers(ctx, srv.Client(), strings.TrimPrefix(srv.URL, "https://"), nil, instantRetry())
	if err != context.Canceled {
		t.Fatalf("err=%v", err)
	}
}
