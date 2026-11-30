package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/backfill"
	"github.com/skywatch-bsky/label-consumer/internal/consumer"
)

func TestSessionFactoryForwardsOnProgress(t *testing.T) {
	cursor, target := int64(42), int64(99)
	var got int64
	sc := backfill.SessionConfig{LabelerDID: "did:plc:test", Endpoint: "example.org", InitialCursor: &cursor, TargetSeq: &target, IdleTimeout: time.Second, OnProgress: func(seq int64) { got = seq }}
	session, ok := newBackfillSessionFactory(nil)(sc).(*consumer.Consumer)
	if !ok {
		t.Fatal("factory did not return a consumer")
	}
	if session.LabelerDID != sc.LabelerDID || session.Host != sc.Endpoint || session.InitialCursor != sc.InitialCursor || session.TargetSeq != sc.TargetSeq || session.IdleTimeout != sc.IdleTimeout {
		t.Fatalf("factory did not forward session configuration: %+v", session)
	}
	if session.OnProgress == nil {
		t.Fatal("factory dropped progress callback")
	}
	session.OnProgress(123)
	if got != 123 {
		t.Fatalf("callback received %d, want 123", got)
	}
}

func TestBuildConfigurationPinsGoVersion(t *testing.T) {
	for _, tc := range []struct{ path, directive string }{
		{"go.mod", "go 1.27.3"}, {"Dockerfile", "FROM golang:1.27.3-alpine AS builder"},
	} {
		data, err := os.ReadFile(tc.path)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, line := range strings.Split(string(data), "\n") {
			if strings.TrimSpace(line) == tc.directive {
				found = true
			}
		}
		if !found {
			t.Errorf("%s must contain exact directive %q", tc.path, tc.directive)
		}
	}
}
