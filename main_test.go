package main

import (
	"os"
	"strings"
	"testing"
)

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
