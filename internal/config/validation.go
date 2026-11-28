// pattern: Functional Core
package config

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

var didPattern = regexp.MustCompile(`^did:[a-z0-9]+:[A-Za-z0-9._:%-]+(?::[A-Za-z0-9._:%-]+)*$`)

func parseLabelers(data []byte, path string) ([]string, error) {
	var doc yaml.Node
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse labeler config %q: %w", path, err)
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("labeler config %q must contain a sequence of DID strings", path)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("labeler config %q must contain exactly one YAML document", path)
	}
	seq := doc.Content[0]
	if len(seq.Content) == 0 {
		return nil, fmt.Errorf("labeler config %q must contain at least one DID", path)
	}
	dids := make([]string, 0, len(seq.Content))
	for i, entry := range seq.Content {
		if entry.Kind != yaml.ScalarNode || entry.Tag != "!!str" || !didPattern.MatchString(entry.Value) {
			return nil, fmt.Errorf("labeler config %q entry %d (%q) must be a DID string of shape did:<method>:<id>", path, i+1, entry.Value)
		}
		dids = append(dids, entry.Value)
	}
	return dids, nil
}

func validateDSN(dsn string) error {
	if strings.TrimSpace(dsn) == "" {
		return fmt.Errorf("LABEL_CONSUMER_POSTGRES_DSN is required")
	}
	return nil
}

func validateRelay(host string) error {
	u, err := url.Parse("https://" + host)
	if err != nil || strings.ContainsAny(host, "/?#@\\ \t\r\n") || u.Host != host || u.Hostname() == "" {
		return fmt.Errorf("LABEL_CONSUMER_RELAY must be a bare host without a scheme or path")
	}
	return nil
}
