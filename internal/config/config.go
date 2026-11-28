// pattern: Imperative Shell
package config

import (
	"fmt"
	"os"
)

type Config struct {
	LabelerDIDs []string
	PostgresDSN string
	RelayHost   string
	ConfigPath  string
}

func Load() (*Config, error) {
	path := os.Getenv("LABEL_CONSUMER_CONFIG")
	if path == "" {
		path = "labelers.yaml"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read labeler config %q: %w", path, err)
	}
	dids, err := parseLabelers(data, path)
	if err != nil {
		return nil, err
	}
	dsn := os.Getenv("LABEL_CONSUMER_POSTGRES_DSN")
	if err := validateDSN(dsn); err != nil {
		return nil, err
	}
	host := os.Getenv("LABEL_CONSUMER_RELAY")
	if host == "" {
		host = "relay.labeler.community"
	}
	if err := validateRelay(host); err != nil {
		return nil, err
	}
	return &Config{LabelerDIDs: dids, PostgresDSN: dsn, RelayHost: host, ConfigPath: path}, nil
}
