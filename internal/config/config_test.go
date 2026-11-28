package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func configFile(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "labelers.yaml")
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LABEL_CONSUMER_CONFIG", path)
	t.Setenv("LABEL_CONSUMER_POSTGRES_DSN", "test-dsn")
	t.Setenv("LABEL_CONSUMER_RELAY", "")
	return path
}

func TestValidFileParsesDIDs(t *testing.T) {
	path := configFile(t, "- did:plc:abc\n- did:web:example.com\n")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.LabelerDIDs, []string{"did:plc:abc", "did:web:example.com"}) || cfg.ConfigPath != path || cfg.PostgresDSN != "test-dsn" {
		t.Fatalf("unexpected config: DIDs=%v path=%s", cfg.LabelerDIDs, cfg.ConfigPath)
	}
}

func TestDefaultPathUsed(t *testing.T) {
	t.Chdir(t.TempDir())
	configFile(t, "- did:plc:abc\n")
	t.Setenv("LABEL_CONSUMER_CONFIG", "")
	if err := os.WriteFile("labelers.yaml", []byte("- did:plc:default\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConfigPath != "labelers.yaml" || cfg.LabelerDIDs[0] != "did:plc:default" {
		t.Fatalf("unexpected default config: %v", cfg.LabelerDIDs)
	}
}

func TestPathEnvOverride(t *testing.T) {
	path := configFile(t, "- did:plc:override\n")
	cfg, err := Load()
	if err != nil || cfg.ConfigPath != path {
		t.Fatalf("override failed: %v", err)
	}
}

func TestMissingFileErrorNamesPath(t *testing.T) {
	path := configFile(t, "- did:plc:abc\n")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("missing path in error: %v", err)
	}
}

func TestEmptyListRejected(t *testing.T) {
	for _, contents := range []string{"[]", "", "null"} {
		t.Run(contents, func(t *testing.T) {
			configFile(t, contents)
			if _, err := Load(); err == nil {
				t.Fatal("accepted empty list")
			}
		})
	}
}

func TestNonStringItemRejected(t *testing.T) {
	for _, contents := range []string{"- 123\n", "- true\n", "- null\n", "- {did: did:plc:abc}\n", "- [did:plc:abc]\n"} {
		t.Run(contents, func(t *testing.T) {
			path := configFile(t, contents)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), path) {
				t.Fatalf("invalid item error: %v", err)
			}
		})
	}
}

func TestConfigValidationNamesPathAndEntry(t *testing.T) {
	path := configFile(t, "- not-a-did\n")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "not-a-did") {
		t.Fatalf("missing diagnostic: %v", err)
	}
}

func TestDSNRequired(t *testing.T) {
	configFile(t, "- did:plc:abc\n")
	t.Setenv("LABEL_CONSUMER_POSTGRES_DSN", "")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "LABEL_CONSUMER_POSTGRES_DSN") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRelayDefaultAndOverride(t *testing.T) {
	configFile(t, "- did:plc:abc\n")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RelayHost != "relay.labeler.community" {
		t.Fatalf("default host: %s", cfg.RelayHost)
	}
	t.Setenv("LABEL_CONSUMER_RELAY", "relay.example.com:8443")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RelayHost != "relay.example.com:8443" {
		t.Fatalf("override host: %s", cfg.RelayHost)
	}
}

func TestRelaySchemeRejected(t *testing.T) {
	for _, host := range []string{"https://relay.example.com", "wss://relay.example.com", "relay.example.com/path", "relay.example.com?x=1", "user@relay.example.com", " "} {
		t.Run(host, func(t *testing.T) {
			configFile(t, "- did:plc:abc\n")
			t.Setenv("LABEL_CONSUMER_RELAY", host)
			if _, err := Load(); err == nil {
				t.Fatal("accepted non-host relay")
			}
		})
	}
}

func TestExtraYAMLDocumentRejected(t *testing.T) {
	configFile(t, "- did:plc:abc\n---\n- did:plc:other\n")
	if _, err := Load(); err == nil {
		t.Fatal("accepted multiple documents")
	}
}

func TestLegacyEnvironmentIgnored(t *testing.T) {
	configFile(t, "- did:plc:abc\n")
	t.Setenv("LABEL_CONSUMER_LABELERS", "not-json")
	t.Setenv("LABEL_CONSUMER_INITIAL_CURSOR", "not-a-number")
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
}
