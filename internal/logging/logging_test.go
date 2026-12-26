// SPDX-License-Identifier: AGPL-3.0-or-later

package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestNewJSONLoggerFiltersByLevel(t *testing.T) {
	var buf bytes.Buffer
	logger, err := New(&buf, "warn", "json")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	logger.Info("ignored", "key", "value")
	logger.Warn("kept", "key", "value")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("decode log output %q: %v", buf.String(), err)
	}
	if entry["msg"] != "kept" || entry["level"] != "WARN" || entry["key"] != "value" {
		t.Fatalf("entry = %#v", entry)
	}
}

func TestNewTextLogger(t *testing.T) {
	var buf bytes.Buffer
	logger, err := New(&buf, "debug", "text")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	logger.Debug("hello")
	if !strings.Contains(buf.String(), "msg=hello") {
		t.Fatalf("output = %q, want text log line", buf.String())
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	if _, err := New(&bytes.Buffer{}, "verbose", "json"); err == nil {
		t.Fatal("expected error for unknown level")
	}
	if _, err := New(&bytes.Buffer{}, "info", "xml"); err == nil {
		t.Fatal("expected error for unknown format")
	}
}

func TestParseLevelDefaults(t *testing.T) {
	if got, err := ParseLevel(""); err != nil || got != slog.LevelInfo {
		t.Fatalf("ParseLevel(\"\") = %v, %v", got, err)
	}
}
