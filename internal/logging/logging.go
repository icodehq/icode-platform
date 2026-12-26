// SPDX-License-Identifier: AGPL-3.0-or-later

// Package logging configures structured slog loggers for icoded processes.
package logging

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// New constructs a structured logger writing to w. Level is one of debug,
// info, warn, error; format is json or text. Empty values use info/json.
func New(w io.Writer, level, format string) (*slog.Logger, error) {
	lvl, err := ParseLevel(level)
	if err != nil {
		return nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}

	var handler slog.Handler
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "json":
		handler = slog.NewJSONHandler(w, opts)
	case "text":
		handler = slog.NewTextHandler(w, opts)
	default:
		return nil, fmt.Errorf("unsupported log format %q (want json or text)", format)
	}
	return slog.New(handler), nil
}

// ParseLevel parses a log level name. Empty defaults to info.
func ParseLevel(level string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("unsupported log level %q (want debug, info, warn, or error)", level)
	}
}
