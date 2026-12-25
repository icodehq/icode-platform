// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/icodehq/icode-platform/internal/harness"
)

func asModelError(t *testing.T, err error) *harness.ModelError {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	var modelErr *harness.ModelError
	if !errors.As(err, &modelErr) {
		t.Fatalf("expected *harness.ModelError, got %T: %v", err, err)
	}
	return modelErr
}

func decodeJSON(t *testing.T, data []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatalf("decode JSON: %v\nbody: %s", err, data)
	}
}

func writeSSE(t *testing.T, w http.ResponseWriter, chunks ...string) {
	t.Helper()
	w.Header().Set("Content-Type", "text/event-stream")
	flusher, _ := w.(http.Flusher)
	for _, chunk := range chunks {
		if _, err := io.WriteString(w, chunk); err != nil {
			t.Errorf("write SSE chunk: %v", err)
			return
		}
		if flusher != nil {
			flusher.Flush()
		}
	}
}

func streamPartTypes(parts []harness.StreamPart) []harness.StreamPartType {
	out := make([]harness.StreamPartType, len(parts))
	for i, part := range parts {
		out[i] = part.Type
	}
	return out
}
