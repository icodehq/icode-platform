// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/icodehq/icode-platform/internal/events"
)

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	if !isUUID(sessionID) {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "session id must be a valid UUID")
		return
	}
	session, err := s.store.GetSession(r.Context(), sessionID)
	if err != nil {
		s.writeStoreError(w, r, err, "session")
		return
	}
	cursor, err := parseCursor(r)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "streaming is not supported")
		return
	}
	header := w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-cache")
	header.Set("Connection", "keep-alive")
	header.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	wake, unsubscribe := s.hub.Subscribe(session.ID)
	defer unsubscribe()

	logger := s.logger.With(
		"request_id", requestIDFrom(r),
		"session_id", session.ID,
	)

	writeEvent := func(ev events.Durable) error {
		data, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("marshal event: %w", err)
		}
		if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Sequence, ev.Kind, data); err != nil {
			return err
		}
		cursor = ev.Sequence
		return nil
	}

	drain := func() error {
		for {
			batch, err := s.store.ListEvents(r.Context(), session.ID, cursor, s.cfg.EventBatchSize)
			if err != nil {
				return err
			}
			if len(batch) == 0 {
				return nil
			}
			progressed := false
			for _, ev := range batch {
				if ev.Sequence <= cursor {
					continue
				}
				if err := writeEvent(ev); err != nil {
					return err
				}
				progressed = true
			}
			flusher.Flush()
			if len(batch) < s.cfg.EventBatchSize || !progressed {
				return nil
			}
		}
	}

	if err := drain(); err != nil {
		if r.Context().Err() == nil {
			logger.Error("stream replay failed", "error", err)
		}
		return
	}

	poll := time.NewTicker(s.cfg.PollInterval)
	defer poll.Stop()
	heartbeat := time.NewTicker(s.cfg.HeartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-wake:
			if err := drain(); err != nil {
				if r.Context().Err() == nil {
					logger.Error("stream follow failed", "error", err)
				}
				return
			}
		case <-poll.C:
			if err := drain(); err != nil {
				if r.Context().Err() == nil {
					logger.Error("stream poll failed", "error", err)
				}
				return
			}
		case <-heartbeat.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func parseCursor(r *http.Request) (int64, error) {
	if raw := strings.TrimSpace(r.Header.Get("Last-Event-ID")); raw != "" {
		cursor, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || cursor < 0 {
			return 0, errors.New("Last-Event-ID must be a non-negative integer")
		}
		return cursor, nil
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("after")); raw != "" {
		cursor, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || cursor < 0 {
			return 0, errors.New("after must be a non-negative integer")
		}
		return cursor, nil
	}
	return 0, nil
}
