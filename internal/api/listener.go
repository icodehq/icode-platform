// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// WakeupListener is an optional background loop that turns Postgres
// notifications into local hub wakeups.
type WakeupListener interface {
	Run(ctx context.Context) error
}

// Listener holds one dedicated Postgres LISTEN connection for icode_stream.
// Notifications are hints only; polling remains the correctness fallback.
type Listener struct {
	dsn    string
	hub    *WakeupHub
	logger *slog.Logger
}

// NewListener constructs a Postgres stream wakeup listener.
func NewListener(databaseURL string, hub *WakeupHub, logger *slog.Logger) *Listener {
	if logger == nil {
		logger = slog.Default()
	}
	return &Listener{dsn: databaseURL, hub: hub, logger: logger}
}

// Run listens until ctx is canceled, reconnecting with backoff on errors.
func (l *Listener) Run(ctx context.Context) error {
	if l == nil {
		return errors.New("listener is nil")
	}
	if l.dsn == "" {
		return errors.New("database URL is required")
	}
	if l.hub == nil {
		return errors.New("wakeup hub is required")
	}

	backoff := time.Second
	for {
		connected, err := l.listenOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if connected {
			backoff = time.Second
		}
		if err != nil {
			l.logger.Warn("stream listener disconnected",
				"error", err,
				"retry_in", backoff.String(),
			)
		}
		if !sleepContext(ctx, backoff) {
			return nil
		}
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

func (l *Listener) listenOnce(ctx context.Context) (bool, error) {
	conn, err := pgx.Connect(ctx, l.dsn)
	if err != nil {
		return false, fmt.Errorf("connect listener: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	if _, err := conn.Exec(ctx, `LISTEN icode_stream`); err != nil {
		return false, fmt.Errorf("listen icode_stream: %w", err)
	}
	l.logger.Info("stream listener connected")
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return true, fmt.Errorf("wait for notification: %w", err)
		}
		if sessionID := strings.TrimSpace(notification.Payload); sessionID != "" {
			l.hub.Notify(sessionID)
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
