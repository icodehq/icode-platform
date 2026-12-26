// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestListenerDeliversNotifications(t *testing.T) {
	dsn := os.Getenv("ICODE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("ICODE_TEST_DATABASE_URL is not set; skipping listener integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	hub := NewWakeupHub()
	sessionID := uuid.NewString()
	wake, unsubscribe := hub.Subscribe(sessionID)
	defer unsubscribe()

	listener := NewListener(dsn, hub, discardLogger())
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- listener.Run(runCtx)
	}()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("listener.Run: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("listener.Run did not stop")
		}
	}()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect notifier: %v", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
		defer closeCancel()
		_ = conn.Close(closeCtx)
	}()

	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := conn.Exec(ctx, `SELECT pg_notify($1, $2)`, "icode_stream", sessionID); err != nil {
			t.Fatalf("pg_notify: %v", err)
		}
		select {
		case <-wake:
			return
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("timed out waiting for listener notification")
		}
	}
}
