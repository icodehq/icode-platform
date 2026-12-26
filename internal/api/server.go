// SPDX-License-Identifier: AGPL-3.0-or-later

// Package api serves the stateless HTTP and SSE API. It reads and writes only
// the Postgres execution store; it never calls workers directly.
package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/icodehq/icode-platform/internal/buildinfo"
	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

const (
	// DefaultPollInterval is the SSE fallback polling interval.
	DefaultPollInterval = time.Second
	// DefaultHeartbeatInterval is the SSE keepalive interval.
	DefaultHeartbeatInterval = 15 * time.Second
	// DefaultShutdownGrace is the API drain timeout.
	DefaultShutdownGrace = 10 * time.Second

	defaultEventBatchSize = storage.DefaultEventLimit
)

// Store is the execution-store surface needed by the API server.
type Store interface {
	CreateAgent(ctx context.Context, name string, cfg harness.AgentConfig) (storage.Agent, error)
	GetAgent(ctx context.Context, id string) (storage.Agent, error)
	CreateSession(ctx context.Context, agentID, title string) (storage.Session, error)
	GetSession(ctx context.Context, id string) (storage.Session, error)
	SubmitInput(ctx context.Context, sessionID string, input harness.AgentInputPayload, idempotencyKey string) (storage.InputResult, error)
	ListEvents(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]events.Durable, error)
}

// Config configures the HTTP/SSE server.
type Config struct {
	PollInterval      time.Duration
	HeartbeatInterval time.Duration
	EventBatchSize    int
	ShutdownGrace     time.Duration
}

func (c Config) withDefaults() (Config, error) {
	if c.PollInterval == 0 {
		c.PollInterval = DefaultPollInterval
	}
	if c.PollInterval < 0 {
		return Config{}, errors.New("poll interval must be positive")
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.HeartbeatInterval < 0 {
		return Config{}, errors.New("heartbeat interval must be positive")
	}
	if c.EventBatchSize == 0 {
		c.EventBatchSize = defaultEventBatchSize
	}
	if c.EventBatchSize < 1 || c.EventBatchSize > storage.MaxEventLimit {
		return Config{}, fmt.Errorf("event batch size must be between 1 and %d", storage.MaxEventLimit)
	}
	if c.ShutdownGrace == 0 {
		c.ShutdownGrace = DefaultShutdownGrace
	}
	if c.ShutdownGrace < 0 {
		return Config{}, errors.New("shutdown grace must be positive")
	}
	return c, nil
}

// Deps are the server's dependencies.
type Deps struct {
	Store    Store
	Logger   *slog.Logger
	Hub      *WakeupHub
	Listener WakeupListener
}

// Server is the stateless HTTP/SSE API.
type Server struct {
	cfg      Config
	store    Store
	logger   *slog.Logger
	hub      *WakeupHub
	listener WakeupListener
	handler  http.Handler
}

// New constructs an API server and its HTTP handler.
func New(cfg Config, deps Deps) (*Server, error) {
	if deps.Store == nil {
		return nil, errors.New("api store is required")
	}
	normalized, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	hub := deps.Hub
	if hub == nil {
		hub = NewWakeupHub()
	}
	s := &Server{
		cfg:      normalized,
		store:    deps.Store,
		logger:   logger,
		hub:      hub,
		listener: deps.Listener,
	}
	s.handler = s.middleware(s.routes())
	return s, nil
}

// Handler returns the HTTP handler, primarily for tests.
func (s *Server) Handler() http.Handler { return s.handler }

// Run serves HTTP until ctx is canceled, then drains requests and stops
// background listeners.
func (s *Server) Run(ctx context.Context, addr string) error {
	if s == nil {
		return errors.New("api server is nil")
	}
	if strings.TrimSpace(addr) == "" {
		return errors.New("HTTP address is required")
	}

	baseCtx, cancelBase := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelBase()
	listenerCtx, cancelListener := context.WithCancel(baseCtx)
	defer cancelListener()

	var listenerWG sync.WaitGroup
	if s.listener != nil {
		listenerWG.Add(1)
		go func() {
			defer listenerWG.Done()
			err := s.listener.Run(listenerCtx)
			if err != nil && listenerCtx.Err() == nil {
				s.logger.Error("stream listener stopped", "error", err)
			}
		}()
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		cancelBase()
		cancelListener()
		listenerWG.Wait()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	srv := &http.Server{
		Handler:           s.handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      0, // SSE responses are long-lived.
		IdleTimeout:       120 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return baseCtx
		},
	}
	s.logger.Info("api server starting", "addr", ln.Addr().String())
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		s.logger.Info("api server draining", "grace", s.cfg.ShutdownGrace.String())
		cancelBase()
		cancelListener()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), s.cfg.ShutdownGrace)
		err := srv.Shutdown(shutdownCtx)
		shutdownCancel()
		if err != nil {
			_ = srv.Close()
			listenerWG.Wait()
			return fmt.Errorf("shutdown api server: %w", err)
		}
		listenerWG.Wait()
		s.logger.Info("api server stopped")
		return nil
	case err := <-serveErr:
		cancelBase()
		cancelListener()
		listenerWG.Wait()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve api: %w", err)
	}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/agents", s.handleCreateAgent)
	mux.HandleFunc("POST /v1/sessions", s.handleCreateSession)
	mux.HandleFunc("POST /v1/sessions/{id}/input", s.handleSubmitInput)
	mux.HandleFunc("GET /v1/sessions/{id}/stream", s.handleStream)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /api/v1/meta", s.handleMeta)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, "not_found", "route not found")
	})
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleMeta(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"name":        "icode-platform",
		"version":     buildinfo.Version,
		"commit":      buildinfo.Commit,
		"date":        buildinfo.Date,
		"api_version": "v1",
	})
}

type requestIDKey struct{}

func requestIDFrom(r *http.Request) string {
	id, _ := r.Context().Value(requestIDKey{}).(string)
	return id
}

func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if requestID == "" || len(requestID) > 128 {
			requestID = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", requestID)
		r = r.WithContext(context.WithValue(r.Context(), requestIDKey{}, requestID))

		rec := &statusRecorder{ResponseWriter: w}
		started := time.Now()
		defer func() {
			if recovered := recover(); recovered != nil {
				s.logger.Error("panic recovered", "request_id", requestID, "panic", fmt.Sprint(recovered))
				if rec.status == 0 {
					writeError(rec, r, http.StatusInternalServerError, "internal_error", "internal server error")
				}
			}
			s.logger.Info("http request",
				"request_id", requestID,
				"method", r.Method,
				"path", r.URL.Path,
				"status", rec.statusCode(),
				"duration_ms", time.Since(started).Milliseconds(),
			)
		}()
		next.ServeHTTP(rec, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status != 0 {
		return
	}
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(data)
}

func (r *statusRecorder) Flush() {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	if flusher, ok := r.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *statusRecorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
