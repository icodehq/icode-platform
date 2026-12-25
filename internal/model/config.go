// SPDX-License-Identifier: AGPL-3.0-or-later

// Package model implements harness.ModelGateway adapters for model providers.
// Adapters translate between harness types and provider wire formats, stream
// ephemeral deltas, and classify errors. They do not retry or persist state.
package model

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	defaultUserAgent        = "icode-platform-model/0.1"
	defaultAnthropicVersion = "2023-06-01"
	defaultAnthropicMaxTok  = 4096
)

type config struct {
	baseURL          string
	apiKey           string
	httpClient       *http.Client
	headers          http.Header
	userAgent        string
	anthropicVersion string
	bearerAuth       bool
}

// Option configures a model adapter.
type Option func(*config)

// WithHTTPClient overrides the HTTP client (useful for tests and custom transports).
func WithHTTPClient(client *http.Client) Option {
	return func(c *config) {
		if client != nil {
			c.httpClient = client
		}
	}
}

// WithHeader sets an extra request header.
func WithHeader(key, value string) Option {
	return func(c *config) {
		if c.headers == nil {
			c.headers = make(http.Header)
		}
		c.headers.Set(key, value)
	}
}

// WithUserAgent overrides the User-Agent header.
func WithUserAgent(agent string) Option {
	return func(c *config) { c.userAgent = agent }
}

// WithAnthropicVersion overrides the anthropic-version header.
func WithAnthropicVersion(version string) Option {
	return func(c *config) { c.anthropicVersion = version }
}

// WithBearerAuth makes the Anthropic adapter send Authorization: Bearer instead
// of x-api-key, for Anthropic-compatible gateways that require it.
func WithBearerAuth() Option {
	return func(c *config) { c.bearerAuth = true }
}

func newConfig(baseURL, apiKey string, opts []Option) (config, error) {
	c := config{
		baseURL:          strings.TrimSpace(baseURL),
		apiKey:           apiKey,
		headers:          make(http.Header),
		userAgent:        defaultUserAgent,
		anthropicVersion: defaultAnthropicVersion,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	if c.baseURL == "" {
		return config{}, errors.New("base URL is required")
	}
	if c.httpClient == nil {
		c.httpClient = defaultHTTPClient()
	}
	if c.userAgent == "" {
		c.userAgent = defaultUserAgent
	}
	if c.anthropicVersion == "" {
		c.anthropicVersion = defaultAnthropicVersion
	}
	return c, nil
}

func (c config) cloneHeaders() http.Header {
	h := make(http.Header, len(c.headers)+4)
	for key, values := range c.headers {
		for _, v := range values {
			h.Add(key, v)
		}
	}
	return h
}

func defaultHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
			ExpectContinueTimeout: time.Second,
			IdleConnTimeout:       90 * time.Second,
			MaxIdleConns:          100,
		},
		// No total Client.Timeout: streams are bounded by the request context.
	}
}

func openAIEndpoint(baseURL string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return "", errors.New("base URL is required")
	}
	if strings.HasSuffix(base, "/chat/completions") {
		return base, nil
	}
	return base + "/chat/completions", nil
}

func anthropicEndpoint(baseURL string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return "", errors.New("base URL is required")
	}
	switch {
	case strings.HasSuffix(base, "/v1/messages"):
		return base, nil
	case strings.HasSuffix(base, "/v1"):
		return base + "/messages", nil
	default:
		return base + "/v1/messages", nil
	}
}
