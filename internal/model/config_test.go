// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"net/http"
	"testing"
)

func TestOpenAIEndpoint(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"https://api.openai.com/v1", "https://api.openai.com/v1/chat/completions"},
		{"https://api.openai.com/v1/", "https://api.openai.com/v1/chat/completions"},
		{"https://gateway.local/chat/completions", "https://gateway.local/chat/completions"},
		{"https://ollama.local:11434/v1/", "https://ollama.local:11434/v1/chat/completions"},
	}
	for _, tc := range cases {
		got, err := openAIEndpoint(tc.in)
		if err != nil {
			t.Fatalf("openAIEndpoint(%q): %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("openAIEndpoint(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestAnthropicEndpoint(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"https://api.anthropic.com", "https://api.anthropic.com/v1/messages"},
		{"https://api.anthropic.com/", "https://api.anthropic.com/v1/messages"},
		{"https://api.anthropic.com/v1", "https://api.anthropic.com/v1/messages"},
		{"https://api.anthropic.com/v1/", "https://api.anthropic.com/v1/messages"},
		{"https://gateway.local/v1/messages", "https://gateway.local/v1/messages"},
	}
	for _, tc := range cases {
		got, err := anthropicEndpoint(tc.in)
		if err != nil {
			t.Fatalf("anthropicEndpoint(%q): %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("anthropicEndpoint(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestNewConfigDefaultsAndOptions(t *testing.T) {
	cfg, err := newConfig("https://example.test/v1/", "key", nil)
	if err != nil {
		t.Fatalf("newConfig: %v", err)
	}
	if cfg.httpClient == nil || cfg.httpClient.Timeout != 0 {
		t.Errorf("default http client = %+v, want non-nil with no total timeout", cfg.httpClient)
	}
	if cfg.userAgent != defaultUserAgent {
		t.Errorf("userAgent = %q, want %q", cfg.userAgent, defaultUserAgent)
	}
	if cfg.anthropicVersion != defaultAnthropicVersion {
		t.Errorf("anthropicVersion = %q, want %q", cfg.anthropicVersion, defaultAnthropicVersion)
	}
	if cfg.headers == nil {
		t.Error("headers = nil, want empty map")
	}

	customClient := &http.Client{}
	cfg, err = newConfig("https://example.test", "key", []Option{
		WithHTTPClient(customClient),
		WithUserAgent("ua"),
		WithAnthropicVersion("2024-01-01"),
		WithBearerAuth(),
		WithHeader("X-Test", "1"),
		WithUserAgent(""),
	})
	if err != nil {
		t.Fatalf("newConfig: %v", err)
	}
	if cfg.httpClient != customClient {
		t.Error("WithHTTPClient did not apply")
	}
	if cfg.userAgent != defaultUserAgent {
		t.Errorf("empty user agent should fall back to default, got %q", cfg.userAgent)
	}
	if cfg.anthropicVersion != "2024-01-01" || !cfg.bearerAuth || cfg.headers.Get("X-Test") != "1" {
		t.Errorf("options not applied: %+v", cfg)
	}

	if _, err := newConfig("   ", "key", nil); err == nil {
		t.Fatal("expected error for empty base URL")
	}
}
