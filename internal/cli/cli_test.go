// SPDX-License-Identifier: AGPL-3.0-or-later

package cli

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/icodehq/icode-platform/internal/buildinfo"
	"github.com/icodehq/icode-platform/internal/config"
	"github.com/icodehq/icode-platform/internal/harness"
)

func envMap(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestVersionCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"version"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr = %q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), buildinfo.String()) {
		t.Errorf("stdout = %q, want build info %q", stdout.String(), buildinfo.String())
	}
}

func TestHelpAndUnknownCommands(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"help"}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("help exit code = %d", code)
	}
	if !strings.Contains(stdout.String(), "Usage: icoded") {
		t.Errorf("help output = %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run(context.Background(), nil, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("no-args exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "Usage: icoded") {
		t.Errorf("no-args stderr = %q", stderr.String())
	}

	stderr.Reset()
	if code := Run(context.Background(), []string{"nope"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("unknown exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "unknown command") {
		t.Errorf("unknown stderr = %q", stderr.String())
	}
}

func TestNotImplementedCommands(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"maintenance"}, nil, &stdout, &stderr); code != 1 {
		t.Errorf("maintenance exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "not implemented") {
		t.Errorf("maintenance stderr = %q", stderr.String())
	}
}

func TestAPIRequiresDatabaseURL(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"api"}, envMap(nil), &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "ICODE_DATABASE_URL") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

func TestMigrateRequiresDatabaseURL(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"migrate"}, envMap(nil), &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "ICODE_DATABASE_URL") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

func TestWorkerValidatesConfigBeforeConnecting(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"worker"}, envMap(map[string]string{
		"ICODE_DATABASE_URL":   "postgres://localhost/icode",
		"ICODE_NODE_ID":        "node-1",
		"ICODE_MODEL_PROVIDER": "bogus",
		"ICODE_MODEL_BASE_URL": "http://localhost:11434/v1",
	}), &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "ICODE_MODEL_PROVIDER") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

func TestBuildModelGateway(t *testing.T) {
	if _, err := buildModelGateway(config.ModelConfig{
		Provider: config.ProviderOpenAICompatible,
		BaseURL:  "http://localhost:11434/v1",
	}); err != nil {
		t.Errorf("openai_compatible: %v", err)
	}
	if _, err := buildModelGateway(config.ModelConfig{
		Provider:         config.ProviderAnthropic,
		BaseURL:          "https://example.test",
		AnthropicVersion: "2024-01-01",
		BearerAuth:       true,
	}); err != nil {
		t.Errorf("anthropic: %v", err)
	}
	if _, err := buildModelGateway(config.ModelConfig{Provider: "bogus"}); err == nil {
		t.Fatal("expected error for unknown provider")
	}
}

func TestNewWorkerIDIsUnique(t *testing.T) {
	first := newWorkerID("node-a")
	second := newWorkerID("node-a")
	if first == second {
		t.Fatalf("worker IDs collided: %q", first)
	}
	for _, id := range []string{first, second} {
		if !strings.HasPrefix(id, "node-a-") {
			t.Errorf("worker ID %q does not include node ID", id)
		}
	}
}

func TestEmptyToolboxExposesNoTools(t *testing.T) {
	toolbox := emptyToolbox{}
	env := harness.ToolEnv{}
	call := harness.ToolCall{CallID: "c1", Name: "shell"}
	defs, err := toolbox.Definitions(context.Background(), env)
	if err != nil || len(defs) != 0 {
		t.Fatalf("Definitions = %v, %v; want empty", defs, err)
	}
	auth, err := toolbox.Authorize(context.Background(), env, call)
	if err != nil || auth.Kind != harness.AuthorizationDeny {
		t.Fatalf("Authorize = %+v, %v; want deny", auth, err)
	}
	result, err := toolbox.Execute(context.Background(), env, call, nil)
	if err != nil || result.Status != harness.ToolResultDenied {
		t.Fatalf("Execute = %+v, %v; want denied", result, err)
	}
}
