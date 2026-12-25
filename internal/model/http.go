// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/icodehq/icode-platform/internal/harness"
)

const (
	maxErrorBodyBytes   = 64 << 10 // 64 KiB
	maxJSONResponseSize = 32 << 20 // 32 MiB
)

func postJSON(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	headers http.Header,
	body []byte,
) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	for key, values := range headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := client.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, &harness.ModelError{
			Code:      "transport_error",
			Message:   "model request failed",
			Retryable: true,
			Err:       err,
		}
	}
	return resp, nil
}

type providerErrorEnvelope struct {
	Error json.RawMessage `json:"error"`
}

type providerErrorDetail struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func readHTTPError(resp *http.Response, provider string) error {
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))

	code := fmt.Sprintf("%s_http_%d", provider, resp.StatusCode)
	message := truncateMessage(strings.TrimSpace(string(body)))

	var env providerErrorEnvelope
	if len(body) > 0 && json.Unmarshal(body, &env) == nil && len(env.Error) > 0 {
		var detail providerErrorDetail
		if json.Unmarshal(env.Error, &detail) == nil {
			if detail.Code != "" {
				code = detail.Code
			} else if detail.Type != "" {
				code = detail.Type
			}
			if detail.Message != "" {
				message = truncateMessage(detail.Message)
			}
		} else {
			var text string
			if json.Unmarshal(env.Error, &text) == nil && text != "" {
				message = truncateMessage(text)
			}
		}
	}
	if message == "" {
		message = resp.Status
	}
	return &harness.ModelError{
		Code:      code,
		Message:   message,
		Retryable: isRetryableHTTPStatus(resp.StatusCode),
	}
}

func isRetryableHTTPStatus(status int) bool {
	switch {
	case status == http.StatusRequestTimeout,
		status == http.StatusTooEarly,
		status == http.StatusTooManyRequests:
		return true
	case status >= 500 && status <= 599:
		return true
	default:
		return false
	}
}

func invalidResponse(provider, message string) error {
	return &harness.ModelError{
		Code:      "invalid_response",
		Message:   provider + ": " + message,
		Retryable: true,
	}
}

func truncateMessage(s string) string {
	const maxMessageBytes = 4096
	if len(s) <= maxMessageBytes {
		return s
	}
	return s[:maxMessageBytes]
}

func isJSONObject(raw []byte) bool {
	if len(raw) == 0 || !json.Valid(raw) {
		return false
	}
	var obj map[string]json.RawMessage
	return json.Unmarshal(raw, &obj) == nil && obj != nil
}

// hasJSONError reports whether raw carries a non-null error payload.
func hasJSONError(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func emitPart(onPart func(harness.StreamPart), part harness.StreamPart) {
	if onPart != nil {
		onPart(part)
	}
}

func textFromBlocks(blocks []harness.ContentBlock) string {
	var parts []string
	for _, block := range blocks {
		if block.Type == harness.ContentTypeText && block.Text != "" {
			parts = append(parts, block.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// toolResultText renders a canonical tool result as plain text for providers
// that carry tool results as strings.
func toolResultText(block harness.ContentBlock) string {
	switch block.Status {
	case string(harness.ToolResultError), string(harness.ToolResultDenied):
		if block.Error != "" {
			return block.Error
		}
		if block.Status != "" {
			return block.Status
		}
	}
	if len(block.Output) > 0 {
		var text string
		if json.Unmarshal(block.Output, &text) == nil {
			return text
		}
		return string(block.Output)
	}
	if block.Error != "" {
		return block.Error
	}
	return block.Text
}
