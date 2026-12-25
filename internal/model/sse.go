// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	maxSSELineBytes  = 1 << 20 // 1 MiB
	maxSSEEventBytes = 4 << 20 // 4 MiB
)

var errSSEStop = errors.New("sse stop")

type sseEvent struct {
	Event string
	Data  []byte
}

// readSSE reads Server-Sent Events and invokes handle for each complete event.
// Returning errSSEStop from handle ends reading without error.
func readSSE(ctx context.Context, r io.Reader, handle func(sseEvent) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSELineBytes)

	var (
		event    string
		data     []byte
		haveData bool
	)

	dispatch := func() error {
		if !haveData {
			event = ""
			return nil
		}
		ev := sseEvent{Event: event, Data: append([]byte(nil), data...)}
		event = ""
		data = nil
		haveData = false
		return handle(ev)
	}

	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			if err := dispatch(); err != nil {
				if errors.Is(err, errSSEStop) {
					return nil
				}
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if !found {
			field = line
			value = ""
		} else {
			value = strings.TrimPrefix(value, " ")
		}
		switch field {
		case "event":
			event = value
		case "data":
			if haveData {
				data = append(data, '\n')
			}
			if len(data)+len(value) > maxSSEEventBytes {
				return fmt.Errorf("sse event exceeds %d bytes", maxSSEEventBytes)
			}
			data = append(data, value...)
			haveData = true
		default:
			// id, retry, and unknown fields are ignored.
		}
	}
	if err := scanner.Err(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("sse line exceeds %d bytes", maxSSELineBytes)
		}
		return fmt.Errorf("read sse: %w", err)
	}
	if err := dispatch(); err != nil {
		if errors.Is(err, errSSEStop) {
			return nil
		}
		return err
	}
	return nil
}
