// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestReadSSEParsesEvents(t *testing.T) {
	input := ": comment\nretry: 1000\nevent: message_start\ndata: {\"a\":1}\n\n" +
		"data: line1\ndata: line2\n\n" +
		"id: 7\nevent: stop\ndata: [DONE]"

	var got []sseEvent
	err := readSSE(context.Background(), strings.NewReader(input), func(ev sseEvent) error {
		got = append(got, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("readSSE returned error: %v", err)
	}
	want := []sseEvent{
		{Event: "message_start", Data: []byte(`{"a":1}`)},
		{Event: "", Data: []byte("line1\nline2")},
		{Event: "stop", Data: []byte("[DONE]")},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %#v, want %#v", got, want)
	}
}

func TestReadSSEHandlesCRLFAndStop(t *testing.T) {
	input := "event: one\r\ndata: 1\r\n\r\nevent: two\r\ndata: 2\r\n\r\ndata: ignored\r\n\r\n"
	var got []sseEvent
	err := readSSE(context.Background(), strings.NewReader(input), func(ev sseEvent) error {
		got = append(got, ev)
		if ev.Event == "two" {
			return errSSEStop
		}
		return nil
	})
	if err != nil {
		t.Fatalf("readSSE returned error: %v", err)
	}
	want := []sseEvent{
		{Event: "one", Data: []byte("1")},
		{Event: "two", Data: []byte("2")},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %#v, want %#v", got, want)
	}
}

func TestReadSSEHandlesDispatchError(t *testing.T) {
	sentinel := errors.New("boom")
	err := readSSE(context.Background(), strings.NewReader("data: x\n\n"), func(sseEvent) error {
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want sentinel", err)
	}
}

func TestReadSSERejectsOversizedLine(t *testing.T) {
	input := "data: " + strings.Repeat("x", maxSSELineBytes) + "\n"
	err := readSSE(context.Background(), strings.NewReader(input), func(sseEvent) error {
		t.Fatal("handler should not be called")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "sse line exceeds") {
		t.Fatalf("err = %v, want sse line exceeds error", err)
	}
}

func TestReadSSEChecksContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := readSSE(ctx, strings.NewReader("data: x\n\n"), func(sseEvent) error {
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
