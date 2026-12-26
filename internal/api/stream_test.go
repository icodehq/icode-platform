// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/storage"
)

func makeEvent(sequence int64, kind events.Kind) events.Durable {
	return events.Durable{
		ID:        fmt.Sprintf("00000000-0000-0000-0000-%012d", sequence),
		SessionID: testSessionID,
		Sequence:  sequence,
		RunID:     testRunID,
		StepID:    testStepID,
		Kind:      kind,
		Payload:   json.RawMessage(`{"message":"event"}`),
		CreatedAt: testTime,
	}
}

func testStreamSession() storage.Session {
	return storage.Session{
		ID:           testSessionID,
		AgentID:      testAgentID,
		Title:        "stream test",
		Status:       "active",
		NextSequence: 1,
		CreatedAt:    testTime,
		UpdatedAt:    testTime,
	}
}

func TestStreamReplayWithCursors(t *testing.T) {
	allEvents := []events.Durable{
		makeEvent(1, events.KindAgentInput),
		makeEvent(2, events.KindModelOutput),
		makeEvent(3, events.KindRunFailed),
	}
	cases := []struct {
		name      string
		target    string
		headers   map[string]string
		wantSeq   []int64
		wantKinds []events.Kind
	}{
		{
			name:      "after query",
			target:    "/v1/sessions/" + testSessionID + "/stream?after=1",
			wantSeq:   []int64{2, 3},
			wantKinds: []events.Kind{events.KindModelOutput, events.KindRunFailed},
		},
		{
			name:      "default replay all",
			target:    "/v1/sessions/" + testSessionID + "/stream",
			wantSeq:   []int64{1, 2, 3},
			wantKinds: []events.Kind{events.KindAgentInput, events.KindModelOutput, events.KindRunFailed},
		},
		{
			name:      "last event id wins over after",
			target:    "/v1/sessions/" + testSessionID + "/stream?after=0",
			headers:   map[string]string{"Last-Event-ID": "2"},
			wantSeq:   []int64{3},
			wantKinds: []events.Kind{events.KindRunFailed},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{
				session: testStreamSession(),
				events:  append([]events.Durable(nil), allEvents...),
			}
			srv := newTestServer(t, store, Config{
				PollInterval:      time.Hour,
				HeartbeatInterval: time.Hour,
			}, nil)
			ts, cancel := newStreamServer(t, srv)
			resp := openStream(t, ts, tc.target, tc.headers)
			defer resp.Body.Close()
			if contentType := resp.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
				t.Errorf("Content-Type = %q", contentType)
			}

			frames := readSSEFrames(t, bufio.NewReader(resp.Body), len(tc.wantSeq))
			for i, frame := range frames {
				if frame.ID != fmt.Sprint(tc.wantSeq[i]) {
					t.Errorf("frame %d id = %q, want %d", i, frame.ID, tc.wantSeq[i])
				}
				if frame.Event != string(tc.wantKinds[i]) {
					t.Errorf("frame %d event = %q, want %q", i, frame.Event, tc.wantKinds[i])
				}
				var ev events.Durable
				if err := json.Unmarshal([]byte(frame.Data), &ev); err != nil {
					t.Fatalf("frame %d data: %v", i, err)
				}
				if ev.Sequence != tc.wantSeq[i] || ev.Kind != tc.wantKinds[i] || ev.SessionID != testSessionID {
					t.Errorf("frame %d event = %+v", i, ev)
				}
			}
			cancel()
		})
	}
}

func TestStreamRejectsBadRequests(t *testing.T) {
	cases := []struct {
		name       string
		target     string
		headers    map[string]string
		setup      func(*fakeStore)
		wantStatus int
		wantCode   string
	}{
		{
			name:       "invalid after",
			target:     "/v1/sessions/" + testSessionID + "/stream?after=abc",
			wantStatus: http.StatusBadRequest,
			wantCode:   "invalid_request",
		},
		{
			name:       "negative after",
			target:     "/v1/sessions/" + testSessionID + "/stream?after=-1",
			wantStatus: http.StatusBadRequest,
			wantCode:   "invalid_request",
		},
		{
			name:       "invalid last event id",
			target:     "/v1/sessions/" + testSessionID + "/stream",
			headers:    map[string]string{"Last-Event-ID": "nope"},
			wantStatus: http.StatusBadRequest,
			wantCode:   "invalid_request",
		},
		{
			name:       "invalid session id",
			target:     "/v1/sessions/nope/stream",
			wantStatus: http.StatusBadRequest,
			wantCode:   "invalid_request",
		},
		{
			name:       "unknown session",
			target:     "/v1/sessions/" + testSessionID + "/stream",
			setup:      func(s *fakeStore) { s.session = storage.Session{} },
			wantStatus: http.StatusNotFound,
			wantCode:   "session_not_found",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{session: testStreamSession()}
			if tc.setup != nil {
				tc.setup(store)
			}
			srv := newTestServer(t, store, Config{}, nil)
			rec := doRequest(t, srv.Handler(), http.MethodGet, tc.target, "", tc.headers)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if apiErr := decodeError(t, rec); apiErr.Code != tc.wantCode {
				t.Errorf("error = %+v, want code %q", apiErr, tc.wantCode)
			}
		})
	}
}

func TestStreamLiveFollow(t *testing.T) {
	store := &fakeStore{session: testStreamSession()}
	hub := NewWakeupHub()
	srv := newTestServer(t, store, Config{
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: time.Second,
	}, hub)
	ts, cancel := newStreamServer(t, srv)
	defer cancel()

	resp := openStream(t, ts, "/v1/sessions/"+testSessionID+"/stream", nil)
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)

	store.appendEvent(makeEvent(1, events.KindAgentInput))
	hub.Notify(testSessionID)
	frames := readSSEFrames(t, reader, 1)
	if frames[0].ID != "1" || frames[0].Event != string(events.KindAgentInput) {
		t.Fatalf("first live frame = %+v", frames[0])
	}

	store.appendEvent(makeEvent(2, events.KindModelOutput))
	hub.Notify(testSessionID)
	frames = readSSEFrames(t, reader, 1)
	if frames[0].ID != "2" || frames[0].Event != string(events.KindModelOutput) {
		t.Fatalf("second live frame = %+v", frames[0])
	}

	var ev events.Durable
	if err := json.Unmarshal([]byte(frames[0].Data), &ev); err != nil {
		t.Fatalf("decode live event: %v", err)
	}
	if ev.Sequence != 2 || ev.Kind != events.KindModelOutput {
		t.Errorf("live event = %+v", ev)
	}
}

func TestStreamPollsWithoutWakeup(t *testing.T) {
	store := &fakeStore{session: testStreamSession()}
	srv := newTestServer(t, store, Config{
		PollInterval:      10 * time.Millisecond,
		HeartbeatInterval: time.Hour,
	}, nil)
	ts, cancel := newStreamServer(t, srv)
	defer cancel()

	resp := openStream(t, ts, "/v1/sessions/"+testSessionID+"/stream", nil)
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)

	store.appendEvent(makeEvent(1, events.KindAgentInput))
	frames := readSSEFrames(t, reader, 1)
	if frames[0].ID != "1" {
		t.Fatalf("polled frame = %+v", frames[0])
	}
}

func TestStreamHeartbeat(t *testing.T) {
	store := &fakeStore{session: testStreamSession()}
	srv := newTestServer(t, store, Config{
		PollInterval:      time.Hour,
		HeartbeatInterval: 10 * time.Millisecond,
	}, nil)
	ts, cancel := newStreamServer(t, srv)
	defer cancel()

	resp := openStream(t, ts, "/v1/sessions/"+testSessionID+"/stream", nil)
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)
	for i := 0; i < 10; i++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read heartbeat: %v", err)
		}
		if strings.HasPrefix(line, ": ping") {
			return
		}
	}
	t.Fatal("did not receive SSE heartbeat")
}

func TestStreamReconnectFromLastEventID(t *testing.T) {
	store := &fakeStore{
		session: testStreamSession(),
		events: []events.Durable{
			makeEvent(1, events.KindAgentInput),
			makeEvent(2, events.KindModelOutput),
			makeEvent(3, events.KindRunFailed),
		},
	}
	srv := newTestServer(t, store, Config{
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	}, nil)
	ts, cancel := newStreamServer(t, srv)
	defer cancel()

	// First connection replays event 1 and then disconnects.
	resp := openStream(t, ts, "/v1/sessions/"+testSessionID+"/stream", nil)
	reader := bufio.NewReader(resp.Body)
	first := readSSEFrames(t, reader, 1)
	if first[0].ID != "1" {
		t.Fatalf("first frame = %+v", first[0])
	}
	resp.Body.Close()

	// Reconnect with Last-Event-ID replays only later events.
	resp = openStream(t, ts, "/v1/sessions/"+testSessionID+"/stream", map[string]string{
		"Last-Event-ID": first[0].ID,
	})
	defer resp.Body.Close()
	rest := readSSEFrames(t, bufio.NewReader(resp.Body), 2)
	want := []int64{2, 3}
	got := []int64{}
	for _, frame := range rest {
		var ev events.Durable
		if err := json.Unmarshal([]byte(frame.Data), &ev); err != nil {
			t.Fatal(err)
		}
		got = append(got, ev.Sequence)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed sequences = %v, want %v", got, want)
	}
}
