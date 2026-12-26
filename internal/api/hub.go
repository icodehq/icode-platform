// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import "sync"

// WakeupHub fans out best-effort "session has new events" hints to local SSE
// subscribers. A hint is not data; subscribers always reload durable events
// from Postgres.
type WakeupHub struct {
	mu   sync.Mutex
	subs map[string]map[chan struct{}]struct{}
}

// NewWakeupHub constructs an empty hub.
func NewWakeupHub() *WakeupHub {
	return &WakeupHub{subs: make(map[string]map[chan struct{}]struct{})}
}

// Subscribe registers a wakeup channel for sessionID. The returned cancel func
// is idempotent.
func (h *WakeupHub) Subscribe(sessionID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	if h.subs == nil {
		h.subs = make(map[string]map[chan struct{}]struct{})
	}
	if h.subs[sessionID] == nil {
		h.subs[sessionID] = make(map[chan struct{}]struct{})
	}
	h.subs[sessionID][ch] = struct{}{}
	h.mu.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subs[sessionID], ch)
			if len(h.subs[sessionID]) == 0 {
				delete(h.subs, sessionID)
			}
			h.mu.Unlock()
		})
	}
}

// Notify wakes every subscriber for sessionID without blocking. Extra
// wakeups may be coalesced.
func (h *WakeupHub) Notify(sessionID string) {
	if h == nil || sessionID == "" {
		return
	}
	h.mu.Lock()
	for ch := range h.subs[sessionID] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	h.mu.Unlock()
}
