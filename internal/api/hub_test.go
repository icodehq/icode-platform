// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"testing"
	"time"
)

func TestWakeupHub(t *testing.T) {
	hub := NewWakeupHub()
	ch1, cancel1 := hub.Subscribe("session-1")
	ch2, cancel2 := hub.Subscribe("session-1")
	other, cancelOther := hub.Subscribe("session-2")
	defer cancel2()
	defer cancelOther()

	hub.Notify("session-1")
	for i, ch := range []<-chan struct{}{ch1, ch2} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("subscriber %d did not receive wakeup", i)
		}
	}
	select {
	case <-other:
		t.Fatal("unrelated subscriber received wakeup")
	default:
	}

	// Repeated notifications coalesce into one buffered signal.
	hub.Notify("session-1")
	hub.Notify("session-1")
	select {
	case <-ch1:
	case <-time.After(time.Second):
		t.Fatal("subscriber did not receive coalesced wakeup")
	}
	select {
	case <-ch1:
		t.Fatal("expected coalesced wakeup, got duplicate")
	default:
	}

	// Unsubscribe is idempotent and removes the subscriber.
	select {
	case <-ch2:
	default:
	}
	cancel1()
	cancel1()
	hub.Notify("session-1")
	select {
	case <-ch2:
	case <-time.After(time.Second):
		t.Fatal("remaining subscriber did not receive wakeup")
	}
	select {
	case <-ch1:
		t.Fatal("canceled subscriber received wakeup")
	default:
	}

	var nilHub *WakeupHub
	nilHub.Notify("session-1")
}
