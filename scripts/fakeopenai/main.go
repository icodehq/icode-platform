// SPDX-License-Identifier: AGPL-3.0-or-later

// Command fakeopenai is a deterministic OpenAI-compatible streaming endpoint
// used by the local P1 demo and development smoke tests. It is not part of the
// production architecture.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "listen address")
	delay := flag.Duration("delay", 500*time.Millisecond, "delay before finishing normal requests")
	slowDelay := flag.Duration("slow-delay", 5*time.Second, "delay for the first [slow] request")
	flag.Parse()

	var (
		requestCount atomic.Int64
		slowSeen     atomic.Bool
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/chat/completions") {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "read request body", http.StatusBadRequest)
			return
		}
		slow := strings.Contains(string(body), "[slow]")
		n := requestCount.Add(1)
		fmt.Printf("chat request n=%d slow=%t path=%s\n", n, slow, r.URL.Path)

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")

		firstContent := "demo "
		finalContent := "world"
		if slow {
			firstContent = "recovering "
			finalContent = "after restart"
		}

		wroteFirst := false
		if slow && slowSeen.CompareAndSwap(false, true) {
			fmt.Println("slow request received")
			if !writeChunk(w, flusher, contentChunk(firstContent)) {
				return
			}
			wroteFirst = true
			timer := time.NewTimer(*slowDelay)
			select {
			case <-timer.C:
			case <-r.Context().Done():
				timer.Stop()
				fmt.Println("slow request canceled")
				return
			}
		} else {
			if slow {
				fmt.Println("slow retry fast")
			}
			if !wroteFirst {
				if !writeChunk(w, flusher, contentChunk(firstContent)) {
					return
				}
				wroteFirst = true
				if !slow {
					timer := time.NewTimer(*delay)
					select {
					case <-timer.C:
					case <-r.Context().Done():
						timer.Stop()
						fmt.Println("request canceled")
						return
					}
				}
			}
		}

		if !writeChunk(w, flusher, contentChunk(finalContent)) {
			return
		}
		_ = writeChunk(w, flusher, finishChunks())
	})

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}
	fmt.Printf("listening on http://%s\n", ln.Addr().String())
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve: %v", err)
	}
}

func contentChunk(content string) string {
	payload, _ := json.Marshal(map[string]any{
		"choices": []map[string]any{{
			"delta": map[string]string{"content": content},
		}},
	})
	return "data: " + string(payload) + "\n\n"
}

func finishChunks() string {
	finish, _ := json.Marshal(map[string]any{
		"choices": []map[string]any{{
			"delta":         map[string]any{},
			"finish_reason": "stop",
		}},
		"usage": map[string]int{
			"prompt_tokens":     5,
			"completion_tokens": 3,
		},
	})
	return "data: " + string(finish) + "\n\n" + "data: [DONE]\n\n"
}

func writeChunk(w http.ResponseWriter, flusher http.Flusher, raw string) bool {
	if _, err := io.WriteString(w, raw); err != nil {
		return false
	}
	flusher.Flush()
	return true
}
