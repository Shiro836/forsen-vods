package web

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

var sseKeepaliveInterval = 15 * time.Second

func isValidSSETopic(topic string) bool {
	switch topic {
	case events.TopicJobs, events.TopicLive, events.TopicClips, events.TopicArchives, events.TopicLinks, events.TopicChat:
		return true
	default:
		return false
	}
}

// parseSSETopics parses a comma-separated list of valid, deduplicated SSE topics.
// Returns false if raw is empty or contains any unknown topic.
func parseSSETopics(raw string) ([]string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, false
	}
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	topics := make([]string, 0, len(parts))
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t == "" || !isValidSSETopic(t) {
			return nil, false
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		topics = append(topics, t)
	}
	if len(topics) == 0 {
		return nil, false
	}
	return topics, true
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	user := s.currentUser(r)
	if user == nil {
		http.Error(w, "Twitch sign-in required", http.StatusUnauthorized)
		return
	}

	topics, ok := parseSSETopics(r.URL.Query().Get("topic"))
	if !ok {
		http.Error(w, "Invalid or missing SSE topic", http.StatusBadRequest)
		return
	}

	for _, t := range topics {
		if t == events.TopicJobs && !user.HasAdmin() {
			http.Error(w, "Forbidden: admin access required for jobs stream", http.StatusForbidden)
			return
		}
	}

	bus := s.getEventBus()
	if bus == nil {
		http.Error(w, "Event stream unavailable", http.StatusServiceUnavailable)
		return
	}

	scope := make(map[string]string)
	for key, vals := range r.URL.Query() {
		if key == "topic" || len(vals) == 0 {
			continue
		}
		if val := strings.TrimSpace(vals[0]); val != "" {
			scope[key] = val
		}
	}

	for _, t := range topics {
		if t == events.TopicChat && scope["archive_id"] == "" {
			http.Error(w, "archive_id is required for chat stream", http.StatusBadRequest)
			return
		}
	}

	ctx := r.Context()
	for _, t := range topics {
		metrics.SSEActiveClients.WithLabelValues(t).Inc()
		defer metrics.SSEActiveClients.WithLabelValues(t).Dec()
	}

	var ch <-chan events.Event
	if len(topics) == 1 {
		ch = bus.Subscribe(ctx, topics[0])
	} else {
		ch = subscribeMultiTopics(ctx, bus, topics)
	}

	rc := http.NewResponseController(w)
	// Disable any server WriteTimeout on long-lived SSE streams where supported.
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if _, err := io.WriteString(w, ": connected\n\n"); err != nil {
		return
	}
	flushSSE(w, rc)

	keepalive := time.NewTicker(sseKeepaliveInterval)
	defer keepalive.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-keepalive.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flushSSE(w, rc)
		case evt, ok := <-ch:
			if !ok {
				return
			}

			if evt.UserID != "" && !strings.EqualFold(evt.UserID, user.Login) {
				continue
			}
			if !matchScope(scope, evt.Scope) {
				continue
			}
			dataBytes, err := marshalSSEData(evt.Data)
			if err != nil {
				s.logger.Warn("sse marshal event failed", "topics", topics, "event_type", evt.Type, "error", err)
				continue
			}
			if err := writeSSEFrame(w, evt.Type, dataBytes); err != nil {
				return
			}
			flushSSE(w, rc)
		}
	}
}

func subscribeMultiTopics(ctx context.Context, bus *events.Bus, topics []string) <-chan events.Event {
	merged := make(chan events.Event, 64)
	var wg sync.WaitGroup
	for _, topic := range topics {
		sub := bus.Subscribe(ctx, topic)
		wg.Add(1)
		go func(src <-chan events.Event) {
			defer wg.Done()
			for evt := range src {
				select {
				case merged <- evt:
				case <-ctx.Done():
					return
				}
			}
		}(sub)
	}
	go func() {
		wg.Wait()
		close(merged)
	}()
	return merged
}

func matchScope(reqScope, evtScope map[string]string) bool {
	if len(reqScope) == 0 {
		return true
	}
	for k, want := range reqScope {
		got, ok := evtScope[k]
		if !ok || got != want {
			return false
		}
	}
	return true
}

func marshalSSEData(data any) ([]byte, error) {
	if data == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(data)
}

func writeSSEFrame(w io.Writer, eventType string, data []byte) error {
	cleanType := strings.NewReplacer("\r", "", "\n", "").Replace(strings.TrimSpace(eventType))
	if cleanType != "" {
		if _, err := fmt.Fprintf(w, "event: %s\n", cleanType); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
		return err
	}
	return nil
}

func flushSSE(w http.ResponseWriter, rc *http.ResponseController) {
	if err := rc.Flush(); err == nil {
		return
	}
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
}
