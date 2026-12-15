package web

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

var sseKeepaliveInterval = 15 * time.Second

func isValidSSETopic(topic string) bool {
	switch topic {
	case events.TopicJobs, events.TopicLive, events.TopicClips, events.TopicArchives:
		return true
	default:
		return false
	}
}

func (s *Server) requireSSEAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.currentUser(r) == nil {
			http.Error(w, "Twitch sign-in required", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	user := s.currentUser(r)
	if user == nil {
		http.Error(w, "Twitch sign-in required", http.StatusUnauthorized)
		return
	}

	topic := strings.TrimSpace(r.URL.Query().Get("topic"))
	if !isValidSSETopic(topic) {
		http.Error(w, "Invalid or missing SSE topic", http.StatusBadRequest)
		return
	}

	if topic == events.TopicJobs && !user.IsAdmin {
		http.Error(w, "Forbidden: admin access required for jobs stream", http.StatusForbidden)
		return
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

	ctx := r.Context()
	ch := bus.Subscribe(ctx, topic)
	metrics.SSEActiveClients.WithLabelValues(topic).Inc()
	defer metrics.SSEActiveClients.WithLabelValues(topic).Dec()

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
				s.logger.Warn("sse marshal event failed", "topic", topic, "event_type", evt.Type, "error", err)
				continue
			}
			if err := writeSSEFrame(w, evt.Type, dataBytes); err != nil {
				return
			}
			flushSSE(w, rc)
		}
	}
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
