package web

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultSSEGlobalLimit = 500
	defaultSSEUserLimit   = 16
	defaultSSEIPLimit     = 12
	sseWriteDeadline      = 30 * time.Second
)

var sseKeepaliveInterval = 15 * time.Second

type sseDelivery struct {
	topic string
	evt   events.Event
}

// sseConnLimiter caps concurrent SSE streams globally, per authenticated user, and per unauthenticated IP.
type sseConnLimiter struct {
	mu          sync.Mutex
	globalMax   int
	userMax     int
	ipMax       int
	globalCount int
	byUser      map[string]int
	byIP        map[string]int
}

func newSSEConnLimiter(globalMax, userMax, ipMax int) *sseConnLimiter {
	return &sseConnLimiter{
		globalMax: globalMax,
		userMax:   userMax,
		ipMax:     ipMax,
		byUser:    make(map[string]int),
		byIP:      make(map[string]int),
	}
}

func (l *sseConnLimiter) publishMetricsLocked() {
	metrics.OnlineVisitors.WithLabelValues("twitch").Set(float64(len(l.byUser)))
	metrics.OnlineVisitors.WithLabelValues("guest").Set(float64(len(l.byIP)))
	metrics.SSEActiveConnections.Set(float64(l.globalCount))
}

func (l *sseConnLimiter) Acquire(userID, clientIP string) (release func(), ok bool) {
	if l == nil {
		return func() {}, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.globalMax > 0 && l.globalCount >= l.globalMax {
		return nil, false
	}
	if userID != "" {
		if l.userMax > 0 && l.byUser[userID] >= l.userMax {
			return nil, false
		}
		l.byUser[userID]++
	} else if clientIP != "" {
		if l.ipMax > 0 && l.byIP[clientIP] >= l.ipMax {
			return nil, false
		}
		l.byIP[clientIP]++
	}
	l.globalCount++
	l.publishMetricsLocked()

	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.globalCount--
			if userID != "" {
				l.byUser[userID]--
				if l.byUser[userID] <= 0 {
					delete(l.byUser, userID)
				}
			} else if clientIP != "" {
				l.byIP[clientIP]--
				if l.byIP[clientIP] <= 0 {
					delete(l.byIP, clientIP)
				}
			}
			l.publishMetricsLocked()
		})
	}, true
}

func isValidSSETopic(topic string) bool {
	switch topic {
	case events.TopicJobs,
		events.TopicLive,
		events.TopicClips,
		events.TopicArchives,
		events.TopicLinks,
		events.TopicChat,
		events.TopicMetrics,
		events.TopicPermissions:
		return true
	default:
		return false
	}
}

func isAdminSSETopic(topic string) bool {
	return topic == events.TopicPermissions
}

func isModSSETopic(topic string) bool {
	return topic == events.TopicJobs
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

func clientIPFromRequest(r *http.Request) string {
	remoteHost := strings.TrimSpace(r.RemoteAddr)
	if host, _, err := net.SplitHostPort(remoteHost); err == nil && host != "" {
		remoteHost = host
	}
	if addr, err := netip.ParseAddr(remoteHost); err == nil && (addr.IsLoopback() || addr.IsPrivate()) {
		if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
			if parsed, pErr := netip.ParseAddr(realIP); pErr == nil {
				return parsed.String()
			}
		}
	}
	return remoteHost
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	topics, ok := parseSSETopics(r.URL.Query().Get("topic"))
	if !ok {
		metrics.SSEConnectionsTotal.WithLabelValues("rejected_bad_request").Inc()
		http.Error(w, "Invalid or missing SSE topic", http.StatusBadRequest)
		return
	}

	hasAdminTopic := false
	hasModTopic := false
	subscribedPermissions := false
	for _, t := range topics {
		if isAdminSSETopic(t) {
			hasAdminTopic = true
		}
		if isModSSETopic(t) {
			hasModTopic = true
		}
		if t == events.TopicPermissions {
			subscribedPermissions = true
		}
	}

	var user *SessionUser
	if hasAdminTopic || hasModTopic {
		// Privileged topics hydrate live roles from PostgreSQL.
		user = s.currentUser(r)
		if user == nil {
			metrics.SSEConnectionsTotal.WithLabelValues("rejected_auth").Inc()
			http.Error(w, "Twitch sign-in required", http.StatusUnauthorized)
			return
		}
		if hasAdminTopic && !user.HasAdmin() {
			metrics.SSEConnectionsTotal.WithLabelValues("rejected_auth").Inc()
			http.Error(w, "Forbidden: admin access required for requested stream", http.StatusForbidden)
			return
		}
		if hasModTopic && !user.HasMod() {
			metrics.SSEConnectionsTotal.WithLabelValues("rejected_auth").Inc()
			http.Error(w, "Forbidden: moderator access required for requested stream", http.StatusForbidden)
			return
		}
	} else {
		// Public topics verify the HMAC session cookie in memory only (zero DB queries).
		user = s.verifySessionCookie(r)
	}

	bus := s.eventBus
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
			metrics.SSEConnectionsTotal.WithLabelValues("rejected_bad_request").Inc()
			http.Error(w, "archive_id is required for chat stream", http.StatusBadRequest)
			return
		}
	}

	var limitUserID, limitIP string
	if user != nil {
		limitUserID = user.TwitchID
	} else {
		limitIP = clientIPFromRequest(r)
	}
	releaseConn, allowed := s.sseLimiter.Acquire(limitUserID, limitIP)
	if !allowed {
		metrics.SSEConnectionsTotal.WithLabelValues("rejected_limit").Inc()
		w.Header().Set("Retry-After", "5")
		http.Error(w, "Too many concurrent event streams", http.StatusTooManyRequests)
		return
	}
	defer releaseConn()

	metrics.SSEConnectionsTotal.WithLabelValues("accepted").Inc()

	ctx := r.Context()
	for _, t := range topics {
		metrics.SSEActiveClients.WithLabelValues(t).Inc()
		defer metrics.SSEActiveClients.WithLabelValues(t).Dec()
	}

	subTopics := topics
	if (hasAdminTopic || hasModTopic) && !subscribedPermissions {
		subTopics = append(append([]string(nil), topics...), events.TopicPermissions)
	}
	ch := subscribeTopics(ctx, bus, subTopics)

	rc := http.NewResponseController(w)
	// Disable read deadline on long-lived SSE streams and use rolling write deadlines
	// per frame/keepalive so stalled peers time out cleanly.
	_ = rc.SetReadDeadline(time.Time{})
	setWriteDeadline := func() {
		_ = rc.SetWriteDeadline(time.Now().Add(sseWriteDeadline))
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	setWriteDeadline()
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
			setWriteDeadline()
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flushSSE(w, rc)
		case msg, ok := <-ch:
			if !ok {
				return
			}
			evt := msg.evt

			if (hasAdminTopic || hasModTopic) && msg.topic == events.TopicPermissions {
				if s.shouldDisconnectOnPermissionChange(ctx, user, evt, hasAdminTopic, hasModTopic) {
					return
				}
				if !subscribedPermissions {
					continue
				}
			}

			if evt.UserID != "" {
				if user == nil || !strings.EqualFold(evt.UserID, user.Login) {
					continue
				}
			}
			if !matchScope(msg.topic, scope, evt.Scope) {
				continue
			}
			dataBytes, err := marshalSSEData(evt.Data)
			if err != nil {
				s.logger.Warn("sse marshal event failed", "topics", topics, "event_type", evt.Type, "error", err)
				continue
			}
			setWriteDeadline()
			if err := writeSSEFrame(w, evt.Type, dataBytes); err != nil {
				return
			}
			metrics.SSEEventsSentTotal.WithLabelValues(msg.topic).Inc()
			flushSSE(w, rc)
		}
	}
}

func (s *Server) shouldDisconnectOnPermissionChange(ctx context.Context, user *SessionUser, evt events.Event, requireAdmin, requireMod bool) bool {
	if user == nil || s.db == nil {
		return false
	}
	targetID := ""
	if evt.Scope != nil {
		targetID = strings.TrimSpace(evt.Scope["user_id"])
	}
	if targetID != "" && targetID != user.TwitchID {
		return false
	}
	isMod, isAdmin, err := s.db.GetUserRoles(ctx, user.TwitchID)
	if err != nil {
		s.logger.Warn("sse re-verify roles failed", "twitch_id", user.TwitchID, "error", err)
		return true
	}
	if requireAdmin && !isAdmin {
		return true
	}
	if requireMod && !(isMod || isAdmin) {
		return true
	}
	return false
}

func subscribeTopics(ctx context.Context, bus *events.Bus, topics []string) <-chan sseDelivery {
	merged := make(chan sseDelivery, 64)
	var wg sync.WaitGroup
	for _, topic := range topics {
		t := topic
		sub := bus.Subscribe(ctx, t)
		wg.Add(1)
		go func(src <-chan events.Event) {
			defer wg.Done()
			for evt := range src {
				select {
				case merged <- sseDelivery{topic: t, evt: evt}:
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

func scopeKeyAppliesToTopic(topic, key string) bool {
	switch key {
	case "batch_id":
		return topic == events.TopicJobs
	case "clip_id":
		return topic == events.TopicClips
	case "archive_id":
		switch topic {
		case events.TopicArchives, events.TopicLinks, events.TopicClips, events.TopicChat:
			return true
		default:
			return false
		}
	default:
		return false
	}
}

func matchScope(eventTopic string, reqScope, evtScope map[string]string) bool {
	if len(reqScope) == 0 {
		return true
	}
	for k, want := range reqScope {
		if !scopeKeyAppliesToTopic(eventTopic, k) {
			continue
		}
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
