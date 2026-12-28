package ingest

import (
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	mirrorEWMAAlpha           = 0.30
	mirrorDegradedRatio       = 0.35             // Mirrors slower than 35% of the fastest mirror are treated as degraded
	mirrorReprobeInterval     = 30 * time.Second // Re-probe a degraded mirror periodically in case cluster load clears
	mirrorMinCooldown         = 2 * time.Second
	mirrorMaxCooldown         = 60 * time.Second
	mirrorHedgeMinDelay       = 3 * time.Second
	mirrorHedgeMaxDelay       = 12 * time.Second
	mirrorSlowAbortMinElapsed = 8 * time.Second
	mirrorSlowAbortMinSamples = 3
	mirrorSlowAbortRatio      = 0.25 // Abort streaming chunk if <25% of a healthy alternate mirror's throughput
	mirrorHeaderStallMin      = 8 * time.Second
	mirrorHeaderStallMax      = 20 * time.Second
)

// parseRetryAfter parses an HTTP Retry-After header (delta-seconds or HTTP-date)
// and clamps positive values to [1s, mirrorMaxCooldown]. Returns 0 when absent or invalid.
func parseRetryAfter(raw string, now time.Time) time.Duration {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if secs, err := strconv.Atoi(s); err == nil {
		if secs <= 0 {
			return 0
		}
		d := time.Duration(secs) * time.Second
		if d > mirrorMaxCooldown {
			return mirrorMaxCooldown
		}
		return d
	}
	if t, err := http.ParseTime(s); err == nil {
		d := t.Sub(now)
		if d <= 0 {
			return 0
		}
		if d < time.Second {
			return time.Second
		}
		if d > mirrorMaxCooldown {
			return mirrorMaxCooldown
		}
		return d
	}
	return 0
}

type mirrorHostStats struct {
	ewmaBps       float64
	ewmaDur       time.Duration
	samples       int
	inFlight      int
	consecErrors  int
	cooldownUntil time.Time
	lastStart     time.Time
}

// mirrorSelector tracks live per-host throughput, latency, in-flight load, and
// cooldown windows across Archive.org storage node mirrors (d1, d2, workable_servers)
// so downloads automatically concentrate on healthy fast replicas instead of stalling
// 50% of traffic on an overloaded spinning-HDD node.
type mirrorSelector struct {
	mu                  sync.Mutex
	hosts               map[string]*mirrorHostStats
	nowFn               func() time.Time
	keyFn               func(string) string
	metricLayer         string
	reprobeWindow       time.Duration
	hedgeMin            time.Duration
	hedgeMax            time.Duration
	slowAbortMin        time.Duration
	slowAbortMinSamples int
	headerMin           time.Duration
	headerMax           time.Duration
}

func newMirrorSelector() *mirrorSelector {
	return &mirrorSelector{
		hosts:               make(map[string]*mirrorHostStats, 4),
		nowFn:               time.Now,
		keyFn:               mirrorHostKey,
		metricLayer:         "mirror",
		reprobeWindow:       mirrorReprobeInterval,
		hedgeMin:            mirrorHedgeMinDelay,
		hedgeMax:            mirrorHedgeMaxDelay,
		slowAbortMin:        mirrorSlowAbortMinElapsed,
		slowAbortMinSamples: mirrorSlowAbortMinSamples,
		headerMin:           mirrorHeaderStallMin,
		headerMax:           mirrorHeaderStallMax,
	}
}

func newRouteSelector() *mirrorSelector {
	s := newMirrorSelector()
	s.keyFn = func(raw string) string { return raw }
	s.metricLayer = "proxy"
	return s
}

func (s *mirrorSelector) key(raw string) string {
	if s != nil && s.keyFn != nil {
		return s.keyFn(raw)
	}
	return mirrorHostKey(raw)
}

func mirrorHostKey(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" {
		return strings.TrimSpace(rawURL)
	}
	return strings.ToLower(u.Host)
}

func (s *mirrorSelector) statsLocked(host string) *mirrorHostStats {
	st, ok := s.hosts[host]
	if !ok {
		st = &mirrorHostStats{}
		s.hosts[host] = st
	}
	return st
}

// Select chooses the best mirror URL from urls (skipping any URL in exclude if alternatives exist),
// increments its in-flight counter, and returns (chosenURL, waitBeforeStart, releaseFn).
// Callers must invoke releaseFn exactly once when the attempt finishes.
func (s *mirrorSelector) Select(urls []string, exclude map[string]struct{}) (string, time.Duration, func()) {
	if len(urls) == 0 {
		return "", 0, func() {}
	}
	if s == nil {
		for _, u := range urls {
			if _, skip := exclude[u]; !skip {
				return u, 0, func() {}
			}
		}
		return urls[0], 0, func() {}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn()

	candidates := make([]string, 0, len(urls))
	for _, u := range urls {
		if _, skip := exclude[u]; !skip {
			candidates = append(candidates, u)
		}
	}
	if len(candidates) == 0 {
		candidates = urls
	}

	// Find active (non-cooled-down) candidates and the fastest observed throughput among them.
	active := make([]string, 0, len(candidates))
	var bestBps float64
	for _, u := range candidates {
		st := s.statsLocked(s.key(u))
		if now.Before(st.cooldownUntil) {
			continue
		}
		active = append(active, u)
		if st.samples > 0 && st.ewmaBps > bestBps {
			bestBps = st.ewmaBps
		}
	}

	var chosen string
	var wait time.Duration

	if len(active) == 0 {
		// Every candidate is cooling down: pick the one expiring soonest.
		var earliest time.Time
		for i, u := range candidates {
			st := s.statsLocked(s.key(u))
			if i == 0 || st.cooldownUntil.Before(earliest) {
				earliest = st.cooldownUntil
				chosen = u
			}
		}
		if d := earliest.Sub(now); d > 0 {
			wait = d
		}
	} else if len(active) == 1 {
		chosen = active[0]
	} else {
		// 1. Cold start exploration: probe any never-measured mirror that has no probe in flight.
		for _, u := range active {
			st := s.statsLocked(s.key(u))
			if st.samples == 0 && st.inFlight == 0 {
				chosen = u
				break
			}
		}

		// 2. Periodic re-probe of degraded mirrors (at most 1 in-flight probe every reprobeWindow).
		if chosen == "" && bestBps > 0 {
			for _, u := range active {
				st := s.statsLocked(s.key(u))
				if st.samples > 0 && st.ewmaBps < bestBps*mirrorDegradedRatio &&
					st.inFlight == 0 && now.Sub(st.lastStart) >= s.reprobeWindow {
					chosen = u
					break
				}
			}
		}

		// 3. Weighted fastest-marginal-throughput scheduling across healthy mirrors.
		if chosen == "" {
			bestScore := -1.0
			for _, u := range active {
				st := s.statsLocked(s.key(u))
				// Skip degraded mirrors when a healthy mirror is available.
				if bestBps > 0 && st.samples > 0 && st.ewmaBps < bestBps*mirrorDegradedRatio {
					continue
				}
				bps := st.ewmaBps
				if st.samples == 0 {
					if bestBps > 0 {
						bps = bestBps * 0.8
					} else {
						bps = 1.0
					}
				}
				score := bps / float64(st.inFlight+1)
				if score > bestScore {
					bestScore = score
					chosen = u
				}
			}
		}

		if chosen == "" {
			chosen = active[0]
		}
	}

	host := s.key(chosen)
	st := s.statsLocked(host)
	st.inFlight++
	st.lastStart = now

	var once sync.Once
	release := func() {
		once.Do(func() {
			s.mu.Lock()
			if cur, ok := s.hosts[host]; ok && cur.inFlight > 0 {
				cur.inFlight--
			}
			s.mu.Unlock()
		})
	}
	return chosen, wait, release
}

// Acquire increments the in-flight counter for an explicit mirror URL (used by hedged requests).
func (s *mirrorSelector) Acquire(rawURL string) func() {
	if s == nil {
		return func() {}
	}
	host := s.key(rawURL)
	s.mu.Lock()
	st := s.statsLocked(host)
	st.inFlight++
	st.lastStart = s.nowFn()
	s.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			if cur, ok := s.hosts[host]; ok && cur.inFlight > 0 {
				cur.inFlight--
			}
			s.mu.Unlock()
		})
	}
}

// RecordSuccess updates the mirror's EWMA throughput and latency and clears error cooldowns.
func (s *mirrorSelector) RecordSuccess(rawURL string, bytes int64, dur time.Duration) {
	if s == nil || bytes <= 0 {
		return
	}
	if dur < time.Millisecond {
		dur = time.Millisecond
	}
	bps := float64(bytes) / dur.Seconds()
	if math.IsNaN(bps) || math.IsInf(bps, 0) || bps <= 0 {
		return
	}

	host := s.key(rawURL)
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.statsLocked(host)
	if st.samples == 0 {
		st.ewmaBps = bps
		st.ewmaDur = dur
	} else {
		st.ewmaBps = mirrorEWMAAlpha*bps + (1-mirrorEWMAAlpha)*st.ewmaBps
		st.ewmaDur = time.Duration(mirrorEWMAAlpha*float64(dur) + (1-mirrorEWMAAlpha)*float64(st.ewmaDur))
	}
	st.samples++
	st.consecErrors = 0
	st.cooldownUntil = time.Time{}
}

// RecordSlowSample records observed throughput from a slow or hedge-lost request so
// future selection steers away from the slow mirror without placing it in hard error cooldown.
func (s *mirrorSelector) RecordSlowSample(rawURL string, bytes int64, dur time.Duration) {
	if s == nil || dur <= 0 {
		return
	}
	if bytes < 1 {
		bytes = 1
	}
	bps := float64(bytes) / dur.Seconds()
	if math.IsNaN(bps) || math.IsInf(bps, 0) || bps <= 0 {
		return
	}

	host := s.key(rawURL)
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.statsLocked(host)
	if st.samples == 0 {
		st.ewmaBps = bps
		st.ewmaDur = dur
	} else {
		// Pull EWMA down promptly when a live transfer stalls.
		st.ewmaBps = 0.5*bps + 0.5*st.ewmaBps
		if dur > st.ewmaDur {
			st.ewmaDur = time.Duration(0.5*float64(dur) + 0.5*float64(st.ewmaDur))
		}
	}
	st.samples++
}

// RecordFailure penalizes a mirror host with a bounded cooldown, honoring Retry-After when present.
func (s *mirrorSelector) RecordFailure(rawURL string, retryAfter time.Duration, isRateLimit bool) {
	if s == nil {
		return
	}
	host := s.key(rawURL)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn()
	st := s.statsLocked(host)
	st.consecErrors++

	var cooldown time.Duration
	switch {
	case retryAfter > 0:
		cooldown = retryAfter
	case isRateLimit:
		cooldown = (3 * time.Second) << min(st.consecErrors-1, 4)
	default:
		cooldown = mirrorMinCooldown << min(st.consecErrors-1, 3)
	}
	if cooldown > mirrorMaxCooldown {
		cooldown = mirrorMaxCooldown
	}
	until := now.Add(cooldown)
	if until.After(st.cooldownUntil) {
		st.cooldownUntil = until
	}
	if layer := s.metricLayer; layer != "" {
		metrics.ArchiveOrgRouteEventsTotal.WithLabelValues(layer, "cooldown").Inc()
	}
}

// HedgeCandidate returns a backup mirror URL and trigger delay if a healthy alternate mirror
// is available to race against a slow primary request.
func (s *mirrorSelector) HedgeCandidate(primaryURL string, urls []string) (time.Duration, string, bool) {
	if s == nil || len(urls) < 2 {
		return 0, "", false
	}
	primaryHost := s.key(primaryURL)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn()
	var (
		bestAltURL string
		bestAltBps float64
		bestAltDur time.Duration
	)
	for _, u := range urls {
		h := s.key(u)
		if h == primaryHost {
			continue
		}
		st := s.statsLocked(h)
		if now.Before(st.cooldownUntil) {
			continue
		}
		if st.samples == 0 {
			// Unmeasured alternate: eligible as fallback hedge with default max delay if no measured alt exists.
			if bestAltURL == "" {
				bestAltURL = u
			}
			continue
		}
		if st.ewmaBps > bestAltBps {
			bestAltBps = st.ewmaBps
			bestAltDur = st.ewmaDur
			bestAltURL = u
		}
	}
	if bestAltURL == "" {
		return 0, "", false
	}

	// Don't hedge onto a mirror known to be much slower than the primary.
	if primarySt, ok := s.hosts[primaryHost]; ok && primarySt.samples > 0 && bestAltBps > 0 {
		if bestAltBps < primarySt.ewmaBps*mirrorDegradedRatio {
			return 0, "", false
		}
	}

	delay := s.hedgeMax
	if bestAltDur > 0 {
		delay = bestAltDur * 3
		if delay < s.hedgeMin {
			delay = s.hedgeMin
		}
		if delay > s.hedgeMax {
			delay = s.hedgeMax
		}
	}
	return delay, bestAltURL, true
}

// ShouldAbortSlowTransfer reports whether an in-flight chunk transfer from currentURL is
// crawling far slower than a healthy alternate mirror and should be aborted and retried.
func (s *mirrorSelector) ShouldAbortSlowTransfer(currentURL string, urls []string, gotBytes int64, elapsed time.Duration) bool {
	if s == nil || len(urls) < 2 || elapsed < s.slowAbortMin {
		return false
	}
	curHost := s.key(currentURL)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn()
	minSamples := max(1, s.slowAbortMinSamples)
	var bestAltBps float64
	for _, u := range urls {
		h := s.key(u)
		if h == curHost {
			continue
		}
		st := s.statsLocked(h)
		if now.Before(st.cooldownUntil) || st.samples < minSamples {
			continue
		}
		if st.ewmaBps > bestAltBps {
			bestAltBps = st.ewmaBps
		}
	}
	if bestAltBps <= 0 {
		return false
	}
	curBps := float64(gotBytes) / elapsed.Seconds()
	if curBps < bestAltBps*mirrorSlowAbortRatio {
		if layer := s.metricLayer; layer != "" {
			metrics.ArchiveOrgRouteEventsTotal.WithLabelValues(layer, "slow_abort").Inc()
		}
		return true
	}
	return false
}

// HeaderStallTimeout returns a tighter response-header stall limit when a healthy measured
// alternate mirror is available, or 0 when no alternate warrants aborting early.
func (s *mirrorSelector) HeaderStallTimeout(currentURL string, urls []string) time.Duration {
	if s == nil || len(urls) < 2 {
		return 0
	}
	curHost := s.key(currentURL)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn()
	var bestAltDur time.Duration
	for _, u := range urls {
		h := s.key(u)
		if h == curHost {
			continue
		}
		st := s.statsLocked(h)
		if now.Before(st.cooldownUntil) || st.samples == 0 || st.ewmaDur <= 0 {
			continue
		}
		if bestAltDur == 0 || st.ewmaDur < bestAltDur {
			bestAltDur = st.ewmaDur
		}
	}
	if bestAltDur == 0 {
		return 0
	}
	d := bestAltDur * 3
	if d < s.headerMin {
		d = s.headerMin
	}
	if d > s.headerMax {
		d = s.headerMax
	}
	return d
}

// HasHealthyAlternate reports whether at least one mirror other than excludeURL is not in cooldown.
func (s *mirrorSelector) HasHealthyAlternate(urls []string, excludeURL string) bool {
	if s == nil || len(urls) < 2 {
		return false
	}
	exHost := s.key(excludeURL)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn()
	for _, u := range urls {
		h := s.key(u)
		if h == exHost {
			continue
		}
		st := s.statsLocked(h)
		if !now.Before(st.cooldownUntil) {
			return true
		}
	}
	return false
}
