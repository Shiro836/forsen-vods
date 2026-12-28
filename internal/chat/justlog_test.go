package chat

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
)

type justLogMemStore struct {
	objs map[string][]byte
}

func newJustLogMemStore() *justLogMemStore {
	return &justLogMemStore{objs: make(map[string][]byte)}
}

func (m *justLogMemStore) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	cp := make([]byte, len(data))
	copy(cp, data)
	m.objs[key] = cp
	return nil
}

func (m *justLogMemStore) GetBytes(_ context.Context, key string) ([]byte, error) {
	b, ok := m.objs[key]
	if !ok {
		return nil, fmt.Errorf("not found: %s", key)
	}
	return b, nil
}

func (m *justLogMemStore) Exists(_ context.Context, key string) (bool, error) {
	_, ok := m.objs[key]
	return ok, nil
}

type noopManifestDB struct {
	key    string
	chunks int
}

func (d *noopManifestDB) UpdateArchiveEmoteManifest(_ context.Context, _ uuid.UUID, manifestKey string, chunkCount int) error {
	d.key = manifestKey
	d.chunks = chunkCount
	return nil
}

func makeJustLogIRCLine(id, uid, user string, ts time.Time, text string) string {
	return fmt.Sprintf(
		"@badge-info=;badges=;color=#1E90FF;display-name=%s;emotes=;id=%s;tmi-sent-ts=%d;user-id=%s :%s!%s@%s.tmi.twitch.tv PRIVMSG #forsen :%s\n",
		user, id, ts.UTC().UnixMilli(), uid, user, user, user, text,
	)
}

func TestParseJustLogBaseURLs(t *testing.T) {
	got := ParseJustLogBaseURLs(" https://logs.ivr.fi/ , https://logs.susgee.dev, https://logs.ivr.fi , ")
	if len(got) != 2 || got[0] != "https://logs.ivr.fi" || got[1] != "https://logs.susgee.dev" {
		t.Fatalf("ParseJustLogBaseURLs = %v", got)
	}
	def := ParseJustLogBaseURLs("   ")
	if len(def) != 1 || def[0] != DefaultJustLogBaseURL {
		t.Fatalf("empty ParseJustLogBaseURLs = %v, want [%s]", def, DefaultJustLogBaseURL)
	}
}

func TestImportFromJustLogTimeline_MultiMirrorPrimaryHealthySkipsSecondary(t *testing.T) {
	start := time.Date(2026, 5, 16, 16, 0, 0, 0, time.UTC)
	end := start.Add(10 * time.Minute) // 2 chunks (0, 1)

	var primaryHits, secondaryHits atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		_, _ = io.WriteString(w, makeJustLogIRCLine("m1", "101", "baj1", start.Add(1*time.Minute), "hello chunk 0"))
		_, _ = io.WriteString(w, makeJustLogIRCLine("m2", "102", "baj2", start.Add(6*time.Minute), "hello chunk 1"))
	}))
	defer primary.Close()

	secondary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondaryHits.Add(1)
		_, _ = io.WriteString(w, makeJustLogIRCLine("m3", "103", "baj3", start.Add(1*time.Minute), "should not be called"))
	}))
	defer secondary.Close()

	store := newJustLogMemStore()
	dbStub := &noopManifestDB{}
	imp := NewVODImporter(config.Config{ChatChunkDurationMS: DefaultBucketMS}, dbStub, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	aid := uuid.New()

	_, chunks, err := imp.ImportFromJustLog(context.Background(), aid, "forsen", "22484632", start, end, primary.URL+","+secondary.URL)
	if err != nil {
		t.Fatalf("ImportFromJustLog failed: %v", err)
	}
	if chunks != 2 {
		t.Fatalf("chunks = %d, want 2", chunks)
	}
	if primaryHits.Load() != 1 || secondaryHits.Load() != 0 {
		t.Fatalf("expected primary=1 secondary=0 hits, got primary=%d secondary=%d", primaryHits.Load(), secondaryHits.Load())
	}
}

func TestImportFromJustLogTimeline_FailoverOn429And500(t *testing.T) {
	start := time.Date(2026, 5, 16, 16, 0, 0, 0, time.UTC)
	end := start.Add(5 * time.Minute)

	bad429 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	defer bad429.Close()

	bad404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer bad404.Close()

	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, makeJustLogIRCLine("m1", "101", "baj1", start.Add(30*time.Second), "recovered from mirror 3"))
	}))
	defer good.Close()

	store := newJustLogMemStore()
	dbStub := &noopManifestDB{}
	imp := NewVODImporter(config.Config{ChatChunkDurationMS: DefaultBucketMS}, dbStub, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	aid := uuid.New()

	_, chunks, err := imp.ImportFromJustLog(context.Background(), aid, "forsen", "22484632", start, end, bad429.URL+","+bad404.URL+","+good.URL)
	if err != nil {
		t.Fatalf("ImportFromJustLog failover failed: %v", err)
	}
	if chunks != 1 {
		t.Fatalf("chunks = %d, want 1", chunks)
	}
	c, err := DecodeChunkGzip(store.objs[ChunkKey(aid, 0)])
	if err != nil || len(c.Messages) != 1 || c.Messages[0].Text != "recovered from mirror 3" {
		t.Fatalf("unexpected chunk 0: err=%v msgs=%+v", err, c.Messages)
	}
}

func TestImportFromJustLogTimeline_GapFillMissingInteriorChunksFromSecondary(t *testing.T) {
	// 15-minute VOD (chunks 0, 1, 2): primary drops chunk 1 completely (logger outage),
	// secondary has all 3 chunks. Gap-fill must recover ONLY chunk 1 without duplicating chunks 0 & 2.
	start := time.Date(2026, 5, 16, 17, 0, 0, 0, time.UTC)
	end := start.Add(15 * time.Minute)

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, makeJustLogIRCLine("p0", "101", "baj0", start.Add(1*time.Minute), "primary chunk 0"))
		// chunk 1 (5m..10m) missing!
		_, _ = io.WriteString(w, makeJustLogIRCLine("p2", "103", "baj2", start.Add(11*time.Minute), "primary chunk 2"))
	}))
	defer primary.Close()

	secondary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, makeJustLogIRCLine("s0", "101", "baj0", start.Add(1*time.Minute), "secondary dup chunk 0"))
		_, _ = io.WriteString(w, makeJustLogIRCLine("s1a", "102", "baj1", start.Add(6*time.Minute), "gap msg 1"))
		_, _ = io.WriteString(w, makeJustLogIRCLine("s1b", "104", "baj4", start.Add(8*time.Minute), "gap msg 2"))
		_, _ = io.WriteString(w, makeJustLogIRCLine("s2", "103", "baj2", start.Add(11*time.Minute), "secondary dup chunk 2"))
	}))
	defer secondary.Close()

	store := newJustLogMemStore()
	dbStub := &noopManifestDB{}
	imp := NewVODImporter(config.Config{ChatChunkDurationMS: DefaultBucketMS}, dbStub, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	aid := uuid.New()

	_, chunks, err := imp.ImportFromJustLog(context.Background(), aid, "forsen", "22484632", start, end, primary.URL+","+secondary.URL)
	if err != nil {
		t.Fatalf("ImportFromJustLog gap-fill failed: %v", err)
	}
	if chunks != 3 {
		t.Fatalf("chunks = %d, want 3", chunks)
	}

	c0, _ := DecodeChunkGzip(store.objs[ChunkKey(aid, 0)])
	c1, _ := DecodeChunkGzip(store.objs[ChunkKey(aid, 1)])
	c2, _ := DecodeChunkGzip(store.objs[ChunkKey(aid, 2)])
	if len(c0.Messages) != 1 || c0.Messages[0].ID != "p0" {
		t.Fatalf("chunk 0 should keep only primary message (no dup), got %+v", c0.Messages)
	}
	if len(c1.Messages) != 2 || c1.Messages[0].ID != "s1a" || c1.Messages[1].ID != "s1b" {
		t.Fatalf("chunk 1 should be filled from secondary mirror, got %+v", c1.Messages)
	}
	if len(c2.Messages) != 1 || c2.Messages[0].ID != "p2" {
		t.Fatalf("chunk 2 should keep only primary message (no dup), got %+v", c2.Messages)
	}
}

func TestFetchJustLogDayUserIDs_MirrorFailover(t *testing.T) {
	day := time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "down", http.StatusBadGateway)
	}))
	defer bad.Close()

	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, makeJustLogIRCLine("msg-99", "777888", "forsenboy", day.Add(15*time.Hour), "forsenE"))
	}))
	defer good.Close()

	ids, err := FetchJustLogDayUserIDs(context.Background(), good.Client(), bad.URL+","+good.URL, "forsen", day)
	if err != nil {
		t.Fatalf("FetchJustLogDayUserIDs failed: %v", err)
	}
	if ids.ByMsgID["msg-99"] != "777888" || ids.ByUser["forsenboy"] != "777888" {
		t.Fatalf("unexpected user IDs: %+v", ids)
	}
}
