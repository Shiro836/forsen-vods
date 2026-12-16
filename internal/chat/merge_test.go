package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

type memChatStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	deleted []string
}

func newMemChatStore() *memChatStore {
	return &memChatStore{objects: make(map[string][]byte)}
}

func (s *memChatStore) GetBytes(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.objects[key]
	if !ok {
		return nil, errors.New("not found")
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp, nil
}

func (s *memChatStore) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	s.objects[key] = cp
	return nil
}

func (s *memChatStore) DeleteObject(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)
	s.deleted = append(s.deleted, key)
	return nil
}

func (s *memChatStore) Exists(_ context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok, nil
}

func putTestChunk(t *testing.T, store *memChatStore, archiveID uuid.UUID, idx int, bucketMS int64, msgs []Message) {
	t.Helper()
	gz, err := EncodeChunkGzip(Chunk{
		ChunkIndex: idx,
		StartMS:    int64(idx) * bucketMS,
		EndMS:      int64(idx+1) * bucketMS,
		Messages:   msgs,
	})
	if err != nil {
		t.Fatalf("encode chunk %d: %v", idx, err)
	}
	if err := store.PutBytes(context.Background(), ChunkKey(archiveID, idx), gz, "application/json", "gzip"); err != nil {
		t.Fatalf("put chunk %d: %v", idx, err)
	}
}

func readAllMergedMessages(t *testing.T, store *memChatStore, archiveID uuid.UUID, chunkCount int) []Message {
	t.Helper()
	var out []Message
	for i := 0; i < chunkCount; i++ {
		raw, err := store.GetBytes(context.Background(), ChunkKey(archiveID, i))
		if err != nil {
			t.Fatalf("get chunk %d: %v", i, err)
		}
		ch, err := DecodeChunkGzip(raw)
		if err != nil {
			t.Fatalf("decode chunk %d: %v", i, err)
		}
		if ch.ChunkIndex != i {
			t.Fatalf("chunk %d has ChunkIndex=%d", i, ch.ChunkIndex)
		}
		out = append(out, ch.Messages...)
	}
	return out
}

func ircPrivMsg(id, displayName, login string, ts time.Time, text string) string {
	return fmt.Sprintf(
		"@badge-info=;badges=subscriber/12;color=#1E90FF;display-name=%s;emotes=;id=%s;tmi-sent-ts=%d :%s!%s@%s.tmi.twitch.tv PRIVMSG #forsen :%s",
		displayName, id, ts.UTC().UnixMilli(), login, login, login, text,
	)
}

func TestMergeChatGaps_ShiftPrefixAndDedupBoundary(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	store := newMemChatStore()
	const bucketMS int64 = 300_000 // 5 min

	// VOD started at 2026-06-01T17:00:00Z.
	// Live recording started 6 minutes late (prefixShiftMS = 360_000ms -> 17:06:00Z).
	vodStart := time.Date(2026, 6, 1, 17, 0, 0, 0, time.UTC)
	prefixShiftMS := int64(360_000)

	// Existing live chat chunk 0 has messages relative to live start (17:06:00Z):
	// - t=0ms     -> shifted to 360_000ms (17:06:00Z) id="live-seam-exact" color="#FF0000"
	// - t=1000ms  -> shifted to 361_000ms (17:06:01Z) id="live-seam-near"  user="BajOne" text="forsenE"
	// - t=10000ms -> shifted to 370_000ms (17:06:10Z) id="live-later"      user="BajTwo" text="LULW"
	putTestChunk(t, store, archiveID, 0, bucketMS, []Message{
		{ID: "live-seam-exact", OffsetMS: 0, User: "LiveUser", Color: "#FF0000", Text: "exact seam msg"},
		{ID: "live-seam-near", OffsetMS: 1000, User: "BajOne", Color: "#00FF00", Text: "forsenE"},
		{ID: "live-later", OffsetMS: 10_000, User: "BajTwo", Text: "LULW"},
	})

	// Pre-populate manifest.json so we verify ChunkCount is updated.
	manifest := NewManifest(bucketMS)
	manifest.ChunkCount = 1
	manifest.Badges["subscriber/12"] = "/media/assets/badges/subscriber/12/2x.png"
	manifestRaw, _ := json.Marshal(manifest)
	_ = store.PutBytes(ctx, ManifestKey(archiveID), manifestRaw, "application/json", "")

	// Mock JustLog server serving 2026/06/01 raw IRCv3 logs.
	justLogLines := []string{
		// Before VOD start (should be filtered out).
		ircPrivMsg("before-vod", "Early", "early", vodStart.Add(-5*time.Second), "too early"),
		// Inside prefix gap (17:00:10Z -> offset 10_000ms).
		ircPrivMsg("gap-1", "PrefixUser", "prefixuser", vodStart.Add(10*time.Second), "stream started!"),
		// Inside prefix gap (17:02:00Z -> offset 120_000ms). Same timestamp tie-break test: id "gap-2b" vs "gap-2a".
		ircPrivMsg("gap-2b", "UserB", "userb", vodStart.Add(2*time.Minute), "second by id"),
		ircPrivMsg("gap-2a", "UserA", "usera", vodStart.Add(2*time.Minute), "first by id"),
		// Exact ID duplicate at seam with slightly drifted timestamp (17:05:56Z -> 4s away, STILL deduped by exact ID; live color #FF0000 kept!).
		ircPrivMsg("live-seam-exact", "LiveUser", "liveuser", vodStart.Add(5*time.Minute+56*time.Second), "exact seam msg"),
		// Near-duplicate at seam with DIFFERENT ID, different case author, same body, within <=2000ms (17:05:59.500Z vs 17:06:01Z = 1500ms).
		ircPrivMsg("justlog-near-dup", "bajone", "bajone", vodStart.Add(5*time.Minute+59500*time.Millisecond), "forsenE"),
		// Distinct message at seam (same author & body, >2000ms away: 17:05:58Z vs 17:06:01Z = 3000ms -> MUST be kept!).
		ircPrivMsg("justlog-not-dup", "bajone", "bajone", vodStart.Add(5*time.Minute+58*time.Second), "forsenE"),
		// After gap window (should be filtered out).
		ircPrivMsg("after-gap", "Late", "late", vodStart.Add(6*time.Minute+5*time.Second), "outside window"),
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/channel/forsen/2026/06/01" && r.URL.Query().Get("raw") == "1" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Join(justLogLines, "\n") + "\n"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	res, err := MergeChatGaps(ctx, MergeChatGapsParams{
		ArchiveID:          archiveID,
		ChannelLogin:       "forsen",
		NewStartedAt:       vodStart,
		PrefixShiftMS:      prefixShiftMS,
		ExistingChunkCount: 1,
		GapWindows: []TimeWindow{
			{Start: vodStart, End: vodStart.Add(6 * time.Minute)},
		},
		JustLogBaseURL: srv.URL,
		BucketMS:       bucketMS,
		Store:          store,
		HTTPClient:     srv.Client(),
	})
	if err != nil {
		t.Fatalf("MergeChatGaps error: %v", err)
	}

	// Expected messages:
	// 4 from JustLog gap: gap-1 (10s), gap-2a (120s), gap-2b (120s), justlog-not-dup (358s)
	// 3 from live shifted: live-seam-exact (360s), live-seam-near (361s), live-later (370s)
	// Total = 7, GapMessagesAdded = 4, ChunkCount = 2 (0..299999ms and 300000..599999ms).
	if res.GapMessagesAdded != 4 {
		t.Fatalf("GapMessagesAdded = %d, want 4", res.GapMessagesAdded)
	}
	if res.TotalMessages != 7 {
		t.Fatalf("TotalMessages = %d, want 7", res.TotalMessages)
	}
	if res.ChunkCount != 2 {
		t.Fatalf("ChunkCount = %d, want 2", res.ChunkCount)
	}

	msgs := readAllMergedMessages(t, store, archiveID, res.ChunkCount)
	if len(msgs) != 7 {
		t.Fatalf("decoded %d messages, want 7", len(msgs))
	}

	wantOrder := []struct {
		id       string
		offsetMS int64
	}{
		{"gap-1", 10_000},
		{"gap-2a", 120_000},
		{"gap-2b", 120_000},
		{"justlog-not-dup", 358_000},
		{"live-seam-exact", 360_000},
		{"live-seam-near", 361_000},
		{"live-later", 370_000},
	}
	for i, want := range wantOrder {
		if msgs[i].ID != want.id || msgs[i].OffsetMS != want.offsetMS {
			t.Errorf("msg[%d] = (id=%q, offset=%d), want (id=%q, offset=%d)",
				i, msgs[i].ID, msgs[i].OffsetMS, want.id, want.offsetMS)
		}
	}

	// Verify live message was preferred over JustLog on exact ID match.
	if msgs[4].Color != "#FF0000" {
		t.Errorf("live-seam-exact color = %q, want #FF0000 (live preferred over JustLog)", msgs[4].Color)
	}

	// Verify manifest.json was updated with new ChunkCount while preserving existing badges.
	updatedManifestRaw, err := store.GetBytes(ctx, ManifestKey(archiveID))
	if err != nil {
		t.Fatalf("read updated manifest: %v", err)
	}
	var updatedManifest Manifest
	if err := json.Unmarshal(updatedManifestRaw, &updatedManifest); err != nil {
		t.Fatalf("unmarshal updated manifest: %v", err)
	}
	if updatedManifest.ChunkCount != 2 {
		t.Errorf("manifest ChunkCount = %d, want 2", updatedManifest.ChunkCount)
	}
	if updatedManifest.Badges["subscriber/12"] == "" {
		t.Errorf("manifest lost existing badge entry")
	}
}

func TestMergeChatGaps_CrossMidnightAndShrinkCleanup(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	store := newMemChatStore()
	const bucketMS int64 = 300_000

	// Stream started at 2026-06-01T23:58:00Z, middle/tail gap crosses UTC midnight into 2026-06-02.
	vodStart := time.Date(2026, 6, 1, 23, 58, 0, 0, time.UTC)

	// Pretend existing chunk count was 4, with chunks 1, 2, 3 empty/stale (should shrink & delete stale chunks).
	putTestChunk(t, store, archiveID, 0, bucketMS, []Message{
		{ID: "live-1", OffsetMS: 30_000, User: "LiveA", Text: "before midnight"},
	})
	putTestChunk(t, store, archiveID, 1, bucketMS, nil)
	putTestChunk(t, store, archiveID, 2, bucketMS, nil)
	putTestChunk(t, store, archiveID, 3, bucketMS, nil)

	day1 := ircPrivMsg("d1-msg", "MidnightA", "midnighta", vodStart.Add(90*time.Second), "almost midnight")
	day2 := ircPrivMsg("d2-msg", "MidnightB", "midnightb", vodStart.Add(3*time.Minute), "after midnight")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/channel/forsen/2026/06/01":
			_, _ = w.Write([]byte(day1 + "\n"))
		case "/channel/forsen/2026/06/02":
			_, _ = w.Write([]byte(day2 + "\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	res, err := MergeChatGaps(ctx, MergeChatGapsParams{
		ArchiveID:          archiveID,
		ChannelLogin:       "forsen",
		NewStartedAt:       vodStart,
		PrefixShiftMS:      0,
		ExistingChunkCount: 4,
		GapWindows: []TimeWindow{
			{Start: vodStart.Add(1 * time.Minute), End: vodStart.Add(4 * time.Minute)},
		},
		JustLogBaseURL: srv.URL,
		BucketMS:       bucketMS,
		Store:          store,
		HTTPClient:     srv.Client(),
	})
	if err != nil {
		t.Fatalf("MergeChatGaps error: %v", err)
	}

	// All 3 messages fall inside chunk 0 (offsets 30s, 90s, 180s < 300s).
	if res.ChunkCount != 1 {
		t.Fatalf("ChunkCount = %d, want 1", res.ChunkCount)
	}
	if res.TotalMessages != 3 || res.GapMessagesAdded != 2 {
		t.Fatalf("got total=%d gapAdded=%d, want total=3 gapAdded=2", res.TotalMessages, res.GapMessagesAdded)
	}

	// Chunks 1, 2, 3 must have been deleted!
	for _, staleIdx := range []int{1, 2, 3} {
		exists, _ := store.Exists(ctx, ChunkKey(archiveID, staleIdx))
		if exists {
			t.Errorf("stale chunk %d was not deleted", staleIdx)
		}
	}
}

func TestMergeAndDeduplicateMessages_DeterministicSortAndEmptyID(t *testing.T) {
	live := []Message{
		{ID: "b", OffsetMS: 5000, User: "Alice", Text: "hello"},
		{ID: "a", OffsetMS: 5000, User: "Bob", Text: "world"},
		// Same user rapid spam in live chat MUST be preserved.
		{ID: "spam1", OffsetMS: 6000, User: "Spammer", Text: "LULW"},
		{ID: "spam2", OffsetMS: 6500, User: "Spammer", Text: "LULW"},
	}
	gap := []Message{
		// Exact ID dup.
		{ID: "a", OffsetMS: 5100, User: "Bob", Text: "world"},
		// Empty ID near-dup of live message "b" within 2000ms.
		{ID: "", OffsetMS: 6800, User: "alice", Text: "hello"},
		// Empty ID genuine message far away (>2000ms).
		{ID: "", OffsetMS: 1000, User: "alice", Text: "hello"},
		// Duplicate empty-ID gap message within 2000ms of previous empty-ID gap message.
		{ID: "", OffsetMS: 1500, User: "alice", Text: "hello"},
	}

	merged, gapAdded := mergeAndDeduplicateMessages(live, gap)
	if gapAdded != 1 {
		t.Fatalf("gapAdded = %d, want 1", gapAdded)
	}
	if len(merged) != 5 {
		t.Fatalf("len(merged) = %d, want 5", len(merged))
	}

	wantIDs := []string{"", "a", "b", "spam1", "spam2"}
	for i, wantID := range wantIDs {
		if merged[i].ID != wantID {
			t.Errorf("merged[%d].ID = %q, want %q", i, merged[i].ID, wantID)
		}
	}
}

func TestMergeChatGaps_PrefixAndMiddleGapExactSync(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	store := newMemChatStore()
	const bucketMS int64 = 300_000 // 5 min

	// Real-world multi-gap stitch scenario:
	// - VOD starts at 17:00:00Z
	// - Prefix gap: [0..1230s] (+1_230_000ms)
	// - Live span 1 (pre-stitch [0..12_431_000ms)): shifts by +1_230_000ms -> [1_230_000..13_661_000ms)
	// - Middle gap: [13_661s..13_891s] (+230_000ms inserted at pre-stitch 12_431_000ms)
	// - Live span 2 (pre-stitch >= 12_431_000ms): shifts by +1_460_000ms -> [13_891_000ms..)
	vodStart := time.Date(2026, 12, 16, 17, 0, 0, 0, time.UTC)
	const (
		prefixShiftMS = int64(1_230_000)
		middlePreMS   = int64(12_431_000)
		middleDeltaMS = int64(230_000)
	)

	// Pre-stitch live chat chunks:
	// Chunk 0 (0..300s): pre-middle-gap message
	putTestChunk(t, store, archiveID, 0, bucketMS, []Message{
		{ID: "live-pre-1", OffsetMS: 10_000, User: "EarlyBaj", Color: "#FF0000", Text: "early live"},
	})
	// Chunk 41 (12_300s..12_600s): spans across the middle gap boundary (12_431_000ms)!
	putTestChunk(t, store, archiveID, 41, bucketMS, []Message{
		{ID: "live-before-mid", OffsetMS: 12_430_000, User: "SeamBefore", Color: "#00FF00", Text: "right before drop"},
		{ID: "live-after-mid-seam", OffsetMS: 12_431_000, User: "SeamAfter", Color: "#0000FF", Text: "we are back"},
		{ID: "live-after-mid-1", OffsetMS: 12_432_000, User: "BajBack", Text: "forsenE back"},
	})
	// Chunk 43 (12_900s..13_200s): well after the middle gap
	putTestChunk(t, store, archiveID, 43, bucketMS, []Message{
		{ID: "live-after-mid-2", OffsetMS: 13_000_000, User: "LateBaj", Text: "post gap sync"},
	})

	justLogLines := []string{
		// Inside prefix gap [0..1230s]:
		ircPrivMsg("prefix-1", "PrefixA", "prefixa", vodStart.Add(60*time.Second), "prefix start"),
		ircPrivMsg("prefix-2", "PrefixB", "prefixb", vodStart.Add(1200*time.Second), "prefix near end"),
		// Inside live span 1 (outside gap windows -> must be ignored):
		ircPrivMsg("ignored-live-span-1", "Ignored", "ignored", vodStart.Add(5000*time.Second), "outside windows"),
		// Inside middle gap [13_661s..13_891s]:
		// Near-dup of live-before-mid (shifted to 13_660s; 13_661s is within 2000ms -> deduped!)
		ircPrivMsg("mid-near-dup-before", "seambefore", "seambefore", vodStart.Add(13_661*time.Second), "right before drop"),
		// Genuine middle-gap messages:
		ircPrivMsg("mid-gap-1", "GapBaj1", "gapbaj1", vodStart.Add(13_700*time.Second), "F stream died"),
		ircPrivMsg("mid-gap-2", "GapBaj2", "gapbaj2", vodStart.Add(13_850*time.Second), "still down"),
		// Exact-ID dup of live-after-mid-seam (live version with color #0000FF must win!)
		ircPrivMsg("live-after-mid-seam", "SeamAfter", "seamafter", vodStart.Add(13_890*time.Second), "we are back"),
		// Near-dup of live-after-mid-1 (shifted to 13_892s; 13_891s is within 2000ms -> deduped!)
		ircPrivMsg("mid-near-dup-after", "bajback", "bajback", vodStart.Add(13_891*time.Second), "forsenE back"),
		// Outside middle gap (after 13_891s -> must be ignored):
		ircPrivMsg("ignored-live-span-2", "Ignored2", "ignored2", vodStart.Add(14_000*time.Second), "after middle gap"),
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/channel/forsen/2026/12/16" && r.URL.Query().Get("raw") == "1" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Join(justLogLines, "\n") + "\n"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	res, err := MergeChatGaps(ctx, MergeChatGapsParams{
		ArchiveID:     archiveID,
		ChannelLogin:  "forsen",
		NewStartedAt:  vodStart,
		PrefixShiftMS: prefixShiftMS,
		OffsetShifts: []OffsetShift{
			{PreStitchOffsetMS: 0, DeltaMS: prefixShiftMS},
			{PreStitchOffsetMS: middlePreMS, DeltaMS: middleDeltaMS},
		},
		ExistingChunkCount: 44,
		GapWindows: []TimeWindow{
			{Start: vodStart, End: vodStart.Add(1230 * time.Second)},
			{Start: vodStart.Add(13_661 * time.Second), End: vodStart.Add(13_891 * time.Second)},
		},
		JustLogBaseURL: srv.URL,
		BucketMS:       bucketMS,
		Store:          store,
		HTTPClient:     srv.Client(),
	})
	if err != nil {
		t.Fatalf("MergeChatGaps error: %v", err)
	}

	// 5 live messages + 4 non-dup JustLog gap messages (prefix-1, prefix-2, mid-gap-1, mid-gap-2) = 9 total.
	if res.GapMessagesAdded != 4 {
		t.Fatalf("GapMessagesAdded = %d, want 4", res.GapMessagesAdded)
	}
	if res.TotalMessages != 9 {
		t.Fatalf("TotalMessages = %d, want 9", res.TotalMessages)
	}
	wantChunks := ChunkIndexForOffset(14_460_000, bucketMS) + 1 // 48 + 1 = 49
	if res.ChunkCount != wantChunks {
		t.Fatalf("ChunkCount = %d, want %d", res.ChunkCount, wantChunks)
	}

	msgs := readAllMergedMessages(t, store, archiveID, res.ChunkCount)
	wantOrder := []struct {
		id       string
		offsetMS int64
	}{
		{"prefix-1", 60_000},
		{"prefix-2", 1_200_000},
		{"live-pre-1", 1_240_000},          // 10s + 1230s
		{"live-before-mid", 13_660_000},    // 12430s + 1230s
		{"mid-gap-1", 13_700_000},          // JustLog in [13661s..13891s]
		{"mid-gap-2", 13_850_000},          // JustLog in [13661s..13891s]
		{"live-after-mid-seam", 13_891_000}, // 12431s + 1460s
		{"live-after-mid-1", 13_892_000},   // 12432s + 1460s
		{"live-after-mid-2", 14_460_000},   // 13000s + 1460s
	}
	if len(msgs) != len(wantOrder) {
		t.Fatalf("decoded %d messages, want %d: %+v", len(msgs), len(wantOrder), msgs)
	}
	for i, want := range wantOrder {
		if msgs[i].ID != want.id || msgs[i].OffsetMS != want.offsetMS {
			t.Errorf("msg[%d] = (id=%q, offset=%d), want (id=%q, offset=%d)",
				i, msgs[i].ID, msgs[i].OffsetMS, want.id, want.offsetMS)
		}
	}
	if msgs[6].Color != "#0000FF" {
		t.Errorf("live-after-mid-seam color = %q, want #0000FF (live message preferred over JustLog)", msgs[6].Color)
	}
}
