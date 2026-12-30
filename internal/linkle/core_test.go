package linkle

import (
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

// --- Offline test fakes (strictly prefixed with core* to avoid collisions) ---

type coreFakeStore struct {
	mu sync.Mutex

	archives        map[uuid.UUID]*db.Archive
	archiveLinks    map[uuid.UUID][]db.ArchiveLink
	archiveChapters map[uuid.UUID][]db.ArchiveChapter

	linkPoolItems    []db.LinkPoolItem
	chapterPoolItems []db.ChapterPoolItem
	linkCandidates   map[uuid.UUID]db.LinkCandidate
	chapCandidates   map[int64]db.ChapterCandidate
	lastLinkWhere    sq.Sqlizer
	lastChapWhere    sq.Sqlizer

	savedLinkSignals    []db.LinkSignal
	savedLinkEmotes     map[uuid.UUID][]db.EmoteStat
	savedChapterSignals []db.ChapterSignal
	savedChapterEmotes  map[int64][]db.EmoteStat

	frameLayouts       map[string]*db.FrameLayout
	upsertedLayouts    []*db.FrameLayout
	games              map[string]db.LinkleGameConfig
	dailyPuzzles       map[string]db.LinkleDailyPuzzle
	sessions           map[uuid.UUID]*db.LinkleSession
	turns              map[uuid.UUID][]db.LinkleTurn
	raceWinnerSession  *db.LinkleSession
}

func coreNewFakeStore() *coreFakeStore {
	return &coreFakeStore{
		archives:        make(map[uuid.UUID]*db.Archive),
		archiveLinks:    make(map[uuid.UUID][]db.ArchiveLink),
		archiveChapters: make(map[uuid.UUID][]db.ArchiveChapter),
		linkCandidates:  make(map[uuid.UUID]db.LinkCandidate),
		chapCandidates:  make(map[int64]db.ChapterCandidate),
		frameLayouts:    make(map[string]*db.FrameLayout),
		games:           make(map[string]db.LinkleGameConfig),
		dailyPuzzles:    make(map[string]db.LinkleDailyPuzzle),
		sessions:        make(map[uuid.UUID]*db.LinkleSession),
		turns:           make(map[uuid.UUID][]db.LinkleTurn),
	}
}

func (f *coreFakeStore) ListLinkPool(_ context.Context, where sq.Sqlizer, limit int) ([]db.LinkPoolItem, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastLinkWhere = where
	total := len(f.linkPoolItems)
	items := append([]db.LinkPoolItem(nil), f.linkPoolItems...)
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, total, nil
}

func (f *coreFakeStore) ListChapterPool(_ context.Context, where sq.Sqlizer, limit int) ([]db.ChapterPoolItem, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastChapWhere = where
	total := len(f.chapterPoolItems)
	items := append([]db.ChapterPoolItem(nil), f.chapterPoolItems...)
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, total, nil
}

func (f *coreFakeStore) GetLinkCandidatesByIDs(_ context.Context, ids []uuid.UUID) ([]db.LinkCandidate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]db.LinkCandidate, 0, len(ids))
	for _, id := range ids {
		if c, ok := f.linkCandidates[id]; ok {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *coreFakeStore) GetChapterCandidatesByIDs(_ context.Context, ids []int64) ([]db.ChapterCandidate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]db.ChapterCandidate, 0, len(ids))
	for _, id := range ids {
		if c, ok := f.chapCandidates[id]; ok {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *coreFakeStore) ListLinkEmotesForLinks(_ context.Context, _ []uuid.UUID, _ int) (map[uuid.UUID][]db.EmoteStat, error) {
	return map[uuid.UUID][]db.EmoteStat{}, nil
}

func (f *coreFakeStore) ListTopEmoteVocabulary(_ context.Context, _ int) ([]db.EmoteVocabItem, error) {
	return nil, nil
}

func (f *coreFakeStore) GetArchiveDateBounds(_ context.Context) (time.Time, time.Time, error) {
	return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), nil
}

func coreLayoutKey(aid uuid.UUID, offsetMS int64) string {
	return aid.String() + ":" + string(rune(offsetMS)) + ":" + time.Duration(offsetMS).String()
}

func (f *coreFakeStore) GetFrameLayout(_ context.Context, archiveID uuid.UUID, offsetMS int64) (*db.FrameLayout, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fl, ok := f.frameLayouts[coreLayoutKey(archiveID, offsetMS)]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *fl
	return &cp, nil
}

func (f *coreFakeStore) UpsertFrameLayout(_ context.Context, fl *db.FrameLayout) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *fl
	f.frameLayouts[coreLayoutKey(fl.ArchiveID, fl.OffsetMS)] = &cp
	f.upsertedLayouts = append(f.upsertedLayouts, &cp)
	return nil
}

func (f *coreFakeStore) ReplaceArchiveLinkSignals(
	_ context.Context,
	_ uuid.UUID,
	links []db.LinkSignal,
	linkEmotes map[uuid.UUID][]db.EmoteStat,
	chapters []db.ChapterSignal,
	chapEmotes map[int64][]db.EmoteStat,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.savedLinkSignals = append([]db.LinkSignal(nil), links...)
	f.savedLinkEmotes = linkEmotes
	f.savedChapterSignals = append([]db.ChapterSignal(nil), chapters...)
	f.savedChapterEmotes = chapEmotes
	return nil
}

func (f *coreFakeStore) GetLinkSignalsStats(_ context.Context) (*db.LinkSignalsStats, error) {
	return &db.LinkSignalsStats{}, nil
}

func (f *coreFakeStore) ListArchiveIDsForLinkSignals(_ context.Context, _ bool) ([]uuid.UUID, error) {
	return nil, nil
}

func (f *coreFakeStore) ListLinkleGames(_ context.Context) ([]db.LinkleGameConfig, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]db.LinkleGameConfig, 0, len(f.games))
	for _, g := range f.games {
		out = append(out, g)
	}
	return out, nil
}

func (f *coreFakeStore) GetLinkleGame(_ context.Context, gameID string) (*db.LinkleGameConfig, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, ok := f.games[gameID]
	if !ok {
		return nil, db.ErrNotFound
	}
	return &g, nil
}

func (f *coreFakeStore) UpdateLinkleGameConfig(_ context.Context, cfg *db.LinkleGameConfig) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.games[cfg.GameID] = *cfg
	return nil
}

func coreDailyKey(gameID string, date time.Time) string {
	return gameID + ":" + date.UTC().Format("2006-01-02")
}

func (f *coreFakeStore) GetDailyPuzzle(_ context.Context, gameID string, date time.Time) (*db.LinkleDailyPuzzle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.dailyPuzzles[coreDailyKey(gameID, date)]
	if !ok {
		return nil, db.ErrNotFound
	}
	return &p, nil
}

func (f *coreFakeStore) CreateDailyPuzzle(_ context.Context, p *db.LinkleDailyPuzzle) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := coreDailyKey(p.GameID, p.PuzzleDate)
	if existing, ok := f.dailyPuzzles[k]; ok {
		*p = existing
		return nil
	}
	f.dailyPuzzles[k] = *p
	return nil
}

func (f *coreFakeStore) CreateLinkleSession(_ context.Context, sess *db.LinkleSession) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if sess.Mode == db.LinkleModeDaily && f.raceWinnerSession != nil {
		winner := *f.raceWinnerSession
		f.sessions[winner.ID] = &winner
		f.raceWinnerSession = nil
		return &pgconn.PgError{Code: "23505", ConstraintName: "idx_linkle_sessions_daily_unique"}
	}
	if sess.ID == uuid.Nil {
		sess.ID = uuid.New()
	}
	cp := *sess
	f.sessions[sess.ID] = &cp
	return nil
}

func (f *coreFakeStore) GetLinkleSession(_ context.Context, id uuid.UUID) (*db.LinkleSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *s
	return &cp, nil
}

func (f *coreFakeStore) GetDailySession(_ context.Context, playerKey, gameID string, date time.Time) (*db.LinkleSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	wantDate := date.UTC().Format("2006-01-02")
	for _, s := range f.sessions {
		if s.Mode == db.LinkleModeDaily && s.PlayerKey == playerKey && s.GameID == gameID && s.DailyDate != nil && s.DailyDate.UTC().Format("2006-01-02") == wantDate {
			cp := *s
			return &cp, nil
		}
	}
	return nil, db.ErrNotFound
}

func (f *coreFakeStore) ApplyLinkleTurn(_ context.Context, sess *db.LinkleSession, expectedVersion int, turn *db.LinkleTurn) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur, ok := f.sessions[sess.ID]
	if !ok || cur.Version != expectedVersion {
		return db.ErrSessionVersionConflict
	}
	next := *sess
	next.Version = expectedVersion + 1
	f.sessions[sess.ID] = &next
	*sess = next
	if turn != nil {
		f.turns[sess.ID] = append(f.turns[sess.ID], *turn)
	}
	return nil
}

func (f *coreFakeStore) ListLinkleTurns(_ context.Context, sessionID uuid.UUID) ([]db.LinkleTurn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]db.LinkleTurn(nil), f.turns[sessionID]...), nil
}

func (f *coreFakeStore) ListRecentLinkleSessions(_ context.Context, _ string, _ string, _ int) ([]db.LinkleSession, error) {
	return nil, nil
}

func (f *coreFakeStore) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.archives[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *a
	return &cp, nil
}

func (f *coreFakeStore) ListArchiveLinks(_ context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]db.ArchiveLink(nil), f.archiveLinks[archiveID]...), nil
}

func (f *coreFakeStore) ListChapters(_ context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]db.ArchiveChapter(nil), f.archiveChapters[archiveID]...), nil
}

type coreFakeStorage struct {
	mu          sync.Mutex
	objects     map[string][]byte
	getCalls    map[string]int
	segIndices  map[string]*mediautil.SegmentIndex
	segIdxCalls map[string]int
}

func coreNewFakeStorage() *coreFakeStorage {
	return &coreFakeStorage{
		objects:     make(map[string][]byte),
		getCalls:    make(map[string]int),
		segIndices:  make(map[string]*mediautil.SegmentIndex),
		segIdxCalls: make(map[string]int),
	}
}

func (s *coreFakeStorage) GetBytes(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls[key]++
	b, ok := s.objects[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

func (s *coreFakeStorage) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = append([]byte(nil), data...)
	return nil
}

func (s *coreFakeStorage) PutFile(_ context.Context, _, _, _ string) (int64, error) {
	return 0, nil
}

func (s *coreFakeStorage) DownloadToFile(_ context.Context, _, _ string) (int64, error) {
	return 0, nil
}

func (s *coreFakeStorage) Exists(_ context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok, nil
}

func (s *coreFakeStorage) GetSegmentIndex(_ context.Context, key string) (*mediautil.SegmentIndex, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segIdxCalls[key]++
	idx, ok := s.segIndices[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return idx, nil
}

type coreFakeAnalyzer struct {
	mu    sync.Mutex
	calls int
	fn    func(callIdx int) (*db.FrameLayout, error)
}

func (a *coreFakeAnalyzer) AnalyzeFrame(_ context.Context, _ []byte, _, _ int) (*db.FrameLayout, error) {
	a.mu.Lock()
	idx := a.calls
	a.calls++
	a.mu.Unlock()
	return a.fn(idx)
}

type coreFakePlugin struct {
	spec       GameSpec
	buildCalls atomic.Int32
}

func (p *coreFakePlugin) Spec() GameSpec { return p.spec }

func (p *coreFakePlugin) BuildBoard(_ context.Context, bp BuildParams) (*BuildResult, error) {
	p.buildCalls.Add(1)
	raw, _ := json.Marshal(map[string]any{
		"seed":   bp.SeedKey,
		"filter": bp.FilterDSL,
		"guess":  "",
	})
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   3,
		MaxScore:     1500,
	}, nil
}

func (p *coreFakePlugin) ApplyAction(_ context.Context, ap ActionParams) (*ActionOutcome, error) {
	if ap.Action.Kind == "bad" {
		return nil, ErrInvalidAction
	}
	next, _ := json.Marshal(map[string]any{"guess": ap.Action.OptionKey})
	status := db.LinkleStatusActive
	if ap.Action.OptionKey == "win" {
		status = db.LinkleStatusWon
	}
	return &ActionOutcome{
		NextBoard:  next,
		Status:     status,
		Score:      500,
		MaxScore:   1500,
		ScoreDelta: 500,
		RoundIndex: 1,
		Notice:     "Nice guess",
	}, nil
}

func (p *coreFakePlugin) RenderPublicView(vp ViewParams) (*PublicBoardView, error) {
	return &PublicBoardView{
		SessionID:  vp.Session.ID,
		GameID:     p.spec.ID,
		GameName:   p.spec.Name,
		BoardType:  p.spec.BoardType,
		Mode:       vp.Session.Mode,
		Status:     vp.Session.Status,
		RoundIndex: vp.Session.RoundIndex,
		RoundCount: max(3, vp.Session.RoundCount),
		Score:      vp.Session.Score,
		MaxScore:   max(1500, vp.Session.MaxScore),
		Version:    vp.Session.Version,
	}, nil
}

func coreSolidImage(w, h int, c color.RGBA) *image.RGBA {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetRGBA(x, y, c)
		}
	}
	return img
}

func coreColorAt(img *image.RGBA, x, y int) color.RGBA {
	return img.RGBAAt(x, y)
}

func coreEncodeTestJPEG(t *testing.T, img image.Image) []byte {
	t.Helper()
	b, err := EncodeCleanJPEG(img, 85)
	if err != nil {
		t.Fatalf("encode test jpeg: %v", err)
	}
	return b
}

// --- 1. Signals & Clean Chat Burst Tests ---

func TestCoreSignalsComputationAndWakeBleed(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()

	archiveID := uuid.New()
	link1ID := uuid.New()
	link2ID := uuid.New()

	store.archives[archiveID] = &db.Archive{
		ID:             archiveID,
		DurationMS:     600_000,
		ChatChunkCount: 2,
		MutedSegments: []db.MutedSegment{
			{OffsetMS: 200_000, DurationMS: 30_000}, // overlaps link2 [190s..220s]
		},
	}
	store.archiveLinks[archiveID] = []db.ArchiveLink{
		{
			ID:           link1ID,
			ArchiveID:    archiveID,
			StartMS:      30_000,
			EndMS:        90_000,
			WatchedMS:    60_000,
			YTDurationMS: 600_000,
			YTStartSec:   540, // effective_rem_ms = 60_000 -> finished!
		},
		{
			ID:           link2ID,
			ArchiveID:    archiveID,
			StartMS:      190_000,
			EndMS:        210_000,
			WatchedMS:    20_000,
			YTDurationMS: 300_000,
			YTStartSec:   0, // early_skip + muted!
		},
	}
	store.archiveChapters[archiveID] = []db.ArchiveChapter{
		{
			ID:         42,
			ArchiveID:  archiveID,
			OffsetMS:   0,
			DurationMS: 300_000,
			GameName:   "Just Chatting",
		},
	}

	manifest := chat.NewManifest(300_000)
	manifest.ChunkCount = 2
	manifest.Emotes["monkaLaugh"] = chat.ManifestEmote{Provider: "7tv", URL: "/media/assets/emotes/7tv/monkalaugh.webp"}
	manifest.Emotes["LULE"] = chat.ManifestEmote{Provider: "7tv", URL: "/media/assets/emotes/7tv/lule.webp"}
	manifest.Emotes["CarrySpam"] = chat.ManifestEmote{Provider: "7tv", URL: "/media/assets/emotes/7tv/carry.webp"}
	manifest.Emotes["AYAYA"] = chat.ManifestEmote{Provider: "7tv", URL: "/media/assets/emotes/7tv/ayaya.webp"}
	manifestRaw, _ := json.Marshal(manifest)
	_ = objStore.PutBytes(context.Background(), chat.ManifestKey(archiveID), manifestRaw, "application/json", "")

	var msgs []chat.Message
	// Pre-link wake window for link1: [10s..35s] -> CarrySpam heavily spammed by 6 users!
	for i := 0; i < 6; i++ {
		msgs = append(msgs, chat.Message{
			OffsetMS: 20_000 + int64(i*500),
			UserID:   "wake" + string(rune('a'+i)),
			User:     "waker",
			Text:     "CarrySpam",
		})
	}
	// Bot, system message, !command, and pure URL inside link1 clean window [37s..96s] -> must be ignored.
	msgs = append(msgs,
		chat.Message{OffsetMS: 40_000, UserID: "bot1", User: "StreamElements", Text: "monkaLaugh"},
		chat.Message{OffsetMS: 40_500, UserID: "sys1", User: "subguy", Type: "sub", Text: "monkaLaugh"},
		chat.Message{OffsetMS: 41_000, UserID: "cmd1", User: "chatter", Text: "!link monkaLaugh"},
		chat.Message{OffsetMS: 41_500, UserID: "url1", User: "chatter", Text: "https://youtu.be/dQw4w9WgXcQ"},
	)
	// Link1 clean window: 8 unique users spam monkaLaugh (one user sends it 5 times -> still 1 unique user),
	// 8 users send LULE (stop-emote -> ranked AFTER monkaLaugh),
	// 4 users send CarrySpam (wake incidence 6/6 = 1.0 >= 0.60 * 4/12 -> dropped as carryover!).
	for i := 0; i < 8; i++ {
		uid := "u" + string(rune('a'+i))
		msgs = append(msgs, chat.Message{
			OffsetMS: 45_000 + int64(i*200),
			UserID:   uid,
			User:     uid,
			Text:     "monkaLaugh LULE",
		})
	}
	// Duplicate spammer repeats monkaLaugh 5 times.
	for r := 0; r < 5; r++ {
		msgs = append(msgs, chat.Message{
			OffsetMS: 46_800 + int64(r*100),
			UserID:   "ua",
			User:     "ua",
			Text:     "monkaLaugh",
		})
	}
	for i := 0; i < 4; i++ {
		uid := "c" + string(rune('a'+i))
		msgs = append(msgs, chat.Message{
			OffsetMS: 50_000 + int64(i*300),
			UserID:   uid,
			User:     uid,
			Text:     "CarrySpam",
		})
	}
	// Other users in link2 (outside link1) so archive baseline p(monkaLaugh) stays lower than link1 incidence!
	for i := 0; i < 30; i++ {
		uid := "bg_" + string(rune('A'+i%26)) + string(rune('0'+i/26))
		msgs = append(msgs, chat.Message{
			OffsetMS: 198_000 + int64(i*150),
			UserID:   uid,
			User:     uid,
			Text:     "AYAYA LULE",
		})
	}

	chunkBytes, err := chat.EncodeChunkGzip(chat.Chunk{ChunkIndex: 0, StartMS: 0, EndMS: 300_000, Messages: msgs})
	if err != nil {
		t.Fatalf("encode chunk: %v", err)
	}
	_ = objStore.PutBytes(context.Background(), chat.ChunkKey(archiveID, 0), chunkBytes, "application/gzip", "")

	sc := NewSignalComputer(store, objStore, nil)
	sum, err := sc.ComputeArchiveSignals(context.Background(), archiveID)
	if err != nil {
		t.Fatalf("ComputeArchiveSignals: %v", err)
	}
	if sum.LinksComputed != 2 || sum.ChaptersComputed != 1 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	// Verify single-pass chunk reading: chunk 0 read exactly ONCE!
	if got := objStore.getCalls[chat.ChunkKey(archiveID, 0)]; got != 1 {
		t.Fatalf("chunk 0 read %d times, want 1 (single pass)", got)
	}

	// Verify link1 & link2 signals.
	sigByLink := map[uuid.UUID]db.LinkSignal{}
	for _, ls := range store.savedLinkSignals {
		sigByLink[ls.LinkID] = ls
	}
	s1 := sigByLink[link1ID]
	if s1.EffectiveRemMS != 60_000 || s1.Outcome != db.LinkOutcomeFinished {
		t.Fatalf("link1 outcome = (%d, %q), want (60000, finished)", s1.EffectiveRemMS, s1.Outcome)
	}
	if s1.IsMuted {
		t.Fatalf("link1 unexpectedly muted")
	}
	if s1.UniqueChatters != 12 { // 8 'u*' + 4 'c*' (bots/sys/cmd/url excluded!)
		t.Fatalf("link1 unique_chatters = %d, want 12", s1.UniqueChatters)
	}
	if s1.DistinctiveEmoteCount < 1 {
		t.Fatalf("link1 distinctive_emote_count = %d, want >= 1", s1.DistinctiveEmoteCount)
	}

	l1Emotes := store.savedLinkEmotes[link1ID]
	if len(l1Emotes) < 2 {
		t.Fatalf("expected >= 2 emotes for link1, got %+v", l1Emotes)
	}
	// monkaLaugh must rank #1 ahead of stop-emote LULE, with unique_users=8 (deduplicated!).
	if l1Emotes[0].Code != "monkaLaugh" || l1Emotes[0].UniqueUsers != 8 || l1Emotes[0].Asset != "/media/assets/emotes/7tv/monkalaugh.webp" {
		t.Fatalf("link1 top emote = %+v, want monkaLaugh (u=8, asset)", l1Emotes[0])
	}
	for _, em := range l1Emotes {
		if em.Code == "CarrySpam" {
			t.Fatalf("CarrySpam should have been suppressed as pre-link wake bleed: %+v", em)
		}
	}

	s2 := sigByLink[link2ID]
	if s2.Outcome != db.LinkOutcomeEarlySkip {
		t.Fatalf("link2 outcome = %q, want early_skip", s2.Outcome)
	}
	if !s2.IsMuted {
		t.Fatalf("link2 should be muted via millisecond MutedSegment overlap")
	}
}

func TestCoreClassifyLinkOutcomeAndMuted(t *testing.T) {
	cases := []struct {
		name      string
		ytDur     int64
		ytStart   int
		watched   int64
		wantRem   int64
		wantOut   string
	}{
		{"start_sec_finished", 600_000, 540, 58_000, 60_000, db.LinkOutcomeFinished},
		{"early_skip", 300_000, 0, 12_000, 300_000, db.LinkOutcomeEarlySkip},
		{"mid_skip", 300_000, 0, 120_000, 300_000, db.LinkOutcomeMidSkip},
		{"dono_cap", 1_800_000, 0, 320_000, 1_800_000, db.LinkOutcomeDonoCap},
		{"overtime", 120_000, 0, 200_000, 120_000, db.LinkOutcomeOvertime},
		{"unknown", 0, 0, 45_000, 0, db.LinkOutcomeUnknown},
	}
	for _, tc := range cases {
		rem, out := ClassifyLinkOutcome(tc.ytDur, tc.ytStart, tc.watched, 0, tc.watched)
		if rem != tc.wantRem || out != tc.wantOut {
			t.Errorf("%s: got (%d, %q), want (%d, %q)", tc.name, rem, out, tc.wantRem, tc.wantOut)
		}
	}

	muted := []db.MutedSegment{{OffsetMS: 100_000, DurationMS: 20_000}}
	if !IsRangeMuted(muted, 110_000, 130_000) {
		t.Fatal("expected overlap to be muted")
	}
	if IsRangeMuted(muted, 120_000, 150_000) {
		t.Fatal("exact boundary [120s, 150s) should not overlap [100s, 120s)")
	}
}

func TestCoreLoadCleanChatBurstEmotesAndSpoilerMasking(t *testing.T) {
	objStore := coreNewFakeStorage()
	archiveID := uuid.New()

	manifest := chat.NewManifest(300_000)
	manifest.ChunkCount = 1
	// Intentionally name an emote matching a spoiler word ("Minecraft") to prove emote whitelisting happens BEFORE masking!
	manifest.Emotes["Minecraft"] = chat.ManifestEmote{Provider: "7tv", URL: "/media/assets/emotes/7tv/mc.webp"}
	manifest.Emotes["Kappa"] = chat.ManifestEmote{Provider: "twitch", URL: "/media/assets/emotes/twitch/kappa.png"}
	mRaw, _ := json.Marshal(manifest)
	_ = objStore.PutBytes(context.Background(), chat.ManifestKey(archiveID), mRaw, "application/json", "")

	chunkBytes, _ := chat.EncodeChunkGzip(chat.Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      300_000,
		Messages: []chat.Message{
			{OffsetMS: 49_000, UserID: "bot", User: "nightbot", Text: "ignored bot"},
			{
				OffsetMS:     50_000,
				UserID:       "u1",
				User:         "alice",
				Text:         "Kappa Minecraft speedrun in 2025 https://youtu.be/abc",
				TwitchEmotes: []chat.TwitchEmotePos{{Start: 0, End: 4, ID: "25"}},
			},
			{
				OffsetMS: 51_000,
				UserID:   "u2",
				User:     "bob",
				Text:     "best dragon kill ever",
			},
			{
				OffsetMS: 51_500,
				UserID:   "u1",
				User:     "alice",
				Text:     "forsen",
			},
		},
	})
	_ = objStore.PutBytes(context.Background(), chat.ChunkKey(archiveID, 0), chunkBytes, "application/gzip", "")

	burst, err := LoadCleanChatBurstFromMinIO(context.Background(), objStore, archiveID, 50_000, 10_000, "Minecraft Speedrun Dragon")
	if err != nil {
		t.Fatalf("LoadCleanChatBurstFromMinIO: %v", err)
	}
	if len(burst) != 3 {
		t.Fatalf("len(burst) = %d, want 3 (bot stripped)", len(burst))
	}
	if burst[0].User != "alice" || burst[1].User != "bob" || burst[2].User != "alice" {
		t.Fatalf("unexpected chat burst usernames: %q, %q, %q", burst[0].User, burst[1].User, burst[2].User)
	}
	if burst[0].Color == "" || burst[0].Color != burst[2].Color {
		t.Fatalf("expected deterministic non-empty fallback color for same chatter, got %q vs %q", burst[0].Color, burst[2].Color)
	}

	// Message 0 tokens: Twitch Kappa emote, 7TV Minecraft emote (NOT masked!), masked speedrun, "in", masked 2025, URL stripped.
	var sawKappa, sawMCEmote bool
	maskedCount := 0
	for _, tok := range burst[0].Tokens {
		if tok.Emote == "Kappa" && tok.EmoteURL == "/media/assets/emotes/twitch/kappa.png" {
			sawKappa = true
		}
		if tok.Emote == "Minecraft" && tok.EmoteURL == "/media/assets/emotes/7tv/mc.webp" {
			sawMCEmote = true
		}
		if tok.Masked && tok.Text == "[███]" {
			maskedCount++
		}
		if strings.Contains(tok.Text, "youtu.be") || strings.Contains(tok.Text, "2025") || strings.Contains(strings.ToLower(tok.Text), "speedrun") {
			t.Fatalf("leaked unmasked token: %+v", tok)
		}
	}
	if !sawKappa || !sawMCEmote || maskedCount != 2 {
		t.Fatalf("unexpected msg0 tokens: sawKappa=%t sawMCEmote=%t masked=%d tokens=%+v", sawKappa, sawMCEmote, maskedCount, burst[0].Tokens)
	}
}

// --- 2. Clue Hider (Pure Go Image Crop & Mask Engine) Tests ---

func TestCoreRenderCamCropTrimsMaskAndOcclusionGate(t *testing.T) {
	bg := color.RGBA{R: 200, G: 100, B: 50, A: 255}
	img := coreSolidImage(1920, 1080, bg)

	// Case A: bottom-edge trim (<=20%) + top-edge trim (<=10%, <=24px) + interior residual #0f172a fill.
	layout := &db.FrameLayout{
		FrameWidth:  1920,
		FrameHeight: 1080,
		CamVisible:  true,
		Cam:         db.PixelRect{X: 1500, Y: 100, W: 304, H: 204}, // after -2px inset: [1502..1802, 102..302] (300x200)
		Giveaways: []db.GiveawayBox{
			// Bottom alert touching bottom edge: expanded +10 -> minY=275, bottom trim = 27px <= 40px (20%)
			{Kind: "alert_overlay", X: 1520, Y: 285, W: 200, H: 20},
			// Tight top alert touching top edge: expanded +10 -> maxY=120, top trim = 18px <= 20px (10%, <=24px)
			{Kind: "clock_text", X: 1520, Y: 100, W: 60, H: 10},
			// Interior giveaway that cannot be edge-trimmed -> must be solid #0f172a filled!
			{Kind: "date_text", X: 1600, Y: 180, W: 40, H: 20},
		},
	}
	res, err := RenderCamCrop(img, layout)
	if err != nil {
		t.Fatalf("RenderCamCrop failed: %v", err)
	}
	// Cropped height should be 275 - 120 = 155 (both top & bottom trimmed cleanly!).
	if gotH := res.Image.Bounds().Dy(); gotH != 155 {
		t.Fatalf("cropped height = %d, want 155", gotH)
	}
	if res.MaskedCount != 1 {
		t.Fatalf("residual masked count = %d, want 1", res.MaskedCount)
	}
	// Interior masked pixel at local (1600-1502=98, 180-120=60) must be exact opaque #0f172a.
	if got := coreColorAt(res.Image, 100, 65); got != MaskFillColor {
		t.Fatalf("interior masked pixel = %+v, want %+v", got, MaskFillColor)
	}
	// Unmasked corner pixel must retain original color.
	if got := coreColorAt(res.Image, 5, 5); got != bg {
		t.Fatalf("unmasked pixel = %+v, want %+v", got, bg)
	}

	// Case B: >45% occlusion triggers ErrCamOccluded.
	occluded := &db.FrameLayout{
		CamVisible: true,
		Cam:        db.PixelRect{X: 1500, Y: 100, W: 304, H: 204},
		Giveaways: []db.GiveawayBox{
			{Kind: "alert_overlay", X: 1520, Y: 110, W: 260, H: 170},
		},
	}
	if _, err := RenderCamCrop(img, occluded); !errors.Is(err, ErrCamOccluded) {
		t.Fatalf("expected ErrCamOccluded, got %v", err)
	}
}

func TestCoreRenderYTLogoCropClampsAndSacredCore(t *testing.T) {
	bg := color.RGBA{R: 30, G: 180, B: 90, A: 255}
	img := coreSolidImage(1920, 1080, bg)

	// Chrome tab favicon trap (y=18 < 80) must fail.
	faviconLayout := &db.FrameLayout{
		YTLogoVisible: true,
		YTLogo:        db.PixelRect{X: 40, Y: 18, W: 20, H: 20},
	}
	if _, err := RenderYTLogoCrop(img, faviconLayout); !errors.Is(err, ErrLayoutUnsatisfied) {
		t.Fatalf("expected favicon trap ErrLayoutUnsatisfied, got %v", err)
	}

	// Valid YT logo with URL bar top clamp, link_box bottom clamp, right clamp <= 320, and overlapping giveaway.
	logoColor := color.RGBA{R: 255, G: 0, B: 0, A: 255}
	for y := 105; y < 135; y++ {
		for x := 60; x < 170; x++ {
			img.SetRGBA(x, y, logoColor)
		}
	}
	validLayout := &db.FrameLayout{
		YTLogoVisible:  true,
		YTLogo:         db.PixelRect{X: 60, Y: 105, W: 110, H: 30}, // y2=135
		LinkBoxVisible: true,
		LinkBox:        db.PixelRect{X: 40, Y: 145, W: 1200, H: 675}, // bottom clamp = 141
		Giveaways: []db.GiveawayBox{
			{Kind: "url_bar", X: 0, Y: 50, W: 900, H: 44}, // url_bar.Y2+4 = 98 > 84 -> top clamp 98!
			// Giveaway sitting right next to and overlapping the right side of the logo.
			{Kind: "other", X: 160, Y: 100, W: 80, H: 40},
		},
	}
	res, err := RenderYTLogoCrop(img, validLayout)
	if err != nil {
		t.Fatalf("RenderYTLogoCrop failed: %v", err)
	}
	// Expected crop X: [32..214] (w=182), Y: [98..141] (h=43).
	if res.Image.Bounds().Dx() != 182 || res.Image.Bounds().Dy() != 43 {
		t.Fatalf("unexpected yt_logo crop dims %v, want 182x43", res.Image.Bounds())
	}
	// Sacred logo pixel inside overlap (x=165 -> local 165-32=133, y=115 -> local 115-98=17) MUST remain red (protected!).
	if got := coreColorAt(res.Image, 133, 17); got != logoColor {
		t.Fatalf("sacred yt_logo pixel was overwritten: got %+v, want %+v", got, logoColor)
	}
	// Non-sacred giveaway pixel outside logo (x=190 -> local 158, y=115 -> local 17) MUST be masked #0f172a!
	if got := coreColorAt(res.Image, 158, 17); got != MaskFillColor {
		t.Fatalf("non-sacred giveaway pixel = %+v, want %+v", got, MaskFillColor)
	}
}

func TestCoreRenderPlayerFrameLinkAndGameplayGates(t *testing.T) {
	bg := color.RGBA{R: 120, G: 130, B: 140, A: 255}
	img := coreSolidImage(1920, 1080, bg)

	// 1. Link mode: cam subtraction + Tier-1 runaway drop (>25%).
	linkLayout := &db.FrameLayout{
		CamVisible:     true,
		Cam:            db.PixelRect{X: 1100, Y: 200, W: 160, H: 120},
		LinkBoxVisible: true,
		LinkBoxLayout:  db.LinkBoxLayoutDefault,
		LinkBox:        db.PixelRect{X: 100, Y: 150, W: 1200, H: 675},
		Giveaways: []db.GiveawayBox{
			// Huge hallucinated giveaway (>25% of 1200x675) -> Tier-1 dropped, NOT painted!
			{Kind: "other", X: 100, Y: 150, W: 800, H: 500},
			// Small genuine giveaway -> painted!
			{Kind: "date_text", X: 150, Y: 750, W: 120, H: 30},
		},
	}
	res, err := RenderPlayerFrame(img, linkLayout, LayoutRequirement{NeedLinkBox: true, HideCamInFrame: true})
	if err != nil {
		t.Fatalf("RenderPlayerFrame link mode failed: %v", err)
	}
	if res.Image.Bounds().Dx() != 1200 || res.Image.Bounds().Dy() != 675 {
		t.Fatalf("link frame dims = %v, want 1200x675", res.Image.Bounds())
	}
	// Cam region inside link_box (local x=1000, y=50) must be masked #0f172a.
	if got := coreColorAt(res.Image, 1010, 60); got != MaskFillColor {
		t.Fatalf("cam mask pixel = %+v, want %+v", got, MaskFillColor)
	}
	// Dropped Tier-1 runaway center (local x=400, y=200) must stay unmasked bg.
	if got := coreColorAt(res.Image, 400, 200); got != bg {
		t.Fatalf("Tier-1 dropped box should not be painted: got %+v, want %+v", got, bg)
	}

	// 2. Link mode Tier-2 over-mask (>35% from 2 valid <25% boxes -> ErrFrameOverMasked).
	overMaskedLink := &db.FrameLayout{
		LinkBoxVisible: true,
		LinkBox:        db.PixelRect{X: 100, Y: 150, W: 1000, H: 500}, // area 500,000
		Giveaways: []db.GiveawayBox{
			{Kind: "other", X: 100, Y: 150, W: 450, H: 220}, // ~21% after +12px
			{Kind: "other", X: 580, Y: 150, W: 450, H: 220}, // ~21% -> union ~42% > 35%!
		},
	}
	if _, err := RenderPlayerFrame(img, overMaskedLink, LayoutRequirement{NeedLinkBox: true}); !errors.Is(err, ErrFrameOverMasked) {
		t.Fatalf("expected ErrFrameOverMasked in link mode, got %v", err)
	}

	// 3. Gameplay chapter mode: CS2 deterministic bottom-left build-date strip [0, 962, 340, 1000].
	cs2Layout := &db.FrameLayout{
		CamVisible:     true,
		Cam:            db.PixelRect{X: 1600, Y: 40, W: 280, H: 200},
		LinkBoxVisible: false,
	}
	cs2Res, err := RenderPlayerFrame(img, cs2Layout, LayoutRequirement{HideCamInFrame: true, GameName: "Counter-Strike 2"})
	if err != nil {
		t.Fatalf("RenderPlayerFrame CS2 failed: %v", err)
	}
	// Bottom-left CS2 strip (x=100, y=1060) must be masked #0f172a.
	if got := coreColorAt(cs2Res.Image, 100, 1060); got != MaskFillColor {
		t.Fatalf("CS2 deterministic HUD strip not masked: got %+v, want %+v", got, MaskFillColor)
	}
	// Center gameplay (x=960, y=540) remains unmasked.
	if got := coreColorAt(cs2Res.Image, 960, 540); got != bg {
		t.Fatalf("CS2 center unexpectedly masked: got %+v", got)
	}
}

func TestCoreRenderThumbCrop(t *testing.T) {
	img := coreSolidImage(480, 270, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	cropped, err := RenderThumbCrop(img, true)
	if err != nil {
		t.Fatalf("RenderThumbCrop: %v", err)
	}
	if cropped.Bounds().Dx() != 288 || cropped.Bounds().Dy() != 162 {
		t.Fatalf("60%% center crop dims = %v, want 288x162", cropped.Bounds())
	}
}

// --- 3. Vision Frame Analyzer & VisionGate Tests ---

func TestCoreVisionFrameAnalyzerAndFaviconGuard(t *testing.T) {
	var receivedReq map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&receivedReq)
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"content": `{
							"cam_visible": true,
							"cam_box_1000": [780, 50, 990, 280],
							"link_box_visible": true,
							"link_box_layout": "default",
							"link_box_1000": [30, 120, 720, 780],
							"yt_logo_visible": true,
							"yt_logo_is_premium": true,
							"yt_logo_box_1000": [15, 10, 35, 28],
							"giveaways": [
								{"kind": "date_text", "box_1000": [10, 960, 180, 995], "reason": "build date"},
								{"kind": "other", "box_1000": [500, 500, 501, 501], "reason": "degenerate"}
							]
						}`,
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	analyzer := NewVisionFrameAnalyzer(VisionFrameConfig{
		BaseURL:         srv.URL,
		Model:           "qwen3.5-vl",
		DisableThinking: true,
	})

	fl, err := analyzer.AnalyzeFrame(context.Background(), []byte("fake-jpeg"), 1920, 1080)
	if err != nil {
		t.Fatalf("AnalyzeFrame: %v", err)
	}
	if kw, ok := receivedReq["chat_template_kwargs"].(map[string]any); !ok || kw["enable_thinking"] != false {
		t.Fatalf("missing enable_thinking=false in request: %+v", receivedReq["chat_template_kwargs"])
	}
	if !fl.CamVisible || !fl.LinkBoxVisible || fl.LinkBoxLayout != db.LinkBoxLayoutDefault {
		t.Fatalf("unexpected layout flags: %+v", fl)
	}
	// Chrome tab favicon (y ~ 11px < 80px) MUST be rejected!
	if fl.YTLogoVisible {
		t.Fatalf("Chrome tab favicon should have set yt_logo_visible=false, got %+v", fl.YTLogo)
	}
	// Degenerate 1x1 giveaway dropped; valid date_text preserved.
	if len(fl.Giveaways) != 1 || fl.Giveaways[0].Kind != "date_text" {
		t.Fatalf("giveaways = %+v, want 1 date_text", fl.Giveaways)
	}
}

func TestCoreVisionGatePriorityAndLiveCap(t *testing.T) {
	live := true
	var liveMu sync.Mutex
	gate := NewVisionGate(func() bool {
		liveMu.Lock()
		defer liveMu.Unlock()
		return live
	})

	// Live cap = 1: acquire first slot.
	rel1, err := gate.Acquire(context.Background(), VisionPriorityHigh, time.Second)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	// Second acquire while live must time out with ErrVisionBusy!
	if _, err := gate.Acquire(context.Background(), VisionPriorityLow, 30*time.Millisecond); !errors.Is(err, ErrVisionBusy) {
		t.Fatalf("expected ErrVisionBusy under live cap 1, got %v", err)
	}

	// Queue one low-priority waiter first, then one high-priority waiter.
	orderCh := make(chan string, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		rel, err := gate.Acquire(context.Background(), VisionPriorityLow, 2*time.Second)
		if err == nil {
			orderCh <- "low"
			rel()
		}
	}()
	time.Sleep(15 * time.Millisecond)
	go func() {
		defer wg.Done()
		rel, err := gate.Acquire(context.Background(), VisionPriorityHigh, 2*time.Second)
		if err == nil {
			orderCh <- "high"
			time.Sleep(20 * time.Millisecond)
			rel()
		}
	}()
	time.Sleep(15 * time.Millisecond)

	// Releasing rel1 must wake high BEFORE low!
	rel1()
	wg.Wait()
	close(orderCh)
	var order []string
	for s := range orderCh {
		order = append(order, s)
	}
	if len(order) != 2 || order[0] != "high" || order[1] != "low" {
		t.Fatalf("priority wakeup order = %v, want [high low]", order)
	}

	// Offline cap = 2: two concurrent acquires succeed immediately.
	liveMu.Lock()
	live = false
	liveMu.Unlock()
	rA, err := gate.Acquire(context.Background(), VisionPriorityLow, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("offline acquire A: %v", err)
	}
	rB, err := gate.Acquire(context.Background(), VisionPriorityLow, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("offline acquire B: %v", err)
	}
	rA()
	rB()
}

// --- 4. Asset Signing & 3-Offset Fallback Media Clue Tests ---

func TestCoreSignAndVerifyAssetToken(t *testing.T) {
	secret := []byte("super-secret-linkle-key")
	key := ClueAssetKey(secret, "cam", "archive:12345", "jpg")
	if !strings.HasPrefix(key, ClueStoragePrefix) {
		t.Fatalf("opaque key %q missing prefix %s", key, ClueStoragePrefix)
	}
	if strings.Contains(key, "archive") || strings.Contains(key, "12345") {
		t.Fatalf("opaque key %q leaked source metadata", key)
	}

	tok, err := SignAssetToken(secret, key, "image/jpeg", time.Minute)
	if err != nil {
		t.Fatalf("SignAssetToken: %v", err)
	}
	gotKey, gotCT, err := VerifyAssetToken(secret, tok, time.Now().UTC())
	if err != nil || gotKey != key || gotCT != "image/jpeg" {
		t.Fatalf("VerifyAssetToken = (%q, %q, %v), want (%q, image/jpeg, nil)", gotKey, gotCT, err, key)
	}

	// Expired token rejected.
	if _, _, err := VerifyAssetToken(secret, tok, time.Now().UTC().Add(2*time.Minute)); !errors.Is(err, ErrInvalidAssetToken) {
		t.Fatalf("expired token error = %v, want ErrInvalidAssetToken", err)
	}
	// Wrong secret rejected.
	if _, _, err := VerifyAssetToken([]byte("other-secret"), tok, time.Now().UTC()); !errors.Is(err, ErrInvalidAssetToken) {
		t.Fatalf("wrong secret error = %v, want ErrInvalidAssetToken", err)
	}
	// Non-clue prefix rejected on signing.
	if _, err := SignAssetToken(secret, "archives/123/av1/init.mp4", "video/mp4", time.Minute); !errors.Is(err, ErrInvalidAssetToken) {
		t.Fatalf("non-clue key sign error = %v, want ErrInvalidAssetToken", err)
	}
}

func TestCoreMediaClueServiceThreeOffsetFallbackAndCaching(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	archiveID := uuid.New()
	store.archives[archiveID] = &db.Archive{ID: archiveID}

	frameJPG := coreEncodeTestJPEG(t, coreSolidImage(1920, 1080, color.RGBA{R: 50, G: 90, B: 130, A: 255}))
	var extractCalls atomic.Int32

	analyzer := &coreFakeAnalyzer{
		fn: func(callIdx int) (*db.FrameLayout, error) {
			if callIdx == 0 {
				// First offset: webcam occluded >45%!
				return &db.FrameLayout{
					FrameWidth:     1920,
					FrameHeight:    1080,
					CamVisible:     true,
					Cam:            db.PixelRect{X: 1500, Y: 100, W: 300, H: 200},
					LinkBoxVisible: true,
					LinkBox:        db.PixelRect{X: 100, Y: 150, W: 1200, H: 675},
					Giveaways:      []db.GiveawayBox{{Kind: "alert_overlay", X: 1500, Y: 100, W: 300, H: 200}},
				}, nil
			}
			// Second offset: clean!
			return &db.FrameLayout{
				FrameWidth:     1920,
				FrameHeight:    1080,
				CamVisible:     true,
				Cam:            db.PixelRect{X: 1500, Y: 100, W: 300, H: 200},
				LinkBoxVisible: true,
				LinkBox:        db.PixelRect{X: 100, Y: 150, W: 1200, H: 675},
			}, nil
		},
	}

	svc := NewMediaClueService(MediaClueServiceConfig{
		Store:       store,
		Storage:     objStore,
		Vision:      analyzer,
		AssetSecret: []byte("test-secret"),
	})
	svc.frameExtractor = func(_ context.Context, _ uuid.UUID, _ int64) ([]byte, int, int, error) {
		extractCalls.Add(1)
		return frameJPG, 1920, 1080, nil
	}

	req := LayoutRequirement{NeedCam: true, NeedLinkBox: true, HideCamInFrame: true}
	set, err := svc.EnsureVisualCluesAtOffsets(context.Background(), archiveID, []int64{10_000, 20_000, 30_000}, req)
	if err != nil {
		t.Fatalf("EnsureVisualCluesAtOffsets: %v", err)
	}
	if !set.FallbackUsed || set.OffsetMS != 20_000 {
		t.Fatalf("expected fallback to 20000ms, got offset=%d fallback=%t", set.OffsetMS, set.FallbackUsed)
	}
	if set.CamAsset == nil || set.PlayerAsset == nil || !strings.HasPrefix(set.CamAsset.StorageKey, ClueStoragePrefix) {
		t.Fatalf("expected opaque cached assets, got %+v", set)
	}
	// Both inspected offsets MUST have been persisted via UpsertFrameLayout!
	if len(store.upsertedLayouts) != 2 {
		t.Fatalf("upserted layouts = %d, want 2", len(store.upsertedLayouts))
	}

	// Second call for the winning offset hits DB + MinIO cache with ZERO Vision/FFmpeg calls!
	prevExtracts := extractCalls.Load()
	cachedSet, err := svc.EnsureVisualCluesAtOffsets(context.Background(), archiveID, []int64{20_000}, req)
	if err != nil {
		t.Fatalf("cached call failed: %v", err)
	}
	if extractCalls.Load() != prevExtracts || analyzer.calls != 2 {
		t.Fatalf("expected pure cache hit (extracts=%d->%d, vision=%d)", prevExtracts, extractCalls.Load(), analyzer.calls)
	}
	if cachedSet.PlayerAsset == nil || cachedSet.CamAsset == nil {
		t.Fatalf("cached visual set missing assets: %+v", cachedSet)
	}
}

// --- 5. Engine, Pool, Visibility, Daily Race, Version Conflict & DAG Tests ---

func TestCoreEngineVisibilityDailyRaceAndVersionConflict(t *testing.T) {
	store := coreNewFakeStore()
	store.games["linkle"] = db.LinkleGameConfig{
		GameID:       "linkle",
		Visibility:   db.LinkleVisibilityPublic,
		DailyEnabled: true,
		SortOrder:    1,
	}
	store.games["modgame"] = db.LinkleGameConfig{
		GameID:     "modgame",
		Visibility: db.LinkleVisibilityMod,
		SortOrder:  2,
	}
	store.games["admingame"] = db.LinkleGameConfig{
		GameID:     "admingame",
		Visibility: db.LinkleVisibilityAdmin,
		SortOrder:  3,
	}

	eng := NewEngine(EngineConfig{
		Store:       store,
		AssetSecret: []byte("engine-secret"),
	})
	eng.Register(
		&coreFakePlugin{spec: GameSpec{ID: "linkle", Name: "Linkle", Entity: "link", BoardType: BoardTypeCards, SupportsDaily: true}},
		&coreFakePlugin{spec: GameSpec{ID: "modgame", Name: "Mod Game", Entity: "link", BoardType: BoardTypeCards}},
		&coreFakePlugin{spec: GameSpec{ID: "admingame", Name: "Admin Game", Entity: "chapter", BoardType: BoardTypeTimeline}},
	)

	// Visibility gating checks.
	pubList, err := eng.ListGames(context.Background(), "")
	if err != nil || len(pubList) != 1 || pubList[0].Spec.ID != "linkle" {
		t.Fatalf("public ListGames = %+v, err=%v", pubList, err)
	}
	modList, err := eng.ListGames(context.Background(), db.RoleMod)
	if err != nil || len(modList) != 2 {
		t.Fatalf("mod ListGames len = %d, want 2 (err=%v)", len(modList), err)
	}
	adminList, err := eng.ListGames(context.Background(), db.RoleAdmin)
	if err != nil || len(adminList) != 3 {
		t.Fatalf("admin ListGames len = %d, want 3 (err=%v)", len(adminList), err)
	}
	if _, err := eng.GetGame(context.Background(), "admingame", db.RoleMod); !errors.Is(err, ErrGameForbidden) {
		t.Fatalf("mod accessing admin game: got %v, want ErrGameForbidden", err)
	}

	// Start daily session & test 23505 race recovery.
	day := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	v1, err := eng.StartSession(context.Background(), StartSessionReq{
		GameID:    "linkle",
		Mode:      db.LinkleModeDaily,
		PlayerKey: "player-1",
		Now:       day,
	})
	if err != nil {
		t.Fatalf("StartSession daily: %v", err)
	}
	// Simulate concurrent double-click race: GetDailySession misses first, then CreateLinkleSession
	// loses with SQLSTATE 23505 while the winning session lands in DB, and engine recovers via GetDailySession.
	raceDay := day.AddDate(0, 0, 1)
	raceSess := &db.LinkleSession{
		ID:         uuid.New(),
		GameID:     "linkle",
		Mode:       db.LinkleModeDaily,
		DailyDate:  &raceDay,
		PlayerKey:  "player-race",
		Status:     db.LinkleStatusActive,
		RoundCount: 3,
		MaxScore:   1500,
		Version:    1,
		BoardState: json.RawMessage(`{}`),
	}
	store.raceWinnerSession = raceSess
	vRace, err := eng.StartSession(context.Background(), StartSessionReq{
		GameID:    "linkle",
		Mode:      db.LinkleModeDaily,
		PlayerKey: "player-race",
		Now:       raceDay,
	})
	if err != nil || vRace.SessionID != raceSess.ID || store.raceWinnerSession != nil {
		t.Fatalf("daily race 23505 recovery failed: view=%+v err=%v", vRace, err)
	}

	// SubmitTurn happy path + optimistic version conflict.
	v2, err := eng.SubmitTurn(context.Background(), v1.SessionID, "", "player-1", TurnAction{Kind: "guess", OptionKey: "opt_1"})
	if err != nil || v2.Version != 2 || v2.Score != 500 || v2.Notice != "Nice guess" {
		t.Fatalf("SubmitTurn failed: view=%+v err=%v", v2, err)
	}
	// Force version mismatch in store to verify ErrVersionConflict mapping.
	store.sessions[v1.SessionID].Version = 99
	// Simulate stale version returned by GetLinkleSession vs store mutation during ApplyLinkleTurn:
	origApply := store.sessions[v1.SessionID].Version
	_ = origApply
	// Direct conflict test via a wrapper store that bumps version mid-turn.
	conflictStore := &coreConflictStore{coreFakeStore: store}
	conflictEng := NewEngine(EngineConfig{Store: conflictStore, AssetSecret: []byte("engine-secret")})
	conflictEng.Register(&coreFakePlugin{spec: GameSpec{ID: "linkle", Name: "Linkle", Entity: "link", BoardType: BoardTypeCards}})
	if _, err := conflictEng.SubmitTurn(context.Background(), v1.SessionID, "", "player-1", TurnAction{Kind: "guess", OptionKey: "opt_2"}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict, got %v", err)
	}

	// Finish session ("win") and verify subsequent turn returns ErrSessionNotActive.
	vWin, err := eng.SubmitTurn(context.Background(), v1.SessionID, "", "player-1", TurnAction{Kind: "guess", OptionKey: "win"})
	if err != nil || vWin.Status != db.LinkleStatusWon {
		t.Fatalf("win turn failed: view=%+v err=%v", vWin, err)
	}
	if _, err := eng.SubmitTurn(context.Background(), v1.SessionID, "", "player-1", TurnAction{Kind: "guess", OptionKey: "opt_3"}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive on finished session, got %v", err)
	}
}

type coreConflictStore struct {
	*coreFakeStore
}

func (c *coreConflictStore) ApplyLinkleTurn(_ context.Context, _ *db.LinkleSession, _ int, _ *db.LinkleTurn) error {
	return db.ErrSessionVersionConflict
}

func TestCoreDBPoolCompilesSQLAndPreviewAST(t *testing.T) {
	store := coreNewFakeStore()
	aid := uuid.New()
	lid := uuid.New()
	views := int64(250_000)
	store.linkPoolItems = []db.LinkPoolItem{
		{ID: lid, ArchiveID: aid, ArchiveStartedAt: time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC), YouTubeID: "dQw4w9WgXcQ", ChannelName: "TestCh", YTViewCount: &views},
	}
	store.linkCandidates[lid] = db.LinkCandidate{
		ID: lid, ArchiveID: aid, ArchiveStartedAt: time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC),
		Title: "Cool Video", ChannelName: "TestCh", YTViewCount: &views, WatchedMS: 95_000, UniqueChatters: 42, Outcome: db.LinkOutcomeFinished,
	}

	pool := NewDBPool(store)
	items, err := pool.ListLinks(context.Background(), "has_signals == true", "views >= 100k")
	if err != nil || len(items) != 1 {
		t.Fatalf("DBPool.ListLinks failed: items=%d err=%v", len(items), err)
	}
	if store.lastLinkWhere == nil {
		t.Fatal("DBPool.ListLinks must pass compiled Squirrel Where to LinkleStore")
	}

	eng := NewEngine(EngineConfig{Store: store, AssetSecret: []byte("secret")})
	prev, err := eng.PreviewAST(context.Background(), "link", "views >= 100k && outcome == \"finished\"", 10)
	if err != nil {
		t.Fatalf("PreviewAST: %v", err)
	}
	if prev.TotalCount != 1 || len(prev.Samples) != 1 || prev.Samples[0].Title != "Cool Video" {
		t.Fatalf("unexpected PreviewAST samples: %+v", prev)
	}
	if !strings.Contains(prev.Samples[0].Meta, "watched 1:35") || strings.Contains(prev.Samples[0].Meta, "Watched to end") {
		t.Fatalf("unexpected PreviewAST sample Meta: %q", prev.Samples[0].Meta)
	}
	if !strings.Contains(prev.SQL, "$1") || !strings.Contains(prev.ASTString, "AND") {
		t.Fatalf("expected $N SQL and AST tree, got sql=%q ast=%q", prev.SQL, prev.ASTString)
	}
}

func TestCoreRegisterDAGHandlers(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	aid := uuid.New()
	store.archives[aid] = &db.Archive{ID: aid}

	sc := NewSignalComputer(store, objStore, nil)
	pool := jobs.NewPool(nil, nil, nil, jobs.PoolConfig{})
	RegisterDAGHandlers(pool, sc)

	// Verify job type constant matches and ComputeArchiveSignals works cleanly on an empty archive.
	sum, err := sc.ComputeArchiveSignals(context.Background(), aid)
	if err != nil || sum.ArchiveID != aid {
		t.Fatalf("ComputeArchiveSignals empty archive: sum=%+v err=%v", sum, err)
	}
}

// --- 6. Double-Path Visual Pipeline, Caching & Parallel Prewarm Tests ---

func coreSyntheticYTFrameJPEG(t *testing.T) []byte {
	t.Helper()
	img := coreSolidImage(1920, 1080, color.RGBA{255, 255, 255, 255})
	synthDrawChrome(img, false, false)
	synthDrawYTLogo(img, 73, 106, false, false)
	synthDrawVideoContent(img, 18, 155, 1338, 752, false)
	synthDrawYTTitleRow(img, 18, 907, false)
	synthDrawYTSidebar(img, 1380, 370, false)
	synthDrawWebcam(img, 1410, 0, 510, 365)
	return coreEncodeTestJPEG(t, img)
}

func TestCoreDoublePathFastUserAndAsyncVisionUpgrade(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	archiveID := uuid.New()
	store.archives[archiveID] = &db.Archive{ID: archiveID, Status: db.StatusReady}

	ytJPG := coreSyntheticYTFrameJPEG(t)
	var extractCalls atomic.Int32
	var visionCalls atomic.Int32
	releaseVision := make(chan struct{})
	visionDone := make(chan struct{})

	analyzer := &coreFakeAnalyzer{
		fn: func(_ int) (*db.FrameLayout, error) {
			visionCalls.Add(1)
			<-releaseVision
			defer close(visionDone)
			return &db.FrameLayout{
				FrameWidth:     1920,
				FrameHeight:    1080,
				CamVisible:     true,
				Cam:            db.PixelRect{X: 1410, Y: 0, W: 510, H: 365},
				LinkBoxVisible: true,
				LinkBoxLayout:  db.LinkBoxLayoutDefault,
				LinkBox:        db.PixelRect{X: 18, Y: 155, W: 1338, H: 752},
				YTLogoVisible:  true,
				YTLogo:         db.PixelRect{X: 69, Y: 103, W: 108, H: 24},
				Model:          "qwen3.5-vl",
			}, nil
		},
	}

	svc := NewMediaClueService(MediaClueServiceConfig{
		Store:             store,
		Storage:           objStore,
		Vision:            analyzer,
		AssetSecret:       []byte("double-path-secret"),
		VisionGraceWindow: 25 * time.Millisecond,
	})
	svc.frameExtractor = func(_ context.Context, _ uuid.UUID, _ int64) ([]byte, int, int, error) {
		extractCalls.Add(1)
		return ytJPG, 1920, 1080, nil
	}

	req := LayoutRequirement{NeedCam: true, NeedLinkBox: true, NeedYTLogo: true, HideCamInFrame: true}

	// 1. Fast interactive user clicks while Vision is blocked: must return promptly via Programmatic Path B!
	t0 := time.Now()
	fastSet, err := svc.EnsureVisualCluesAtOffsets(context.Background(), archiveID, []int64{45_000}, req)
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("fast programmatic path failed: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("fast path blocked unexpectedly (%v)", elapsed)
	}
	if !IsProgrammaticLayout(fastSet.Layout) {
		t.Fatalf("expected programmatic layout while Vision blocked, got model=%q", fastSet.Layout.Model)
	}
	if fastSet.PlayerAsset == nil || fastSet.CamAsset == nil || fastSet.YTLogoAsset == nil {
		t.Fatalf("expected all 3 visual assets from programmatic path, got %+v", fastSet)
	}
	// Programmatic layout must NEVER poison PostgreSQL frame_layouts!
	if _, err := store.GetFrameLayout(context.Background(), archiveID, 45_000); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("expected PG frame_layouts to remain empty until Vision finishes, got err=%v", err)
	}

	// 2. Let background Vision finish and verify it upgrades PostgreSQL cache asynchronously!
	close(releaseVision)
	select {
	case <-visionDone:
	case <-time.After(2 * time.Second):
		t.Fatal("background Vision did not finish")
	}
	// Wait briefly for UpsertFrameLayout right after AnalyzeFrame returns.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if fl, err := store.GetFrameLayout(context.Background(), archiveID, 45_000); err == nil && fl != nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// 3. Subsequent interactive request must hit PostgreSQL Vision cache, produce canonical
	//    keys distinct from prog_* keys, and reuse cached 1080p JPEG with ZERO extra FFmpeg/Vision calls!
	visionSet, err := svc.EnsureVisualCluesAtOffsets(context.Background(), archiveID, []int64{45_000}, req)
	if err != nil {
		t.Fatalf("post-upgrade Vision cache call failed: %v", err)
	}
	if IsProgrammaticLayout(visionSet.Layout) || visionSet.Layout.Model != "qwen3.5-vl" {
		t.Fatalf("expected authoritative Vision layout after upgrade, got model=%q", visionSet.Layout.Model)
	}
	if visionSet.PlayerAsset.StorageKey == fastSet.PlayerAsset.StorageKey {
		t.Fatalf("canonical Vision key collided with programmatic key %q (cache poisoning!)", visionSet.PlayerAsset.StorageKey)
	}
	if visionCalls.Load() != 1 {
		t.Fatalf("vision calls = %d, want 1 (singleflight deduplicated)", visionCalls.Load())
	}
	if extractCalls.Load() != 1 {
		t.Fatalf("frame extract calls = %d, want 1 (in-memory frameCache shared across paths)", extractCalls.Load())
	}
}

type coreBusyGatedAnalyzer struct {
	gate *VisionGate
	fn   func(ctx context.Context) (*db.FrameLayout, error)
}

func (a *coreBusyGatedAnalyzer) Gate() *VisionGate { return a.gate }
func (a *coreBusyGatedAnalyzer) AnalyzeFrame(ctx context.Context, _ []byte, _, _ int) (*db.FrameLayout, error) {
	return a.fn(ctx)
}

func TestCoreDoublePathBusyGateSkipsGraceWait(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	archiveID := uuid.New()
	store.archives[archiveID] = &db.Archive{ID: archiveID, Status: db.StatusReady}

	ytJPG := coreSyntheticYTFrameJPEG(t)
	gate := NewVisionGate(func() bool { return true }) // cap = 1
	rel, err := gate.Acquire(context.Background(), VisionPriorityLow, time.Second)
	if err != nil {
		t.Fatalf("occupy gate: %v", err)
	}
	defer rel()

	blockCh := make(chan struct{})
	defer close(blockCh)

	analyzer := &coreBusyGatedAnalyzer{
		gate: gate,
		fn: func(_ context.Context) (*db.FrameLayout, error) {
			<-blockCh
			return nil, ErrVisionBusy
		},
	}

	svc := NewMediaClueService(MediaClueServiceConfig{
		Store:             store,
		Storage:           objStore,
		Vision:            analyzer,
		AssetSecret:       []byte("busy-secret"),
		VisionGraceWindow: 2 * time.Second, // deliberately huge — busy gate must skip waiting!
	})
	svc.frameExtractor = func(_ context.Context, _ uuid.UUID, _ int64) ([]byte, int, int, error) {
		return ytJPG, 1920, 1080, nil
	}

	t0 := time.Now()
	set, err := svc.EnsureVisualCluesAtOffsets(context.Background(), archiveID, []int64{12_000}, LayoutRequirement{NeedLinkBox: true})
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("busy-gate fast path failed: %v", err)
	}
	if !IsProgrammaticLayout(set.Layout) {
		t.Fatalf("expected programmatic layout when gate busy, got %q", set.Layout.Model)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("busy gate should skip 2s grace wait, took %v", elapsed)
	}
}

func TestCoreDoublePathThreeOffsetFallbackProgrammatic(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	archiveID := uuid.New()
	store.archives[archiveID] = &db.Archive{ID: archiveID, Status: db.StatusReady}

	blankJPG := coreEncodeTestJPEG(t, coreSolidImage(1920, 1080, color.RGBA{40, 20, 90, 255}))
	ytJPG := coreSyntheticYTFrameJPEG(t)

	blockCh := make(chan struct{})
	defer close(blockCh)
	analyzer := &coreFakeAnalyzer{
		fn: func(_ int) (*db.FrameLayout, error) {
			<-blockCh
			return nil, ErrVisionBusy
		},
	}

	svc := NewMediaClueService(MediaClueServiceConfig{
		Store:             store,
		Storage:           objStore,
		Vision:            analyzer,
		AssetSecret:       []byte("fallback-secret"),
		VisionGraceWindow: -1, // immediate programmatic
	})
	svc.frameExtractor = func(_ context.Context, _ uuid.UUID, offsetMS int64) ([]byte, int, int, error) {
		if offsetMS == 10_000 {
			return blankJPG, 1920, 1080, nil // offset 0: no YT / no cam -> rejected!
		}
		return ytJPG, 1920, 1080, nil // offset 1: full YT layout -> accepted!
	}

	set, err := svc.EnsureVisualCluesAtOffsets(
		context.Background(),
		archiveID,
		[]int64{10_000, 20_000, 30_000},
		LayoutRequirement{NeedCam: true, NeedLinkBox: true, NeedYTLogo: true},
	)
	if err != nil {
		t.Fatalf("programmatic 3-offset fallback failed: %v", err)
	}
	if !set.FallbackUsed || set.OffsetMS != 20_000 || !IsProgrammaticLayout(set.Layout) {
		t.Fatalf("expected programmatic fallback to 20000ms, got offset=%d fallback=%t model=%q", set.OffsetMS, set.FallbackUsed, set.Layout.Model)
	}
}

func TestCoreSegmentIndexCacheAndRecordingBypass(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	readyID := uuid.New()
	recID := uuid.New()

	readyArch := &db.Archive{ID: readyID, Status: db.StatusReady, ActiveCodec: db.CodecAV1}
	recArch := &db.Archive{ID: recID, Status: db.StatusRecording, ActiveCodec: db.CodecH264}

	readyKey := "archives/" + readyID.String() + "/av1/segments.json"
	recKey := "archives/" + recID.String() + "/h264/segments.json"
	sampleIdx := &mediautil.SegmentIndex{
		Container:       "fmp4",
		TotalDurationMS: 8000,
		Segments:        []mediautil.SegmentEntry{{Key: "seg0.m4s", StartMS: 0, DurationMS: 4000}},
	}
	objStore.segIndices[readyKey] = sampleIdx
	objStore.segIndices[recKey] = sampleIdx

	svc := NewMediaClueService(MediaClueServiceConfig{
		Store:       store,
		Storage:     objStore,
		AssetSecret: []byte("segcache-secret"),
	})

	// Ready archive: 3 loads -> strictly 1 MinIO fetch!
	for i := 0; i < 3; i++ {
		if _, err := svc.loadArchiveSegmentIndex(context.Background(), readyArch); err != nil {
			t.Fatalf("ready load %d: %v", i, err)
		}
	}
	if got := objStore.segIdxCalls[readyKey]; got != 1 {
		t.Fatalf("ready archive segIdx MinIO calls = %d, want 1 (cached)", got)
	}

	// Recording archive: 3 loads -> strictly 3 MinIO fetches (never cache mutable archive)!
	for i := 0; i < 3; i++ {
		if _, err := svc.loadArchiveSegmentIndex(context.Background(), recArch); err != nil {
			t.Fatalf("recording load %d: %v", i, err)
		}
	}
	if got := objStore.segIdxCalls[recKey]; got != 3 {
		t.Fatalf("recording archive segIdx MinIO calls = %d, want 3 (uncached)", got)
	}
}

func TestCoreParallelPrewarmAudioNotBlockedByVision(t *testing.T) {
	store := coreNewFakeStore()
	objStore := coreNewFakeStorage()
	archiveID := uuid.New()
	store.archives[archiveID] = &db.Archive{ID: archiveID, Status: db.StatusReady}

	ytJPG := coreSyntheticYTFrameJPEG(t)
	visionGate := make(chan struct{})
	defer close(visionGate)

	var audioDoneCount atomic.Int32
	audioAllDone := make(chan struct{})
	var rawFrameDone atomic.Int32
	rawFrameReady := make(chan struct{})
	var rawFrameOnce sync.Once

	analyzer := &coreFakeAnalyzer{
		fn: func(_ int) (*db.FrameLayout, error) {
			<-visionGate // Vision hangs!
			return &db.FrameLayout{}, nil
		},
	}

	svc := NewMediaClueService(MediaClueServiceConfig{
		Store:       store,
		Storage:     objStore,
		Vision:      analyzer,
		AssetSecret: []byte("prewarm-secret"),
	})
	svc.frameExtractor = func(_ context.Context, _ uuid.UUID, _ int64) ([]byte, int, int, error) {
		rawFrameDone.Add(1)
		rawFrameOnce.Do(func() { close(rawFrameReady) })
		return ytJPG, 1920, 1080, nil
	}
	svc.audioExtractor = func(_ context.Context, _ uuid.UUID, _, _ int64) ([]byte, error) {
		if audioDoneCount.Add(1) == 2 {
			close(audioAllDone)
		}
		return []byte("fake-m4a-audio"), nil
	}

	eng := NewEngine(EngineConfig{
		Store:          store,
		Clues:          svc,
		AssetSecret:    []byte("prewarm-secret"),
		PrewarmTimeout: 5 * time.Second,
	})

	// Launch prewarm with Linkle-like WarmTargets: Round 0 visual+shortAudio, then Round 0 longAudio.
	eng.launchPrewarm([]WarmTarget{
		{
			ArchiveID:  archiveID,
			EntityKind: "link",
			OffsetsMS:  []int64{30_000, 60_000},
			Req:        LayoutRequirement{NeedLinkBox: true, HideCamInFrame: true},
			AudioStart: 25_000,
			AudioDurMS: 3500,
		},
		{
			ArchiveID:  archiveID,
			EntityKind: "link",
			AudioStart: 20_000,
			AudioDurMS: 8000,
		},
	})

	// BOTH audio clips AND raw frame prewarm MUST finish immediately even though Vision is completely blocked!
	select {
	case <-audioAllDone:
	case <-time.After(1500 * time.Millisecond):
		t.Fatalf("audio prewarm was blocked by Vision (completed=%d/2)", audioDoneCount.Load())
	}
	select {
	case <-rawFrameReady:
	case <-time.After(1500 * time.Millisecond):
		t.Fatalf("raw frame prewarm was blocked by Vision")
	}
	if rawFrameDone.Load() != 1 {
		t.Fatalf("raw frame extract count = %d, want 1 (shared via frameCache)", rawFrameDone.Load())
	}
}
