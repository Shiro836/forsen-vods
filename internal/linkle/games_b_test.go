package linkle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/querydsl"
)

type gbAudioCall struct {
	ArchiveID  uuid.UUID
	StartMS    int64
	DurationMS int64
}

type gbThumbCall struct {
	Key  string
	Crop bool
}

type gbPoolFake struct {
	links          []db.LinkPoolItem
	hydrated       map[uuid.UUID]db.LinkCandidate
	emotes         map[uuid.UUID][]db.EmoteStat
	vocab          []db.EmoteVocabItem
	listErr        error
	vocabErr       error
	emotesErr      error
	emoteCallSizes []int
}

func (f *gbPoolFake) ListLinks(_ context.Context, _, _ string) ([]db.LinkPoolItem, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]db.LinkPoolItem(nil), f.links...), nil
}

func (f *gbPoolFake) ListChapters(_ context.Context, _, _ string) ([]db.ChapterPoolItem, error) {
	return nil, nil
}

func (f *gbPoolFake) GetLinks(_ context.Context, ids []uuid.UUID) ([]db.LinkCandidate, error) {
	out := make([]db.LinkCandidate, 0, len(ids))
	for _, id := range ids {
		if c, ok := f.hydrated[id]; ok {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *gbPoolFake) GetChapters(_ context.Context, _ []int64) ([]db.ChapterCandidate, error) {
	return nil, nil
}

func (f *gbPoolFake) ListLinkEmotes(_ context.Context, ids []uuid.UUID, maxRank int) (map[uuid.UUID][]db.EmoteStat, error) {
	f.emoteCallSizes = append(f.emoteCallSizes, len(ids))
	if f.emotesErr != nil {
		return nil, f.emotesErr
	}
	out := make(map[uuid.UUID][]db.EmoteStat, len(ids))
	for _, id := range ids {
		em := f.emotes[id]
		if maxRank > 0 && len(em) > maxRank {
			em = em[:maxRank]
		}
		out[id] = append([]db.EmoteStat(nil), em...)
	}
	return out, nil
}

func (f *gbPoolFake) TopEmoteVocab(_ context.Context, limit int) ([]db.EmoteVocabItem, error) {
	if f.vocabErr != nil {
		return nil, f.vocabErr
	}
	if limit > 0 && len(f.vocab) > limit {
		return append([]db.EmoteVocabItem(nil), f.vocab[:limit]...), nil
	}
	return append([]db.EmoteVocabItem(nil), f.vocab...), nil
}

func (f *gbPoolFake) ArchiveDateBounds(_ context.Context) (time.Time, time.Time, error) {
	now := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	return now.AddDate(-1, 0, 0), now, nil
}

func (f *gbPoolFake) HasCachedFrameLayout(_ context.Context, _ uuid.UUID, _ int64) (bool, error) {
	return false, nil
}

type gbClueFake struct {
	mu         sync.Mutex
	audioErr   error
	thumbErr   error
	chatErr    error
	audioCalls []gbAudioCall
	thumbCalls []gbThumbCall
	chatByArch map[uuid.UUID][]ChatBurstMsg
}

func (f *gbClueFake) EnsureLinkVisualClues(_ context.Context, _ db.LinkCandidate, _ LayoutRequirement) (*VisualClueSet, error) {
	return nil, errors.New("unused in games_b_test")
}

func (f *gbClueFake) EnsureChapterVisualClues(_ context.Context, _ db.ChapterCandidate, _ LayoutRequirement) (*VisualClueSet, error) {
	return nil, errors.New("unused in games_b_test")
}

func (f *gbClueFake) LoadCleanChatBurst(_ context.Context, archiveID uuid.UUID, _, _ int64, _ ...string) ([]ChatBurstMsg, error) {
	if f.chatErr != nil {
		return nil, f.chatErr
	}
	f.mu.Lock()
	msgs, ok := f.chatByArch[archiveID]
	f.mu.Unlock()
	if ok {
		return append([]ChatBurstMsg(nil), msgs...), nil
	}
	return []ChatBurstMsg{
		{DtMS: -500, User: "baj_1", Color: "#FF0000", Tokens: []ChatToken{{Text: "line one"}}},
		{DtMS: 0, User: "baj_2", Color: "#00FF00", Tokens: []ChatToken{{Text: "line two"}}},
		{DtMS: 500, User: "baj_3", Color: "#0000FF", Tokens: []ChatToken{{Text: "line three"}}},
		{DtMS: 1000, User: "baj_4", Color: "#FFFFFF", Tokens: []ChatToken{{Text: "line four"}}},
	}, nil
}

func (f *gbClueFake) EnsureAudioClipAsset(_ context.Context, archiveID uuid.UUID, startMS, durationMS int64) (ClueAssetRef, error) {
	f.mu.Lock()
	f.audioCalls = append(f.audioCalls, gbAudioCall{
		ArchiveID:  archiveID,
		StartMS:    startMS,
		DurationMS: durationMS,
	})
	audioErr := f.audioErr
	f.mu.Unlock()
	if audioErr != nil {
		return ClueAssetRef{}, audioErr
	}
	return ClueAssetRef{
		StorageKey:  fmt.Sprintf("linkle/clues/audio/%s_%d_%d.m4a", archiveID.String()[:8], startMS, durationMS),
		ContentType: "audio/mp4",
		DurationMS:  durationMS,
	}, nil
}

func (f *gbClueFake) EnsureThumbAsset(_ context.Context, minioThumbKey string, crop bool) (ClueAssetRef, error) {
	f.mu.Lock()
	f.thumbCalls = append(f.thumbCalls, gbThumbCall{
		Key:  minioThumbKey,
		Crop: crop,
	})
	thumbErr := f.thumbErr
	f.mu.Unlock()
	if thumbErr != nil {
		return ClueAssetRef{}, thumbErr
	}
	suffix := "full"
	if crop {
		suffix = "crop"
	}
	return ClueAssetRef{
		StorageKey:  fmt.Sprintf("linkle/clues/thumb/%s_%s.webp", suffix, minioThumbKey),
		ContentType: "image/webp",
	}, nil
}

func gbTestSigner(storageKey, contentType string) string {
	return "/games/asset/signed:" + storageKey + "|" + contentType
}

func gbSessionFor(gameID string, board json.RawMessage, status string, score int) *db.LinkleSession {
	return &db.LinkleSession{
		ID:         uuid.MustParse("11111111-1111-1111-1111-111111111111"),
		GameID:     gameID,
		Mode:       db.LinkleModePractice,
		Status:     status,
		Score:      score,
		MaxScore:   1000,
		RoundCount: 1,
		Version:    1,
		BoardState: board,
	}
}

func gbPtrInt64(v int64) *int64 { return &v }

func gbMakeVocab(n int) []db.EmoteVocabItem {
	out := make([]db.EmoteVocabItem, 0, n)
	for i := 0; i < n; i++ {
		code := fmt.Sprintf("VocabEmote%02d", i+1)
		out = append(out, db.EmoteVocabItem{
			Code:      code,
			Asset:     fmt.Sprintf("assets/emotes/%s.webp", code),
			LinkCount: 100 - i,
		})
	}
	return out
}

func gbBuildEmotleFixture(rank4Lift float64, muted bool) (*gbPoolFake, *gbClueFake) {
	linkID := uuid.MustParse("20000000-0000-0000-0000-000000000001")
	archID := uuid.MustParse("30000000-0000-0000-0000-000000000001")
	topEmotes := []db.EmoteStat{
		{Code: "OMEGALUL", UniqueUsers: 90, Share: 0.30, Lift: 10.0, Rank: 1, Asset: "assets/emotes/OMEGALUL.webp"},
		{Code: "LULE", UniqueUsers: 72, Share: 0.22, Lift: 8.0, Rank: 2, Asset: "assets/emotes/LULE.webp"},
		{Code: "forsenE", UniqueUsers: 55, Share: 0.16, Lift: 5.0, Rank: 3, Asset: "assets/emotes/forsenE.webp"},
		{Code: "Aware", UniqueUsers: 48, Share: 0.14, Lift: rank4Lift, Rank: 4, Asset: "assets/emotes/Aware.webp"},
		{Code: "PagMan", UniqueUsers: 30, Share: 0.08, Lift: 3.1, Rank: 5, Asset: "assets/emotes/PagMan.webp"},
		{Code: "Clueless", UniqueUsers: 22, Share: 0.06, Lift: 2.5, Rank: 6, Asset: "assets/emotes/Clueless.webp"},
		{Code: "monkaS", UniqueUsers: 18, Share: 0.05, Lift: 2.0, Rank: 7, Asset: "assets/emotes/monkaS.webp"},
		{Code: "KEKW", UniqueUsers: 10, Share: 0.02, Lift: 1.1, Rank: 8, Asset: "assets/emotes/KEKW.webp"},
	}

	// Include a duplicate YouTubeID to verify DedupeLinksByYT is applied.
	dupID := uuid.MustParse("20000000-0000-0000-0000-000000000002")
	views := gbPtrInt64(420_000)
	cand1 := db.LinkCandidate{
		ID:                    linkID,
		ArchiveID:             archID,
		YouTubeID:             "yt_emotle_1",
		Title:                 "Legendary Ugandan Action Trailer",
		ChannelName:           "Wakaliwood",
		ThumbnailKey:          "assets/yt/yt_emotle_1.jpg",
		StartMS:               60_000,
		EndMS:                 180_000,
		WatchedMS:             120_000,
		YTDurationMS:          120_000,
		YTViewCount:           views,
		HasSignals:            true,
		UniqueChatters:        140,
		Peak5sOffsetMS:        95_000,
		DistinctiveEmoteCount: 7,
		Outcome:               db.LinkOutcomeFinished,
		IsMuted:               muted,
		TopEmotes:             topEmotes,
	}
	cand2 := cand1
	cand2.ID = dupID

	pool := &gbPoolFake{
		links: []db.LinkPoolItem{
			{ID: linkID, ArchiveID: archID, YouTubeID: "yt_emotle_1", ChannelName: "Wakaliwood", YTViewCount: views, HasSignals: true, UniqueChatters: 140, DistinctiveEmoteCount: 7, IsMuted: muted},
			{ID: dupID, ArchiveID: archID, YouTubeID: "yt_emotle_1", ChannelName: "Wakaliwood", YTViewCount: views, HasSignals: true, UniqueChatters: 140, DistinctiveEmoteCount: 7, IsMuted: muted},
		},
		hydrated: map[uuid.UUID]db.LinkCandidate{
			linkID: cand1,
			dupID:  cand2,
		},
		vocab: gbMakeVocab(40),
	}
	return pool, &gbClueFake{}
}

// =============================================================================
// Emote-le Tests
// =============================================================================

func gbCheckSpecDSLs(t *testing.T, spec GameSpec) {
	t.Helper()
	if _, err := querydsl.ParseAndCheck(spec.Entity, spec.BaseFilterDSL); err != nil {
		t.Fatalf("%s BaseFilterDSL %q failed querydsl check: %v", spec.ID, spec.BaseFilterDSL, err)
	}
	if _, err := querydsl.ParseAndCheck(spec.Entity, spec.DefaultFilter); err != nil {
		t.Fatalf("%s DefaultFilter %q failed querydsl check: %v", spec.ID, spec.DefaultFilter, err)
	}
}

func TestEmotleSpec(t *testing.T) {
	spec := NewEmotle().Spec()
	gbCheckSpecDSLs(t, spec)
	if spec.ID != GameEmotle || spec.BoardType != BoardTypeKeypad || spec.Entity != "link" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	if !spec.SupportsAudio || !spec.SupportsDaily {
		t.Fatalf("expected SupportsAudio and SupportsDaily true: %+v", spec)
	}
	if !strings.Contains(spec.BaseFilterDSL, "distinctive_emotes >= 3") || !strings.Contains(spec.DefaultFilter, "unique_chatters >= 35") {
		t.Fatalf("unexpected filter DSLs: base=%q default=%q", spec.BaseFilterDSL, spec.DefaultFilter)
	}
}

func TestEmotleDeterministicAndZeroLeak(t *testing.T) {
	plugin := NewEmotle()
	pool, clues := gbBuildEmotleFixture(3.5, false)

	res1, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "emotle-seed-2026-01-01",
		RNG:     SeededRNG("emotle-seed-2026-01-01"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard 1 failed: %v", err)
	}
	res2, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "emotle-seed-2026-01-01",
		RNG:     SeededRNG("emotle-seed-2026-01-01"),
		Pool:    pool,
		Clues:   &gbClueFake{},
	})
	if err != nil {
		t.Fatalf("BuildBoard 2 failed: %v", err)
	}
	if !bytes.Equal(res1.InitialBoard, res2.InitialBoard) {
		t.Fatalf("BuildBoard is not deterministic for identical seed")
	}

	view, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameEmotle, res1.InitialBoard, db.LinkleStatusActive, 0),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	if view.Keypad == nil {
		t.Fatalf("expected KeypadView")
	}
	if len(view.Keypad.Keys) != 24 {
		t.Fatalf("expected 24 keypad keys, got %d", len(view.Keypad.Keys))
	}
	if view.Keypad.TargetSize != 3 {
		t.Fatalf("expected TargetSize=3, got %d", view.Keypad.TargetSize)
	}
	if view.Keypad.AudioURL == "" || view.Keypad.PromptCard.ThumbURL == "" {
		t.Fatalf("expected signed audio & thumb URLs on unmuted link")
	}
	if view.Keypad.PromptCard.OutcomeText != "" {
		t.Fatalf("expected empty OutcomeText on Emote-le prompt card, got %q", view.Keypad.PromptCard.OutcomeText)
	}

	// Zero-leak assertions while active.
	if view.Reveal != nil {
		t.Fatalf("active view must not expose Reveal")
	}
	if len(view.Clues) != 0 {
		t.Fatalf("active view must not expose Top-6 breakdown clues")
	}
	if view.Keypad.PromptCard.WatchURL != "" {
		t.Fatalf("active view must not leak WatchURL, got %q", view.Keypad.PromptCard.WatchURL)
	}
	keySet := make(map[string]struct{}, 24)
	for i, k := range view.Keypad.Keys {
		if k.State != "" {
			t.Fatalf("unguessed keypad key %q leaked state %q", k.Code, k.State)
		}
		if !strings.HasPrefix(k.AssetURL, "/media/") {
			t.Fatalf("expected /media/ asset URL for %q, got %q", k.Code, k.AssetURL)
		}
		keySet[k.Code] = struct{}{}
		if i > 0 && strings.ToLower(view.Keypad.Keys[i-1].Code) > strings.ToLower(k.Code) {
			t.Fatalf("keypad keys not alphabetically ordered at %d (%s > %s)", i, view.Keypad.Keys[i-1].Code, k.Code)
		}
	}
	for _, mustHave := range []string{"OMEGALUL", "LULE", "forsenE", "Aware", "PagMan", "Clueless", "monkaS"} {
		if _, ok := keySet[mustHave]; !ok {
			t.Fatalf("expected exact/near emote %q on keypad", mustHave)
		}
	}
}

func TestEmotleWinPathAndReveal(t *testing.T) {
	plugin := NewEmotle()
	pool, clues := gbBuildEmotleFixture(3.5, false)

	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "emotle-win",
		RNG:     SeededRNG("emotle-win"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}

	var boardState emotleBoardState
	if err := json.Unmarshal(res.InitialBoard, &boardState); err != nil {
		t.Fatalf("unmarshal initial board: %v", err)
	}
	// Find one miss emote on keypad.
	var missCode string
	for _, k := range boardState.Keys {
		if strings.HasPrefix(k.Code, "VocabEmote") {
			missCode = k.Code
			break
		}
	}
	if missCode == "" {
		t.Fatalf("expected at least one vocab miss emote on keypad")
	}

	// Try 1: 1 exact, 1 near, 1 miss -> still active.
	out1, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: res.InitialBoard,
		Action: TurnAction{
			Kind:       "guess",
			EmoteCodes: []string{"OMEGALUL", "Aware", missCode},
		},
	})
	if err != nil {
		t.Fatalf("Try 1 failed: %v", err)
	}
	if out1.Status != db.LinkleStatusActive || out1.Score != 0 {
		t.Fatalf("expected active/0 after Try 1, got %s/%d", out1.Status, out1.Score)
	}

	view1, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameEmotle, out1.NextBoard, out1.Status, out1.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 1 failed: %v", err)
	}
	if len(view1.Keypad.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(view1.Keypad.Rows))
	}
	if view1.Keypad.Rows[0][0].State != "exact" || view1.Keypad.Rows[0][1].State != "near" || view1.Keypad.Rows[0][2].State != "miss" {
		t.Fatalf("unexpected row 1 states: %+v", view1.Keypad.Rows[0])
	}
	// Unguessed exact emote ("LULE") must still have empty state on keypad!
	for _, k := range view1.Keypad.Keys {
		if k.Code == "LULE" && k.State != "" {
			t.Fatalf("unguessed exact emote LULE leaked state %q", k.State)
		}
	}

	// Try 2: all 3 exact (unordered) -> win with score 820!
	out2, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: out1.NextBoard,
		Action: TurnAction{
			Kind:       "guess",
			EmoteCodes: []string{"forsenE", "OMEGALUL", "LULE"},
		},
	})
	if err != nil {
		t.Fatalf("Try 2 failed: %v", err)
	}
	if out2.Status != db.LinkleStatusWon || out2.Score != 820 {
		t.Fatalf("expected won/820 on Try 2, got %s/%d", out2.Status, out2.Score)
	}

	view2, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameEmotle, out2.NextBoard, out2.Status, out2.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 2 failed: %v", err)
	}
	if view2.Reveal == nil || view2.Reveal.WatchURL == "" || view2.Keypad.PromptCard.WatchURL == "" {
		t.Fatalf("expected reveal & WatchURL after win: %+v", view2.Reveal)
	}
	if len(view2.Reveal.Facts) != 6 || len(view2.Clues) != 1 || len(view2.Clues[0].Emotes) != 6 {
		t.Fatalf("expected Top-6 breakdown on finish, got facts=%d clues=%d", len(view2.Reveal.Facts), len(view2.Clues))
	}
	if !strings.Contains(view2.Reveal.ShareText, "🟩🟨⬛") || !strings.Contains(view2.Reveal.ShareText, "🟩🟩🟩") {
		t.Fatalf("unexpected share grid: %q", view2.Reveal.ShareText)
	}

	// Further actions on finished session must fail with ErrSessionNotActive.
	_, err = plugin.ApplyAction(context.Background(), ActionParams{
		Board:  out2.NextBoard,
		Action: TurnAction{Kind: "guess", EmoteCodes: []string{"forsenE", "OMEGALUL", "LULE"}},
	})
	if !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive, got %v", err)
	}
}

func TestEmotleTieTolerance(t *testing.T) {
	plugin := NewEmotle()
	// Rank 3 Lift = 5.0; Rank 4 Lift = 4.3 >= 0.85*5.0 (4.25) -> Rank 4 ("Aware") accepted as exact!
	pool, clues := gbBuildEmotleFixture(4.3, true)
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "emotle-tie",
		RNG:     SeededRNG("emotle-tie"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}

	// Muted link must skip audio gracefully.
	view0, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameEmotle, res.InitialBoard, db.LinkleStatusActive, 0),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	if view0.Keypad.AudioURL != "" {
		t.Fatalf("expected empty AudioURL on muted link, got %q", view0.Keypad.AudioURL)
	}

	// Submitting Rank 1, Rank 2, and tie-tolerant Rank 4 ("Aware") must win on Try 1 (1000 pts)!
	out, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: res.InitialBoard,
		Action: TurnAction{
			Kind:       "guess",
			EmoteCodes: []string{"OMEGALUL", "LULE", "Aware"},
		},
	})
	if err != nil {
		t.Fatalf("ApplyAction tie-tolerant guess failed: %v", err)
	}
	if out.Status != db.LinkleStatusWon || out.Score != 1000 {
		t.Fatalf("expected won/1000 via tie-tolerance, got %s/%d", out.Status, out.Score)
	}
}

func TestEmotleLossAndInvalidActions(t *testing.T) {
	plugin := NewEmotle()
	pool, clues := gbBuildEmotleFixture(3.0, false)
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "emotle-loss",
		RNG:     SeededRNG("emotle-loss"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}

	// Invalid actions.
	badActions := []TurnAction{
		{Kind: "unlock_clue"},
		{Kind: "guess", EmoteCodes: []string{"OMEGALUL", "LULE"}},
		{Kind: "guess", EmoteCodes: []string{"OMEGALUL", "OMEGALUL", "LULE"}},
		{Kind: "guess", EmoteCodes: []string{"OMEGALUL", "LULE", "NOT_ON_KEYPAD"}},
	}
	for i, act := range badActions {
		if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: res.InitialBoard, Action: act}); !errors.Is(err, ErrInvalidAction) {
			t.Fatalf("badAction[%d]: expected ErrInvalidAction, got %v", i, err)
		}
	}

	// 5 tries finding 2 exact emotes total (OMEGALUL + LULE), never 3 in one row -> lost with 300 pts.
	board := res.InitialBoard
	guesses := [][]string{
		{"OMEGALUL", "Aware", "PagMan"},
		{"LULE", "Aware", "PagMan"},
		{"Aware", "PagMan", "Clueless"},
		{"Aware", "PagMan", "monkaS"},
		{"OMEGALUL", "LULE", "Aware"},
	}
	var last *ActionOutcome
	for i, g := range guesses {
		last, err = plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "guess", EmoteCodes: g},
		})
		if err != nil {
			t.Fatalf("guess %d failed: %v", i+1, err)
		}
		board = last.NextBoard
	}
	if last.Status != db.LinkleStatusLost || last.Score != 300 {
		t.Fatalf("expected lost/300 (2 discovered exact * 150), got %s/%d", last.Status, last.Score)
	}

	// Empty pool -> ErrPoolTooNarrow.
	_, err = plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "empty",
		Pool:    &gbPoolFake{},
	})
	if !errors.Is(err, ErrPoolTooNarrow) {
		t.Fatalf("expected ErrPoolTooNarrow, got %v", err)
	}
}

// =============================================================================
// Views Rankle Tests
// =============================================================================

func gbBuildRankleFixture() (*gbPoolFake, *gbClueFake) {
	viewsList := []int64{8_500_000, 1_400_000, 310_000, 62_000, 12_500, 2_500}
	pool := &gbPoolFake{
		hydrated: make(map[uuid.UUID]db.LinkCandidate),
	}
	for i, v := range viewsList {
		id := uuid.MustParse(fmt.Sprintf("40000000-0000-0000-0000-00000000000%d", i+1))
		aid := uuid.MustParse(fmt.Sprintf("50000000-0000-0000-0000-00000000000%d", i+1))
		vp := gbPtrInt64(v)
		ch := fmt.Sprintf("Channel %d", i+1)
		yt := fmt.Sprintf("yt_rankle_%d", i+1)
		pool.links = append(pool.links, db.LinkPoolItem{
			ID:          id,
			ArchiveID:   aid,
			YouTubeID:   yt,
			ChannelName: ch,
			YTViewCount: vp,
			HasSignals:  true,
		})
		pool.hydrated[id] = db.LinkCandidate{
			ID:           id,
			ArchiveID:    aid,
			YouTubeID:    yt,
			Title:        fmt.Sprintf("Video %d", i+1),
			ChannelName:  ch,
			ThumbnailKey: fmt.Sprintf("assets/yt/%s.jpg", yt),
			YTDurationMS: int64((i + 1) * 60_000),
			YTViewCount:  vp,
		}
	}
	return pool, &gbClueFake{}
}

func TestRankleSpec(t *testing.T) {
	spec := NewRankle().Spec()
	gbCheckSpecDSLs(t, spec)
	if spec.ID != GameRankle || spec.BoardType != BoardTypeOrder || spec.Entity != "link" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	if spec.SupportsAudio || !spec.SupportsDaily {
		t.Fatalf("unexpected flags: %+v", spec)
	}
	if !strings.Contains(spec.BaseFilterDSL, "has_views && views > 0") || spec.DefaultFilter != "views >= 5k" {
		t.Fatalf("unexpected filter DSLs: base=%q default=%q", spec.BaseFilterDSL, spec.DefaultFilter)
	}
}

func TestRankleDeterministicZeroLeakAndNotPreSolved(t *testing.T) {
	plugin := NewRankle()
	pool, clues := gbBuildRankleFixture()

	res1, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "rankle-seed-1",
		RNG:     SeededRNG("rankle-seed-1"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard 1 failed: %v", err)
	}
	res2, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "rankle-seed-1",
		RNG:     SeededRNG("rankle-seed-1"),
		Pool:    pool,
		Clues:   &gbClueFake{},
	})
	if err != nil {
		t.Fatalf("BuildBoard 2 failed: %v", err)
	}
	if !bytes.Equal(res1.InitialBoard, res2.InitialBoard) {
		t.Fatalf("Views Rankle BuildBoard is not deterministic")
	}

	// Verify initial order is NEVER already 5/5 solved across 25 seeds.
	for i := 0; i < 25; i++ {
		seed := fmt.Sprintf("rankle-not-solved-%d", i)
		r, err := plugin.BuildBoard(context.Background(), BuildParams{
			SeedKey: seed,
			RNG:     SeededRNG(seed),
			Pool:    pool,
			Clues:   clues,
		})
		if err != nil {
			t.Fatalf("seed %s build failed: %v", seed, err)
		}
		var st rankleBoardState
		if err := json.Unmarshal(r.InitialBoard, &st); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		solved := true
		for idx := range st.CurrentOrder {
			if st.CurrentOrder[idx] != st.TrueOrder[idx] {
				solved = false
				break
			}
		}
		if solved {
			t.Fatalf("seed %s produced an already-solved initial order", seed)
		}
	}

	// Strict zero-leak check while active: NO ViewsText, NO WatchURL, NO Reveal!
	view, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameRankle, res1.InitialBoard, db.LinkleStatusActive, 0),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	if view.Order == nil || len(view.Order.Items) != 5 {
		t.Fatalf("expected 5 order items, got %+v", view.Order)
	}
	if view.Reveal != nil {
		t.Fatalf("active view must not expose Reveal")
	}
	for _, it := range view.Order.Items {
		if it.ViewsText != "" {
			t.Fatalf("active Views Rankle leaked ViewsText=%q on %s", it.ViewsText, it.Key)
		}
		if it.WatchURL != "" {
			t.Fatalf("active Views Rankle leaked WatchURL=%q on %s", it.WatchURL, it.Key)
		}
		if it.ThumbURL == "" {
			t.Fatalf("expected signed ThumbURL on %s", it.Key)
		}
	}
}

func TestRankleLockInWinAndReveal(t *testing.T) {
	plugin := NewRankle()
	pool, clues := gbBuildRankleFixture()
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "rankle-win",
		RNG:     SeededRNG("rankle-win"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}
	var st rankleBoardState
	if err := json.Unmarshal(res.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	tr := st.TrueOrder

	// Try 1: lock #1 (exact), swap #2/#3 (both near), swap #4/#5? Actually swap #2 with #5 (far) and #3 with #4 (near).
	// Order: [tr[0], tr[4], tr[3], tr[2], tr[1]] -> states: exact, far(diff=3), near(diff=1), near(diff=1), far(diff=3)
	guess1 := []string{tr[0], tr[4], tr[3], tr[2], tr[1]}
	out1, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  res.InitialBoard,
		Action: TurnAction{Kind: "guess", OrderKeys: guess1},
	})
	if err != nil {
		t.Fatalf("Try 1 failed: %v", err)
	}
	if out1.Status != db.LinkleStatusActive {
		t.Fatalf("expected active after Try 1, got %s", out1.Status)
	}

	view1, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameRankle, out1.NextBoard, out1.Status, out1.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 1 failed: %v", err)
	}
	if view1.Order.LockedKeys[0] != tr[0] || len(view1.Order.LockedKeys) != 1 {
		t.Fatalf("expected only slot 0 locked to %s, got %+v", tr[0], view1.Order.LockedKeys)
	}
	gotStates := []string{
		view1.Order.History[0].Slots[0].State,
		view1.Order.History[0].Slots[1].State,
		view1.Order.History[0].Slots[2].State,
		view1.Order.History[0].Slots[3].State,
		view1.Order.History[0].Slots[4].State,
	}
	wantStates := []string{"exact", "far", "near", "near", "far"}
	for i := range wantStates {
		if gotStates[i] != wantStates[i] {
			t.Fatalf("slot %d state = %q, want %q", i, gotStates[i], wantStates[i])
		}
	}

	// Attempting to move locked slot 0 must be rejected with ErrInvalidAction!
	violateLock := []string{tr[1], tr[0], tr[2], tr[3], tr[4]}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  out1.NextBoard,
		Action: TurnAction{Kind: "guess", OrderKeys: violateLock},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction when moving locked slot, got %v", err)
	}

	// Try 2: submit exact true order -> won with score 800!
	out2, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  out1.NextBoard,
		Action: TurnAction{Kind: "guess", OrderKeys: tr},
	})
	if err != nil {
		t.Fatalf("Try 2 failed: %v", err)
	}
	if out2.Status != db.LinkleStatusWon || out2.Score != 800 {
		t.Fatalf("expected won/800 on Try 2, got %s/%d", out2.Status, out2.Score)
	}

	view2, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameRankle, out2.NextBoard, out2.Status, out2.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 2 failed: %v", err)
	}
	if view2.Reveal == nil || len(view2.Reveal.Facts) != 5 {
		t.Fatalf("expected Reveal with 5 facts on win: %+v", view2.Reveal)
	}
	for _, it := range view2.Order.Items {
		if it.ViewsText == "" || it.WatchURL == "" {
			t.Fatalf("expected ViewsText and WatchURL revealed on win for %s", it.Key)
		}
	}
	if !strings.Contains(view2.Reveal.ShareText, "🟩🟥🟨🟨🟥") || !strings.Contains(view2.Reveal.ShareText, "🟩🟩🟩🟩🟩") {
		t.Fatalf("unexpected share grid: %q", view2.Reveal.ShareText)
	}
}

func TestRankleLossInvalidAndPoolTooNarrow(t *testing.T) {
	plugin := NewRankle()
	pool, clues := gbBuildRankleFixture()
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "rankle-loss",
		RNG:     SeededRNG("rankle-loss"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}
	var st rankleBoardState
	if err := json.Unmarshal(res.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	tr := st.TrueOrder

	// Invalid guesses.
	for _, bad := range []TurnAction{
		{Kind: "skip_clue"},
		{Kind: "guess", OrderKeys: tr[:4]},
		{Kind: "guess", OrderKeys: []string{tr[0], tr[0], tr[2], tr[3], tr[4]}},
		{Kind: "guess", OrderKeys: []string{tr[0], tr[1], tr[2], tr[3], "opt_99"}},
	} {
		if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: res.InitialBoard, Action: bad}); !errors.Is(err, ErrInvalidAction) {
			t.Fatalf("expected ErrInvalidAction for %+v, got %v", bad, err)
		}
	}

	// 4 misses keeping 2 slots locked -> lost with 300 pts (2 * 150).
	board := res.InitialBoard
	missOrder := []string{tr[0], tr[1], tr[4], tr[2], tr[3]}
	var last *ActionOutcome
	for i := 0; i < 4; i++ {
		last, err = plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "guess", OrderKeys: missOrder},
		})
		if err != nil {
			t.Fatalf("miss %d failed: %v", i+1, err)
		}
		board = last.NextBoard
	}
	if last.Status != db.LinkleStatusLost || last.Score != 300 {
		t.Fatalf("expected lost/300, got %s/%d", last.Status, last.Score)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OrderKeys: tr},
	}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive after loss, got %v", err)
	}

	// Narrow pool (all links within 1.1x views) -> ErrPoolTooNarrow.
	narrow := &gbPoolFake{hydrated: map[uuid.UUID]db.LinkCandidate{}}
	for i := 0; i < 5; i++ {
		id := uuid.New()
		v := gbPtrInt64(10_000 + int64(i*100))
		narrow.links = append(narrow.links, db.LinkPoolItem{
			ID:          id,
			YouTubeID:   fmt.Sprintf("yt_%d", i),
			ChannelName: fmt.Sprintf("Ch_%d", i),
			YTViewCount: v,
		})
	}
	if _, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "narrow",
		RNG:     SeededRNG("narrow"),
		Pool:    narrow,
	}); !errors.Is(err, ErrPoolTooNarrow) {
		t.Fatalf("expected ErrPoolTooNarrow on clustered views, got %v", err)
	}
}

// =============================================================================
// Hear the Chat Tests
// =============================================================================

func gbBuildHearTheChatFixture() (*gbPoolFake, *gbClueFake) {
	emoteSets := [][]string{
		{"OMEGALUL", "LULE", "KEKW", "PagMan"},
		{"Aware", "TrollDespair", "monkaS", "Sadeg"},
		{"forsenCoomer", "BOOBA", "gachiHYPER", "AYAYA"},
		{"cmonBruh", "RlyTho", "WHAT", "HUH"},
		{"FeelsStrongMan", "Clap", "BibleThump", "FeelsOkayMan"},
		{"BatChest", "SOY", "Nerdge", "Pepepains"},
	}

	pool := &gbPoolFake{
		hydrated: make(map[uuid.UUID]db.LinkCandidate),
		emotes:   make(map[uuid.UUID][]db.EmoteStat),
	}
	clues := &gbClueFake{chatByArch: make(map[uuid.UUID][]ChatBurstMsg)}

	for i := 0; i < 6; i++ {
		id := uuid.MustParse(fmt.Sprintf("60000000-0000-0000-0000-00000000000%d", i+1))
		aid := uuid.MustParse(fmt.Sprintf("70000000-0000-0000-0000-00000000000%d", i+1))
		em := make([]db.EmoteStat, 0, 4)
		for r, code := range emoteSets[i] {
			em = append(em, db.EmoteStat{
				Code:        code,
				UniqueUsers: 80 - r*10,
				Share:       0.25 - float64(r)*0.04,
				Lift:        8.0 - float64(r)*1.2,
				Rank:        r + 1,
				Asset:       fmt.Sprintf("assets/emotes/%s.webp", code),
			})
		}
		ch := fmt.Sprintf("Creator %d", i+1)
		yt := fmt.Sprintf("yt_htc_%d", i+1)
		pool.links = append(pool.links, db.LinkPoolItem{
			ID:                    id,
			ArchiveID:             aid,
			YouTubeID:             yt,
			ChannelName:           ch,
			WatchedMS:             40_000,
			HasSignals:            true,
			UniqueChatters:        70,
			PeakCleanMsgs:         12,
			DistinctiveEmoteCount: 4,
			IsMuted:               false,
		})
		pool.emotes[id] = em
		// Put one link's Peak5sOffsetMS very close to StartMS to test clamping!
		peak := int64(30_000)
		if i == 0 {
			peak = 12_000 // peak - 6500 = 5500 < StartMS(10000) -> must clamp to 10000!
		}
		pool.hydrated[id] = db.LinkCandidate{
			ID:                    id,
			ArchiveID:             aid,
			YouTubeID:             yt,
			Title:                 fmt.Sprintf("Secret Video Title %d", i+1),
			ChannelName:           ch,
			ThumbnailKey:          fmt.Sprintf("assets/yt/%s.jpg", yt),
			StartMS:               10_000,
			EndMS:                 50_000,
			WatchedMS:             40_000,
			HasSignals:            true,
			UniqueChatters:        70,
			Peak5sOffsetMS:        peak,
			PeakCleanMsgs:         12,
			DistinctiveEmoteCount: 4,
			TopEmotes:             em,
		}
		clues.chatByArch[aid] = []ChatBurstMsg{
			{DtMS: -200, User: "baj_1", Color: "#ff0000", Tokens: []ChatToken{{Text: fmt.Sprintf("msg 1 for %d", i+1)}}},
			{DtMS: 0, User: "baj_2", Color: "#00ff00", Tokens: []ChatToken{{Text: fmt.Sprintf("msg 2 for %d", i+1)}}},
			{DtMS: 300, User: "baj_3", Color: "#0000ff", Tokens: []ChatToken{{Text: fmt.Sprintf("msg 3 for %d", i+1)}}},
			{DtMS: 600, User: "baj_4", Color: "#aaaaaa", Tokens: []ChatToken{{Text: fmt.Sprintf("msg 4 for %d", i+1)}}},
		}
	}
	return pool, clues
}

func TestHearTheChatSpec(t *testing.T) {
	spec := NewHearTheChat().Spec()
	gbCheckSpecDSLs(t, spec)
	if spec.ID != GameHearTheChat || spec.BoardType != BoardTypeWire || spec.Entity != "link" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	if !spec.SupportsAudio || !spec.SupportsDaily {
		t.Fatalf("expected SupportsAudio and SupportsDaily true: %+v", spec)
	}
	if !strings.Contains(spec.BaseFilterDSL, "!muted") || !strings.Contains(spec.BaseFilterDSL, "watched_ms >= 20s") {
		t.Fatalf("unexpected BaseFilterDSL: %q", spec.BaseFilterDSL)
	}
}

func TestHearTheChatDeterministicAndZeroLeak(t *testing.T) {
	plugin := NewHearTheChat()
	pool, clues := gbBuildHearTheChatFixture()

	res1, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "htc-seed-42",
		RNG:     SeededRNG("htc-seed-42"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard 1 failed: %v", err)
	}
	res2, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "htc-seed-42",
		RNG:     SeededRNG("htc-seed-42"),
		Pool:    pool,
		Clues:   &gbClueFake{chatByArch: clues.chatByArch},
	})
	if err != nil {
		t.Fatalf("BuildBoard 2 failed: %v", err)
	}
	if !bytes.Equal(res1.InitialBoard, res2.InitialBoard) {
		t.Fatalf("Hear the Chat BuildBoard is not deterministic")
	}

	// BuildBoard must ONLY extract the 4x 4.5s clips synchronously (deferring 7.5s clips & cropped thumbs to Try 3)
	// and clamp all audio clip windows to [start_ms, end_ms].
	if len(clues.audioCalls) != 4 {
		t.Fatalf("expected 4 synchronous 4.5s audio calls in BuildBoard, got %d", len(clues.audioCalls))
	}
	for _, call := range clues.audioCalls {
		if call.DurationMS != htcShortAudioMS {
			t.Fatalf("expected BuildBoard audio call duration %dms, got %dms", htcShortAudioMS, call.DurationMS)
		}
		if call.StartMS < 10_000 || call.StartMS+call.DurationMS > 50_000 {
			t.Fatalf("audio clip window [%d, +%d] escaped [10000, 50000]", call.StartMS, call.DurationMS)
		}
	}
	if len(clues.thumbCalls) != 0 {
		t.Fatalf("expected 0 cropped thumb calls during BuildBoard (deferred to Try 3), got %d", len(clues.thumbCalls))
	}
	if len(res1.WarmTargets) != 4 {
		t.Fatalf("expected 4 WarmTargets for deferred 7.5s clips, got %d", len(res1.WarmTargets))
	}
	for i, wt := range res1.WarmTargets {
		if wt.EntityKind != "link" || wt.LinkID == nil || len(wt.OffsetsMS) != 0 {
			t.Fatalf("unexpected WarmTarget[%d]: %+v", i, wt)
		}
		if wt.AudioDurMS != htcLongAudioMS {
			t.Fatalf("expected WarmTarget[%d] AudioDurMS=%d, got %d", i, htcLongAudioMS, wt.AudioDurMS)
		}
		if wt.AudioStart < 10_000 || wt.AudioStart+wt.AudioDurMS > 50_000 {
			t.Fatalf("WarmTarget[%d] window [%d, +%d] escaped [10000, 50000]", i, wt.AudioStart, wt.AudioDurMS)
		}
	}

	view, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameHearTheChat, res1.InitialBoard, db.LinkleStatusActive, 0),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	if view.Wire == nil || !view.Wire.IsAudioMode {
		t.Fatalf("expected WireView with IsAudioMode=true")
	}
	if len(view.Wire.Dossiers) != 4 || len(view.Wire.ChatTargets) != 6 {
		t.Fatalf("expected 4 dossiers & 6 chat targets, got %d & %d", len(view.Wire.Dossiers), len(view.Wire.ChatTargets))
	}
	if view.Reveal != nil {
		t.Fatalf("active view must not expose Reveal")
	}

	// Try 1 zero-leak checks:
	// - 4.5s audio unlocked, 7.5s audio locked with ZERO URL
	// - chat targets have Top-4 emotes, 2 chat lines on Try 1, ZERO Title, ZERO WatchURL, ZERO ThumbURL!
	for _, d := range view.Wire.Dossiers {
		if len(d.Clues) != 2 {
			t.Fatalf("expected 2 audio clue slots on %s, got %d", d.Key, len(d.Clues))
		}
		if d.Clues[0].Locked || d.Clues[0].AudioURL == "" {
			t.Fatalf("expected 4.5s audio unlocked on Try 1 for %s", d.Key)
		}
		if !d.Clues[1].Locked || d.Clues[1].AudioURL != "" {
			t.Fatalf("7.5s audio clue leaked on Try 1 for %s: %+v", d.Key, d.Clues[1])
		}
	}
	for _, ct := range view.Wire.ChatTargets {
		if len(ct.Emotes) != 4 {
			t.Fatalf("expected 4 emotes on %s, got %d", ct.Key, len(ct.Emotes))
		}
		if len(ct.Chat) != 2 {
			t.Fatalf("expected 2 chat lines on Try 1 for %s, got %d", ct.Key, len(ct.Chat))
		}
		if ct.Title != "" || ct.WatchURL != "" || ct.ThumbURL != "" {
			t.Fatalf("Try 1 leaked secret on %s: title=%q watch=%q thumb=%q", ct.Key, ct.Title, ct.WatchURL, ct.ThumbURL)
		}
	}
}

func TestHearTheChatLockInClueEscalationAndWin(t *testing.T) {
	plugin := NewHearTheChat()
	pool, clues := gbBuildHearTheChatFixture()
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "htc-escalate",
		RNG:     SeededRNG("htc-escalate"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}
	var st htcBoardState
	if err := json.Unmarshal(res.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	// Find the 2 decoy target keys (not assigned to any dossier).
	realSet := map[string]bool{}
	for _, d := range st.Dossiers {
		realSet[d.TargetKey] = true
	}
	var decoys []string
	for _, tgt := range st.Targets {
		if !realSet[tgt.Key] {
			decoys = append(decoys, tgt.Key)
		}
	}
	if len(decoys) != 2 {
		t.Fatalf("expected 2 decoy targets, got %d", len(decoys))
	}

	// BuildBoard must defer 7.5s clips and cropped thumbnails until Try 3.
	if len(clues.audioCalls) != 4 || len(clues.thumbCalls) != 0 || len(res.WarmTargets) != 4 {
		t.Fatalf("unexpected BuildBoard asset calls: audio=%d thumbs=%d warm=%d", len(clues.audioCalls), len(clues.thumbCalls), len(res.WarmTargets))
	}

	// Try 1: lock d_0 and d_1 correctly; send d_2 and d_3 to decoys (wrong).
	out1, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: res.InitialBoard,
		Clues: clues,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_0": st.Dossiers[0].TargetKey,
				"d_1": st.Dossiers[1].TargetKey,
				"d_2": decoys[0],
				"d_3": decoys[1],
			},
		},
	})
	if err != nil {
		t.Fatalf("Try 1 failed: %v", err)
	}
	if out1.Status != db.LinkleStatusActive {
		t.Fatalf("expected active after Try 1, got %s", out1.Status)
	}
	if len(clues.audioCalls) != 4 || len(clues.thumbCalls) != 0 {
		t.Fatalf("Try 2 must not eagerly extract Try-3 assets: audio=%d thumbs=%d", len(clues.audioCalls), len(clues.thumbCalls))
	}

	// Inspect Try 2 view:
	// - Locked targets reveal Title + WatchURL; unlocked targets still hide Title + WatchURL + ThumbURL.
	// - All targets now reveal 3 chat lines (+2 more!).
	// - 7.5s audio is still locked on Try 2.
	view2, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameHearTheChat, out1.NextBoard, out1.Status, out1.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 2 failed: %v", err)
	}
	if !view2.Wire.Dossiers[0].Locked || !view2.Wire.Dossiers[1].Locked || view2.Wire.Dossiers[2].Locked || view2.Wire.Dossiers[3].Locked {
		t.Fatalf("unexpected dossier lock state after Try 1: %+v", view2.Wire.Dossiers)
	}
	if !view2.Wire.Dossiers[2].Clues[1].Locked || view2.Wire.Dossiers[2].Clues[1].AudioURL != "" {
		t.Fatalf("7.5s audio should still be locked on Try 2")
	}
	for _, ct := range view2.Wire.ChatTargets {
		if len(ct.Chat) != 3 {
			t.Fatalf("expected 3 chat lines on Try 2 for %s, got %d", ct.Key, len(ct.Chat))
		}
		if ct.ThumbURL != "" {
			t.Fatalf("cropped thumb should still be hidden on Try 2 for %s", ct.Key)
		}
		if ct.LockedBy != "" {
			if ct.Title == "" || ct.WatchURL == "" {
				t.Fatalf("locked target %s should reveal Title and WatchURL", ct.Key)
			}
		} else {
			if ct.Title != "" || ct.WatchURL != "" {
				t.Fatalf("unlocked target %s leaked Title/WatchURL on Try 2", ct.Key)
			}
		}
	}

	// Try 2: wire only unlocked dossiers d_2 and d_3 (omitting locked d_0/d_1) to wrong targets -> escalates to Try 3!
	out2, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: out1.NextBoard,
		Clues: clues,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_2": st.Dossiers[3].TargetKey,
				"d_3": st.Dossiers[2].TargetKey,
			},
		},
	})
	if err != nil {
		t.Fatalf("Try 2 failed: %v", err)
	}
	if len(clues.audioCalls) != 8 {
		t.Fatalf("expected Try 3 to lazily resolve 4x 7.5s clips (total 8 audio calls), got %d", len(clues.audioCalls))
	}
	if len(clues.thumbCalls) != 6 {
		t.Fatalf("expected Try 3 to lazily resolve 6 cropped thumbs, got %d", len(clues.thumbCalls))
	}
	for i, tc := range clues.thumbCalls {
		if !tc.Crop {
			t.Fatalf("expected cropped thumb on Try 3 call %d, got crop=false", i)
		}
	}
	view3, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameHearTheChat, out2.NextBoard, out2.Status, out2.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 3 failed: %v", err)
	}
	// On Try 3: 7.5s extended audio + cropped thumbnails MUST be unlocked!
	for _, d := range view3.Wire.Dossiers {
		if d.Clues[1].Locked || d.Clues[1].AudioURL == "" {
			t.Fatalf("expected 7.5s audio unlocked on Try 3 for %s", d.Key)
		}
	}
	for _, ct := range view3.Wire.ChatTargets {
		if ct.ThumbURL == "" {
			t.Fatalf("expected cropped ThumbURL unlocked on Try 3 for %s", ct.Key)
		}
		if ct.LockedBy == "" && (ct.Title != "" || ct.WatchURL != "") {
			t.Fatalf("unlocked target %s leaked Title/WatchURL on Try 3", ct.Key)
		}
	}

	// Try 3: wire d_2 and d_3 correctly -> won with score 600!
	out3, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: out2.NextBoard,
		Clues: clues,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_2": st.Dossiers[2].TargetKey,
				"d_3": st.Dossiers[3].TargetKey,
			},
		},
	})
	if err != nil {
		t.Fatalf("Try 3 failed: %v", err)
	}
	if len(clues.audioCalls) != 8 || len(clues.thumbCalls) != 6 {
		t.Fatalf("expected no duplicate Try-3 asset resolutions after Try 3, got audio=%d thumbs=%d", len(clues.audioCalls), len(clues.thumbCalls))
	}
	if out3.Status != db.LinkleStatusWon || out3.Score != 600 {
		t.Fatalf("expected won/600 on Try 3, got %s/%d", out3.Status, out3.Score)
	}

	viewWin, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameHearTheChat, out3.NextBoard, out3.Status, out3.Score),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Win failed: %v", err)
	}
	if viewWin.Reveal == nil || len(viewWin.Reveal.Facts) != 4 || viewWin.Reveal.WatchURL == "" {
		t.Fatalf("expected full reveal on win: %+v", viewWin.Reveal)
	}
	if !strings.Contains(viewWin.Reveal.ShareText, "🟩🟩⬛⬛") || !strings.Contains(viewWin.Reveal.ShareText, "🟩🟩🟩🟩") {
		t.Fatalf("unexpected share grid: %q", viewWin.Reveal.ShareText)
	}
	for _, ct := range viewWin.Wire.ChatTargets {
		if ct.Title == "" || ct.WatchURL == "" {
			t.Fatalf("expected all target titles & WatchURLs revealed on game over for %s", ct.Key)
		}
	}
}

func TestHearTheChatLossInvalidAndGracefulMissingAudio(t *testing.T) {
	plugin := NewHearTheChat()
	pool, clues := gbBuildHearTheChatFixture()
	clues.audioErr = errors.New("ffmpeg unavailable in test")

	// Missing audio must be gracefully tolerated during BuildBoard.
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "htc-no-audio",
		RNG:     SeededRNG("htc-no-audio"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard should tolerate audio extraction error, got: %v", err)
	}
	var st htcBoardState
	if err := json.Unmarshal(res.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	// Invalid actions.
	for _, bad := range []TurnAction{
		{Kind: "unlock_clue"},
		{Kind: "guess", Pairs: map[string]string{}},
		{Kind: "guess", Pairs: map[string]string{"d_0": "t_0", "d_1": "t_1", "d_2": "t_2"}}, // missing d_3
		{Kind: "guess", Pairs: map[string]string{"d_0": "t_0", "d_1": "t_0", "d_2": "t_2", "d_3": "t_3"}}, // dup target
		{Kind: "guess", Pairs: map[string]string{"d_0": "t_0", "d_1": "t_1", "d_2": "t_2", "d_3": "t_99"}}, // unknown target
		{Kind: "guess", Pairs: map[string]string{"d_0": "t_0", "d_1": "t_1", "d_2": "t_2", "d_3": "t_3", "d_9": "t_4"}},
	} {
		if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: res.InitialBoard, Action: bad}); !errors.Is(err, ErrInvalidAction) {
			t.Fatalf("expected ErrInvalidAction for %+v, got %v", bad, err)
		}
	}

	// Lock d_0 on Try 1, then fail to wire d_1..d_3 for 4 tries -> lost with score 150.
	realSet := map[string]bool{}
	for _, d := range st.Dossiers {
		realSet[d.TargetKey] = true
	}
	var decoys []string
	for _, tgt := range st.Targets {
		if !realSet[tgt.Key] {
			decoys = append(decoys, tgt.Key)
		}
	}
	out1, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: res.InitialBoard,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_0": st.Dossiers[0].TargetKey,
				"d_1": decoys[0],
				"d_2": decoys[1],
				"d_3": st.Dossiers[1].TargetKey,
			},
		},
	})
	if err != nil {
		t.Fatalf("Try 1 failed: %v", err)
	}

	// Reassigning locked d_0 or wiring unlocked d_1 to locked target must fail!
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: out1.NextBoard,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_0": decoys[0],
				"d_1": decoys[1],
				"d_2": st.Dossiers[3].TargetKey,
				"d_3": st.Dossiers[2].TargetKey,
			},
		},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction when reassigning locked dossier, got %v", err)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: out1.NextBoard,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_1": st.Dossiers[0].TargetKey, // already locked!
				"d_2": decoys[0],
				"d_3": decoys[1],
			},
		},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction when reusing locked target, got %v", err)
	}

	// Burn remaining 3 tries with misses -> lost with score 150.
	board := out1.NextBoard
	var last *ActionOutcome
	for i := 0; i < 3; i++ {
		last, err = plugin.ApplyAction(context.Background(), ActionParams{
			Board: board,
			Action: TurnAction{
				Kind: "guess",
				Pairs: map[string]string{
					"d_1": decoys[0],
					"d_2": decoys[1],
					"d_3": st.Dossiers[1].TargetKey,
				},
			},
		})
		if err != nil {
			t.Fatalf("Try %d failed: %v", i+2, err)
		}
		board = last.NextBoard
	}
	if last.Status != db.LinkleStatusLost || last.Score != 150 {
		t.Fatalf("expected lost/150, got %s/%d", last.Status, last.Score)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", Pairs: map[string]string{"d_1": st.Dossiers[1].TargetKey}},
	}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive after loss, got %v", err)
	}

	// Pool with fewer than 6 links -> ErrPoolTooNarrow.
	smallPool := &gbPoolFake{links: pool.links[:4]}
	if _, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "small",
		RNG:     SeededRNG("small"),
		Pool:    smallPool,
	}); !errors.Is(err, ErrPoolTooNarrow) {
		t.Fatalf("expected ErrPoolTooNarrow, got %v", err)
	}
}

func TestHearTheChatEmoteSampleCapAndNilCluesOnTry3(t *testing.T) {
	plugin := NewHearTheChat()
	pool := &gbPoolFake{
		hydrated: make(map[uuid.UUID]db.LinkCandidate, 220),
		emotes:   make(map[uuid.UUID][]db.EmoteStat, 220),
	}
	clues := &gbClueFake{chatByArch: make(map[uuid.UUID][]ChatBurstMsg)}

	for i := 0; i < 220; i++ {
		id := uuid.MustParse(fmt.Sprintf("80000000-0000-0000-0000-%012d", i+1))
		aid := uuid.MustParse(fmt.Sprintf("90000000-0000-0000-0000-%012d", i+1))
		em := []db.EmoteStat{
			{Code: fmt.Sprintf("EmoteA_%d", i%12), UniqueUsers: 80, Share: 0.30, Lift: 9.0, Rank: 1, Asset: "assets/emotes/a.webp"},
			{Code: fmt.Sprintf("EmoteB_%d", i%17), UniqueUsers: 60, Share: 0.22, Lift: 7.0, Rank: 2, Asset: "assets/emotes/b.webp"},
			{Code: fmt.Sprintf("EmoteC_%d", i%23), UniqueUsers: 45, Share: 0.16, Lift: 5.5, Rank: 3, Asset: "assets/emotes/c.webp"},
			{Code: fmt.Sprintf("EmoteD_%d", i), UniqueUsers: 35, Share: 0.12, Lift: 4.5, Rank: 4, Asset: "assets/emotes/d.webp"},
		}
		yt := fmt.Sprintf("yt_large_%d", i+1)
		ch := fmt.Sprintf("Channel %d", i+1)
		pool.links = append(pool.links, db.LinkPoolItem{
			ID:                    id,
			ArchiveID:             aid,
			YouTubeID:             yt,
			ChannelName:           ch,
			WatchedMS:             45_000,
			HasSignals:            true,
			UniqueChatters:        70,
			PeakCleanMsgs:         12,
			DistinctiveEmoteCount: 4,
		})
		pool.emotes[id] = em
		pool.hydrated[id] = db.LinkCandidate{
			ID:                    id,
			ArchiveID:             aid,
			YouTubeID:             yt,
			Title:                 fmt.Sprintf("Large Pool Video %d", i+1),
			ChannelName:           ch,
			ThumbnailKey:          fmt.Sprintf("assets/yt/%s.jpg", yt),
			StartMS:               10_000,
			EndMS:                 55_000,
			WatchedMS:             45_000,
			HasSignals:            true,
			UniqueChatters:        70,
			Peak5sOffsetMS:        30_000,
			PeakCleanMsgs:         12,
			DistinctiveEmoteCount: 4,
			TopEmotes:             em,
		}
	}

	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "htc-sample-cap",
		RNG:     SeededRNG("htc-sample-cap"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard on 220-link pool failed: %v", err)
	}
	if len(pool.emoteCallSizes) != 1 || pool.emoteCallSizes[0] > htcEmoteSampleLimit {
		t.Fatalf("expected single ListLinkEmotes call capped at <= %d, got %v", htcEmoteSampleLimit, pool.emoteCallSizes)
	}
	if pool.emoteCallSizes[0] != htcEmoteSampleLimit {
		t.Fatalf("expected ListLinkEmotes sample size == %d for 220-link pool, got %d", htcEmoteSampleLimit, pool.emoteCallSizes[0])
	}
	if len(clues.audioCalls) != 4 || len(clues.thumbCalls) != 0 || len(res.WarmTargets) != 4 {
		t.Fatalf("unexpected BuildBoard calls on large pool: audio=%d thumbs=%d warm=%d", len(clues.audioCalls), len(clues.thumbCalls), len(res.WarmTargets))
	}

	// Verify ApplyAction handles Clues == nil gracefully when escalating to Try 3.
	var st htcBoardState
	if err := json.Unmarshal(res.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	wrongPairs := map[string]string{
		"d_0": st.Dossiers[1].TargetKey,
		"d_1": st.Dossiers[2].TargetKey,
		"d_2": st.Dossiers[3].TargetKey,
		"d_3": st.Dossiers[0].TargetKey,
	}
	out1, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  res.InitialBoard,
		Action: TurnAction{Kind: "guess", Pairs: wrongPairs},
	})
	if err != nil {
		t.Fatalf("Try 1 with nil Clues failed: %v", err)
	}
	out2, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  out1.NextBoard,
		Action: TurnAction{Kind: "guess", Pairs: wrongPairs},
	})
	if err != nil {
		t.Fatalf("Try 2 -> Try 3 with nil Clues failed: %v", err)
	}
	var st3 htcBoardState
	if err := json.Unmarshal(out2.NextBoard, &st3); err != nil {
		t.Fatalf("unmarshal Try 3 state: %v", err)
	}
	if st3.ClueTier != 3 {
		t.Fatalf("expected ClueTier=3 after 2 misses, got %d", st3.ClueTier)
	}
}

func TestHearTheChatRichChatPrioritizationAndMaxCapture(t *testing.T) {
	plugin := NewHearTheChat()
	pool, clues := gbBuildHearTheChatFixture()

	// Seed every archive with bare single-emote lines first, followed by rich multi-token & multi-word lines.
	for aid := range clues.chatByArch {
		clues.chatByArch[aid] = []ChatBurstMsg{
			{DtMS: 0, User: "baj_1", Tokens: []ChatToken{{Emote: "LULE", EmoteURL: "/media/lule.webp"}}},
			{DtMS: 100, User: "baj_2", Tokens: []ChatToken{{Text: "what a throw"}, {Emote: "OMEGALUL", EmoteURL: "/media/omegalul.webp"}}},
			{DtMS: 200, User: "baj_3", Tokens: []ChatToken{{Emote: "Aware", EmoteURL: "/media/aware.webp"}}},
			{DtMS: 300, User: "baj_4", Tokens: []ChatToken{{Text: "this video is actually insane"}}},
			{DtMS: 400, User: "baj_5", Tokens: []ChatToken{{Text: "classic"}, {Emote: "LULE", EmoteURL: "/media/lule.webp"}}},
		}
	}

	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "htc-rich-chat",
		RNG:     SeededRNG("htc-rich-chat"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}

	var st htcBoardState
	if err := json.Unmarshal(res.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, tgt := range st.Targets {
		if len(tgt.Chat) != htcMaxChatLines {
			t.Fatalf("expected BuildBoard to capture %d chat lines on %s, got %d", htcMaxChatLines, tgt.Key, len(tgt.Chat))
		}
		// First 3 lines must be the 3 rich lines (baj_2, baj_4, baj_5), followed by fallback single-emote baj_1.
		gotUsers := []string{tgt.Chat[0].User, tgt.Chat[1].User, tgt.Chat[2].User, tgt.Chat[3].User}
		wantUsers := []string{"baj_2", "baj_4", "baj_5", "baj_1"}
		for i := range wantUsers {
			if gotUsers[i] != wantUsers[i] {
				t.Fatalf("target %s chat order = %v, want %v (rich lines first)", tgt.Key, gotUsers, wantUsers)
			}
		}
	}

	view1, err := plugin.RenderPublicView(ViewParams{
		Session: gbSessionFor(GameHearTheChat, res.InitialBoard, db.LinkleStatusActive, 0),
		Signer:  gbTestSigner,
	})
	if err != nil {
		t.Fatalf("RenderPublicView Try 1 failed: %v", err)
	}
	for _, ct := range view1.Wire.ChatTargets {
		if len(ct.Chat) != 2 {
			t.Fatalf("expected 2 chat lines on Try 1 for %s, got %d", ct.Key, len(ct.Chat))
		}
		if ct.Chat[0].User != "baj_2" || ct.Chat[1].User != "baj_4" {
			t.Fatalf("expected Try 1 to show top 2 rich lines (baj_2 & baj_4), got %q & %q", ct.Chat[0].User, ct.Chat[1].User)
		}
	}
}
