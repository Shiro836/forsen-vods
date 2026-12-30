package linkle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

type gaFakePool struct {
	links         []db.LinkPoolItem
	chapters      []db.ChapterPoolItem
	linkDetails   map[uuid.UUID]db.LinkCandidate
	chapDetails   map[int64]db.ChapterCandidate
	emotes        map[uuid.UUID][]db.EmoteStat
	minDate       time.Time
	maxDate       time.Time
	cachedLayouts map[string]bool

	lastLinkBaseDSL    string
	lastLinkUserDSL    string
	lastChapterBaseDSL string
	lastChapterUserDSL string
}

func gaLayoutKey(archiveID uuid.UUID, offsetMS int64) string {
	return fmt.Sprintf("%s:%d", archiveID.String(), offsetMS)
}

func (f *gaFakePool) ListLinks(_ context.Context, baseDSL, userDSL string) ([]db.LinkPoolItem, error) {
	f.lastLinkBaseDSL = baseDSL
	f.lastLinkUserDSL = userDSL
	return append([]db.LinkPoolItem(nil), f.links...), nil
}

func (f *gaFakePool) ListChapters(_ context.Context, baseDSL, userDSL string) ([]db.ChapterPoolItem, error) {
	f.lastChapterBaseDSL = baseDSL
	f.lastChapterUserDSL = userDSL
	return append([]db.ChapterPoolItem(nil), f.chapters...), nil
}

func (f *gaFakePool) GetLinks(_ context.Context, ids []uuid.UUID) ([]db.LinkCandidate, error) {
	out := make([]db.LinkCandidate, 0, len(ids))
	for _, id := range ids {
		if l, ok := f.linkDetails[id]; ok {
			out = append(out, l)
		}
	}
	return out, nil
}

func (f *gaFakePool) GetChapters(_ context.Context, ids []int64) ([]db.ChapterCandidate, error) {
	out := make([]db.ChapterCandidate, 0, len(ids))
	for _, id := range ids {
		if ch, ok := f.chapDetails[id]; ok {
			out = append(out, ch)
		}
	}
	return out, nil
}

func (f *gaFakePool) ListLinkEmotes(_ context.Context, ids []uuid.UUID, maxRank int) (map[uuid.UUID][]db.EmoteStat, error) {
	out := make(map[uuid.UUID][]db.EmoteStat, len(ids))
	for _, id := range ids {
		stats := f.emotes[id]
		if maxRank > 0 && len(stats) > maxRank {
			stats = stats[:maxRank]
		}
		out[id] = append([]db.EmoteStat(nil), stats...)
	}
	return out, nil
}

func (f *gaFakePool) TopEmoteVocab(_ context.Context, _ int) ([]db.EmoteVocabItem, error) {
	return nil, nil
}

func (f *gaFakePool) ArchiveDateBounds(_ context.Context) (time.Time, time.Time, error) {
	return f.minDate, f.maxDate, nil
}

func (f *gaFakePool) HasCachedFrameLayout(_ context.Context, archiveID uuid.UUID, offsetMS int64) (bool, error) {
	if f.cachedLayouts == nil {
		return false, nil
	}
	return f.cachedLayouts[gaLayoutKey(archiveID, offsetMS)], nil
}

type gaFakeClues struct {
	mu                 sync.Mutex
	omitYTLogo         bool
	failVisual         bool
	failAudio          bool
	failChat           bool
	thumbCropCalls     []bool
	chapterReqs        []LayoutRequirement
	linkReqs           []LayoutRequirement
	chatSpoilerHints   [][]string
	visualCallCount    int
	audioCallCount     int
	audioDurs          []int64
}

func (c *gaFakeClues) EnsureLinkVisualClues(_ context.Context, link db.LinkCandidate, req LayoutRequirement) (*VisualClueSet, error) {
	c.mu.Lock()
	c.visualCallCount++
	c.linkReqs = append(c.linkReqs, req)
	failVisual := c.failVisual
	omitYTLogo := c.omitYTLogo
	c.mu.Unlock()

	if failVisual {
		return nil, ErrVisionUnavailable
	}
	if omitYTLogo && req.NeedYTLogo {
		return nil, ErrLayoutUnsatisfied
	}
	vis := &VisualClueSet{
		ArchiveID: link.ArchiveID,
		OffsetMS:  link.StartMS + 5000,
		Layout: &db.FrameLayout{
			ArchiveID:       link.ArchiveID,
			CamVisible:      true,
			LinkBoxVisible:  true,
			YTLogoVisible:   !omitYTLogo,
			YTLogoIsPremium: true,
		},
		CamAsset: &ClueAssetRef{
			StorageKey:  "linkle/clues/cam/" + link.ID.String() + ".jpg",
			ContentType: "image/jpeg",
			Width:       320,
			Height:      240,
		},
		PlayerAsset: &ClueAssetRef{
			StorageKey:  "linkle/clues/player/" + link.ID.String() + ".jpg",
			ContentType: "image/jpeg",
			Width:       1280,
			Height:      720,
		},
		MaskedCount: 1,
	}
	if !omitYTLogo {
		vis.YTLogoAsset = &ClueAssetRef{
			StorageKey:  "linkle/clues/ytlogo/" + link.ID.String() + ".jpg",
			ContentType: "image/jpeg",
			Width:       160,
			Height:      48,
		}
	}
	return vis, nil
}

func (c *gaFakeClues) EnsureChapterVisualClues(_ context.Context, ch db.ChapterCandidate, req LayoutRequirement) (*VisualClueSet, error) {
	c.mu.Lock()
	c.visualCallCount++
	c.chapterReqs = append(c.chapterReqs, req)
	failVisual := c.failVisual
	c.mu.Unlock()

	if failVisual {
		return nil, ErrVisionUnavailable
	}
	return &VisualClueSet{
		ArchiveID: ch.ArchiveID,
		OffsetMS:  ch.OffsetMS + 95000,
		Layout: &db.FrameLayout{
			ArchiveID:  ch.ArchiveID,
			CamVisible: true,
		},
		CamAsset: &ClueAssetRef{
			StorageKey:  fmt.Sprintf("linkle/clues/cam/ch_%d.jpg", ch.ID),
			ContentType: "image/jpeg",
		},
		PlayerAsset: &ClueAssetRef{
			StorageKey:  fmt.Sprintf("linkle/clues/player/ch_%d.jpg", ch.ID),
			ContentType: "image/jpeg",
		},
		MaskedCount: 2,
	}, nil
}

func (c *gaFakeClues) LoadCleanChatBurst(_ context.Context, archiveID uuid.UUID, centerMS, _ int64, spoilerHints ...string) ([]ChatBurstMsg, error) {
	c.mu.Lock()
	c.chatSpoilerHints = append(c.chatSpoilerHints, append([]string(nil), spoilerHints...))
	failChat := c.failChat
	c.mu.Unlock()

	if failChat {
		return nil, errors.New("chat unavailable")
	}
	msgs := make([]ChatBurstMsg, 0, 14)
	for i := 0; i < 14; i++ {
		msgs = append(msgs, ChatBurstMsg{
			DtMS:  int64(i * 400),
			User:  fmt.Sprintf("baj_%d", i+1),
			Color: "#22c55e",
			Tokens: []ChatToken{
				{Text: fmt.Sprintf("reaction %d ", i)},
				{Emote: "LULE", EmoteURL: "/media/assets/emotes/lule.webp"},
			},
		})
	}
	_ = archiveID
	_ = centerMS
	return msgs, nil
}

func (c *gaFakeClues) EnsureAudioClipAsset(_ context.Context, archiveID uuid.UUID, startMS, durationMS int64) (ClueAssetRef, error) {
	c.mu.Lock()
	c.audioCallCount++
	c.audioDurs = append(c.audioDurs, durationMS)
	failAudio := c.failAudio
	c.mu.Unlock()

	if failAudio {
		return ClueAssetRef{}, errors.New("audio muted")
	}
	return ClueAssetRef{
		StorageKey:  fmt.Sprintf("linkle/clues/audio/%s_%d_%d.mp4", archiveID.String(), startMS, durationMS),
		ContentType: "audio/mp4",
		DurationMS:  durationMS,
	}, nil
}

func (c *gaFakeClues) EnsureThumbAsset(_ context.Context, minioThumbKey string, crop bool) (ClueAssetRef, error) {
	c.mu.Lock()
	c.thumbCropCalls = append(c.thumbCropCalls, crop)
	c.mu.Unlock()

	prefix := "linkle/clues/thumb/"
	if crop {
		prefix = "linkle/clues/thumb_crop/"
	}
	return ClueAssetRef{
		StorageKey:  prefix + minioThumbKey,
		ContentType: "image/jpeg",
	}, nil
}

func gaTestSigner(storageKey, contentType string) string {
	return "/games/asset/sig_" + storageKey + "?ct=" + contentType
}

func gaMakeDeterministicUUID(ns string, n int) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("%s-%d", ns, n)))
}

func gaBuildRichPool(linkCount, chapterCount int) *gaFakePool {
	baseDate := time.Date(2024, 1, 1, 18, 0, 0, 0, time.UTC)
	fp := &gaFakePool{
		linkDetails:   make(map[uuid.UUID]db.LinkCandidate, linkCount),
		chapDetails:   make(map[int64]db.ChapterCandidate, chapterCount),
		emotes:        make(map[uuid.UUID][]db.EmoteStat, linkCount),
		minDate:       baseDate,
		maxDate:       baseDate.AddDate(0, 0, max(linkCount, chapterCount)*20),
		cachedLayouts: make(map[string]bool),
	}

	emoteGroups := [][]string{
		{"LULE", "OMEGALUL", "KEKW", "PagMan", "forsenE"},
		{"LULE", "OMEGALUL", "Aware", "Sadeg", "pepeLaugh"},
		{"Aware", "TrollDespair", "monkaS", "WutFace", "FeelsBadMan"},
		{"PagMan", "PogChamp", "GIGACHAD", "Clap", "EZ"},
		{"BatChest", "Copesen", "forsenBussin", "Nerdge", "Hmm"},
		{"AYAYA", "WeebsOut", "DansGame", "NaM", "FeelsWeirdMan"},
		{"forsenCD", "Pepega", "WayTooDank", "Okayeg", "forsenScoots"},
		{"gachiHYPER", "HandsUp", "BillyApprove", "FeelsGoodMan", "TriHard"},
	}
	outcomes := []string{
		db.LinkOutcomeFinished,
		db.LinkOutcomeMidSkip,
		db.LinkOutcomeEarlySkip,
		db.LinkOutcomeDonoCap,
		db.LinkOutcomeOvertime,
	}

	for i := 0; i < linkCount; i++ {
		lid := gaMakeDeterministicUUID("link", i)
		aid := gaMakeDeterministicUUID("link-arch", i)
		started := baseDate.AddDate(0, 0, i*15)
		views := int64(50_000 * (i + 1))
		ytID := fmt.Sprintf("ytVID%06d", i)
		chName := fmt.Sprintf("Channel %02d", i)
		title := fmt.Sprintf("Distinct Link Video #%02d", i)
		outcome := outcomes[i%len(outcomes)]

		item := db.LinkPoolItem{
			ID:                    lid,
			ArchiveID:             aid,
			ArchiveStartedAt:      started,
			StartMS:               60_000,
			YouTubeID:             ytID,
			ChannelName:           chName,
			YTViewCount:           &views,
			YTDurationMS:          int64(180_000 + i*10_000),
			WatchedMS:             int64(90_000 + i*5_000),
			HasSignals:            true,
			UniqueChatters:        80 + i,
			PeakCleanMsgs:         12,
			DistinctiveEmoteCount: 5,
			Outcome:               outcome,
			IsMuted:               false,
		}
		fp.links = append(fp.links, item)

		// Assign distinct emote vectors so Linkle gets warm/mid/wild decoys and LinkGrid gets mutually distinctive picks.
		grp := emoteGroups[i%len(emoteGroups)]
		stats := make([]db.EmoteStat, 0, len(grp)+1)
		// Add a unique per-link emote on higher indices so cosine varies smoothly.
		for r, code := range grp {
			lift := float64(10-r*2) + float64(i%3)*0.4
			if i >= len(emoteGroups) && r == 0 {
				code = fmt.Sprintf("Emote_%d_%d", i%len(emoteGroups), r)
			}
			stats = append(stats, db.EmoteStat{
				Code:        code,
				UniqueUsers: 50 - r*7,
				Share:       0.4 - float64(r)*0.06,
				Lift:        lift,
				Rank:        r + 1,
				Asset:       "assets/emotes/" + strings.ToLower(code) + ".webp",
			})
		}
		fp.emotes[lid] = stats

		fp.linkDetails[lid] = db.LinkCandidate{
			ID:                    lid,
			ArchiveID:             aid,
			ArchiveTitle:          fmt.Sprintf("Forsen Stream Title #%02d", i),
			ArchiveStartedAt:      started,
			ArchiveHasAV1:         true,
			ArchiveChatChunks:     10,
			Kind:                  "youtube",
			Source:                "vision",
			YouTubeID:             ytID,
			URL:                   "https://youtu.be/" + ytID,
			Title:                 title,
			ChannelName:           chName,
			ChannelURL:            "https://youtube.com/@ch" + fmt.Sprintf("%02d", i),
			ThumbnailKey:          fmt.Sprintf("thumbs/%s.jpg", ytID),
			StartMS:               60_000,
			EndMS:                 180_000,
			WatchedMS:             120_000,
			YTDurationMS:          int64(180_000 + i*10_000),
			YTViewCount:           &views,
			HasSignals:            true,
			UniqueChatters:        80 + i,
			Peak5sOffsetMS:        110_000,
			Peak10sMsgs:           40,
			PeakCleanMsgs:         12,
			DistinctiveEmoteCount: 5,
			Outcome:               outcome,
			IsMuted:               false,
			TopEmotes:             stats,
		}
	}

	games := []string{"Minecraft", "Counter-Strike 2", "Elden Ring", "League of Legends", "PUBG: BATTLEGROUNDS"}
	for i := 0; i < chapterCount; i++ {
		cid := int64(1000 + i)
		aid := gaMakeDeterministicUUID("chap-arch", i)
		started := baseDate.AddDate(0, 0, i*18+5)
		game := games[i%len(games)]
		fp.chapters = append(fp.chapters, db.ChapterPoolItem{
			ID:                    cid,
			ArchiveID:             aid,
			ArchiveStartedAt:      started,
			OffsetMS:              300_000,
			DurationMS:            3_600_000,
			GameID:                fmt.Sprintf("g_%d", i%len(games)),
			GameName:              game,
			HasSignals:            true,
			UniqueChatters:        120,
			PeakCleanMsgs:         15,
			DistinctiveEmoteCount: 5,
			IsMuted:               false,
		})
		fp.chapDetails[cid] = db.ChapterCandidate{
			ID:                    cid,
			ArchiveID:             aid,
			ArchiveTitle:          fmt.Sprintf("Gaming Stream #%02d", i),
			ArchiveStartedAt:      started,
			ArchiveDurationMS:     14_400_000,
			ArchiveHasAV1:         true,
			ArchiveChatChunks:     20,
			OffsetMS:              300_000,
			DurationMS:            3_600_000,
			GameID:                fmt.Sprintf("g_%d", i%len(games)),
			GameName:              game,
			Title:                 fmt.Sprintf("Playing %s #%02d", game, i),
			BoxArtURL:             fmt.Sprintf("https://static-cdn.jtvnw.net/ttv-boxart/%s.jpg", strings.ReplaceAll(game, " ", "_")),
			HasSignals:            true,
			UniqueChatters:        120,
			Peak5sOffsetMS:        900_000,
			Peak10sMsgs:           60,
			PeakCleanMsgs:         15,
			DistinctiveEmoteCount: 5,
			IsMuted:               false,
		}
	}
	return fp
}

func gaNewSession(gameID, mode string, board json.RawMessage, roundIdx, roundCount, score, maxScore int, status string) *db.LinkleSession {
	return &db.LinkleSession{
		ID:         gaMakeDeterministicUUID("sess", 1),
		GameID:     gameID,
		Mode:       mode,
		Status:     status,
		Score:      score,
		MaxScore:   maxScore,
		RoundIndex: roundIdx,
		RoundCount: roundCount,
		Version:    1,
		BoardState: board,
	}
}

// --- ForsGuesser Tests ---

func TestForsGuesserSpecAndDeterminism(t *testing.T) {
	plugin := NewForsGuesser()
	spec := plugin.Spec()
	if spec.ID != GameForsGuesser || spec.BoardType != BoardTypeTimeline || spec.Entity != "both" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	if !spec.SupportsAudio || !spec.SupportsDaily {
		t.Fatalf("expected SupportsAudio & SupportsDaily true")
	}
	if spec.BaseFilterDSL != fgLinkBaseDSL || spec.DefaultFilter != fgDefaultDSL {
		t.Fatalf("unexpected DSLs: base=%q default=%q", spec.BaseFilterDSL, spec.DefaultFilter)
	}

	pool := gaBuildRichPool(15, 10)
	clues1 := &gaFakeClues{}
	clues2 := &gaFakeClues{}

	res1, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   "fg-seed-2026-04-12",
		FilterDSL: spec.DefaultFilter,
		RNG:       SeededRNG("fg-seed-2026-04-12"),
		Pool:      pool,
		Clues:     clues1,
	})
	if err != nil {
		t.Fatalf("BuildBoard 1 failed: %v", err)
	}
	res2, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   "fg-seed-2026-04-12",
		FilterDSL: spec.DefaultFilter,
		RNG:       SeededRNG("fg-seed-2026-04-12"),
		Pool:      pool,
		Clues:     clues2,
	})
	if err != nil {
		t.Fatalf("BuildBoard 2 failed: %v", err)
	}

	if !bytes.Equal(res1.InitialBoard, res2.InitialBoard) {
		t.Fatalf("expected deterministic InitialBoard for same seed")
	}
	if res1.RoundCount != 5 || res1.MaxScore != 5000 {
		t.Fatalf("expected 5 rounds / 5000 max score, got %d / %d", res1.RoundCount, res1.MaxScore)
	}
	if len(res1.WarmTargets) != 5 {
		t.Fatalf("expected 5 background WarmTargets (Round 0 first + Rounds 1..4), got %d", len(res1.WarmTargets))
	}
	if clues1.visualCallCount != 0 || clues1.audioCallCount != 0 {
		t.Fatalf("expected ForsGuesser link BuildBoard to defer Vision & Audio, got visual=%d audio=%d",
			clues1.visualCallCount, clues1.audioCallCount)
	}

	// Verify distinct archive_ids, fast round 0, lazy rounds 1..4, Round 0 FIRST in WarmTargets, and non-cropped thumb.
	var st fgBoardState
	if err := json.Unmarshal(res1.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal board: %v", err)
	}
	if res1.WarmTargets[0].ArchiveID != st.Rounds[0].ArchiveID || len(res1.WarmTargets[0].OffsetsMS) == 0 || res1.WarmTargets[0].AudioDurMS != fgAudioClipDurMS {
		t.Fatalf("expected Round 0 first in WarmTargets with visual+audio, got %+v", res1.WarmTargets[0])
	}
	seenArch := map[uuid.UUID]bool{}
	for i, r := range st.Rounds {
		if seenArch[r.ArchiveID] {
			t.Fatalf("duplicate archive_id in round %d: %s", i, r.ArchiveID)
		}
		seenArch[r.ArchiveID] = true
		if i == 0 && !r.Materialized {
			t.Fatalf("expected round 0 to be materialized eagerly")
		}
		if i > 0 && r.Materialized {
			t.Fatalf("expected round %d to remain lazy until advanced", i)
		}
	}
	if len(clues1.thumbCropCalls) != 1 || clues1.thumbCropCalls[0] != false {
		t.Fatalf("expected EnsureThumbAsset(key, false) for round 0, got %v", clues1.thumbCropCalls)
	}
}

func TestForsGuesserWarmFirstRoundZeroPermutation(t *testing.T) {
	plugin := NewForsGuesser()
	pool := gaBuildRichPool(15, 0)
	clues := &gaFakeClues{}

	// First build with no cached layouts to see which archive lands at index 3.
	baseRes, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "warm-perm-seed",
		RNG:     SeededRNG("warm-perm-seed"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("baseline build failed: %v", err)
	}
	var baseState fgBoardState
	if err := json.Unmarshal(baseRes.InitialBoard, &baseState); err != nil {
		t.Fatalf("unmarshal baseline: %v", err)
	}
	targetRound := baseState.Rounds[3]

	// Mark round 3's primary offset as cached in frame_layouts.
	pool.cachedLayouts[gaLayoutKey(targetRound.ArchiveID, targetRound.PrimaryOffsetMS)] = true

	warmRes, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModePractice,
		SeedKey: "warm-perm-seed",
		RNG:     SeededRNG("warm-perm-seed"),
		Pool:    pool,
		Clues:   &gaFakeClues{},
	})
	if err != nil {
		t.Fatalf("warm build failed: %v", err)
	}
	var warmState fgBoardState
	if err := json.Unmarshal(warmRes.InitialBoard, &warmState); err != nil {
		t.Fatalf("unmarshal warm state: %v", err)
	}
	if warmState.Rounds[0].ArchiveID != targetRound.ArchiveID {
		t.Fatalf("expected cached round %s swapped into round 0, got %s", targetRound.ArchiveID, warmState.Rounds[0].ArchiveID)
	}
	if warmState.Rounds[3].ArchiveID != baseState.Rounds[0].ArchiveID {
		t.Fatalf("expected former round 0 swapped into slot 3")
	}
}

func TestForsGuesserEntityModesAndMaxTwoSameGame(t *testing.T) {
	plugin := NewForsGuesser()
	pool := gaBuildRichPool(10, 12)

	// Force all chapters to only 2 games to verify the max-2-per-game cap (2 + 2 = 4 rounds max).
	for i := range pool.chapters {
		if i%2 == 0 {
			pool.chapters[i].GameName = "Minecraft"
			ch := pool.chapDetails[pool.chapters[i].ID]
			ch.GameName = "Minecraft"
			pool.chapDetails[pool.chapters[i].ID] = ch
		} else {
			pool.chapters[i].GameName = "Counter-Strike 2"
			ch := pool.chapDetails[pool.chapters[i].ID]
			ch.GameName = "Counter-Strike 2"
			pool.chapDetails[pool.chapters[i].ID] = ch
		}
	}

	clues := &gaFakeClues{}
	chRes, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModePractice,
		SeedKey:   "chapter-cap-seed",
		FilterDSL: fgDefaultDSL,
		Options:   map[string]string{"entity": "chapter"},
		RNG:       SeededRNG("chapter-cap-seed"),
		Pool:      pool,
		Clues:     clues,
	})
	if err != nil {
		t.Fatalf("chapter BuildBoard failed: %v", err)
	}
	if pool.lastChapterBaseDSL != fgChapterBaseDSL {
		t.Fatalf("expected chapter base DSL %q, got %q", fgChapterBaseDSL, pool.lastChapterBaseDSL)
	}
	if pool.lastChapterUserDSL != fgChapterDefaultDSL {
		t.Fatalf("expected default link filter adapted for chapter to %q, got %q", fgChapterDefaultDSL, pool.lastChapterUserDSL)
	}
	if len(clues.chapterReqs) == 0 || !clues.chapterReqs[0].HideCamInFrame {
		t.Fatalf("expected HideCamInFrame=true on chapter visual clues, got %+v", clues.chapterReqs)
	}
	if clues.audioCallCount != 0 {
		t.Fatalf("expected chapter BuildBoard to defer audio extraction, got audioCallCount=%d", clues.audioCallCount)
	}
	if len(chRes.WarmTargets) != 4 || len(chRes.WarmTargets[0].OffsetsMS) != 0 || chRes.WarmTargets[0].AudioDurMS != fgAudioClipDurMS {
		t.Fatalf("expected chapter Round 0 audio-only WarmTarget first (total 4), got %+v", chRes.WarmTargets)
	}

	var chState fgBoardState
	if err := json.Unmarshal(chRes.InitialBoard, &chState); err != nil {
		t.Fatalf("unmarshal chapter board: %v", err)
	}
	if len(chState.Rounds) != 4 {
		t.Fatalf("expected max 4 rounds (2 games * max 2 each), got %d", len(chState.Rounds))
	}
	counts := map[string]int{}
	for _, r := range chState.Rounds {
		if r.EntityKind != fgEntityChapter || r.Chapter == nil {
			t.Fatalf("expected chapter round, got %+v", r)
		}
		counts[r.Chapter.GameName]++
		if counts[r.Chapter.GameName] > 2 {
			t.Fatalf("game %q exceeded max 2 rounds", r.Chapter.GameName)
		}
	}
	// Round 0 chapter should have BOTH Gameplay Frame + Chapter Card unlocked at cost 0.
	if chState.Rounds[0].InitialUnlocked != 2 || chState.Rounds[0].UnlockedCount != 2 {
		t.Fatalf("expected chapter round 0 to unlock 2 free starter clues, got initial=%d unlocked=%d",
			chState.Rounds[0].InitialUnlocked, chState.Rounds[0].UnlockedCount)
	}

	// Mixed mode: verify both link and chapter rounds appear with distinct archive_ids,
	// and with no cached frame_layouts yet, Round 0 prefers a Link round for fast start.
	mixPool := gaBuildRichPool(10, 10)
	mixClues := &gaFakeClues{}
	mixRes, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModePractice,
		SeedKey:   "mixed-seed",
		FilterDSL: fgDefaultDSL,
		Options:   map[string]string{"entity": "mixed"},
		RNG:       SeededRNG("mixed-seed"),
		Pool:      mixPool,
		Clues:     mixClues,
	})
	if err != nil {
		t.Fatalf("mixed BuildBoard failed: %v", err)
	}
	var mixState fgBoardState
	if err := json.Unmarshal(mixRes.InitialBoard, &mixState); err != nil {
		t.Fatalf("unmarshal mixed board: %v", err)
	}
	if mixState.Rounds[0].EntityKind != fgEntityLink {
		t.Fatalf("expected mixed mode without cached layouts to put a Link round at index 0, got %q", mixState.Rounds[0].EntityKind)
	}
	if mixClues.visualCallCount != 0 || mixClues.audioCallCount != 0 {
		t.Fatalf("expected mixed BuildBoard with Link Round 0 to defer Vision & Audio, got visual=%d audio=%d",
			mixClues.visualCallCount, mixClues.audioCallCount)
	}
	var sawLink, sawChapter bool
	seenArch := map[uuid.UUID]bool{}
	for _, r := range mixState.Rounds {
		if seenArch[r.ArchiveID] {
			t.Fatalf("duplicate archive_id in mixed mode")
		}
		seenArch[r.ArchiveID] = true
		if r.EntityKind == fgEntityLink {
			sawLink = true
		}
		if r.EntityKind == fgEntityChapter {
			sawChapter = true
		}
	}
	if !sawLink || !sawChapter {
		t.Fatalf("expected mixed mode to include both link and chapter rounds (link=%v, chapter=%v)", sawLink, sawChapter)
	}
}

func TestForsGuesserZeroLeakAndFullFiveRoundFlow(t *testing.T) {
	plugin := NewForsGuesser()
	pool := gaBuildRichPool(15, 0)
	clues := &gaFakeClues{}

	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "fg-flow-seed",
		RNG:     SeededRNG("fg-flow-seed"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}

	board := res.InitialBoard
	var st fgBoardState
	if err := json.Unmarshal(board, &st); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	// Zero-leak verification BEFORE guess on Round 0.
	sess := gaNewSession(GameForsGuesser, db.LinkleModeDaily, board, 0, res.RoundCount, 0, res.MaxScore, db.LinkleStatusActive)
	view, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	viewJSON, _ := json.Marshal(view)
	viewStr := string(viewJSON)
	r0 := st.Rounds[0]
	if strings.Contains(viewStr, r0.ActualDate) {
		t.Fatalf("LEAK: ActualDate %s found in pre-guess view", r0.ActualDate)
	}
	if strings.Contains(viewStr, r0.ArchiveTitle) {
		t.Fatalf("LEAK: ArchiveTitle %q found in pre-guess view", r0.ArchiveTitle)
	}
	if strings.Contains(viewStr, WatchLinkURL(r0.ArchiveID, r0.Link.ID)) {
		t.Fatalf("LEAK: WatchURL found in pre-guess view")
	}
	if view.Reveal != nil || view.RoundRevealed {
		t.Fatalf("LEAK: Reveal must be nil before guess")
	}
	if view.Attempt != 0 || view.MaxAttempts != 0 {
		t.Fatalf("expected ForsGuesser Attempt=0 and MaxAttempts=0 so HUD hides TRIES chip, got %d/%d", view.Attempt, view.MaxAttempts)
	}
	if len(view.Clues) != 5 {
		t.Fatalf("expected 5 clues on rich link round, got %d", len(view.Clues))
	}
	if view.Clues[0].Locked || view.Clues[0].AssetURL == "" {
		t.Fatalf("expected Clue 1 unlocked with signed AssetURL, got %+v", view.Clues[0])
	}
	for i := 1; i < len(view.Clues); i++ {
		c := view.Clues[i]
		if !c.Locked || c.AssetURL != "" || c.AudioURL != "" || len(c.Chat) > 0 || c.IsPremium != nil || c.Title != "" {
			t.Fatalf("LEAK: locked clue %d exposed fields: %+v", i, c)
		}
	}

	// Invalid actions before guess.
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: board, Action: TurnAction{Kind: "next_round"}}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for next_round before guess, got %v", err)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: board, Action: TurnAction{Kind: "guess", DateISO: "not-a-date"}}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for bad date_iso, got %v", err)
	}

	// Round 0: unlock 2 extra clues (Clue 2 = Chat, Clue 3 = lazy CamCrop, -150 max cap => 850) and guess exact date => 850 pts.
	for i := 0; i < 2; i++ {
		out, err := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "unlock_clue"},
			Clues:  clues,
		})
		if err != nil {
			t.Fatalf("unlock_clue %d failed: %v", i, err)
		}
		board = out.NextBoard
	}
	if clues.visualCallCount != 1 {
		t.Fatalf("expected lazy EnsureLinkVisualClues called once when unlocking CamCrop, got %d", clues.visualCallCount)
	}
	if clues.audioCallCount != 0 {
		t.Fatalf("expected AudioSlice still untouched before unlocking clue 5, got %d", clues.audioCallCount)
	}
	var unlockedSt fgBoardState
	_ = json.Unmarshal(board, &unlockedSt)
	if unlockedSt.Rounds[0].Clues[2].Asset == nil || unlockedSt.Rounds[0].Clues[2].Pending {
		t.Fatalf("expected CamCrop resolved on unlock_clue, got %+v", unlockedSt.Rounds[0].Clues[2])
	}
	if unlockedSt.Rounds[0].Clues[3].Asset == nil || unlockedSt.Rounds[0].Clues[3].Pending {
		t.Fatalf("expected YTLogoCrop resolved alongside CamCrop, got %+v", unlockedSt.Rounds[0].Clues[3])
	}
	out0, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", DateISO: r0.ActualDate},
	})
	if err != nil {
		t.Fatalf("round 0 guess failed: %v", err)
	}
	if out0.ScoreDelta != 850 || out0.Score != 850 || out0.Status != db.LinkleStatusActive {
		t.Fatalf("expected 850 pts capped by 2 extra clues, got delta=%d total=%d status=%s", out0.ScoreDelta, out0.Score, out0.Status)
	}
	board = out0.NextBoard

	// Guessing twice on same round must fail.
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: board, Action: TurnAction{Kind: "guess", DateISO: r0.ActualDate}}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for duplicate guess, got %v", err)
	}

	// Post-round-0 reveal must contain ActualDate and WatchURL, and HasNextRound=true.
	sess.BoardState = board
	revView, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("RenderPublicView after round 0 failed: %v", err)
	}
	if !revView.RoundRevealed || !revView.HasNextRound || revView.Reveal == nil {
		t.Fatalf("expected round 0 reveal with HasNextRound=true")
	}
	if revView.Reveal.ActualDate != r0.ActualDate || revView.Reveal.WatchURL != WatchLinkURL(r0.ArchiveID, r0.Link.ID) {
		t.Fatalf("unexpected reveal: %+v", revView.Reveal)
	}

	// Play rounds 1..4 to completion:
	// Round 1: 2 days off, 0 extra clues => 1000 pts
	// Round 2: 37 days off => round(1000 * exp(-35/35)) = 368 pts
	// Round 3: 0 days off => 1000 pts
	// Round 4: 0 days off => 1000 pts -> status won!
	offsetsDays := []int{0, 2, 37, 0, 0}
	expectedDeltas := []int{850, 1000, int(math.Round(1000 * math.Exp(-1.0))), 1000, 1000}

	for roundIdx := 1; roundIdx < 5; roundIdx++ {
		adv, err := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "next_round"},
			Clues:  clues,
		})
		if err != nil {
			t.Fatalf("next_round to %d failed: %v", roundIdx, err)
		}
		if adv.RoundIndex != roundIdx {
			t.Fatalf("expected RoundIndex %d, got %d", roundIdx, adv.RoundIndex)
		}
		board = adv.NextBoard

		var curSt fgBoardState
		_ = json.Unmarshal(board, &curSt)
		if !curSt.Rounds[roundIdx].Materialized {
			t.Fatalf("expected round %d materialized on next_round", roundIdx)
		}
		actualT, _ := time.Parse("2006-01-02", curSt.Rounds[roundIdx].ActualDate)
		guessISO := actualT.AddDate(0, 0, offsetsDays[roundIdx]).Format("2006-01-02")

		gOut, err := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "guess", DateISO: guessISO},
		})
		if err != nil {
			t.Fatalf("round %d guess failed: %v", roundIdx, err)
		}
		if gOut.ScoreDelta != expectedDeltas[roundIdx] {
			t.Fatalf("round %d: expected delta %d, got %d", roundIdx, expectedDeltas[roundIdx], gOut.ScoreDelta)
		}
		board = gOut.NextBoard
		if roundIdx == 4 && gOut.Status != db.LinkleStatusWon {
			t.Fatalf("expected Status=won after final round, got %s", gOut.Status)
		}
	}

	// Verify final view has 5-round history and share text, and further actions return ErrSessionNotActive.
	sess.BoardState = board
	sess.Status = db.LinkleStatusWon
	finalView, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("final RenderPublicView failed: %v", err)
	}
	if len(finalView.RoundHistory) != 5 || finalView.Reveal == nil || finalView.Reveal.ShareText == "" || finalView.Reveal.ShareOneLine == "" {
		t.Fatalf("expected 5-round history and share text on completion, got history=%d reveal=%+v", len(finalView.RoundHistory), finalView.Reveal)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{Board: board, Action: TurnAction{Kind: "next_round"}}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive after completion, got %v", err)
	}
}

func TestForsGuesserGracefulOptionalCluesAndNarrowPool(t *testing.T) {
	plugin := NewForsGuesser()
	// Empty pool -> ErrPoolTooNarrow
	emptyPool := gaBuildRichPool(0, 0)
	if _, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "empty",
		Pool:    emptyPool,
		Clues:   &gaFakeClues{},
	}); !errors.Is(err, ErrPoolTooNarrow) {
		t.Fatalf("expected ErrPoolTooNarrow on empty pool, got %v", err)
	}

	// Muted audio + omitted YTLogo -> BuildBoard stays fast (no sync Vision/Audio),
	// and unlocking through clues cleanly drops unavailable YTLogo & Audio without getting stuck.
	pool := gaBuildRichPool(3, 0)
	clues := &gaFakeClues{omitYTLogo: true, failAudio: true}
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "optional-clues",
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard should not fail on muted audio / absent YTLogo: %v", err)
	}
	if res.RoundCount != 3 {
		t.Fatalf("expected 3 rounds when pool has 3 links, got %d", res.RoundCount)
	}
	if clues.visualCallCount != 0 || clues.audioCallCount != 0 {
		t.Fatalf("expected BuildBoard to defer Vision & Audio, got visual=%d audio=%d",
			clues.visualCallCount, clues.audioCallCount)
	}

	board := res.InitialBoard
	// Unlock 1 -> ChatBurst; Unlock 2 -> CamCrop (resolves visuals, drops missing YTLogo);
	// Unlock 3 -> AudioSlice fails and drops cleanly with no penalty or error.
	for i := 0; i < 3; i++ {
		out, uErr := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "unlock_clue"},
			Clues:  clues,
		})
		if uErr != nil {
			t.Fatalf("unlock_clue %d failed: %v", i, uErr)
		}
		board = out.NextBoard
	}

	var st fgBoardState
	_ = json.Unmarshal(board, &st)
	for _, c := range st.Rounds[0].Clues {
		if c.Kind == ClueKindYTLogoCrop || c.Kind == ClueKindAudioSlice {
			t.Fatalf("unexpected optional clue %s when unavailable", c.Kind)
		}
	}
	if len(st.Rounds[0].Clues) != 3 || st.Rounds[0].UnlockedCount != 3 {
		t.Fatalf("expected 3 resolved clues (link_card, chat_burst, cam_crop), got len=%d unlocked=%d",
			len(st.Rounds[0].Clues), st.Rounds[0].UnlockedCount)
	}
}

// --- Symmetric Paired Board Selector Tests ---

func TestSelectSymmetricPairedBoard(t *testing.T) {
	// 4 distinct emote clusters, 3 links per cluster (each with distinct channel & YT ID)
	// plus a duplicate channel and duplicate YouTubeID to verify strict exact dedup.
	clusterEmotes := [][]string{
		{"LULE", "OMEGALUL", "KEKW", "PagMan"},
		{"Aware", "TrollDespair", "monkaS", "Sadeg"},
		{"AYAYA", "WeebsOut", "DansGame", "NaM"},
		{"gachiHYPER", "HandsUp", "BillyApprove", "FeelsGoodMan"},
	}
	var pool []db.LinkPoolItem
	emotes := make(map[uuid.UUID][]db.EmoteStat)

	idx := 0
	for c, base := range clusterEmotes {
		for j := 0; j < 3; j++ {
			id := gaMakeDeterministicUUID("sym", idx)
			yt := fmt.Sprintf("yt_sym_%02d", idx)
			ch := fmt.Sprintf("Creator_%d_%d", c, j)
			pool = append(pool, db.LinkPoolItem{
				ID:          id,
				ArchiveID:   gaMakeDeterministicUUID("sym-arch", idx),
				YouTubeID:   yt,
				ChannelName: ch,
			})
			// Shared cluster emotes + unique per-item emote so pairwise cosine lands in [0.30, 0.88]
			// while cross-cluster cosine is 0.0 (< 0.35).
			stats := []db.EmoteStat{
				{Code: base[0], Lift: 8.0, Rank: 1},
				{Code: base[1], Lift: 6.0, Rank: 2},
				{Code: fmt.Sprintf("Unique_%d_%d", c, j), Lift: 7.5, Rank: 3},
			}
			emotes[id] = stats
			idx++
		}
	}
	// Add exact duplicate YouTubeID and exact duplicate case-insensitive channel to ensure dedup blocks them.
	dupYT := pool[0]
	dupYT.ID = gaMakeDeterministicUUID("sym-dup-yt", 1)
	dupYT.ChannelName = "OtherCreator"
	emotes[dupYT.ID] = emotes[pool[0].ID]
	pool = append(pool, dupYT)

	dupCh := pool[1]
	dupCh.ID = gaMakeDeterministicUUID("sym-dup-ch", 1)
	dupCh.YouTubeID = "yt_sym_dup_ch"
	dupCh.ChannelName = strings.ToLower(pool[1].ChannelName)
	emotes[dupCh.ID] = emotes[pool[1].ID]
	pool = append(pool, dupCh)

	board := SelectSymmetricPairedBoard(pool, emotes, 4, SeededRNG("sym-board-seed"))
	if len(board) != 8 {
		t.Fatalf("expected 8 cards (4 symmetric pairs), got %d", len(board))
	}

	seenID := map[uuid.UUID]bool{}
	seenYT := map[string]bool{}
	seenCh := map[string]bool{}
	for _, it := range board {
		if seenID[it.ID] {
			t.Fatalf("duplicate ID %s", it.ID)
		}
		seenID[it.ID] = true
		if seenYT[it.YouTubeID] {
			t.Fatalf("duplicate YouTubeID %s", it.YouTubeID)
		}
		seenYT[it.YouTubeID] = true
		ch := strings.ToLower(strings.TrimSpace(it.ChannelName))
		if seenCh[ch] {
			t.Fatalf("duplicate channel %q", it.ChannelName)
		}
		seenCh[ch] = true
	}

	// Verify each of the 4 pairs is an emote-neighbor pair in [0.30, 0.88] and the 4 seeds have distinct vibes (< 0.35).
	for p := 0; p < 4; p++ {
		a, b := board[2*p], board[2*p+1]
		sim := EmoteCosine(emotes[a.ID], emotes[b.ID])
		if sim < 0.30 || sim > 0.88 {
			t.Fatalf("pair %d cosine = %.3f, want in [0.30, 0.88]", p, sim)
		}
		for q := 0; q < p; q++ {
			seedSim := EmoteCosine(emotes[a.ID], emotes[board[2*q].ID])
			if seedSim >= 0.35 {
				t.Fatalf("pair seeds %d and %d too similar: %.3f (want < 0.35)", q, p, seedSim)
			}
		}
	}
}

// --- Linkle Tests ---

func TestLinkleSpecAndDeterminism(t *testing.T) {
	plugin := NewLinkle()
	spec := plugin.Spec()
	if spec.ID != GameLinkle || spec.BoardType != BoardTypeCards || spec.Entity != "link" {
		t.Fatalf("unexpected linkle spec: %+v", spec)
	}
	if spec.BaseFilterDSL != linkleBaseDSL || spec.DefaultFilter != linkleDefaultDSL {
		t.Fatalf("unexpected linkle DSLs: base=%q default=%q", spec.BaseFilterDSL, spec.DefaultFilter)
	}

	pool := gaBuildRichPool(40, 0)
	c1 := &gaFakeClues{}
	c2 := &gaFakeClues{}

	res1, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   "linkle-seed-1",
		FilterDSL: spec.DefaultFilter,
		RNG:       SeededRNG("linkle-seed-1"),
		Pool:      pool,
		Clues:     c1,
	})
	if err != nil {
		t.Fatalf("BuildBoard 1 failed: %v", err)
	}
	res2, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   "linkle-seed-1",
		FilterDSL: spec.DefaultFilter,
		RNG:       SeededRNG("linkle-seed-1"),
		Pool:      pool,
		Clues:     c2,
	})
	if err != nil {
		t.Fatalf("BuildBoard 2 failed: %v", err)
	}
	if !bytes.Equal(res1.InitialBoard, res2.InitialBoard) {
		t.Fatalf("expected deterministic board for Linkle")
	}
	if res1.RoundCount != 5 || res1.MaxScore != 5000 {
		t.Fatalf("expected 5 rounds / 5000 max score, got %d / %d", res1.RoundCount, res1.MaxScore)
	}
	if c1.visualCallCount != 0 || c1.audioCallCount != 0 {
		t.Fatalf("expected Linkle BuildBoard to defer Vision & Audio, got visual=%d audio=%d",
			c1.visualCallCount, c1.audioCallCount)
	}
	if len(c1.thumbCropCalls) != 8 {
		t.Fatalf("expected 8 parallel thumb fetches for Round 0 only in Linkle BuildBoard, got %d", len(c1.thumbCropCalls))
	}
	// WarmTargets: 2 per round (visual+3.5s audio+later-round thumbs, plus 8s audio) across 5 rounds = 10 total.
	if len(res1.WarmTargets) != 10 {
		t.Fatalf("expected 10 WarmTargets (2 per round across 5 rounds), got %d", len(res1.WarmTargets))
	}
	for r := 0; r < 5; r++ {
		vis := res1.WarmTargets[r*2]
		longAud := res1.WarmTargets[r*2+1]
		if len(vis.OffsetsMS) == 0 || !vis.Req.NeedLinkBox || !vis.Req.HideCamInFrame || vis.AudioDurMS != linkleShortAudioMS {
			t.Fatalf("unexpected Linkle visual WarmTarget for round %d: %+v", r, vis)
		}
		if r == 0 && len(vis.ThumbKeys) != 0 {
			t.Fatalf("expected Round 0 WarmTarget not to duplicate already-materialized thumbs, got %d", len(vis.ThumbKeys))
		}
		if r > 0 && len(vis.ThumbKeys) != 8 {
			t.Fatalf("expected Round %d WarmTarget to include 8 card thumbs for prewarm, got %d", r, len(vis.ThumbKeys))
		}
		if len(longAud.OffsetsMS) != 0 || longAud.AudioDurMS != linkleLongAudioMS {
			t.Fatalf("unexpected Linkle long-audio WarmTarget for round %d: %+v", r, longAud)
		}
	}

	var st linkleBoardState
	if err := json.Unmarshal(res1.InitialBoard, &st); err != nil {
		t.Fatalf("unmarshal linkle board: %v", err)
	}
	if len(st.Rounds) != 5 || st.CurrentRound != 0 || st.MaxScore != 5000 {
		t.Fatalf("expected 5-round state at round 0, got rounds=%d cur=%d max=%d", len(st.Rounds), st.CurrentRound, st.MaxScore)
	}
	seenTargetYT := map[string]bool{}
	seenBoardYT := map[string]bool{}
	for rIdx, r := range st.Rounds {
		if seenTargetYT[r.TargetYouTubeID] {
			t.Fatalf("duplicate target youtube_id %q in round %d", r.TargetYouTubeID, rIdx)
		}
		seenTargetYT[r.TargetYouTubeID] = true
		if len(r.Options) != 8 {
			t.Fatalf("round %d: expected 8 options, got %d", rIdx, len(r.Options))
		}
		if rIdx == 0 && (!r.BaseLoaded || len(r.Clues) != 5) {
			t.Fatalf("round 0 must be eagerly base-loaded with 5 clues, got base=%v clues=%d", r.BaseLoaded, len(r.Clues))
		}
		if rIdx > 0 && r.BaseLoaded {
			t.Fatalf("round %d must remain deferred until next_round", rIdx)
		}
		for i, opt := range r.Options {
			if opt.Key != fmt.Sprintf("opt_%d", i) {
				t.Fatalf("round %d: expected opaque key opt_%d, got %q", rIdx, i, opt.Key)
			}
			if seenBoardYT[opt.YouTubeID] {
				t.Fatalf("expected disjoint boards across 5 rounds on 40-link pool, saw duplicate %s", opt.YouTubeID)
			}
			seenBoardYT[opt.YouTubeID] = true
		}
	}
	// Verify Round 0 target is first in WarmTargets and spoiler hints cover all 8 cards.
	if *res1.WarmTargets[0].LinkID != st.Rounds[0].TargetLinkID {
		t.Fatalf("expected Round 0 target first in WarmTargets")
	}
	if len(c1.chatSpoilerHints) != 1 || len(c1.chatSpoilerHints[0]) < 16 {
		t.Fatalf("expected spoiler hints covering target + all 7 decoys, got %v", c1.chatSpoilerHints)
	}
	// Verify 5 clue progression: EmoteProfile, ChatBurst, AudioSlice(3.5s), PlayerFrame, AudioSlice(8s).
	wantKinds := []string{ClueKindEmoteProfile, ClueKindChatBurst, ClueKindAudioSlice, ClueKindPlayerFrame, ClueKindAudioSlice}
	for i, wk := range wantKinds {
		if st.Rounds[0].Clues[i].Kind != wk {
			t.Fatalf("clue %d: expected kind %q, got %q", i, wk, st.Rounds[0].Clues[i].Kind)
		}
	}

	// Verify uniform target selection spans multiple option positions across seeds.
	targetPositions := map[string]bool{}
	for s := 0; s < 30; s++ {
		seed := fmt.Sprintf("linkle-uniform-%d", s)
		r, err := plugin.BuildBoard(context.Background(), BuildParams{
			SeedKey: seed,
			RNG:     SeededRNG(seed),
			Pool:    pool,
		})
		if err != nil {
			t.Fatalf("uniform seed %s failed: %v", seed, err)
		}
		var ust linkleBoardState
		_ = json.Unmarshal(r.InitialBoard, &ust)
		targetPositions[ust.Rounds[0].TargetOptionKey] = true
	}
	if len(targetPositions) < 5 {
		t.Fatalf("expected target position spread uniformly across 8 slots, only saw %d slots: %v", len(targetPositions), targetPositions)
	}
}

func TestLinkleZeroLeakSkipWarmColdAndFiveRoundFlow(t *testing.T) {
	plugin := NewLinkle()
	pool := gaBuildRichPool(40, 0)
	clues := &gaFakeClues{}
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "linkle-win-flow",
		RNG:     SeededRNG("linkle-win-flow"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}
	if clues.visualCallCount != 0 || clues.audioCallCount != 0 {
		t.Fatalf("expected zero sync visual/audio calls on Linkle BuildBoard, got visual=%d audio=%d",
			clues.visualCallCount, clues.audioCallCount)
	}

	board := res.InitialBoard
	var st linkleBoardState
	_ = json.Unmarshal(board, &st)
	r0 := st.Rounds[0]

	// Zero-leak verification before any action on Round 0.
	sess := gaNewSession(GameLinkle, db.LinkleModeDaily, board, 0, res.RoundCount, 0, res.MaxScore, db.LinkleStatusActive)
	view, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	rawView, _ := json.Marshal(view)
	viewStr := string(rawView)
	if strings.Contains(viewStr, WatchLinkURL(r0.TargetArchiveID, r0.TargetLinkID)) {
		t.Fatalf("LEAK: WatchURL appeared before solve")
	}
	if view.Reveal != nil || view.RoundRevealed || view.HasNextRound {
		t.Fatalf("LEAK: Reveal/RoundRevealed/HasNextRound must be empty while active")
	}
	if view.CanUnlockClue || view.NextClueLabel != "" {
		t.Fatalf("expected CanUnlockClue=false and empty NextClueLabel (skip removed), got %v / %q", view.CanUnlockClue, view.NextClueLabel)
	}
	if view.RoundIndex != 0 || view.RoundCount != 5 || view.MaxScore != 5000 {
		t.Fatalf("expected Round 1/5 (5000 max), got idx=%d count=%d max=%d", view.RoundIndex, view.RoundCount, view.MaxScore)
	}
	if view.Clues[0].Locked || len(view.Clues[0].Emotes) == 0 {
		t.Fatalf("expected Clue 1 (EmoteProfile) unlocked at start")
	}
	for i := 1; i < len(view.Clues); i++ {
		c := view.Clues[i]
		if !c.Locked || c.AssetURL != "" || c.AudioURL != "" || len(c.Chat) > 0 || c.MetaLine != "" {
			t.Fatalf("LEAK: locked clue %d exposed content: %+v", i, c)
		}
	}

	// next_round before round finishes and removed skip_clue action must both fail with ErrInvalidAction.
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "next_round"},
		Clues:  clues,
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for next_round before round solved, got %v", err)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "skip_clue"},
		Clues:  clues,
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for removed skip_clue action, got %v", err)
	}

	// Pick a warm decoy (the symmetric partner!) and two cold decoys (other pairs).
	var warmKey string
	var coldKeys []string
	for _, opt := range st.Rounds[0].Options {
		if opt.Key == st.Rounds[0].TargetOptionKey {
			continue
		}
		if opt.TargetCosine >= linkleWarmCosineMin && warmKey == "" {
			warmKey = opt.Key
		} else if opt.TargetCosine < linkleWarmCosineMin {
			coldKeys = append(coldKeys, opt.Key)
		}
	}
	if warmKey == "" || len(coldKeys) < 2 {
		t.Fatalf("expected warm partner and >=2 cold decoys from symmetric paired board (warm=%q cold=%v)", warmKey, coldKeys)
	}

	// Attempt 1: wrong cold guess -> unlocks Clue 2 (ChatBurst, already resolved) with zero visual/audio calls.
	miss1Out, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OptionKey: coldKeys[0]},
		Clues:  clues,
	})
	if err != nil {
		t.Fatalf("cold guess 1 failed: %v", err)
	}
	board = miss1Out.NextBoard
	st = linkleBoardState{}
	_ = json.Unmarshal(board, &st)
	if st.Rounds[0].Attempt != 1 || st.Rounds[0].UnlockedClues != 2 {
		t.Fatalf("expected attempt=1 unlocked=2 after miss 1, got %d/%d", st.Rounds[0].Attempt, st.Rounds[0].UnlockedClues)
	}
	if clues.visualCallCount != 0 || clues.audioCallCount != 0 {
		t.Fatalf("expected zero visual/audio calls when unlocking Clue 2, got visual=%d audio=%d",
			clues.visualCallCount, clues.audioCallCount)
	}

	// Attempt 2: wrong warm guess -> Eliminated + Feedback="warm", unlocks Clue 3 (3.5s audio).
	warmOut, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OptionKey: warmKey},
		Clues:  clues,
	})
	if err != nil {
		t.Fatalf("warm guess failed: %v", err)
	}
	board = warmOut.NextBoard
	st = linkleBoardState{}
	_ = json.Unmarshal(board, &st)
	if st.Rounds[0].UnlockedClues != 3 {
		t.Fatalf("expected 3 unlocked clues after warm miss, got %d", st.Rounds[0].UnlockedClues)
	}
	if clues.audioCallCount != 1 || clues.visualCallCount != 0 || st.Rounds[0].Clues[2].Audio == nil || st.Rounds[0].Clues[2].Pending {
		t.Fatalf("expected Clue 3 (3.5s audio) resolved lazily, got audioCalls=%d visualCalls=%d clue=%+v",
			clues.audioCallCount, clues.visualCallCount, st.Rounds[0].Clues[2])
	}
	sess.BoardState = board
	c3View, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil || c3View.Clues[2].Locked || c3View.Clues[2].AudioURL == "" {
		t.Fatalf("expected unlocked Clue 3 AudioURL in view, err=%v clue=%+v", err, c3View.Clues[2])
	}
	for _, opt := range st.Rounds[0].Options {
		if opt.Key == warmKey && (!opt.Eliminated || opt.Feedback != "warm") {
			t.Fatalf("expected warm option eliminated+warm, got %+v", opt)
		}
	}

	// Guessing already-eliminated option must fail.
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OptionKey: warmKey},
		Clues:  clues,
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for eliminated option, got %v", err)
	}

	// Attempt 3: wrong cold guess -> Eliminated + Feedback="cold", unlocks Clue 4 (Vision PlayerFrame).
	coldOut, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OptionKey: coldKeys[1]},
		Clues:  clues,
	})
	if err != nil {
		t.Fatalf("cold guess 2 failed: %v", err)
	}
	board = coldOut.NextBoard
	st = linkleBoardState{}
	_ = json.Unmarshal(board, &st)
	if clues.visualCallCount != 1 || clues.audioCallCount != 1 || st.Rounds[0].Clues[3].Asset == nil || st.Rounds[0].Clues[3].Pending {
		t.Fatalf("expected Clue 4 (PlayerFrame) resolved lazily, got visualCalls=%d audioCalls=%d clue=%+v",
			clues.visualCallCount, clues.audioCallCount, st.Rounds[0].Clues[3])
	}
	sess.BoardState = board
	c4View, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil || c4View.Clues[3].Locked || c4View.Clues[3].AssetURL == "" {
		t.Fatalf("expected unlocked Clue 4 AssetURL in view, err=%v clue=%+v", err, c4View.Clues[3])
	}
	if !strings.Contains(c4View.Clues[3].MetaLine, "Video ") || !strings.Contains(c4View.Clues[3].MetaLine, "Watched ") || strings.Contains(c4View.Clues[3].MetaLine, "Watched to end") {
		t.Fatalf("unexpected Clue 4 MetaLine (must be clean Video/Watched without Outcome slop): %q", c4View.Clues[3].MetaLine)
	}
	for _, opt := range st.Rounds[0].Options {
		if opt.Key == coldKeys[1] && (!opt.Eliminated || opt.Feedback != "cold") {
			t.Fatalf("expected cold option eliminated+cold, got %+v", opt)
		}
	}

	// Attempt 4: correct guess on Round 0 -> RoundRevealed + HasNextRound, session stays active, score = 460.
	win0, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OptionKey: st.Rounds[0].TargetOptionKey},
		Clues:  clues,
	})
	if err != nil {
		t.Fatalf("round 0 winning guess failed: %v", err)
	}
	if win0.Status != db.LinkleStatusActive || win0.Score != 460 || win0.ScoreDelta != 460 || win0.RoundIndex != 0 {
		t.Fatalf("expected active / 460 pts on round 0 try 4, got status=%s score=%d delta=%d round=%d",
			win0.Status, win0.Score, win0.ScoreDelta, win0.RoundIndex)
	}
	board = win0.NextBoard
	sess.BoardState = board
	rev0, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("RenderPublicView after round 0 win failed: %v", err)
	}
	if !rev0.RoundRevealed || !rev0.HasNextRound || rev0.Reveal == nil || rev0.Reveal.WatchURL == "" {
		t.Fatalf("expected Round 0 reveal with HasNextRound=true, got %+v", rev0)
	}
	rev0JSON, _ := json.Marshal(rev0)
	if strings.Contains(string(rev0JSON), "Outcome:") || strings.Contains(string(rev0JSON), "Watched to end") {
		t.Fatalf("found forbidden Outcome slop in Round 0 view: %s", string(rev0JSON))
	}

	// Advance through Rounds 1..4 via next_round (solve R1..R3 on try 1, miss R4 on 5 tries -> overall won with 3460/5000).
	for rIdx := 1; rIdx < 5; rIdx++ {
		prevThumbs := len(clues.thumbCropCalls)
		adv, err := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  board,
			Action: TurnAction{Kind: "next_round"},
			Clues:  clues,
		})
		if err != nil {
			t.Fatalf("next_round to %d failed: %v", rIdx, err)
		}
		if adv.RoundIndex != rIdx || adv.Status != db.LinkleStatusActive {
			t.Fatalf("expected RoundIndex=%d active, got %d / %s", rIdx, adv.RoundIndex, adv.Status)
		}
		if len(clues.thumbCropCalls) != prevThumbs+8 {
			t.Fatalf("expected next_round %d to materialize 8 thumbs via ClueProvider, got delta=%d", rIdx, len(clues.thumbCropCalls)-prevThumbs)
		}
		board = adv.NextBoard

		var curSt linkleBoardState
		_ = json.Unmarshal(board, &curSt)
		if !curSt.Rounds[rIdx].BaseLoaded {
			t.Fatalf("expected round %d BaseLoaded=true after next_round", rIdx)
		}

		if rIdx < 4 {
			out, err := plugin.ApplyAction(context.Background(), ActionParams{
				Board:  board,
				Action: TurnAction{Kind: "guess", OptionKey: curSt.Rounds[rIdx].TargetOptionKey},
				Clues:  clues,
			})
			if err != nil {
				t.Fatalf("round %d solve failed: %v", rIdx, err)
			}
			if out.Status != db.LinkleStatusActive || out.ScoreDelta != 1000 {
				t.Fatalf("round %d: expected active +1000, got status=%s delta=%d", rIdx, out.Status, out.ScoreDelta)
			}
			board = out.NextBoard
		} else {
			// Final round (Round 4): exhaust 5 wrong guesses -> overall status won (3460/5000), RoundHistory has 5 entries.
			var wrongs []string
			for _, opt := range curSt.Rounds[rIdx].Options {
				if opt.Key != curSt.Rounds[rIdx].TargetOptionKey {
					wrongs = append(wrongs, opt.Key)
				}
			}
			var lastOut *ActionOutcome
			for m := 0; m < 5; m++ {
				lastOut, err = plugin.ApplyAction(context.Background(), ActionParams{
					Board:  board,
					Action: TurnAction{Kind: "guess", OptionKey: wrongs[m]},
					Clues:  clues,
				})
				if err != nil {
					t.Fatalf("round 4 wrong guess %d failed: %v", m, err)
				}
				board = lastOut.NextBoard
			}
			if lastOut.Status != db.LinkleStatusWon || lastOut.Score != 3460 || lastOut.MaxScore != 5000 {
				t.Fatalf("expected final won / 3460 / 5000, got status=%s score=%d max=%d",
					lastOut.Status, lastOut.Score, lastOut.MaxScore)
			}
		}
	}

	sess.BoardState = board
	sess.Status = db.LinkleStatusWon
	finalView, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("final RenderPublicView failed: %v", err)
	}
	if finalView.HasNextRound || !finalView.RoundRevealed {
		t.Fatalf("expected RoundRevealed=true and HasNextRound=false on final round")
	}
	if len(finalView.RoundHistory) != 5 {
		t.Fatalf("expected 5-round RoundHistory, got %d", len(finalView.RoundHistory))
	}
	if finalView.RoundHistory[0].Subline != "Solved in 4/5" || finalView.RoundHistory[4].Subline != "Missed" {
		t.Fatalf("unexpected RoundHistory sublines: R1=%q R5=%q", finalView.RoundHistory[0].Subline, finalView.RoundHistory[4].Subline)
	}
	// On Round 5 loss, the true answer card MUST be marked feedback="answer" (NOT "exact"!).
	var foundAnswer, foundExact bool
	for _, opt := range finalView.Options {
		if opt.Feedback == "answer" {
			foundAnswer = true
		}
		if opt.Feedback == "exact" {
			foundExact = true
		}
	}
	if !foundAnswer || foundExact {
		t.Fatalf("expected lost Round 5 to mark true answer as feedback='answer' (foundAnswer=%v foundExact=%v)", foundAnswer, foundExact)
	}
	if finalView.Reveal == nil || finalView.Reveal.ShareText == "" || finalView.Reveal.ShareOneLine == "" {
		t.Fatalf("expected 5-round share summaries on completion, got %+v", finalView.Reveal)
	}
	finalJSON, _ := json.Marshal(finalView)
	if strings.Contains(string(finalJSON), "Outcome:") || strings.Contains(string(finalJSON), "Watched to end") {
		t.Fatalf("found forbidden Outcome slop in final Linkle view: %s", string(finalJSON))
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "next_round"},
	}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive after 5-round completion, got %v", err)
	}
}

func TestLinkleYouTubeIDRewatchMatch(t *testing.T) {
	plugin := NewLinkle()
	targetID := gaMakeDeterministicUUID("rewatch", 1)
	altID := gaMakeDeterministicUUID("rewatch", 2)
	archID := gaMakeDeterministicUUID("rewatch-arch", 1)

	st := linkleBoardState{
		Status:       db.LinkleStatusActive,
		CurrentRound: 0,
		MaxScore:     1000,
		Rounds: []linkleRoundState{
			{
				Status:          db.LinkleStatusActive,
				Attempt:         0,
				UnlockedClues:   1,
				BaseLoaded:      true,
				TargetLinkID:    targetID,
				TargetArchiveID: archID,
				TargetYouTubeID: "dQw4w9WgXcQ",
				TargetOptionKey: "opt_0",
				TargetTitle:     "Rewatched Classic",
				Clues:           []linkleClueItem{{ID: "clue_1", Kind: ClueKindEmoteProfile, Label: "Emotes"}},
				Options: []linkleOptionItem{
					{Key: "opt_0", Label: "A", LinkID: targetID, ArchiveID: archID, YouTubeID: "dQw4w9WgXcQ"},
					{Key: "opt_1", Label: "B", LinkID: altID, ArchiveID: archID, YouTubeID: "dQw4w9WgXcQ"},
				},
			},
		},
	}
	raw, _ := json.Marshal(st)

	// Picking opt_1 (different LinkID, same YouTubeID) must count as a win!
	out, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  raw,
		Action: TurnAction{Kind: "guess", OptionKey: "opt_1"},
	})
	if err != nil {
		t.Fatalf("rewatch match failed: %v", err)
	}
	if out.Status != db.LinkleStatusWon || out.Score != 1000 {
		t.Fatalf("expected rewatch youtube_id match to win with 1000 pts, got status=%s score=%d", out.Status, out.Score)
	}
}

func TestLinkleLossFallbackAndNarrowPool(t *testing.T) {
	plugin := NewLinkle()

	// Narrow pool (< 8 links) -> ErrPoolTooNarrow
	if _, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "narrow",
		Pool:    gaBuildRichPool(5, 0),
		Clues:   &gaFakeClues{},
	}); !errors.Is(err, ErrPoolTooNarrow) {
		t.Fatalf("expected ErrPoolTooNarrow for <8 links, got %v", err)
	}

	// Audio & Vision unavailable -> still produces a valid 5-clue board and falls back cleanly on unlock.
	pool := gaBuildRichPool(16, 0)
	failClues := &gaFakeClues{failAudio: true, failVisual: true}
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "linkle-fallback",
		RNG:     SeededRNG("linkle-fallback"),
		Pool:    pool,
		Clues:   failClues,
	})
	if err != nil {
		t.Fatalf("expected fallback BuildBoard to succeed, got %v", err)
	}
	var st linkleBoardState
	_ = json.Unmarshal(res.InitialBoard, &st)
	if len(st.Rounds) != 5 || len(st.Rounds[0].Clues) != 5 {
		t.Fatalf("expected 5 rounds and 5 clues even with audio+vision failures, got rounds=%d clues=%d",
			len(st.Rounds), len(st.Rounds[0].Clues))
	}

	// Exhaust 5 wrong guesses across all 5 rounds -> final Status=lost, Score=0;
	// Round 0 Clue 3 falls back to ThumbCrop, Clue 4 & 5 to VideoMeta (zero Outcome slop).
	board := res.InitialBoard
	var lastOut *ActionOutcome
	for rIdx := 0; rIdx < len(st.Rounds); rIdx++ {
		if rIdx > 0 {
			adv, aErr := plugin.ApplyAction(context.Background(), ActionParams{
				Board:  board,
				Action: TurnAction{Kind: "next_round"},
				Clues:  failClues,
			})
			if aErr != nil {
				t.Fatalf("next_round %d failed: %v", rIdx, aErr)
			}
			board = adv.NextBoard
		}
		var curSt linkleBoardState
		_ = json.Unmarshal(board, &curSt)
		var wrongs []string
		for _, opt := range curSt.Rounds[rIdx].Options {
			if opt.Key != curSt.Rounds[rIdx].TargetOptionKey {
				wrongs = append(wrongs, opt.Key)
			}
		}
		for i := 0; i < 5; i++ {
			lastOut, err = plugin.ApplyAction(context.Background(), ActionParams{
				Board:  board,
				Action: TurnAction{Kind: "guess", OptionKey: wrongs[i]},
				Clues:  failClues,
			})
			if err != nil {
				t.Fatalf("round %d wrong guess %d failed: %v", rIdx, i, err)
			}
			board = lastOut.NextBoard
		}
	}
	if lastOut.Status != db.LinkleStatusLost || lastOut.Score != 0 {
		t.Fatalf("expected Status=lost and score=0 after missing all 5 rounds, got %s / %d", lastOut.Status, lastOut.Score)
	}
	st = linkleBoardState{}
	_ = json.Unmarshal(board, &st)
	r0 := st.Rounds[0]
	if r0.Clues[2].Kind != ClueKindThumbCrop || r0.Clues[2].Asset == nil || r0.Clues[3].Kind != ClueKindVideoMeta || r0.Clues[4].Kind != ClueKindVideoMeta {
		t.Fatalf("expected graceful fallbacks (ThumbCrop/VideoMeta/VideoMeta), got %+v / %+v / %+v",
			r0.Clues[2], r0.Clues[3], r0.Clues[4])
	}
	if strings.Contains(r0.Clues[3].MetaLine, "Watched to end") || strings.Contains(r0.Clues[4].MetaLine, "Watched to end") {
		t.Fatalf("found Outcome slop in fallback VideoMeta: %q / %q", r0.Clues[3].MetaLine, r0.Clues[4].MetaLine)
	}

	// Also verify Clue 5 (8s audio) resolves cleanly when audio succeeds via 4 wrong guesses, and pure offline nil Clues works.
	okClues := &gaFakeClues{}
	okRes, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "linkle-tier5",
		RNG:     SeededRNG("linkle-tier5"),
		Pool:    pool,
		Clues:   okClues,
	})
	if err != nil {
		t.Fatalf("BuildBoard tier5 failed: %v", err)
	}
	var okSt linkleBoardState
	_ = json.Unmarshal(okRes.InitialBoard, &okSt)
	var okWrongs []string
	for _, opt := range okSt.Rounds[0].Options {
		if opt.Key != okSt.Rounds[0].TargetOptionKey {
			okWrongs = append(okWrongs, opt.Key)
		}
	}
	t5Board := okRes.InitialBoard
	for i := 0; i < 4; i++ {
		out, sErr := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  t5Board,
			Action: TurnAction{Kind: "guess", OptionKey: okWrongs[i]},
			Clues:  okClues,
		})
		if sErr != nil {
			t.Fatalf("wrong guess %d failed: %v", i, sErr)
		}
		t5Board = out.NextBoard
	}
	var t5St linkleBoardState
	_ = json.Unmarshal(t5Board, &t5St)
	if t5St.Rounds[0].Clues[4].Kind != ClueKindAudioSlice || t5St.Rounds[0].Clues[4].Audio == nil || t5St.Rounds[0].Clues[4].Audio.DurationMS != linkleLongAudioMS {
		t.Fatalf("expected Clue 5 (8s audio) resolved on tier 5 unlock, got %+v", t5St.Rounds[0].Clues[4])
	}
	if okClues.audioCallCount != 2 || okClues.visualCallCount != 1 {
		t.Fatalf("expected exactly 2 audio calls (3.5s + 8s) and 1 visual call across full unlock, got audio=%d visual=%d",
			okClues.audioCallCount, okClues.visualCallCount)
	}
	// Pure offline Clues == nil on ApplyAction must not panic.
	nilBoard := okRes.InitialBoard
	for i := 0; i < 4; i++ {
		out, sErr := plugin.ApplyAction(context.Background(), ActionParams{
			Board:  nilBoard,
			Action: TurnAction{Kind: "guess", OptionKey: okWrongs[i]},
		})
		if sErr != nil {
			t.Fatalf("nil-Clues guess %d failed: %v", i, sErr)
		}
		nilBoard = out.NextBoard
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", OptionKey: st.Rounds[4].TargetOptionKey},
	}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive after loss, got %v", err)
	}
}

// --- Link Grid Tests ---

func TestLinkGridSpecAndDeterminism(t *testing.T) {
	plugin := NewLinkGrid()
	spec := plugin.Spec()
	if spec.ID != GameLinkGrid || spec.BoardType != BoardTypeWire || spec.Entity != "link" {
		t.Fatalf("unexpected linkgrid spec: %+v", spec)
	}
	if spec.BaseFilterDSL != lgBaseDSL || spec.DefaultFilter != lgDefaultDSL {
		t.Fatalf("unexpected linkgrid DSLs")
	}

	pool := gaBuildRichPool(20, 0)
	lgClues1 := &gaFakeClues{}
	res1, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   "lg-seed-1",
		FilterDSL: spec.DefaultFilter,
		RNG:       SeededRNG("lg-seed-1"),
		Pool:      pool,
		Clues:     lgClues1,
	})
	if err != nil {
		t.Fatalf("BuildBoard 1 failed: %v", err)
	}
	res2, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:      db.LinkleModeDaily,
		SeedKey:   "lg-seed-1",
		FilterDSL: spec.DefaultFilter,
		RNG:       SeededRNG("lg-seed-1"),
		Pool:      pool,
		Clues:     &gaFakeClues{},
	})
	if err != nil {
		t.Fatalf("BuildBoard 2 failed: %v", err)
	}
	if !bytes.Equal(res1.InitialBoard, res2.InitialBoard) {
		t.Fatalf("expected deterministic board for LinkGrid")
	}
	if lgClues1.audioCallCount != 0 {
		t.Fatalf("expected LinkGrid BuildBoard to defer all 4 audio slices, got audioCallCount=%d", lgClues1.audioCallCount)
	}
	if len(lgClues1.thumbCropCalls) != 6 {
		t.Fatalf("expected 6 parallel thumb fetches in LinkGrid BuildBoard, got %d", len(lgClues1.thumbCropCalls))
	}
	if len(res1.WarmTargets) != 4 {
		t.Fatalf("expected 4 audio-only WarmTargets in LinkGrid, got %d", len(res1.WarmTargets))
	}
	for i, wt := range res1.WarmTargets {
		if len(wt.OffsetsMS) != 0 || wt.AudioDurMS != lgAudioDurMS {
			t.Fatalf("WarmTarget[%d]: expected audio-only (%dms), got %+v", i, lgAudioDurMS, wt)
		}
	}

	var st lgBoardState
	_ = json.Unmarshal(res1.InitialBoard, &st)
	if len(st.Dossiers) != 4 || len(st.Targets) != 6 {
		t.Fatalf("expected 4 dossiers and 6 targets, got %d / %d", len(st.Dossiers), len(st.Targets))
	}
	seenCh := map[string]bool{}
	seenYT := map[string]bool{}
	for _, tgt := range st.Targets {
		if seenCh[tgt.Channel] || seenYT[tgt.YouTubeID] {
			t.Fatalf("expected distinct channels and youtube_ids across all 6 targets")
		}
		seenCh[tgt.Channel] = true
		seenYT[tgt.YouTubeID] = true
	}
}

func TestLinkGridZeroLeakLockInAndClueEscalation(t *testing.T) {
	plugin := NewLinkGrid()
	pool := gaBuildRichPool(20, 0)
	clues := &gaFakeClues{}
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		Mode:    db.LinkleModeDaily,
		SeedKey: "lg-flow-seed",
		RNG:     SeededRNG("lg-flow-seed"),
		Pool:    pool,
		Clues:   clues,
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}
	if clues.audioCallCount != 0 {
		t.Fatalf("expected 0 audio calls on LinkGrid BuildBoard, got %d", clues.audioCallCount)
	}

	board := res.InitialBoard
	var st lgBoardState
	_ = json.Unmarshal(board, &st)

	// Zero-leak verification before any attempt.
	sess := gaNewSession(GameLinkGrid, db.LinkleModeDaily, board, 0, 1, 0, 1000, db.LinkleStatusActive)
	view, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("RenderPublicView failed: %v", err)
	}
	if view.Wire == nil || view.Wire.IsAudioMode {
		t.Fatalf("expected WireView with IsAudioMode=false")
	}
	if view.Reveal != nil {
		t.Fatalf("LEAK: Reveal must be nil while active")
	}
	for _, tgt := range view.Wire.Targets {
		if tgt.WatchURL != "" || tgt.AssignedTo != "" || tgt.Feedback != "" {
			t.Fatalf("LEAK: unlocked target exposed secret info: %+v", tgt)
		}
	}
	for _, d := range view.Wire.Dossiers {
		if d.Locked || d.LockedTo != "" {
			t.Fatalf("LEAK: dossier %s exposed lock before guess", d.Key)
		}
		if len(d.Clues) != 4 || d.Clues[0].Locked {
			t.Fatalf("expected 4 clues with Clue 1 unlocked on dossier %s", d.Key)
		}
		for i := 1; i < len(d.Clues); i++ {
			c := d.Clues[i]
			if !c.Locked || c.AudioURL != "" || len(c.Chat) > 0 || c.MetaLine != "" {
				t.Fatalf("LEAK: locked dossier clue %d exposed content: %+v", i, c)
			}
		}
	}

	// Find the 2 decoy target keys (targets that do not belong to any dossier).
	trueSet := map[string]bool{}
	for _, d := range st.Dossiers {
		trueSet[d.CorrectTargetKey] = true
	}
	var decoyKeys []string
	for _, tgt := range st.Targets {
		if !trueSet[tgt.Key] {
			decoyKeys = append(decoyKeys, tgt.Key)
		}
	}
	if len(decoyKeys) != 2 {
		t.Fatalf("expected exactly 2 decoy targets, got %d", len(decoyKeys))
	}

	// Try 1: Wire d_0 and d_1 correctly, wire d_2 and d_3 to the 2 decoys.
	out1, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Clues: clues,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_0": st.Dossiers[0].CorrectTargetKey,
				"d_1": st.Dossiers[1].CorrectTargetKey,
				"d_2": decoyKeys[0],
				"d_3": decoyKeys[1],
			},
		},
	})
	if err != nil {
		t.Fatalf("try 1 failed: %v", err)
	}
	if out1.Status != db.LinkleStatusActive {
		t.Fatalf("expected active after partial match, got %s", out1.Status)
	}
	if clues.audioCallCount != 0 {
		t.Fatalf("expected 0 audio calls on Try 1 miss (unlocks Chat only), got %d", clues.audioCallCount)
	}
	board = out1.NextBoard
	st = lgBoardState{}
	_ = json.Unmarshal(board, &st)
	if !st.Dossiers[0].Locked || !st.Dossiers[1].Locked || st.Dossiers[2].Locked || st.Dossiers[3].Locked {
		t.Fatalf("expected d_0 & d_1 locked, d_2 & d_3 unlocked")
	}
	if st.Dossiers[2].UnlockedClues != 2 || st.Dossiers[3].UnlockedClues != 2 {
		t.Fatalf("expected unlocked dossiers to escalate to 2 clues, got %d / %d", st.Dossiers[2].UnlockedClues, st.Dossiers[3].UnlockedClues)
	}

	// Verify mid-game view reveals WatchURL ONLY for locked targets, never unlocked targets.
	sess.BoardState = board
	midView, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("mid-game RenderPublicView failed: %v", err)
	}
	lockedWatchCount := 0
	for _, tgt := range midView.Wire.Targets {
		if tgt.Feedback == "locked" {
			if tgt.WatchURL == "" || tgt.AssignedTo == "" {
				t.Fatalf("expected WatchURL & AssignedTo on locked target %s", tgt.Key)
			}
			lockedWatchCount++
		} else if tgt.WatchURL != "" || tgt.AssignedTo != "" {
			t.Fatalf("LEAK: unlocked target %s exposed WatchURL/AssignedTo mid-game", tgt.Key)
		}
	}
	if lockedWatchCount != 2 {
		t.Fatalf("expected 2 locked targets in mid-game view, got %d", lockedWatchCount)
	}

	// Try 2: Submit ONLY the 2 unlocked dossiers (locked d_0 & d_1 stay pinned automatically).
	// Wire d_2 correctly, d_3 wrong -> d_3 escalates to 3 clues (AudioSlice resolved lazily ONLY for d_3).
	out2, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Clues: clues,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_2": st.Dossiers[2].CorrectTargetKey,
				"d_3": decoyKeys[0],
			},
		},
	})
	if err != nil {
		t.Fatalf("try 2 failed: %v", err)
	}
	board = out2.NextBoard
	st = lgBoardState{}
	_ = json.Unmarshal(board, &st)
	if !st.Dossiers[2].Locked || st.Dossiers[3].Locked || st.Dossiers[3].UnlockedClues != 3 {
		t.Fatalf("expected d_2 locked and d_3 escalated to 3 clues, got d2=%v d3=%v clues=%d",
			st.Dossiers[2].Locked, st.Dossiers[3].Locked, st.Dossiers[3].UnlockedClues)
	}
	if clues.audioCallCount != 1 {
		t.Fatalf("expected audio resolved ONLY for still-unlocked dossier d_3 on Try 3, got audioCallCount=%d", clues.audioCallCount)
	}
	if st.Dossiers[3].Clues[2].Kind != ClueKindAudioSlice || st.Dossiers[3].Clues[2].Audio == nil || st.Dossiers[3].Clues[2].Pending {
		t.Fatalf("expected d_3 Try 3 AudioSlice resolved, got %+v", st.Dossiers[3].Clues[2])
	}
	sess.BoardState = board
	try3View, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil || try3View.Wire.Dossiers[3].Clues[2].Locked || try3View.Wire.Dossiers[3].Clues[2].AudioURL == "" {
		t.Fatalf("expected d_3 Try 3 unlocked AudioURL in view, err=%v clue=%+v", err, try3View.Wire.Dossiers[3].Clues[2])
	}

	// Try 3: Wire d_3 correctly -> Won with 1000 - (3-1)*200 = 600 pts!
	out3, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_3": st.Dossiers[3].CorrectTargetKey,
			},
		},
	})
	if err != nil {
		t.Fatalf("try 3 failed: %v", err)
	}
	if out3.Status != db.LinkleStatusWon || out3.Score != 600 || out3.ScoreDelta != 600 {
		t.Fatalf("expected won / 600 pts on try 3, got status=%s score=%d delta=%d", out3.Status, out3.Score, out3.ScoreDelta)
	}
	sess.BoardState = out3.NextBoard
	sess.Status = db.LinkleStatusWon
	winView, err := plugin.RenderPublicView(ViewParams{Session: sess, Signer: gaTestSigner})
	if err != nil {
		t.Fatalf("win RenderPublicView failed: %v", err)
	}
	if winView.Reveal == nil || winView.Reveal.ShareText == "" || len(winView.Reveal.Facts) != 4 {
		t.Fatalf("expected full reveal with 4 pair facts and share text, got %+v", winView.Reveal)
	}
	// Verify Try-4 VideoMeta uses clean Video/Watched copy without Outcome slop.
	for _, d := range st.Dossiers {
		for _, c := range d.Clues {
			if c.Kind == ClueKindVideoMeta {
				if !strings.Contains(c.MetaLine, "Video ") || !strings.Contains(c.MetaLine, "Watched ") || strings.Contains(c.MetaLine, "Watched to end") {
					t.Fatalf("unexpected LinkGrid VideoMeta copy: %q", c.MetaLine)
				}
			}
		}
	}
}

func TestLinkGridLossInvalidActionsAndNarrowPool(t *testing.T) {
	plugin := NewLinkGrid()

	// Narrow pool (< 6 links) -> ErrPoolTooNarrow
	if _, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "lg-narrow",
		Pool:    gaBuildRichPool(4, 0),
		Clues:   &gaFakeClues{},
	}); !errors.Is(err, ErrPoolTooNarrow) {
		t.Fatalf("expected ErrPoolTooNarrow for <6 links, got %v", err)
	}

	pool := gaBuildRichPool(20, 0)
	res, err := plugin.BuildBoard(context.Background(), BuildParams{
		SeedKey: "lg-loss-seed",
		RNG:     SeededRNG("lg-loss-seed"),
		Pool:    pool,
		Clues:   &gaFakeClues{},
	})
	if err != nil {
		t.Fatalf("BuildBoard failed: %v", err)
	}
	board := res.InitialBoard
	var st lgBoardState
	_ = json.Unmarshal(board, &st)

	// Invalid actions: duplicate targets, missing dossier, unknown key, unsupported action.
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "skip_clue"},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for skip_clue, got %v", err)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Action: TurnAction{
			Kind:  "guess",
			Pairs: map[string]string{"d_0": "t_0", "d_1": "t_0", "d_2": "t_1", "d_3": "t_2"},
		},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for duplicate target, got %v", err)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Action: TurnAction{
			Kind:  "guess",
			Pairs: map[string]string{"d_0": "t_0", "d_1": "t_1", "d_2": "t_2"},
		},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction for missing unlocked dossier, got %v", err)
	}

	// Find the 2 decoy target keys.
	trueSet := map[string]bool{}
	for _, d := range st.Dossiers {
		trueSet[d.CorrectTargetKey] = true
	}
	var decoyKeys []string
	for _, tgt := range st.Targets {
		if !trueSet[tgt.Key] {
			decoyKeys = append(decoyKeys, tgt.Key)
		}
	}

	// Try 1: lock 2 pairs, miss 2 pairs.
	out, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_0": st.Dossiers[0].CorrectTargetKey,
				"d_1": st.Dossiers[1].CorrectTargetKey,
				"d_2": decoyKeys[0],
				"d_3": decoyKeys[1],
			},
		},
	})
	if err != nil {
		t.Fatalf("try 1 failed: %v", err)
	}
	board = out.NextBoard

	// Attempting to reassign a locked target or remap a locked dossier must fail.
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board: board,
		Action: TurnAction{
			Kind: "guess",
			Pairs: map[string]string{
				"d_2": st.Dossiers[0].CorrectTargetKey,
				"d_3": decoyKeys[1],
			},
		},
	}); !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("expected ErrInvalidAction when assigning already-locked target, got %v", err)
	}

	// Tries 2, 3, 4: miss remaining 2 dossiers -> Loss with 2 * 150 = 300 pts.
	for try := 2; try <= 4; try++ {
		out, err = plugin.ApplyAction(context.Background(), ActionParams{
			Board: board,
			Action: TurnAction{
				Kind: "guess",
				Pairs: map[string]string{
					"d_2": decoyKeys[0],
					"d_3": decoyKeys[1],
				},
			},
		})
		if err != nil {
			t.Fatalf("try %d failed: %v", try, err)
		}
		board = out.NextBoard
	}
	if out.Status != db.LinkleStatusLost || out.Score != 300 || out.ScoreDelta != 300 {
		t.Fatalf("expected lost / 300 pts (2 locked * 150), got status=%s score=%d delta=%d", out.Status, out.Score, out.ScoreDelta)
	}
	if _, err := plugin.ApplyAction(context.Background(), ActionParams{
		Board:  board,
		Action: TurnAction{Kind: "guess", Pairs: map[string]string{"d_2": decoyKeys[0], "d_3": decoyKeys[1]}},
	}); !errors.Is(err, ErrSessionNotActive) {
		t.Fatalf("expected ErrSessionNotActive after loss, got %v", err)
	}
}
