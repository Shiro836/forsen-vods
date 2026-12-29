package linkle

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/querydsl"
)

const (
	fgLinkBaseDSL        = `ready && kind == "youtube" && watched_ms >= 15s`
	fgChapterBaseDSL     = `ready && game != "Just Chatting" && duration_ms >= 5min`
	fgDefaultDSL         = `unique_chatters >= 25 && available`
	fgChapterDefaultDSL  = `unique_chatters >= 25`
	fgTargetRounds       = 5
	fgMaxSameGame        = 2
	fgMaxRoundScore      = 1000
	fgClueUnlockCost     = 75
	fgMinClueScoreCap    = 500
	fgAudioClipDurMS     = 4000
	fgChatWindowMS       = 15000
	fgMaxChatBurstLines  = 12
	fgEntityLink         = "link"
	fgEntityChapter      = "chapter"
	fgEntityMixed        = "mixed"
)

type forsGuesserPlugin struct{}

// NewForsGuesser constructs the ForsGuesser multi-round stream timeline game plugin.
func NewForsGuesser() GamePlugin {
	return &forsGuesserPlugin{}
}

func (g *forsGuesserPlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameForsGuesser,
		Name:          "ForsGuesser",
		Tagline:       "Travel through streams and pinpoint the exact date from progressive link, chat, face, and YouTube UI clues.",
		Entity:        "both",
		BoardType:     BoardTypeTimeline,
		BaseFilterDSL: fgLinkBaseDSL,
		DefaultFilter: fgDefaultDSL,
		SupportsAudio: true,
		SupportsDaily: true,
	}
}

type fgBoardState struct {
	EntityMode   string         `json:"entity_mode"`
	MinDate      string         `json:"min_date"`
	MaxDate      string         `json:"max_date"`
	CurrentRound int            `json:"current_round"`
	Status       string         `json:"status"`
	TotalScore   int            `json:"total_score"`
	MaxScore     int            `json:"max_score"`
	Rounds       []fgRoundState `json:"rounds"`
}

type fgRoundState struct {
	EntityKind      string               `json:"entity_kind"` // "link" or "chapter"
	ArchiveID       uuid.UUID            `json:"archive_id"`
	ArchiveTitle    string               `json:"archive_title"`
	ActualStartedAt time.Time            `json:"actual_started_at"`
	ActualDate      string               `json:"actual_date"`
	PrimaryOffsetMS int64                `json:"primary_offset_ms"`
	Link            *db.LinkCandidate    `json:"link,omitempty"`
	Chapter         *db.ChapterCandidate `json:"chapter,omitempty"`
	Materialized    bool                 `json:"materialized"`
	VisualsLoaded   bool                 `json:"visuals_loaded,omitempty"`
	AudioLoaded     bool                 `json:"audio_loaded,omitempty"`
	Clues           []fgClueItem         `json:"clues,omitempty"`
	InitialUnlocked int                  `json:"initial_unlocked"`
	UnlockedCount   int                  `json:"unlocked_count"`
	Guessed         bool                 `json:"guessed"`
	GuessedDate     string               `json:"guessed_date,omitempty"`
	DaysOff         int                  `json:"days_off,omitempty"`
	RoundScore      int                  `json:"round_score,omitempty"`
}

type fgClueItem struct {
	ID          string         `json:"id"`
	Kind        string         `json:"kind"`
	Label       string         `json:"label"`
	Cost        int            `json:"cost,omitempty"`
	Pending     bool           `json:"pending,omitempty"`
	Asset       *ClueAssetRef  `json:"asset,omitempty"`
	Audio       *ClueAssetRef  `json:"audio,omitempty"`
	StaticURL   string         `json:"static_url,omitempty"`
	Title       string         `json:"title,omitempty"`
	Subtitle    string         `json:"subtitle,omitempty"`
	MetaLine    string         `json:"meta_line,omitempty"`
	Chat        []ChatBurstMsg `json:"chat,omitempty"`
	IsPremium   *bool          `json:"is_premium,omitempty"`
	MaskedCount int            `json:"masked_count,omitempty"`
}

type fgPoolChoice struct {
	EntityKind       string
	ArchiveID        uuid.UUID
	ArchiveStartedAt time.Time
	OffsetMS         int64
	LinkID           uuid.UUID
	ChapterID        int64
	GameName         string
}

func (g *forsGuesserPlugin) BuildBoard(ctx context.Context, p BuildParams) (*BuildResult, error) {
	if p.Pool == nil {
		return nil, fmt.Errorf("linkle/forsguesser: pool provider is required")
	}
	rng := p.RNG
	if rng == nil {
		rng = SeededRNG(p.SeedKey)
	}

	entityMode := strings.ToLower(strings.TrimSpace(p.Options["entity"]))
	if entityMode == "" {
		entityMode = fgEntityLink
	}
	switch entityMode {
	case fgEntityLink, fgEntityChapter, fgEntityMixed:
	default:
		return nil, fmt.Errorf("%w: unsupported forsguesser entity %q", ErrInvalidAction, entityMode)
	}

	userDSL := strings.TrimSpace(p.FilterDSL)
	choices, err := fgSelectPoolChoices(ctx, p.Pool, entityMode, userDSL, rng)
	if err != nil {
		return nil, err
	}
	if len(choices) == 0 {
		return nil, fmt.Errorf("%w: no eligible rounds for forsguesser", ErrPoolTooNarrow)
	}

	rounds, err := fgHydrateRounds(ctx, p.Pool, choices)
	if err != nil {
		return nil, err
	}
	if len(rounds) == 0 {
		return nil, fmt.Errorf("%w: failed to hydrate forsguesser rounds", ErrPoolTooNarrow)
	}

	// Warm-first Round-0 permutation: check cached frame_layouts in parallel, then
	// deterministically swap the first cached round into round_index = 0.
	cachedFlags := make([]bool, len(rounds))
	var cacheWG sync.WaitGroup
	for i := range rounds {
		cacheWG.Add(1)
		go func(idx int, archID uuid.UUID, offsetMS int64) {
			defer cacheWG.Done()
			cached, cErr := p.Pool.HasCachedFrameLayout(ctx, archID, offsetMS)
			if cErr == nil && cached {
				cachedFlags[idx] = true
			}
		}(i, rounds[i].ArchiveID, rounds[i].PrimaryOffsetMS)
	}
	cacheWG.Wait()

	foundCached := false
	for i, cached := range cachedFlags {
		if cached {
			if i > 0 {
				rounds[0], rounds[i] = rounds[i], rounds[0]
			}
			foundCached = true
			break
		}
	}

	// In mixed mode with no cached frame_layouts yet, prefer a Link round at index 0
	// so Round 0 starts fast (LinkCard + ChatBurst) while chapter rounds warm in background.
	if !foundCached && entityMode == fgEntityMixed && rounds[0].EntityKind != fgEntityLink {
		for i := 1; i < len(rounds); i++ {
			if rounds[i].EntityKind == fgEntityLink {
				rounds[0], rounds[i] = rounds[i], rounds[0]
				break
			}
		}
	}

	minDate, maxDate, err := p.Pool.ArchiveDateBounds(ctx)
	if err != nil {
		return nil, fmt.Errorf("linkle/forsguesser: archive date bounds: %w", err)
	}
	minDay := fgUTCDay(minDate)
	maxDay := fgUTCDay(maxDate)
	for _, r := range rounds {
		d := fgUTCDay(r.ActualStartedAt)
		if minDay.IsZero() || d.Before(minDay) {
			minDay = d
		}
		if maxDay.IsZero() || d.After(maxDay) {
			maxDay = d
		}
	}
	if !maxDay.After(minDay) {
		maxDay = minDay.AddDate(0, 0, 1)
	}

	// Materialize Round 0 fast path (Link: Clue 1+2 only; Chapter: eager visuals+chat, deferred audio).
	if err := fgMaterializeRound(ctx, p.Clues, &rounds[0]); err != nil {
		return nil, fmt.Errorf("linkle/forsguesser: materialize round 0: %w", err)
	}

	// Emit Round 0's deferred clues FIRST in WarmTargets so they warm immediately
	// while the player reads Clue 1 & Clue 2, followed by Rounds 1..N-1.
	warmTargets := make([]WarmTarget, 0, len(rounds))
	if wt0, ok := fgBuildRound0WarmTarget(rounds[0]); ok {
		warmTargets = append(warmTargets, wt0)
	}
	for i := 1; i < len(rounds); i++ {
		warmTargets = append(warmTargets, fgBuildWarmTarget(rounds[i]))
	}

	maxScore := len(rounds) * fgMaxRoundScore
	state := fgBoardState{
		EntityMode:   entityMode,
		MinDate:      minDay.Format("2006-01-02"),
		MaxDate:      maxDay.Format("2006-01-02"),
		CurrentRound: 0,
		Status:       db.LinkleStatusActive,
		TotalScore:   0,
		MaxScore:     maxScore,
		Rounds:       rounds,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/forsguesser: marshal board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   len(rounds),
		MaxScore:     maxScore,
		WarmTargets:  warmTargets,
	}, nil
}

func fgSelectPoolChoices(ctx context.Context, pool PoolProvider, entityMode, userDSL string, rng *rand.Rand) ([]fgPoolChoice, error) {
	linkUserDSL, chapterUserDSL, err := fgResolveEntityFilters(entityMode, userDSL)
	if err != nil {
		return nil, err
	}

	switch entityMode {
	case fgEntityLink:
		links, err := pool.ListLinks(ctx, fgLinkBaseDSL, linkUserDSL)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: list links: %w", err)
		}
		return fgPickLinkChoices(links, fgTargetRounds, nil, rng), nil

	case fgEntityChapter:
		chapters, err := pool.ListChapters(ctx, fgChapterBaseDSL, chapterUserDSL)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: list chapters: %w", err)
		}
		return fgPickChapterChoices(chapters, fgTargetRounds, nil, rng), nil

	case fgEntityMixed:
		links, err := pool.ListLinks(ctx, fgLinkBaseDSL, linkUserDSL)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: list links: %w", err)
		}
		chapters, err := pool.ListChapters(ctx, fgChapterBaseDSL, chapterUserDSL)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: list chapters: %w", err)
		}
		if len(links) == 0 && len(chapters) == 0 {
			return nil, nil
		}
		if len(chapters) == 0 {
			return fgPickLinkChoices(links, fgTargetRounds, nil, rng), nil
		}
		if len(links) == 0 {
			return fgPickChapterChoices(chapters, fgTargetRounds, nil, rng), nil
		}

		// Mix link & chapter rounds (2+3 or 3+2 depending on seed), strictly distinct archive_id.
		wantChapters := 2
		if rng.IntN(2) == 1 {
			wantChapters = 3
		}

		chPicked := fgPickChapterChoices(chapters, wantChapters, nil, rng)
		usedArchives := make(map[uuid.UUID]struct{}, fgTargetRounds)
		for _, c := range chPicked {
			usedArchives[c.ArchiveID] = struct{}{}
		}
		lnPicked := fgPickLinkChoices(links, fgTargetRounds-len(chPicked), usedArchives, rng)
		for _, l := range lnPicked {
			usedArchives[l.ArchiveID] = struct{}{}
		}

		// If link pool ran short after excluding chapter archives, top up with additional chapters.
		if len(chPicked)+len(lnPicked) < fgTargetRounds {
			extraNeed := fgTargetRounds - (len(chPicked) + len(lnPicked))
			gameCounts := make(map[string]int, len(chPicked))
			for _, c := range chPicked {
				if gn := fgNormGame(c.GameName); gn != "" {
					gameCounts[gn]++
				}
			}
			extraCh := fgPickChapterChoicesWithCounts(chapters, extraNeed, usedArchives, gameCounts, rng)
			chPicked = append(chPicked, extraCh...)
		}

		combined := make([]fgPoolChoice, 0, len(chPicked)+len(lnPicked))
		combined = append(combined, chPicked...)
		combined = append(combined, lnPicked...)
		if len(combined) > 1 {
			rng.Shuffle(len(combined), func(i, j int) { combined[i], combined[j] = combined[j], combined[i] })
		}
		return combined, nil
	}
	return nil, nil
}

func fgResolveEntityFilters(entityMode, userDSL string) (linkDSL, chapterDSL string, err error) {
	if userDSL == "" {
		return "", "", nil
	}
	switch entityMode {
	case fgEntityLink:
		return userDSL, "", nil
	case fgEntityChapter:
		if userDSL == fgDefaultDSL {
			return "", fgChapterDefaultDSL, nil
		}
		return "", userDSL, nil
	case fgEntityMixed:
		if userDSL == fgDefaultDSL {
			return fgDefaultDSL, fgChapterDefaultDSL, nil
		}
		_, linkErr := querydsl.ParseAndCheck(querydsl.EntityLink, userDSL)
		_, chapErr := querydsl.ParseAndCheck(querydsl.EntityChapter, userDSL)
		if linkErr != nil && chapErr != nil {
			return "", "", fmt.Errorf("linkle/forsguesser: invalid filter %q: %w", userDSL, linkErr)
		}
		if linkErr == nil {
			linkDSL = userDSL
		}
		if chapErr == nil {
			chapterDSL = userDSL
		}
		return linkDSL, chapterDSL, nil
	}
	return userDSL, userDSL, nil
}

func fgPickLinkChoices(items []db.LinkPoolItem, n int, excludeArchives map[uuid.UUID]struct{}, rng *rand.Rand) []fgPoolChoice {
	if n <= 0 || len(items) == 0 {
		return nil
	}
	filtered := make([]db.LinkPoolItem, 0, len(items))
	for _, it := range items {
		if excludeArchives != nil {
			if _, skip := excludeArchives[it.ArchiveID]; skip {
				continue
			}
		}
		filtered = append(filtered, it)
	}
	deduped := DedupeLinksByArchive(DedupeLinksByYT(filtered, rng), rng)
	if len(deduped) == 0 {
		return nil
	}
	sort.Slice(deduped, func(i, j int) bool {
		if !deduped[i].ArchiveStartedAt.Equal(deduped[j].ArchiveStartedAt) {
			return deduped[i].ArchiveStartedAt.Before(deduped[j].ArchiveStartedAt)
		}
		if deduped[i].StartMS != deduped[j].StartMS {
			return deduped[i].StartMS < deduped[j].StartMS
		}
		return deduped[i].ID.String() < deduped[j].ID.String()
	})
	picked := SelectSpreadByQuantile(deduped, n, rng)
	out := make([]fgPoolChoice, 0, len(picked))
	for _, it := range picked {
		out = append(out, fgPoolChoice{
			EntityKind:       fgEntityLink,
			ArchiveID:        it.ArchiveID,
			ArchiveStartedAt: it.ArchiveStartedAt,
			OffsetMS:         it.StartMS,
			LinkID:           it.ID,
		})
	}
	return out
}

func fgPickChapterChoices(items []db.ChapterPoolItem, n int, excludeArchives map[uuid.UUID]struct{}, rng *rand.Rand) []fgPoolChoice {
	return fgPickChapterChoicesWithCounts(items, n, excludeArchives, make(map[string]int), rng)
}

func fgPickChapterChoicesWithCounts(
	items []db.ChapterPoolItem,
	n int,
	excludeArchives map[uuid.UUID]struct{},
	initialGameCounts map[string]int,
	rng *rand.Rand,
) []fgPoolChoice {
	if n <= 0 || len(items) == 0 {
		return nil
	}
	// Dedupe by archive_id deterministically via rng.
	groups := make(map[uuid.UUID][]int, len(items))
	order := make([]uuid.UUID, 0, len(items))
	for i, it := range items {
		if excludeArchives != nil {
			if _, skip := excludeArchives[it.ArchiveID]; skip {
				continue
			}
		}
		if _, ok := groups[it.ArchiveID]; !ok {
			order = append(order, it.ArchiveID)
		}
		groups[it.ArchiveID] = append(groups[it.ArchiveID], i)
	}
	deduped := make([]db.ChapterPoolItem, 0, len(order))
	for _, aid := range order {
		idxs := groups[aid]
		pick := idxs[0]
		if len(idxs) > 1 && rng != nil {
			pick = idxs[rng.IntN(len(idxs))]
		}
		deduped = append(deduped, items[pick])
	}
	if len(deduped) == 0 {
		return nil
	}
	sort.Slice(deduped, func(i, j int) bool {
		if !deduped[i].ArchiveStartedAt.Equal(deduped[j].ArchiveStartedAt) {
			return deduped[i].ArchiveStartedAt.Before(deduped[j].ArchiveStartedAt)
		}
		if deduped[i].OffsetMS != deduped[j].OffsetMS {
			return deduped[i].OffsetMS < deduped[j].OffsetMS
		}
		return deduped[i].ID < deduped[j].ID
	})

	gameCounts := make(map[string]int, len(initialGameCounts))
	for k, v := range initialGameCounts {
		gameCounts[k] = v
	}

	// First pass: spread evenly across eras via SelectSpreadByQuantile.
	initial := SelectSpreadByQuantile(deduped, n, rng)
	usedArchives := make(map[uuid.UUID]struct{}, n)
	selected := make([]db.ChapterPoolItem, 0, n)

	canTake := func(it db.ChapterPoolItem) bool {
		if _, used := usedArchives[it.ArchiveID]; used {
			return false
		}
		if gn := fgNormGame(it.GameName); gn != "" && gameCounts[gn] >= fgMaxSameGame {
			return false
		}
		return true
	}
	take := func(it db.ChapterPoolItem) {
		selected = append(selected, it)
		usedArchives[it.ArchiveID] = struct{}{}
		if gn := fgNormGame(it.GameName); gn != "" {
			gameCounts[gn]++
		}
	}

	var replacedStrata []int
	for idx, it := range initial {
		if canTake(it) {
			take(it)
		} else {
			replacedStrata = append(replacedStrata, idx)
		}
	}

	// Fill any slots rejected by the max-2-same-game cap from the matching stratum first,
	// then from any remaining eligible chapter in the pool.
	strataCount := max(1, len(initial))
	for _, sIdx := range replacedStrata {
		lo := (sIdx * len(deduped)) / strataCount
		hi := ((sIdx + 1) * len(deduped)) / strataCount
		if hi > len(deduped) {
			hi = len(deduped)
		}
		if picked, ok := fgPickEligibleChapter(deduped[lo:hi], canTake, rng); ok {
			take(picked)
			continue
		}
		if picked, ok := fgPickEligibleChapter(deduped, canTake, rng); ok {
			take(picked)
		}
	}

	if rng != nil && len(selected) > 1 {
		rng.Shuffle(len(selected), func(i, j int) { selected[i], selected[j] = selected[j], selected[i] })
	}

	out := make([]fgPoolChoice, 0, len(selected))
	for _, it := range selected {
		out = append(out, fgPoolChoice{
			EntityKind:       fgEntityChapter,
			ArchiveID:        it.ArchiveID,
			ArchiveStartedAt: it.ArchiveStartedAt,
			OffsetMS:         it.OffsetMS,
			ChapterID:        it.ID,
			GameName:         it.GameName,
		})
	}
	return out
}

func fgPickEligibleChapter(cands []db.ChapterPoolItem, canTake func(db.ChapterPoolItem) bool, rng *rand.Rand) (db.ChapterPoolItem, bool) {
	eligible := make([]db.ChapterPoolItem, 0, len(cands))
	for _, c := range cands {
		if canTake(c) {
			eligible = append(eligible, c)
		}
	}
	if len(eligible) == 0 {
		return db.ChapterPoolItem{}, false
	}
	idx := 0
	if len(eligible) > 1 && rng != nil {
		idx = rng.IntN(len(eligible))
	}
	return eligible[idx], true
}

func fgHydrateRounds(ctx context.Context, pool PoolProvider, choices []fgPoolChoice) ([]fgRoundState, error) {
	var linkIDs []uuid.UUID
	var chapterIDs []int64
	for _, c := range choices {
		if c.EntityKind == fgEntityLink {
			linkIDs = append(linkIDs, c.LinkID)
		} else {
			chapterIDs = append(chapterIDs, c.ChapterID)
		}
	}

	linkByID := make(map[uuid.UUID]db.LinkCandidate, len(linkIDs))
	if len(linkIDs) > 0 {
		links, err := pool.GetLinks(ctx, linkIDs)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: hydrate links: %w", err)
		}
		for _, l := range links {
			linkByID[l.ID] = l
		}
	}

	chapByID := make(map[int64]db.ChapterCandidate, len(chapterIDs))
	if len(chapterIDs) > 0 {
		chaps, err := pool.GetChapters(ctx, chapterIDs)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: hydrate chapters: %w", err)
		}
		for _, ch := range chaps {
			chapByID[ch.ID] = ch
		}
	}

	rounds := make([]fgRoundState, 0, len(choices))
	for _, c := range choices {
		if c.EntityKind == fgEntityLink {
			l, ok := linkByID[c.LinkID]
			if !ok {
				continue
			}
			offsets := LinkSafeOffsets(l)
			primary := l.StartMS
			if len(offsets) > 0 {
				primary = offsets[0]
			}
			lc := l
			rounds = append(rounds, fgRoundState{
				EntityKind:      fgEntityLink,
				ArchiveID:       l.ArchiveID,
				ArchiveTitle:    l.ArchiveTitle,
				ActualStartedAt: l.ArchiveStartedAt.UTC(),
				ActualDate:      fgUTCDay(l.ArchiveStartedAt).Format("2006-01-02"),
				PrimaryOffsetMS: primary,
				Link:            &lc,
			})
		} else {
			ch, ok := chapByID[c.ChapterID]
			if !ok {
				continue
			}
			offsets := ChapterSafeOffsets(ch)
			primary := ch.OffsetMS
			if len(offsets) > 0 {
				primary = offsets[0]
			}
			cc := ch
			rounds = append(rounds, fgRoundState{
				EntityKind:      fgEntityChapter,
				ArchiveID:       ch.ArchiveID,
				ArchiveTitle:    ch.ArchiveTitle,
				ActualStartedAt: ch.ArchiveStartedAt.UTC(),
				ActualDate:      fgUTCDay(ch.ArchiveStartedAt).Format("2006-01-02"),
				PrimaryOffsetMS: primary,
				Chapter:         &cc,
			})
		}
	}
	return rounds, nil
}

func fgBuildWarmTarget(r fgRoundState) WarmTarget {
	if r.EntityKind == fgEntityLink && r.Link != nil {
		id := r.Link.ID
		wt := WarmTarget{
			ArchiveID:  r.ArchiveID,
			EntityKind: fgEntityLink,
			LinkID:     &id,
			OffsetsMS:  LinkSafeOffsets(*r.Link),
			Req: LayoutRequirement{
				NeedCam:    true,
				NeedYTLogo: true,
			},
		}
		if !r.Link.IsMuted {
			wt.AudioStart = fgLinkAudioStart(*r.Link, r.PrimaryOffsetMS)
			wt.AudioDurMS = fgAudioClipDurMS
		}
		return wt
	}
	var chID *int64
	var offsets []int64
	var gameName string
	var audioStart, audioDur int64
	if r.Chapter != nil {
		id := r.Chapter.ID
		chID = &id
		offsets = ChapterSafeOffsets(*r.Chapter)
		gameName = r.Chapter.GameName
		if !r.Chapter.IsMuted {
			audioStart = fgChapterAudioStart(*r.Chapter, r.PrimaryOffsetMS)
			audioDur = fgAudioClipDurMS
		}
	}
	return WarmTarget{
		ArchiveID:  r.ArchiveID,
		EntityKind: fgEntityChapter,
		ChapterID:  chID,
		OffsetsMS:  offsets,
		Req: LayoutRequirement{
			NeedCam:        true,
			HideCamInFrame: true,
			GameName:       gameName,
		},
		AudioStart: audioStart,
		AudioDurMS: audioDur,
	}
}

func fgBuildRound0WarmTarget(r fgRoundState) (WarmTarget, bool) {
	if r.EntityKind == fgEntityLink && r.Link != nil {
		return fgBuildWarmTarget(r), true
	}
	// Chapter rounds materialize visuals eagerly for Clue 1; only 4s audio is deferred.
	if r.EntityKind == fgEntityChapter && r.Chapter != nil && !r.Chapter.IsMuted {
		id := r.Chapter.ID
		return WarmTarget{
			ArchiveID:  r.ArchiveID,
			EntityKind: fgEntityChapter,
			ChapterID:  &id,
			AudioStart: fgChapterAudioStart(*r.Chapter, r.PrimaryOffsetMS),
			AudioDurMS: fgAudioClipDurMS,
		}, true
	}
	return WarmTarget{}, false
}

func fgMaterializeRound(ctx context.Context, clues ClueProvider, r *fgRoundState) error {
	if r.Materialized {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if r.EntityKind == fgEntityLink && r.Link != nil {
		fgMaterializeRoundBase(ctx, clues, r)
	} else if r.Chapter != nil {
		fgMaterializeChapterRound(ctx, clues, r)
	}
	r.Materialized = true
	return nil
}

// fgMaterializeRoundBase resolves only Clue 1 (LinkCard thumb) and Clue 2 (ChatBurst)
// in parallel, leaving CamCrop, YTLogoCrop, and AudioSlice as locked pending slots
// warmed via WarmTargets and resolved lazily on unlock_clue.
func fgMaterializeRoundBase(ctx context.Context, clues ClueProvider, r *fgRoundState) {
	link := *r.Link
	var thumbRef *ClueAssetRef
	var chat []ChatBurstMsg

	if clues != nil {
		var wg sync.WaitGroup
		if link.ThumbnailKey != "" {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if ref, err := clues.EnsureThumbAsset(ctx, link.ThumbnailKey, false); err == nil && ref.StorageKey != "" {
					rc := ref
					thumbRef = &rc
				}
			}()
		}

		chatCenter := r.PrimaryOffsetMS
		if link.HasSignals && link.Peak5sOffsetMS >= link.StartMS && link.Peak5sOffsetMS <= link.EndMS {
			chatCenter = link.Peak5sOffsetMS
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if msgs, err := clues.LoadCleanChatBurst(ctx, link.ArchiveID, chatCenter, fgChatWindowMS,
				link.Title, link.ChannelName, link.ArchiveTitle,
			); err == nil && len(msgs) > 0 {
				if len(msgs) > fgMaxChatBurstLines {
					msgs = msgs[:fgMaxChatBurstLines]
				}
				chat = msgs
			}
		}()
		wg.Wait()
	}

	durMS := link.YTDurationMS
	if durMS <= 0 {
		durMS = link.WatchedMS
	}
	deck := make([]fgClueItem, 0, 5)
	// Clue 1 (free, unlocked at start): Link Card
	deck = append(deck, fgClueItem{
		ID:       "clue_link",
		Kind:     ClueKindLinkCard,
		Label:    "Watched Link",
		Cost:     0,
		Asset:    thumbRef,
		Title:    link.Title,
		Subtitle: link.ChannelName,
		MetaLine: FormatDurationShort(durMS),
	})
	// Clue 2: Chat Burst
	if len(chat) > 0 {
		deck = append(deck, fgClueItem{
			ID:    "clue_chat",
			Kind:  ClueKindChatBurst,
			Label: "Stream Chat",
			Cost:  fgClueUnlockCost,
			Chat:  chat,
		})
	}
	// Clues 3-5: deferred locked slots resolved lazily on unlock_clue (pre-warmed via WarmTargets).
	if clues != nil {
		deck = append(deck, fgClueItem{
			ID:      "clue_cam",
			Kind:    ClueKindCamCrop,
			Label:   "Forsen's Face",
			Cost:    fgClueUnlockCost,
			Pending: true,
		})
		deck = append(deck, fgClueItem{
			ID:      "clue_yt_logo",
			Kind:    ClueKindYTLogoCrop,
			Label:   "YouTube Logo",
			Cost:    fgClueUnlockCost,
			Pending: true,
		})
		if !link.IsMuted {
			deck = append(deck, fgClueItem{
				ID:      "clue_audio",
				Kind:    ClueKindAudioSlice,
				Label:   "VOD Audio (4s)",
				Cost:    fgClueUnlockCost,
				Pending: true,
			})
		}
	}

	r.Clues = deck
	r.InitialUnlocked = 1
	r.UnlockedCount = 1
	r.VisualsLoaded = clues == nil
	r.AudioLoaded = clues == nil || link.IsMuted
}

func fgMaterializeChapterRound(ctx context.Context, clues ClueProvider, r *fgRoundState) {
	ch := *r.Chapter
	var vis *VisualClueSet
	var chat []ChatBurstMsg

	if clues != nil {
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			if v, err := clues.EnsureChapterVisualClues(ctx, ch, LayoutRequirement{
				NeedCam:        true,
				HideCamInFrame: true,
				GameName:       ch.GameName,
			}); err == nil && v != nil {
				vis = v
			} else if ctx.Err() == nil {
				if v2, err2 := clues.EnsureChapterVisualClues(ctx, ch, LayoutRequirement{
					HideCamInFrame: true,
					GameName:       ch.GameName,
				}); err2 == nil && v2 != nil {
					vis = v2
				}
			}
		}()

		chatCenter := r.PrimaryOffsetMS
		if ch.HasSignals && ch.Peak5sOffsetMS >= ch.OffsetMS && ch.Peak5sOffsetMS <= ch.OffsetMS+ch.DurationMS {
			chatCenter = ch.Peak5sOffsetMS
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if msgs, err := clues.LoadCleanChatBurst(ctx, ch.ArchiveID, chatCenter, fgChatWindowMS,
				ch.GameName, ch.Title, ch.ArchiveTitle,
			); err == nil && len(msgs) > 0 {
				if len(msgs) > fgMaxChatBurstLines {
					msgs = msgs[:fgMaxChatBurstLines]
				}
				chat = msgs
			}
		}()
		wg.Wait()
	}

	deck := make([]fgClueItem, 0, 5)
	initialUnlocked := 0

	// Clue 1 (free, unlocked at start): Gameplay Frame (HideCamInFrame) + Chapter Card
	if vis != nil && vis.PlayerAsset != nil && vis.PlayerAsset.StorageKey != "" {
		playerCopy := *vis.PlayerAsset
		deck = append(deck, fgClueItem{
			ID:          "clue_player",
			Kind:        ClueKindPlayerFrame,
			Label:       "Gameplay Frame",
			Cost:        0,
			Asset:       &playerCopy,
			MaskedCount: vis.MaskedCount,
		})
		initialUnlocked++
	}
	deck = append(deck, fgClueItem{
		ID:        "clue_chapter",
		Kind:      ClueKindChapterCard,
		Label:     "Game Category",
		Cost:      0,
		StaticURL: fgBoxArtURL(ch.BoxArtURL),
		Title:     ch.GameName,
		MetaLine:  FormatDurationShort(ch.DurationMS),
	})
	initialUnlocked++

	// Clue 2: Chat Burst
	if len(chat) > 0 {
		deck = append(deck, fgClueItem{
			ID:    "clue_chat",
			Kind:  ClueKindChatBurst,
			Label: "Stream Chat",
			Cost:  fgClueUnlockCost,
			Chat:  chat,
		})
	}
	// Clue 3: Forsen's Face (Cam Crop)
	if vis != nil && vis.CamAsset != nil && vis.CamAsset.StorageKey != "" {
		camCopy := *vis.CamAsset
		deck = append(deck, fgClueItem{
			ID:    "clue_cam",
			Kind:  ClueKindCamCrop,
			Label: "Forsen's Face",
			Cost:  fgClueUnlockCost,
			Asset: &camCopy,
		})
	}
	// Clue 4: 4s unmuted VOD audio (deferred via WarmTarget + lazy unlock)
	if clues != nil && !ch.IsMuted {
		deck = append(deck, fgClueItem{
			ID:      "clue_audio",
			Kind:    ClueKindAudioSlice,
			Label:   "VOD Audio (4s)",
			Cost:    fgClueUnlockCost,
			Pending: true,
		})
	}

	r.Clues = deck
	r.InitialUnlocked = initialUnlocked
	r.UnlockedCount = initialUnlocked
	r.VisualsLoaded = true
	r.AudioLoaded = clues == nil || ch.IsMuted
}

// fgResolveLinkVisualClues resolves pending CamCrop and YTLogoCrop slots for a
// link round on demand, dropping any slot whose asset is unavailable.
func fgResolveLinkVisualClues(ctx context.Context, clues ClueProvider, r *fgRoundState) {
	var vis *VisualClueSet
	if !r.VisualsLoaded && clues != nil && r.Link != nil {
		link := *r.Link
		if v, err := clues.EnsureLinkVisualClues(ctx, link, LayoutRequirement{
			NeedCam:    true,
			NeedYTLogo: true,
		}); err == nil && v != nil {
			vis = v
		} else if ctx.Err() == nil {
			if v2, err2 := clues.EnsureLinkVisualClues(ctx, link, LayoutRequirement{
				NeedCam: true,
			}); err2 == nil && v2 != nil {
				vis = v2
			}
		}
	}
	r.VisualsLoaded = true

	filtered := make([]fgClueItem, 0, len(r.Clues))
	for _, c := range r.Clues {
		if !c.Pending {
			filtered = append(filtered, c)
			continue
		}
		switch c.Kind {
		case ClueKindCamCrop:
			if vis != nil && vis.CamAsset != nil && vis.CamAsset.StorageKey != "" {
				camCopy := *vis.CamAsset
				c.Asset = &camCopy
				c.Pending = false
				filtered = append(filtered, c)
			}
		case ClueKindYTLogoCrop:
			if vis != nil && vis.YTLogoAsset != nil && vis.YTLogoAsset.StorageKey != "" {
				logoCopy := *vis.YTLogoAsset
				c.Asset = &logoCopy
				if vis.Layout != nil {
					v := vis.Layout.YTLogoIsPremium
					c.IsPremium = &v
				}
				c.Pending = false
				filtered = append(filtered, c)
			}
		default:
			filtered = append(filtered, c)
		}
	}
	r.Clues = filtered
}

// fgResolveRoundAudioClue resolves a pending 4s AudioSlice slot for either a link
// or chapter round on demand, dropping the slot if audio is unavailable.
func fgResolveRoundAudioClue(ctx context.Context, clues ClueProvider, r *fgRoundState) {
	var audioRef *ClueAssetRef
	if !r.AudioLoaded && clues != nil {
		if r.EntityKind == fgEntityLink && r.Link != nil && !r.Link.IsMuted {
			startMS := fgLinkAudioStart(*r.Link, r.PrimaryOffsetMS)
			if ref, err := clues.EnsureAudioClipAsset(ctx, r.Link.ArchiveID, startMS, fgAudioClipDurMS); err == nil && ref.StorageKey != "" {
				rc := ref
				audioRef = &rc
			}
		} else if r.EntityKind == fgEntityChapter && r.Chapter != nil && !r.Chapter.IsMuted {
			startMS := fgChapterAudioStart(*r.Chapter, r.PrimaryOffsetMS)
			if ref, err := clues.EnsureAudioClipAsset(ctx, r.Chapter.ArchiveID, startMS, fgAudioClipDurMS); err == nil && ref.StorageKey != "" {
				rc := ref
				audioRef = &rc
			}
		}
	}
	r.AudioLoaded = true

	filtered := make([]fgClueItem, 0, len(r.Clues))
	for _, c := range r.Clues {
		if c.Pending && c.Kind == ClueKindAudioSlice {
			if audioRef != nil {
				c.Audio = audioRef
				c.Pending = false
				filtered = append(filtered, c)
			}
			continue
		}
		filtered = append(filtered, c)
	}
	r.Clues = filtered
}

func (g *forsGuesserPlugin) ApplyAction(ctx context.Context, p ActionParams) (*ActionOutcome, error) {
	var state fgBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/forsguesser: unmarshal board: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	if state.CurrentRound < 0 || state.CurrentRound >= len(state.Rounds) {
		return nil, fmt.Errorf("%w: invalid round index %d", ErrInvalidAction, state.CurrentRound)
	}

	cur := &state.Rounds[state.CurrentRound]
	switch p.Action.Kind {
	case "unlock_clue":
		if cur.Guessed {
			return nil, fmt.Errorf("%w: current round already guessed", ErrInvalidAction)
		}
		if cur.UnlockedCount >= len(cur.Clues) {
			return nil, fmt.Errorf("%w: all clues already unlocked for this round", ErrInvalidAction)
		}

		var unlockedClue *fgClueItem
		for cur.UnlockedCount < len(cur.Clues) {
			c := cur.Clues[cur.UnlockedCount]
			if !c.Pending {
				unlockedClue = &cur.Clues[cur.UnlockedCount]
				cur.UnlockedCount++
				break
			}
			switch c.Kind {
			case ClueKindCamCrop, ClueKindYTLogoCrop:
				fgResolveLinkVisualClues(ctx, p.Clues, cur)
			case ClueKindAudioSlice:
				fgResolveRoundAudioClue(ctx, p.Clues, cur)
			default:
				cur.Clues = append(cur.Clues[:cur.UnlockedCount], cur.Clues[cur.UnlockedCount+1:]...)
			}
		}

		notice := "No additional clues available for this round"
		if unlockedClue != nil {
			notice = fmt.Sprintf("Unlocked %s (-%d max pts)", unlockedClue.Label, unlockedClue.Cost)
		}

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: marshal board: %w", err)
		}
		return &ActionOutcome{
			NextBoard:  raw,
			Status:     state.Status,
			Score:      state.TotalScore,
			MaxScore:   state.MaxScore,
			ScoreDelta: 0,
			RoundIndex: state.CurrentRound,
			Notice:     notice,
		}, nil

	case "guess":
		if cur.Guessed {
			return nil, fmt.Errorf("%w: current round already guessed", ErrInvalidAction)
		}
		guessedStr := strings.TrimSpace(p.Action.DateISO)
		guessedTime, err := time.Parse("2006-01-02", guessedStr)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid date_iso %q (expected YYYY-MM-DD)", ErrInvalidAction, p.Action.DateISO)
		}
		guessedDay := fgUTCDay(guessedTime)
		actualDay := fgUTCDay(cur.ActualStartedAt)
		daysOff := fgDaysBetween(guessedDay, actualDay)

		rawScore := fgRawDateScore(daysOff)
		unlockedExtra := max(0, cur.UnlockedCount-cur.InitialUnlocked)
		maxCap := max(fgMinClueScoreCap, fgMaxRoundScore-unlockedExtra*fgClueUnlockCost)
		roundScore := min(rawScore, maxCap)

		cur.Guessed = true
		cur.GuessedDate = guessedDay.Format("2006-01-02")
		cur.DaysOff = daysOff
		cur.RoundScore = roundScore
		state.TotalScore += roundScore

		notice := fmt.Sprintf("%d days off — +%d pts", daysOff, roundScore)
		if daysOff == 0 {
			notice = fmt.Sprintf("Exact date! +%d pts", roundScore)
		} else if daysOff == 1 {
			notice = fmt.Sprintf("1 day off — +%d pts", roundScore)
		}

		if state.CurrentRound >= len(state.Rounds)-1 {
			state.Status = db.LinkleStatusWon
		}

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: marshal board: %w", err)
		}
		return &ActionOutcome{
			NextBoard:  raw,
			Status:     state.Status,
			Score:      state.TotalScore,
			MaxScore:   state.MaxScore,
			ScoreDelta: roundScore,
			RoundIndex: state.CurrentRound,
			Notice:     notice,
		}, nil

	case "next_round":
		if !cur.Guessed {
			return nil, fmt.Errorf("%w: submit a date guess before advancing to the next round", ErrInvalidAction)
		}
		if state.CurrentRound >= len(state.Rounds)-1 {
			return nil, fmt.Errorf("%w: no more rounds remaining", ErrInvalidAction)
		}
		state.CurrentRound++
		next := &state.Rounds[state.CurrentRound]
		if !next.Materialized {
			if err := fgMaterializeRound(ctx, p.Clues, next); err != nil {
				return nil, fmt.Errorf("linkle/forsguesser: materialize round %d: %w", state.CurrentRound, err)
			}
		}

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/forsguesser: marshal board: %w", err)
		}
		return &ActionOutcome{
			NextBoard:  raw,
			Status:     state.Status,
			Score:      state.TotalScore,
			MaxScore:   state.MaxScore,
			ScoreDelta: 0,
			RoundIndex: state.CurrentRound,
			Notice:     fmt.Sprintf("Round %d of %d", state.CurrentRound+1, len(state.Rounds)),
		}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported forsguesser action %q", ErrInvalidAction, p.Action.Kind)
	}
}

func (g *forsGuesserPlugin) RenderPublicView(p ViewParams) (*PublicBoardView, error) {
	if p.Session == nil {
		return nil, fmt.Errorf("linkle/forsguesser: session is required")
	}
	var state fgBoardState
	if err := json.Unmarshal(p.Session.BoardState, &state); err != nil {
		return nil, fmt.Errorf("linkle/forsguesser: unmarshal board: %w", err)
	}
	if len(state.Rounds) == 0 || state.CurrentRound < 0 || state.CurrentRound >= len(state.Rounds) {
		return nil, fmt.Errorf("linkle/forsguesser: invalid board state")
	}

	spec := g.Spec()
	cur := state.Rounds[state.CurrentRound]

	minDay, _ := time.Parse("2006-01-02", state.MinDate)
	maxDay, _ := time.Parse("2006-01-02", state.MaxDate)
	spanDays := max(1, fgDaysBetween(minDay, maxDay))
	midDay := spanDays / 2
	defaultDate := minDay.AddDate(0, 0, midDay).Format("2006-01-02")

	// Project clues for the active round with strict zero-leak for locked clues.
	clues := make([]PublicClue, 0, len(cur.Clues))
	for i, c := range cur.Clues {
		unlocked := i < cur.UnlockedCount || cur.Guessed
		if !unlocked {
			clues = append(clues, PublicClue{
				ID:     c.ID,
				Kind:   c.Kind,
				Label:  c.Label,
				Cost:   c.Cost,
				Locked: true,
			})
			continue
		}
		if c.Pending {
			continue
		}
		pc := PublicClue{
			ID:          c.ID,
			Kind:        c.Kind,
			Label:       c.Label,
			Cost:        c.Cost,
			Locked:      false,
			Title:       c.Title,
			Subtitle:    c.Subtitle,
			MetaLine:    c.MetaLine,
			Chat:        c.Chat,
			IsPremium:   c.IsPremium,
			MaskedCount: c.MaskedCount,
		}
		if c.Asset != nil && c.Asset.StorageKey != "" {
			pc.AssetURL = fgSignAsset(p.Signer, c.Asset)
		} else if c.StaticURL != "" {
			pc.AssetURL = c.StaticURL
		}
		if c.Audio != nil && c.Audio.StorageKey != "" {
			pc.AudioURL = fgSignAsset(p.Signer, c.Audio)
		}
		clues = append(clues, pc)
	}

	canUnlock := !cur.Guessed && state.Status == db.LinkleStatusActive && cur.UnlockedCount < len(cur.Clues)
	var nextLabel string
	var nextCost int
	if canUnlock {
		nextLabel = cur.Clues[cur.UnlockedCount].Label
		nextCost = cur.Clues[cur.UnlockedCount].Cost
	}

	// Build RoundHistory strictly for already-guessed rounds only.
	history := make([]RevealSummary, 0, state.CurrentRound+1)
	for i, r := range state.Rounds {
		if !r.Guessed {
			continue
		}
		history = append(history, fgBuildRoundReveal(r, i+1, minDay, spanDays))
	}

	var reveal *RevealSummary
	if cur.Guessed {
		rev := fgBuildRoundReveal(cur, state.CurrentRound+1, minDay, spanDays)
		if state.Status != db.LinkleStatusActive {
			rev.ShareText, rev.ShareOneLine = fgBuildShareText(p.Session.Mode, state.TotalScore, state.MaxScore, state.Rounds)
		}
		reveal = &rev
	}

	promptTitle := fmt.Sprintf("Round %d of %d — Pinpoint the Stream Date", state.CurrentRound+1, len(state.Rounds))
	promptSub := "Slide to the stream date and lock in your guess. Unlock extra clues if you need a hint."
	if cur.EntityKind == fgEntityChapter {
		promptSub = "Identify when this gameplay stream happened. Unlock chat, cam, or audio if needed."
	}

	status := state.Status
	if status == "" {
		status = p.Session.Status
	}

	return &PublicBoardView{
		SessionID:     p.Session.ID,
		GameID:        spec.ID,
		GameName:      spec.Name,
		BoardType:     spec.BoardType,
		Mode:          p.Session.Mode,
		Status:        status,
		FilterDSL:     p.Session.FilterDSL,
		RoundIndex:    state.CurrentRound,
		RoundCount:    len(state.Rounds),
		Attempt:       state.CurrentRound + 1,
		MaxAttempts:   len(state.Rounds),
		Score:         state.TotalScore,
		MaxScore:      state.MaxScore,
		Version:       p.Session.Version,
		PromptTitle:   promptTitle,
		PromptSub:     promptSub,
		Clues:         clues,
		CanUnlockClue: canUnlock,
		NextClueLabel: nextLabel,
		NextClueCost:  nextCost,
		Timeline: &TimelineView{
			MinDate:     state.MinDate,
			MaxDate:     state.MaxDate,
			MinDay:      0,
			MaxDay:      spanDays,
			DefaultDay:  midDay,
			DefaultDate: defaultDate,
			EntityKind:  cur.EntityKind,
		},
		RoundRevealed: cur.Guessed,
		HasNextRound:  cur.Guessed && state.CurrentRound < len(state.Rounds)-1,
		Reveal:        reveal,
		RoundHistory:  history,
	}, nil
}

func fgBuildRoundReveal(r fgRoundState, roundNum int, minDay time.Time, spanDays int) RevealSummary {
	actualDay, _ := time.Parse("2006-01-02", r.ActualDate)
	guessedDay, _ := time.Parse("2006-01-02", r.GuessedDate)

	actualPct := fgDatePct(actualDay, minDay, spanDays)
	guessedPct := fgDatePct(guessedDay, minDay, spanDays)

	var watchURL, watchLabel, headline string
	if r.EntityKind == fgEntityLink && r.Link != nil {
		watchURL = WatchLinkURL(r.ArchiveID, r.Link.ID)
		watchLabel = "Watch link in VOD"
		headline = fmt.Sprintf("Round %d: %s", roundNum, r.Link.Title)
	} else if r.Chapter != nil {
		watchURL = WatchChapterURL(r.ArchiveID, r.PrimaryOffsetMS)
		watchLabel = "Watch gameplay in VOD"
		headline = fmt.Sprintf("Round %d: %s", roundNum, r.Chapter.GameName)
	} else {
		headline = fmt.Sprintf("Round %d: %s", roundNum, r.ActualDate)
	}

	extraClues := max(0, r.UnlockedCount-r.InitialUnlocked)
	facts := []string{
		fmt.Sprintf("Stream Date: %s", r.ActualDate),
		fmt.Sprintf("Distance: %d days off", r.DaysOff),
		fmt.Sprintf("Extra Clues Used: %d", extraClues),
	}
	return RevealSummary{
		Headline:    headline,
		Subline:     r.ArchiveTitle,
		ActualDate:  r.ActualDate,
		GuessedDate: r.GuessedDate,
		DaysOff:     r.DaysOff,
		Score:       r.RoundScore,
		MaxScore:    fgMaxRoundScore,
		WatchURL:    watchURL,
		WatchLabel:  watchLabel,
		ActualPct:   actualPct,
		GuessedPct:  guessedPct,
		Facts:       facts,
	}
}

func fgBuildShareText(mode string, totalScore, maxScore int, rounds []fgRoundState) (string, string) {
	emojis := make([]string, 0, len(rounds))
	lines := make([]string, 0, len(rounds)+2)
	modeLabel := "Practice"
	if mode == db.LinkleModeDaily {
		modeLabel = "Daily"
	} else if mode == db.LinkleModeCustom {
		modeLabel = "Custom"
	}
	lines = append(lines, fmt.Sprintf("ForsGuesser (%s) — %d/%d", modeLabel, totalScore, maxScore))
	for i, r := range rounds {
		em := fgRoundEmoji(r.DaysOff)
		emojis = append(emojis, em)
		lines = append(lines, fmt.Sprintf("R%d %s %dd off (%d pts)", i+1, em, r.DaysOff, r.RoundScore))
	}
	shareText := strings.Join(lines, "\n")
	oneLine := fmt.Sprintf("ForsGuesser %s %d/%d %s", modeLabel, totalScore, maxScore, strings.Join(emojis, ""))
	return shareText, oneLine
}

func fgRoundEmoji(daysOff int) string {
	switch {
	case daysOff <= 2:
		return "🟩"
	case daysOff <= 14:
		return "🟨"
	case daysOff <= 45:
		return "🟧"
	default:
		return "🟥"
	}
}

func fgRawDateScore(daysOff int) int {
	if daysOff <= 2 {
		return fgMaxRoundScore
	}
	score := int(math.Round(float64(fgMaxRoundScore) * math.Exp(-float64(daysOff-2)/35.0)))
	if score < 0 {
		return 0
	}
	if score > fgMaxRoundScore {
		return fgMaxRoundScore
	}
	return score
}

func fgUTCDay(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}

func fgDaysBetween(a, b time.Time) int {
	diff := fgUTCDay(a).Sub(fgUTCDay(b)).Hours() / 24.0
	return int(math.Abs(math.Round(diff)))
}

func fgDatePct(d, minDay time.Time, spanDays int) float64 {
	if spanDays <= 0 || d.IsZero() || minDay.IsZero() {
		return 0
	}
	days := fgUTCDay(d).Sub(fgUTCDay(minDay)).Hours() / 24.0
	pct := (days / float64(spanDays)) * 100.0
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return math.Round(pct*10) / 10
}

func fgLinkAudioStart(l db.LinkCandidate, primaryOffset int64) int64 {
	start := primaryOffset - 1500
	if start < l.StartMS {
		start = l.StartMS
	}
	if l.EndMS > l.StartMS+fgAudioClipDurMS && start+fgAudioClipDurMS > l.EndMS {
		start = l.EndMS - fgAudioClipDurMS
	}
	if start < 0 {
		start = 0
	}
	return start
}

func fgChapterAudioStart(ch db.ChapterCandidate, primaryOffset int64) int64 {
	start := primaryOffset - 1500
	if start < ch.OffsetMS {
		start = ch.OffsetMS
	}
	endMS := ch.OffsetMS + ch.DurationMS
	if endMS > ch.OffsetMS+fgAudioClipDurMS && start+fgAudioClipDurMS > endMS {
		start = endMS - fgAudioClipDurMS
	}
	if start < 0 {
		start = 0
	}
	return start
}

func fgNormGame(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

func fgBoxArtURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	repl := strings.NewReplacer(
		"{width}", "285",
		"{height}", "380",
		"%7Bwidth%7D", "285",
		"%7Bheight%7D", "380",
		"%7bwidth%7d", "285",
		"%7bheight%7d", "380",
	)
	s = repl.Replace(s)
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") || strings.HasPrefix(s, "/media/") {
		return s
	}
	return "/media/" + strings.TrimLeft(s, "/")
}

func fgSignAsset(signer AssetSigner, ref *ClueAssetRef) string {
	if signer == nil || ref == nil || ref.StorageKey == "" {
		return ""
	}
	return signer(ref.StorageKey, ref.ContentType)
}
