package linkle

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	classicBaseDSL           = `ready && kind == "youtube" && available`
	classicDefaultDSL        = `has_signals && unique_chatters >= 30 && distinctive_emotes >= 3 && peak_clean_msgs >= 5`
	classicTargetRounds      = 5
	classicBoardSize         = 8
	classicPairCount         = 4
	classicMaxAttempts       = 5
	classicRoundMaxScore     = 1000
	classicMinWinScore       = 200
	classicAttemptPenalty    = 180
	classicWarmCosineMin     = 0.25
	classicEmoteSampleLimit  = 180
	classicEmoteFetchMaxRank = 12
	classicTopEmoteCount     = 4
	classicChatWindowMS      = 12000
	classicMaxChatLines      = 8
	classicShortAudioMS      = 3500
	classicLongAudioMS       = 8000
)

type classicPlugin struct{}

// NewClassic constructs the Linkle Classic 5-round, 8-card progressive deduction game plugin.
func NewClassic() GamePlugin {
	return &classicPlugin{}
}

func (g *classicPlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameClassic,
		Name:          "Linkle Classic",
		Tagline:       "5 rounds of 8 links with escalating clues from chat emotes to reaction audio. Eliminate decoys and nail each link.",
		Entity:        "link",
		BoardType:     BoardTypeCards,
		BaseFilterDSL: classicBaseDSL,
		DefaultFilter: classicDefaultDSL,
		SupportsAudio: true,
		SupportsDaily: true,
	}
}

type classicBoardState struct {
	Status       string              `json:"status"`
	CurrentRound int                 `json:"current_round"`
	TotalScore   int                 `json:"total_score"`
	MaxScore     int                 `json:"max_score"`
	Rounds       []classicRoundState `json:"rounds"`
}

type classicRoundState struct {
	Status          string              `json:"status"`
	Attempt         int                 `json:"attempt"`
	UnlockedClues   int                 `json:"unlocked_clues"`
	Score           int                 `json:"score"`
	Revealed        bool                `json:"revealed"`
	BaseLoaded      bool                `json:"base_loaded"`
	TargetLinkID    uuid.UUID           `json:"target_link_id"`
	TargetArchiveID uuid.UUID           `json:"target_archive_id"`
	TargetYouTubeID string              `json:"target_youtube_id"`
	TargetOptionKey string              `json:"target_option_key"`
	TargetTitle     string              `json:"target_title"`
	TargetChannel   string              `json:"target_channel"`
	TargetArchive   string              `json:"target_archive_title,omitempty"`
	TargetDuration  int64               `json:"target_duration_ms"`
	TargetWatchedMS int64               `json:"target_watched_ms"`
	TargetViewCount *int64              `json:"target_view_count,omitempty"`
	TargetMeta      *classicTargetMeta  `json:"target_meta,omitempty"`
	TargetEmotes    []db.EmoteStat      `json:"target_emotes,omitempty"`
	WonOptionKey    string              `json:"won_option_key,omitempty"`
	History         []string            `json:"history,omitempty"` // "warm", "cold", "skip", "exact"
	Clues           []classicClueItem   `json:"clues,omitempty"`
	Options         []classicOptionItem `json:"options"`
}

type classicTargetMeta struct {
	StartMS        int64  `json:"start_ms"`
	EndMS          int64  `json:"end_ms"`
	WatchedMS      int64  `json:"watched_ms"`
	YTDurationMS   int64  `json:"yt_duration_ms"`
	YTViewCount    *int64 `json:"yt_view_count,omitempty"`
	HasSignals     bool   `json:"has_signals,omitempty"`
	Peak5sOffsetMS int64  `json:"peak_5s_offset_ms,omitempty"`
	IsMuted        bool   `json:"is_muted,omitempty"`
	ThumbnailKey   string `json:"thumbnail_key,omitempty"`
}

type classicClueItem struct {
	ID          string         `json:"id"`
	Kind        string         `json:"kind"`
	Label       string         `json:"label"`
	Pending     bool           `json:"pending,omitempty"`
	Asset       *ClueAssetRef  `json:"asset,omitempty"`
	Audio       *ClueAssetRef  `json:"audio,omitempty"`
	Title       string         `json:"title,omitempty"`
	Subtitle    string         `json:"subtitle,omitempty"`
	MetaLine    string         `json:"meta_line,omitempty"`
	Emotes      []EmoteBarItem `json:"emotes,omitempty"`
	Chat        []ChatBurstMsg `json:"chat,omitempty"`
	MaskedCount int            `json:"masked_count,omitempty"`
}

type classicOptionItem struct {
	Key          string        `json:"key"`
	Label        string        `json:"label"`
	LinkID       uuid.UUID     `json:"link_id"`
	ArchiveID    uuid.UUID     `json:"archive_id"`
	YouTubeID    string        `json:"youtube_id"`
	Title        string        `json:"title"`
	Channel      string        `json:"channel"`
	DurationText string        `json:"duration_text"`
	ThumbKey     string        `json:"thumb_key,omitempty"`
	Thumb        *ClueAssetRef `json:"thumb,omitempty"`
	TargetCosine float64       `json:"target_cosine"`
	Eliminated   bool          `json:"eliminated"`
	Feedback     string        `json:"feedback,omitempty"`
}

type classicPlannedRound struct {
	boardItems []db.LinkPoolItem
	targetID   uuid.UUID
}

func (g *classicPlugin) BuildBoard(ctx context.Context, p BuildParams) (*BuildResult, error) {
	if p.Pool == nil {
		return nil, fmt.Errorf("linkle/classic: pool provider is required")
	}
	rng := p.RNG
	if rng == nil {
		rng = SeededRNG(p.SeedKey)
	}

	pool, err := p.Pool.ListLinks(ctx, classicBaseDSL, strings.TrimSpace(p.FilterDSL))
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: list links: %w", err)
	}
	deduped := DedupeLinksByYT(pool, rng)
	if len(deduped) < classicBoardSize {
		return nil, fmt.Errorf("%w: need at least %d distinct links for Linkle Classic (got %d)", ErrPoolTooNarrow, classicBoardSize, len(deduped))
	}

	candPool := classicSampleCandidates(deduped, classicEmoteSampleLimit, rng)
	candIDs := make([]uuid.UUID, len(candPool))
	for i, it := range candPool {
		candIDs[i] = it.ID
	}

	emotesByLink, err := p.Pool.ListLinkEmotes(ctx, candIDs, classicEmoteFetchMaxRank)
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: list link emotes: %w", err)
	}

	planned := classicPlanRounds(candPool, emotesByLink, classicTargetRounds, rng)
	if len(planned) == 0 {
		return nil, fmt.Errorf("%w: could not assemble a symmetric %d-card board", ErrPoolTooNarrow, classicBoardSize)
	}

	// Hydrate all unique link IDs across planned rounds in one batch query.
	uniqueIDs := make([]uuid.UUID, 0, len(planned)*classicBoardSize)
	seenID := make(map[uuid.UUID]struct{}, len(planned)*classicBoardSize)
	for _, pr := range planned {
		for _, it := range pr.boardItems {
			if _, ok := seenID[it.ID]; !ok {
				seenID[it.ID] = struct{}{}
				uniqueIDs = append(uniqueIDs, it.ID)
			}
		}
	}

	hydrated, err := p.Pool.GetLinks(ctx, uniqueIDs)
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: hydrate links: %w", err)
	}
	byID := make(map[uuid.UUID]db.LinkCandidate, len(hydrated))
	for _, l := range hydrated {
		byID[l.ID] = l
	}

	rounds := make([]classicRoundState, 0, len(planned))
	roundTargets := make([]db.LinkCandidate, 0, len(planned))
	for _, pr := range planned {
		target, ok := byID[pr.targetID]
		if !ok {
			continue
		}
		boardLinks := make([]db.LinkCandidate, 0, classicBoardSize)
		for _, it := range pr.boardItems {
			if l, exists := byID[it.ID]; exists {
				boardLinks = append(boardLinks, l)
			}
		}
		if len(boardLinks) < classicBoardSize {
			continue
		}

		// Deterministically shuffle the 8 cards so card positions A..H never leak pair order.
		rng.Shuffle(len(boardLinks), func(i, j int) {
			boardLinks[i], boardLinks[j] = boardLinks[j], boardLinks[i]
		})

		targetEmotes := emotesByLink[target.ID]
		if len(targetEmotes) == 0 {
			targetEmotes = target.TopEmotes
		}
		targetEmotesCopy := append([]db.EmoteStat(nil), targetEmotes...)

		options := make([]classicOptionItem, 0, len(boardLinks))
		var targetOptKey string
		for i, l := range boardLinks {
			key := fmt.Sprintf("opt_%d", i)
			label := string(rune('A' + i))
			if l.ID == target.ID {
				targetOptKey = key
			}

			optEmotes := emotesByLink[l.ID]
			if len(optEmotes) == 0 {
				optEmotes = l.TopEmotes
			}
			cos := 1.0
			if l.ID != target.ID {
				cos = EmoteCosine(targetEmotes, optEmotes)
			}

			durMS := l.YTDurationMS
			if durMS <= 0 {
				durMS = l.WatchedMS
			}
			options = append(options, classicOptionItem{
				Key:          key,
				Label:        label,
				LinkID:       l.ID,
				ArchiveID:    l.ArchiveID,
				YouTubeID:    l.YouTubeID,
				Title:        l.Title,
				Channel:      l.ChannelName,
				DurationText: FormatDurationShort(durMS),
				ThumbKey:     l.ThumbnailKey,
				TargetCosine: cos,
			})
		}

		durMS := target.YTDurationMS
		if durMS <= 0 {
			durMS = target.WatchedMS
		}
		var viewCountCopy *int64
		if target.YTViewCount != nil {
			v := *target.YTViewCount
			viewCountCopy = &v
		}
		var metaViewCopy *int64
		if target.YTViewCount != nil {
			v := *target.YTViewCount
			metaViewCopy = &v
		}

		rounds = append(rounds, classicRoundState{
			Status:          db.LinkleStatusActive,
			Attempt:         0,
			UnlockedClues:   1,
			Score:           0,
			Revealed:        false,
			BaseLoaded:      false,
			TargetLinkID:    target.ID,
			TargetArchiveID: target.ArchiveID,
			TargetYouTubeID: target.YouTubeID,
			TargetOptionKey: targetOptKey,
			TargetTitle:     target.Title,
			TargetChannel:   target.ChannelName,
			TargetArchive:   target.ArchiveTitle,
			TargetDuration:  durMS,
			TargetWatchedMS: target.WatchedMS,
			TargetViewCount: viewCountCopy,
			TargetMeta: &classicTargetMeta{
				StartMS:        target.StartMS,
				EndMS:          target.EndMS,
				WatchedMS:      target.WatchedMS,
				YTDurationMS:   target.YTDurationMS,
				YTViewCount:    metaViewCopy,
				HasSignals:     target.HasSignals,
				Peak5sOffsetMS: target.Peak5sOffsetMS,
				IsMuted:        target.IsMuted,
				ThumbnailKey:   target.ThumbnailKey,
			},
			TargetEmotes: targetEmotesCopy,
			Options:      options,
		})
		roundTargets = append(roundTargets, target)
	}

	if len(rounds) == 0 {
		return nil, fmt.Errorf("%w: no playable rounds after hydration", ErrPoolTooNarrow)
	}

	// Materialize Round 0's Turn-1 base synchronously (Clue 1 Emotes + Clue 2 Chat + 8 parallel thumbs).
	// Rounds 1..4 stay deferred until next_round so first load stays <100ms.
	classicMaterializeRoundBase(ctx, p.Clues, &rounds[0])

	// Emit Round 0's locked PlayerFrame + 3.5s/8s Audio FIRST, followed by Rounds 1..N targets'
	// PlayerFrame + 3.5s Audio so background warming prioritizes the active round.
	warmTargets := make([]WarmTarget, 0, len(roundTargets)+1)
	for i, target := range roundTargets {
		peakOffset := classicPeakOffset(target)
		warmTargets = append(warmTargets, classicBuildRoundWarmTargets(target, peakOffset, i == 0)...)
	}

	maxScore := len(rounds) * classicRoundMaxScore
	state := classicBoardState{
		Status:       db.LinkleStatusActive,
		CurrentRound: 0,
		TotalScore:   0,
		MaxScore:     maxScore,
		Rounds:       rounds,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   len(rounds),
		MaxScore:     maxScore,
		WarmTargets:  warmTargets,
	}, nil
}

func classicSampleCandidates(deduped []db.LinkPoolItem, limit int, rng *rand.Rand) []db.LinkPoolItem {
	cp := append([]db.LinkPoolItem(nil), deduped...)
	if len(cp) > 1 && rng != nil {
		rng.Shuffle(len(cp), func(i, j int) { cp[i], cp[j] = cp[j], cp[i] })
	}
	if len(cp) <= limit {
		return cp
	}
	return cp[:limit]
}

func classicTargetKey(it db.LinkPoolItem) string {
	if yt := strings.TrimSpace(it.YouTubeID); yt != "" {
		return "yt:" + yt
	}
	return "id:" + it.ID.String()
}

func classicPlanRounds(
	candPool []db.LinkPoolItem,
	emotesByLink map[uuid.UUID][]db.EmoteStat,
	maxRounds int,
	rng *rand.Rand,
) []classicPlannedRound {
	usedBoardKey := make(map[string]struct{}, maxRounds*classicBoardSize)
	usedTargetKey := make(map[string]struct{}, maxRounds)
	planned := make([]classicPlannedRound, 0, maxRounds)

	for r := 0; r < maxRounds; r++ {
		// Prefer completely disjoint boards across rounds when pool size permits.
		freshBoard := make([]db.LinkPoolItem, 0, len(candPool))
		for _, it := range candPool {
			if _, used := usedBoardKey[classicTargetKey(it)]; !used {
				freshBoard = append(freshBoard, it)
			}
		}

		var boardItems []db.LinkPoolItem
		if len(freshBoard) >= classicBoardSize {
			boardItems = SelectSymmetricPairedBoard(freshBoard, emotesByLink, classicPairCount, rng)
		}
		if len(boardItems) < classicBoardSize {
			// Fall back to cards not yet used as a previous round's secret target.
			unusedTargets := make([]db.LinkPoolItem, 0, len(candPool))
			for _, it := range candPool {
				if _, used := usedTargetKey[classicTargetKey(it)]; !used {
					unusedTargets = append(unusedTargets, it)
				}
			}
			if len(unusedTargets) >= classicBoardSize {
				boardItems = SelectSymmetricPairedBoard(unusedTargets, emotesByLink, classicPairCount, rng)
			}
		}
		if len(boardItems) < classicBoardSize {
			boardItems = SelectSymmetricPairedBoard(candPool, emotesByLink, classicPairCount, rng)
		}
		if len(boardItems) < classicBoardSize {
			break
		}

		// Pick the secret target uniformly at random among unused target youtube_ids on this board.
		eligibleIdxs := make([]int, 0, len(boardItems))
		for i, it := range boardItems {
			if _, used := usedTargetKey[classicTargetKey(it)]; !used {
				eligibleIdxs = append(eligibleIdxs, i)
			}
		}
		if len(eligibleIdxs) == 0 {
			break
		}
		pickIdx := eligibleIdxs[0]
		if len(eligibleIdxs) > 1 && rng != nil {
			pickIdx = eligibleIdxs[rng.IntN(len(eligibleIdxs))]
		}
		targetItem := boardItems[pickIdx]

		usedTargetKey[classicTargetKey(targetItem)] = struct{}{}
		for _, it := range boardItems {
			usedBoardKey[classicTargetKey(it)] = struct{}{}
		}
		planned = append(planned, classicPlannedRound{
			boardItems: boardItems,
			targetID:   targetItem.ID,
		})
	}
	return planned
}

// classicMaterializeRoundBase fetches the 8 card thumbnails and Clue 2's scrubbed chat burst
// concurrently using only ClueProvider (zero DB queries), leaving Clues 3-5 as locked pending slots.
func classicMaterializeRoundBase(ctx context.Context, clues ClueProvider, round *classicRoundState) {
	if round.BaseLoaded {
		return
	}
	target := round.targetCandidate()
	peakOffset := classicPeakOffset(target)

	// Build spoiler hints across target archive title AND all 8 candidate cards so chat stays clean.
	spoilerHints := make([]string, 0, len(round.Options)*2+1)
	if round.TargetArchive != "" {
		spoilerHints = append(spoilerHints, round.TargetArchive)
	}
	for _, opt := range round.Options {
		if opt.Title != "" {
			spoilerHints = append(spoilerHints, opt.Title)
		}
		if opt.Channel != "" {
			spoilerHints = append(spoilerHints, opt.Channel)
		}
	}

	thumbs := make([]*ClueAssetRef, len(round.Options))
	var chatMsgs []ChatBurstMsg
	if clues != nil {
		var wg sync.WaitGroup
		for i, opt := range round.Options {
			if opt.ThumbKey == "" {
				continue
			}
			wg.Add(1)
			go func(idx int, thumbKey string) {
				defer wg.Done()
				if ref, err := clues.EnsureThumbAsset(ctx, thumbKey, false); err == nil && ref.StorageKey != "" {
					rc := ref
					thumbs[idx] = &rc
				}
			}(i, opt.ThumbKey)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if msgs, err := clues.LoadCleanChatBurst(ctx, target.ArchiveID, peakOffset, classicChatWindowMS, spoilerHints...); err == nil && len(msgs) > 0 {
				if len(msgs) > classicMaxChatLines {
					msgs = msgs[:classicMaxChatLines]
				}
				chatMsgs = msgs
			}
		}()
		wg.Wait()
	}

	for i := range round.Options {
		if thumbs[i] != nil {
			round.Options[i].Thumb = thumbs[i]
		}
	}
	round.Clues = classicBuildInitialClues(target, round.TargetEmotes, chatMsgs)
	if round.UnlockedClues <= 0 {
		round.UnlockedClues = 1
	}
	round.BaseLoaded = true
}

func classicPeakOffset(target db.LinkCandidate) int64 {
	offsets := LinkSafeOffsets(target)
	primaryOffset := target.StartMS
	if len(offsets) > 0 {
		primaryOffset = offsets[0]
	}
	if target.HasSignals && target.Peak5sOffsetMS >= target.StartMS && target.Peak5sOffsetMS <= target.EndMS {
		return target.Peak5sOffsetMS
	}
	return primaryOffset
}

func classicMetaLines(target db.LinkCandidate) (metaLine, extendedMeta string) {
	durMS := target.YTDurationMS
	if durMS <= 0 {
		durMS = target.WatchedMS
	}
	if target.WatchedMS > 0 {
		metaLine = fmt.Sprintf("Video %s • Watched %s", FormatDurationShort(durMS), FormatDurationShort(target.WatchedMS))
	} else {
		metaLine = fmt.Sprintf("Video %s", FormatDurationShort(durMS))
	}
	extendedMeta = metaLine
	if target.YTViewCount != nil && *target.YTViewCount > 0 {
		extendedMeta = fmt.Sprintf("%s • %s views", metaLine, FormatViewsShort(*target.YTViewCount))
	}
	return metaLine, extendedMeta
}

func classicBuildRoundWarmTargets(target db.LinkCandidate, peakOffset int64, includeLongAudio bool) []WarmTarget {
	linkID := target.ID
	wtVisualAndShort := WarmTarget{
		ArchiveID:  target.ArchiveID,
		EntityKind: "link",
		LinkID:     &linkID,
		OffsetsMS:  LinkSafeOffsets(target),
		Req: LayoutRequirement{
			NeedLinkBox:    true,
			HideCamInFrame: true,
		},
	}
	if !target.IsMuted {
		wtVisualAndShort.AudioStart = classicClampAudioStart(target, peakOffset-classicShortAudioMS, classicShortAudioMS)
		wtVisualAndShort.AudioDurMS = classicShortAudioMS
	}
	targets := []WarmTarget{wtVisualAndShort}
	if includeLongAudio && !target.IsMuted {
		targets = append(targets, WarmTarget{
			ArchiveID:  target.ArchiveID,
			EntityKind: "link",
			LinkID:     &linkID,
			AudioStart: classicClampAudioStart(target, peakOffset-6000, classicLongAudioMS),
			AudioDurMS: classicLongAudioMS,
		})
	}
	return targets
}

func classicBuildInitialClues(
	target db.LinkCandidate,
	targetEmotes []db.EmoteStat,
	chatMsgs []ChatBurstMsg,
) []classicClueItem {
	metaLine, extendedMeta := classicMetaLines(target)
	deck := make([]classicClueItem, 0, 5)

	// Clue 1: Top 4 distinctive emotes
	deck = append(deck, classicClueItem{
		ID:     "clue_1",
		Kind:   ClueKindEmoteProfile,
		Label:  "Chat Emote Profile",
		Emotes: EmoteStatsToBars(targetEmotes, classicTopEmoteCount),
	})

	// Clue 2: 6-8 scrubbed peak chat lines (fallback to VideoMeta if chat empty)
	if len(chatMsgs) > 0 {
		deck = append(deck, classicClueItem{
			ID:    "clue_2",
			Kind:  ClueKindChatBurst,
			Label: "Peak Chat Burst",
			Chat:  chatMsgs,
		})
	} else {
		deck = append(deck, classicClueItem{
			ID:       "clue_2",
			Kind:     ClueKindVideoMeta,
			Label:    "Watch Details",
			MetaLine: metaLine,
		})
	}

	// Clue 3 (locked placeholder): 3.5s audio before peak chat (fallback to ThumbCrop or VideoMeta on unlock)
	if !target.IsMuted {
		deck = append(deck, classicClueItem{
			ID:      "clue_3",
			Kind:    ClueKindAudioSlice,
			Label:   "Reaction Audio (3.5s)",
			Pending: true,
		})
	} else if target.ThumbnailKey != "" {
		deck = append(deck, classicClueItem{
			ID:      "clue_3",
			Kind:    ClueKindThumbCrop,
			Label:   "Thumbnail Crop",
			Pending: true,
		})
	} else {
		deck = append(deck, classicClueItem{
			ID:       "clue_3",
			Kind:     ClueKindVideoMeta,
			Label:    "Video Info",
			MetaLine: metaLine,
		})
	}

	// Clue 4 (locked placeholder): Player frame (HideCamInFrame) + VideoMeta (fallback to ThumbCrop/VideoMeta on unlock)
	deck = append(deck, classicClueItem{
		ID:       "clue_4",
		Kind:     ClueKindPlayerFrame,
		Label:    "Video Frame & Info",
		MetaLine: metaLine,
		Pending:  true,
	})

	// Clue 5 (locked placeholder): 8s extended audio (fallback to extended VideoMeta on unlock)
	if !target.IsMuted {
		deck = append(deck, classicClueItem{
			ID:      "clue_5",
			Kind:    ClueKindAudioSlice,
			Label:   "Extended Audio (8s)",
			Pending: true,
		})
	} else {
		deck = append(deck, classicClueItem{
			ID:       "clue_5",
			Kind:     ClueKindVideoMeta,
			Label:    "Extended Video Info",
			MetaLine: extendedMeta,
		})
	}

	return deck
}

func (r *classicRoundState) targetCandidate() db.LinkCandidate {
	cand := db.LinkCandidate{
		ID:           r.TargetLinkID,
		ArchiveID:    r.TargetArchiveID,
		ArchiveTitle: r.TargetArchive,
		YouTubeID:    r.TargetYouTubeID,
		Title:        r.TargetTitle,
		ChannelName:  r.TargetChannel,
		YTDurationMS: r.TargetDuration,
		WatchedMS:    r.TargetWatchedMS,
		YTViewCount:  r.TargetViewCount,
	}
	if r.TargetMeta != nil {
		cand.StartMS = r.TargetMeta.StartMS
		cand.EndMS = r.TargetMeta.EndMS
		cand.WatchedMS = r.TargetMeta.WatchedMS
		cand.YTDurationMS = r.TargetMeta.YTDurationMS
		if r.TargetMeta.YTViewCount != nil {
			cand.YTViewCount = r.TargetMeta.YTViewCount
		}
		cand.HasSignals = r.TargetMeta.HasSignals
		cand.Peak5sOffsetMS = r.TargetMeta.Peak5sOffsetMS
		cand.IsMuted = r.TargetMeta.IsMuted
		cand.ThumbnailKey = r.TargetMeta.ThumbnailKey
	}
	return cand
}

// classicResolveUnlockedClues lazily resolves only newly unlocked pending clues
// (tier 3 = 3.5s audio, tier 4 = Vision PlayerFrame, tier 5 = 8s audio).
func classicResolveUnlockedClues(ctx context.Context, clues ClueProvider, round *classicRoundState) {
	limit := min(round.UnlockedClues, len(round.Clues))
	hasPending := false
	for i := 0; i < limit; i++ {
		if round.Clues[i].Pending {
			hasPending = true
			break
		}
	}
	if !hasPending {
		return
	}

	target := round.targetCandidate()
	peakOffset := classicPeakOffset(target)
	metaLine, extendedMeta := classicMetaLines(target)

	for i := 0; i < limit; i++ {
		c := &round.Clues[i]
		if !c.Pending {
			continue
		}
		c.Pending = false

		switch i {
		case 2: // Clue 3: 3.5s audio -> ThumbCrop -> VideoMeta
			if clues != nil && !target.IsMuted {
				startShort := classicClampAudioStart(target, peakOffset-classicShortAudioMS, classicShortAudioMS)
				if ref, err := clues.EnsureAudioClipAsset(ctx, target.ArchiveID, startShort, classicShortAudioMS); err == nil && ref.StorageKey != "" {
					rc := ref
					c.Kind = ClueKindAudioSlice
					c.Label = "Reaction Audio (3.5s)"
					c.Audio = &rc
					continue
				}
			}
			if clues != nil && target.ThumbnailKey != "" {
				if ref, err := clues.EnsureThumbAsset(ctx, target.ThumbnailKey, true); err == nil && ref.StorageKey != "" {
					rc := ref
					c.Kind = ClueKindThumbCrop
					c.Label = "Thumbnail Crop"
					c.Asset = &rc
					continue
				}
			}
			c.Kind = ClueKindVideoMeta
			c.Label = "Video Info"
			c.MetaLine = metaLine

		case 3: // Clue 4: PlayerFrame -> ThumbCrop (if Clue 3 didn't already use it) -> VideoMeta
			if clues != nil {
				var vis *VisualClueSet
				if v, err := clues.EnsureLinkVisualClues(ctx, target, LayoutRequirement{
					NeedLinkBox:    true,
					HideCamInFrame: true,
				}); err == nil && v != nil && v.PlayerAsset != nil && v.PlayerAsset.StorageKey != "" {
					vis = v
				} else if ctx.Err() == nil {
					if v2, err2 := clues.EnsureLinkVisualClues(ctx, target, LayoutRequirement{
						HideCamInFrame: true,
					}); err2 == nil && v2 != nil && v2.PlayerAsset != nil && v2.PlayerAsset.StorageKey != "" {
						vis = v2
					}
				}
				if vis != nil {
					pc := *vis.PlayerAsset
					c.Kind = ClueKindPlayerFrame
					c.Label = "Video Frame & Info"
					c.Asset = &pc
					c.MetaLine = metaLine
					c.MaskedCount = vis.MaskedCount
					continue
				}
			}
			usedThumbInClue3 := len(round.Clues) > 2 && round.Clues[2].Kind == ClueKindThumbCrop
			if clues != nil && target.ThumbnailKey != "" && !usedThumbInClue3 {
				if ref, err := clues.EnsureThumbAsset(ctx, target.ThumbnailKey, true); err == nil && ref.StorageKey != "" {
					rc := ref
					c.Kind = ClueKindThumbCrop
					c.Label = "Thumbnail Crop & Info"
					c.Asset = &rc
					c.MetaLine = metaLine
					continue
				}
			}
			c.Kind = ClueKindVideoMeta
			c.Label = "Video Info"
			c.MetaLine = metaLine

		case 4: // Clue 5: 8s extended audio -> extended VideoMeta
			if clues != nil && !target.IsMuted {
				startLong := classicClampAudioStart(target, peakOffset-6000, classicLongAudioMS)
				if ref, err := clues.EnsureAudioClipAsset(ctx, target.ArchiveID, startLong, classicLongAudioMS); err == nil && ref.StorageKey != "" {
					rc := ref
					c.Kind = ClueKindAudioSlice
					c.Label = "Extended Audio (8s)"
					c.Audio = &rc
					continue
				}
			}
			c.Kind = ClueKindVideoMeta
			c.Label = "Extended Video Info"
			c.MetaLine = extendedMeta
		}
	}
}

func classicFinalizeSessionStatus(state *classicBoardState) {
	wonRounds := 0
	for _, r := range state.Rounds {
		if r.Status == db.LinkleStatusWon {
			wonRounds++
		}
	}
	if wonRounds > 0 || state.TotalScore > 0 {
		state.Status = db.LinkleStatusWon
	} else {
		state.Status = db.LinkleStatusLost
	}
}

func (g *classicPlugin) ApplyAction(ctx context.Context, p ActionParams) (*ActionOutcome, error) {
	var state classicBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/classic: unmarshal board: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	if len(state.Rounds) == 0 || state.CurrentRound < 0 || state.CurrentRound >= len(state.Rounds) {
		return nil, fmt.Errorf("linkle/classic: invalid board round state")
	}
	if state.MaxScore <= 0 {
		state.MaxScore = len(state.Rounds) * classicRoundMaxScore
	}

	cur := &state.Rounds[state.CurrentRound]

	switch p.Action.Kind {
	case "skip_clue":
		if cur.Revealed || cur.Status != db.LinkleStatusActive {
			return nil, fmt.Errorf("%w: current round is already finished; advance to next round", ErrInvalidAction)
		}
		if cur.UnlockedClues >= len(cur.Clues) {
			return nil, fmt.Errorf("%w: all clues are already unlocked; pick a link", ErrInvalidAction)
		}
		if cur.Attempt >= classicMaxAttempts-1 {
			return nil, fmt.Errorf("%w: final attempt must be a link guess", ErrInvalidAction)
		}
		cur.Attempt++
		cur.UnlockedClues++
		cur.History = append(cur.History, "skip")
		classicResolveUnlockedClues(ctx, p.Clues, cur)

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
		}
		return &ActionOutcome{
			NextBoard:  raw,
			Status:     state.Status,
			Score:      state.TotalScore,
			MaxScore:   state.MaxScore,
			ScoreDelta: 0,
			RoundIndex: state.CurrentRound,
			Notice:     fmt.Sprintf("Unlocked clue %d: %s", cur.UnlockedClues, cur.Clues[cur.UnlockedClues-1].Label),
		}, nil

	case "guess":
		if cur.Revealed || cur.Status != db.LinkleStatusActive {
			return nil, fmt.Errorf("%w: current round is already finished; advance to next round", ErrInvalidAction)
		}
		optKey := strings.TrimSpace(p.Action.OptionKey)
		idx := -1
		for i := range cur.Options {
			if cur.Options[i].Key == optKey {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil, fmt.Errorf("%w: unknown option_key %q", ErrInvalidAction, p.Action.OptionKey)
		}
		opt := &cur.Options[idx]
		if opt.Eliminated {
			return nil, fmt.Errorf("%w: option %q is already eliminated", ErrInvalidAction, optKey)
		}

		cur.Attempt++
		isMatch := opt.LinkID == cur.TargetLinkID ||
			(cur.TargetYouTubeID != "" && opt.YouTubeID == cur.TargetYouTubeID)

		if isMatch {
			roundScore := max(classicMinWinScore, classicRoundMaxScore-(cur.Attempt-1)*classicAttemptPenalty)
			cur.Status = db.LinkleStatusWon
			cur.Revealed = true
			cur.Score = roundScore
			cur.WonOptionKey = opt.Key
			opt.Feedback = "exact"
			cur.History = append(cur.History, "exact")
			state.TotalScore += roundScore

			if state.CurrentRound >= len(state.Rounds)-1 {
				classicFinalizeSessionStatus(&state)
			}

			raw, err := json.Marshal(state)
			if err != nil {
				return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
			}
			return &ActionOutcome{
				NextBoard:  raw,
				Status:     state.Status,
				Score:      state.TotalScore,
				MaxScore:   state.MaxScore,
				ScoreDelta: roundScore,
				RoundIndex: state.CurrentRound,
				Notice:     fmt.Sprintf("Nailed it on try %d/%d! +%d pts", cur.Attempt, classicMaxAttempts, roundScore),
			}, nil
		}

		opt.Eliminated = true
		if opt.TargetCosine >= classicWarmCosineMin {
			opt.Feedback = "warm"
			cur.History = append(cur.History, "warm")
		} else {
			opt.Feedback = "cold"
			cur.History = append(cur.History, "cold")
		}

		notice := "Cold miss — next clue unlocked."
		if opt.Feedback == "warm" {
			notice = "Warm miss (similar chat reaction!) — next clue unlocked."
		}

		if cur.Attempt >= classicMaxAttempts {
			cur.Status = db.LinkleStatusLost
			cur.Revealed = true
			cur.Score = 0
			notice = fmt.Sprintf("Out of tries! The answer was %s.", cur.TargetTitle)
			if state.CurrentRound >= len(state.Rounds)-1 {
				classicFinalizeSessionStatus(&state)
			}
		} else if cur.UnlockedClues < len(cur.Clues) {
			cur.UnlockedClues++
			classicResolveUnlockedClues(ctx, p.Clues, cur)
		}

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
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

	case "next_round":
		if !cur.Revealed {
			return nil, fmt.Errorf("%w: finish the current round before advancing", ErrInvalidAction)
		}
		if state.CurrentRound >= len(state.Rounds)-1 {
			return nil, fmt.Errorf("%w: no more rounds remaining", ErrInvalidAction)
		}
		state.CurrentRound++
		next := &state.Rounds[state.CurrentRound]
		if !next.BaseLoaded {
			classicMaterializeRoundBase(ctx, p.Clues, next)
		}

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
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
		return nil, fmt.Errorf("%w: unsupported classic action %q", ErrInvalidAction, p.Action.Kind)
	}
}

func (g *classicPlugin) RenderPublicView(p ViewParams) (*PublicBoardView, error) {
	if p.Session == nil {
		return nil, fmt.Errorf("linkle/classic: session is required")
	}
	var state classicBoardState
	if err := json.Unmarshal(p.Session.BoardState, &state); err != nil {
		return nil, fmt.Errorf("linkle/classic: unmarshal board: %w", err)
	}
	if len(state.Rounds) == 0 || state.CurrentRound < 0 || state.CurrentRound >= len(state.Rounds) {
		return nil, fmt.Errorf("linkle/classic: invalid board round state")
	}

	spec := g.Spec()
	status := state.Status
	if status == "" {
		status = p.Session.Status
	}
	maxScore := state.MaxScore
	if maxScore <= 0 {
		maxScore = len(state.Rounds) * classicRoundMaxScore
	}

	cur := state.Rounds[state.CurrentRound]
	roundRevealed := cur.Revealed || status != db.LinkleStatusActive
	hasNextRound := roundRevealed && status == db.LinkleStatusActive && state.CurrentRound < len(state.Rounds)-1

	clues := make([]PublicClue, 0, len(cur.Clues))
	for i, c := range cur.Clues {
		unlocked := i < cur.UnlockedClues || roundRevealed
		if !unlocked {
			clues = append(clues, PublicClue{
				ID:     c.ID,
				Kind:   c.Kind,
				Label:  c.Label,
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
			Locked:      false,
			Title:       c.Title,
			Subtitle:    c.Subtitle,
			MetaLine:    c.MetaLine,
			Emotes:      c.Emotes,
			Chat:        c.Chat,
			MaskedCount: c.MaskedCount,
		}
		if c.Asset != nil && c.Asset.StorageKey != "" {
			pc.AssetURL = classicSignAsset(p.Signer, c.Asset)
		}
		if c.Audio != nil && c.Audio.StorageKey != "" {
			pc.AudioURL = classicSignAsset(p.Signer, c.Audio)
		}
		clues = append(clues, pc)
	}

	options := make([]PublicOptionCard, 0, len(cur.Options))
	for _, opt := range cur.Options {
		card := PublicOptionCard{
			Key:          opt.Key,
			Label:        opt.Label,
			Title:        opt.Title,
			Channel:      opt.Channel,
			ThumbURL:     classicSignAsset(p.Signer, opt.Thumb),
			DurationText: opt.DurationText,
			Eliminated:   opt.Eliminated,
			Feedback:     opt.Feedback,
		}
		if roundRevealed {
			card.WatchURL = WatchLinkURL(opt.ArchiveID, opt.LinkID)
			if opt.Key == cur.TargetOptionKey && card.Feedback == "" {
				card.Feedback = "exact"
			}
		}
		options = append(options, card)
	}

	canSkip := !roundRevealed && status == db.LinkleStatusActive && cur.UnlockedClues < len(cur.Clues) && cur.Attempt < classicMaxAttempts-1
	var nextLabel string
	if canSkip {
		nextLabel = cur.Clues[cur.UnlockedClues].Label
	}

	history := make([]RevealSummary, 0, state.CurrentRound+1)
	for i, r := range state.Rounds {
		if !r.Revealed {
			continue
		}
		subline := "Missed"
		if r.Status == db.LinkleStatusWon {
			subline = fmt.Sprintf("Solved in %d/%d", r.Attempt, classicMaxAttempts)
		}
		history = append(history, RevealSummary{
			Headline:   fmt.Sprintf("Round %d: %s", i+1, r.TargetTitle),
			Subline:    subline,
			Score:      r.Score,
			MaxScore:   classicRoundMaxScore,
			WatchURL:   WatchLinkURL(r.TargetArchiveID, r.TargetLinkID),
			WatchLabel: "Watch link in VOD",
		})
	}

	var reveal *RevealSummary
	if roundRevealed {
		headline := fmt.Sprintf("Solved: %s", cur.TargetTitle)
		if cur.Status != db.LinkleStatusWon {
			headline = fmt.Sprintf("Answer: %s", cur.TargetTitle)
		}

		facts := classicBuildRevealFacts(cur)
		rev := &RevealSummary{
			Headline:   headline,
			Subline:    cur.TargetChannel,
			Score:      cur.Score,
			MaxScore:   classicRoundMaxScore,
			WatchURL:   WatchLinkURL(cur.TargetArchiveID, cur.TargetLinkID),
			WatchLabel: "Watch link in VOD",
			Facts:      facts,
		}
		if status != db.LinkleStatusActive {
			rev.ShareText, rev.ShareOneLine = classicBuildRunShareText(p.Session.Mode, state.TotalScore, maxScore, state.Rounds)
		}
		reveal = rev
	}

	promptTitle := "Which link triggered this chat reaction?"
	if len(state.Rounds) > 1 {
		promptTitle = fmt.Sprintf("Round %d of %d — Which link triggered this chat reaction?", state.CurrentRound+1, len(state.Rounds))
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
		Attempt:       cur.Attempt,
		MaxAttempts:   classicMaxAttempts,
		Score:         state.TotalScore,
		MaxScore:      maxScore,
		Version:       p.Session.Version,
		PromptTitle:   promptTitle,
		PromptSub:     "Pick the matching YouTube link from the 8 candidates below. Wrong picks eliminate decoys and unlock the next clue.",
		Clues:         clues,
		CanUnlockClue: canSkip,
		NextClueLabel: nextLabel,
		NextClueCost:  classicAttemptPenalty,
		Options:       options,
		RoundRevealed: roundRevealed,
		HasNextRound:  hasNextRound,
		Reveal:        reveal,
		RoundHistory:  history,
	}, nil
}

func classicBuildRevealFacts(r classicRoundState) []string {
	facts := make([]string, 0, 4)
	if r.TargetChannel != "" {
		facts = append(facts, fmt.Sprintf("Channel: %s", r.TargetChannel))
	}
	durMS := r.TargetDuration
	watchedMS := r.TargetWatchedMS
	if watchedMS <= 0 && r.TargetMeta != nil {
		watchedMS = r.TargetMeta.WatchedMS
	}
	if durMS <= 0 {
		durMS = watchedMS
	}
	if watchedMS > 0 && durMS > 0 {
		facts = append(facts, fmt.Sprintf("Watched %s / %s", FormatDurationShort(watchedMS), FormatDurationShort(durMS)))
	} else if durMS > 0 {
		facts = append(facts, fmt.Sprintf("Video %s", FormatDurationShort(durMS)))
	}
	views := r.TargetViewCount
	if views == nil && r.TargetMeta != nil {
		views = r.TargetMeta.YTViewCount
	}
	if views != nil && *views > 0 {
		facts = append(facts, fmt.Sprintf("Views: %s", FormatViewsShort(*views)))
	}
	facts = append(facts, fmt.Sprintf("Tries: %d/%d", r.Attempt, classicMaxAttempts))
	return facts
}

func classicBuildRunShareText(mode string, totalScore, maxScore int, rounds []classicRoundState) (string, string) {
	modeLabel := "Practice"
	if mode == db.LinkleModeDaily {
		modeLabel = "Daily"
	} else if mode == db.LinkleModeCustom {
		modeLabel = "Custom"
	}

	lines := make([]string, 0, len(rounds)+1)
	lines = append(lines, fmt.Sprintf("Linkle Classic (%s) — %d/%d", modeLabel, totalScore, maxScore))
	badges := make([]string, 0, len(rounds))

	for i, r := range rounds {
		cells := make([]string, 0, len(r.History))
		for _, h := range r.History {
			switch h {
			case "exact":
				cells = append(cells, "🟩")
			case "warm":
				cells = append(cells, "🟧")
			case "skip":
				cells = append(cells, "⏭️")
			default:
				cells = append(cells, "⬛")
			}
		}
		tryStr := fmt.Sprintf("X/%d", classicMaxAttempts)
		badge := "🟥"
		if r.Status == db.LinkleStatusWon {
			tryStr = fmt.Sprintf("%d/%d", r.Attempt, classicMaxAttempts)
			switch {
			case r.Attempt <= 2:
				badge = "🟩"
			case r.Attempt <= 4:
				badge = "🟨"
			default:
				badge = "🟧"
			}
		}
		badges = append(badges, badge)
		lines = append(lines, fmt.Sprintf("R%d %s %s (%d pts)", i+1, strings.Join(cells, ""), tryStr, r.Score))
	}

	shareText := strings.Join(lines, "\n")
	oneLine := fmt.Sprintf("Linkle Classic %s %d/%d %s", modeLabel, totalScore, maxScore, strings.Join(badges, ""))
	return shareText, oneLine
}

func classicClampAudioStart(l db.LinkCandidate, desiredStart, durMS int64) int64 {
	start := desiredStart
	if start < l.StartMS {
		start = l.StartMS
	}
	if l.EndMS > l.StartMS+durMS && start+durMS > l.EndMS {
		start = l.EndMS - durMS
	}
	if start < 0 {
		start = 0
	}
	return start
}

func classicSignAsset(signer AssetSigner, ref *ClueAssetRef) string {
	if signer == nil || ref == nil || ref.StorageKey == "" {
		return ""
	}
	return signer(ref.StorageKey, ref.ContentType)
}
