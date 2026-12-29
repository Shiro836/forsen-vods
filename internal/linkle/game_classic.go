package linkle

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	classicBaseDSL           = `ready && kind == "youtube" && available`
	classicDefaultDSL        = `has_signals && unique_chatters >= 30 && distinctive_emotes >= 3 && peak_clean_msgs >= 5`
	classicBoardSize         = 8
	classicMaxAttempts       = 5
	classicMaxScore          = 1000
	classicMinWinScore       = 200
	classicAttemptPenalty    = 180
	classicWarmCosineMin     = 0.25
	classicEmoteSampleLimit  = 150
	classicEmoteFetchMaxRank = 12
	classicTopEmoteCount     = 4
	classicChatWindowMS      = 12000
	classicMaxChatLines      = 8
	classicShortAudioMS      = 3500
	classicLongAudioMS       = 8000
)

type classicPlugin struct{}

// NewClassic constructs the Linkle Classic 8-card progressive deduction game plugin.
func NewClassic() GamePlugin {
	return &classicPlugin{}
}

func (g *classicPlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameClassic,
		Name:          "Linkle Classic",
		Tagline:       "8 links on the board, 5 escalating clues from chat emotes to reaction audio. Eliminate decoys and nail the exact link.",
		Entity:        "link",
		BoardType:     BoardTypeCards,
		BaseFilterDSL: classicBaseDSL,
		DefaultFilter: classicDefaultDSL,
		SupportsAudio: true,
		SupportsDaily: true,
	}
}

type classicBoardState struct {
	Status          string              `json:"status"`
	Attempt         int                 `json:"attempt"`
	UnlockedClues   int                 `json:"unlocked_clues"`
	Score           int                 `json:"score"`
	TargetLinkID    uuid.UUID           `json:"target_link_id"`
	TargetArchiveID uuid.UUID           `json:"target_archive_id"`
	TargetYouTubeID string              `json:"target_youtube_id"`
	TargetOptionKey string              `json:"target_option_key"`
	TargetTitle     string              `json:"target_title"`
	TargetChannel   string              `json:"target_channel"`
	TargetOutcome   string              `json:"target_outcome"`
	TargetDuration  int64               `json:"target_duration_ms"`
	WonOptionKey    string              `json:"won_option_key,omitempty"`
	History         []string            `json:"history,omitempty"` // "warm", "cold", "skip", "exact"
	Clues           []classicClueItem   `json:"clues"`
	Options         []classicOptionItem `json:"options"`
}

type classicClueItem struct {
	ID          string         `json:"id"`
	Kind        string         `json:"kind"`
	Label       string         `json:"label"`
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
	Thumb        *ClueAssetRef `json:"thumb,omitempty"`
	TargetCosine float64       `json:"target_cosine"`
	Eliminated   bool          `json:"eliminated"`
	Feedback     string        `json:"feedback,omitempty"`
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

	targetIdx := rng.IntN(len(deduped))
	targetItem := deduped[targetIdx]

	// Sample up to 150 candidates (always including target) to fetch top 12 emotes.
	candPool := classicSampleCandidates(deduped, targetIdx, classicEmoteSampleLimit, rng)
	candIDs := make([]uuid.UUID, len(candPool))
	for i, it := range candPool {
		candIDs[i] = it.ID
	}

	emotesByLink, err := p.Pool.ListLinkEmotes(ctx, candIDs, classicEmoteFetchMaxRank)
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: list link emotes: %w", err)
	}

	// 3-3-2 emote-neighborhood funnel: target + 2 warm + 3 mid + 2 wild = 8 cards.
	decoys := SelectEmoteDecoys(targetItem, candPool, emotesByLink, 2, 3, 2, rng)
	if len(decoys) < classicBoardSize-1 {
		return nil, fmt.Errorf("%w: could only select %d decoys (need %d)", ErrPoolTooNarrow, len(decoys), classicBoardSize-1)
	}

	pickedIDs := make([]uuid.UUID, 0, classicBoardSize)
	pickedIDs = append(pickedIDs, targetItem.ID)
	for _, d := range decoys {
		pickedIDs = append(pickedIDs, d.ID)
	}

	hydrated, err := p.Pool.GetLinks(ctx, pickedIDs)
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: hydrate links: %w", err)
	}
	byID := make(map[uuid.UUID]db.LinkCandidate, len(hydrated))
	for _, l := range hydrated {
		byID[l.ID] = l
	}
	target, ok := byID[targetItem.ID]
	if !ok {
		return nil, fmt.Errorf("%w: target link missing after hydration", ErrPoolTooNarrow)
	}

	boardLinks := make([]db.LinkCandidate, 0, classicBoardSize)
	boardLinks = append(boardLinks, target)
	for _, d := range decoys {
		if l, exists := byID[d.ID]; exists {
			boardLinks = append(boardLinks, l)
		}
	}
	if len(boardLinks) < classicBoardSize {
		return nil, fmt.Errorf("%w: hydrated only %d links (need %d)", ErrPoolTooNarrow, len(boardLinks), classicBoardSize)
	}

	// Build spoiler hints across target AND all 7 decoys so chat bursts stay clean.
	spoilerHints := make([]string, 0, classicBoardSize*2+1)
	spoilerHints = append(spoilerHints, target.ArchiveTitle)
	for _, l := range boardLinks {
		if l.Title != "" {
			spoilerHints = append(spoilerHints, l.Title)
		}
		if l.ChannelName != "" {
			spoilerHints = append(spoilerHints, l.ChannelName)
		}
	}

	targetEmotes := emotesByLink[target.ID]
	if len(targetEmotes) == 0 {
		targetEmotes = target.TopEmotes
	}

	clues := classicResolveTargetClues(ctx, p.Clues, target, targetEmotes, spoilerHints)

	// Deterministically shuffle all 8 cards and assign opaque keys opt_0..opt_7.
	rng.Shuffle(len(boardLinks), func(i, j int) {
		boardLinks[i], boardLinks[j] = boardLinks[j], boardLinks[i]
	})

	options := make([]classicOptionItem, 0, len(boardLinks))
	var targetOptKey string
	for i, l := range boardLinks {
		key := fmt.Sprintf("opt_%d", i)
		label := string(rune('A' + i))
		if l.ID == target.ID {
			targetOptKey = key
		}

		var thumbRef *ClueAssetRef
		if p.Clues != nil && l.ThumbnailKey != "" {
			if ref, tErr := p.Clues.EnsureThumbAsset(ctx, l.ThumbnailKey, false); tErr == nil && ref.StorageKey != "" {
				rc := ref
				thumbRef = &rc
			}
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
			Thumb:        thumbRef,
			TargetCosine: cos,
		})
	}

	durMS := target.YTDurationMS
	if durMS <= 0 {
		durMS = target.WatchedMS
	}
	state := classicBoardState{
		Status:          db.LinkleStatusActive,
		Attempt:         0,
		UnlockedClues:   1,
		Score:           0,
		TargetLinkID:    target.ID,
		TargetArchiveID: target.ArchiveID,
		TargetYouTubeID: target.YouTubeID,
		TargetOptionKey: targetOptKey,
		TargetTitle:     target.Title,
		TargetChannel:   target.ChannelName,
		TargetOutcome:   target.Outcome,
		TargetDuration:  durMS,
		Clues:           clues,
		Options:         options,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   1,
		MaxScore:     classicMaxScore,
	}, nil
}

func classicSampleCandidates(deduped []db.LinkPoolItem, targetIdx, limit int, rng *rand.Rand) []db.LinkPoolItem {
	if len(deduped) <= limit {
		return append([]db.LinkPoolItem(nil), deduped...)
	}
	others := make([]db.LinkPoolItem, 0, len(deduped)-1)
	for i, it := range deduped {
		if i == targetIdx {
			continue
		}
		others = append(others, it)
	}
	rng.Shuffle(len(others), func(i, j int) { others[i], others[j] = others[j], others[i] })
	out := make([]db.LinkPoolItem, 0, limit)
	out = append(out, deduped[targetIdx])
	out = append(out, others[:limit-1]...)
	return out
}

func classicResolveTargetClues(
	ctx context.Context,
	clues ClueProvider,
	target db.LinkCandidate,
	targetEmotes []db.EmoteStat,
	spoilerHints []string,
) []classicClueItem {
	offsets := LinkSafeOffsets(target)
	primaryOffset := target.StartMS
	if len(offsets) > 0 {
		primaryOffset = offsets[0]
	}
	peakOffset := primaryOffset
	if target.HasSignals && target.Peak5sOffsetMS >= target.StartMS && target.Peak5sOffsetMS <= target.EndMS {
		peakOffset = target.Peak5sOffsetMS
	}

	durMS := target.YTDurationMS
	if durMS <= 0 {
		durMS = target.WatchedMS
	}
	metaLine := fmt.Sprintf("Duration %s • %s", FormatDurationShort(durMS), OutcomeLabel(target.Outcome))
	extendedMeta := fmt.Sprintf("Duration %s • Watched %s • %s",
		FormatDurationShort(durMS), FormatDurationShort(target.WatchedMS), OutcomeLabel(target.Outcome))

	var chatMsgs []ChatBurstMsg
	var shortAudio *ClueAssetRef
	var longAudio *ClueAssetRef
	var playerFrame *ClueAssetRef
	var maskedCount int
	var croppedThumb *ClueAssetRef

	if clues != nil {
		if msgs, err := clues.LoadCleanChatBurst(ctx, target.ArchiveID, peakOffset, classicChatWindowMS, spoilerHints...); err == nil && len(msgs) > 0 {
			if len(msgs) > classicMaxChatLines {
				msgs = msgs[:classicMaxChatLines]
			}
			chatMsgs = msgs
		}

		if !target.IsMuted {
			startShort := classicClampAudioStart(target, peakOffset-classicShortAudioMS, classicShortAudioMS)
			if ref, err := clues.EnsureAudioClipAsset(ctx, target.ArchiveID, startShort, classicShortAudioMS); err == nil && ref.StorageKey != "" {
				rc := ref
				shortAudio = &rc
			}

			startLong := classicClampAudioStart(target, peakOffset-6000, classicLongAudioMS)
			if ref, err := clues.EnsureAudioClipAsset(ctx, target.ArchiveID, startLong, classicLongAudioMS); err == nil && ref.StorageKey != "" {
				rc := ref
				longAudio = &rc
			}
		}

		if vis, err := clues.EnsureLinkVisualClues(ctx, target, LayoutRequirement{
			NeedLinkBox:    true,
			HideCamInFrame: true,
		}); err == nil && vis != nil && vis.PlayerAsset != nil && vis.PlayerAsset.StorageKey != "" {
			pc := *vis.PlayerAsset
			playerFrame = &pc
			maskedCount = vis.MaskedCount
		} else if ctx.Err() == nil {
			if vis2, err2 := clues.EnsureLinkVisualClues(ctx, target, LayoutRequirement{
				HideCamInFrame: true,
			}); err2 == nil && vis2 != nil && vis2.PlayerAsset != nil && vis2.PlayerAsset.StorageKey != "" {
				pc := *vis2.PlayerAsset
				playerFrame = &pc
				maskedCount = vis2.MaskedCount
			}
		}

		// Prepare cropped thumbnail fallback only if needed for audio/visual substitution.
		if (shortAudio == nil || playerFrame == nil || longAudio == nil) && target.ThumbnailKey != "" {
			if ref, err := clues.EnsureThumbAsset(ctx, target.ThumbnailKey, true); err == nil && ref.StorageKey != "" {
				rc := ref
				croppedThumb = &rc
			}
		}
	}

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
			Label:    "Watch Metadata",
			MetaLine: metaLine,
		})
	}

	// Clue 3: 3.5s audio before peak chat (fallback to ThumbCrop or VideoMeta)
	if shortAudio != nil {
		deck = append(deck, classicClueItem{
			ID:    "clue_3",
			Kind:  ClueKindAudioSlice,
			Label: "Reaction Audio (3.5s)",
			Audio: shortAudio,
		})
	} else if croppedThumb != nil {
		tc := *croppedThumb
		deck = append(deck, classicClueItem{
			ID:    "clue_3",
			Kind:  ClueKindThumbCrop,
			Label: "Thumbnail Crop",
			Asset: &tc,
		})
	} else {
		deck = append(deck, classicClueItem{
			ID:       "clue_3",
			Kind:     ClueKindVideoMeta,
			Label:    "Video Duration & Outcome",
			MetaLine: metaLine,
		})
	}

	// Clue 4: Player frame (HideCamInFrame) + VideoMeta line (fallback to ThumbCrop or VideoMeta)
	if playerFrame != nil {
		deck = append(deck, classicClueItem{
			ID:          "clue_4",
			Kind:        ClueKindPlayerFrame,
			Label:       "Video Frame & Info",
			Asset:       playerFrame,
			MetaLine:    metaLine,
			MaskedCount: maskedCount,
		})
	} else if croppedThumb != nil && shortAudio != nil {
		tc := *croppedThumb
		deck = append(deck, classicClueItem{
			ID:       "clue_4",
			Kind:     ClueKindThumbCrop,
			Label:    "Thumbnail Crop & Info",
			Asset:    &tc,
			MetaLine: metaLine,
		})
	} else {
		deck = append(deck, classicClueItem{
			ID:       "clue_4",
			Kind:     ClueKindVideoMeta,
			Label:    "Video Duration & Outcome",
			MetaLine: metaLine,
		})
	}

	// Clue 5: 8s extended audio (fallback to extended VideoMeta)
	if longAudio != nil {
		deck = append(deck, classicClueItem{
			ID:    "clue_5",
			Kind:  ClueKindAudioSlice,
			Label: "Extended Audio (8s)",
			Audio: longAudio,
		})
	} else {
		deck = append(deck, classicClueItem{
			ID:       "clue_5",
			Kind:     ClueKindVideoMeta,
			Label:    "Extended Watch Details",
			MetaLine: extendedMeta,
		})
	}

	return deck
}

func (g *classicPlugin) ApplyAction(_ context.Context, p ActionParams) (*ActionOutcome, error) {
	var state classicBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/classic: unmarshal board: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}

	switch p.Action.Kind {
	case "skip_clue":
		if state.UnlockedClues >= len(state.Clues) {
			return nil, fmt.Errorf("%w: all clues are already unlocked; pick a link", ErrInvalidAction)
		}
		if state.Attempt >= classicMaxAttempts-1 {
			return nil, fmt.Errorf("%w: final attempt must be a link guess", ErrInvalidAction)
		}
		state.Attempt++
		state.UnlockedClues++
		state.History = append(state.History, "skip")

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
		}
		return &ActionOutcome{
			NextBoard:  raw,
			Status:     state.Status,
			Score:      state.Score,
			MaxScore:   classicMaxScore,
			ScoreDelta: 0,
			RoundIndex: 0,
			Notice:     fmt.Sprintf("Unlocked clue %d: %s", state.UnlockedClues, state.Clues[state.UnlockedClues-1].Label),
		}, nil

	case "guess":
		optKey := strings.TrimSpace(p.Action.OptionKey)
		idx := -1
		for i := range state.Options {
			if state.Options[i].Key == optKey {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil, fmt.Errorf("%w: unknown option_key %q", ErrInvalidAction, p.Action.OptionKey)
		}
		opt := &state.Options[idx]
		if opt.Eliminated {
			return nil, fmt.Errorf("%w: option %q is already eliminated", ErrInvalidAction, optKey)
		}

		state.Attempt++
		isMatch := opt.LinkID == state.TargetLinkID ||
			(state.TargetYouTubeID != "" && opt.YouTubeID == state.TargetYouTubeID)

		if isMatch {
			score := max(classicMinWinScore, classicMaxScore-(state.Attempt-1)*classicAttemptPenalty)
			state.Status = db.LinkleStatusWon
			state.Score = score
			state.WonOptionKey = opt.Key
			opt.Feedback = "exact"
			state.History = append(state.History, "exact")

			raw, err := json.Marshal(state)
			if err != nil {
				return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
			}
			return &ActionOutcome{
				NextBoard:  raw,
				Status:     state.Status,
				Score:      score,
				MaxScore:   classicMaxScore,
				ScoreDelta: score,
				RoundIndex: 0,
				Notice:     fmt.Sprintf("Nailed it on try %d/%d! +%d pts", state.Attempt, classicMaxAttempts, score),
			}, nil
		}

		opt.Eliminated = true
		if opt.TargetCosine >= classicWarmCosineMin {
			opt.Feedback = "warm"
			state.History = append(state.History, "warm")
		} else {
			opt.Feedback = "cold"
			state.History = append(state.History, "cold")
		}

		notice := "Cold miss — next clue unlocked."
		if opt.Feedback == "warm" {
			notice = "Warm miss (similar chat reaction!) — next clue unlocked."
		}

		if state.Attempt >= classicMaxAttempts {
			state.Status = db.LinkleStatusLost
			state.Score = 0
			notice = fmt.Sprintf("Out of tries! The answer was %s.", state.TargetTitle)
		} else if state.UnlockedClues < len(state.Clues) {
			state.UnlockedClues++
		}

		raw, err := json.Marshal(state)
		if err != nil {
			return nil, fmt.Errorf("linkle/classic: marshal board: %w", err)
		}
		return &ActionOutcome{
			NextBoard:  raw,
			Status:     state.Status,
			Score:      state.Score,
			MaxScore:   classicMaxScore,
			ScoreDelta: 0,
			RoundIndex: 0,
			Notice:     notice,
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

	spec := g.Spec()
	status := state.Status
	if status == "" {
		status = p.Session.Status
	}
	revealed := status != db.LinkleStatusActive

	clues := make([]PublicClue, 0, len(state.Clues))
	for i, c := range state.Clues {
		unlocked := i < state.UnlockedClues || revealed
		if !unlocked {
			clues = append(clues, PublicClue{
				ID:     c.ID,
				Kind:   c.Kind,
				Label:  c.Label,
				Locked: true,
			})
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

	options := make([]PublicOptionCard, 0, len(state.Options))
	for _, opt := range state.Options {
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
		if revealed {
			card.WatchURL = WatchLinkURL(opt.ArchiveID, opt.LinkID)
			if opt.Key == state.TargetOptionKey && card.Feedback == "" {
				card.Feedback = "exact"
			}
		}
		options = append(options, card)
	}

	canSkip := !revealed && state.UnlockedClues < len(state.Clues) && state.Attempt < classicMaxAttempts-1
	var nextLabel string
	if canSkip {
		nextLabel = state.Clues[state.UnlockedClues].Label
	}

	var reveal *RevealSummary
	if revealed {
		shareText, shareOneLine := classicBuildShareText(p.Session.Mode, status, state.Attempt, state.Score, state.History)
		headline := fmt.Sprintf("Solved: %s", state.TargetTitle)
		if status == db.LinkleStatusLost {
			headline = fmt.Sprintf("Answer: %s", state.TargetTitle)
		}
		reveal = &RevealSummary{
			Headline:     headline,
			Subline:      state.TargetChannel,
			Score:        state.Score,
			MaxScore:     classicMaxScore,
			WatchURL:     WatchLinkURL(state.TargetArchiveID, state.TargetLinkID),
			WatchLabel:   "Watch link in VOD",
			ShareText:    shareText,
			ShareOneLine: shareOneLine,
			Facts: []string{
				fmt.Sprintf("Duration: %s", FormatDurationShort(state.TargetDuration)),
				fmt.Sprintf("Outcome: %s", OutcomeLabel(state.TargetOutcome)),
				fmt.Sprintf("Tries: %d/%d", state.Attempt, classicMaxAttempts),
			},
		}
	}

	return &PublicBoardView{
		SessionID:     p.Session.ID,
		GameID:        spec.ID,
		GameName:      spec.Name,
		BoardType:     spec.BoardType,
		Mode:          p.Session.Mode,
		Status:        status,
		FilterDSL:     p.Session.FilterDSL,
		RoundIndex:    0,
		RoundCount:    1,
		Attempt:       state.Attempt,
		MaxAttempts:   classicMaxAttempts,
		Score:         state.Score,
		MaxScore:      classicMaxScore,
		Version:       p.Session.Version,
		PromptTitle:   "Which link triggered this chat reaction?",
		PromptSub:     "Pick the matching YouTube link from the 8 candidates below. Wrong picks eliminate decoys and unlock the next clue.",
		Clues:         clues,
		CanUnlockClue: canSkip,
		NextClueLabel: nextLabel,
		NextClueCost:  classicAttemptPenalty,
		Options:       options,
		RoundRevealed: revealed,
		Reveal:        reveal,
	}, nil
}

func classicBuildShareText(mode, status string, attempt, score int, history []string) (string, string) {
	modeLabel := "Practice"
	if mode == db.LinkleModeDaily {
		modeLabel = "Daily"
	} else if mode == db.LinkleModeCustom {
		modeLabel = "Custom"
	}
	cells := make([]string, 0, len(history))
	for _, h := range history {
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
	tryStr := fmt.Sprintf("%d/%d", attempt, classicMaxAttempts)
	if status == db.LinkleStatusLost {
		tryStr = fmt.Sprintf("X/%d", classicMaxAttempts)
	}
	row := strings.Join(cells, "")
	shareText := fmt.Sprintf("Linkle Classic (%s) %s — %d/%d\n%s", modeLabel, tryStr, score, classicMaxScore, row)
	oneLine := fmt.Sprintf("Linkle Classic %s %s (%d pts) %s", modeLabel, tryStr, score, row)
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
