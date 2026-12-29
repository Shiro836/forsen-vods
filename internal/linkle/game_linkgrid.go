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
	lgBaseDSL           = `ready && kind == "youtube" && available`
	lgDefaultDSL        = `has_signals && unique_chatters >= 30 && distinctive_emotes >= 3 && peak_clean_msgs >= 5`
	lgDossierCount      = 4
	lgTargetCount       = 6
	lgMaxAttempts       = 4
	lgMaxScore          = 1000
	lgWinPenaltyPerTry  = 200
	lgLossPtsPerLock    = 150
	lgMaxCosine         = 0.58
	lgEmoteSampleLimit  = 150
	lgEmoteFetchMaxRank = 12
	lgTopEmoteCount     = 4
	lgChatWindowMS      = 12000
	lgMaxChatLines      = 4
	lgAudioDurMS        = 3500
)

type linkGridPlugin struct{}

// NewLinkGrid constructs the Link Grid (4 Reactions -> 6 Candidate Links) Mastermind wiring plugin.
func NewLinkGrid() GamePlugin {
	return &linkGridPlugin{}
}

func (g *linkGridPlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameLinkGrid,
		Name:          "Link Grid",
		Tagline:       "Wire 4 chat reaction dossiers to 6 candidate links in 4 tries. Correct pairs lock green; misses unlock deeper clues.",
		Entity:        "link",
		BoardType:     BoardTypeWire,
		BaseFilterDSL: lgBaseDSL,
		DefaultFilter: lgDefaultDSL,
		SupportsAudio: true,
		SupportsDaily: true,
	}
}

type lgBoardState struct {
	Status   string          `json:"status"`
	Attempt  int             `json:"attempt"`
	Score    int             `json:"score"`
	Dossiers []lgDossierItem `json:"dossiers"`
	Targets  []lgTargetItem  `json:"targets"`
	History  [][]string      `json:"history,omitempty"` // per attempt: "locked" or "wrong" per dossier
}

type lgDossierItem struct {
	Key              string       `json:"key"`
	Badge            string       `json:"badge"`
	LinkID           uuid.UUID    `json:"link_id"`
	ArchiveID        uuid.UUID    `json:"archive_id"`
	YouTubeID        string       `json:"youtube_id"`
	CorrectTargetKey string       `json:"correct_target_key"`
	AudioStartMS     int64        `json:"audio_start_ms,omitempty"`
	IsMuted          bool         `json:"is_muted,omitempty"`
	AudioLoaded      bool         `json:"audio_loaded,omitempty"`
	Locked           bool         `json:"locked"`
	LockedTo         string       `json:"locked_to,omitempty"`
	UnlockedClues    int          `json:"unlocked_clues"`
	LastResult       string       `json:"last_result,omitempty"`
	Clues            []lgClueItem `json:"clues"`
}

type lgClueItem struct {
	ID       string         `json:"id"`
	Kind     string         `json:"kind"`
	Label    string         `json:"label"`
	Pending  bool           `json:"pending,omitempty"`
	Audio    *ClueAssetRef  `json:"audio,omitempty"`
	MetaLine string         `json:"meta_line,omitempty"`
	Emotes   []EmoteBarItem `json:"emotes,omitempty"`
	Chat     []ChatBurstMsg `json:"chat,omitempty"`
}

type lgTargetItem struct {
	Key          string        `json:"key"`
	Label        string        `json:"label"`
	LinkID       uuid.UUID     `json:"link_id"`
	ArchiveID    uuid.UUID     `json:"archive_id"`
	YouTubeID    string        `json:"youtube_id"`
	Title        string        `json:"title"`
	Channel      string        `json:"channel"`
	DurationText string        `json:"duration_text"`
	Thumb        *ClueAssetRef `json:"thumb,omitempty"`
}

func (g *linkGridPlugin) BuildBoard(ctx context.Context, p BuildParams) (*BuildResult, error) {
	if p.Pool == nil {
		return nil, fmt.Errorf("linkle/linkgrid: pool provider is required")
	}
	rng := p.RNG
	if rng == nil {
		rng = SeededRNG(p.SeedKey)
	}

	pool, err := p.Pool.ListLinks(ctx, lgBaseDSL, strings.TrimSpace(p.FilterDSL))
	if err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: list links: %w", err)
	}
	deduped := DedupeLinksByYT(pool, rng)
	if len(deduped) < lgTargetCount {
		return nil, fmt.Errorf("%w: need at least %d distinct links for Link Grid (got %d)", ErrPoolTooNarrow, lgTargetCount, len(deduped))
	}

	candPool := lgSamplePool(deduped, lgEmoteSampleLimit, rng)
	candIDs := make([]uuid.UUID, len(candPool))
	for i, it := range candPool {
		candIDs[i] = it.ID
	}

	emotesByLink, err := p.Pool.ListLinkEmotes(ctx, candIDs, lgEmoteFetchMaxRank)
	if err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: list link emotes: %w", err)
	}

	picked := SelectMutuallyDistinctive(candPool, emotesByLink, lgTargetCount, lgMaxCosine, rng)
	if len(picked) < lgTargetCount {
		return nil, fmt.Errorf("%w: selected only %d links (need %d)", ErrPoolTooNarrow, len(picked), lgTargetCount)
	}

	pickedIDs := make([]uuid.UUID, len(picked))
	for i, it := range picked {
		pickedIDs[i] = it.ID
	}
	hydrated, err := p.Pool.GetLinks(ctx, pickedIDs)
	if err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: hydrate links: %w", err)
	}
	byID := make(map[uuid.UUID]db.LinkCandidate, len(hydrated))
	for _, l := range hydrated {
		byID[l.ID] = l
	}

	orderedLinks := make([]db.LinkCandidate, 0, lgTargetCount)
	for _, it := range picked {
		if l, ok := byID[it.ID]; ok {
			orderedLinks = append(orderedLinks, l)
		}
	}
	if len(orderedLinks) < lgTargetCount {
		return nil, fmt.Errorf("%w: hydrated only %d links (need %d)", ErrPoolTooNarrow, len(orderedLinks), lgTargetCount)
	}

	// Build spoiler hints across all 6 links on the board.
	spoilerHints := make([]string, 0, lgTargetCount*2)
	for _, l := range orderedLinks {
		if l.Title != "" {
			spoilerHints = append(spoilerHints, l.Title)
		}
		if l.ChannelName != "" {
			spoilerHints = append(spoilerHints, l.ChannelName)
		}
	}

	// First 4 are dossiers; all 6 are shuffled deterministically as targets t_0..t_5.
	dossierLinks := orderedLinks[:lgDossierCount]
	targetLinks := append([]db.LinkCandidate(nil), orderedLinks...)
	rng.Shuffle(len(targetLinks), func(i, j int) {
		targetLinks[i], targetLinks[j] = targetLinks[j], targetLinks[i]
	})

	// Parallelize all 6 target thumbnails + all 4 dossier chat bursts.
	// The 4 x 3.5s audio slices (Try 3) are deferred to WarmTargets and resolved
	// lazily in ApplyAction only for dossiers that actually reach Try 3.
	targetThumbs := make([]*ClueAssetRef, len(targetLinks))
	dossierChats := make([][]ChatBurstMsg, len(dossierLinks))
	dossierAudioStarts := make([]int64, len(dossierLinks))
	for i, l := range dossierLinks {
		dossierAudioStarts[i] = lgDossierAudioStart(l)
	}

	if p.Clues != nil {
		var wg sync.WaitGroup
		for i, l := range targetLinks {
			if l.ThumbnailKey == "" {
				continue
			}
			wg.Add(1)
			go func(idx int, thumbKey string) {
				defer wg.Done()
				if ref, tErr := p.Clues.EnsureThumbAsset(ctx, thumbKey, false); tErr == nil && ref.StorageKey != "" {
					rc := ref
					targetThumbs[idx] = &rc
				}
			}(i, l.ThumbnailKey)
		}
		for i, l := range dossierLinks {
			peakOffset := lgDossierPeakOffset(l)
			wg.Add(1)
			go func(idx int, archID uuid.UUID, centerMS int64) {
				defer wg.Done()
				if msgs, cErr := p.Clues.LoadCleanChatBurst(ctx, archID, centerMS, lgChatWindowMS, spoilerHints...); cErr == nil && len(msgs) > 0 {
					if len(msgs) > lgMaxChatLines {
						msgs = msgs[:lgMaxChatLines]
					}
					dossierChats[idx] = msgs
				}
			}(i, l.ArchiveID, peakOffset)
		}
		wg.Wait()
	}

	targets := make([]lgTargetItem, 0, len(targetLinks))
	targetKeyByLinkID := make(map[uuid.UUID]string, len(targetLinks))
	for i, l := range targetLinks {
		key := fmt.Sprintf("t_%d", i)
		label := fmt.Sprintf("%d", i+1)
		targetKeyByLinkID[l.ID] = key

		durMS := l.YTDurationMS
		if durMS <= 0 {
			durMS = l.WatchedMS
		}
		targets = append(targets, lgTargetItem{
			Key:          key,
			Label:        label,
			LinkID:       l.ID,
			ArchiveID:    l.ArchiveID,
			YouTubeID:    l.YouTubeID,
			Title:        l.Title,
			Channel:      l.ChannelName,
			DurationText: FormatDurationShort(durMS),
			Thumb:        targetThumbs[i],
		})
	}

	dossiers := make([]lgDossierItem, 0, lgDossierCount)
	warmTargets := make([]WarmTarget, 0, lgDossierCount)
	for i, l := range dossierLinks {
		emotes := emotesByLink[l.ID]
		if len(emotes) == 0 {
			emotes = l.TopEmotes
		}
		clues := lgBuildDossierClues(i, l, emotes, dossierChats[i], p.Clues != nil)
		dossiers = append(dossiers, lgDossierItem{
			Key:              fmt.Sprintf("d_%d", i),
			Badge:            string(rune('A' + i)),
			LinkID:           l.ID,
			ArchiveID:        l.ArchiveID,
			YouTubeID:        l.YouTubeID,
			CorrectTargetKey: targetKeyByLinkID[l.ID],
			AudioStartMS:     dossierAudioStarts[i],
			IsMuted:          l.IsMuted,
			AudioLoaded:      p.Clues == nil || l.IsMuted,
			Locked:           false,
			UnlockedClues:    1,
			Clues:            clues,
		})
		if !l.IsMuted {
			id := l.ID
			warmTargets = append(warmTargets, WarmTarget{
				ArchiveID:  l.ArchiveID,
				EntityKind: "link",
				LinkID:     &id,
				AudioStart: dossierAudioStarts[i],
				AudioDurMS: lgAudioDurMS,
			})
		}
	}

	state := lgBoardState{
		Status:   db.LinkleStatusActive,
		Attempt:  0,
		Score:    0,
		Dossiers: dossiers,
		Targets:  targets,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: marshal board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   1,
		MaxScore:     lgMaxScore,
		WarmTargets:  warmTargets,
	}, nil
}

func lgSamplePool(deduped []db.LinkPoolItem, limit int, rng *rand.Rand) []db.LinkPoolItem {
	if len(deduped) <= limit {
		return append([]db.LinkPoolItem(nil), deduped...)
	}
	cp := append([]db.LinkPoolItem(nil), deduped...)
	rng.Shuffle(len(cp), func(i, j int) { cp[i], cp[j] = cp[j], cp[i] })
	return cp[:limit]
}

func lgDossierPeakOffset(link db.LinkCandidate) int64 {
	offsets := LinkSafeOffsets(link)
	primaryOffset := link.StartMS
	if len(offsets) > 0 {
		primaryOffset = offsets[0]
	}
	if link.HasSignals && link.Peak5sOffsetMS >= link.StartMS && link.Peak5sOffsetMS <= link.EndMS {
		return link.Peak5sOffsetMS
	}
	return primaryOffset
}

func lgDossierAudioStart(link db.LinkCandidate) int64 {
	peakOffset := lgDossierPeakOffset(link)
	startMS := peakOffset - lgAudioDurMS
	if startMS < link.StartMS {
		startMS = link.StartMS
	}
	if link.EndMS > link.StartMS+lgAudioDurMS && startMS+lgAudioDurMS > link.EndMS {
		startMS = link.EndMS - lgAudioDurMS
	}
	if startMS < 0 {
		startMS = 0
	}
	return startMS
}

func lgBuildDossierClues(
	dossierIdx int,
	link db.LinkCandidate,
	emotes []db.EmoteStat,
	chatMsgs []ChatBurstMsg,
	hasCluesProvider bool,
) []lgClueItem {
	durMS := link.YTDurationMS
	if durMS <= 0 {
		durMS = link.WatchedMS
	}
	metaLine := fmt.Sprintf("Video %s", FormatDurationShort(durMS))
	if link.WatchedMS > 0 {
		metaLine = fmt.Sprintf("Video %s • Watched %s", FormatDurationShort(durMS), FormatDurationShort(link.WatchedMS))
	}

	prefix := fmt.Sprintf("d%d", dossierIdx)
	deck := make([]lgClueItem, 0, 4)

	// Try 1: Top 4 distinctive emotes
	deck = append(deck, lgClueItem{
		ID:     prefix + "_emotes",
		Kind:   ClueKindEmoteProfile,
		Label:  "Top Emotes",
		Emotes: EmoteStatsToBars(emotes, lgTopEmoteCount),
	})

	// Try 2: 4 scrubbed peak chat lines
	if len(chatMsgs) > 0 {
		deck = append(deck, lgClueItem{
			ID:    prefix + "_chat",
			Kind:  ClueKindChatBurst,
			Label: "Peak Chat",
			Chat:  chatMsgs,
		})
	}

	// Try 3: 3.5s audio (deferred via WarmTarget + lazy unlock on Try 3)
	if hasCluesProvider && !link.IsMuted {
		deck = append(deck, lgClueItem{
			ID:      prefix + "_audio",
			Kind:    ClueKindAudioSlice,
			Label:   "Reaction Audio (3.5s)",
			Pending: true,
		})
	}

	// Try 4: Video Duration & Watched Time
	deck = append(deck, lgClueItem{
		ID:       prefix + "_meta",
		Kind:     ClueKindVideoMeta,
		Label:    "Video Info",
		MetaLine: metaLine,
	})

	return deck
}

func lgPendingAudioClueIndex(d lgDossierItem) int {
	for i, c := range d.Clues {
		if c.Pending && c.Kind == ClueKindAudioSlice {
			return i
		}
	}
	return -1
}

// lgResolveDossierAudios resolves pending 3.5s audio clips in parallel for unlocked
// dossiers that have just reached their audio clue tier (Try 3).
func lgResolveDossierAudios(ctx context.Context, clues ClueProvider, dossiers []lgDossierItem, indices []int) {
	refs := make([]*ClueAssetRef, len(indices))
	if clues != nil {
		var wg sync.WaitGroup
		for k, idx := range indices {
			d := dossiers[idx]
			if d.IsMuted || d.AudioLoaded {
				continue
			}
			wg.Add(1)
			go func(slot int, archID uuid.UUID, startMS int64) {
				defer wg.Done()
				if ref, err := clues.EnsureAudioClipAsset(ctx, archID, startMS, lgAudioDurMS); err == nil && ref.StorageKey != "" {
					rc := ref
					refs[slot] = &rc
				}
			}(k, d.ArchiveID, d.AudioStartMS)
		}
		wg.Wait()
	}

	for k, idx := range indices {
		d := &dossiers[idx]
		d.AudioLoaded = true
		cIdx := lgPendingAudioClueIndex(*d)
		if cIdx < 0 {
			continue
		}
		if refs[k] != nil {
			d.Clues[cIdx].Audio = refs[k]
			d.Clues[cIdx].Pending = false
		} else {
			// Audio unavailable: drop pending audio slot so the next clue (Duration & Outcome) surfaces cleanly.
			d.Clues = append(d.Clues[:cIdx], d.Clues[cIdx+1:]...)
			if d.UnlockedClues > len(d.Clues) {
				d.UnlockedClues = len(d.Clues)
			}
		}
	}
}

func (g *linkGridPlugin) ApplyAction(ctx context.Context, p ActionParams) (*ActionOutcome, error) {
	var state lgBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: unmarshal board: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	if p.Action.Kind != "guess" {
		return nil, fmt.Errorf("%w: unsupported linkgrid action %q", ErrInvalidAction, p.Action.Kind)
	}
	if len(p.Action.Pairs) == 0 {
		return nil, fmt.Errorf("%w: pairs mapping is required", ErrInvalidAction)
	}

	dossierByKey := make(map[string]*lgDossierItem, len(state.Dossiers))
	lockedTargets := make(map[string]string, len(state.Dossiers)) // targetKey -> dossierKey
	for i := range state.Dossiers {
		d := &state.Dossiers[i]
		dossierByKey[d.Key] = d
		if d.Locked {
			lockedTargets[d.LockedTo] = d.Key
		}
	}
	targetByKey := make(map[string]lgTargetItem, len(state.Targets))
	for _, t := range state.Targets {
		targetByKey[t.Key] = t
	}

	// Validate submitted keys exist and locked dossiers aren't remapped.
	for dk, tk := range p.Action.Pairs {
		d, ok := dossierByKey[dk]
		if !ok {
			return nil, fmt.Errorf("%w: unknown dossier key %q", ErrInvalidAction, dk)
		}
		if _, ok := targetByKey[tk]; !ok {
			return nil, fmt.Errorf("%w: unknown target key %q", ErrInvalidAction, tk)
		}
		if d.Locked && tk != d.LockedTo {
			return nil, fmt.Errorf("%w: dossier %q is already locked to %q", ErrInvalidAction, dk, d.LockedTo)
		}
	}

	// Validate every unlocked dossier is assigned a distinct unlocked target.
	usedTargets := make(map[string]struct{}, len(state.Dossiers))
	for tk := range lockedTargets {
		usedTargets[tk] = struct{}{}
	}
	for i := range state.Dossiers {
		d := &state.Dossiers[i]
		if d.Locked {
			continue
		}
		tk, ok := p.Action.Pairs[d.Key]
		if !ok || strings.TrimSpace(tk) == "" {
			return nil, fmt.Errorf("%w: missing assignment for unlocked dossier %q", ErrInvalidAction, d.Key)
		}
		if _, dup := usedTargets[tk]; dup {
			return nil, fmt.Errorf("%w: target %q is already assigned or locked", ErrInvalidAction, tk)
		}
		usedTargets[tk] = struct{}{}
	}

	// Grade attempt.
	state.Attempt++
	attemptRow := make([]string, len(state.Dossiers))
	newlyLocked := 0
	lockedCount := 0

	for i := range state.Dossiers {
		d := &state.Dossiers[i]
		if d.Locked {
			attemptRow[i] = "locked"
			lockedCount++
			continue
		}
		tk := p.Action.Pairs[d.Key]
		target := targetByKey[tk]
		isMatch := tk == d.CorrectTargetKey ||
			(d.YouTubeID != "" && target.YouTubeID == d.YouTubeID)
		if isMatch {
			d.Locked = true
			d.LockedTo = tk
			d.LastResult = "locked"
			attemptRow[i] = "locked"
			newlyLocked++
			lockedCount++
		} else {
			d.LastResult = "wrong"
			attemptRow[i] = "wrong"
		}
	}
	state.History = append(state.History, attemptRow)

	var scoreDelta int
	var notice string
	switch {
	case lockedCount == len(state.Dossiers):
		score := max(400, lgMaxScore-(state.Attempt-1)*lgWinPenaltyPerTry)
		state.Status = db.LinkleStatusWon
		state.Score = score
		scoreDelta = score
		notice = fmt.Sprintf("All %d links wired on try %d/%d! +%d pts", len(state.Dossiers), state.Attempt, lgMaxAttempts, score)

	case state.Attempt >= lgMaxAttempts:
		score := lockedCount * lgLossPtsPerLock
		state.Status = db.LinkleStatusLost
		state.Score = score
		scoreDelta = score
		notice = fmt.Sprintf("Out of tries — %d/%d pairs locked (%d pts).", lockedCount, len(state.Dossiers), score)

	default:
		// Escalate clues for all remaining unlocked dossiers, lazily resolving audio
		// only for still-unlocked dossiers whose audio clue tier (Try 3) just unlocked.
		var needAudio []int
		for i := range state.Dossiers {
			d := &state.Dossiers[i]
			if !d.Locked && d.UnlockedClues < len(d.Clues) {
				d.UnlockedClues++
				if cIdx := lgPendingAudioClueIndex(*d); cIdx >= 0 && cIdx < d.UnlockedClues {
					needAudio = append(needAudio, i)
				}
			}
		}
		if len(needAudio) > 0 {
			lgResolveDossierAudios(ctx, p.Clues, state.Dossiers, needAudio)
		}
		if newlyLocked > 0 {
			notice = fmt.Sprintf("Locked %d new pair(s) (%d/%d total) — deeper clues unlocked for remaining dossiers.", newlyLocked, lockedCount, len(state.Dossiers))
		} else {
			notice = fmt.Sprintf("0 new locks (%d/%d total) — deeper clues unlocked for remaining dossiers.", lockedCount, len(state.Dossiers))
		}
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: marshal board: %w", err)
	}
	return &ActionOutcome{
		NextBoard:  raw,
		Status:     state.Status,
		Score:      state.Score,
		MaxScore:   lgMaxScore,
		ScoreDelta: scoreDelta,
		RoundIndex: 0,
		Notice:     notice,
	}, nil
}

func (g *linkGridPlugin) RenderPublicView(p ViewParams) (*PublicBoardView, error) {
	if p.Session == nil {
		return nil, fmt.Errorf("linkle/linkgrid: session is required")
	}
	var state lgBoardState
	if err := json.Unmarshal(p.Session.BoardState, &state); err != nil {
		return nil, fmt.Errorf("linkle/linkgrid: unmarshal board: %w", err)
	}

	spec := g.Spec()
	status := state.Status
	if status == "" {
		status = p.Session.Status
	}
	revealed := status != db.LinkleStatusActive

	lockedTargetToDossier := make(map[string]string, len(state.Dossiers))
	trueTargetToDossier := make(map[string]string, len(state.Dossiers))
	dossiers := make([]WireDossier, 0, len(state.Dossiers))

	for _, d := range state.Dossiers {
		if d.Locked {
			lockedTargetToDossier[d.LockedTo] = d.Key
		}
		trueTargetToDossier[d.CorrectTargetKey] = d.Key

		clues := make([]PublicClue, 0, len(d.Clues))
		for i, c := range d.Clues {
			unlocked := i < d.UnlockedClues || d.Locked || revealed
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
				ID:       c.ID,
				Kind:     c.Kind,
				Label:    c.Label,
				Locked:   false,
				MetaLine: c.MetaLine,
				Emotes:   c.Emotes,
				Chat:     c.Chat,
			}
			if c.Audio != nil && c.Audio.StorageKey != "" {
				pc.AudioURL = lgSignAsset(p.Signer, c.Audio)
			}
			clues = append(clues, pc)
		}

		wd := WireDossier{
			Key:        d.Key,
			Badge:      d.Badge,
			Locked:     d.Locked,
			Clues:      clues,
			LastResult: d.LastResult,
		}
		if d.Locked {
			wd.LockedTo = d.LockedTo
		} else if revealed {
			wd.LockedTo = d.CorrectTargetKey
		}
		dossiers = append(dossiers, wd)
	}

	targetByKey := make(map[string]lgTargetItem, len(state.Targets))
	targets := make([]PublicOptionCard, 0, len(state.Targets))
	for _, t := range state.Targets {
		targetByKey[t.Key] = t
		card := PublicOptionCard{
			Key:          t.Key,
			Label:        t.Label,
			Title:        t.Title,
			Channel:      t.Channel,
			ThumbURL:     lgSignAsset(p.Signer, t.Thumb),
			DurationText: t.DurationText,
		}
		if dk, isLocked := lockedTargetToDossier[t.Key]; isLocked {
			card.Feedback = "locked"
			card.AssignedTo = dk
			card.WatchURL = WatchLinkURL(t.ArchiveID, t.LinkID)
		} else if revealed {
			card.WatchURL = WatchLinkURL(t.ArchiveID, t.LinkID)
			if dk, isTrue := trueTargetToDossier[t.Key]; isTrue {
				card.AssignedTo = dk
			}
		}
		targets = append(targets, card)
	}

	var reveal *RevealSummary
	if revealed {
		shareText, shareOneLine := lgBuildShareText(p.Session.Mode, status, state.Attempt, state.Score, state.History)
		facts := make([]string, 0, len(state.Dossiers))
		for _, d := range state.Dossiers {
			if t, ok := targetByKey[d.CorrectTargetKey]; ok {
				mark := "🟩"
				if !d.Locked {
					mark = "🟥"
				}
				facts = append(facts, fmt.Sprintf("%s %s → #%s %s", mark, d.Badge, t.Label, t.Title))
			}
		}
		headline := fmt.Sprintf("Grid Complete in %d/%d Tries!", state.Attempt, lgMaxAttempts)
		if status == db.LinkleStatusLost {
			headline = "Grid Revealed"
		}
		var watchURL string
		if len(state.Dossiers) > 0 {
			watchURL = WatchLinkURL(state.Dossiers[0].ArchiveID, state.Dossiers[0].LinkID)
		}
		reveal = &RevealSummary{
			Headline:     headline,
			Subline:      fmt.Sprintf("Score: %d/%d", state.Score, lgMaxScore),
			Score:        state.Score,
			MaxScore:     lgMaxScore,
			WatchURL:     watchURL,
			WatchLabel:   "Watch first link in VOD",
			ShareText:    shareText,
			ShareOneLine: shareOneLine,
			Facts:        facts,
		}
	}

	return &PublicBoardView{
		SessionID:   p.Session.ID,
		GameID:      spec.ID,
		GameName:    spec.Name,
		BoardType:   spec.BoardType,
		Mode:        p.Session.Mode,
		Status:      status,
		FilterDSL:   p.Session.FilterDSL,
		RoundIndex:  0,
		RoundCount:  1,
		Attempt:     state.Attempt,
		MaxAttempts: lgMaxAttempts,
		Score:       state.Score,
		MaxScore:    lgMaxScore,
		Version:     p.Session.Version,
		PromptTitle: "Wire the 4 chat reactions to their matching links",
		PromptSub:   "Match all 4 dossiers to 4 of the 6 candidate links. Correct pairs lock green permanently.",
		Wire: &WireView{
			Dossiers:    dossiers,
			Targets:     targets,
			IsAudioMode: false,
		},
		RoundRevealed: revealed,
		Reveal:        reveal,
	}, nil
}

func lgBuildShareText(mode, status string, attempt, score int, history [][]string) (string, string) {
	modeLabel := "Practice"
	if mode == db.LinkleModeDaily {
		modeLabel = "Daily"
	} else if mode == db.LinkleModeCustom {
		modeLabel = "Custom"
	}
	tryStr := fmt.Sprintf("%d/%d", attempt, lgMaxAttempts)
	if status == db.LinkleStatusLost {
		tryStr = fmt.Sprintf("X/%d", lgMaxAttempts)
	}
	lines := make([]string, 0, len(history)+1)
	lines = append(lines, fmt.Sprintf("Link Grid (%s) %s — %d/%d", modeLabel, tryStr, score, lgMaxScore))
	var lastRow string
	for _, row := range history {
		var sb strings.Builder
		for _, cell := range row {
			if cell == "locked" {
				sb.WriteString("🟩")
			} else {
				sb.WriteString("🟥")
			}
		}
		lastRow = sb.String()
		lines = append(lines, lastRow)
	}
	return strings.Join(lines, "\n"), fmt.Sprintf("Link Grid %s %s (%d pts) %s", modeLabel, tryStr, score, lastRow)
}

func lgSignAsset(signer AssetSigner, ref *ClueAssetRef) string {
	if signer == nil || ref == nil || ref.StorageKey == "" {
		return ""
	}
	return signer(ref.StorageKey, ref.ContentType)
}
