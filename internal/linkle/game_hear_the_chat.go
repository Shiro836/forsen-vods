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
	htcDossierCount     = 4
	htcTargetCount      = 6
	htcMaxAttempts      = 4
	htcMaxScore         = 1000
	htcMaxCosine        = 0.58
	htcEmoteSampleLimit = 150
	htcShortAudioMS     = 4500
	htcLongAudioMS      = 7500
	htcChatWindowMS     = 12000
	htcTry1ChatLines    = 2
	htcTry2ChatLines    = 3
	htcMaxChatLines     = 4
	htcTargetEmoteN     = 4
)

type hearTheChatPlugin struct{}

// NewHearTheChat returns the Hear the Chat game plugin.
func NewHearTheChat() GamePlugin {
	return hearTheChatPlugin{}
}

func (hearTheChatPlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameHearTheChat,
		Name:          "Hear the Chat",
		Tagline:       "Wire 4 unmuted VOD reaction audio clips to 6 chat reaction dossiers in 4 tries. Pure sound-to-baj translation.",
		Entity:        "link",
		BoardType:     BoardTypeWire,
		BaseFilterDSL: `ready && kind == "youtube" && available && has_chat && has_signals && !muted && peak_clean_msgs >= 6 && watched_ms >= 20s`,
		DefaultFilter: `unique_chatters >= 30 && distinctive_emotes >= 3`,
		SupportsAudio: true,
		SupportsDaily: true,
	}
}

type htcDossierState struct {
	Key            string        `json:"key"`        // "d_0".."d_3"
	Badge          string        `json:"badge"`      // "A".."D"
	TargetKey      string        `json:"target_key"` // true "t_0".."t_5"
	ArchiveID      uuid.UUID     `json:"archive_id,omitempty"`
	Audio45        *ClueAssetRef `json:"audio_45,omitempty"`
	Audio75        *ClueAssetRef `json:"audio_75,omitempty"`
	Audio75StartMS int64         `json:"audio_75_start_ms,omitempty"`
	Audio75DurMS   int64         `json:"audio_75_dur_ms,omitempty"`
	Locked         bool          `json:"locked"`
	LockedTo       string        `json:"locked_to,omitempty"`
	LastResult     string        `json:"last_result,omitempty"`
}

type htcTargetState struct {
	Key          string         `json:"key"`   // "t_0".."t_5"
	Label        string         `json:"label"` // "1".."6"
	LinkID       uuid.UUID      `json:"link_id"`
	ArchiveID    uuid.UUID      `json:"archive_id"`
	Title        string         `json:"title"`
	ChannelName  string         `json:"channel_name"`
	ThumbnailKey string         `json:"thumbnail_key,omitempty"`
	Emotes       []EmoteBarItem `json:"emotes,omitempty"`
	Chat         []ChatBurstMsg `json:"chat,omitempty"`
	ThumbAsset   *ClueAssetRef  `json:"thumb_asset,omitempty"`
	LockedBy     string         `json:"locked_by,omitempty"`
}

type htcBoardState struct {
	Dossiers    []htcDossierState `json:"dossiers"`
	Targets     []htcTargetState  `json:"targets"`
	ClueTier    int               `json:"clue_tier"` // 1..4
	Attempt     int               `json:"attempt"`
	MaxAttempts int               `json:"max_attempts"`
	History     [][]string        `json:"history"` // per-attempt results ("locked"|"wrong") in dossier order
	Status      string            `json:"status"`
	Score       int               `json:"score"`
	MaxScore    int               `json:"max_score"`
}

func (p hearTheChatPlugin) BuildBoard(ctx context.Context, bp BuildParams) (*BuildResult, error) {
	if bp.Pool == nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: nil pool provider")
	}
	rng := bp.RNG
	if rng == nil {
		rng = SeededRNG(bp.SeedKey)
	}

	spec := p.Spec()
	pool, err := bp.Pool.ListLinks(ctx, spec.BaseFilterDSL, bp.FilterDSL)
	if err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: list links: %w", err)
	}
	deduped := DedupeLinksByYT(pool, rng)
	if len(deduped) < htcTargetCount {
		return nil, fmt.Errorf("%w: only %d unique links (need %d)", ErrPoolTooNarrow, len(deduped), htcTargetCount)
	}

	candPool := htcSamplePool(deduped, htcEmoteSampleLimit, rng)
	candIDs := make([]uuid.UUID, len(candPool))
	for i, it := range candPool {
		candIDs[i] = it.ID
	}
	emotesByLink, err := bp.Pool.ListLinkEmotes(ctx, candIDs, 6)
	if err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: list link emotes: %w", err)
	}

	picked := SelectMutuallyDistinctive(candPool, emotesByLink, htcTargetCount, htcMaxCosine, rng)
	if len(picked) < htcTargetCount {
		return nil, fmt.Errorf("%w: only %d distinctive links (need %d)", ErrPoolTooNarrow, len(picked), htcTargetCount)
	}

	pickedIDs := make([]uuid.UUID, len(picked))
	for i, it := range picked {
		pickedIDs[i] = it.ID
	}
	hydrated, err := bp.Pool.GetLinks(ctx, pickedIDs)
	if err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: hydrate links: %w", err)
	}
	byID := make(map[uuid.UUID]db.LinkCandidate, len(hydrated))
	for _, c := range hydrated {
		byID[c.ID] = c
	}

	ordered := make([]db.LinkCandidate, 0, htcTargetCount)
	for _, id := range pickedIDs {
		c, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("%w: missing hydrated link %s", ErrPoolTooNarrow, id)
		}
		ordered = append(ordered, c)
	}

	// Shuffle all 6 into opaque chat targets t_0..t_5 so position never leaks which 4 have audio clips.
	targetOrder := []int{0, 1, 2, 3, 4, 5}
	rng.Shuffle(len(targetOrder), func(i, j int) { targetOrder[i], targetOrder[j] = targetOrder[j], targetOrder[i] })

	// Concurrently load Turn-1 assets: 6 chat bursts + 4x 4.5s reaction audio clips.
	// Try-3 assets (4x 7.5s extended audio + 6 cropped thumbnails) are deferred:
	// 7.5s clips are pre-warmed via WarmTargets and resolved lazily on Try 3 in ApplyAction.
	targetChats := make([][]ChatBurstMsg, htcTargetCount)
	dossierAudio45 := make([]*ClueAssetRef, htcDossierCount)

	if bp.Clues != nil {
		var wg sync.WaitGroup
		for tIdx, origIdx := range targetOrder {
			c := ordered[origIdx]
			wg.Add(1)
			go func(idx int, cand db.LinkCandidate) {
				defer wg.Done()
				centerMS := htcPeakCenterMS(cand)
				if msgs, err := bp.Clues.LoadCleanChatBurst(ctx, cand.ArchiveID, centerMS, htcChatWindowMS, cand.Title, cand.ChannelName); err == nil && len(msgs) > 0 {
					targetChats[idx] = htcSelectRichChatLines(msgs, htcMaxChatLines)
				}
			}(tIdx, c)
		}
		for i := 0; i < htcDossierCount; i++ {
			c := ordered[i]
			s45, d45 := htcAudioWindow(c, 6500, htcShortAudioMS)
			if d45 <= 0 {
				continue
			}
			wg.Add(1)
			go func(idx int, archiveID uuid.UUID, startMS, durMS int64) {
				defer wg.Done()
				if ref, err := bp.Clues.EnsureAudioClipAsset(ctx, archiveID, startMS, durMS); err == nil && ref.StorageKey != "" {
					r := ref
					dossierAudio45[idx] = &r
				}
			}(i, c.ArchiveID, s45, d45)
		}
		wg.Wait()
	}

	targets := make([]htcTargetState, htcTargetCount)
	targetKeyByLinkID := make(map[uuid.UUID]string, htcTargetCount)

	for tIdx, origIdx := range targetOrder {
		c := ordered[origIdx]
		tKey := fmt.Sprintf("t_%d", tIdx)
		targetKeyByLinkID[c.ID] = tKey

		emoteStats := c.TopEmotes
		if len(emoteStats) == 0 {
			emoteStats = emotesByLink[c.ID]
		}
		emotes := EmoteStatsToBars(emoteStats, htcTargetEmoteN)

		targets[tIdx] = htcTargetState{
			Key:          tKey,
			Label:        fmt.Sprintf("%d", tIdx+1),
			LinkID:       c.ID,
			ArchiveID:    c.ArchiveID,
			Title:        c.Title,
			ChannelName:  c.ChannelName,
			ThumbnailKey: c.ThumbnailKey,
			Emotes:       emotes,
			Chat:         targetChats[tIdx],
		}
	}

	// First 4 ordered links become the 4 audio dossiers d_0..d_3 (badges A..D).
	badges := []string{"A", "B", "C", "D"}
	dossiers := make([]htcDossierState, htcDossierCount)
	warmTargets := make([]WarmTarget, 0, htcDossierCount)
	for i := 0; i < htcDossierCount; i++ {
		c := ordered[i]
		s75, d75 := htcAudioWindow(c, 7500, htcLongAudioMS)
		if d75 > 0 {
			linkID := c.ID
			warmTargets = append(warmTargets, WarmTarget{
				ArchiveID:  c.ArchiveID,
				EntityKind: "link",
				LinkID:     &linkID,
				AudioStart: s75,
				AudioDurMS: d75,
			})
		}
		dossiers[i] = htcDossierState{
			Key:            fmt.Sprintf("d_%d", i),
			Badge:          badges[i],
			TargetKey:      targetKeyByLinkID[c.ID],
			ArchiveID:      c.ArchiveID,
			Audio45:        dossierAudio45[i],
			Audio75StartMS: s75,
			Audio75DurMS:   d75,
		}
	}

	state := htcBoardState{
		Dossiers:    dossiers,
		Targets:     targets,
		ClueTier:    1,
		Attempt:     0,
		MaxAttempts: htcMaxAttempts,
		History:     [][]string{},
		Status:      db.LinkleStatusActive,
		Score:       0,
		MaxScore:    htcMaxScore,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: marshal initial board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   1,
		MaxScore:     htcMaxScore,
		WarmTargets:  warmTargets,
	}, nil
}

func (hearTheChatPlugin) ApplyAction(ctx context.Context, p ActionParams) (*ActionOutcome, error) {
	var state htcBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: decode board state: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	if p.Action.Kind != "guess" {
		return nil, fmt.Errorf("%w: unsupported action kind %q", ErrInvalidAction, p.Action.Kind)
	}
	if len(p.Action.Pairs) == 0 {
		return nil, fmt.Errorf("%w: pairs mapping is required", ErrInvalidAction)
	}

	dossierIdx := make(map[string]int, len(state.Dossiers))
	for i, d := range state.Dossiers {
		dossierIdx[d.Key] = i
	}
	targetIdx := make(map[string]int, len(state.Targets))
	for i, t := range state.Targets {
		targetIdx[t.Key] = i
	}

	// Reject unknown dossier keys in submission.
	for dk := range p.Action.Pairs {
		if _, ok := dossierIdx[dk]; !ok {
			return nil, fmt.Errorf("%w: unknown dossier key %q", ErrInvalidAction, dk)
		}
	}

	// Validate each dossier assignment: locked dossiers cannot be reassigned;
	// every unlocked dossier must wire to a distinct unlocked chat target.
	usedTargets := make(map[string]struct{}, htcDossierCount)
	for _, d := range state.Dossiers {
		if d.Locked {
			if submitted, ok := p.Action.Pairs[d.Key]; ok && strings.TrimSpace(submitted) != d.LockedTo {
				return nil, fmt.Errorf("%w: dossier %s is already locked to %s", ErrInvalidAction, d.Key, d.LockedTo)
			}
			usedTargets[d.LockedTo] = struct{}{}
			continue
		}
		rawTarget, ok := p.Action.Pairs[d.Key]
		tk := strings.TrimSpace(rawTarget)
		if !ok || tk == "" {
			return nil, fmt.Errorf("%w: missing target for unlocked dossier %s", ErrInvalidAction, d.Key)
		}
		ti, validTarget := targetIdx[tk]
		if !validTarget {
			return nil, fmt.Errorf("%w: unknown target key %q", ErrInvalidAction, tk)
		}
		if state.Targets[ti].LockedBy != "" {
			return nil, fmt.Errorf("%w: target %s is already locked", ErrInvalidAction, tk)
		}
		if _, dup := usedTargets[tk]; dup {
			return nil, fmt.Errorf("%w: duplicate target %s in guess", ErrInvalidAction, tk)
		}
		usedTargets[tk] = struct{}{}
	}

	state.Attempt++
	rowResults := make([]string, len(state.Dossiers))
	lockedCount := 0
	newlyLocked := 0

	for i := range state.Dossiers {
		d := &state.Dossiers[i]
		if d.Locked {
			rowResults[i] = "locked"
			lockedCount++
			continue
		}
		tk := strings.TrimSpace(p.Action.Pairs[d.Key])
		if tk == d.TargetKey {
			d.Locked = true
			d.LockedTo = tk
			d.LastResult = "locked"
			state.Targets[targetIdx[tk]].LockedBy = d.Key
			rowResults[i] = "locked"
			lockedCount++
			newlyLocked++
		} else {
			d.LastResult = "wrong"
			rowResults[i] = "wrong"
		}
	}
	state.History = append(state.History, rowResults)

	prevScore := state.Score
	maxAttempts := state.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = htcMaxAttempts
	}

	var notice string
	if lockedCount == len(state.Dossiers) {
		state.Status = db.LinkleStatusWon
		state.Score = htcMaxScore - (state.Attempt-1)*200
		if state.Score < 400 {
			state.Score = 400
		}
		notice = fmt.Sprintf("All 4 audio clips wired on try %d/%d!", state.Attempt, maxAttempts)
	} else if state.Attempt >= maxAttempts {
		state.Status = db.LinkleStatusLost
		state.Score = lockedCount * 150
		notice = fmt.Sprintf("Out of tries — wired %d/%d clips.", lockedCount, len(state.Dossiers))
	} else {
		// Advance clue tier after each miss.
		if state.ClueTier < state.Attempt+1 {
			state.ClueTier = state.Attempt + 1
		}
		if state.ClueTier >= 3 && p.Clues != nil {
			htcResolveTier3Assets(ctx, p.Clues, &state)
		}
		switch state.ClueTier {
		case 2:
			notice = fmt.Sprintf("Locked %d/4 (+%d). Unlocked +1 chat line per dossier!", lockedCount, newlyLocked)
		case 3:
			notice = fmt.Sprintf("Locked %d/4 (+%d). Unlocked 7.5s audio & cropped thumbnails!", lockedCount, newlyLocked)
		default:
			notice = fmt.Sprintf("Locked %d/4 (+%d). Final try!", lockedCount, newlyLocked)
		}
	}

	nextRaw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: marshal board state: %w", err)
	}
	return &ActionOutcome{
		NextBoard:  nextRaw,
		Status:     state.Status,
		Score:      state.Score,
		MaxScore:   state.MaxScore,
		ScoreDelta: state.Score - prevScore,
		RoundIndex: 0,
		Notice:     notice,
	}, nil
}

func (p hearTheChatPlugin) RenderPublicView(vp ViewParams) (*PublicBoardView, error) {
	if vp.Session == nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: nil session")
	}
	var state htcBoardState
	if err := json.Unmarshal(vp.Session.BoardState, &state); err != nil {
		return nil, fmt.Errorf("linkle/hear_the_chat: decode board state: %w", err)
	}

	spec := p.Spec()
	status := state.Status
	if status == "" {
		status = vp.Session.Status
	}
	isFinished := status != db.LinkleStatusActive
	clueTier := state.ClueTier
	if clueTier <= 0 {
		clueTier = 1
	}

	// Project 4 audio dossiers (never leaking 7.5s clip URL before Tier 3 or TargetKey while unlocked).
	dossiers := make([]WireDossier, 0, len(state.Dossiers))
	for _, d := range state.Dossiers {
		clues := make([]PublicClue, 0, 2)
		clues = append(clues, PublicClue{
			ID:       d.Key + "_audio_45",
			Kind:     ClueKindAudioSlice,
			Label:    "4.5s reaction audio",
			Locked:   false,
			AudioURL: htcSignAsset(vp.Signer, d.Audio45),
		})
		if clueTier >= 3 || isFinished {
			clues = append(clues, PublicClue{
				ID:       d.Key + "_audio_75",
				Kind:     ClueKindAudioSlice,
				Label:    "7.5s extended audio",
				Locked:   false,
				AudioURL: htcSignAsset(vp.Signer, d.Audio75),
			})
		} else {
			clues = append(clues, PublicClue{
				ID:     d.Key + "_audio_75",
				Kind:   ClueKindAudioSlice,
				Label:  "7.5s extended audio (Try 3)",
				Locked: true,
			})
		}

		dossiers = append(dossiers, WireDossier{
			Key:        d.Key,
			Badge:      d.Badge,
			Locked:     d.Locked,
			LockedTo:   d.LockedTo,
			Clues:      clues,
			LastResult: d.LastResult,
		})
	}

	// Project 6 chat targets with strict clue-tier & lock-in zero-leak rules.
	visibleChatLimit := htcChatLinesForTier(clueTier, isFinished)

	chatTargets := make([]WireChatTarget, 0, len(state.Targets))
	targetByKey := make(map[string]htcTargetState, len(state.Targets))
	for _, t := range state.Targets {
		targetByKey[t.Key] = t

		emotes := make([]EmoteBarItem, len(t.Emotes))
		copy(emotes, t.Emotes)

		chatLen := len(t.Chat)
		if chatLen > visibleChatLimit {
			chatLen = visibleChatLimit
		}
		chat := make([]ChatBurstMsg, chatLen)
		copy(chat, t.Chat[:chatLen])

		wt := WireChatTarget{
			Key:      t.Key,
			Label:    t.Label,
			Emotes:   emotes,
			Chat:     chat,
			LockedBy: t.LockedBy,
		}
		if clueTier >= 3 || isFinished {
			wt.ThumbURL = htcSignAsset(vp.Signer, t.ThumbAsset)
		}
		// Only reveal Title & WatchURL once permanently locked or game over.
		if t.LockedBy != "" || isFinished {
			wt.Title = t.Title
			wt.WatchURL = WatchLinkURL(t.ArchiveID, t.LinkID)
		}
		chatTargets = append(chatTargets, wt)
	}

	maxAttempts := state.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = htcMaxAttempts
	}

	view := &PublicBoardView{
		SessionID:   vp.Session.ID,
		GameID:      spec.ID,
		GameName:    spec.Name,
		BoardType:   spec.BoardType,
		Mode:        vp.Session.Mode,
		Status:      status,
		FilterDSL:   vp.Session.FilterDSL,
		RoundIndex:  vp.Session.RoundIndex,
		RoundCount:  max(1, vp.Session.RoundCount),
		Attempt:     state.Attempt,
		MaxAttempts: maxAttempts,
		Score:       state.Score,
		MaxScore:    state.MaxScore,
		Version:     vp.Session.Version,
		PromptTitle: "Wire Audio Clips to Chat Reactions",
		PromptSub:   "Match 4 unmuted VOD reaction clips to 6 chat dossiers. Correct wires lock green.",
		Wire: &WireView{
			Dossiers:    dossiers,
			ChatTargets: chatTargets,
			IsAudioMode: true,
		},
	}

	if isFinished {
		facts := make([]string, 0, len(state.Dossiers))
		var firstWatchURL string
		for i, d := range state.Dossiers {
			t, ok := targetByKey[d.TargetKey]
			if !ok {
				continue
			}
			if i == 0 {
				firstWatchURL = WatchLinkURL(t.ArchiveID, t.LinkID)
			}
			facts = append(facts, fmt.Sprintf("Clip %s -> Chat #%s: %s (%s)", d.Badge, t.Label, t.Title, t.ChannelName))
		}
		headline := fmt.Sprintf("All 4 wired in %d/%d!", state.Attempt, maxAttempts)
		if status != db.LinkleStatusWon {
			locked := 0
			for _, d := range state.Dossiers {
				if d.Locked {
					locked++
				}
			}
			headline = fmt.Sprintf("Wired %d/4 audio clips", locked)
		}
		shareText, shareOneLine := htcFormatShare(state.History, status == db.LinkleStatusWon, state.Score, state.MaxScore, maxAttempts)
		view.Reveal = &RevealSummary{
			Headline:     headline,
			Subline:      "All audio-to-chat pairings revealed",
			Score:        state.Score,
			MaxScore:     state.MaxScore,
			WatchURL:     firstWatchURL,
			WatchLabel:   "Watch Clip A in VOD",
			ShareText:    shareText,
			ShareOneLine: shareOneLine,
			Facts:        facts,
			RevealedAt:   vp.Session.CompletedAt,
		}
	}

	return view, nil
}

func htcChatLinesForTier(clueTier int, isFinished bool) int {
	if clueTier >= 2 || isFinished {
		return htcTry2ChatLines
	}
	return htcTry1ChatLines
}

// htcIsRichChatLine returns true for readable chat messages (multi-token or multi-word
// plain text) rather than bare single-emote or single-word spam lines.
func htcIsRichChatLine(m ChatBurstMsg) bool {
	if len(m.Tokens) >= 2 {
		return true
	}
	if len(m.Tokens) == 1 {
		tok := m.Tokens[0]
		if tok.Emote == "" && !tok.Masked && len(strings.Fields(tok.Text)) >= 2 {
			return true
		}
	}
	return false
}

// htcSelectRichChatLines captures up to limit chat lines, placing rich multi-token /
// non-single-emote messages ahead of bare single-emote lines while preserving order.
func htcSelectRichChatLines(msgs []ChatBurstMsg, limit int) []ChatBurstMsg {
	if len(msgs) == 0 || limit <= 0 {
		return nil
	}
	rich := make([]ChatBurstMsg, 0, len(msgs))
	rest := make([]ChatBurstMsg, 0, len(msgs))
	for _, m := range msgs {
		if htcIsRichChatLine(m) {
			rich = append(rich, m)
		} else {
			rest = append(rest, m)
		}
	}
	out := make([]ChatBurstMsg, 0, min(limit, len(msgs)))
	for _, m := range rich {
		if len(out) >= limit {
			break
		}
		out = append(out, m)
	}
	for _, m := range rest {
		if len(out) >= limit {
			break
		}
		out = append(out, m)
	}
	return out
}

func htcSamplePool(deduped []db.LinkPoolItem, limit int, rng *rand.Rand) []db.LinkPoolItem {
	if len(deduped) <= limit {
		return append([]db.LinkPoolItem(nil), deduped...)
	}
	cp := append([]db.LinkPoolItem(nil), deduped...)
	rng.Shuffle(len(cp), func(i, j int) { cp[i], cp[j] = cp[j], cp[i] })
	return cp[:limit]
}

func htcResolveTier3Assets(ctx context.Context, clues ClueProvider, state *htcBoardState) {
	audio75 := make([]*ClueAssetRef, len(state.Dossiers))
	thumbs := make([]*ClueAssetRef, len(state.Targets))

	var wg sync.WaitGroup
	for i, d := range state.Dossiers {
		if d.Audio75 != nil || d.Audio75DurMS <= 0 || d.ArchiveID == uuid.Nil {
			continue
		}
		wg.Add(1)
		go func(idx int, archiveID uuid.UUID, startMS, durMS int64) {
			defer wg.Done()
			if ref, err := clues.EnsureAudioClipAsset(ctx, archiveID, startMS, durMS); err == nil && ref.StorageKey != "" {
				r := ref
				audio75[idx] = &r
			}
		}(i, d.ArchiveID, d.Audio75StartMS, d.Audio75DurMS)
	}
	for i, t := range state.Targets {
		if t.ThumbAsset != nil || t.ThumbnailKey == "" {
			continue
		}
		wg.Add(1)
		go func(idx int, thumbKey string) {
			defer wg.Done()
			if ref, err := clues.EnsureThumbAsset(ctx, thumbKey, true); err == nil && ref.StorageKey != "" {
				r := ref
				thumbs[idx] = &r
			}
		}(i, t.ThumbnailKey)
	}
	wg.Wait()

	for i, ref := range audio75 {
		if ref != nil {
			state.Dossiers[i].Audio75 = ref
		}
	}
	for i, ref := range thumbs {
		if ref != nil {
			state.Targets[i].ThumbAsset = ref
		}
	}
}

func htcPeakCenterMS(c db.LinkCandidate) int64 {
	if c.HasSignals && c.Peak5sOffsetMS >= c.StartMS && c.Peak5sOffsetMS <= c.EndMS {
		return c.Peak5sOffsetMS
	}
	if c.EndMS > c.StartMS {
		return c.StartMS + (c.EndMS-c.StartMS)/2
	}
	if c.StartMS < 0 {
		return 0
	}
	return c.StartMS
}

func htcAudioWindow(c db.LinkCandidate, leadMS, durMS int64) (int64, int64) {
	start := c.StartMS
	end := c.EndMS
	if end <= start {
		if start < 0 {
			start = 0
		}
		return start, durMS
	}
	avail := end - start
	if durMS > avail {
		durMS = avail
	}
	pref := start + (avail-durMS)/2
	if c.HasSignals && c.Peak5sOffsetMS >= start && c.Peak5sOffsetMS <= end {
		pref = c.Peak5sOffsetMS - leadMS
	}
	if pref < start {
		pref = start
	}
	if pref+durMS > end {
		pref = end - durMS
	}
	if pref < start {
		pref = start
	}
	return pref, durMS
}

func htcSignAsset(signer AssetSigner, ref *ClueAssetRef) string {
	if signer == nil || ref == nil || ref.StorageKey == "" {
		return ""
	}
	return signer(ref.StorageKey, ref.ContentType)
}

func htcFormatShare(history [][]string, won bool, score, maxScore, maxAttempts int) (string, string) {
	lines := make([]string, 0, len(history))
	for _, row := range history {
		var sb strings.Builder
		for _, r := range row {
			if r == "locked" {
				sb.WriteString("🟩")
			} else {
				sb.WriteString("⬛")
			}
		}
		lines = append(lines, sb.String())
	}
	tries := fmt.Sprintf("X/%d", maxAttempts)
	if won {
		tries = fmt.Sprintf("%d/%d", len(history), maxAttempts)
	}
	header := fmt.Sprintf("BAJ VODS Hear the Chat %s — %d/%d", tries, score, maxScore)
	multi := header
	if len(lines) > 0 {
		multi += "\n" + strings.Join(lines, "\n")
	}
	oneLine := fmt.Sprintf("BAJ VODS Hear the Chat %s (%d/%d): %s", tries, score, maxScore, strings.Join(lines, " | "))
	return multi, oneLine
}
