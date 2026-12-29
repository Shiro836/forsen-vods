package linkle

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const (
	rankleItemCount   = 5
	rankleMaxAttempts = 4
	rankleMaxScore    = 1000
	rankleTargetRatio = 3.0
	rankleMinRatio    = 1.5
)

type ranklePlugin struct{}

// NewRankle returns the Views Rankle game plugin.
func NewRankle() GamePlugin {
	return ranklePlugin{}
}

func (ranklePlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameRankle,
		Name:          "Views Rankle",
		Tagline:       "Order 5 log-spaced links from highest to lowest YouTube views in 4 tries with Wordle positional lock-in.",
		Entity:        "link",
		BoardType:     BoardTypeOrder,
		BaseFilterDSL: `ready && kind == "youtube" && available && has_views && views > 0`,
		DefaultFilter: `views >= 5k`,
		SupportsAudio: false,
		SupportsDaily: true,
	}
}

type rankleItem struct {
	Key          string        `json:"key"`
	LinkID       uuid.UUID     `json:"link_id"`
	ArchiveID    uuid.UUID     `json:"archive_id"`
	Title        string        `json:"title"`
	ChannelName  string        `json:"channel_name"`
	DurationText string        `json:"duration_text"`
	ViewCount    int64         `json:"view_count"`
	TrueRank     int           `json:"true_rank"` // 0 = highest views (#1) .. 4 = lowest views (#5)
	ThumbAsset   *ClueAssetRef `json:"thumb_asset,omitempty"`
}

type rankleBoardState struct {
	Items        []rankleItem   `json:"items"`
	TrueOrder    []string       `json:"true_order"`
	CurrentOrder []string       `json:"current_order"`
	LockedKeys   map[int]string `json:"locked_keys"`
	History      []OrderRow     `json:"history"`
	Status       string         `json:"status"`
	Score        int            `json:"score"`
	MaxScore     int            `json:"max_score"`
	MaxAttempts  int            `json:"max_attempts"`
}

func (p ranklePlugin) BuildBoard(ctx context.Context, bp BuildParams) (*BuildResult, error) {
	if bp.Pool == nil {
		return nil, fmt.Errorf("linkle/rankle: nil pool provider")
	}
	rng := bp.RNG
	if rng == nil {
		rng = SeededRNG(bp.SeedKey)
	}

	spec := p.Spec()
	pool, err := bp.Pool.ListLinks(ctx, spec.BaseFilterDSL, bp.FilterDSL)
	if err != nil {
		return nil, fmt.Errorf("linkle/rankle: list links: %w", err)
	}
	picked, err := SelectStratifiedLog(pool, rankleItemCount, rankleTargetRatio, rankleMinRatio, rng)
	if err != nil {
		return nil, fmt.Errorf("linkle/rankle: select stratified links: %w", err)
	}

	ids := make([]uuid.UUID, len(picked))
	for i, it := range picked {
		ids[i] = it.ID
	}
	hydrated, err := bp.Pool.GetLinks(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("linkle/rankle: hydrate links: %w", err)
	}
	byID := make(map[uuid.UUID]db.LinkCandidate, len(hydrated))
	for _, c := range hydrated {
		if c.YTViewCount != nil && *c.YTViewCount > 0 {
			byID[c.ID] = c
		}
	}
	cands := make([]db.LinkCandidate, 0, rankleItemCount)
	for _, id := range ids {
		c, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("%w: hydrated link %s missing positive view count", ErrPoolTooNarrow, id)
		}
		cands = append(cands, c)
	}

	// Ground truth: Rank #1 (index 0, highest views) -> Rank #5 (index 4, lowest views).
	sort.Slice(cands, func(i, j int) bool {
		vi, vj := *cands[i].YTViewCount, *cands[j].YTViewCount
		if vi != vj {
			return vi > vj
		}
		return cands[i].ID.String() < cands[j].ID.String()
	})

	// Shuffle initial display order and guarantee it is not already 5/5 solved.
	perm := []int{0, 1, 2, 3, 4}
	rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
	if rankleIsIdentityPerm(perm) {
		perm[0], perm[len(perm)-1] = perm[len(perm)-1], perm[0]
	}

	thumbs := make([]*ClueAssetRef, rankleItemCount)
	if bp.Clues != nil {
		var wg sync.WaitGroup
		for displayPos, trueRank := range perm {
			thumbKey := cands[trueRank].ThumbnailKey
			if thumbKey == "" {
				continue
			}
			wg.Add(1)
			go func(pos int, key string) {
				defer wg.Done()
				if ref, err := bp.Clues.EnsureThumbAsset(ctx, key, false); err == nil && ref.StorageKey != "" {
					r := ref
					thumbs[pos] = &r
				}
			}(displayPos, thumbKey)
		}
		wg.Wait()
	}

	items := make([]rankleItem, rankleItemCount)
	trueOrder := make([]string, rankleItemCount)
	currentOrder := make([]string, rankleItemCount)

	for displayPos, trueRank := range perm {
		c := cands[trueRank]
		key := fmt.Sprintf("opt_%d", displayPos)
		durMS := c.YTDurationMS
		if durMS <= 0 {
			durMS = c.WatchedMS
		}
		items[displayPos] = rankleItem{
			Key:          key,
			LinkID:       c.ID,
			ArchiveID:    c.ArchiveID,
			Title:        c.Title,
			ChannelName:  c.ChannelName,
			DurationText: FormatDurationShort(durMS),
			ViewCount:    *c.YTViewCount,
			TrueRank:     trueRank,
			ThumbAsset:   thumbs[displayPos],
		}
		currentOrder[displayPos] = key
		trueOrder[trueRank] = key
	}

	state := rankleBoardState{
		Items:        items,
		TrueOrder:    trueOrder,
		CurrentOrder: currentOrder,
		LockedKeys:   map[int]string{},
		History:      []OrderRow{},
		Status:       db.LinkleStatusActive,
		Score:        0,
		MaxScore:     rankleMaxScore,
		MaxAttempts:  rankleMaxAttempts,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/rankle: marshal initial board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   1,
		MaxScore:     rankleMaxScore,
	}, nil
}

func (ranklePlugin) ApplyAction(_ context.Context, p ActionParams) (*ActionOutcome, error) {
	var state rankleBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/rankle: decode board state: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	if p.Action.Kind != "guess" {
		return nil, fmt.Errorf("%w: unsupported action kind %q", ErrInvalidAction, p.Action.Kind)
	}
	if len(p.Action.OrderKeys) != rankleItemCount {
		return nil, fmt.Errorf("%w: order must contain exactly %d keys", ErrInvalidAction, rankleItemCount)
	}

	itemByKey := make(map[string]rankleItem, len(state.Items))
	for _, it := range state.Items {
		itemByKey[it.Key] = it
	}
	if state.LockedKeys == nil {
		state.LockedKeys = map[int]string{}
	}

	seen := make(map[string]struct{}, rankleItemCount)
	orderKeys := make([]string, rankleItemCount)
	for i, rawKey := range p.Action.OrderKeys {
		k := strings.TrimSpace(rawKey)
		if _, ok := itemByKey[k]; !ok {
			return nil, fmt.Errorf("%w: unknown option key %q", ErrInvalidAction, k)
		}
		if _, dup := seen[k]; dup {
			return nil, fmt.Errorf("%w: duplicate option key %q", ErrInvalidAction, k)
		}
		if lockedKey, isLocked := state.LockedKeys[i]; isLocked && lockedKey != k {
			return nil, fmt.Errorf("%w: slot #%d is locked to %s", ErrInvalidAction, i+1, lockedKey)
		}
		seen[k] = struct{}{}
		orderKeys[i] = k
	}

	slots := make([]OrderSlotFeedback, rankleItemCount)
	exactCount := 0
	for i, k := range orderKeys {
		it := itemByKey[k]
		diff := rankleAbs(it.TrueRank - i)
		var fb string
		switch {
		case diff == 0:
			fb = "exact"
			exactCount++
			state.LockedKeys[i] = k
		case diff == 1:
			fb = "near"
		default:
			fb = "far"
		}
		slots[i] = OrderSlotFeedback{
			Key:   k,
			Title: it.Title,
			State: fb,
		}
	}

	state.History = append(state.History, OrderRow{Slots: slots})
	state.CurrentOrder = orderKeys

	prevScore := state.Score
	attempt := len(state.History)
	maxAttempts := state.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = rankleMaxAttempts
	}

	var notice string
	if exactCount == rankleItemCount {
		state.Status = db.LinkleStatusWon
		state.Score = rankleMaxScore - (attempt-1)*200
		if state.Score < 400 {
			state.Score = 400
		}
		notice = fmt.Sprintf("Perfect ranking on try %d/%d!", attempt, maxAttempts)
	} else if attempt >= maxAttempts {
		state.Status = db.LinkleStatusLost
		state.Score = len(state.LockedKeys) * 150
		notice = fmt.Sprintf("Out of tries — locked %d/%d slots.", len(state.LockedKeys), rankleItemCount)
	} else {
		notice = fmt.Sprintf("Try %d/%d: %d/5 locked in.", attempt, maxAttempts, len(state.LockedKeys))
	}

	nextRaw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/rankle: marshal board state: %w", err)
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

func (p ranklePlugin) RenderPublicView(vp ViewParams) (*PublicBoardView, error) {
	if vp.Session == nil {
		return nil, fmt.Errorf("linkle/rankle: nil session")
	}
	var state rankleBoardState
	if err := json.Unmarshal(vp.Session.BoardState, &state); err != nil {
		return nil, fmt.Errorf("linkle/rankle: decode board state: %w", err)
	}

	spec := p.Spec()
	status := state.Status
	if status == "" {
		status = vp.Session.Status
	}
	isFinished := status != db.LinkleStatusActive

	itemByKey := make(map[string]rankleItem, len(state.Items))
	for _, it := range state.Items {
		itemByKey[it.Key] = it
	}

	lastFeedbackByKey := make(map[string]string, rankleItemCount)
	if len(state.History) > 0 {
		for _, s := range state.History[len(state.History)-1].Slots {
			lastFeedbackByKey[s.Key] = s.State
		}
	}

	displayOrder := state.CurrentOrder
	if isFinished && len(state.TrueOrder) == rankleItemCount {
		displayOrder = state.TrueOrder
	}

	cards := make([]PublicOptionCard, 0, len(displayOrder))
	for i, k := range displayOrder {
		it, ok := itemByKey[k]
		if !ok {
			continue
		}
		card := PublicOptionCard{
			Key:          it.Key,
			Label:        fmt.Sprintf("#%d", i+1),
			Title:        it.Title,
			Channel:      it.ChannelName,
			ThumbURL:     rankleSignAsset(vp.Signer, it.ThumbAsset),
			DurationText: it.DurationText,
		}
		if lockedKey, ok := state.LockedKeys[i]; ok && lockedKey == it.Key {
			card.LockedSlot = i + 1
			card.Feedback = "exact"
		} else if fb, ok := lastFeedbackByKey[it.Key]; ok && !isFinished {
			card.Feedback = fb
		}
		if isFinished {
			card.ViewsText = FormatViewsShort(it.ViewCount)
			card.WatchURL = WatchLinkURL(it.ArchiveID, it.LinkID)
		}
		cards = append(cards, card)
	}

	lockedCopy := make(map[int]string, len(state.LockedKeys))
	for k, v := range state.LockedKeys {
		lockedCopy[k] = v
	}
	histCopy := make([]OrderRow, len(state.History))
	for i, r := range state.History {
		slotsCopy := make([]OrderSlotFeedback, len(r.Slots))
		copy(slotsCopy, r.Slots)
		histCopy[i] = OrderRow{Slots: slotsCopy}
	}

	maxAttempts := state.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = rankleMaxAttempts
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
		Attempt:     len(state.History),
		MaxAttempts: maxAttempts,
		Score:       state.Score,
		MaxScore:    state.MaxScore,
		Version:     vp.Session.Version,
		PromptTitle: "Rank by YouTube Views",
		PromptSub:   "Order from #1 Highest views to #5 Lowest views. Exact slots lock green.",
		Order: &OrderView{
			MetricLabel: "YouTube Views (Highest #1 -> Lowest #5)",
			Items:       cards,
			LockedKeys:  lockedCopy,
			History:     histCopy,
		},
	}

	if isFinished {
		facts := make([]string, 0, len(state.TrueOrder))
		var topWatchURL string
		for i, k := range state.TrueOrder {
			it, ok := itemByKey[k]
			if !ok {
				continue
			}
			if i == 0 {
				topWatchURL = WatchLinkURL(it.ArchiveID, it.LinkID)
			}
			facts = append(facts, fmt.Sprintf("#%d %s (%s) — %s views", i+1, it.Title, it.ChannelName, FormatViewsShort(it.ViewCount)))
		}
		headline := fmt.Sprintf("Ranked all 5 in %d/%d!", len(state.History), maxAttempts)
		if status != db.LinkleStatusWon {
			headline = fmt.Sprintf("Locked %d/5 slots", len(state.LockedKeys))
		}
		shareText, shareOneLine := rankleFormatShare(state.History, status == db.LinkleStatusWon, state.Score, state.MaxScore, maxAttempts)
		view.Reveal = &RevealSummary{
			Headline:     headline,
			Subline:      "True YouTube view counts revealed",
			Score:        state.Score,
			MaxScore:     state.MaxScore,
			WatchURL:     topWatchURL,
			WatchLabel:   "Watch #1 link in VOD",
			ShareText:    shareText,
			ShareOneLine: shareOneLine,
			Facts:        facts,
			RevealedAt:   vp.Session.CompletedAt,
		}
	}

	return view, nil
}

func rankleIsIdentityPerm(perm []int) bool {
	for i, v := range perm {
		if v != i {
			return false
		}
	}
	return true
}

func rankleAbs(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

func rankleSignAsset(signer AssetSigner, ref *ClueAssetRef) string {
	if signer == nil || ref == nil || ref.StorageKey == "" {
		return ""
	}
	return signer(ref.StorageKey, ref.ContentType)
}

func rankleFormatShare(history []OrderRow, won bool, score, maxScore, maxAttempts int) (string, string) {
	lines := make([]string, 0, len(history))
	for _, r := range history {
		var sb strings.Builder
		for _, s := range r.Slots {
			switch s.State {
			case "exact":
				sb.WriteString("🟩")
			case "near":
				sb.WriteString("🟨")
			default:
				sb.WriteString("🟥")
			}
		}
		lines = append(lines, sb.String())
	}
	tries := fmt.Sprintf("X/%d", maxAttempts)
	if won {
		tries = fmt.Sprintf("%d/%d", len(history), maxAttempts)
	}
	header := fmt.Sprintf("BAJ VODS Views Rankle %s — %d/%d", tries, score, maxScore)
	multi := header
	if len(lines) > 0 {
		multi += "\n" + strings.Join(lines, "\n")
	}
	oneLine := fmt.Sprintf("BAJ VODS Views Rankle %s (%d/%d): %s", tries, score, maxScore, strings.Join(lines, " | "))
	return multi, oneLine
}
