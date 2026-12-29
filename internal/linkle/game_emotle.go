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
	emotleMaxAttempts   = 5
	emotleTargetSize    = 3
	emotleKeypadSize    = 24
	emotleMaxScore      = 1000
	emotleTieLiftRatio  = 0.85
	emotleAudioClipMS   = 4500
	emotleVocabFetchLim = 64
)

type emotlePlugin struct{}

// NewEmotle returns the Emote-le game plugin.
func NewEmotle() GamePlugin {
	return emotlePlugin{}
}

func (emotlePlugin) Spec() GameSpec {
	return GameSpec{
		ID:            GameEmotle,
		Name:          "Emote-le",
		Tagline:       "Read the link and deduce chat's Top-3 distinctive emotes from a 24-emote visual keypad in 5 tries.",
		Entity:        "link",
		BoardType:     BoardTypeKeypad,
		BaseFilterDSL: `ready && kind == "youtube" && available && has_chat && has_signals && distinctive_emotes >= 3 && unique_chatters >= 15`,
		DefaultFilter: `unique_chatters >= 35 && distinctive_emotes >= 4`,
		SupportsAudio: true,
		SupportsDaily: true,
	}
}

type emotleBoardState struct {
	LinkID         uuid.UUID      `json:"link_id"`
	ArchiveID      uuid.UUID      `json:"archive_id"`
	Title          string         `json:"title"`
	ChannelName    string         `json:"channel_name"`
	DurationText   string         `json:"duration_text"`
	ViewsText      string         `json:"views_text,omitempty"`
	OutcomeText    string         `json:"outcome_text,omitempty"`
	UniqueChatters int            `json:"unique_chatters"`
	ThumbAsset     *ClueAssetRef  `json:"thumb_asset,omitempty"`
	AudioAsset     *ClueAssetRef  `json:"audio_asset,omitempty"`
	ExactCodes     []string       `json:"exact_codes"`
	NearCodes      []string       `json:"near_codes"`
	TieAccepted    string         `json:"tie_accepted,omitempty"`
	TopBreakdown   []EmoteBarItem `json:"top_breakdown"`
	Keys           []KeypadKey    `json:"keys"`
	Rows           [][]KeypadCell `json:"rows"`
	Status         string         `json:"status"`
	Score          int            `json:"score"`
	MaxScore       int            `json:"max_score"`
	MaxAttempts    int            `json:"max_attempts"`
}

func (p emotlePlugin) BuildBoard(ctx context.Context, bp BuildParams) (*BuildResult, error) {
	if bp.Pool == nil {
		return nil, fmt.Errorf("linkle/emotle: nil pool provider")
	}
	rng := bp.RNG
	if rng == nil {
		rng = SeededRNG(bp.SeedKey)
	}

	spec := p.Spec()
	items, err := bp.Pool.ListLinks(ctx, spec.BaseFilterDSL, bp.FilterDSL)
	if err != nil {
		return nil, fmt.Errorf("linkle/emotle: list links: %w", err)
	}
	deduped := DedupeLinksByYT(items, rng)
	if len(deduped) == 0 {
		return nil, fmt.Errorf("%w: no eligible links for emotle", ErrPoolTooNarrow)
	}

	// Deterministically order candidates so we pick one link with >= 3 ranked emotes.
	order := append([]db.LinkPoolItem(nil), deduped...)
	if len(order) > 1 {
		rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	}

	var chosen *db.LinkCandidate
	var sortedEmotes []db.EmoteStat
	for _, item := range order {
		cands, err := bp.Pool.GetLinks(ctx, []uuid.UUID{item.ID})
		if err != nil {
			return nil, fmt.Errorf("linkle/emotle: hydrate link %s: %w", item.ID, err)
		}
		if len(cands) == 0 {
			continue
		}
		em := emotleNormalizeEmotes(cands[0].TopEmotes)
		if len(em) >= emotleTargetSize {
			c := cands[0]
			chosen = &c
			sortedEmotes = em
			break
		}
	}
	if chosen == nil {
		return nil, fmt.Errorf("%w: no link with at least %d ranked emotes", ErrPoolTooNarrow, emotleTargetSize)
	}

	exactCodes := make([]string, 0, 4)
	exactSet := make(map[string]struct{}, 4)
	for i := 0; i < emotleTargetSize; i++ {
		code := sortedEmotes[i].Code
		exactCodes = append(exactCodes, code)
		exactSet[code] = struct{}{}
	}

	// Tie-tolerance: if Rank #4 has Lift >= 0.85 * Rank #3 Lift, accept #4 as exact too.
	var tieAccepted string
	if len(sortedEmotes) >= 4 && sortedEmotes[2].Lift > 0 && sortedEmotes[3].Lift >= emotleTieLiftRatio*sortedEmotes[2].Lift {
		code4 := sortedEmotes[3].Code
		exactCodes = append(exactCodes, code4)
		exactSet[code4] = struct{}{}
		tieAccepted = code4
	}

	// Near set: Ranks #4..#7 (indices 3..6) not already in exact set.
	nearCodes := make([]string, 0, 4)
	nearEnd := 7
	if nearEnd > len(sortedEmotes) {
		nearEnd = len(sortedEmotes)
	}
	for i := 3; i < nearEnd; i++ {
		code := sortedEmotes[i].Code
		if _, isExact := exactSet[code]; isExact {
			continue
		}
		nearCodes = append(nearCodes, code)
	}

	// Build 24-emote visual keypad: all exact + near emotes, then fill from TopEmoteVocab(64).
	keyMap := make(map[string]KeypadKey, emotleKeypadSize)
	addKey := func(code, asset string) {
		code = strings.TrimSpace(code)
		if code == "" {
			return
		}
		if _, exists := keyMap[code]; exists {
			return
		}
		keyMap[code] = KeypadKey{
			Code:     code,
			AssetURL: FormatEmoteAssetURL(asset),
		}
	}

	for i := 0; i < nearEnd && i < len(sortedEmotes); i++ {
		addKey(sortedEmotes[i].Code, sortedEmotes[i].Asset)
	}

	if len(keyMap) < emotleKeypadSize {
		vocab, err := bp.Pool.TopEmoteVocab(ctx, emotleVocabFetchLim)
		if err != nil {
			return nil, fmt.Errorf("linkle/emotle: load emote vocab: %w", err)
		}
		vocabCopy := append([]db.EmoteVocabItem(nil), vocab...)
		if len(vocabCopy) > 1 {
			rng.Shuffle(len(vocabCopy), func(i, j int) { vocabCopy[i], vocabCopy[j] = vocabCopy[j], vocabCopy[i] })
		}
		for _, v := range vocabCopy {
			if len(keyMap) >= emotleKeypadSize {
				break
			}
			addKey(v.Code, v.Asset)
		}
	}
	// If global vocab was tiny (e.g. narrow unit test fixture), top up with remaining link emotes.
	for i := nearEnd; i < len(sortedEmotes) && len(keyMap) < emotleKeypadSize; i++ {
		addKey(sortedEmotes[i].Code, sortedEmotes[i].Asset)
	}

	keys := make([]KeypadKey, 0, len(keyMap))
	for _, k := range keyMap {
		keys = append(keys, k)
	}
	// Alphabetical keypad order prevents keypad index from leaking emote rank.
	sort.Slice(keys, func(i, j int) bool {
		li, lj := strings.ToLower(keys[i].Code), strings.ToLower(keys[j].Code)
		if li != lj {
			return li < lj
		}
		return keys[i].Code < keys[j].Code
	})

	var thumbAsset *ClueAssetRef
	var audioAsset *ClueAssetRef
	if bp.Clues != nil {
		var wg sync.WaitGroup
		if chosen.ThumbnailKey != "" {
			wg.Add(1)
			go func(thumbKey string) {
				defer wg.Done()
				if ref, err := bp.Clues.EnsureThumbAsset(ctx, thumbKey, false); err == nil && ref.StorageKey != "" {
					r := ref
					thumbAsset = &r
				}
			}(chosen.ThumbnailKey)
		}
		if !chosen.IsMuted {
			startMS, durMS := emotleAudioWindow(*chosen, emotleAudioClipMS)
			if durMS > 0 {
				wg.Add(1)
				go func(archiveID uuid.UUID, start, dur int64) {
					defer wg.Done()
					if ref, err := bp.Clues.EnsureAudioClipAsset(ctx, archiveID, start, dur); err == nil && ref.StorageKey != "" {
						r := ref
						audioAsset = &r
					}
				}(chosen.ArchiveID, startMS, durMS)
			}
		}
		wg.Wait()
	}

	var viewsText string
	if chosen.YTViewCount != nil && *chosen.YTViewCount > 0 {
		viewsText = FormatViewsShort(*chosen.YTViewCount)
	}

	durMS := chosen.YTDurationMS
	if durMS <= 0 {
		durMS = chosen.WatchedMS
	}

	state := emotleBoardState{
		LinkID:         chosen.ID,
		ArchiveID:      chosen.ArchiveID,
		Title:          chosen.Title,
		ChannelName:    chosen.ChannelName,
		DurationText:   FormatDurationShort(durMS),
		ViewsText:      viewsText,
		OutcomeText:    OutcomeLabel(chosen.Outcome),
		UniqueChatters: chosen.UniqueChatters,
		ThumbAsset:     thumbAsset,
		AudioAsset:     audioAsset,
		ExactCodes:     exactCodes,
		NearCodes:      nearCodes,
		TieAccepted:    tieAccepted,
		TopBreakdown:   EmoteStatsToBars(sortedEmotes, 6),
		Keys:           keys,
		Rows:           [][]KeypadCell{},
		Status:         db.LinkleStatusActive,
		Score:          0,
		MaxScore:       emotleMaxScore,
		MaxAttempts:    emotleMaxAttempts,
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/emotle: marshal initial board: %w", err)
	}
	return &BuildResult{
		InitialBoard: raw,
		RoundCount:   1,
		MaxScore:     emotleMaxScore,
	}, nil
}

func (emotlePlugin) ApplyAction(_ context.Context, p ActionParams) (*ActionOutcome, error) {
	var state emotleBoardState
	if err := json.Unmarshal(p.Board, &state); err != nil {
		return nil, fmt.Errorf("linkle/emotle: decode board state: %w", err)
	}
	if state.Status != db.LinkleStatusActive {
		return nil, ErrSessionNotActive
	}
	if p.Action.Kind != "guess" {
		return nil, fmt.Errorf("%w: unsupported action kind %q", ErrInvalidAction, p.Action.Kind)
	}
	if len(p.Action.EmoteCodes) != emotleTargetSize {
		return nil, fmt.Errorf("%w: must pick exactly %d distinct emotes", ErrInvalidAction, emotleTargetSize)
	}

	keyIndex := make(map[string]int, len(state.Keys))
	for i, k := range state.Keys {
		keyIndex[k.Code] = i
	}
	seen := make(map[string]struct{}, emotleTargetSize)
	picks := make([]string, 0, emotleTargetSize)
	for _, rawCode := range p.Action.EmoteCodes {
		code := strings.TrimSpace(rawCode)
		if _, ok := keyIndex[code]; !ok {
			return nil, fmt.Errorf("%w: emote %q is not on the keypad", ErrInvalidAction, code)
		}
		if _, dup := seen[code]; dup {
			return nil, fmt.Errorf("%w: duplicate emote %q in guess", ErrInvalidAction, code)
		}
		seen[code] = struct{}{}
		picks = append(picks, code)
	}

	exactSet := make(map[string]struct{}, len(state.ExactCodes))
	for _, c := range state.ExactCodes {
		exactSet[c] = struct{}{}
	}
	nearSet := make(map[string]struct{}, len(state.NearCodes))
	for _, c := range state.NearCodes {
		nearSet[c] = struct{}{}
	}

	row := make([]KeypadCell, 0, emotleTargetSize)
	rowExact := 0
	for _, code := range picks {
		idx := keyIndex[code]
		cellState := "miss"
		if _, ok := exactSet[code]; ok {
			cellState = "exact"
			rowExact++
		} else if _, ok := nearSet[code]; ok {
			cellState = "near"
		}
		row = append(row, KeypadCell{
			Code:     code,
			AssetURL: state.Keys[idx].AssetURL,
			State:    cellState,
		})
		state.Keys[idx].State = emotleBetterKeyState(state.Keys[idx].State, cellState)
	}
	state.Rows = append(state.Rows, row)

	prevScore := state.Score
	attempt := len(state.Rows)
	maxAttempts := state.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = emotleMaxAttempts
	}

	var notice string
	if rowExact == emotleTargetSize {
		state.Status = db.LinkleStatusWon
		score := emotleMaxScore - (attempt-1)*180
		if score < 280 {
			score = 280
		}
		state.Score = score
		notice = fmt.Sprintf("Locked in all 3 Top emotes on try %d/%d!", attempt, maxAttempts)
	} else if attempt >= maxAttempts {
		state.Status = db.LinkleStatusLost
		discoveredExact := 0
		for _, k := range state.Keys {
			if k.State == "exact" {
				discoveredExact++
			}
		}
		if discoveredExact > emotleTargetSize {
			discoveredExact = emotleTargetSize
		}
		state.Score = discoveredExact * 150
		notice = fmt.Sprintf("Out of tries — found %d/%d exact emotes.", discoveredExact, emotleTargetSize)
	} else {
		notice = fmt.Sprintf("Try %d/%d: %d exact.", attempt, maxAttempts, rowExact)
	}

	nextRaw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("linkle/emotle: marshal board state: %w", err)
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

func (p emotlePlugin) RenderPublicView(vp ViewParams) (*PublicBoardView, error) {
	if vp.Session == nil {
		return nil, fmt.Errorf("linkle/emotle: nil session")
	}
	var state emotleBoardState
	if err := json.Unmarshal(vp.Session.BoardState, &state); err != nil {
		return nil, fmt.Errorf("linkle/emotle: decode board state: %w", err)
	}

	spec := p.Spec()
	status := state.Status
	if status == "" {
		status = vp.Session.Status
	}
	isFinished := status != db.LinkleStatusActive

	thumbURL := emotleSignAsset(vp.Signer, state.ThumbAsset)
	audioURL := emotleSignAsset(vp.Signer, state.AudioAsset)

	promptCard := PublicOptionCard{
		Key:          "prompt",
		Label:        "Link",
		Title:        state.Title,
		Channel:      state.ChannelName,
		ThumbURL:     thumbURL,
		DurationText: state.DurationText,
		ViewsText:    state.ViewsText,
		OutcomeText:  state.OutcomeText,
	}
	if isFinished {
		promptCard.WatchURL = WatchLinkURL(state.ArchiveID, state.LinkID)
	}

	keys := make([]KeypadKey, len(state.Keys))
	copy(keys, state.Keys)
	rows := make([][]KeypadCell, len(state.Rows))
	for i, r := range state.Rows {
		rowCopy := make([]KeypadCell, len(r))
		copy(rowCopy, r)
		rows[i] = rowCopy
	}

	maxAttempts := state.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = emotleMaxAttempts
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
		Attempt:     len(state.Rows),
		MaxAttempts: maxAttempts,
		Score:       state.Score,
		MaxScore:    state.MaxScore,
		Version:     vp.Session.Version,
		PromptTitle: "Deduce Chat's Top-3 Emotes",
		PromptSub:   fmt.Sprintf("%d unique chatters reacted to this link. Pick 3 emotes per try.", state.UniqueChatters),
		Keypad: &KeypadView{
			PromptCard: promptCard,
			AudioURL:   audioURL,
			Rows:       rows,
			Keys:       keys,
			TargetSize: emotleTargetSize,
		},
	}

	if isFinished {
		watchURL := WatchLinkURL(state.ArchiveID, state.LinkID)
		breakdown := make([]EmoteBarItem, len(state.TopBreakdown))
		copy(breakdown, state.TopBreakdown)
		view.Clues = []PublicClue{
			{
				ID:     "top_emotes_reveal",
				Kind:   ClueKindEmoteProfile,
				Label:  "Chat's Top-6 Distinctive Emotes",
				Locked: false,
				Emotes: breakdown,
			},
		}

		facts := make([]string, 0, len(state.TopBreakdown))
		for i, e := range state.TopBreakdown {
			rank := e.Rank
			if rank <= 0 {
				rank = i + 1
			}
			line := fmt.Sprintf("#%d %s — %d chatters (%.1fx lift)", rank, e.Code, e.UniqueUsers, e.Lift)
			if state.TieAccepted != "" && e.Code == state.TieAccepted {
				line += " [tie-accepted]"
			}
			facts = append(facts, line)
		}

		headline := fmt.Sprintf("Solved in %d/%d!", len(state.Rows), maxAttempts)
		if status != db.LinkleStatusWon {
			headline = "Out of tries"
		}
		shareText, shareOneLine := emotleFormatShare(state.Rows, status == db.LinkleStatusWon, state.Score, state.MaxScore, maxAttempts)
		view.Reveal = &RevealSummary{
			Headline:     headline,
			Subline:      fmt.Sprintf("%s — %s", state.Title, state.ChannelName),
			Score:        state.Score,
			MaxScore:     state.MaxScore,
			WatchURL:     watchURL,
			WatchLabel:   "Watch link in VOD",
			ShareText:    shareText,
			ShareOneLine: shareOneLine,
			Facts:        facts,
			RevealedAt:   vp.Session.CompletedAt,
		}
	}

	return view, nil
}

func emotleNormalizeEmotes(in []db.EmoteStat) []db.EmoteStat {
	if len(in) == 0 {
		return nil
	}
	cp := append([]db.EmoteStat(nil), in...)
	sort.Slice(cp, func(i, j int) bool {
		ri, rj := cp[i].Rank, cp[j].Rank
		if ri > 0 && rj > 0 && ri != rj {
			return ri < rj
		}
		if cp[i].Lift != cp[j].Lift {
			return cp[i].Lift > cp[j].Lift
		}
		if cp[i].UniqueUsers != cp[j].UniqueUsers {
			return cp[i].UniqueUsers > cp[j].UniqueUsers
		}
		return cp[i].Code < cp[j].Code
	})
	out := make([]db.EmoteStat, 0, len(cp))
	seen := make(map[string]struct{}, len(cp))
	for _, e := range cp {
		code := strings.TrimSpace(e.Code)
		if code == "" {
			continue
		}
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		e.Code = code
		out = append(out, e)
	}
	return out
}

func emotleAudioWindow(link db.LinkCandidate, durMS int64) (int64, int64) {
	start := link.StartMS
	end := link.EndMS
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
	if link.HasSignals && link.Peak5sOffsetMS >= start && link.Peak5sOffsetMS <= end {
		pref = link.Peak5sOffsetMS - 2500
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

func emotleBetterKeyState(cur, next string) string {
	rank := func(s string) int {
		switch s {
		case "exact":
			return 3
		case "near":
			return 2
		case "miss":
			return 1
		default:
			return 0
		}
	}
	if rank(next) > rank(cur) {
		return next
	}
	return cur
}

func emotleSignAsset(signer AssetSigner, ref *ClueAssetRef) string {
	if signer == nil || ref == nil || ref.StorageKey == "" {
		return ""
	}
	return signer(ref.StorageKey, ref.ContentType)
}

func emotleFormatShare(rows [][]KeypadCell, won bool, score, maxScore, maxAttempts int) (string, string) {
	lines := make([]string, 0, len(rows))
	for _, r := range rows {
		var sb strings.Builder
		for _, c := range r {
			switch c.State {
			case "exact":
				sb.WriteString("🟩")
			case "near":
				sb.WriteString("🟨")
			default:
				sb.WriteString("⬛")
			}
		}
		lines = append(lines, sb.String())
	}
	tries := fmt.Sprintf("X/%d", maxAttempts)
	if won {
		tries = fmt.Sprintf("%d/%d", len(rows), maxAttempts)
	}
	header := fmt.Sprintf("BAJ VODS Emote-le %s — %d/%d", tries, score, maxScore)
	multi := header
	if len(lines) > 0 {
		multi += "\n" + strings.Join(lines, "\n")
	}
	oneLine := fmt.Sprintf("BAJ VODS Emote-le %s (%d/%d): %s", tries, score, maxScore, strings.Join(lines, " | "))
	return multi, oneLine
}
