package linkle

import (
	"sort"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// TurnEffect summarizes the state delta produced by a single turn action so the
// client controller can trigger targeted UI animations without diffing raw HTML.
type TurnEffect struct {
	ActionKind      string   `json:"action_kind"`
	RoundChanged    bool     `json:"round_changed,omitempty"`
	RoundRevealed   bool     `json:"round_revealed,omitempty"`
	StatusChanged   bool     `json:"status_changed,omitempty"`
	RoundOutcome    string   `json:"round_outcome,omitempty"`
	ScoreDelta      int      `json:"score_delta,omitempty"`
	UnlockedClueIDs []string `json:"unlocked_clue_ids,omitempty"`
	EliminatedKey   string   `json:"eliminated_key,omitempty"`
	EliminatedTone  string   `json:"eliminated_tone,omitempty"`
	ExactKey        string   `json:"exact_key,omitempty"`
	AnswerKey       string   `json:"answer_key,omitempty"`
	LockedKeys      []string `json:"locked_keys,omitempty"`
	WrongKeys       []string `json:"wrong_keys,omitempty"`
	RevealedRow     int      `json:"revealed_row,omitempty"`
	ReorderedToTrue bool     `json:"reordered_to_true,omitempty"`
}

// DiffTurnEffect computes the structured UI delta between prev and next board views
// for a completed TurnAction. prev may be nil (e.g. if a pre-turn snapshot was unavailable).
func DiffTurnEffect(prev, next *PublicBoardView, action TurnAction) *TurnEffect {
	eff := &TurnEffect{
		ActionKind: strings.TrimSpace(action.Kind),
	}
	if next == nil {
		return eff
	}

	if prev != nil {
		eff.RoundChanged = prev.RoundIndex != next.RoundIndex
		eff.StatusChanged = prev.Status != next.Status
		eff.ScoreDelta = next.Score - prev.Score
	} else {
		eff.ScoreDelta = next.Score
	}

	prevRevealed := prev != nil && (prev.Reveal != nil || prev.RoundRevealed)
	nextRevealed := next.Reveal != nil || next.RoundRevealed
	eff.RoundRevealed = !prevRevealed && nextRevealed

	if !eff.RoundChanged {
		eff.UnlockedClueIDs = diffUnlockedClues(prev, next)
	}

	// Linkle (BoardTypeCards): top-level Options list.
	if len(next.Options) > 0 {
		if eff.ActionKind == "guess" {
			if optKey := strings.TrimSpace(action.OptionKey); optKey != "" {
				for _, opt := range next.Options {
					if opt.Key != optKey {
						continue
					}
					switch {
					case opt.Feedback == "exact":
						eff.ExactKey = opt.Key
					case opt.Eliminated || opt.Feedback == "wrong" || opt.Feedback == "warm" || opt.Feedback == "cold":
						eff.EliminatedKey = opt.Key
						if opt.Feedback == "warm" || opt.Feedback == "cold" {
							eff.EliminatedTone = opt.Feedback
						}
					}
					break
				}
			}
		}
		for _, opt := range next.Options {
			if opt.Feedback == "answer" {
				eff.AnswerKey = opt.Key
				break
			}
		}
	}

	eff.RoundOutcome = inferRoundOutcome(next)

	// Link Grid & Hear the Chat (BoardTypeWire).
	if next.Wire != nil {
		prevLocked := make(map[string]bool)
		if prev != nil && prev.Wire != nil {
			for _, d := range prev.Wire.Dossiers {
				if d.Locked {
					prevLocked[d.Key] = true
				}
			}
		}
		for _, d := range next.Wire.Dossiers {
			if d.Locked && !prevLocked[d.Key] {
				eff.LockedKeys = append(eff.LockedKeys, d.Key)
			}
			if eff.ActionKind == "guess" {
				if _, submitted := action.Pairs[d.Key]; submitted && !d.Locked {
					eff.WrongKeys = append(eff.WrongKeys, d.Key)
				}
			}
		}
	}

	// Emote-le (BoardTypeKeypad).
	if next.Keypad != nil {
		prevRows := 0
		if prev != nil && prev.Keypad != nil {
			prevRows = len(prev.Keypad.Rows)
		}
		if len(next.Keypad.Rows) > prevRows {
			eff.RevealedRow = len(next.Keypad.Rows)
		}
	}

	// Views Rankle (BoardTypeOrder).
	if next.Order != nil {
		prevLockedVals := make(map[string]struct{})
		prevHist := 0
		if prev != nil && prev.Order != nil {
			for _, k := range prev.Order.LockedKeys {
				if k != "" {
					prevLockedVals[k] = struct{}{}
				}
			}
			prevHist = len(prev.Order.History)
		}

		if len(next.Order.LockedKeys) > 0 {
			slots := make([]int, 0, len(next.Order.LockedKeys))
			for idx := range next.Order.LockedKeys {
				slots = append(slots, idx)
			}
			sort.Ints(slots)
			seenLocked := make(map[string]struct{}, len(slots))
			for _, idx := range slots {
				k := next.Order.LockedKeys[idx]
				if k == "" {
					continue
				}
				if _, existed := prevLockedVals[k]; existed {
					continue
				}
				if _, dup := seenLocked[k]; dup {
					continue
				}
				seenLocked[k] = struct{}{}
				eff.LockedKeys = append(eff.LockedKeys, k)
			}
		}

		var latestRow *OrderRow
		if len(next.Order.History) > prevHist {
			r := next.Order.History[len(next.Order.History)-1]
			latestRow = &r
			for _, slot := range r.Slots {
				if slot.State != "exact" && slot.Key != "" {
					eff.WrongKeys = append(eff.WrongKeys, slot.Key)
				}
			}
		}

		if next.Status != db.LinkleStatusActive && len(next.Order.Items) > 0 {
			nextKeys := make([]string, len(next.Order.Items))
			for i, it := range next.Order.Items {
				nextKeys[i] = it.Key
			}
			var beforeKeys []string
			switch {
			case latestRow != nil && len(latestRow.Slots) == len(nextKeys):
				beforeKeys = make([]string, len(latestRow.Slots))
				for i, slot := range latestRow.Slots {
					beforeKeys[i] = slot.Key
				}
			case len(action.OrderKeys) == len(nextKeys):
				beforeKeys = action.OrderKeys
			case prev != nil && prev.Order != nil && len(prev.Order.Items) == len(nextKeys):
				beforeKeys = make([]string, len(prev.Order.Items))
				for i, it := range prev.Order.Items {
					beforeKeys[i] = it.Key
				}
			}
			if len(beforeKeys) == len(nextKeys) && !equalStringSlices(beforeKeys, nextKeys) {
				eff.ReorderedToTrue = true
			}
		}
	}

	return eff
}

func diffUnlockedClues(prev, next *PublicBoardView) []string {
	prevUnlocked := make(map[string]struct{})
	if prev != nil {
		for _, c := range prev.Clues {
			if !c.Locked && c.ID != "" {
				prevUnlocked[c.ID] = struct{}{}
			}
		}
		if prev.Wire != nil {
			for _, d := range prev.Wire.Dossiers {
				for _, c := range d.Clues {
					if !c.Locked && c.ID != "" {
						prevUnlocked[c.ID] = struct{}{}
					}
				}
			}
		}
	}

	var newlyUnlocked []string
	seen := make(map[string]struct{})
	addIfNew := func(c PublicClue) {
		if c.Locked || c.ID == "" {
			return
		}
		if _, wasOpen := prevUnlocked[c.ID]; wasOpen {
			return
		}
		if _, dup := seen[c.ID]; dup {
			return
		}
		seen[c.ID] = struct{}{}
		newlyUnlocked = append(newlyUnlocked, c.ID)
	}

	for _, c := range next.Clues {
		addIfNew(c)
	}
	if next.Wire != nil {
		for _, d := range next.Wire.Dossiers {
			for _, c := range d.Clues {
				addIfNew(c)
			}
		}
	}
	return newlyUnlocked
}

func inferRoundOutcome(next *PublicBoardView) string {
	if next == nil {
		return ""
	}
	isRevealed := next.RoundRevealed || next.Status != db.LinkleStatusActive
	if !isRevealed {
		return ""
	}
	if len(next.Options) > 0 {
		for _, opt := range next.Options {
			if opt.Feedback == "exact" {
				return db.LinkleStatusWon
			}
		}
		for _, opt := range next.Options {
			if opt.Feedback == "answer" {
				return db.LinkleStatusLost
			}
		}
	}
	if next.RoundCount > 1 && next.Reveal != nil {
		if next.Reveal.Score > 0 {
			return db.LinkleStatusWon
		}
		return db.LinkleStatusLost
	}
	if next.Status == db.LinkleStatusWon || next.Status == db.LinkleStatusLost {
		return next.Status
	}
	if next.Reveal != nil {
		if next.Reveal.Score > 0 {
			return db.LinkleStatusWon
		}
		return db.LinkleStatusLost
	}
	return ""
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
