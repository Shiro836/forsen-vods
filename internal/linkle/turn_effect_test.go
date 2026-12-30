package linkle

import (
	"reflect"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/db"
)

func TestDiffTurnEffectNilInputs(t *testing.T) {
	// Both nil must not panic.
	eff := DiffTurnEffect(nil, nil, TurnAction{Kind: "guess"})
	if eff == nil || eff.ActionKind != "guess" {
		t.Fatalf("DiffTurnEffect(nil, nil) = %+v, want ActionKind=guess", eff)
	}

	// prev == nil with populated next view must not panic and reports unlocked clues & reveal.
	next := &PublicBoardView{
		GameID:        GameForsGuesser,
		BoardType:     BoardTypeTimeline,
		Status:        db.LinkleStatusActive,
		Score:         850,
		RoundRevealed: true,
		Reveal:        &RevealSummary{Headline: "Revealed", Score: 850},
		Clues: []PublicClue{
			{ID: "clue_link", Locked: false},
			{ID: "clue_chat", Locked: true},
		},
	}
	eff = DiffTurnEffect(nil, next, TurnAction{Kind: "guess", DateISO: "2026-01-15"})
	if eff.RoundChanged {
		t.Fatalf("prev==nil should not set RoundChanged")
	}
	if eff.StatusChanged {
		t.Fatalf("prev==nil should not set StatusChanged")
	}
	if !eff.RoundRevealed {
		t.Fatalf("expected RoundRevealed=true when next has Reveal")
	}
	if eff.ScoreDelta != 850 {
		t.Fatalf("ScoreDelta = %d, want 850", eff.ScoreDelta)
	}
	if !reflect.DeepEqual(eff.UnlockedClueIDs, []string{"clue_link"}) {
		t.Fatalf("UnlockedClueIDs = %v, want [clue_link]", eff.UnlockedClueIDs)
	}
}

func TestDiffTurnEffectTimelineUnlockRevealAndNextRound(t *testing.T) {
	base := &PublicBoardView{
		GameID:     GameForsGuesser,
		BoardType:  BoardTypeTimeline,
		Status:     db.LinkleStatusActive,
		RoundIndex: 0,
		RoundCount: 5,
		Score:      0,
		Clues: []PublicClue{
			{ID: "clue_link", Locked: false},
			{ID: "clue_chat", Locked: true},
			{ID: "clue_cam", Locked: true},
		},
		Timeline: &TimelineView{MinDate: "2024-01-01", MaxDate: "2026-12-31", MinDay: 0, MaxDay: 1095},
	}

	// 1. Unlock clue_chat.
	afterUnlock := &PublicBoardView{
		GameID:     GameForsGuesser,
		BoardType:  BoardTypeTimeline,
		Status:     db.LinkleStatusActive,
		RoundIndex: 0,
		RoundCount: 5,
		Score:      0,
		Clues: []PublicClue{
			{ID: "clue_link", Locked: false},
			{ID: "clue_chat", Locked: false},
			{ID: "clue_cam", Locked: true},
		},
		Timeline: base.Timeline,
	}
	eff := DiffTurnEffect(base, afterUnlock, TurnAction{Kind: "unlock_clue"})
	if eff.ActionKind != "unlock_clue" || eff.RoundChanged || eff.RoundRevealed || eff.StatusChanged || eff.ScoreDelta != 0 {
		t.Fatalf("unexpected flags on unlock_clue: %+v", eff)
	}
	if !reflect.DeepEqual(eff.UnlockedClueIDs, []string{"clue_chat"}) {
		t.Fatalf("UnlockedClueIDs = %v, want [clue_chat]", eff.UnlockedClueIDs)
	}

	// 2. Guess date reveals round + remaining clues + score delta.
	afterGuess := &PublicBoardView{
		GameID:        GameForsGuesser,
		BoardType:     BoardTypeTimeline,
		Status:        db.LinkleStatusActive,
		RoundIndex:    0,
		RoundCount:    5,
		Score:         910,
		RoundRevealed: true,
		Reveal:        &RevealSummary{Headline: "Round 1", Score: 910},
		Clues: []PublicClue{
			{ID: "clue_link", Locked: false},
			{ID: "clue_chat", Locked: false},
			{ID: "clue_cam", Locked: false},
		},
		Timeline: base.Timeline,
	}
	eff = DiffTurnEffect(afterUnlock, afterGuess, TurnAction{Kind: "guess", DateISO: "2025-11-10"})
	if !eff.RoundRevealed || eff.ScoreDelta != 910 {
		t.Fatalf("guess effect = %+v, want RoundRevealed=true ScoreDelta=910", eff)
	}
	if !reflect.DeepEqual(eff.UnlockedClueIDs, []string{"clue_cam"}) {
		t.Fatalf("UnlockedClueIDs = %v, want [clue_cam]", eff.UnlockedClueIDs)
	}

	// 3. Advance to Round 2 (chapter round).
	round2 := &PublicBoardView{
		GameID:     GameForsGuesser,
		BoardType:  BoardTypeTimeline,
		Status:     db.LinkleStatusActive,
		RoundIndex: 1,
		RoundCount: 5,
		Score:      910,
		Clues: []PublicClue{
			{ID: "clue_player", Locked: false},
			{ID: "clue_chapter", Locked: false},
		},
		Timeline: base.Timeline,
	}
	eff = DiffTurnEffect(afterGuess, round2, TurnAction{Kind: "next_round"})
	if !eff.RoundChanged || eff.RoundRevealed || eff.ScoreDelta != 0 {
		t.Fatalf("next_round effect = %+v, want RoundChanged=true RoundRevealed=false ScoreDelta=0", eff)
	}
	if len(eff.UnlockedClueIDs) != 0 {
		t.Fatalf("next_round should not report new round base clues as newly unlocked: %v", eff.UnlockedClueIDs)
	}
}

func TestDiffTurnEffectLinkleExactAndEliminated(t *testing.T) {
	prev := &PublicBoardView{
		GameID:    GameLinkle,
		BoardType: BoardTypeCards,
		Status:    db.LinkleStatusActive,
		Score:     0,
		Clues: []PublicClue{
			{ID: "clue_1", Locked: false},
			{ID: "clue_2", Locked: true},
		},
		Options: []PublicOptionCard{
			{Key: "opt_0", Title: "Wrong Video"},
			{Key: "opt_1", Title: "Target Video"},
		},
	}

	// Wrong guess eliminates opt_0 (warm) and unlocks clue_2.
	afterMiss := &PublicBoardView{
		GameID:    GameLinkle,
		BoardType: BoardTypeCards,
		Status:    db.LinkleStatusActive,
		Score:     0,
		Clues: []PublicClue{
			{ID: "clue_1", Locked: false},
			{ID: "clue_2", Locked: false},
		},
		Options: []PublicOptionCard{
			{Key: "opt_0", Title: "Wrong Video", Eliminated: true, Feedback: "warm"},
			{Key: "opt_1", Title: "Target Video"},
		},
	}
	eff := DiffTurnEffect(prev, afterMiss, TurnAction{Kind: "guess", OptionKey: "opt_0"})
	if eff.EliminatedKey != "opt_0" || eff.EliminatedTone != "warm" || eff.ExactKey != "" || eff.AnswerKey != "" || eff.RoundOutcome != "" {
		t.Fatalf("miss effect = %+v, want EliminatedKey=opt_0 EliminatedTone=warm ExactKey='' AnswerKey='' RoundOutcome=''", eff)
	}
	if !reflect.DeepEqual(eff.UnlockedClueIDs, []string{"clue_2"}) {
		t.Fatalf("UnlockedClueIDs = %v, want [clue_2]", eff.UnlockedClueIDs)
	}

	// Exact guess wins round.
	afterHit := &PublicBoardView{
		GameID:        GameLinkle,
		BoardType:     BoardTypeCards,
		Status:        db.LinkleStatusWon,
		Score:         800,
		RoundRevealed: true,
		Reveal:        &RevealSummary{Headline: "Target Video", Score: 800},
		Clues: []PublicClue{
			{ID: "clue_1", Locked: false},
			{ID: "clue_2", Locked: false},
		},
		Options: []PublicOptionCard{
			{Key: "opt_0", Title: "Wrong Video", Eliminated: true, Feedback: "warm"},
			{Key: "opt_1", Title: "Target Video", Feedback: "exact"},
		},
	}
	eff = DiffTurnEffect(afterMiss, afterHit, TurnAction{Kind: "guess", OptionKey: "opt_1"})
	if eff.ExactKey != "opt_1" || eff.EliminatedKey != "" || eff.AnswerKey != "" || eff.RoundOutcome != db.LinkleStatusWon {
		t.Fatalf("hit effect = %+v, want ExactKey=opt_1 RoundOutcome=won", eff)
	}
	if !eff.StatusChanged || !eff.RoundRevealed || eff.ScoreDelta != 800 {
		t.Fatalf("hit flags = %+v, want StatusChanged+RoundRevealed+ScoreDelta=800", eff)
	}

	// Final-round miss on a multi-round session: overall session status is won (from earlier rounds),
	// but the round itself is lost and reveals true answer via Feedback="answer".
	afterLoss := &PublicBoardView{
		GameID:        GameLinkle,
		BoardType:     BoardTypeCards,
		Status:        db.LinkleStatusWon,
		RoundCount:    5,
		Score:         3000,
		RoundRevealed: true,
		Reveal:        &RevealSummary{Headline: "Target Video", Score: 0},
		Options: []PublicOptionCard{
			{Key: "opt_0", Title: "Wrong Video", Eliminated: true, Feedback: "cold"},
			{Key: "opt_1", Title: "Target Video", Feedback: "answer"},
		},
	}
	effLoss := DiffTurnEffect(prev, afterLoss, TurnAction{Kind: "guess", OptionKey: "opt_0"})
	if effLoss.EliminatedKey != "opt_0" || effLoss.EliminatedTone != "cold" || effLoss.ExactKey != "" || effLoss.AnswerKey != "opt_1" || effLoss.RoundOutcome != db.LinkleStatusLost {
		t.Fatalf("loss effect = %+v, want EliminatedKey=opt_0 EliminatedTone=cold AnswerKey=opt_1 RoundOutcome=lost", effLoss)
	}
}

func TestDiffTurnEffectWireLinkGridAndHearTheChat(t *testing.T) {
	prev := &PublicBoardView{
		GameID:    GameLinkGrid,
		BoardType: BoardTypeWire,
		Status:    db.LinkleStatusActive,
		Wire: &WireView{
			Dossiers: []WireDossier{
				{
					Key:    "d_0",
					Locked: true,
					Clues:  []PublicClue{{ID: "d_0_emotes", Locked: false}},
				},
				{
					Key:    "d_1",
					Locked: false,
					Clues: []PublicClue{
						{ID: "d_1_emotes", Locked: false},
						{ID: "d_1_chat", Locked: true},
					},
				},
				{
					Key:    "d_2",
					Locked: false,
					Clues: []PublicClue{
						{ID: "d_2_emotes", Locked: false},
						{ID: "d_2_chat", Locked: true},
					},
				},
			},
		},
	}

	next := &PublicBoardView{
		GameID:    GameLinkGrid,
		BoardType: BoardTypeWire,
		Status:    db.LinkleStatusActive,
		Wire: &WireView{
			Dossiers: []WireDossier{
				{
					Key:    "d_0",
					Locked: true,
					Clues:  []PublicClue{{ID: "d_0_emotes", Locked: false}},
				},
				{
					Key:        "d_1",
					Locked:     true,
					LockedTo:   "t_1",
					LastResult: "locked",
					Clues: []PublicClue{
						{ID: "d_1_emotes", Locked: false},
						{ID: "d_1_chat", Locked: false},
					},
				},
				{
					Key:        "d_2",
					Locked:     false,
					LastResult: "wrong",
					Clues: []PublicClue{
						{ID: "d_2_emotes", Locked: false},
						{ID: "d_2_chat", Locked: false},
					},
				},
			},
		},
	}

	action := TurnAction{
		Kind: "guess",
		Pairs: map[string]string{
			"d_0": "t_0",
			"d_1": "t_1",
			"d_2": "t_5",
		},
	}
	eff := DiffTurnEffect(prev, next, action)
	if !reflect.DeepEqual(eff.LockedKeys, []string{"d_1"}) {
		t.Fatalf("LockedKeys = %v, want [d_1]", eff.LockedKeys)
	}
	if !reflect.DeepEqual(eff.WrongKeys, []string{"d_2"}) {
		t.Fatalf("WrongKeys = %v, want [d_2]", eff.WrongKeys)
	}
	if !reflect.DeepEqual(eff.UnlockedClueIDs, []string{"d_1_chat", "d_2_chat"}) {
		t.Fatalf("UnlockedClueIDs = %v, want [d_1_chat d_2_chat]", eff.UnlockedClueIDs)
	}

	// Hear the Chat audio mode uses identical WireView structure.
	htcPrev := &PublicBoardView{
		GameID:    GameHearTheChat,
		BoardType: BoardTypeWire,
		Status:    db.LinkleStatusActive,
		Wire: &WireView{
			IsAudioMode: true,
			Dossiers: []WireDossier{
				{Key: "d_0", Locked: false, Clues: []PublicClue{{ID: "d_0_audio_45", Locked: false}, {ID: "d_0_audio_75", Locked: true}}},
			},
		},
	}
	htcNext := &PublicBoardView{
		GameID:    GameHearTheChat,
		BoardType: BoardTypeWire,
		Status:    db.LinkleStatusActive,
		Wire: &WireView{
			IsAudioMode: true,
			Dossiers: []WireDossier{
				{Key: "d_0", Locked: false, LastResult: "wrong", Clues: []PublicClue{{ID: "d_0_audio_45", Locked: false}, {ID: "d_0_audio_75", Locked: false}}},
			},
		},
	}
	htcEff := DiffTurnEffect(htcPrev, htcNext, TurnAction{Kind: "guess", Pairs: map[string]string{"d_0": "t_3"}})
	if !reflect.DeepEqual(htcEff.WrongKeys, []string{"d_0"}) || !reflect.DeepEqual(htcEff.UnlockedClueIDs, []string{"d_0_audio_75"}) {
		t.Fatalf("hear_the_chat effect = %+v", htcEff)
	}
}

func TestDiffTurnEffectKeypadRowIncrement(t *testing.T) {
	prev := &PublicBoardView{
		GameID:    GameEmotle,
		BoardType: BoardTypeKeypad,
		Status:    db.LinkleStatusActive,
		Keypad: &KeypadView{
			Rows: [][]KeypadCell{
				{{Code: "OMEGALUL", State: "exact"}, {Code: "KEKW", State: "miss"}, {Code: "LULE", State: "near"}},
			},
		},
	}
	next := &PublicBoardView{
		GameID:    GameEmotle,
		BoardType: BoardTypeKeypad,
		Status:    db.LinkleStatusWon,
		Score:     820,
		Reveal:    &RevealSummary{Headline: "Solved in 2/5!", Score: 820},
		Keypad: &KeypadView{
			Rows: [][]KeypadCell{
				{{Code: "OMEGALUL", State: "exact"}, {Code: "KEKW", State: "miss"}, {Code: "LULE", State: "near"}},
				{{Code: "OMEGALUL", State: "exact"}, {Code: "Pog", State: "exact"}, {Code: "Aware", State: "exact"}},
			},
		},
	}

	eff := DiffTurnEffect(prev, next, TurnAction{Kind: "guess", EmoteCodes: []string{"OMEGALUL", "Pog", "Aware"}})
	if eff.RevealedRow != 2 {
		t.Fatalf("RevealedRow = %d, want 2", eff.RevealedRow)
	}
	if !eff.StatusChanged || !eff.RoundRevealed || eff.ScoreDelta != 820 {
		t.Fatalf("keypad win flags = %+v", eff)
	}
}

func TestDiffTurnEffectOrderLockedWrongAndReorderedToTrue(t *testing.T) {
	prev := &PublicBoardView{
		GameID:    GameRankle,
		BoardType: BoardTypeOrder,
		Status:    db.LinkleStatusActive,
		Order: &OrderView{
			Items: []PublicOptionCard{
				{Key: "opt_0"}, {Key: "opt_1"}, {Key: "opt_2"}, {Key: "opt_3"}, {Key: "opt_4"},
			},
			LockedKeys: map[int]string{0: "opt_0"},
			History: []OrderRow{
				{Slots: []OrderSlotFeedback{
					{Key: "opt_0", State: "exact"},
					{Key: "opt_1", State: "near"},
					{Key: "opt_2", State: "far"},
					{Key: "opt_3", State: "near"},
					{Key: "opt_4", State: "far"},
				}},
			},
		},
	}

	// Active try: locks opt_2 at slot 2, opt_1/opt_3/opt_4 remain wrong, still active -> ReorderedToTrue=false.
	mid := &PublicBoardView{
		GameID:    GameRankle,
		BoardType: BoardTypeOrder,
		Status:    db.LinkleStatusActive,
		Order: &OrderView{
			Items: []PublicOptionCard{
				{Key: "opt_0"}, {Key: "opt_3"}, {Key: "opt_2"}, {Key: "opt_1"}, {Key: "opt_4"},
			},
			LockedKeys: map[int]string{0: "opt_0", 2: "opt_2"},
			History: append(append([]OrderRow(nil), prev.Order.History...), OrderRow{
				Slots: []OrderSlotFeedback{
					{Key: "opt_0", State: "exact"},
					{Key: "opt_3", State: "near"},
					{Key: "opt_2", State: "exact"},
					{Key: "opt_1", State: "far"},
					{Key: "opt_4", State: "near"},
				},
			}),
		},
	}
	eff := DiffTurnEffect(prev, mid, TurnAction{Kind: "guess", OrderKeys: []string{"opt_0", "opt_3", "opt_2", "opt_1", "opt_4"}})
	if !reflect.DeepEqual(eff.LockedKeys, []string{"opt_2"}) {
		t.Fatalf("LockedKeys = %v, want [opt_2]", eff.LockedKeys)
	}
	if !reflect.DeepEqual(eff.WrongKeys, []string{"opt_3", "opt_1", "opt_4"}) {
		t.Fatalf("WrongKeys = %v, want [opt_3 opt_1 opt_4]", eff.WrongKeys)
	}
	if eff.ReorderedToTrue {
		t.Fatalf("active round must not set ReorderedToTrue")
	}

	// Final try loss: server swaps Order.Items into true order -> ReorderedToTrue=true.
	lost := &PublicBoardView{
		GameID:    GameRankle,
		BoardType: BoardTypeOrder,
		Status:    db.LinkleStatusLost,
		Score:     300,
		Reveal:    &RevealSummary{Headline: "Locked 2/5 slots", Score: 300},
		Order: &OrderView{
			Items: []PublicOptionCard{
				{Key: "opt_0"}, {Key: "opt_4"}, {Key: "opt_2"}, {Key: "opt_3"}, {Key: "opt_1"},
			},
			LockedKeys: map[int]string{0: "opt_0", 2: "opt_2"},
			History: append(append([]OrderRow(nil), mid.Order.History...), OrderRow{
				Slots: []OrderSlotFeedback{
					{Key: "opt_0", State: "exact"},
					{Key: "opt_3", State: "far"},
					{Key: "opt_2", State: "exact"},
					{Key: "opt_4", State: "far"},
					{Key: "opt_1", State: "near"},
				},
			}),
		},
	}
	effLost := DiffTurnEffect(mid, lost, TurnAction{Kind: "guess", OrderKeys: []string{"opt_0", "opt_3", "opt_2", "opt_4", "opt_1"}})
	if !effLost.ReorderedToTrue {
		t.Fatalf("expected ReorderedToTrue=true on loss when true order differs from submitted order")
	}
	if !effLost.StatusChanged || !effLost.RoundRevealed || effLost.ScoreDelta != 300 {
		t.Fatalf("loss flags = %+v", effLost)
	}

	// Final try win: submitted order matches true order -> ReorderedToTrue=false.
	won := &PublicBoardView{
		GameID:    GameRankle,
		BoardType: BoardTypeOrder,
		Status:    db.LinkleStatusWon,
		Score:     600,
		Reveal:    &RevealSummary{Headline: "Ranked all 5 in 3/4!", Score: 600},
		Order: &OrderView{
			Items: []PublicOptionCard{
				{Key: "opt_0"}, {Key: "opt_4"}, {Key: "opt_2"}, {Key: "opt_3"}, {Key: "opt_1"},
			},
			LockedKeys: map[int]string{0: "opt_0", 1: "opt_4", 2: "opt_2", 3: "opt_3", 4: "opt_1"},
			History: append(append([]OrderRow(nil), mid.Order.History...), OrderRow{
				Slots: []OrderSlotFeedback{
					{Key: "opt_0", State: "exact"},
					{Key: "opt_4", State: "exact"},
					{Key: "opt_2", State: "exact"},
					{Key: "opt_3", State: "exact"},
					{Key: "opt_1", State: "exact"},
				},
			}),
		},
	}
	effWon := DiffTurnEffect(mid, won, TurnAction{Kind: "guess", OrderKeys: []string{"opt_0", "opt_4", "opt_2", "opt_3", "opt_1"}})
	if effWon.ReorderedToTrue {
		t.Fatalf("expected ReorderedToTrue=false when player submitted exact winning order")
	}
	if !reflect.DeepEqual(effWon.LockedKeys, []string{"opt_4", "opt_3", "opt_1"}) {
		t.Fatalf("won LockedKeys = %v, want [opt_4 opt_3 opt_1]", effWon.LockedKeys)
	}
	if len(effWon.WrongKeys) != 0 {
		t.Fatalf("won WrongKeys = %v, want empty", effWon.WrongKeys)
	}
}
