import assert from 'node:assert/strict';
import test from 'node:test';

import {
  assignWire,
  buildSessionURL,
  buildTimelineTicks,
  clampDay,
  clearWireDraft,
  computeDropIndexFromMidpoints,
  createKeypadDraft,
  createWireState,
  dayOffsetToISO,
  diffBoardViews,
  formatSharePct,
  inferRoundOutcome,
  isWireComplete,
  moveOrderItem,
  reorderUnlockedToSlot,
  resolveActiveClueTab,
  resolveToastVariant,
  swapOrderItems,
  toggleKeypadCode,
} from './linkle_core.js';

test('dayOffsetToISO computes exact UTC dates across month, year, and leap boundaries', () => {
  assert.equal(dayOffsetToISO('2024-02-28', 0), '2024-02-28');
  assert.equal(dayOffsetToISO('2024-02-28', 1), '2024-02-29');
  assert.equal(dayOffsetToISO('2024-02-28', 2), '2024-03-01');
  assert.equal(dayOffsetToISO('2025-12-30', 3), '2026-01-02');
  assert.equal(dayOffsetToISO('2026-03-01', -1), '2026-02-28');
  assert.equal(dayOffsetToISO('2026-03-08', 1), '2026-03-09'); // US DST transition day
  assert.equal(dayOffsetToISO('2026-10-25', 1), '2026-10-26'); // EU DST transition day
  assert.equal(dayOffsetToISO('not-a-date', 5), '');
  assert.equal(dayOffsetToISO('2025-02-29', 0), ''); // invalid non-leap date
});

test('buildTimelineTicks produces evenly spaced UTC month/year ticks', () => {
  assert.deepEqual(buildTimelineTicks('2025-11-01', 400, 5), [
    { day: 0, label: 'Nov 25' },
    { day: 100, label: 'Feb 26' },
    { day: 200, label: 'May 26' },
    { day: 300, label: 'Aug 26' },
    { day: 400, label: 'Dec 26' },
  ]);

  // Default count = 5
  assert.equal(buildTimelineTicks('2024-01-01', 365).length, 5);
  assert.deepEqual(buildTimelineTicks('2024-01-01', 365)[0], { day: 0, label: 'Jan 24' });
  assert.deepEqual(buildTimelineTicks('2024-01-01', 365)[4], { day: 365, label: 'Dec 24' });

  // Deduplicates when span < count - 1
  assert.deepEqual(buildTimelineTicks('2026-01-01', 2, 5), [
    { day: 0, label: 'Jan 26' },
    { day: 1, label: 'Jan 26' },
    { day: 2, label: 'Jan 26' },
  ]);

  // Edge cases: zero span, count <= 1, invalid date
  assert.deepEqual(buildTimelineTicks('2026-03-15', 0, 5), [{ day: 0, label: 'Mar 26' }]);
  assert.deepEqual(buildTimelineTicks('2026-03-15', 100, 1), [{ day: 0, label: 'Mar 26' }]);
  assert.deepEqual(buildTimelineTicks('2026-03-15', 100, 0), []);
  assert.deepEqual(buildTimelineTicks('bad-date', 100, 5), []);
});

test('clampDay clamps bounds cleanly and handles floats/strings', () => {
  assert.equal(clampDay(-10, 0, 100), 0);
  assert.equal(clampDay(150, 0, 100), 100);
  assert.equal(clampDay(42.9, 0, 100), 42);
  assert.equal(clampDay('55', '0', '100'), 55);
  assert.equal(clampDay(Number.NaN, 10, 20), 10);
  assert.equal(clampDay(5, 20, 10), 10);
});

test('WireGrid state enforces locked pairs, 1-to-1 assignments, and completion checks', () => {
  const initial = createWireState({ d_0: 't_2' });
  assert.deepEqual(initial.locked, { d_0: 't_2' });
  assert.deepEqual(initial.pairs, { d_0: 't_2' });

  // Cannot reassign locked dossier
  const s1 = assignWire(initial, 'd_0', 't_3');
  assert.equal(s1.pairs.d_0, 't_2');

  // Cannot steal target locked by another dossier
  const s2 = assignWire(s1, 'd_1', 't_2');
  assert.equal(s2.pairs.d_1, undefined);

  // Assign unlocked dossiers
  const s3 = assignWire(s2, 'd_1', 't_0');
  const s4 = assignWire(s3, 'd_2', 't_1');
  assert.equal(s4.pairs.d_1, 't_0');
  assert.equal(s4.pairs.d_2, 't_1');

  // Assigning an already-used unlocked target moves it cleanly (1-to-1)
  const s5 = assignWire(s4, 'd_3', 't_0');
  assert.equal(s5.pairs.d_3, 't_0');
  assert.equal(s5.pairs.d_1, undefined);

  // Completion check requires every dossier assigned distinctly
  assert.equal(isWireComplete(s5, ['d_0', 'd_1', 'd_2', 'd_3']), false);
  const s6 = assignWire(s5, 'd_1', 't_4');
  assert.equal(isWireComplete(s6, ['d_0', 'd_1', 'd_2', 'd_3']), true);
  assert.equal(isWireComplete(s6, []), false);

  // Unassign unlocked dossier with empty string
  const s7 = assignWire(s6, 'd_1', '');
  assert.equal(s7.pairs.d_1, undefined);
  assert.equal(isWireComplete(s7, ['d_0', 'd_1', 'd_2', 'd_3']), false);

  // Clear draft preserves locked pairs only
  const cleared = clearWireDraft(s6);
  assert.deepEqual(cleared.pairs, { d_0: 't_2' });
  assert.deepEqual(cleared.locked, { d_0: 't_2' });

  // Original state was not mutated
  assert.deepEqual(initial.pairs, { d_0: 't_2' });
});

test('Emote-le keypad draft toggles, caps at maxSize, and remains immutable', () => {
  const d0 = createKeypadDraft(3);
  assert.deepEqual(d0, []);

  const d1 = toggleKeypadCode(d0, 'LULE', 3);
  const d2 = toggleKeypadCode(d1, 'Aware', 3);
  const d3 = toggleKeypadCode(d2, 'MegaLUL', 3);
  assert.deepEqual(d3, ['LULE', 'Aware', 'MegaLUL']);

  // Fourth code ignored while full
  const d4 = toggleKeypadCode(d3, 'PagMan', 3);
  assert.deepEqual(d4, ['LULE', 'Aware', 'MegaLUL']);

  // Toggling an existing code removes it even when full
  const d5 = toggleKeypadCode(d4, 'Aware', 3);
  assert.deepEqual(d5, ['LULE', 'MegaLUL']);

  // Now another code fits
  const d6 = toggleKeypadCode(d5, 'PagMan', 3);
  assert.deepEqual(d6, ['LULE', 'MegaLUL', 'PagMan']);

  // Empty/invalid codes are no-ops
  assert.deepEqual(toggleKeypadCode(d6, '', 3), ['LULE', 'MegaLUL', 'PagMan']);
  assert.deepEqual(d0, []);
});

test('swapOrderItems respects locked indices and bounds', () => {
  const keys = ['k0', 'k1', 'k2', 'k3', 'k4'];
  const locked = new Set([1, 3]);

  assert.deepEqual(swapOrderItems(keys, locked, 0, 2), ['k2', 'k1', 'k0', 'k3', 'k4']);
  // Locked source or destination does nothing
  assert.deepEqual(swapOrderItems(keys, locked, 1, 2), keys);
  assert.deepEqual(swapOrderItems(keys, locked, 0, 3), keys);
  // Out of bounds does nothing
  assert.deepEqual(swapOrderItems(keys, locked, -1, 2), keys);
  assert.deepEqual(swapOrderItems(keys, locked, 0, 5), keys);
  // Array form of lockedIndices works identically
  assert.deepEqual(swapOrderItems(keys, [1, 3], 2, 4), ['k0', 'k1', 'k4', 'k3', 'k2']);
  // Input array was not mutated
  assert.deepEqual(keys, ['k0', 'k1', 'k2', 'k3', 'k4']);
});

test('moveOrderItem moves items up/down and skips over locked slots', () => {
  const keys = ['k0', 'k1', 'k2', 'k3', 'k4'];
  const locked = [1, 3];

  // Move index 2 up -> skips locked index 1, swaps with index 0
  assert.deepEqual(moveOrderItem(keys, locked, 2, -1), ['k2', 'k1', 'k0', 'k3', 'k4']);
  // Move index 2 down -> skips locked index 3, swaps with index 4
  assert.deepEqual(moveOrderItem(keys, locked, 2, 1), ['k0', 'k1', 'k4', 'k3', 'k2']);
  // Move index 0 up -> already at top, unchanged
  assert.deepEqual(moveOrderItem(keys, locked, 0, -1), keys);
  // Move index 4 down -> already at bottom, unchanged
  assert.deepEqual(moveOrderItem(keys, locked, 4, 1), keys);
  // Locked item cannot move
  assert.deepEqual(moveOrderItem(keys, locked, 1, 1), keys);
  // No unlocked slot in direction -> unchanged
  assert.deepEqual(moveOrderItem(keys, [0, 1], 2, -1), keys);
});

test('formatSharePct formats 0..1 fractions cleanly', () => {
  assert.equal(formatSharePct(0.346), '35%');
  assert.equal(formatSharePct('0.12'), '12%');
  assert.equal(formatSharePct(1.5), '100%');
  assert.equal(formatSharePct(0), '');
  assert.equal(formatSharePct(-0.2), '');
  assert.equal(formatSharePct('bad'), '');
});

test('buildSessionURL sets session, removes new=1, and preserves mode/entity/filter', () => {
  assert.equal(
    buildSessionURL('/games/forsguesser', '?new=1&entity=link&filter=views%20%3E%201000', 'sess-123'),
    '/games/forsguesser?entity=link&filter=views+%3E+1000&session=sess-123'
  );
  assert.equal(
    buildSessionURL('/games/linkle', '?session=old-id&mode=daily', 'new-id'),
    '/games/linkle?session=new-id&mode=daily'
  );
  assert.equal(
    buildSessionURL('/games/rankle', '?new=1', 'abc'),
    '/games/rankle?session=abc'
  );
  assert.equal(
    buildSessionURL('/games/rankle', '', 'abc'),
    '/games/rankle?session=abc'
  );
  assert.equal(
    buildSessionURL('/games/rankle', '?new=1&session=old', ''),
    '/games/rankle'
  );
});

test('resolveActiveClueTab prioritizes newly unlocked, then valid previous, then first unlocked secondary', () => {
  const onlyFirst = [
    { id: 'c0', locked: false },
    { id: 'c1', locked: true },
    { id: 'c2', locked: true },
  ];
  assert.equal(resolveActiveClueTab(onlyFirst, '', []), 'c0');

  const withSecondary = [
    { id: 'c0', locked: false },
    { id: 'c1', locked: false },
    { id: 'c2', locked: true },
  ];
  // Picks first unlocked secondary when no prevActiveID
  assert.equal(resolveActiveClueTab(withSecondary, '', []), 'c1');
  // Preserves valid previous active tab even if it is c0
  assert.equal(resolveActiveClueTab(withSecondary, 'c0', []), 'c0');
  // Falls back to first unlocked secondary if previous tab is locked or stale
  assert.equal(resolveActiveClueTab(withSecondary, 'c2', []), 'c1');
  assert.equal(resolveActiveClueTab(withSecondary, 'stale', []), 'c1');

  const threeUnlocked = [
    { id: 'c0', locked: false },
    { id: 'c1', locked: false },
    { id: 'c2', locked: false },
  ];
  // Newly unlocked overrides prevActiveID
  assert.equal(resolveActiveClueTab(threeUnlocked, 'c1', ['c2']), 'c2');
  // Multiple unlocked picks latest unlocked valid ID
  assert.equal(resolveActiveClueTab(threeUnlocked, 'c0', ['c1', 'c2']), 'c2');
  // Ignores unknown/locked IDs in unlockedIDs
  assert.equal(resolveActiveClueTab(withSecondary, 'c1', ['c2']), 'c1');

  // Empty / all locked
  assert.equal(resolveActiveClueTab([], 'c0', []), '');
  assert.equal(resolveActiveClueTab([{ id: 'c0', locked: true }], 'c0', []), '');
});

test('computeDropIndexFromMidpoints picks nearest unlocked slot and skips locked indices', () => {
  const midpoints = [50, 150, 250, 350, 450];
  const locked = new Set([1, 3]);

  assert.equal(computeDropIndexFromMidpoints(midpoints, 10, locked), 0);
  assert.equal(computeDropIndexFromMidpoints(midpoints, 90, locked), 0);
  // Over locked slot 1 (150): 140 closer to 50 -> 0; 160 closer to 250 -> 2
  assert.equal(computeDropIndexFromMidpoints(midpoints, 140, locked), 0);
  assert.equal(computeDropIndexFromMidpoints(midpoints, 160, locked), 2);
  assert.equal(computeDropIndexFromMidpoints(midpoints, 260, locked), 2);
  // Over locked slot 3 (350): 340 -> 2; 360 -> 4
  assert.equal(computeDropIndexFromMidpoints(midpoints, 340, locked), 2);
  assert.equal(computeDropIndexFromMidpoints(midpoints, 360, locked), 4);
  assert.equal(computeDropIndexFromMidpoints(midpoints, 999, locked), 4);

  // Array form & edge cases
  assert.equal(computeDropIndexFromMidpoints(midpoints, 240, [1, 3]), 2);
  assert.equal(computeDropIndexFromMidpoints(midpoints, Number.NaN, [0, 1]), 2);
  assert.equal(computeDropIndexFromMidpoints([], 100, []), -1);
  assert.equal(computeDropIndexFromMidpoints([50, 150], 100, [0, 1]), -1);
});

test('reorderUnlockedToSlot shifts unlocked items cleanly while pinning locked slots', () => {
  const order = ['A', 'LOCK1', 'B', 'LOCK3', 'C'];
  const locked = new Set([1, 3]);

  // Drag top unlocked item (0) to bottom unlocked slot (4)
  assert.deepEqual(reorderUnlockedToSlot(order, 0, 4, locked), ['B', 'LOCK1', 'C', 'LOCK3', 'A']);
  // Drag bottom unlocked item (4) to top unlocked slot (0)
  assert.deepEqual(reorderUnlockedToSlot(order, 4, 0, locked), ['C', 'LOCK1', 'A', 'LOCK3', 'B']);
  // Drag middle unlocked item (2) to top (0)
  assert.deepEqual(reorderUnlockedToSlot(order, 2, 0, locked), ['B', 'LOCK1', 'A', 'LOCK3', 'C']);

  // No-op when source or target is locked, equal, or out of bounds
  assert.deepEqual(reorderUnlockedToSlot(order, 1, 4, locked), order);
  assert.deepEqual(reorderUnlockedToSlot(order, 0, 3, locked), order);
  assert.deepEqual(reorderUnlockedToSlot(order, 2, 2, locked), order);
  assert.deepEqual(reorderUnlockedToSlot(order, -1, 2, locked), order);
  assert.deepEqual(reorderUnlockedToSlot(order, 0, 99, locked), order);

  // Without locked slots: standard splice-shift
  assert.deepEqual(reorderUnlockedToSlot(['k0', 'k1', 'k2', 'k3'], 0, 2, []), ['k1', 'k2', 'k0', 'k3']);
  // Input not mutated
  assert.deepEqual(order, ['A', 'LOCK1', 'B', 'LOCK3', 'C']);
});

test('diffBoardViews detects clues, cards, wire, keypad, order, and round transitions', () => {
  // 1. Cards elimination + clue unlock + score delta
  const prevCards = {
    session_id: 's1',
    round_index: 0,
    status: 'active',
    attempt: 0,
    score: 1000,
    clues: [
      { id: 'c0', locked: false },
      { id: 'c1', locked: true },
    ],
    options: [
      { key: 'opt_0', eliminated: false, feedback: '' },
      { key: 'opt_1', eliminated: false, feedback: '' },
    ],
  };
  const nextCards = {
    ...prevCards,
    attempt: 1,
    score: 800,
    clues: [
      { id: 'c0', locked: false },
      { id: 'c1', locked: false },
    ],
    options: [
      { key: 'opt_0', eliminated: true, feedback: 'cold' },
      { key: 'opt_1', eliminated: false, feedback: '' },
    ],
  };
  const eCards = diffBoardViews(prevCards, nextCards, { kind: 'guess', option_key: 'opt_0' });
  assert.equal(eCards.action_kind, 'guess');
  assert.equal(eCards.score_delta, -200);
  assert.deepEqual(eCards.unlocked_clue_ids, ['c1']);
  assert.equal(eCards.eliminated_key, 'opt_0');
  assert.equal(eCards.eliminated_tone, 'cold');
  assert.equal(eCards.exact_key, '');
  assert.equal(eCards.answer_key, '');
  assert.equal(eCards.round_outcome, '');
  assert.equal(eCards.round_changed, false);

  // Exact card win
  const winCards = {
    ...nextCards,
    status: 'won',
    round_revealed: true,
    options: [
      { key: 'opt_0', eliminated: true, feedback: 'cold' },
      { key: 'opt_1', eliminated: false, feedback: 'exact' },
    ],
  };
  const eWin = diffBoardViews(nextCards, winCards, { kind: 'guess', option_key: 'opt_1' });
  assert.equal(eWin.exact_key, 'opt_1');
  assert.equal(eWin.answer_key, '');
  assert.equal(eWin.round_outcome, 'won');
  assert.equal(eWin.status_changed, true);
  assert.equal(eWin.round_revealed, true);

  // Round loss reveals true answer with feedback="answer" (even if overall 5-round session status is "won")
  const lostFinalRound = {
    ...nextCards,
    status: 'won',
    round_count: 5,
    round_revealed: true,
    reveal: { score: 0, max_score: 1000 },
    options: [
      { key: 'opt_0', eliminated: true, feedback: 'warm' },
      { key: 'opt_1', eliminated: false, feedback: 'answer' },
    ],
  };
  const eLostRound = diffBoardViews(prevCards, lostFinalRound, { kind: 'guess', option_key: 'opt_0' });
  assert.equal(eLostRound.eliminated_key, 'opt_0');
  assert.equal(eLostRound.eliminated_tone, 'warm');
  assert.equal(eLostRound.exact_key, '');
  assert.equal(eLostRound.answer_key, 'opt_1');
  assert.equal(eLostRound.round_outcome, 'lost');

  // 2. Wire: newly locked + wrong dossiers + dossier clue unlock
  const prevWire = {
    session_id: 's2',
    round_index: 0,
    status: 'active',
    attempt: 0,
    score: 0,
    wire: {
      dossiers: [
        { key: 'd_0', locked: false, clues: [{ id: 'a0', locked: false }, { id: 'a1', locked: true }] },
        { key: 'd_1', locked: false, clues: [{ id: 'b0', locked: false }, { id: 'b1', locked: true }] },
      ],
    },
  };
  const nextWire = {
    session_id: 's2',
    round_index: 0,
    status: 'active',
    attempt: 1,
    score: 250,
    wire: {
      dossiers: [
        { key: 'd_0', locked: true, locked_to: 't_1', clues: [{ id: 'a0', locked: false }, { id: 'a1', locked: true }] },
        { key: 'd_1', locked: false, last_result: 'wrong', clues: [{ id: 'b0', locked: false }, { id: 'b1', locked: false }] },
      ],
    },
  };
  const eWire = diffBoardViews(prevWire, nextWire, { kind: 'guess' });
  assert.deepEqual(eWire.locked_keys, ['d_0']);
  assert.deepEqual(eWire.wrong_keys, ['d_1']);
  assert.deepEqual(eWire.unlocked_clue_ids, ['b1']);
  assert.equal(eWire.score_delta, 250);

  // 3. Keypad row reveal (1-based matching backend TurnEffect.RevealedRow, 0 when none)
  const prevKeypad = { session_id: 's3', round_index: 0, status: 'active', keypad: { rows: [[]] } };
  const nextKeypad = { session_id: 's3', round_index: 0, status: 'active', keypad: { rows: [[], [{ code: 'LULE', state: 'exact' }]] } };
  assert.equal(diffBoardViews(prevKeypad, nextKeypad, { kind: 'guess' }).revealed_row, 2);
  assert.equal(diffBoardViews(nextKeypad, nextKeypad, { kind: 'guess' }).revealed_row, 0);

  // 4. Order: newly locked, wrong feedback, and reordered_to_true on finish
  const prevOrder = {
    session_id: 's4',
    round_index: 0,
    status: 'active',
    attempt: 3,
    order: {
      items: [
        { key: 'k0', locked_slot: 1, feedback: 'locked' },
        { key: 'k1', locked_slot: 0, feedback: '' },
        { key: 'k2', locked_slot: 0, feedback: '' },
      ],
    },
  };
  const nextOrder = {
    session_id: 's4',
    round_index: 0,
    status: 'lost',
    attempt: 4,
    order: {
      items: [
        { key: 'k0', locked_slot: 1, feedback: 'locked' },
        { key: 'k2', locked_slot: 0, feedback: 'near' },
        { key: 'k1', locked_slot: 0, feedback: 'far' },
      ],
    },
  };
  const eOrder = diffBoardViews(prevOrder, nextOrder, { kind: 'guess', order: ['k0', 'k1', 'k2'] });
  assert.equal(eOrder.reordered_to_true, true);
  assert.deepEqual(eOrder.wrong_keys, ['k2', 'k1']);
  assert.equal(eOrder.status_changed, true);

  // 5. Round transition clears clue/card diff noise
  const eNextRound = diffBoardViews(
    { session_id: 's1', round_index: 0, status: 'active', round_revealed: true, clues: [{ id: 'old', locked: false }] },
    { session_id: 's1', round_index: 1, status: 'active', round_revealed: false, clues: [{ id: 'new', locked: false }] },
    { kind: 'next_round' }
  );
  assert.equal(eNextRound.round_changed, true);
  assert.deepEqual(eNextRound.unlocked_clue_ids, []);
});

test('inferRoundOutcome and resolveToastVariant distinguish win, loss, warm, cold, and info', () => {
  assert.equal(inferRoundOutcome({ status: 'active', round_revealed: false }), '');
  assert.equal(inferRoundOutcome({ status: 'won', round_count: 1 }), 'won');
  assert.equal(inferRoundOutcome({ status: 'lost', round_count: 1 }), 'lost');
  assert.equal(
    inferRoundOutcome({
      status: 'active',
      round_count: 5,
      round_revealed: true,
      options: [{ key: 'opt_0', feedback: 'answer' }],
      reveal: { score: 0 },
    }),
    'lost'
  );
  assert.equal(
    inferRoundOutcome({
      status: 'active',
      round_count: 5,
      round_revealed: true,
      options: [{ key: 'opt_0', feedback: 'exact' }],
      reveal: { score: 820 },
    }),
    'won'
  );

  assert.equal(resolveToastVariant({ status: 'won', notice: 'Solved' }, { round_outcome: 'won' }), 'success');
  assert.equal(resolveToastVariant({ status: 'lost', notice: 'Out of tries' }, { round_outcome: 'lost' }), 'error');
  assert.equal(resolveToastVariant({ status: 'active', notice: 'Warm miss' }, { eliminated_tone: 'warm' }), 'warn');
  assert.equal(resolveToastVariant({ status: 'active', notice: 'Cold miss' }, { eliminated_tone: 'cold' }), 'cold');
  assert.equal(
    resolveToastVariant({ status: 'active', notice: 'No matches' }, { wrong_keys: ['d_0'], locked_keys: [] }),
    'warn'
  );
  assert.equal(resolveToastVariant({ status: 'active', notice: 'Round 2 of 5' }, {}), 'info');
  assert.equal(resolveToastVariant({ status: 'active', notice: '' }, {}), 'default');
});
