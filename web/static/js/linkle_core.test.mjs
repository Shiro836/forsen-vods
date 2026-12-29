import assert from 'node:assert/strict';
import test from 'node:test';

import {
  assignWire,
  buildTimelineTicks,
  clampDay,
  clearWireDraft,
  createKeypadDraft,
  createWireState,
  dayOffsetToISO,
  formatSharePct,
  isWireComplete,
  moveOrderItem,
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
