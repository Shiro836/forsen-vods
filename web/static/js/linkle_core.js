// Pure, zero-DOM game board FSM helpers for BAJ Games (Linkle).
// Tested offline via `node --test web/static/js/linkle_core.test.mjs`.

const ISO_DATE_RE = /^(\d{4})-(\d{2})-(\d{2})$/;
const SHORT_MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

function parseUTCDateISO(iso) {
  if (typeof iso !== 'string') return null;
  const match = ISO_DATE_RE.exec(iso.trim());
  if (!match) return null;

  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const base = new Date(Date.UTC(year, month - 1, day));
  if (
    base.getUTCFullYear() !== year ||
    base.getUTCMonth() !== month - 1 ||
    base.getUTCDate() !== day
  ) {
    return null;
  }
  return { year, month, day };
}

/**
 * Convert a UTC YYYY-MM-DD base date plus an integer day offset into YYYY-MM-DD.
 * Uses pure UTC calendar arithmetic so local DST transitions never skew days.
 */
export function dayOffsetToISO(minDateISO, dayOffset) {
  const parsed = parseUTCDateISO(minDateISO);
  if (!parsed) return '';

  const offset = Number.isFinite(Number(dayOffset)) ? Math.trunc(Number(dayOffset)) : 0;
  const shifted = new Date(Date.UTC(parsed.year, parsed.month - 1, parsed.day + offset));
  const y = String(shifted.getUTCFullYear()).padStart(4, '0');
  const m = String(shifted.getUTCMonth() + 1).padStart(2, '0');
  const d = String(shifted.getUTCDate()).padStart(2, '0');
  return `${y}-${m}-${d}`;
}

/**
 * Build evenly spaced month/year tick labels (e.g. "Nov 25", "Feb 26") across [0, maxDay].
 */
export function buildTimelineTicks(minDateISO, maxDay, count = 5) {
  const parsed = parseUTCDateISO(minDateISO);
  if (!parsed) return [];

  const span = Number.isFinite(Number(maxDay)) ? Math.max(0, Math.trunc(Number(maxDay))) : 0;
  const n = Number.isFinite(Number(count)) ? Math.trunc(Number(count)) : 5;
  if (n <= 0) return [];

  const formatTick = (day) => {
    const shifted = new Date(Date.UTC(parsed.year, parsed.month - 1, parsed.day + day));
    const mon = SHORT_MONTHS[shifted.getUTCMonth()];
    const yy = String(shifted.getUTCFullYear() % 100).padStart(2, '0');
    return { day, label: `${mon} ${yy}` };
  };

  if (n === 1 || span === 0) {
    return [formatTick(0)];
  }

  const ticks = [];
  const seenDays = new Set();
  for (let i = 0; i < n; i++) {
    const day = Math.round((i * span) / (n - 1));
    if (seenDays.has(day)) continue;
    seenDays.add(day);
    ticks.push(formatTick(day));
  }
  return ticks;
}

/**
 * Clamp a day index into the inclusive [min, max] range.
 */
export function clampDay(day, min, max) {
  const lo = Number.isFinite(Number(min)) ? Math.trunc(Number(min)) : 0;
  const hi = Number.isFinite(Number(max)) ? Math.trunc(Number(max)) : lo;
  const low = Math.min(lo, hi);
  const high = Math.max(lo, hi);
  const val = Number.isFinite(Number(day)) ? Math.trunc(Number(day)) : low;
  if (val < low) return low;
  if (val > high) return high;
  return val;
}

/**
 * Create an immutable WireGrid state seeded with permanently locked pairs.
 * lockedPairs: Record<dossierKey, targetKey>
 */
export function createWireState(lockedPairs = {}) {
  const locked = {};
  const pairs = {};
  if (lockedPairs && typeof lockedPairs === 'object') {
    for (const [dk, tk] of Object.entries(lockedPairs)) {
      if (dk && tk) {
        locked[dk] = tk;
        pairs[dk] = tk;
      }
    }
  }
  return { locked, pairs };
}

/**
 * Assign a dossier to a target in WireGrid while enforcing locked pairs and 1-to-1 uniqueness.
 * Pass empty/null targetKey to clear an unlocked dossier's draft assignment.
 */
export function assignWire(state, dossierKey, targetKey) {
  const base = state && typeof state === 'object' ? state : createWireState();
  const locked = { ...(base.locked || {}) };
  const pairs = { ...(base.pairs || {}) };

  if (!dossierKey || Object.prototype.hasOwnProperty.call(locked, dossierKey)) {
    return { locked, pairs };
  }

  if (!targetKey) {
    delete pairs[dossierKey];
    return { locked, pairs };
  }

  // Reject targets already permanently locked by another dossier.
  for (const [lockedDossier, lockedTarget] of Object.entries(locked)) {
    if (lockedTarget === targetKey && lockedDossier !== dossierKey) {
      return { locked, pairs };
    }
  }

  // Enforce 1-to-1: remove any previous unlocked dossier mapped to this target.
  for (const [existingDossier, existingTarget] of Object.entries(pairs)) {
    if (
      existingTarget === targetKey &&
      existingDossier !== dossierKey &&
      !Object.prototype.hasOwnProperty.call(locked, existingDossier)
    ) {
      delete pairs[existingDossier];
    }
  }

  pairs[dossierKey] = targetKey;
  return { locked, pairs };
}

/**
 * Clear all unlocked draft wire assignments while keeping locked pairs intact.
 */
export function clearWireDraft(state) {
  const locked = state && state.locked ? { ...state.locked } : {};
  return { locked, pairs: { ...locked } };
}

/**
 * Return true iff every dossier in requiredDossiers has a distinct non-empty target.
 */
export function isWireComplete(state, requiredDossiers) {
  if (!state || !state.pairs || !Array.isArray(requiredDossiers) || requiredDossiers.length === 0) {
    return false;
  }
  const seenTargets = new Set();
  for (const dk of requiredDossiers) {
    const tk = state.pairs[dk];
    if (!tk || seenTargets.has(tk)) {
      return false;
    }
    seenTargets.add(tk);
  }
  return true;
}

/**
 * Create an empty Emote-le draft selection array.
 */
export function createKeypadDraft(maxSize = 3) {
  void maxSize;
  return [];
}

/**
 * Toggle an emote code in the active keypad draft up to maxSize unique codes.
 */
export function toggleKeypadCode(draft, code, maxSize = 3) {
  const current = Array.isArray(draft) ? [...draft] : [];
  if (!code || typeof code !== 'string') {
    return current;
  }
  const limit = Number.isFinite(Number(maxSize)) && Number(maxSize) > 0 ? Math.trunc(Number(maxSize)) : 3;
  const idx = current.indexOf(code);
  if (idx >= 0) {
    current.splice(idx, 1);
    return current;
  }
  if (current.length >= limit) {
    return current;
  }
  current.push(code);
  return current;
}

function toLockedIndexSet(lockedIndices) {
  if (lockedIndices instanceof Set) return lockedIndices;
  if (Array.isArray(lockedIndices)) return new Set(lockedIndices);
  return new Set();
}

/**
 * Swap two unlocked indices in an OrderList keys array.
 */
export function swapOrderItems(keys, lockedIndices, idxA, idxB) {
  const next = Array.isArray(keys) ? [...keys] : [];
  const locked = toLockedIndexSet(lockedIndices);
  const a = Math.trunc(Number(idxA));
  const b = Math.trunc(Number(idxB));

  if (
    !Number.isInteger(a) ||
    !Number.isInteger(b) ||
    a === b ||
    a < 0 ||
    b < 0 ||
    a >= next.length ||
    b >= next.length ||
    locked.has(a) ||
    locked.has(b)
  ) {
    return next;
  }

  const tmp = next[a];
  next[a] = next[b];
  next[b] = tmp;
  return next;
}

/**
 * Move an unlocked item up (delta < 0) or down (delta > 0), skipping over locked slots.
 */
export function moveOrderItem(keys, lockedIndices, idx, delta) {
  const next = Array.isArray(keys) ? [...keys] : [];
  const locked = toLockedIndexSet(lockedIndices);
  const start = Math.trunc(Number(idx));
  const step = Math.sign(Number(delta));

  if (
    !Number.isInteger(start) ||
    start < 0 ||
    start >= next.length ||
    step === 0 ||
    Number.isNaN(step) ||
    locked.has(start)
  ) {
    return next;
  }

  let target = start + step;
  while (target >= 0 && target < next.length && locked.has(target)) {
    target += step;
  }
  if (target < 0 || target >= next.length) {
    return next;
  }

  return swapOrderItems(next, locked, start, target);
}

/**
 * Format a 0..1 emote share fraction into a whole percentage string (e.g. "34%").
 */
export function formatSharePct(share) {
  const n = Number(share);
  if (!Number.isFinite(n) || n <= 0) return '';
  return `${Math.round(Math.min(1, n) * 100)}%`;
}

/**
 * Build a canonical session URL by setting `session`, stripping `new`, and preserving
 * other query parameters (`mode`, `entity`, `filter`, etc.).
 */
export function buildSessionURL(pathname, search, sessionID) {
  const basePath = typeof pathname === 'string' ? pathname : '';
  const params = new URLSearchParams(typeof search === 'string' ? search : '');
  params.delete('new');
  const sid = typeof sessionID === 'string' ? sessionID.trim() : '';
  if (sid) {
    params.set('session', sid);
  } else {
    params.delete('session');
  }
  const qs = params.toString();
  return qs ? `${basePath}?${qs}` : basePath;
}

/**
 * Pick the active clue tab ID:
 * 1. Focus a newly unlocked clue if present.
 * 2. Otherwise preserve `prevActiveID` if it is still unlocked.
 * 3. Otherwise pick the first unlocked secondary clue (index > 0), falling back to the first unlocked clue.
 */
export function resolveActiveClueTab(clues, prevActiveID, unlockedIDs = []) {
  if (!Array.isArray(clues) || clues.length === 0) return '';
  const unlocked = clues.filter((c) => c && !c.locked && typeof c.id === 'string' && c.id.length > 0);
  if (unlocked.length === 0) return '';

  const unlockedSet = new Set(unlocked.map((c) => c.id));
  if (Array.isArray(unlockedIDs)) {
    for (let i = unlockedIDs.length - 1; i >= 0; i--) {
      const id = unlockedIDs[i];
      if (typeof id === 'string' && unlockedSet.has(id)) {
        return id;
      }
    }
  }

  if (typeof prevActiveID === 'string' && unlockedSet.has(prevActiveID)) {
    return prevActiveID;
  }

  for (let i = 1; i < clues.length; i++) {
    const c = clues[i];
    if (c && !c.locked && typeof c.id === 'string' && c.id.length > 0) {
      return c.id;
    }
  }

  return unlocked[0].id;
}

/**
 * Compute the best unlocked drop slot index from item vertical midpoints, skipping locked slots.
 */
export function computeDropIndexFromMidpoints(midpointsY, pointerY, lockedIndices) {
  if (!Array.isArray(midpointsY) || midpointsY.length === 0) return -1;
  const locked = toLockedIndexSet(lockedIndices);
  const py = Number(pointerY);

  let bestIdx = -1;
  let bestDist = Infinity;

  for (let i = 0; i < midpointsY.length; i++) {
    if (locked.has(i)) continue;
    const mid = Number(midpointsY[i]);
    if (!Number.isFinite(mid)) continue;
    if (!Number.isFinite(py)) return i;
    const dist = Math.abs(py - mid);
    if (dist < bestDist) {
      bestDist = dist;
      bestIdx = i;
    }
  }

  return bestIdx;
}

/**
 * Move an unlocked item from `fromIdx` to `toIdx`, shifting other unlocked items cleanly
 * while pinning every locked slot in place.
 */
export function reorderUnlockedToSlot(order, fromIdx, toIdx, lockedSet) {
  const next = Array.isArray(order) ? [...order] : [];
  const locked = toLockedIndexSet(lockedSet);
  const from = Math.trunc(Number(fromIdx));
  const to = Math.trunc(Number(toIdx));

  if (
    next.length === 0 ||
    !Number.isInteger(from) ||
    !Number.isInteger(to) ||
    from === to ||
    from < 0 ||
    to < 0 ||
    from >= next.length ||
    to >= next.length ||
    locked.has(from) ||
    locked.has(to)
  ) {
    return next;
  }

  const unlockedIndices = [];
  const unlockedItems = [];
  for (let i = 0; i < next.length; i++) {
    if (!locked.has(i)) {
      unlockedIndices.push(i);
      unlockedItems.push(next[i]);
    }
  }

  const uFrom = unlockedIndices.indexOf(from);
  const uTo = unlockedIndices.indexOf(to);
  if (uFrom < 0 || uTo < 0 || uFrom === uTo) {
    return next;
  }

  const [moved] = unlockedItems.splice(uFrom, 1);
  unlockedItems.splice(uTo, 0, moved);

  for (let j = 0; j < unlockedIndices.length; j++) {
    next[unlockedIndices[j]] = unlockedItems[j];
  }
  return next;
}

function collectOrderLockedKeys(orderView) {
  const set = new Set();
  if (!orderView || typeof orderView !== 'object') return set;
  if (Array.isArray(orderView.items)) {
    for (const item of orderView.items) {
      if (item && Number(item.locked_slot) > 0 && item.key) {
        set.add(item.key);
      }
    }
  }
  if (orderView.locked_keys && typeof orderView.locked_keys === 'object') {
    for (const key of Object.values(orderView.locked_keys)) {
      if (typeof key === 'string' && key) {
        set.add(key);
      }
    }
  }
  return set;
}

/**
 * Infer the current round's binary outcome ("won" | "lost" | "") from a PublicBoardView.
 */
export function inferRoundOutcome(view) {
  if (!view || typeof view !== 'object') return '';
  const isRevealed = Boolean(view.round_revealed) || (view.status && view.status !== 'active');
  if (!isRevealed) return '';

  if (Array.isArray(view.options) && view.options.length > 0) {
    if (view.options.some((opt) => opt && opt.feedback === 'exact')) {
      return 'won';
    }
    if (view.options.some((opt) => opt && opt.feedback === 'answer')) {
      return 'lost';
    }
  }

  if (Number(view.round_count || 0) > 1 && view.reveal) {
    return Number(view.reveal.score || 0) > 0 ? 'won' : 'lost';
  }
  if (view.status === 'won' || view.status === 'lost') {
    return view.status;
  }
  if (view.reveal) {
    return Number(view.reveal.score || 0) > 0 ? 'won' : 'lost';
  }
  return '';
}

/**
 * Resolve semantic toast bar styling variant from the latest view and turn effect.
 */
export function resolveToastVariant(view, effect = null) {
  if (!view || typeof view !== 'object') return 'default';
  const outcome = (effect && effect.round_outcome) || inferRoundOutcome(view);
  if (outcome === 'won') return 'success';
  if (outcome === 'lost') return 'error';
  if (effect && effect.eliminated_tone === 'warm') return 'warn';
  if (effect && effect.eliminated_tone === 'cold') return 'cold';
  if (
    effect &&
    Array.isArray(effect.wrong_keys) &&
    effect.wrong_keys.length > 0 &&
    (!Array.isArray(effect.locked_keys) || effect.locked_keys.length === 0)
  ) {
    return 'warn';
  }
  if (view.notice) return 'info';
  return 'default';
}

/**
 * Pure client fallback matching the backend TurnEffect shape by diffing two PublicBoardView snapshots.
 */
export function diffBoardViews(prevView, nextView, action = null) {
  const actionKind = action && typeof action.kind === 'string' ? action.kind : '';
  const effect = {
    action_kind: actionKind,
    round_changed: false,
    round_revealed: false,
    status_changed: false,
    round_outcome: '',
    score_delta: 0,
    unlocked_clue_ids: [],
    eliminated_key: '',
    eliminated_tone: '',
    exact_key: '',
    answer_key: '',
    locked_keys: [],
    wrong_keys: [],
    revealed_row: 0,
    reordered_to_true: false,
  };

  if (!nextView || typeof nextView !== 'object') {
    return effect;
  }

  const hasPrev = Boolean(prevView && typeof prevView === 'object');
  const prevScore = hasPrev ? Number(prevView.score || 0) : 0;
  const nextScore = Number(nextView.score || 0);
  effect.score_delta = nextScore - prevScore;

  if (hasPrev) {
    effect.round_changed =
      (prevView.session_id !== undefined &&
        nextView.session_id !== undefined &&
        prevView.session_id !== nextView.session_id) ||
      prevView.round_index !== nextView.round_index ||
      actionKind === 'next_round';
    effect.status_changed = prevView.status !== nextView.status;
  }

  effect.round_revealed = Boolean(nextView.round_revealed) && !(hasPrev && prevView.round_revealed);
  effect.round_outcome = inferRoundOutcome(nextView);

  if (effect.round_changed) {
    return effect;
  }

  // 1. Newly unlocked clues (top-level clue deck + wire dossiers)
  const unlockedSet = new Set();
  if (hasPrev && Array.isArray(nextView.clues)) {
    const prevClues = new Map();
    if (Array.isArray(prevView.clues)) {
      for (const c of prevView.clues) {
        if (c && c.id) prevClues.set(c.id, Boolean(c.locked));
      }
    }
    for (const c of nextView.clues) {
      if (!c || !c.id || c.locked) continue;
      if (prevClues.get(c.id) === true || !prevClues.has(c.id)) {
        unlockedSet.add(c.id);
      }
    }
  }
  if (hasPrev && nextView.wire && Array.isArray(nextView.wire.dossiers)) {
    const prevDossierClues = new Map();
    if (prevView.wire && Array.isArray(prevView.wire.dossiers)) {
      for (const d of prevView.wire.dossiers) {
        if (!d || !Array.isArray(d.clues)) continue;
        for (const c of d.clues) {
          if (c && c.id) prevDossierClues.set(`${d.key}:${c.id}`, Boolean(c.locked));
        }
      }
    }
    for (const d of nextView.wire.dossiers) {
      if (!d || !Array.isArray(d.clues)) continue;
      for (const c of d.clues) {
        if (!c || !c.id || c.locked) continue;
        const mapKey = `${d.key}:${c.id}`;
        if (prevDossierClues.get(mapKey) === true || !prevDossierClues.has(mapKey)) {
          unlockedSet.add(c.id);
        }
      }
    }
  }
  effect.unlocked_clue_ids = Array.from(unlockedSet);

  // 2. Cards (options): eliminated_key, eliminated_tone, exact_key, and answer_key
  if (Array.isArray(nextView.options)) {
    const prevOpts = new Map();
    const nextOpts = new Map();
    if (hasPrev && Array.isArray(prevView.options)) {
      for (const opt of prevView.options) {
        if (opt && opt.key) prevOpts.set(opt.key, opt);
      }
    }
    const newlyEliminated = [];
    const newlyExact = [];
    for (const opt of nextView.options) {
      if (!opt || !opt.key) continue;
      nextOpts.set(opt.key, opt);
      const prevOpt = prevOpts.get(opt.key);
      if (opt.eliminated && !(prevOpt && prevOpt.eliminated)) {
        newlyEliminated.push(opt.key);
      }
      if (opt.feedback === 'exact' && !(prevOpt && prevOpt.feedback === 'exact')) {
        newlyExact.push(opt.key);
      }
      if (opt.feedback === 'answer' && !effect.answer_key) {
        effect.answer_key = opt.key;
      }
    }
    const preferredKey = action && typeof action.option_key === 'string' ? action.option_key : '';
    if (preferredKey && newlyEliminated.includes(preferredKey)) {
      effect.eliminated_key = preferredKey;
    } else if (newlyEliminated.length > 0) {
      effect.eliminated_key = newlyEliminated[0];
    }
    if (effect.eliminated_key) {
      const fb = nextOpts.get(effect.eliminated_key)?.feedback || '';
      if (fb === 'warm' || fb === 'cold') {
        effect.eliminated_tone = fb;
      }
    }
    if (preferredKey && newlyExact.includes(preferredKey)) {
      effect.exact_key = preferredKey;
    } else if (newlyExact.length > 0) {
      effect.exact_key = newlyExact[0];
    }
  }

  const attemptAdvanced = hasPrev && Number(nextView.attempt || 0) > Number(prevView.attempt || 0);
  const isGuessTurn = actionKind === 'guess' || attemptAdvanced;

  // 3. Wire: newly locked and wrong dossier keys
  if (nextView.wire && Array.isArray(nextView.wire.dossiers)) {
    const prevDossiers = new Map();
    if (hasPrev && prevView.wire && Array.isArray(prevView.wire.dossiers)) {
      for (const d of prevView.wire.dossiers) {
        if (d && d.key) prevDossiers.set(d.key, d);
      }
    }
    for (const d of nextView.wire.dossiers) {
      if (!d || !d.key) continue;
      const prevD = prevDossiers.get(d.key);
      if (d.locked && !(prevD && prevD.locked)) {
        effect.locked_keys.push(d.key);
      } else if (!d.locked && isGuessTurn && d.last_result === 'wrong') {
        effect.wrong_keys.push(d.key);
      }
    }
  }

  // 4. Order: newly locked, wrong feedback, and reordered_to_true on finish
  if (nextView.order && Array.isArray(nextView.order.items)) {
    const prevLocked = hasPrev ? collectOrderLockedKeys(prevView.order) : new Set();
    const nextLocked = collectOrderLockedKeys(nextView.order);

    for (const item of nextView.order.items) {
      if (!item || !item.key) continue;
      const isLockedNow = nextLocked.has(item.key);
      if (isLockedNow && !prevLocked.has(item.key)) {
        effect.locked_keys.push(item.key);
      } else if (
        !isLockedNow &&
        isGuessTurn &&
        (item.feedback === 'near' || item.feedback === 'far' || item.feedback === 'wrong')
      ) {
        effect.wrong_keys.push(item.key);
      }
    }

    if (hasPrev && prevView.status === 'active' && nextView.status !== 'active') {
      const submittedOrder =
        action && Array.isArray(action.order) && action.order.length > 0
          ? action.order
          : action && Array.isArray(action.order_keys) && action.order_keys.length > 0
            ? action.order_keys
            : Array.isArray(prevView.order?.items)
              ? prevView.order.items.map((it) => it.key)
              : [];
      const nextOrder = nextView.order.items.map((it) => it.key);
      if (
        submittedOrder.length !== nextOrder.length ||
        nextOrder.some((k, idx) => submittedOrder[idx] !== k)
      ) {
        effect.reordered_to_true = true;
      }
    }
  }

  // 5. Keypad: newly appended row number (1-based matching backend TurnEffect.RevealedRow, 0 when none)
  if (nextView.keypad && Array.isArray(nextView.keypad.rows)) {
    const prevLen = hasPrev && prevView.keypad && Array.isArray(prevView.keypad.rows)
      ? prevView.keypad.rows.length
      : 0;
    const nextLen = nextView.keypad.rows.length;
    if (nextLen > prevLen) {
      effect.revealed_row = nextLen;
    }
  }

  return effect;
}
