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
