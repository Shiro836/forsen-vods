// Pure deterministic live + VOD chat timeline, deduplication, and scroll engine.
// Zero DOM globals required at import time so it runs identically in browsers
// (ES module + globalThis.VodChatCore) and Node tests.

export const MAX_DOM_NODES = 160;
export const MAX_DOM_NODES_SCROLLED_UP = 400;
export const LRU_MAX_CHUNKS = 4;
export const PREFETCH_LEAD_MS = 45000;
export const SEEK_CONTEXT_COUNT = 40;
export const LIVE_TAIL_REFRESH_MS = 15000;
export const LIVE_BUFFER_MAX_MESSAGES = 2000;
export const RENDERED_KEY_CAP = 2000;
export const LATE_LIVE_WINDOW_MS = 10000;
export const BACKWARD_SEEK_TOLERANCE_MS = 1500;
export const CHAT_OFFSET_MIN_MS = -10000;
export const CHAT_OFFSET_MAX_MS = 10000;
export const CHAT_WIDTH_MIN_PX = 280;
export const CHAT_WIDTH_MAX_PX = 520;

export function clampChatWidthPx(px) {
  const n = Number(px);
  if (!Number.isFinite(n)) return 352;
  return Math.max(CHAT_WIDTH_MIN_PX, Math.min(CHAT_WIDTH_MAX_PX, Math.round(n)));
}

const URL_TOKEN_RE = /https?:\/\/[^\s<>"{}|\\^`[\]]+/gi;
const TRAILING_PUNCT_RE = /[.,!?;:'")\]}]+$/;

// Split plain text into safe text and http(s) link segments (zero HTML string building).
export function splitTextWithLinks(text) {
  if (typeof text !== 'string' || text.length === 0) return [];
  const out = [];
  const pushText = (val) => {
    if (!val) return;
    if (out.length > 0 && out[out.length - 1].type === 'text') {
      out[out.length - 1].value += val;
    } else {
      out.push({ type: 'text', value: val });
    }
  };

  URL_TOKEN_RE.lastIndex = 0;
  let cursor = 0;
  let match;
  while ((match = URL_TOKEN_RE.exec(text)) !== null) {
    const start = match.index;
    const rawMatch = match[0];
    if (start > cursor) {
      pushText(text.slice(cursor, start));
    }
    const cleanUrl = rawMatch.replace(TRAILING_PUNCT_RE, '');
    const trailing = rawMatch.slice(cleanUrl.length);
    let validHref = '';
    try {
      const parsed = new URL(cleanUrl);
      if ((parsed.protocol === 'http:' || parsed.protocol === 'https:') && parsed.hostname) {
        validHref = parsed.href;
      }
    } catch {
      validHref = '';
    }
    if (validHref) {
      out.push({ type: 'link', value: cleanUrl, href: validHref });
      if (trailing) {
        pushText(trailing);
      }
    } else {
      pushText(rawMatch);
    }
    cursor = start + rawMatch.length;
  }
  if (cursor < text.length) {
    pushText(text.slice(cursor));
  }
  return out;
}

export function clampChatOffsetMs(ms) {
  const n = Number(ms);
  if (!Number.isFinite(n)) return 0;
  return Math.max(CHAT_OFFSET_MIN_MS, Math.min(CHAT_OFFSET_MAX_MS, Math.round(n)));
}

export function applyChatOffsetMs(playheadMs, offsetMs) {
  const base = Number.isFinite(playheadMs) ? playheadMs : 0;
  return Math.max(0, Math.floor(base + clampChatOffsetMs(offsetMs)));
}

export const FALLBACK_COLORS = Object.freeze([
  '#ff6b6b',
  '#4ecdc4',
  '#45b7d1',
  '#f7b731',
  '#a55eea',
  '#26de81',
  '#fd9644',
  '#fc5c65',
  '#778ca3',
  '#2bcbba',
]);

export function formatChatTime(ms) {
  const total = Math.max(0, Math.floor((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  const pad = (n) => String(n).padStart(2, '0');
  return h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${m}:${pad(s)}`;
}

export function safeUserColor(hex, username, isLightTheme = false) {
  if (typeof hex === 'string' && /^#[0-9a-fA-F]{6}$/.test(hex)) {
    const r = parseInt(hex.slice(1, 3), 16);
    const g = parseInt(hex.slice(3, 5), 16);
    const b = parseInt(hex.slice(5, 7), 16);
    const lum = 0.2126 * r + 0.7152 * g + 0.7152 * 0 + 0.0722 * b;
    if (isLightTheme) {
      if (lum <= 145) return hex;
      const scale = 128 / Math.max(1, lum);
      const dr = Math.round(r * scale);
      const dg = Math.round(g * scale);
      const db = Math.round(b * scale);
      const toHex = (v) => Math.max(0, Math.min(255, v)).toString(16).padStart(2, '0');
      return `#${toHex(dr)}${toHex(dg)}${toHex(db)}`;
    }
    // Ensure dark colors remain legible against dark chat background.
    if (lum >= 62) return hex;
  }
  let hash = 0;
  const u = username || 'user';
  for (let i = 0; i < u.length; i += 1) {
    hash = (hash * 31 + u.charCodeAt(i)) | 0;
  }
  const fallback = FALLBACK_COLORS[Math.abs(hash) % FALLBACK_COLORS.length];
  if (isLightTheme) {
    return safeUserColor(fallback, '', true);
  }
  return fallback;
}

export function messageOffsetMs(msg) {
  if (!msg || typeof msg !== 'object') return 0;
  const raw = msg.t !== undefined ? msg.t : msg.offset_ms;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : 0;
}

export function normalizeUserId(id) {
  if (typeof id === 'string') return id.trim();
  if (typeof id === 'number' && Number.isFinite(id)) return String(id);
  return '';
}

// Strict immutable Twitch user-id match (never matches username strings).
export function isOwnMessage(msg, currentUserId) {
  const target = normalizeUserId(currentUserId);
  if (!target || !msg || typeof msg !== 'object') return false;
  const msgUid = normalizeUserId(msg.uid !== undefined ? msg.uid : msg.user_id);
  return msgUid !== '' && msgUid === target;
}

export function filterChatMessages(messages, query) {
  if (!Array.isArray(messages) || messages.length === 0) return [];
  const q = typeof query === 'string' ? query.trim().toLowerCase() : '';
  if (!q) return messages;
  return messages.filter((msg) => {
    if (!msg || typeof msg !== 'object') return false;
    const text = typeof msg.m === 'string' ? msg.m.toLowerCase() : '';
    if (text.includes(q)) return true;
    const sys = typeof msg.sys === 'string' ? msg.sys.toLowerCase() : '';
    return sys.includes(q);
  });
}

export function messageKey(msg) {
  if (!msg || typeof msg !== 'object') return '';
  if (typeof msg.id === 'string') {
    const trimmed = msg.id.trim();
    if (trimmed !== '') {
      return `id:${trimmed}`;
    }
  }
  const offset = messageOffsetMs(msg);
  const user =
    typeof msg.u === 'string'
      ? msg.u
      : typeof msg.login === 'string'
        ? msg.login
        : typeof msg.display_name === 'string'
          ? msg.display_name
          : '';
  const text =
    typeof msg.m === 'string'
      ? msg.m
      : typeof msg.text === 'string'
        ? msg.text
        : '';
  return `fb:${offset}|${user}|${text}`;
}

// Binary search returning index of first message with offset > targetMs.
export function upperBound(messages, targetMs) {
  let lo = 0;
  let hi = messages.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (messageOffsetMs(messages[mid]) <= targetMs) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

// Binary search returning index of first message with offset >= targetMs.
export function lowerBound(messages, targetMs) {
  let lo = 0;
  let hi = messages.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (messageOffsetMs(messages[mid]) < targetMs) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

// Merge two ascending-offset message arrays, deduplicating strictly by messageKey.
export function mergeSortedMessages(primary, secondary) {
  const a = Array.isArray(primary) ? primary : [];
  const b = Array.isArray(secondary) ? secondary : [];
  if (a.length === 0 && b.length === 0) return [];

  const out = [];
  const seen = new Set();
  let i = 0;
  let j = 0;

  const pushUnique = (msg) => {
    if (!msg || typeof msg !== 'object') return;
    const key = messageKey(msg);
    if (!key || seen.has(key)) return;
    seen.add(key);
    out.push(msg);
  };

  while (i < a.length && j < b.length) {
    if (messageOffsetMs(a[i]) <= messageOffsetMs(b[j])) {
      pushUnique(a[i]);
      i += 1;
    } else {
      pushUnique(b[j]);
      j += 1;
    }
  }
  while (i < a.length) {
    pushUnique(a[i]);
    i += 1;
  }
  while (j < b.length) {
    pushUnique(b[j]);
    j += 1;
  }
  return out;
}

export function resolveManifestUrl(cfg) {
  if (!cfg || typeof cfg !== 'object') return '';
  if (typeof cfg.chatManifestUrl === 'string' && cfg.chatManifestUrl.trim() !== '') {
    return cfg.chatManifestUrl.trim();
  }
  if (cfg.isLive && typeof cfg.archiveId === 'string' && cfg.archiveId.trim() !== '') {
    return `/media/archives/${encodeURIComponent(cfg.archiveId.trim())}/chat/manifest.json`;
  }
  return '';
}

export function mergeManifestEmotes(manifest, twitchEmoteById, incomingEmotes) {
  if (!manifest || !incomingEmotes || typeof incomingEmotes !== 'object') return 0;
  if (!manifest.emotes || typeof manifest.emotes !== 'object') {
    manifest.emotes = {};
  }
  let added = 0;
  for (const [code, meta] of Object.entries(incomingEmotes)) {
    if (!code || !meta || typeof meta !== 'object' || typeof meta.url !== 'string') continue;
    const prev = manifest.emotes[code];
    if (!prev || prev.url !== meta.url) {
      manifest.emotes[code] = meta;
      added += 1;
    }
    if (twitchEmoteById && meta.provider === 'twitch') {
      const match = meta.url.match(/\/emotes\/twitch\/([^/]+)\//);
      if (match) {
        twitchEmoteById.set(match[1], { code, ...meta });
      }
    }
  }
  return added;
}

// Decide how many leading DOM nodes to trim and whether to pin scroll to bottom.
// When scrolled up, trimming is deferred up to maxScrolledUpNodes to avoid visual jumps.
export function computeScrollTrimPlan({
  isUserScrolledUp = false,
  currentNodeCount = 0,
  maxNodes = MAX_DOM_NODES,
  maxScrolledUpNodes = MAX_DOM_NODES_SCROLLED_UP,
} = {}) {
  const safeCount = Math.max(0, Math.floor(currentNodeCount));
  const normalCap = Math.max(1, Math.floor(maxNodes));
  const scrolledCap = Math.max(normalCap, Math.floor(maxScrolledUpNodes));

  if (!isUserScrolledUp) {
    return {
      targetLimit: normalCap,
      trimCount: Math.max(0, safeCount - normalCap),
      pinToBottom: true,
    };
  }

  return {
    targetLimit: scrolledCap,
    trimCount: Math.max(0, safeCount - scrolledCap),
    pinToBottom: false,
  };
}

// Preserve the user's visual reading anchor when oldest nodes are trimmed from the top.
export function computeAdjustedScrollTop({
  scrollTop = 0,
  heightBeforeTrim = 0,
  heightAfterTrim = 0,
} = {}) {
  const removedHeight = Math.max(0, heightBeforeTrim - heightAfterTrim);
  return Math.max(0, scrollTop - removedHeight);
}

export function createChatTimeline(options = {}) {
  let bucketMs = options.bucketMs > 0 ? options.bucketMs : 300000;
  const maxChunks = options.maxChunks > 0 ? options.maxChunks : LRU_MAX_CHUNKS;
  const maxLiveMessages =
    options.maxLiveMessages > 0 ? options.maxLiveMessages : LIVE_BUFFER_MAX_MESSAGES;
  const seekContextCount =
    options.seekContextCount > 0 ? options.seekContextCount : SEEK_CONTEXT_COUNT;
  const renderedKeyCap =
    options.renderedKeyCap > 0 ? options.renderedKeyCap : RENDERED_KEY_CAP;
  const lateLiveWindowMs =
    options.lateLiveWindowMs >= 0 ? options.lateLiveWindowMs : LATE_LIVE_WINDOW_MS;
  const backwardSeekToleranceMs =
    options.backwardSeekToleranceMs >= 0
      ? options.backwardSeekToleranceMs
      : BACKWARD_SEEK_TOLERANCE_MS;

  // LRU chunk cache: chunkIndex -> { chunkIndex, messages, fetchedAt }
  const chunkCache = new Map();
  // Live SSE messages kept sorted ascending by messageOffsetMs.
  const liveMessages = [];
  const liveKeys = new Set();

  // Bounded FIFO set of recently rendered message keys for strict dedup across SSE + chunks.
  const renderedKeys = new Set();
  const renderedOrder = [];
  let renderedHead = 0;

  let needsSeekReset = true;
  let activeChunkIdx = -1;
  let lastCursorMs = -1;
  let highestRenderedMs = -1;

  function recordRenderedKey(key) {
    if (!key || renderedKeys.has(key)) return;
    renderedKeys.add(key);
    renderedOrder.push(key);
    while (renderedKeys.size > renderedKeyCap && renderedHead < renderedOrder.length) {
      const oldest = renderedOrder[renderedHead];
      renderedHead += 1;
      renderedKeys.delete(oldest);
    }
    if (renderedHead > 512 && renderedHead * 2 >= renderedOrder.length) {
      renderedOrder.splice(0, renderedHead);
      renderedHead = 0;
    }
  }

  function resetRenderedTracking() {
    renderedKeys.clear();
    renderedOrder.length = 0;
    renderedHead = 0;
    highestRenderedMs = -1;
  }

  function touchChunkLRU(idx, entry) {
    chunkCache.delete(idx);
    chunkCache.set(idx, entry);
    while (chunkCache.size > maxChunks) {
      const oldestKey = chunkCache.keys().next().value;
      chunkCache.delete(oldestKey);
    }
  }

  function setChunk(idx, messages, fetchedAt = Date.now()) {
    const safeMsgs = Array.isArray(messages) ? messages : [];
    const entry = { chunkIndex: idx, messages: safeMsgs, fetchedAt };
    touchChunkLRU(idx, entry);
    return entry;
  }

  function getChunk(idx) {
    const entry = chunkCache.get(idx);
    if (!entry) return null;
    touchChunkLRU(idx, entry);
    return entry;
  }

  function hasChunk(idx) {
    return chunkCache.has(idx);
  }

  function ingestLiveMessages(messages) {
    if (!Array.isArray(messages) || messages.length === 0) {
      return { added: 0, totalBuffered: liveMessages.length };
    }
    let added = 0;
    for (const msg of messages) {
      if (!msg || typeof msg !== 'object') continue;
      const key = messageKey(msg);
      if (!key || liveKeys.has(key)) continue;
      liveKeys.add(key);

      const offset = messageOffsetMs(msg);
      if (
        liveMessages.length === 0 ||
        offset >= messageOffsetMs(liveMessages[liveMessages.length - 1])
      ) {
        liveMessages.push(msg);
      } else {
        const insertAt = upperBound(liveMessages, offset);
        liveMessages.splice(insertAt, 0, msg);
      }
      added += 1;
    }

    if (liveMessages.length > maxLiveMessages) {
      const dropCount = liveMessages.length - maxLiveMessages;
      const dropped = liveMessages.splice(0, dropCount);
      for (const msg of dropped) {
        liveKeys.delete(messageKey(msg));
      }
    }

    return { added, totalBuffered: liveMessages.length };
  }

  function getLiveMessagesForChunk(chunkIdx) {
    if (liveMessages.length === 0) return [];
    const startMs = chunkIdx * bucketMs;
    const endMs = (chunkIdx + 1) * bucketMs;
    const lo = lowerBound(liveMessages, startMs);
    if (lo >= liveMessages.length) return [];
    const hi = lowerBound(liveMessages, endMs);
    if (hi <= lo) return [];
    return liveMessages.slice(lo, hi);
  }

  function getMergedChunkMessages(chunkIdx) {
    const chunkEntry = chunkCache.get(chunkIdx);
    const chunkMsgs = chunkEntry ? chunkEntry.messages : [];
    const liveSlice = getLiveMessagesForChunk(chunkIdx);
    if (liveSlice.length === 0) return chunkMsgs;
    if (chunkMsgs.length === 0) return liveSlice;
    return mergeSortedMessages(chunkMsgs, liveSlice);
  }

  function hasPendingLiveAfter(timeMs) {
    if (liveMessages.length === 0) return false;
    return messageOffsetMs(liveMessages[liveMessages.length - 1]) > timeMs;
  }

  function markSeekReset() {
    needsSeekReset = true;
  }

  function advance(targetTimeMs) {
    const timeMs = Math.max(0, Number.isFinite(targetTimeMs) ? targetTimeMs : 0);
    const targetChunkIdx = Math.max(0, Math.floor(timeMs / bucketMs));

    if (!needsSeekReset) {
      const jumpedBackward =
        lastCursorMs >= 0 && timeMs < lastCursorMs - backwardSeekToleranceMs;
      const skippedChunks = activeChunkIdx >= 0 && targetChunkIdx > activeChunkIdx + 1;
      if (jumpedBackward || skippedChunks) {
        needsSeekReset = true;
      }
    }

    if (needsSeekReset) {
      const hasChunkData = chunkCache.has(targetChunkIdx);
      const merged = getMergedChunkMessages(targetChunkIdx);
      const endIdx = upperBound(merged, timeMs);

      if (!hasChunkData && endIdx === 0) {
        return { mode: 'waiting', messages: [], targetChunkIdx };
      }

      let slice = merged.slice(Math.max(0, endIdx - seekContextCount), endIdx);

      // If near the beginning of a chunk, borrow trailing context from the previous cached chunk.
      if (
        slice.length < seekContextCount &&
        targetChunkIdx > 0 &&
        (chunkCache.has(targetChunkIdx - 1) || getLiveMessagesForChunk(targetChunkIdx - 1).length > 0)
      ) {
        const prevMerged = getMergedChunkMessages(targetChunkIdx - 1);
        const need = seekContextCount - slice.length;
        const prevSlice = prevMerged.slice(Math.max(0, prevMerged.length - need));
        slice = mergeSortedMessages(prevSlice, slice);
      }

      resetRenderedTracking();
      for (const msg of slice) {
        recordRenderedKey(messageKey(msg));
        const t = messageOffsetMs(msg);
        if (t > highestRenderedMs) highestRenderedMs = t;
      }

      activeChunkIdx = targetChunkIdx;
      lastCursorMs = timeMs;
      needsSeekReset = false;
      return { mode: 'reset', messages: slice, targetChunkIdx };
    }

    const fromChunk = activeChunkIdx >= 0 ? activeChunkIdx : targetChunkIdx;
    const out = [];

    for (let c = fromChunk; c <= targetChunkIdx; c += 1) {
      const chunkEntry = chunkCache.get(c);
      const chunkMsgs = chunkEntry ? chunkEntry.messages : [];
      const liveSlice = getLiveMessagesForChunk(c);

      const chunkCandidates = [];
      if (chunkMsgs.length > 0) {
        const chunkFloor = highestRenderedMs >= 0 ? highestRenderedMs : 0;
        const s = lowerBound(chunkMsgs, chunkFloor);
        const e = upperBound(chunkMsgs, timeMs);
        for (let i = s; i < e; i += 1) {
          const msg = chunkMsgs[i];
          const key = messageKey(msg);
          if (key && !renderedKeys.has(key)) {
            chunkCandidates.push(msg);
          }
        }
      }

      const liveCandidates = [];
      if (liveSlice.length > 0) {
        const liveFloor =
          highestRenderedMs >= 0 ? Math.max(0, highestRenderedMs - lateLiveWindowMs) : 0;
        const s = lowerBound(liveSlice, liveFloor);
        const e = upperBound(liveSlice, timeMs);
        for (let i = s; i < e; i += 1) {
          const msg = liveSlice[i];
          const key = messageKey(msg);
          if (key && !renderedKeys.has(key)) {
            liveCandidates.push(msg);
          }
        }
      }

      const batch =
        chunkCandidates.length === 0
          ? liveCandidates
          : liveCandidates.length === 0
            ? chunkCandidates
            : mergeSortedMessages(chunkCandidates, liveCandidates);

      for (const msg of batch) {
        const key = messageKey(msg);
        if (!key || renderedKeys.has(key)) continue;
        recordRenderedKey(key);
        const t = messageOffsetMs(msg);
        if (t > highestRenderedMs) highestRenderedMs = t;
        out.push(msg);
      }
    }

    activeChunkIdx = targetChunkIdx;
    if (timeMs > lastCursorMs) {
      lastCursorMs = timeMs;
    }

    if (out.length === 0) {
      return { mode: 'noop', messages: [], targetChunkIdx };
    }
    return { mode: 'append', messages: out, targetChunkIdx };
  }

  return {
    getBucketMs: () => bucketMs,
    setBucketMs: (ms) => {
      if (ms > 0) bucketMs = ms;
    },
    hasChunk,
    getChunk,
    setChunk,
    ingestLiveMessages,
    getLiveMessagesForChunk,
    getMergedChunkMessages,
    hasPendingLiveAfter,
    markSeekReset,
    advance,
    getLiveBufferLength: () => liveMessages.length,
    getActiveChunkIndex: () => activeChunkIdx,
    needsSeekReset: () => needsSeekReset,
  };
}

export const VodChatCore = Object.freeze({
  MAX_DOM_NODES,
  MAX_DOM_NODES_SCROLLED_UP,
  LRU_MAX_CHUNKS,
  PREFETCH_LEAD_MS,
  SEEK_CONTEXT_COUNT,
  LIVE_TAIL_REFRESH_MS,
  LIVE_BUFFER_MAX_MESSAGES,
  RENDERED_KEY_CAP,
  LATE_LIVE_WINDOW_MS,
  BACKWARD_SEEK_TOLERANCE_MS,
  CHAT_OFFSET_MIN_MS,
  CHAT_OFFSET_MAX_MS,
  CHAT_WIDTH_MIN_PX,
  CHAT_WIDTH_MAX_PX,
  FALLBACK_COLORS,
  splitTextWithLinks,
  clampChatOffsetMs,
  clampChatWidthPx,
  applyChatOffsetMs,
  formatChatTime,
  safeUserColor,
  messageOffsetMs,
  normalizeUserId,
  isOwnMessage,
  filterChatMessages,
  messageKey,
  upperBound,
  lowerBound,
  mergeSortedMessages,
  resolveManifestUrl,
  mergeManifestEmotes,
  computeScrollTrimPlan,
  computeAdjustedScrollTop,
  createChatTimeline,
});

if (typeof globalThis !== 'undefined') {
  globalThis.VodChatCore = VodChatCore;
}
