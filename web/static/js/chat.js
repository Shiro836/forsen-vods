// 60fps windowed Twitch + 7TV/BTTV/FFZ synced chat replay engine.
// Uses pure DOM APIs (ZERO innerHTML) to eliminate XSS risk and caps live DOM
// nodes at 160 for silky performance during high-velocity chat spam.

const MAX_DOM_NODES = 160;
const LRU_MAX_CHUNKS = 4;
const PREFETCH_LEAD_MS = 45000;
const SEEK_CONTEXT_COUNT = 40;
const LIVE_TAIL_REFRESH_MS = 15000;

const FALLBACK_COLORS = [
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
];

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

function formatChatTime(ms) {
  const total = Math.max(0, Math.floor((ms || 0) / 1000));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  const pad = (n) => String(n).padStart(2, '0');
  return h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${m}:${pad(s)}`;
}

function safeUserColor(hex, username) {
  if (typeof hex === 'string' && /^#[0-9a-fA-F]{6}$/.test(hex)) {
    // Ensure dark colors remain legible against #18181b dark chat background.
    const r = parseInt(hex.slice(1, 3), 16);
    const g = parseInt(hex.slice(3, 5), 16);
    const b = parseInt(hex.slice(5, 7), 16);
    const lum = 0.2126 * r + 0.7152 * g + 0.0722 * b;
    if (lum >= 62) return hex;
  }
  let hash = 0;
  const u = username || 'user';
  for (let i = 0; i < u.length; i += 1) {
    hash = (hash * 31 + u.charCodeAt(i)) | 0;
  }
  return FALLBACK_COLORS[Math.abs(hash) % FALLBACK_COLORS.length];
}

// Binary search returning index of first message with t > targetMs.
function upperBound(messages, targetMs) {
  let lo = 0;
  let hi = messages.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (messages[mid].t <= targetMs) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

function initChat() {
  const cfg = readConfig();
  const shell = document.getElementById('vod-app');
  const viewport = document.getElementById('chat-viewport');
  const listEl = document.getElementById('chat-messages');
  const statusEl = document.getElementById('chat-status-badge');
  const resumeBtn = document.getElementById('btn-chat-resume');
  const toggleChatBtn = document.getElementById('btn-toggle-chat');
  const closeChatBtn = document.getElementById('btn-close-chat');

  if (!cfg || !viewport || !listEl) return;

  // Sidebar collapse toggle works even if chat manifest is unavailable.
  const setChatCollapsed = (collapsed) => {
    shell?.classList.toggle('is-chat-collapsed', collapsed);
    toggleChatBtn?.setAttribute('aria-expanded', String(!collapsed));
  };
  toggleChatBtn?.addEventListener('click', () => {
    setChatCollapsed(!shell?.classList.contains('is-chat-collapsed'));
  });
  closeChatBtn?.addEventListener('click', () => setChatCollapsed(true));

  if (!cfg.chatManifestUrl) {
    const empty = document.createElement('p');
    empty.className = 'chat-empty-note';
    empty.textContent = 'No chat archive is available for this VOD.';
    listEl.appendChild(empty);
    return;
  }

  let manifest = null;
  let bucketMs = cfg.chatBucketMs || 300000;
  let chunkCount = cfg.chatChunkCount || 0;
  const twitchEmoteById = new Map();

  // LRU chunk cache: chunkIndex -> { messages: [], fetchedAt: number }
  const chunkCache = new Map();
  const inFlight = new Map();
  let activeAbort = null;

  let currentTimeMs = 0;
  let activeChunkIdx = -1;
  let nextMsgIdx = 0;
  let needsSeekReset = true;
  let isUserScrolledUp = false;
  let rafId = 0;
  let dirty = true;

  function indexManifest(m) {
    manifest = m;
    if (m.bucket_ms > 0) bucketMs = m.bucket_ms;
    if (typeof m.chunk_count === 'number' && m.chunk_count >= 0) {
      chunkCount = m.chunk_count;
    }
    twitchEmoteById.clear();
    if (m.emotes && typeof m.emotes === 'object') {
      for (const [code, meta] of Object.entries(m.emotes)) {
        if (meta && meta.provider === 'twitch' && typeof meta.url === 'string') {
          const match = meta.url.match(/\/emotes\/twitch\/([^/]+)\//);
          if (match) {
            twitchEmoteById.set(match[1], { code, ...meta });
          }
        }
      }
    }
    if (statusEl) {
      statusEl.textContent = `${chunkCount} chunk${chunkCount === 1 ? '' : 's'}`;
    }
  }

  async function fetchManifest() {
    try {
      const res = await fetch(cfg.chatManifestUrl, { cache: cfg.isLive ? 'no-store' : 'default' });
      if (!res.ok) return;
      const data = await res.json();
      indexManifest(data);
      dirty = true;
    } catch {
      if (statusEl && !manifest) statusEl.textContent = 'Unavailable';
    }
  }

  function touchLRU(idx, entry) {
    chunkCache.delete(idx);
    chunkCache.set(idx, entry);
    while (chunkCache.size > LRU_MAX_CHUNKS) {
      const oldestKey = chunkCache.keys().next().value;
      chunkCache.delete(oldestKey);
    }
  }

  function chunkURL(idx) {
    return `/vod/${encodeURIComponent(cfg.archiveId)}/chat/${idx}`;
  }

  async function loadChunk(idx, signal, forceReload = false) {
    if (idx < 0) return null;
    if (!cfg.isLive && chunkCount > 0 && idx >= chunkCount) return null;

    if (!forceReload && chunkCache.has(idx)) {
      const cached = chunkCache.get(idx);
      const isLiveTail = cfg.isLive && idx >= Math.max(0, chunkCount - 1);
      if (!isLiveTail || Date.now() - cached.fetchedAt < LIVE_TAIL_REFRESH_MS) {
        touchLRU(idx, cached);
        return cached;
      }
    }

    if (inFlight.has(idx)) {
      return inFlight.get(idx);
    }

    const req = (async () => {
      try {
        const res = await fetch(chunkURL(idx), {
          signal,
          cache: cfg.isLive ? 'no-store' : 'default',
        });
        if (!res.ok) {
          return null;
        }
        const data = await res.json();
        const messages = Array.isArray(data.messages) ? data.messages : [];
        const entry = { chunkIndex: idx, messages, fetchedAt: Date.now() };
        touchLRU(idx, entry);
        dirty = true;
        return entry;
      } catch (err) {
        if (err && err.name === 'AbortError') return null;
        return null;
      } finally {
        inFlight.delete(idx);
      }
    })();

    inFlight.set(idx, req);
    return req;
  }

  function createEmoteImg(url, code, provider, width, height, isZeroWidth) {
    const img = document.createElement('img');
    img.className = isZeroWidth ? 'chat-emote emote-zw' : 'chat-emote';
    img.src = url;
    img.alt = code;
    img.title = provider ? `${code} (${provider})` : code;
    img.loading = 'lazy';
    img.decoding = 'async';
    if (width > 0 && height > 0) {
      img.width = Math.min(112, width);
      img.height = Math.min(56, height);
    }
    return img;
  }

  function appendWordTokens(parent, textSegment, emotesMap) {
    if (!textSegment) return;
    // Preserve exact spacing between tokens.
    const tokens = textSegment.split(/(\s+)/);
    let lastNonSpaceNode = parent.lastElementChild;

    for (let i = 0; i < tokens.length; i += 1) {
      const tok = tokens[i];
      if (!tok) continue;
      if (/^\s+$/.test(tok)) {
        // Defer single space if next token is a zero-width emote.
        const nextTok = tokens[i + 1];
        const nextMeta = nextTok && emotesMap ? emotesMap[nextTok] : null;
        if (nextMeta && nextMeta.zero_width && lastNonSpaceNode && lastNonSpaceNode.classList.contains('chat-emote-unit')) {
          continue;
        }
        parent.appendChild(document.createTextNode(tok));
        continue;
      }

      const meta = emotesMap ? emotesMap[tok] : null;
      if (meta && meta.url) {
        if (meta.zero_width && lastNonSpaceNode && lastNonSpaceNode.classList.contains('chat-emote-unit')) {
          // Wrap previous base emote in a relative stack container if not already stacked.
          let stack = lastNonSpaceNode;
          if (!stack.classList.contains('emote-stack')) {
            const wrapper = document.createElement('span');
            wrapper.className = 'emote-stack chat-emote-unit';
            stack.replaceWith(wrapper);
            wrapper.appendChild(stack);
            stack = wrapper;
            lastNonSpaceNode = stack;
          }
          const zwImg = createEmoteImg(meta.url, tok, meta.provider, meta.width, meta.height, true);
          stack.appendChild(zwImg);
        } else {
          const img = createEmoteImg(meta.url, tok, meta.provider, meta.width, meta.height, false);
          img.classList.add('chat-emote-unit');
          parent.appendChild(img);
          lastNonSpaceNode = img;
        }
      } else {
        parent.appendChild(document.createTextNode(tok));
        lastNonSpaceNode = null;
      }
    }
  }

  function renderMessageNode(msg) {
    const row = document.createElement('div');
    row.className = msg.sys ? 'chat-msg is-system' : 'chat-msg';

    if (msg.sys) {
      const sysEl = document.createElement('span');
      sysEl.className = 'chat-msg-sys-banner';
      sysEl.textContent = msg.sys;
      row.appendChild(sysEl);
    }

    const tsBtn = document.createElement('button');
    tsBtn.type = 'button';
    tsBtn.className = 'chat-ts';
    tsBtn.textContent = formatChatTime(msg.t);
    tsBtn.setAttribute('aria-label', `Seek to ${formatChatTime(msg.t)}`);
    tsBtn.dataset.seekMs = String(msg.t || 0);
    row.appendChild(tsBtn);

    const badgesMap = manifest?.badges || {};
    if (Array.isArray(msg.b) && msg.b.length > 0) {
      const badgesSpan = document.createElement('span');
      badgesSpan.className = 'chat-badges';
      for (const bKey of msg.b) {
        const bUrl = badgesMap[bKey];
        if (!bUrl) continue;
        const img = document.createElement('img');
        img.className = 'chat-badge';
        img.src = bUrl;
        img.alt = bKey.split('/')[0] || 'badge';
        img.title = bKey;
        img.width = 18;
        img.height = 18;
        img.loading = 'lazy';
        img.decoding = 'async';
        badgesSpan.appendChild(img);
      }
      if (badgesSpan.childNodes.length > 0) {
        row.appendChild(badgesSpan);
      }
    }

    const userSpan = document.createElement('span');
    userSpan.className = 'chat-user';
    userSpan.style.color = safeUserColor(msg.c, msg.u);
    userSpan.textContent = msg.u || 'anonymous';
    row.appendChild(userSpan);

    const isAction = msg.type === 'action';
    const sep = document.createElement('span');
    sep.className = 'chat-sep';
    sep.textContent = isAction ? ' ' : ':';
    row.appendChild(sep);

    const textSpan = document.createElement('span');
    textSpan.className = isAction ? 'chat-text is-action' : 'chat-text';
    if (isAction) {
      textSpan.style.color = safeUserColor(msg.c, msg.u);
    }

    const rawText = typeof msg.m === 'string' ? msg.m : '';
    const emotesMap = manifest?.emotes || {};
    const te = Array.isArray(msg.te) && msg.te.length > 0 ? msg.te : null;

    if (!te) {
      appendWordTokens(textSpan, rawText, emotesMap);
    } else {
      // Go uses Unicode rune indices for te ranges; Array.from aligns JS code points 1:1.
      const chars = Array.from(rawText);
      const sorted = te
        .filter((r) => Array.isArray(r) && r.length === 3 && r[0] >= 0 && r[1] >= r[0] && r[1] < chars.length)
        .sort((a, b) => a[0] - b[0]);

      let cursor = 0;
      for (const [start, end, emoteId] of sorted) {
        if (start < cursor) continue;
        if (start > cursor) {
          appendWordTokens(textSpan, chars.slice(cursor, start).join(''), emotesMap);
        }
        const code = chars.slice(start, end + 1).join('');
        const mirrored = emotesMap[code] || twitchEmoteById.get(String(emoteId));
        if (mirrored && mirrored.url) {
          const img = createEmoteImg(mirrored.url, code, mirrored.provider || 'twitch', mirrored.width, mirrored.height, false);
          img.classList.add('chat-emote-unit');
          textSpan.appendChild(img);
        } else {
          textSpan.appendChild(document.createTextNode(code));
        }
        cursor = end + 1;
      }
      if (cursor < chars.length) {
        appendWordTokens(textSpan, chars.slice(cursor).join(''), emotesMap);
      }
    }

    row.appendChild(textSpan);
    return row;
  }

  function appendMessagesBatch(messages, fromIdx, toIdx) {
    if (toIdx <= fromIdx) return;
    const start = Math.max(fromIdx, toIdx - MAX_DOM_NODES);
    const frag = document.createDocumentFragment();
    for (let i = start; i < toIdx; i += 1) {
      frag.appendChild(renderMessageNode(messages[i]));
    }
    listEl.appendChild(frag);

    // Strictly cap live DOM nodes in the same animation frame.
    while (listEl.childElementCount > MAX_DOM_NODES) {
      listEl.removeChild(listEl.firstElementChild);
    }

    if (!isUserScrolledUp) {
      viewport.scrollTop = viewport.scrollHeight;
    }
  }

  function ensureChunksForTime(timeMs) {
    const chunkIdx = Math.max(0, Math.floor(timeMs / bucketMs));
    const signal = activeAbort ? activeAbort.signal : undefined;

    if (!chunkCache.has(chunkIdx)) {
      loadChunk(chunkIdx, signal);
    } else if (cfg.isLive && chunkIdx >= Math.max(0, chunkCount - 1)) {
      const cached = chunkCache.get(chunkIdx);
      if (cached && Date.now() - cached.fetchedAt >= LIVE_TAIL_REFRESH_MS) {
        loadChunk(chunkIdx, signal, true);
      }
    }

    // Prefetch next chunk within 45s of chunk boundary.
    const posInBucket = timeMs - chunkIdx * bucketMs;
    if (posInBucket >= bucketMs - PREFETCH_LEAD_MS) {
      const nextIdx = chunkIdx + 1;
      if (cfg.isLive || chunkCount === 0 || nextIdx < chunkCount) {
        if (!chunkCache.has(nextIdx)) {
          loadChunk(nextIdx, signal);
        }
      }
    }
  }

  function renderFrame() {
    rafId = 0;
    if (!dirty || !manifest) return;
    dirty = false;

    const targetChunkIdx = Math.max(0, Math.floor(currentTimeMs / bucketMs));
    ensureChunksForTime(currentTimeMs);

    const chunk = chunkCache.get(targetChunkIdx);
    if (!chunk) return;

    if (needsSeekReset || targetChunkIdx !== activeChunkIdx) {
      // Handle sequential rollover cleanly without wiping chat history.
      if (!needsSeekReset && targetChunkIdx === activeChunkIdx + 1) {
        const prevChunk = chunkCache.get(activeChunkIdx);
        if (prevChunk && nextMsgIdx < prevChunk.messages.length) {
          appendMessagesBatch(prevChunk.messages, nextMsgIdx, prevChunk.messages.length);
        }
        activeChunkIdx = targetChunkIdx;
        nextMsgIdx = 0;
      } else {
        // Random seek: binary search & render preceding context window.
        listEl.textContent = '';
        activeChunkIdx = targetChunkIdx;
        const endIdx = upperBound(chunk.messages, currentTimeMs);
        const startIdx = Math.max(0, endIdx - SEEK_CONTEXT_COUNT);
        appendMessagesBatch(chunk.messages, startIdx, endIdx);
        nextMsgIdx = endIdx;
        needsSeekReset = false;
        return;
      }
    }

    const endIdx = upperBound(chunk.messages, currentTimeMs);
    if (endIdx > nextMsgIdx) {
      appendMessagesBatch(chunk.messages, nextMsgIdx, endIdx);
      nextMsgIdx = endIdx;
    } else if (endIdx < nextMsgIdx) {
      // Time moved backwards without a seek event.
      needsSeekReset = true;
      scheduleRender();
    }
  }

  function scheduleRender() {
    dirty = true;
    if (!rafId) {
      rafId = window.requestAnimationFrame(renderFrame);
    }
  }

  // Event delegation for clicking any chat timestamp to seek the video.
  listEl.addEventListener('click', (evt) => {
    const btn = evt.target instanceof HTMLElement ? evt.target.closest('.chat-ts') : null;
    if (!btn) return;
    const seekMs = Number(btn.dataset.seekMs);
    if (Number.isFinite(seekMs)) {
      window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: seekMs } }));
    }
  });

  // Track user scroll position passively so we never fight manual reading.
  viewport.addEventListener('scroll', () => {
    const distanceFromBottom = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight;
    const scrolledUp = distanceFromBottom > 48;
    if (scrolledUp !== isUserScrolledUp) {
      isUserScrolledUp = scrolledUp;
      if (resumeBtn) resumeBtn.hidden = !scrolledUp;
    }
  }, { passive: true });

  resumeBtn?.addEventListener('click', () => {
    isUserScrolledUp = false;
    resumeBtn.hidden = true;
    viewport.scrollTop = viewport.scrollHeight;
  });

  window.addEventListener('vod:timeupdate', (evt) => {
    const ms = evt.detail?.currentTimeMs;
    if (!Number.isFinite(ms)) return;
    currentTimeMs = ms;
    scheduleRender();
  });

  window.addEventListener('vod:seeked', (evt) => {
    const ms = evt.detail?.currentTimeMs;
    if (!Number.isFinite(ms)) return;
    currentTimeMs = ms;
    needsSeekReset = true;
    if (activeAbort) activeAbort.abort();
    activeAbort = new AbortController();
    scheduleRender();
  });

  // Boot chat engine.
  activeAbort = new AbortController();
  fetchManifest().then(() => {
    scheduleRender();
  });

  if (cfg.isLive) {
    window.setInterval(fetchManifest, 60000);
  }
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initChat);
} else {
  initChat();
}
