// 60fps windowed Twitch + 7TV/BTTV/FFZ synced chat replay & real-time live SSE engine.
// Uses pure DOM APIs (ZERO innerHTML) to eliminate XSS risk, streams live IRC messages
// smoothly over /sse?topic=chat&archive_id=... in sync with the video playhead, and
// preserves 5-minute gzip chunk loading for DVR rewind and VOD archival.

const LIVE_TICK_MS = 100;
const CHUNK_RETRY_BACKOFF_MS = 5000;
const MANIFEST_RETRY_MS = 5000;
const LIVE_MANIFEST_REFRESH_MS = 60000;

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

function initChat(core) {
  const cfg = readConfig();
  const shell = document.getElementById('vod-app');
  const viewport = document.getElementById('chat-viewport');
  const listEl = document.getElementById('chat-messages');
  const statusEl = document.getElementById('chat-status-badge');
  const resumeBtn = document.getElementById('btn-chat-resume');
  const toggleChatBtn = document.getElementById('btn-toggle-chat');
  const closeChatBtn = document.getElementById('btn-close-chat');
  const video = document.getElementById('vod-video');

  if (!cfg || !viewport || !listEl || !core) return;

  // Sidebar collapse toggle works even if chat manifest is unavailable.
  const setChatCollapsed = (collapsed) => {
    shell?.classList.toggle('is-chat-collapsed', collapsed);
    toggleChatBtn?.setAttribute('aria-expanded', String(!collapsed));
  };
  toggleChatBtn?.addEventListener('click', () => {
    setChatCollapsed(!shell?.classList.contains('is-chat-collapsed'));
  });
  closeChatBtn?.addEventListener('click', () => setChatCollapsed(true));

  const manifestUrl = core.resolveManifestUrl(cfg);
  if (!manifestUrl && !cfg.isLive) {
    const empty = document.createElement('p');
    empty.className = 'chat-empty-note';
    empty.textContent = 'No chat archive is available for this VOD.';
    listEl.appendChild(empty);
    return;
  }

  let bucketMs = cfg.chatBucketMs || 300000;
  let chunkCount = cfg.chatChunkCount || 0;
  let manifestLoaded = false;
  let lastManifestAttemptAt = 0;
  let liveConnected = false;
  let liveConnecting = Boolean(cfg.isLive && cfg.archiveId);
  let manifest = cfg.isLive
    ? { version: 1, bucket_ms: bucketMs, chunk_count: chunkCount, badges: {}, emotes: {} }
    : null;

  const twitchEmoteById = new Map();
  const timeline = core.createChatTimeline({
    bucketMs,
    isLive: Boolean(cfg.isLive),
  });

  const inFlight = new Map();
  const chunkRetryAfter = new Map();
  let activeAbort = null;
  let liveEventSource = null;
  let liveTickTimer = 0;
  let manifestIntervalId = 0;

  let currentTimeMs = 0;
  let isUserScrolledUp = false;
  let rafId = 0;
  let dirty = true;

  function updateStatusBadge() {
    if (!statusEl) return;
    if (cfg.isLive) {
      if (liveConnected) {
        statusEl.textContent = 'Live';
      } else if (liveConnecting) {
        statusEl.textContent = 'Connecting…';
      } else {
        statusEl.textContent = 'Reconnecting…';
      }
      return;
    }
    if (manifestLoaded) {
      statusEl.textContent = `${chunkCount} chunk${chunkCount === 1 ? '' : 's'}`;
    } else if (!manifest) {
      statusEl.textContent = 'Unavailable';
    }
  }

  function indexManifest(incoming) {
    if (!incoming || typeof incoming !== 'object') return;
    const prevEmotes = manifest?.emotes ? { ...manifest.emotes } : {};
    const prevBadges = manifest?.badges ? { ...manifest.badges } : {};

    manifest = {
      version: incoming.version || 1,
      bucket_ms: incoming.bucket_ms > 0 ? incoming.bucket_ms : bucketMs,
      chunk_count: typeof incoming.chunk_count === 'number' ? incoming.chunk_count : chunkCount,
      badges: { ...prevBadges, ...(incoming.badges && typeof incoming.badges === 'object' ? incoming.badges : {}) },
      emotes: prevEmotes,
    };

    if (manifest.bucket_ms > 0) {
      bucketMs = manifest.bucket_ms;
      timeline.setBucketMs(bucketMs);
    }
    if (typeof manifest.chunk_count === 'number' && manifest.chunk_count >= 0) {
      chunkCount = manifest.chunk_count;
    }

    twitchEmoteById.clear();
    // Re-index existing emotes first, then overlay freshly fetched manifest emotes.
    core.mergeManifestEmotes(manifest, twitchEmoteById, prevEmotes);
    if (incoming.emotes && typeof incoming.emotes === 'object') {
      core.mergeManifestEmotes(manifest, twitchEmoteById, incoming.emotes);
    }

    manifestLoaded = true;
    updateStatusBadge();
  }

  async function fetchManifest() {
    if (!manifestUrl) return;
    lastManifestAttemptAt = Date.now();
    try {
      const res = await fetch(manifestUrl, { cache: cfg.isLive ? 'no-store' : 'default' });
      if (!res.ok) {
        updateStatusBadge();
        return;
      }
      const data = await res.json();
      indexManifest(data);
      scheduleRender();
    } catch {
      updateStatusBadge();
    }
  }

  function chunkURL(idx) {
    const base = `/vod/${encodeURIComponent(cfg.archiveId)}/chat/${idx}`;
    if (!cfg.isLive && cfg.chatVersion) {
      return `${base}?v=${encodeURIComponent(String(cfg.chatVersion))}`;
    }
    return base;
  }

  async function loadChunk(idx, signal, forceReload = false) {
    if (idx < 0) return null;
    if (!cfg.isLive && chunkCount > 0 && idx >= chunkCount) return null;

    if (!forceReload && timeline.hasChunk(idx)) {
      const cached = timeline.getChunk(idx);
      const isLiveTail = cfg.isLive && idx >= Math.max(0, chunkCount - 1);
      if (!isLiveTail || Date.now() - cached.fetchedAt < core.LIVE_TAIL_REFRESH_MS) {
        return cached;
      }
    }

    if (!forceReload && Date.now() < (chunkRetryAfter.get(idx) || 0)) {
      return null;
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
          chunkRetryAfter.set(idx, Date.now() + CHUNK_RETRY_BACKOFF_MS);
          return null;
        }
        const data = await res.json();
        const messages = Array.isArray(data.messages) ? data.messages : [];
        const wasUncached = !timeline.hasChunk(idx);
        const entry = timeline.setChunk(idx, messages, Date.now());
        chunkRetryAfter.delete(idx);

        // If the first chunk load completes shortly after a live SSE message already rendered,
        // backfill the preceding seek context cleanly while preserving SSE dedup.
        const currentChunkIdx = Math.max(0, Math.floor(currentTimeMs / bucketMs));
        if (
          wasUncached &&
          idx === currentChunkIdx &&
          messages.length > 0 &&
          listEl.childElementCount < core.SEEK_CONTEXT_COUNT &&
          !isUserScrolledUp
        ) {
          timeline.markSeekReset();
        }
        scheduleRender();
        return entry;
      } catch (err) {
        if (err && err.name === 'AbortError') return null;
        chunkRetryAfter.set(idx, Date.now() + CHUNK_RETRY_BACKOFF_MS);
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
        if (
          nextMeta &&
          nextMeta.zero_width &&
          lastNonSpaceNode &&
          lastNonSpaceNode.classList.contains('chat-emote-unit')
        ) {
          continue;
        }
        parent.appendChild(document.createTextNode(tok));
        continue;
      }

      const meta = emotesMap ? emotesMap[tok] : null;
      if (meta && meta.url) {
        if (
          meta.zero_width &&
          lastNonSpaceNode &&
          lastNonSpaceNode.classList.contains('chat-emote-unit')
        ) {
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

    const offsetMs = core.messageOffsetMs(msg);
    const tsBtn = document.createElement('button');
    tsBtn.type = 'button';
    tsBtn.className = 'chat-ts';
    tsBtn.textContent = core.formatChatTime(offsetMs);
    tsBtn.setAttribute('aria-label', `Seek to ${core.formatChatTime(offsetMs)}`);
    tsBtn.dataset.seekMs = String(offsetMs);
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
    userSpan.style.color = core.safeUserColor(msg.c, msg.u);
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
      textSpan.style.color = core.safeUserColor(msg.c, msg.u);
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
          const img = createEmoteImg(
            mirrored.url,
            code,
            mirrored.provider || 'twitch',
            mirrored.width,
            mirrored.height,
            false,
          );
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

  function trimToNormalCapAndPin() {
    while (listEl.childElementCount > core.MAX_DOM_NODES) {
      listEl.removeChild(listEl.firstElementChild);
    }
    viewport.scrollTop = viewport.scrollHeight;
  }

  function appendMessages(messages) {
    if (!Array.isArray(messages) || messages.length === 0) return;

    const cap = isUserScrolledUp ? core.MAX_DOM_NODES_SCROLLED_UP : core.MAX_DOM_NODES;
    const start = Math.max(0, messages.length - cap);
    const frag = document.createDocumentFragment();
    for (let i = start; i < messages.length; i += 1) {
      frag.appendChild(renderMessageNode(messages[i]));
    }
    listEl.appendChild(frag);

    const plan = core.computeScrollTrimPlan({
      isUserScrolledUp,
      currentNodeCount: listEl.childElementCount,
    });

    if (plan.trimCount > 0) {
      if (isUserScrolledUp) {
        // Measure scroll height before and after removing oldest top nodes so reading never jumps.
        const heightBeforeTrim = viewport.scrollHeight;
        const scrollTopBeforeTrim = viewport.scrollTop;
        for (let i = 0; i < plan.trimCount && listEl.firstElementChild; i += 1) {
          listEl.removeChild(listEl.firstElementChild);
        }
        const heightAfterTrim = viewport.scrollHeight;
        viewport.scrollTop = core.computeAdjustedScrollTop({
          scrollTop: scrollTopBeforeTrim,
          heightBeforeTrim,
          heightAfterTrim,
        });
      } else {
        for (let i = 0; i < plan.trimCount && listEl.firstElementChild; i += 1) {
          listEl.removeChild(listEl.firstElementChild);
        }
      }
    }

    if (plan.pinToBottom) {
      viewport.scrollTop = viewport.scrollHeight;
    }
  }

  function ensureChunksForTime(timeMs) {
    const chunkIdx = Math.max(0, Math.floor(timeMs / bucketMs));
    const signal = activeAbort ? activeAbort.signal : undefined;

    if (!timeline.hasChunk(chunkIdx)) {
      loadChunk(chunkIdx, signal);
    } else if (cfg.isLive && chunkIdx >= Math.max(0, chunkCount - 1)) {
      const cached = timeline.getChunk(chunkIdx);
      if (cached && Date.now() - cached.fetchedAt >= core.LIVE_TAIL_REFRESH_MS) {
        loadChunk(chunkIdx, signal, true);
      }
    }

    // Prefetch next chunk within 45s of chunk boundary.
    const posInBucket = timeMs - chunkIdx * bucketMs;
    if (posInBucket >= bucketMs - core.PREFETCH_LEAD_MS) {
      const nextIdx = chunkIdx + 1;
      if (cfg.isLive || chunkCount === 0 || nextIdx < chunkCount) {
        if (!timeline.hasChunk(nextIdx)) {
          loadChunk(nextIdx, signal);
        }
      }
    }
  }

  function syncPlayheadFromVideo() {
    if (!video) return false;
    const t = video.currentTime;
    if (!Number.isFinite(t) || t < 0) return false;
    const ms = Math.floor(t * 1000);
    if (ms !== currentTimeMs) {
      currentTimeMs = ms;
      return true;
    }
    return false;
  }

  function renderFrame() {
    rafId = 0;
    if (!dirty) return;
    if (!manifest && !cfg.isLive) return;
    dirty = false;

    ensureChunksForTime(currentTimeMs);

    const step = timeline.advance(currentTimeMs);
    if (step.mode === 'reset') {
      listEl.textContent = '';
      appendMessages(step.messages);
    } else if (step.mode === 'append') {
      appendMessages(step.messages);
    }
  }

  function scheduleRender() {
    dirty = true;
    if (!rafId) {
      rafId = window.requestAnimationFrame(renderFrame);
    }
  }

  function startLiveTicker() {
    if (!cfg.isLive || liveTickTimer || document.hidden) return;
    liveTickTimer = window.setInterval(() => {
      if (document.hidden || (video && (video.paused || video.ended))) {
        stopLiveTicker();
        return;
      }
      const moved = syncPlayheadFromVideo();
      if (moved || timeline.hasPendingLiveAfter(Math.max(0, currentTimeMs - 200))) {
        scheduleRender();
      }
    }, LIVE_TICK_MS);
  }

  function stopLiveTicker() {
    if (!liveTickTimer) return;
    window.clearInterval(liveTickTimer);
    liveTickTimer = 0;
  }

  function connectLiveChatSSE() {
    if (!cfg.isLive || !cfg.archiveId || typeof EventSource !== 'function') return;
    if (liveEventSource) {
      liveEventSource.close();
      liveEventSource = null;
    }

    liveConnecting = true;
    updateStatusBadge();

    const url = `/sse?topic=chat&archive_id=${encodeURIComponent(cfg.archiveId)}`;
    const es = new EventSource(url);
    liveEventSource = es;

    es.addEventListener('open', () => {
      liveConnected = true;
      liveConnecting = false;
      updateStatusBadge();
    });

    es.addEventListener('error', () => {
      liveConnected = false;
      liveConnecting = false;
      updateStatusBadge();
    });

    es.addEventListener('chat.messages', (evt) => {
      let payload;
      try {
        payload = JSON.parse(evt.data || '{}');
      } catch {
        return;
      }

      if (payload.emotes && manifest) {
        core.mergeManifestEmotes(manifest, twitchEmoteById, payload.emotes);
      }

      if (Array.isArray(payload.messages) && payload.messages.length > 0) {
        timeline.ingestLiveMessages(payload.messages);
        syncPlayheadFromVideo();
        scheduleRender();
      }

      if (!manifestLoaded && Date.now() - lastManifestAttemptAt >= MANIFEST_RETRY_MS) {
        fetchManifest();
      }
    });
  }

  function cleanup() {
    stopLiveTicker();
    if (manifestIntervalId) {
      window.clearInterval(manifestIntervalId);
      manifestIntervalId = 0;
    }
    if (liveEventSource) {
      liveEventSource.close();
      liveEventSource = null;
    }
    if (activeAbort) {
      activeAbort.abort();
      activeAbort = null;
    }
    if (rafId) {
      window.cancelAnimationFrame(rafId);
      rafId = 0;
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
  viewport.addEventListener(
    'scroll',
    () => {
      const distanceFromBottom = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight;
      const scrolledUp = distanceFromBottom > 48;
      if (scrolledUp !== isUserScrolledUp) {
        isUserScrolledUp = scrolledUp;
        if (resumeBtn) resumeBtn.hidden = !scrolledUp;
        if (!scrolledUp) {
          trimToNormalCapAndPin();
        }
      }
    },
    { passive: true },
  );

  resumeBtn?.addEventListener('click', () => {
    isUserScrolledUp = false;
    resumeBtn.hidden = true;
    trimToNormalCapAndPin();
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
    timeline.markSeekReset();
    chunkRetryAfter.clear();
    if (activeAbort) activeAbort.abort();
    activeAbort = new AbortController();
    scheduleRender();
  });

  if (cfg.isLive) {
    video?.addEventListener('play', () => {
      syncPlayheadFromVideo();
      startLiveTicker();
    });
    video?.addEventListener('playing', () => {
      syncPlayheadFromVideo();
      startLiveTicker();
    });
    video?.addEventListener('pause', stopLiveTicker);
    video?.addEventListener('ended', stopLiveTicker);
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) {
        stopLiveTicker();
      } else if (video && !video.paused && !video.ended) {
        syncPlayheadFromVideo();
        startLiveTicker();
        scheduleRender();
      }
    });
    // Retry manifest if the page's archive SSE fires before initial manifest was ready.
    document.addEventListener('htmx:sseMessage', (evt) => {
      if (
        !manifestLoaded &&
        evt.detail?.type === 'archive.updated' &&
        Date.now() - lastManifestAttemptAt >= MANIFEST_RETRY_MS
      ) {
        fetchManifest();
      }
    });
  }

  window.addEventListener('pagehide', cleanup);
  window.addEventListener('beforeunload', cleanup);

  // Boot chat engine.
  activeAbort = new AbortController();
  syncPlayheadFromVideo();
  updateStatusBadge();

  if (cfg.isLive) {
    connectLiveChatSSE();
    if (video && !video.paused && !video.ended) {
      startLiveTicker();
    }
    manifestIntervalId = window.setInterval(() => {
      if (!manifestLoaded) {
        if (Date.now() - lastManifestAttemptAt >= MANIFEST_RETRY_MS) {
          fetchManifest();
        }
      } else if (Date.now() - lastManifestAttemptAt >= LIVE_MANIFEST_REFRESH_MS) {
        fetchManifest();
      }
    }, MANIFEST_RETRY_MS);
  }

  fetchManifest().then(() => {
    scheduleRender();
  });
}

async function bootChat() {
  const coreSearch = new URL(import.meta.url).search;
  const core =
    (typeof window !== 'undefined' && window.VodChatCore) ||
    (await import(`./chat_core.js${coreSearch}`)).VodChatCore;
  initChat(core);
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => {
      bootChat().catch(() => {});
    });
  } else {
    bootChat().catch(() => {});
  }
}
