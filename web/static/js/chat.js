// 60fps windowed Twitch + 7TV/BTTV/FFZ synced chat replay & real-time live SSE orchestrator.
// Shares the page's single HTMX-managed EventSource (zero duplicate SSE connections).

import { VodChatCore } from './chat_core.js';
import { createChatRenderer } from './chat_render.js';

const LIVE_TICK_MS = 100;
const CHUNK_RETRY_BACKOFF_MS = 5000;
const MANIFEST_RETRY_MS = 5000;
const LIVE_MANIFEST_REFRESH_MS = 60000;
const STORAGE_KEY_OFFSET = 'forsen_vods_chat_offset_ms';

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

function loadSavedOffsetMs(core) {
  try {
    const raw = localStorage.getItem(STORAGE_KEY_OFFSET);
    if (raw === null) return 0;
    return core.clampChatOffsetMs(Number(raw));
  } catch {
    return 0;
  }
}

function saveOffsetMs(ms) {
  try {
    localStorage.setItem(STORAGE_KEY_OFFSET, String(ms));
  } catch {
    // Ignore storage errors
  }
}

function formatOffsetLabel(ms) {
  const sec = ms / 1000;
  if (sec === 0) return '0s';
  const sign = sec > 0 ? '+' : '';
  return `${sign}${sec.toFixed(1)}s`;
}

function initChat(core) {
  const cfg = readConfig();
  const shell = document.getElementById('vod-app');
  const viewport = document.getElementById('chat-viewport');
  const listEl = document.getElementById('chat-messages');
  const statusEl = document.getElementById('chat-status-badge');
  const resumeBtn = document.getElementById('btn-chat-resume');
  const expandChatBtn = document.getElementById('btn-expand-chat');
  const closeChatBtn = document.getElementById('btn-close-chat');
  const filterInput = document.getElementById('chat-filter-input');
  const offsetSlider = document.getElementById('chat-offset-slider');
  const offsetValueEl = document.getElementById('chat-offset-value');
  const video = document.getElementById('vod-video');

  if (!cfg || !viewport || !listEl || !core) return;

  const setChatCollapsed = (collapsed) => {
    shell?.classList.toggle('is-chat-collapsed', collapsed);
    expandChatBtn?.setAttribute('aria-expanded', String(!collapsed));
    closeChatBtn?.setAttribute('aria-expanded', String(!collapsed));
  };
  expandChatBtn?.addEventListener('click', (evt) => {
    setChatCollapsed(false);
    if (evt.detail > 0) expandChatBtn.blur();
  });
  closeChatBtn?.addEventListener('click', (evt) => {
    setChatCollapsed(true);
    if (evt.detail > 0) closeChatBtn.blur();
  });
  window.addEventListener('vod:togglechat', () => {
    setChatCollapsed(!shell?.classList.contains('is-chat-collapsed'));
  });

  let isLive = Boolean(cfg.isLive);
  const manifestUrl = core.resolveManifestUrl(cfg);
  if (!manifestUrl && !isLive) {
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
  let liveConnecting = Boolean(isLive && cfg.archiveId);
  let manifest = isLive
    ? { version: 1, bucket_ms: bucketMs, chunk_count: chunkCount, badges: {}, emotes: {} }
    : null;

  let filterQuery = '';
  let syncOffsetMs = loadSavedOffsetMs(core);

  if (offsetSlider) {
    offsetSlider.value = String(syncOffsetMs / 1000);
  }
  if (offsetValueEl) {
    offsetValueEl.textContent = formatOffsetLabel(syncOffsetMs);
  }

  const twitchEmoteById = new Map();
  const timeline = core.createChatTimeline({
    bucketMs,
    isLive,
  });

  const renderer = createChatRenderer({
    core,
    getManifest: () => manifest,
    twitchEmoteById,
    listEl,
    viewport,
    getFilterQuery: () => filterQuery,
  });

  const inFlight = new Map();
  const chunkRetryAfter = new Map();
  let activeAbort = null;
  let boundSseSource = null;
  let liveTickTimer = 0;
  let manifestIntervalId = 0;

  let currentTimeMs = 0;
  let isUserScrolledUp = false;
  let rafId = 0;
  let dirty = true;

  function effectiveTimeMs() {
    return core.applyChatOffsetMs(currentTimeMs, syncOffsetMs);
  }

  function updateStatusBadge() {
    if (!statusEl) return;
    if (isLive) {
      if (liveConnected) {
        statusEl.textContent = 'Live';
      } else if (liveConnecting) {
        statusEl.textContent = 'Connecting\u2026';
      } else {
        statusEl.textContent = 'Reconnecting\u2026';
      }
      return;
    }
    if (manifestLoaded) {
      statusEl.textContent = 'Synced';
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
      badges: {
        ...prevBadges,
        ...(incoming.badges && typeof incoming.badges === 'object' ? incoming.badges : {}),
      },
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
    core.mergeManifestEmotes(manifest, twitchEmoteById, prevEmotes);
    if (incoming.emotes && typeof incoming.emotes === 'object') {
      core.mergeManifestEmotes(manifest, twitchEmoteById, incoming.emotes);
    }

    manifestLoaded = true;
    updateStatusBadge();
  }

  async function fetchManifest(forceNoStore = false) {
    if (!manifestUrl) return;
    lastManifestAttemptAt = Date.now();
    try {
      const res = await fetch(manifestUrl, {
        cache: isLive || forceNoStore ? 'no-store' : 'default',
      });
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
    if (!isLive && cfg.chatVersion) {
      return `${base}?v=${encodeURIComponent(String(cfg.chatVersion))}`;
    }
    return base;
  }

  async function loadChunk(idx, signal, forceReload = false) {
    if (idx < 0) return null;
    if (!isLive && chunkCount > 0 && idx >= chunkCount) return null;

    if (!forceReload && timeline.hasChunk(idx)) {
      const cached = timeline.getChunk(idx);
      const isLiveTail = isLive && idx >= Math.max(0, chunkCount - 1);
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
          cache: isLive ? 'no-store' : 'default',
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

        const currentChunkIdx = Math.max(0, Math.floor(effectiveTimeMs() / bucketMs));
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

  function ensureChunksForTime(timeMs) {
    const chunkIdx = Math.max(0, Math.floor(timeMs / bucketMs));
    const signal = activeAbort ? activeAbort.signal : undefined;

    if (!timeline.hasChunk(chunkIdx)) {
      loadChunk(chunkIdx, signal);
    } else if (isLive && chunkIdx >= Math.max(0, chunkCount - 1)) {
      const cached = timeline.getChunk(chunkIdx);
      if (cached && Date.now() - cached.fetchedAt >= core.LIVE_TAIL_REFRESH_MS) {
        loadChunk(chunkIdx, signal, true);
      }
    }

    const posInBucket = timeMs - chunkIdx * bucketMs;
    if (posInBucket >= bucketMs - core.PREFETCH_LEAD_MS) {
      const nextIdx = chunkIdx + 1;
      if (isLive || chunkCount === 0 || nextIdx < chunkCount) {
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
    if (!manifest && !isLive) return;
    dirty = false;

    const targetMs = effectiveTimeMs();
    ensureChunksForTime(targetMs);

    const step = timeline.advance(targetMs);
    if (step.mode === 'reset') {
      listEl.textContent = '';
      renderer.appendMessages(step.messages, isUserScrolledUp);
    } else if (step.mode === 'append') {
      renderer.appendMessages(step.messages, isUserScrolledUp);
    }
  }

  function scheduleRender() {
    dirty = true;
    if (!rafId) {
      rafId = window.requestAnimationFrame(renderFrame);
    }
  }

  function startLiveTicker() {
    if (!isLive || liveTickTimer || document.hidden) return;
    liveTickTimer = window.setInterval(() => {
      if (!isLive || document.hidden || (video && (video.paused || video.ended))) {
        stopLiveTicker();
        return;
      }
      const moved = syncPlayheadFromVideo();
      if (moved || timeline.hasPendingLiveAfter(Math.max(0, effectiveTimeMs() - 200))) {
        scheduleRender();
      }
    }, LIVE_TICK_MS);
  }

  function stopLiveTicker() {
    if (!liveTickTimer) return;
    window.clearInterval(liveTickTimer);
    liveTickTimer = 0;
  }

  function transitionLiveToOffline() {
    if (!isLive) return;
    isLive = false;
    liveConnected = false;
    liveConnecting = false;
    stopLiveTicker();
    if (manifestIntervalId) {
      window.clearInterval(manifestIntervalId);
      manifestIntervalId = 0;
    }
    fetchManifest(true).then(() => {
      if (statusEl) statusEl.textContent = 'Synced';
    });
  }

  function bindSharedSseSource(source) {
    if (!source || source === boundSseSource) return;
    boundSseSource = source;

    if (isLive) {
      liveConnected = true;
      liveConnecting = false;
      updateStatusBadge();
    }

    source.addEventListener('chat.messages', (evt) => {
      if (!isLive) return;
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
        fetchManifest(true);
      }
    });

    source.addEventListener('archive.updated', (evt) => {
      let payload;
      try {
        payload = JSON.parse(evt.data || '{}');
      } catch {
        return;
      }
      if (payload.status === 'recorded' && isLive) {
        transitionLiveToOffline();
        return;
      }
      if (isLive && !manifestLoaded && Date.now() - lastManifestAttemptAt >= MANIFEST_RETRY_MS) {
        fetchManifest(true);
      }
    });
  }

  window.addEventListener('baj:sse-open', (evt) => {
    bindSharedSseSource(evt.detail?.source);
  });

  window.addEventListener('baj:sse-error', () => {
    if (isLive) {
      liveConnected = false;
      liveConnecting = false;
      updateStatusBadge();
    }
  });

  if (window.__bajSseSource) {
    bindSharedSseSource(window.__bajSseSource);
  }

  // Filter input & sync offset slider.
  filterInput?.addEventListener('input', () => {
    filterQuery = filterInput.value || '';
    renderer.applyFilterToRendered(filterQuery);
  });

  offsetSlider?.addEventListener('input', () => {
    const sec = Number(offsetSlider.value);
    syncOffsetMs = core.clampChatOffsetMs(Math.round((Number.isFinite(sec) ? sec : 0) * 1000));
    if (offsetValueEl) offsetValueEl.textContent = formatOffsetLabel(syncOffsetMs);
    saveOffsetMs(syncOffsetMs);
    timeline.markSeekReset();
    scheduleRender();
  });

  function cleanup() {
    stopLiveTicker();
    if (manifestIntervalId) {
      window.clearInterval(manifestIntervalId);
      manifestIntervalId = 0;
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

  listEl.addEventListener('click', (evt) => {
    const btn = evt.target instanceof HTMLElement ? evt.target.closest('.chat-ts') : null;
    if (!btn) return;
    const seekMs = Number(btn.dataset.seekMs);
    if (Number.isFinite(seekMs)) {
      window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: seekMs } }));
    }
  });

  viewport.addEventListener(
    'scroll',
    () => {
      const distanceFromBottom = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight;
      const scrolledUp = distanceFromBottom > 48;
      if (scrolledUp !== isUserScrolledUp) {
        isUserScrolledUp = scrolledUp;
        if (resumeBtn) resumeBtn.hidden = !scrolledUp;
        if (!scrolledUp) {
          renderer.trimToNormalCapAndPin();
        }
      }
    },
    { passive: true },
  );

  resumeBtn?.addEventListener('click', () => {
    isUserScrolledUp = false;
    resumeBtn.hidden = true;
    renderer.trimToNormalCapAndPin();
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

  if (isLive) {
    video?.addEventListener('play', () => {
      if (!isLive) return;
      syncPlayheadFromVideo();
      startLiveTicker();
    });
    video?.addEventListener('playing', () => {
      if (!isLive) return;
      syncPlayheadFromVideo();
      startLiveTicker();
    });
    video?.addEventListener('pause', stopLiveTicker);
    video?.addEventListener('ended', stopLiveTicker);
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) {
        stopLiveTicker();
      } else if (isLive && video && !video.paused && !video.ended) {
        syncPlayheadFromVideo();
        startLiveTicker();
        scheduleRender();
      }
    });
  }

  window.addEventListener('pagehide', cleanup);
  window.addEventListener('pageshow', (evt) => {
    if (!evt.persisted) return;
    activeAbort = new AbortController();
    chunkRetryAfter.clear();
    if (window.__bajSseSource) {
      bindSharedSseSource(window.__bajSseSource);
    }
    syncPlayheadFromVideo();
    if (isLive) {
      if (video && !video.paused && !video.ended) {
        startLiveTicker();
      }
      if (!manifestIntervalId) {
        manifestIntervalId = window.setInterval(refreshManifest, 15000);
      }
      refreshManifest();
    }
    scheduleRender();
  });

  activeAbort = new AbortController();
  syncPlayheadFromVideo();
  updateStatusBadge();

  if (isLive) {
    if (video && !video.paused && !video.ended) {
      startLiveTicker();
    }
    manifestIntervalId = window.setInterval(() => {
      if (!isLive) {
        window.clearInterval(manifestIntervalId);
        manifestIntervalId = 0;
        return;
      }
      if (!manifestLoaded) {
        if (Date.now() - lastManifestAttemptAt >= MANIFEST_RETRY_MS) {
          fetchManifest(true);
        }
      } else if (Date.now() - lastManifestAttemptAt >= LIVE_MANIFEST_REFRESH_MS) {
        fetchManifest(true);
      }
    }, MANIFEST_RETRY_MS);
  }

  fetchManifest().then(() => {
    scheduleRender();
  });
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => initChat(VodChatCore));
  } else {
    initChat(VodChatCore);
  }
}
