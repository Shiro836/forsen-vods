// 60fps windowed Twitch + 7TV/BTTV/FFZ synced chat replay & real-time live SSE orchestrator.
// Shares the page's single HTMX-managed EventSource (zero duplicate SSE connections).

import { VodChatCore } from './chat_core.js';
import { createChatRenderer } from './chat_render.js';
import { createChatUIController } from './chat_ui.js';
import { createMyChatController } from './chat_mychat.js';
import { getSharedSseSource, onSharedSseOpen } from './player_sse.js';
import { VOD_EVENTS, dispatchVodEvent, readVodConfig } from './vod_shared.js';

const LIVE_TICK_MS = 100;
const CHUNK_RETRY_BACKOFF_MS = 5000;
const MANIFEST_RETRY_MS = 5000;
const LIVE_MANIFEST_REFRESH_MS = 60000;

function initChat(core) {
  const cfg = readVodConfig();
  const shell = document.getElementById('vod-app');
  const sidebar = document.getElementById('chat-sidebar');
  const viewport = document.getElementById('chat-viewport');
  const listEl = document.getElementById('chat-messages');
  const resumeBtn = document.getElementById('btn-chat-resume');
  const loadingPill = document.getElementById('chat-loading-pill');
  const video = document.getElementById('vod-video');

  if (!cfg || !viewport || !listEl || !core) return;

  const ui = createChatUIController({ core, shell, sidebar, viewport, listEl, archiveId: cfg.archiveId || '' });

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
  let manifest = isLive
    ? { version: 1, bucket_ms: bucketMs, chunk_count: chunkCount, badges: {}, emotes: {} }
    : null;

  const twitchEmoteById = new Map();
  const currentUserId = core.normalizeUserId(cfg.currentUserId);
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
    currentUserId,
  });

  const myChat = createMyChatController({
    core,
    cfg,
    renderer,
    currentUserId,
    getIsLive: () => isLive,
  });

  const inFlight = new Map();
  const chunkRetryAfter = new Map();
  let activeAbort = null;
  let boundSseSource = null;
  let liveTickTimer = 0;
  let manifestIntervalId = 0;
  let manifestRetryTimer = 0;
  let manifestOfflineRetries = 0;

  let currentTimeMs = 0;
  let isUserScrolledUp = false;
  let missedWhilePaused = 0;
  let rafId = 0;
  let dirty = true;

  function effectiveTimeMs() {
    return core.applyChatOffsetMs(currentTimeMs, ui.getSyncOffsetMs());
  }

  function syncLoadingIndicator(isWaiting) {
    if (!loadingPill) return;
    loadingPill.hidden = !(isWaiting && inFlight.size > 0);
  }

  function syncResumeButton() {
    if (!resumeBtn) return;
    resumeBtn.hidden = !isUserScrolledUp;
    if (isUserScrolledUp) {
      resumeBtn.textContent =
        missedWhilePaused > 0
          ? `Chat paused · ${missedWhilePaused} new`
          : 'Chat paused · Resume';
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
  }

  async function fetchManifest(forceNoStore = false) {
    if (!manifestUrl) return;
    lastManifestAttemptAt = Date.now();
    try {
      const res = await fetch(manifestUrl, {
        cache: isLive || forceNoStore ? 'no-store' : 'default',
      });
      if (!res.ok) {
        if (!isLive && !manifestLoaded && res.status >= 500 && manifestOfflineRetries < 3) {
          manifestOfflineRetries += 1;
          window.clearTimeout(manifestRetryTimer);
          manifestRetryTimer = window.setTimeout(() => {
            manifestRetryTimer = 0;
            fetchManifest(true);
          }, 2000 * manifestOfflineRetries);
        }
        return;
      }
      const data = await res.json();
      manifestOfflineRetries = 0;
      indexManifest(data);
      myChat.rerenderIfLoaded();
      scheduleRender();
    } catch {
      if (!isLive && !manifestLoaded && manifestOfflineRetries < 3) {
        manifestOfflineRetries += 1;
        window.clearTimeout(manifestRetryTimer);
        manifestRetryTimer = window.setTimeout(() => {
          manifestRetryTimer = 0;
          fetchManifest(true);
        }, 2000 * manifestOfflineRetries);
      }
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
        if (inFlight.size === 0) syncLoadingIndicator(false);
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
    if (step.mode === 'waiting') {
      syncLoadingIndicator(true);
      return;
    }
    syncLoadingIndicator(false);
    if (step.mode === 'reset') {
      missedWhilePaused = 0;
      listEl.textContent = '';
      renderer.appendMessages(step.messages, isUserScrolledUp);
      syncResumeButton();
    } else if (step.mode === 'append') {
      if (isUserScrolledUp && step.messages.length > 0) {
        missedWhilePaused += step.messages.length;
        syncResumeButton();
      }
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
    stopLiveTicker();
    if (manifestIntervalId) {
      window.clearInterval(manifestIntervalId);
      manifestIntervalId = 0;
    }
    fetchManifest(true);
  }

  function bindSharedSseSource(source) {
    if (!source || source === boundSseSource) return;
    boundSseSource = source;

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
        myChat.ingestLiveOwnMessages(payload.messages);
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

  onSharedSseOpen(bindSharedSseSource);

  ui.bindOffsetControls(() => {
    timeline.markSeekReset();
    scheduleRender();
  });

  let viewportResizeObserver = null;

  function startLiveManifestPoll() {
    if (manifestIntervalId || !isLive) return;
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

  function cleanup() {
    stopLiveTicker();
    myChat.cleanup();
    if (manifestIntervalId) {
      window.clearInterval(manifestIntervalId);
      manifestIntervalId = 0;
    }
    if (manifestRetryTimer) {
      window.clearTimeout(manifestRetryTimer);
      manifestRetryTimer = 0;
    }
    if (viewportResizeObserver) {
      viewportResizeObserver.disconnect();
      viewportResizeObserver = null;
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
      dispatchVodEvent(VOD_EVENTS.SEEKTO, { timeMs: seekMs });
    }
  });

  let lastViewportHeight = viewport.clientHeight;
  const keepPinnedOnResize = () => {
    const nextHeight = viewport.clientHeight;
    if (nextHeight === lastViewportHeight) return false;
    lastViewportHeight = nextHeight;
    if (!isUserScrolledUp && nextHeight > 0) {
      viewport.scrollTop = viewport.scrollHeight;
    }
    return true;
  };

  function attachResizeObserver() {
    if (viewportResizeObserver || typeof ResizeObserver !== 'function') return;
    viewportResizeObserver = new ResizeObserver(() => {
      keepPinnedOnResize();
    });
    viewportResizeObserver.observe(viewport);
  }
  attachResizeObserver();

  viewport.addEventListener(
    'scroll',
    () => {
      if (keepPinnedOnResize()) return;
      const distanceFromBottom = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight;
      const scrolledUp = distanceFromBottom > 48;
      if (scrolledUp !== isUserScrolledUp) {
        isUserScrolledUp = scrolledUp;
        if (!scrolledUp) {
          missedWhilePaused = 0;
          renderer.trimToNormalCapAndPin();
        }
        syncResumeButton();
      }
    },
    { passive: true },
  );

  resumeBtn?.addEventListener('click', () => {
    isUserScrolledUp = false;
    missedWhilePaused = 0;
    syncResumeButton();
    renderer.trimToNormalCapAndPin();
  });

  window.addEventListener(VOD_EVENTS.TIMEUPDATE, (evt) => {
    const ms = evt.detail?.currentTimeMs;
    if (!Number.isFinite(ms)) return;
    currentTimeMs = ms;
    scheduleRender();
  });

  window.addEventListener(VOD_EVENTS.SEEKED, (evt) => {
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
    lastViewportHeight = viewport.clientHeight;
    attachResizeObserver();
    activeAbort = new AbortController();
    chunkRetryAfter.clear();
    const sharedSource = getSharedSseSource();
    if (sharedSource) {
      bindSharedSseSource(sharedSource);
    }
    syncPlayheadFromVideo();
    if (isLive) {
      if (video && !video.paused && !video.ended) {
        startLiveTicker();
      }
      startLiveManifestPoll();
      fetchManifest(true);
    } else if (!manifestLoaded) {
      manifestOfflineRetries = 0;
      fetchManifest(true);
    }
    if (Number(cfg.myChatCount || 0) > 0 || isLive) {
      myChat.ensureLoaded({ background: true });
    }
    scheduleRender();
  });

  activeAbort = new AbortController();
  syncPlayheadFromVideo();

  if (isLive) {
    if (video && !video.paused && !video.ended) {
      startLiveTicker();
    }
    startLiveManifestPoll();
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
