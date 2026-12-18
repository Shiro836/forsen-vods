// 60fps windowed Twitch + 7TV/BTTV/FFZ synced chat replay & real-time live SSE orchestrator.
// Shares the page's single HTMX-managed EventSource (zero duplicate SSE connections).

import { VodChatCore } from './chat_core.js';
import { createChatRenderer } from './chat_render.js';
import { getSharedSseSource, onSharedSseOpen } from './player_sse.js';

const LIVE_TICK_MS = 100;
const CHUNK_RETRY_BACKOFF_MS = 5000;
const MANIFEST_RETRY_MS = 5000;
const LIVE_MANIFEST_REFRESH_MS = 60000;

const STORAGE_KEY_OFFSET = 'forsen_vods_chat_offset_ms';
const STORAGE_KEY_COLLAPSED = 'forsen_vods_chat_collapsed';
const STORAGE_KEY_WIDTH = 'forsen_vods_chat_width';
const STORAGE_KEY_TIMESTAMPS = 'forsen_vods_chat_timestamps';
const STORAGE_KEY_BADGES = 'forsen_vods_chat_badges';
const STORAGE_KEY_SIZE = 'forsen_vods_chat_size';

function safeGet(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

function safeSet(key, value) {
  try {
    localStorage.setItem(key, String(value));
  } catch {
    // Ignore storage errors
  }
}

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

function formatOffsetLabel(ms) {
  const sec = ms / 1000;
  if (sec === 0) return '0s';
  const sign = sec > 0 ? '+' : '';
  return `${sign}${sec.toFixed(1)}s`;
}

const PROVIDER_LABELS = Object.freeze({
  '7tv': '7TV',
  bttv: 'BTTV',
  ffz: 'FFZ',
  twitch: 'Twitch',
});

function initChat(core) {
  const cfg = readConfig();
  const shell = document.getElementById('vod-app');
  const sidebar = document.getElementById('chat-sidebar');
  const viewport = document.getElementById('chat-viewport');
  const listEl = document.getElementById('chat-messages');
  const resumeBtn = document.getElementById('btn-chat-resume');
  const loadingPill = document.getElementById('chat-loading-pill');
  const expandChatBtn = document.getElementById('btn-expand-chat');
  const closeChatBtn = document.getElementById('btn-close-chat');
  const resizeHandle = document.getElementById('chat-resize-handle');
  const offsetSlider = document.getElementById('chat-offset-slider');
  const offsetValueEl = document.getElementById('chat-offset-value');
  const offsetBadgeEl = document.getElementById('chat-offset-badge');
  const settingsBtn = document.getElementById('btn-chat-settings');
  const settingsMenu = document.getElementById('chat-settings-menu');
  const prefTimestamps = document.getElementById('chat-pref-timestamps');
  const prefBadges = document.getElementById('chat-pref-badges');
  const sizeBtns = Array.from(document.querySelectorAll('.chat-size-btn[data-chat-size]'));
  const emotePreview = document.getElementById('chat-emote-preview');
  const emotePreviewImg = document.getElementById('chat-emote-preview-img');
  const emotePreviewCode = document.getElementById('chat-emote-preview-code');
  const emotePreviewProvider = document.getElementById('chat-emote-preview-provider');
  const video = document.getElementById('vod-video');

  if (!cfg || !viewport || !listEl || !core) return;

  // --- Collapse / expand with persistence ---
  const setChatCollapsed = (collapsed, persist = true) => {
    const next = Boolean(collapsed);
    shell?.classList.toggle('is-chat-collapsed', next);
    expandChatBtn?.setAttribute('aria-expanded', String(!next));
    closeChatBtn?.setAttribute('aria-expanded', String(!next));
    if (persist) safeSet(STORAGE_KEY_COLLAPSED, next);
  };

  if (safeGet(STORAGE_KEY_COLLAPSED) === 'true') {
    setChatCollapsed(true, false);
  }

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

  // --- Drag-to-resize chat width on desktop (double-click resets to auto-fit 16:9) ---
  const applyChatWidth = (px, persist = false) => {
    if (!shell) return;
    const clamped = core.clampChatWidthPx(px);
    shell.classList.add('has-custom-chat-width');
    shell.style.setProperty('--chat-width', `${clamped}px`);
    if (persist) safeSet(STORAGE_KEY_WIDTH, clamped);
  };

  const resetAutoChatWidth = () => {
    if (!shell) return;
    shell.classList.remove('has-custom-chat-width');
    shell.style.removeProperty('--chat-width');
    try {
      localStorage.removeItem(STORAGE_KEY_WIDTH);
    } catch {
      // Ignore storage errors
    }
  };

  const savedWidth = safeGet(STORAGE_KEY_WIDTH);
  if (savedWidth !== null) {
    applyChatWidth(Number(savedWidth), false);
  }

  if (resizeHandle && shell) {
    let dragging = false;
    resizeHandle.addEventListener('pointerdown', (evt) => {
      evt.preventDefault();
      dragging = true;
      resizeHandle.classList.add('is-dragging');
      resizeHandle.setPointerCapture(evt.pointerId);
    });
    resizeHandle.addEventListener('pointermove', (evt) => {
      if (!dragging) return;
      const desired = window.innerWidth - evt.clientX;
      applyChatWidth(desired, false);
    });
    const finishResize = (evt) => {
      if (!dragging) return;
      dragging = false;
      resizeHandle.classList.remove('is-dragging');
      if (resizeHandle.hasPointerCapture(evt.pointerId)) {
        resizeHandle.releasePointerCapture(evt.pointerId);
      }
      const desired = window.innerWidth - evt.clientX;
      applyChatWidth(desired, true);
    };
    resizeHandle.addEventListener('pointerup', finishResize);
    resizeHandle.addEventListener('pointercancel', finishResize);
    resizeHandle.addEventListener('dblclick', resetAutoChatWidth);
  }

  // --- Chat display preferences (timestamps, badges, text size) ---
  const applyTimestampsPref = (show, persist = false) => {
    sidebar?.classList.toggle('chat-hide-timestamps', !show);
    if (prefTimestamps) prefTimestamps.checked = show;
    if (persist) safeSet(STORAGE_KEY_TIMESTAMPS, show);
  };
  const applyBadgesPref = (show, persist = false) => {
    sidebar?.classList.toggle('chat-hide-badges', !show);
    if (prefBadges) prefBadges.checked = show;
    if (persist) safeSet(STORAGE_KEY_BADGES, show);
  };
  const applySizePref = (size, persist = false) => {
    const valid = ['sm', 'md', 'lg'].includes(size) ? size : 'md';
    if (sidebar) sidebar.setAttribute('data-chat-size', valid);
    sizeBtns.forEach((btn) => {
      const active = btn.getAttribute('data-chat-size') === valid;
      btn.classList.toggle('is-active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
    if (persist) safeSet(STORAGE_KEY_SIZE, valid);
  };

  applyTimestampsPref(safeGet(STORAGE_KEY_TIMESTAMPS) !== 'false', false);
  applyBadgesPref(safeGet(STORAGE_KEY_BADGES) !== 'false', false);
  applySizePref(safeGet(STORAGE_KEY_SIZE) || 'md', false);

  prefTimestamps?.addEventListener('change', () => applyTimestampsPref(prefTimestamps.checked, true));
  prefBadges?.addEventListener('change', () => applyBadgesPref(prefBadges.checked, true));
  sizeBtns.forEach((btn) => {
    btn.addEventListener('click', (evt) => {
      applySizePref(btn.getAttribute('data-chat-size') || 'md', true);
      if (evt.detail > 0) btn.blur();
    });
  });

  settingsMenu?.addEventListener('toggle', (evt) => {
    settingsBtn?.setAttribute('aria-expanded', String(evt.newState === 'open'));
  });

  // --- Crisp Emote Hover Preview ---
  if (emotePreview && emotePreviewImg && emotePreviewCode && emotePreviewProvider && sidebar) {
    let activeEmoteEl = null;
    const hidePreview = () => {
      activeEmoteEl = null;
      emotePreview.hidden = true;
    };

    listEl.addEventListener('pointerover', (evt) => {
      const img = evt.target instanceof HTMLImageElement && evt.target.classList.contains('chat-emote') ? evt.target : null;
      if (!img || img === activeEmoteEl) return;
      const code = img.dataset.emoteCode || img.alt || '';
      if (!code) return;
      activeEmoteEl = img;
      emotePreviewImg.src = img.src;
      emotePreviewImg.alt = code;
      emotePreviewCode.textContent = code;
      const rawProv = img.dataset.emoteProvider || '';
      emotePreviewProvider.textContent = PROVIDER_LABELS[rawProv] || rawProv;

      const sideRect = sidebar.getBoundingClientRect();
      const imgRect = img.getBoundingClientRect();
      const top = Math.max(48, imgRect.top - sideRect.top - 74);
      const centerX = Math.max(84, Math.min(sideRect.width - 84, imgRect.left - sideRect.left + imgRect.width / 2));
      emotePreview.style.insetBlockStart = `${top}px`;
      emotePreview.style.insetInlineStart = `${centerX}px`;
      emotePreview.hidden = false;
    });

    listEl.addEventListener('pointerout', (evt) => {
      if (activeEmoteEl && evt.target === activeEmoteEl) {
        hidePreview();
      }
    });
    viewport.addEventListener('scroll', hidePreview, { passive: true });
  }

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

  let syncOffsetMs = (() => {
    const raw = safeGet(STORAGE_KEY_OFFSET);
    return raw === null ? 0 : core.clampChatOffsetMs(Number(raw));
  })();

  function syncOffsetUI() {
    const label = formatOffsetLabel(syncOffsetMs);
    if (offsetSlider) offsetSlider.value = String(syncOffsetMs / 1000);
    if (offsetValueEl) offsetValueEl.textContent = label;
    if (offsetBadgeEl) {
      offsetBadgeEl.textContent = label;
      offsetBadgeEl.hidden = syncOffsetMs === 0;
    }
  }
  syncOffsetUI();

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

  // --- "My Chat" workspace tab (lazy-loaded by Twitch user-id, zero cost until opened) ---
  const myChatRadio = document.getElementById('wtab-mychat');
  const myChatListEl = document.getElementById('vod-mychat-list');
  const myChatStatusEl = document.getElementById('mychat-status');
  const myChatLoadingEl = document.getElementById('mychat-loading');
  const myChatFilterEl = document.getElementById('mychat-filter');
  const myChatMoreWrap = document.getElementById('mychat-more-wrap');
  const myChatMoreBtn = document.getElementById('btn-mychat-more');
  const myChatMoreMeta = document.getElementById('mychat-more-meta');
  const myChatTabCountEl = document.getElementById('wtab-mychat-count');
  const myChatMobileCountEl = document.getElementById('mobile-tab-mychat-count');

  const MYCHAT_PAGE_SIZE = 100;
  let myChatLoaded = false;
  let myChatLoading = false;
  let myChatMessages = [];
  const myChatKeys = new Set();
  let myChatFiltered = [];
  let myChatRenderedCount = 0;

  function syncMyChatBadges(count) {
    if (myChatTabCountEl) {
      myChatTabCountEl.textContent = String(count);
      myChatTabCountEl.hidden = false;
    }
    if (myChatMobileCountEl) {
      myChatMobileCountEl.textContent = `(${count})`;
      myChatMobileCountEl.hidden = count <= 0;
    }
  }

  function updateMyChatMoreUI() {
    if (!myChatMoreWrap) return;
    const remaining = myChatFiltered.length - myChatRenderedCount;
    myChatMoreWrap.hidden = remaining <= 0;
    if (remaining > 0 && myChatMoreMeta) {
      myChatMoreMeta.textContent = `Showing ${myChatRenderedCount} of ${myChatFiltered.length}`;
    }
  }

  function appendMyChatSlice(limit) {
    if (!myChatListEl) return;
    const end = Math.min(myChatFiltered.length, myChatRenderedCount + limit);
    if (end <= myChatRenderedCount) {
      updateMyChatMoreUI();
      return;
    }
    const frag = document.createDocumentFragment();
    for (let i = myChatRenderedCount; i < end; i += 1) {
      const node = renderer.renderMessageNode(myChatFiltered[i], {
        highlightOwn: false,
        extraClass: 'mychat-row',
      });
      node.setAttribute('role', 'listitem');
      frag.appendChild(node);
    }
    myChatListEl.appendChild(frag);
    myChatRenderedCount = end;
    updateMyChatMoreUI();
  }

  function renderMyChatList(preserveVisibleCount = false) {
    if (!myChatListEl) return;
    const query = myChatFilterEl ? myChatFilterEl.value : '';
    myChatFiltered = core.filterChatMessages(myChatMessages, query);
    const targetCount = preserveVisibleCount
      ? Math.max(MYCHAT_PAGE_SIZE, myChatRenderedCount)
      : MYCHAT_PAGE_SIZE;

    myChatListEl.textContent = '';
    myChatRenderedCount = 0;

    if (myChatFilterEl) {
      myChatFilterEl.hidden = myChatMessages.length <= 6;
    }

    if (myChatMessages.length === 0) {
      if (myChatStatusEl) {
        myChatStatusEl.textContent = isLive
          ? 'None of your messages recorded in this live stream yet.'
          : 'No messages from your account in this VOD.';
      }
      updateMyChatMoreUI();
      return;
    }

    if (myChatFiltered.length === 0) {
      if (myChatStatusEl) {
        myChatStatusEl.textContent = `No messages matching "${query.trim()}".`;
      }
      updateMyChatMoreUI();
      return;
    }

    if (myChatStatusEl) {
      myChatStatusEl.textContent =
        myChatFiltered.length === myChatMessages.length
          ? `${myChatMessages.length} message${myChatMessages.length === 1 ? '' : 's'} · Click any timestamp to jump there.`
          : `${myChatFiltered.length} of ${myChatMessages.length} messages match.`;
    }
    appendMyChatSlice(targetCount);
  }

  async function ensureMyChatLoaded() {
    if (!currentUserId || !myChatListEl || myChatLoaded || myChatLoading) return;
    if (!isLive && cfg.myChatIndexed && Number(cfg.myChatCount || 0) === 0) {
      myChatLoaded = true;
      renderMyChatList(false);
      return;
    }

    myChatLoading = true;
    if (myChatLoadingEl) myChatLoadingEl.hidden = false;
    try {
      let url = `/vod/${encodeURIComponent(cfg.archiveId)}/chat/mine`;
      if (!isLive && cfg.chatVersion) {
        url += `?v=${encodeURIComponent(String(cfg.chatVersion))}`;
      }
      const res = await fetch(url, {
        cache: isLive ? 'no-store' : 'default',
        credentials: 'same-origin',
      });
      if (!res.ok) {
        if (myChatStatusEl) {
          myChatStatusEl.textContent =
            res.status === 404
              ? 'Chat history index is not ready for this VOD yet.'
              : 'Could not load your chat messages right now.';
        }
        return;
      }
      const data = await res.json();
      const incoming = Array.isArray(data) ? data : [];
      for (const m of incoming) {
        const key = core.messageKey(m);
        if (!key || myChatKeys.has(key)) continue;
        myChatKeys.add(key);
        myChatMessages.push(m);
      }
      myChatMessages.sort((a, b) => core.messageOffsetMs(a) - core.messageOffsetMs(b));
      myChatLoaded = true;
      syncMyChatBadges(myChatMessages.length);
      renderMyChatList(false);
    } catch {
      if (myChatStatusEl) {
        myChatStatusEl.textContent = 'Could not load your chat messages right now.';
      }
    } finally {
      myChatLoading = false;
      if (myChatLoadingEl) myChatLoadingEl.hidden = true;
    }
  }

  function ingestLiveOwnMessages(messages) {
    if (!currentUserId || !Array.isArray(messages) || messages.length === 0) return;
    let added = 0;
    const newlyAdded = [];
    for (const m of messages) {
      if (!core.isOwnMessage(m, currentUserId)) continue;
      const key = core.messageKey(m);
      if (!key || myChatKeys.has(key)) continue;
      myChatKeys.add(key);
      myChatMessages.push(m);
      newlyAdded.push(m);
      added += 1;
    }
    if (added === 0) return;

    if (myChatLoaded) {
      syncMyChatBadges(myChatMessages.length);
      const q = myChatFilterEl ? myChatFilterEl.value.trim() : '';
      if (q) {
        renderMyChatList(true);
      } else if (myChatListEl) {
        const atEnd = myChatRenderedCount >= myChatFiltered.length;
        myChatFiltered = myChatMessages;
        if (myChatFilterEl) myChatFilterEl.hidden = myChatMessages.length <= 6;
        if (myChatStatusEl) {
          myChatStatusEl.textContent = `${myChatMessages.length} message${myChatMessages.length === 1 ? '' : 's'} · Click any timestamp to jump there.`;
        }
        if (atEnd) {
          appendMyChatSlice(newlyAdded.length);
        } else {
          updateMyChatMoreUI();
        }
      }
    } else {
      const currentShown = Number(myChatTabCountEl?.textContent || cfg.myChatCount || 0);
      syncMyChatBadges((Number.isFinite(currentShown) ? currentShown : 0) + added);
    }
  }

  myChatRadio?.addEventListener('change', () => {
    if (myChatRadio.checked) ensureMyChatLoaded();
  });
  document.querySelector('.watch-mobile-tab[data-tab="mychat"]')?.addEventListener('click', () => {
    ensureMyChatLoaded();
  });
  myChatMoreBtn?.addEventListener('click', () => {
    appendMyChatSlice(MYCHAT_PAGE_SIZE);
  });
  myChatFilterEl?.addEventListener('input', () => {
    renderMyChatList(false);
  });
  myChatListEl?.addEventListener('click', (evt) => {
    if (evt.target instanceof Element && evt.target.closest('a')) return;
    const sel = window.getSelection?.();
    if (sel && sel.type === 'Range' && sel.toString().length > 0) return;
    const row = evt.target instanceof Element ? evt.target.closest('.mychat-row') : null;
    const btn = row ? row.querySelector('.chat-ts') : null;
    if (!btn) return;
    const seekMs = Number(btn.dataset.seekMs);
    if (Number.isFinite(seekMs)) {
      window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: seekMs } }));
    }
  });

  const inFlight = new Map();
  const chunkRetryAfter = new Map();
  let activeAbort = null;
  let boundSseSource = null;
  let liveTickTimer = 0;
  let manifestIntervalId = 0;

  let currentTimeMs = 0;
  let isUserScrolledUp = false;
  let missedWhilePaused = 0;
  let rafId = 0;
  let dirty = true;

  function effectiveTimeMs() {
    return core.applyChatOffsetMs(currentTimeMs, syncOffsetMs);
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
      if (!res.ok) return;
      const data = await res.json();
      indexManifest(data);
      if (myChatLoaded && myChatMessages.length > 0) {
        renderMyChatList(true);
      }
      scheduleRender();
    } catch {
      // Manifest may not exist yet for a newly started stream.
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
        ingestLiveOwnMessages(payload.messages);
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

  // Sync offset slider & nudge buttons.
  function applySyncOffset(nextMs) {
    syncOffsetMs = core.clampChatOffsetMs(nextMs);
    syncOffsetUI();
    safeSet(STORAGE_KEY_OFFSET, syncOffsetMs);
    timeline.markSeekReset();
    scheduleRender();
  }

  offsetSlider?.addEventListener('input', () => {
    const sec = Number(offsetSlider.value);
    applySyncOffset(Math.round((Number.isFinite(sec) ? sec : 0) * 1000));
  });

  settingsMenu?.addEventListener('click', (evt) => {
    const deltaBtn = evt.target instanceof Element ? evt.target.closest('[data-chat-offset-delta]') : null;
    if (deltaBtn) {
      const delta = Number(deltaBtn.getAttribute('data-chat-offset-delta')) || 0;
      applySyncOffset(syncOffsetMs + delta);
      return;
    }
    const resetBtn = evt.target instanceof Element ? evt.target.closest('[data-chat-offset-reset]') : null;
    if (resetBtn) {
      applySyncOffset(0);
    }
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

  if (typeof ResizeObserver === 'function') {
    const ro = new ResizeObserver(() => {
      keepPinnedOnResize();
    });
    ro.observe(viewport);
  }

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
    lastViewportHeight = viewport.clientHeight;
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
      if (!manifestIntervalId) {
        manifestIntervalId = window.setInterval(() => fetchManifest(true), 15000);
      }
      fetchManifest(true);
    }
    scheduleRender();
  });

  activeAbort = new AbortController();
  syncPlayheadFromVideo();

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
