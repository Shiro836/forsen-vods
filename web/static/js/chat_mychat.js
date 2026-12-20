// "My Chat" workspace tab controller: prefetches authenticated user's messages
// for this VOD (with timeout + retry), supports client-side filtering, pagination,
// and real-time live SSE ingestion.

import { VOD_EVENTS, dispatchVodEvent } from './vod_shared.js';

const MYCHAT_PAGE_SIZE = 100;
const MYCHAT_FETCH_TIMEOUT_MS = 10000;
const MYCHAT_SPINNER_DELAY_MS = 150;
const MYCHAT_RETRY_DELAY_MS = 2500;
const MYCHAT_MAX_AUTO_RETRIES = 2;

export function createMyChatController({ core, cfg, renderer, currentUserId, getIsLive }) {
  const myChatRadio = document.getElementById('wtab-mychat');
  const myChatLabel = document.querySelector('label[for="wtab-mychat"]');
  const myChatMobileTab = document.querySelector('.watch-mobile-tab[data-tab="mychat"]');
  const myChatListEl = document.getElementById('vod-mychat-list');
  const myChatStatusEl = document.getElementById('mychat-status');
  const myChatLoadingEl = document.getElementById('mychat-loading');
  const myChatFilterEl = document.getElementById('mychat-filter');
  const myChatMoreWrap = document.getElementById('mychat-more-wrap');
  const myChatMoreBtn = document.getElementById('btn-mychat-more');
  const myChatMoreMeta = document.getElementById('mychat-more-meta');
  const myChatTabCountEl = document.getElementById('wtab-mychat-count');
  const myChatMobileCountEl = document.getElementById('mobile-tab-mychat-count');

  let loaded = false;
  let loading = false;
  let autoRetries = 0;
  let fetchAbort = null;
  let timeoutTimer = 0;
  let spinnerTimer = 0;
  let retryTimer = 0;
  let messages = [];
  const seenKeys = new Set();
  let filtered = [];
  let renderedCount = 0;

  function syncBadges(count) {
    if (myChatTabCountEl) {
      myChatTabCountEl.textContent = String(count);
      myChatTabCountEl.hidden = false;
    }
    if (myChatMobileCountEl) {
      myChatMobileCountEl.textContent = `(${count})`;
      myChatMobileCountEl.hidden = count <= 0;
    }
  }

  function updateMoreUI() {
    if (!myChatMoreWrap) return;
    const remaining = filtered.length - renderedCount;
    myChatMoreWrap.hidden = remaining <= 0;
    if (remaining > 0 && myChatMoreMeta) {
      myChatMoreMeta.textContent = `Showing ${renderedCount} of ${filtered.length}`;
    }
  }

  function appendSlice(limit) {
    if (!myChatListEl) return;
    const end = Math.min(filtered.length, renderedCount + limit);
    if (end <= renderedCount) {
      updateMoreUI();
      return;
    }
    const frag = document.createDocumentFragment();
    for (let i = renderedCount; i < end; i += 1) {
      const node = renderer.renderMessageNode(filtered[i], {
        highlightOwn: false,
        extraClass: 'mychat-row',
      });
      node.setAttribute('role', 'listitem');
      frag.appendChild(node);
    }
    myChatListEl.appendChild(frag);
    renderedCount = end;
    updateMoreUI();
  }

  function renderList(preserveVisibleCount = false) {
    if (!myChatListEl) return;
    const query = myChatFilterEl ? myChatFilterEl.value : '';
    filtered = core.filterChatMessages(messages, query);
    const targetCount = preserveVisibleCount
      ? Math.max(MYCHAT_PAGE_SIZE, renderedCount)
      : MYCHAT_PAGE_SIZE;

    myChatListEl.textContent = '';
    renderedCount = 0;

    if (myChatFilterEl) {
      myChatFilterEl.hidden = messages.length <= 6;
    }

    if (messages.length === 0) {
      if (myChatStatusEl) {
        myChatStatusEl.textContent = getIsLive()
          ? 'None of your messages recorded in this live stream yet.'
          : 'No messages from your account in this VOD.';
      }
      updateMoreUI();
      return;
    }

    if (filtered.length === 0) {
      if (myChatStatusEl) {
        myChatStatusEl.textContent = `No messages matching "${query.trim()}".`;
      }
      updateMoreUI();
      return;
    }

    if (myChatStatusEl) {
      myChatStatusEl.textContent =
        filtered.length === messages.length
          ? `${messages.length} message${messages.length === 1 ? '' : 's'} · Click any timestamp to jump there.`
          : `${filtered.length} of ${messages.length} messages match.`;
    }
    appendSlice(targetCount);
  }

  function scheduleAutoRetry() {
    if (loaded || autoRetries >= MYCHAT_MAX_AUTO_RETRIES) return;
    autoRetries += 1;
    window.clearTimeout(retryTimer);
    retryTimer = window.setTimeout(() => {
      retryTimer = 0;
      ensureLoaded({ background: true });
    }, MYCHAT_RETRY_DELAY_MS * autoRetries);
  }

  async function ensureLoaded({ background = false } = {}) {
    if (!currentUserId || !myChatListEl || loaded || loading) return;
    const isLive = getIsLive();
    if (!isLive && cfg.myChatIndexed && Number(cfg.myChatCount || 0) === 0) {
      loaded = true;
      renderList(false);
      return;
    }

    window.clearTimeout(retryTimer);
    retryTimer = 0;
    loading = true;
    const ctrl = new AbortController();
    fetchAbort = ctrl;
    timeoutTimer = window.setTimeout(() => ctrl.abort(), MYCHAT_FETCH_TIMEOUT_MS);

    if (myChatLoadingEl) {
      window.clearTimeout(spinnerTimer);
      spinnerTimer = window.setTimeout(() => {
        if (loading && myChatLoadingEl) myChatLoadingEl.hidden = false;
      }, MYCHAT_SPINNER_DELAY_MS);
    }

    try {
      let url = `/vod/${encodeURIComponent(cfg.archiveId)}/chat/mine`;
      if (!isLive && cfg.chatVersion) {
        url += `?v=${encodeURIComponent(String(cfg.chatVersion))}`;
      }
      const res = await fetch(url, {
        cache: isLive ? 'no-store' : 'default',
        credentials: 'same-origin',
        signal: ctrl.signal,
      });
      if (!res.ok) {
        if (res.status === 404) {
          if (myChatStatusEl) {
            myChatStatusEl.textContent = 'Chat history index is not ready for this VOD yet.';
          }
          return;
        }
        if (!background && myChatStatusEl) {
          myChatStatusEl.textContent = 'Could not load your chat messages — click My Chat to retry.';
        }
        scheduleAutoRetry();
        return;
      }
      const data = await res.json();
      const incoming = Array.isArray(data) ? data : [];
      for (const m of incoming) {
        const key = core.messageKey(m);
        if (!key || seenKeys.has(key)) continue;
        seenKeys.add(key);
        messages.push(m);
      }
      messages.sort((a, b) => core.messageOffsetMs(a) - core.messageOffsetMs(b));
      loaded = true;
      autoRetries = 0;
      syncBadges(messages.length);
      renderList(false);
    } catch {
      if (!background && myChatStatusEl) {
        myChatStatusEl.textContent = 'Could not load your chat messages — click My Chat to retry.';
      }
      scheduleAutoRetry();
    } finally {
      window.clearTimeout(timeoutTimer);
      timeoutTimer = 0;
      window.clearTimeout(spinnerTimer);
      spinnerTimer = 0;
      if (fetchAbort === ctrl) fetchAbort = null;
      loading = false;
      if (myChatLoadingEl) myChatLoadingEl.hidden = true;
    }
  }

  function ingestLiveOwnMessages(incoming) {
    if (!currentUserId || !Array.isArray(incoming) || incoming.length === 0) return;
    let added = 0;
    const newlyAdded = [];
    for (const m of incoming) {
      if (!core.isOwnMessage(m, currentUserId)) continue;
      const key = core.messageKey(m);
      if (!key || seenKeys.has(key)) continue;
      seenKeys.add(key);
      messages.push(m);
      newlyAdded.push(m);
      added += 1;
    }
    if (added === 0) return;

    if (loaded) {
      syncBadges(messages.length);
      const q = myChatFilterEl ? myChatFilterEl.value.trim() : '';
      if (q) {
        renderList(true);
      } else if (myChatListEl) {
        const atEnd = renderedCount >= filtered.length;
        filtered = messages;
        if (myChatFilterEl) myChatFilterEl.hidden = messages.length <= 6;
        if (myChatStatusEl) {
          myChatStatusEl.textContent = `${messages.length} message${messages.length === 1 ? '' : 's'} · Click any timestamp to jump there.`;
        }
        if (atEnd) {
          appendSlice(newlyAdded.length);
        } else {
          updateMoreUI();
        }
      }
    } else {
      const currentShown = Number(myChatTabCountEl?.textContent || cfg.myChatCount || 0);
      syncBadges((Number.isFinite(currentShown) ? currentShown : 0) + added);
    }
  }

  function cleanup() {
    window.clearTimeout(timeoutTimer);
    timeoutTimer = 0;
    window.clearTimeout(spinnerTimer);
    spinnerTimer = 0;
    window.clearTimeout(retryTimer);
    retryTimer = 0;
    if (fetchAbort) {
      fetchAbort.abort();
      fetchAbort = null;
    }
    loading = false;
    if (myChatLoadingEl) myChatLoadingEl.hidden = true;
  }

  const onTabOpen = () => {
    ensureLoaded({ background: false });
  };
  myChatRadio?.addEventListener('change', () => {
    if (myChatRadio.checked) onTabOpen();
  });
  myChatLabel?.addEventListener('click', onTabOpen);
  myChatMobileTab?.addEventListener('click', onTabOpen);

  myChatMoreBtn?.addEventListener('click', () => {
    appendSlice(MYCHAT_PAGE_SIZE);
  });
  myChatFilterEl?.addEventListener('input', () => {
    renderList(false);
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
      dispatchVodEvent(VOD_EVENTS.SEEKTO, { timeMs: seekMs });
    }
  });

  // Prefetch immediately when logged-in user has messages (or stream is live / tab restored checked)
  // so opening My Chat is instant (0ms) instead of flashing a spinner on click.
  if (
    currentUserId &&
    myChatListEl &&
    (getIsLive() || Number(cfg.myChatCount || 0) > 0 || !cfg.myChatIndexed || myChatRadio?.checked)
  ) {
    ensureLoaded({ background: !myChatRadio?.checked });
  }

  return {
    ensureLoaded,
    ingestLiveOwnMessages,
    cleanup,
    rerenderIfLoaded: () => {
      if (loaded && messages.length > 0) renderList(true);
    },
  };
}
