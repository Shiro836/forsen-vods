// Chat sidebar UI controls: collapse/expand, desktop drag-to-resize,
// display preferences (timestamps/badges/size), sync offset UI, and emote hover preview.

import {
  VOD_EVENTS,
  safeStorageGet,
  safeStorageRemove,
  safeStorageSet,
} from './vod_shared.js';

const LEGACY_GLOBAL_KEY_OFFSET = 'forsen_vods_chat_offset_ms';
const STORAGE_KEY_OFFSET_PREFIX = 'forsen_vods_chat_offset_ms:';
const STORAGE_KEY_COLLAPSED = 'forsen_vods_chat_collapsed';
const STORAGE_KEY_WIDTH = 'forsen_vods_chat_width';
const STORAGE_KEY_TIMESTAMPS = 'forsen_vods_chat_timestamps';
const STORAGE_KEY_BADGES = 'forsen_vods_chat_badges';
const STORAGE_KEY_SIZE = 'forsen_vods_chat_size';

const PROVIDER_LABELS = Object.freeze({
  '7tv': '7TV',
  bttv: 'BTTV',
  ffz: 'FFZ',
  twitch: 'Twitch',
});

function formatOffsetLabel(ms) {
  const sec = ms / 1000;
  if (sec === 0) return '0s';
  const sign = sec > 0 ? '+' : '';
  return `${sign}${sec.toFixed(1)}s`;
}

export function createChatUIController({ core, shell, sidebar, viewport, listEl, archiveId = '' }) {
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

  // --- Collapse / expand with persistence ---
  const setChatCollapsed = (collapsed, persist = true) => {
    const next = Boolean(collapsed);
    shell?.classList.toggle('is-chat-collapsed', next);
    expandChatBtn?.setAttribute('aria-expanded', String(!next));
    closeChatBtn?.setAttribute('aria-expanded', String(!next));
    if (persist) safeStorageSet(STORAGE_KEY_COLLAPSED, next);
  };

  if (safeStorageGet(STORAGE_KEY_COLLAPSED) === 'true') {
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
  window.addEventListener(VOD_EVENTS.TOGGLECHAT, () => {
    setChatCollapsed(!shell?.classList.contains('is-chat-collapsed'));
  });

  // --- Drag-to-resize chat width on desktop (double-click resets to auto-fit 16:9) ---
  const applyChatWidth = (px, persist = false) => {
    if (!shell) return;
    const clamped = core.clampChatWidthPx(px);
    shell.classList.add('has-custom-chat-width');
    shell.style.setProperty('--chat-width', `${clamped}px`);
    if (persist) safeStorageSet(STORAGE_KEY_WIDTH, clamped);
  };

  const resetAutoChatWidth = () => {
    if (!shell) return;
    shell.classList.remove('has-custom-chat-width');
    shell.style.removeProperty('--chat-width');
    safeStorageRemove(STORAGE_KEY_WIDTH);
  };

  const savedWidth = safeStorageGet(STORAGE_KEY_WIDTH);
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
    if (persist) safeStorageSet(STORAGE_KEY_TIMESTAMPS, show);
  };
  const applyBadgesPref = (show, persist = false) => {
    sidebar?.classList.toggle('chat-hide-badges', !show);
    if (prefBadges) prefBadges.checked = show;
    if (persist) safeStorageSet(STORAGE_KEY_BADGES, show);
  };
  const applySizePref = (size, persist = false) => {
    const valid = ['sm', 'md', 'lg'].includes(size) ? size : 'md';
    if (sidebar) sidebar.setAttribute('data-chat-size', valid);
    sizeBtns.forEach((btn) => {
      const active = btn.getAttribute('data-chat-size') === valid;
      btn.classList.toggle('is-active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
    if (persist) safeStorageSet(STORAGE_KEY_SIZE, valid);
  };

  applyTimestampsPref(safeStorageGet(STORAGE_KEY_TIMESTAMPS) !== 'false', false);
  applyBadgesPref(safeStorageGet(STORAGE_KEY_BADGES) !== 'false', false);
  applySizePref(safeStorageGet(STORAGE_KEY_SIZE) || 'md', false);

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
      const img =
        evt.target instanceof HTMLImageElement && evt.target.classList.contains('chat-emote')
          ? evt.target
          : null;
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
      const centerX = Math.max(
        84,
        Math.min(sideRect.width - 84, imgRect.left - sideRect.left + imgRect.width / 2),
      );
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

  // --- Per-VOD sync offset persistence & controls ---
  // Clear legacy global offset key so an adjustment on one VOD never silently shifts others.
  safeStorageRemove(LEGACY_GLOBAL_KEY_OFFSET);
  const offsetStorageKey = archiveId ? `${STORAGE_KEY_OFFSET_PREFIX}${archiveId}` : '';

  let syncOffsetMs = (() => {
    if (!offsetStorageKey) return 0;
    const raw = safeStorageGet(offsetStorageKey);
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

  function bindOffsetControls(onChange) {
    const applySyncOffset = (nextMs) => {
      syncOffsetMs = core.clampChatOffsetMs(nextMs);
      syncOffsetUI();
      if (offsetStorageKey) {
        if (syncOffsetMs === 0) {
          safeStorageRemove(offsetStorageKey);
        } else {
          safeStorageSet(offsetStorageKey, syncOffsetMs);
        }
      }
      onChange?.(syncOffsetMs);
    };

    offsetSlider?.addEventListener('input', () => {
      const sec = Number(offsetSlider.value);
      applySyncOffset(Math.round((Number.isFinite(sec) ? sec : 0) * 1000));
    });

    settingsMenu?.addEventListener('click', (evt) => {
      const deltaBtn =
        evt.target instanceof Element ? evt.target.closest('[data-chat-offset-delta]') : null;
      if (deltaBtn) {
        const delta = Number(deltaBtn.getAttribute('data-chat-offset-delta')) || 0;
        applySyncOffset(syncOffsetMs + delta);
        return;
      }
      const resetBtn =
        evt.target instanceof Element ? evt.target.closest('[data-chat-offset-reset]') : null;
      if (resetBtn) {
        applySyncOffset(0);
      }
    });
  }

  return {
    getSyncOffsetMs: () => syncOffsetMs,
    bindOffsetControls,
  };
}
