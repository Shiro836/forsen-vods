// Segment focus mode bar, YouTube/custom link navigation, chapter clicks,
// HTMX links/chapters swap sync, and shared SSE live-to-offline sync.

import { formatTime } from './player_core.js';
import { saveSegmentAutoplay } from './player_storage.js';
import { blurOnPointerClick } from './player_controls.js';

function formatCompactClockMs(ms) {
  const totalSec = Math.max(0, Math.floor((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  const pad = (n) => String(n).padStart(2, '0');
  if (h > 0) return `${h}:${pad(m)}:${pad(s)}`;
  return `${pad(m)}:${pad(s)}`;
}

export function buildLinkExternalURL(link) {
  const rawURL = String(link?.url || '').trim();
  const ytStartSec = Number(link?.yt_start_sec || 0);
  if (!rawURL || !Number.isFinite(ytStartSec) || ytStartSec <= 0) return rawURL;
  try {
    const u = new URL(rawURL);
    const host = u.hostname.toLowerCase();
    const isYouTube = host === 'youtube.com' || host.endsWith('.youtube.com') || host === 'youtu.be';
    if (!isYouTube || u.searchParams.has('t')) return rawURL;
    const sep = u.search ? '&' : '?';
    return `${rawURL}${sep}t=${Math.floor(ytStartSec)}s`;
  } catch {
    return rawURL;
  }
}

export function createSegmentsController({
  core,
  controller,
  video,
  container,
  timeline,
  dispatchAction,
  syncProgressUI,
  showStatus,
  onChaptersUpdated,
  reloadOfflineManifest,
  elements,
}) {
  const {
    scrubContainer,
    segmentFocusBar,
    segmentFocusTitle,
    segmentFocusMeta,
    segmentPrevBtn,
    segmentNextBtn,
    segmentAutoplayInput,
    segmentExternalBtn,
    exitSegmentFocusBtn,
    vodLinksPanel,
    watchDetails,
    liveEdgeBtn,
    btnToggleClip,
    btnSetStart,
    btnSetEnd,
  } = elements;

  let boundSseSource = null;

  function updateSegmentRowHighlights() {
    const listEl = document.getElementById('vod-links-list');
    if (!listEl) return;
    const activeLink = controller.getState().activeLink;
    listEl.querySelectorAll('.vod-link-row').forEach((row) => {
      row.classList.toggle('is-active', activeLink !== null && row.dataset.linkId === activeLink.id);
    });
  }

  function renderSegmentFocusBar() {
    if (!segmentFocusBar) return;
    const state = controller.getState();
    const { activeLink, activeLinkIndex, links, segmentNextReady } = state;

    if (!activeLink) {
      segmentFocusBar.hidden = true;
      segmentNextBtn?.classList.remove('is-next-ready');
      return;
    }

    segmentFocusBar.hidden = false;
    if (segmentFocusTitle) {
      segmentFocusTitle.textContent = activeLink.title || 'Untitled Segment';
    }
    if (segmentFocusMeta) {
      const watched = formatCompactClockMs(
        activeLink.watched_ms || Math.max(0, (activeLink.end_ms || 0) - (activeLink.start_ms || 0)),
      );
      if (activeLink.yt_duration_ms > 0) {
        segmentFocusMeta.textContent = `Watched ${watched} / ${formatCompactClockMs(activeLink.yt_duration_ms)}`;
      } else {
        segmentFocusMeta.textContent = `Watched ${watched}`;
      }
    }
    if (segmentPrevBtn) segmentPrevBtn.disabled = activeLinkIndex <= 0;
    if (segmentNextBtn) {
      segmentNextBtn.disabled = activeLinkIndex < 0 || activeLinkIndex >= links.length - 1;
      segmentNextBtn.classList.toggle('is-next-ready', Boolean(segmentNextReady && !segmentNextBtn.disabled));
    }
    if (segmentAutoplayInput) {
      segmentAutoplayInput.checked = Boolean(state.segmentAutoplay);
    }
    if (segmentExternalBtn) {
      const extUrl = buildLinkExternalURL(activeLink);
      if (extUrl) {
        segmentExternalBtn.href = extUrl;
        segmentExternalBtn.textContent = activeLink.kind === 'youtube' ? 'YouTube \u2197' : 'Open Link \u2197';
        segmentExternalBtn.hidden = false;
      } else {
        segmentExternalBtn.hidden = true;
      }
    }
  }

  function syncSegmentModeUI() {
    const state = controller.getState();
    scrubContainer?.classList.toggle('is-segment-zoomed', core.isZoomedState(state));
    renderSegmentFocusBar();
    updateSegmentRowHighlights();
    timeline.renderTimelineOverlays();
  }

  function syncNextReadyState(state) {
    if (segmentNextBtn) {
      segmentNextBtn.classList.toggle('is-next-ready', Boolean(state.segmentNextReady && !segmentNextBtn.disabled));
    }
  }

  function enterSegmentFocusUI(linkId, seekNow = true, play = false) {
    const prevMode = controller.getState().mode;
    const prevLinkId = controller.getState().activeLink?.id || '';
    dispatchAction({ type: 'ENTER_SEGMENT_FOCUS', linkId, seekNow, play });
    const nextState = controller.getState();
    const entered = core.isZoomedState(nextState) && nextState.activeLink?.id === linkId;
    if (entered || prevMode !== nextState.mode || prevLinkId !== (nextState.activeLink?.id || '')) {
      syncSegmentModeUI();
      if (!seekNow) syncProgressUI(false);
    }
    return entered;
  }

  function exitSegmentFocusUI() {
    if (!core.isZoomedState(controller.getState())) return;
    dispatchAction({ type: 'EXIT_SEGMENT_FOCUS', currentTimeSec: video.currentTime || 0 });
    syncSegmentModeUI();
    syncProgressUI(false);
  }

  // Segment focus bar & links list controls.
  exitSegmentFocusBtn?.addEventListener('click', (evt) => {
    exitSegmentFocusUI();
    blurOnPointerClick(evt, exitSegmentFocusBtn);
  });
  segmentPrevBtn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'PREV_SEGMENT' });
    syncSegmentModeUI();
    blurOnPointerClick(evt, segmentPrevBtn);
  });
  segmentNextBtn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'NEXT_SEGMENT' });
    syncSegmentModeUI();
    blurOnPointerClick(evt, segmentNextBtn);
  });
  segmentAutoplayInput?.addEventListener('change', () => {
    const enabled = Boolean(segmentAutoplayInput.checked);
    saveSegmentAutoplay(enabled);
    dispatchAction({ type: 'SET_SEGMENT_AUTOPLAY', enabled });
    segmentAutoplayInput.blur();
  });

  vodLinksPanel?.addEventListener('click', (evt) => {
    const trigger = evt.target instanceof Element ? evt.target.closest('.vod-link-trigger') : null;
    if (!trigger) return;
    const linkId = trigger.getAttribute('data-link-id');
    if (linkId && enterSegmentFocusUI(linkId, true, true)) {
      const headerEl = document.querySelector('.site-header');
      const topOffset = headerEl ? headerEl.getBoundingClientRect().bottom : 0;
      if (core.shouldScrollPlayerIntoView(container.getBoundingClientRect(), window.innerHeight, topOffset)) {
        container.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
      }
      if (evt.detail > 0 && trigger instanceof HTMLElement) trigger.blur();
    }
  });

  // Sync links and chapters when HTMX/SSE swaps #vod-links-dynamic or #vod-chapters-dynamic.
  document.addEventListener('htmx:afterSwap', (evt) => {
    const target = evt.target;
    if (!(target instanceof Element)) return;

    const linksDataEl =
      target.id === 'vod-links-dynamic'
        ? target.querySelector('#vod-links-data')
        : target.querySelector('#vod-links-dynamic #vod-links-data');
    if (linksDataEl) {
      try {
        const parsed = JSON.parse(linksDataEl.textContent || '[]');
        if (Array.isArray(parsed)) {
          if (vodLinksPanel && parsed.length > 0) vodLinksPanel.hidden = false;
          dispatchAction({
            type: 'SYNC_LINKS',
            links: parsed,
            currentTimeSec: video.currentTime || 0,
          });
          syncSegmentModeUI();
        }
      } catch {
        // Ignore malformed links payload
      }
    }

    const chaptersDataEl =
      target.id === 'vod-chapters-dynamic'
        ? target.querySelector('#vod-chapters-data')
        : target.querySelector('#vod-chapters-dynamic #vod-chapters-data');
    if (chaptersDataEl) {
      try {
        const parsedCh = JSON.parse(chaptersDataEl.textContent || '[]');
        if (Array.isArray(parsedCh)) {
          onChaptersUpdated(parsedCh);
        }
      } catch {
        // Ignore malformed chapters payload
      }
    }
  });

  // Shared SSE: listen for live -> offline archive transition.
  function attachArchiveSSE(source) {
    if (!source || source === boundSseSource) return;
    boundSseSource = source;
    source.addEventListener('archive.updated', (evt) => {
      let payload;
      try {
        payload = JSON.parse(evt.data || '{}');
      } catch {
        return;
      }
      if (payload.status === 'recorded' && controller.getState().isLive) {
        dispatchAction({ type: 'SET_LIVE_STATUS', isLive: false });
        if (liveEdgeBtn) liveEdgeBtn.hidden = true;
        reloadOfflineManifest();
        showStatus('Stream ended — watching VOD');
      }
    });
  }

  if (window.__bajSseSource) attachArchiveSSE(window.__bajSseSource);
  window.addEventListener('baj:sse-open', (evt) => {
    attachArchiveSSE(evt.detail?.source);
  });

  // Exit segment focus when Cut Clip tools engage.
  [btnToggleClip, btnSetStart, btnSetEnd].forEach((el) => {
    el?.addEventListener(
      'click',
      (evt) => {
        if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
        if (el === btnToggleClip) blurOnPointerClick(evt, el);
      },
      true,
    );
  });
  window.addEventListener('vod:exitsegmentfocus', () => exitSegmentFocusUI());

  // Delegated "Use current time" buttons (works for both Add Segment & swapped Edit Segment forms).
  document.addEventListener('click', (evt) => {
    const btn = evt.target instanceof Element ? evt.target.closest('[data-fill-current-time]') : null;
    if (!btn) return;
    const targetId = btn.getAttribute('data-fill-current-time');
    const input = targetId ? document.getElementById(targetId) : null;
    if (input && 'value' in input) {
      input.value = formatTime(Math.floor(video.currentTime || 0), true);
    }
  });

  // Delegated chapter card clicks (survives HTMX SSE swaps of #vod-chapters-dynamic).
  watchDetails?.addEventListener('click', (evt) => {
    const card = evt.target instanceof Element ? evt.target.closest('.chapter-card') : null;
    if (!card) return;
    if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
    const offsetMs = Number(card.getAttribute('data-offset-ms') || '0');
    if (Number.isFinite(offsetMs)) {
      dispatchAction({ type: 'REQUEST_SEEK', seconds: offsetMs / 1000 });
      video.play().catch(() => {});
    }
    blurOnPointerClick(evt, card);
  });

  return {
    renderSegmentFocusBar,
    syncSegmentModeUI,
    syncNextReadyState,
    enterSegmentFocusUI,
    exitSegmentFocusUI,
  };
}
