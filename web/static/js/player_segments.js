// Segment focus mode bar, in-player Up Next overlay, YouTube/custom link navigation,
// live "Now Watching" link tracking, Quick-Jump player menu, links filter,
// chapter clicks, HTMX SSE swaps, and live-to-offline sync.

import { formatTime } from './player_core.js';
import { saveSegmentAutoplay } from './player_storage.js';
import { blurOnPointerClick } from './player_controls.js';
import { onSharedSseOpen } from './player_sse.js';
import { VOD_EVENTS } from './vod_shared.js';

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
  getChapters,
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
    segmentFocusIndex,
    segmentFocusThumb,
    segmentFocusTitle,
    segmentFocusMeta,
    segmentPrevBtn,
    segmentNextBtn,
    segmentCutBtn,
    segmentAutoplayInput,
    settingsAutoplayInput,
    segmentExternalBtn,
    exitSegmentFocusBtn,
    upnextOverlay,
    upnextKicker,
    upnextThumb,
    upnextTitle,
    upnextSub,
    upnextPlayBtn,
    upnextReplayBtn,
    upnextFullVodBtn,
    upnextDismissBtn,
    quickJumpMenu,
    quickJumpList,
    vodLinksPanel,
    watchDetails,
    liveEdgeBtn,
    btnToggleClip,
    btnSetStart,
    btnSetEnd,
    presetActiveLinkBtn,
  } = elements;

  let boundSseSource = null;
  let nowPlayingLinkId = '';
  let upnextDismissedForId = '';

  function openClipForLink(link) {
    if (!link) return;
    if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
    window.dispatchEvent(
      new CustomEvent(VOD_EVENTS.OPENCLIP, {
        detail: {
          startMs: Math.max(0, Number(link.start_ms) || 0),
          endMs: Math.max(1000, Number(link.end_ms) || 0),
          label: link.title || 'Segment',
        },
      }),
    );
  }

  function updateSegmentRowHighlights() {
    const listEl = document.getElementById('vod-links-list');
    if (!listEl) return;
    const activeLink = controller.getState().activeLink;
    listEl.querySelectorAll('.vod-link-row').forEach((row) => {
      const id = row.dataset.linkId || '';
      row.classList.toggle('is-active', activeLink !== null && id === activeLink.id);
      row.classList.toggle('is-now-playing', activeLink === null && nowPlayingLinkId !== '' && id === nowPlayingLinkId);
    });
  }

  function updateNowWatchingLink(ms) {
    const state = controller.getState();
    const link = core.isZoomedState(state) ? state.activeLink : core.findLinkAt(state.links, ms);
    const nextId = link?.id || '';
    if (nextId !== nowPlayingLinkId) {
      nowPlayingLinkId = nextId;
      updateSegmentRowHighlights();
      if (presetActiveLinkBtn) {
        presetActiveLinkBtn.hidden = !link;
        if (link) {
          presetActiveLinkBtn.dataset.linkStartMs = String(link.start_ms || 0);
          presetActiveLinkBtn.dataset.linkEndMs = String(link.end_ms || 0);
        }
      }
    }
  }

  function syncShareMenuSegmentVisibility() {
    const shareSegItem = document.getElementById('btn-share-segment-item');
    if (shareSegItem) {
      shareSegItem.hidden = !core.isZoomedState(controller.getState());
    }
  }

  function syncAutoplayInputs(enabled) {
    const val = Boolean(enabled);
    if (segmentAutoplayInput) segmentAutoplayInput.checked = val;
    if (settingsAutoplayInput) settingsAutoplayInput.checked = val;
  }

  function setAutoplayEnabled(enabled) {
    const val = Boolean(enabled);
    saveSegmentAutoplay(val);
    dispatchAction({ type: 'SET_SEGMENT_AUTOPLAY', enabled: val });
    syncAutoplayInputs(val);
  }

  function renderUpNextOverlay(state) {
    if (!upnextOverlay) return;
    const show = Boolean(
      core.isZoomedState(state) &&
        state.segmentAutoPaused &&
        state.activeLink &&
        upnextDismissedForId !== state.activeLink.id,
    );
    if (!show) {
      upnextOverlay.hidden = true;
      return;
    }

    const hasNext = state.activeLinkIndex >= 0 && state.activeLinkIndex < state.links.length - 1;
    const nextLink = hasNext ? state.links[state.activeLinkIndex + 1] : null;

    if (nextLink) {
      if (upnextKicker) upnextKicker.textContent = `Up Next (${state.activeLinkIndex + 2} / ${state.links.length})`;
      if (upnextTitle) upnextTitle.textContent = nextLink.title || 'Next Segment';
      if (upnextSub) {
        const parts = [];
        if (nextLink.channel_name) parts.push(nextLink.channel_name);
        const w = formatCompactClockMs(
          nextLink.watched_ms || Math.max(0, (nextLink.end_ms || 0) - (nextLink.start_ms || 0)),
        );
        parts.push(nextLink.yt_duration_ms > 0 ? `${w} / ${formatCompactClockMs(nextLink.yt_duration_ms)}` : w);
        upnextSub.textContent = parts.join(' · ');
      }
      if (upnextThumb) {
        if (nextLink.thumbnail_key) {
          upnextThumb.src = `/media/${nextLink.thumbnail_key}`;
          upnextThumb.hidden = false;
        } else {
          upnextThumb.hidden = true;
        }
      }
      if (upnextPlayBtn) {
        upnextPlayBtn.textContent = 'Play Next';
        upnextPlayBtn.hidden = false;
      }
    } else {
      if (upnextKicker) upnextKicker.textContent = 'Last Link Finished';
      if (upnextTitle) upnextTitle.textContent = state.activeLink.title || 'Segment Finished';
      if (upnextSub) upnextSub.textContent = 'Continue watching the full VOD or replay this link.';
      if (upnextThumb) upnextThumb.hidden = true;
      if (upnextPlayBtn) upnextPlayBtn.hidden = true;
    }

    upnextOverlay.hidden = false;
  }

  function renderSegmentFocusBar() {
    if (!segmentFocusBar) return;
    const state = controller.getState();
    const { activeLink, activeLinkIndex, links, segmentNextReady } = state;

    syncShareMenuSegmentVisibility();

    if (!activeLink) {
      segmentFocusBar.hidden = true;
      segmentNextBtn?.classList.remove('is-next-ready');
      renderUpNextOverlay(state);
      return;
    }

    segmentFocusBar.hidden = false;
    if (segmentFocusIndex) {
      segmentFocusIndex.textContent =
        activeLinkIndex >= 0 && links.length > 0 ? `${activeLinkIndex + 1} / ${links.length}` : 'Watching';
    }
    if (segmentFocusThumb) {
      if (activeLink.thumbnail_key) {
        segmentFocusThumb.src = `/media/${activeLink.thumbnail_key}`;
        segmentFocusThumb.hidden = false;
      } else {
        segmentFocusThumb.hidden = true;
      }
    }
    if (segmentFocusTitle) {
      segmentFocusTitle.textContent = activeLink.title || 'Untitled Segment';
    }
    if (segmentFocusMeta) {
      const watched = formatCompactClockMs(
        activeLink.watched_ms || Math.max(0, (activeLink.end_ms || 0) - (activeLink.start_ms || 0)),
      );
      const parts = [];
      if (activeLink.channel_name) parts.push(activeLink.channel_name);
      parts.push(
        activeLink.yt_duration_ms > 0
          ? `Watched ${watched} / ${formatCompactClockMs(activeLink.yt_duration_ms)}`
          : `Watched ${watched}`,
      );
      segmentFocusMeta.textContent = parts.join(' · ');
    }
    if (segmentPrevBtn) segmentPrevBtn.disabled = activeLinkIndex <= 0;
    if (segmentNextBtn) {
      segmentNextBtn.disabled = activeLinkIndex < 0 || activeLinkIndex >= links.length - 1;
      segmentNextBtn.classList.toggle('is-next-ready', Boolean(segmentNextReady && !segmentNextBtn.disabled));
    }
    syncAutoplayInputs(state.segmentAutoplay);
    if (segmentExternalBtn) {
      const extUrl = buildLinkExternalURL(activeLink);
      if (extUrl) {
        segmentExternalBtn.href = extUrl;
        const labelEl = document.getElementById('btn-segment-external-label');
        const text = activeLink.kind === 'youtube' ? 'YouTube' : 'Open';
        if (labelEl) {
          labelEl.textContent = text;
        } else {
          segmentExternalBtn.textContent = text;
        }
        segmentExternalBtn.hidden = false;
      } else {
        segmentExternalBtn.hidden = true;
      }
    }
    renderUpNextOverlay(state);
  }

  function renderQuickJumpMenu() {
    if (!quickJumpList) return;
    quickJumpList.textContent = '';
    const chapters = typeof getChapters === 'function' ? getChapters() : [];
    const state = controller.getState();
    const links = Array.isArray(state.links) ? state.links : [];
    const frag = document.createDocumentFragment();

    if (chapters.length > 0) {
      const groupHead = document.createElement('div');
      groupHead.className = 'ctrl-jump-group-label';
      groupHead.textContent = `Chapters (${chapters.length})`;
      frag.appendChild(groupHead);

      chapters.forEach((ch, idx) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'ctrl-jump-item';
        btn.dataset.jumpKind = 'chapter';
        btn.dataset.offsetMs = String(ch.offset_ms || 0);

        const ts = document.createElement('span');
        ts.className = 'ctrl-jump-time tabular-nums';
        ts.textContent = formatTime((ch.offset_ms || 0) / 1000, true);

        const name = document.createElement('span');
        name.className = 'ctrl-jump-name';
        name.textContent = ch.game_name || `Chapter ${idx + 1}`;

        btn.append(ts, name);
        frag.appendChild(btn);
      });
    }

    if (links.length > 0) {
      const groupHead = document.createElement('div');
      groupHead.className = 'ctrl-jump-group-label';
      groupHead.textContent = `Links (${links.length})`;
      frag.appendChild(groupHead);

      links.forEach((link) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'ctrl-jump-item';
        if (state.activeLink && state.activeLink.id === link.id) {
          btn.classList.add('is-active');
        }
        btn.dataset.jumpKind = 'link';
        btn.dataset.linkId = link.id;

        const ts = document.createElement('span');
        ts.className = 'ctrl-jump-time tabular-nums';
        ts.textContent = formatTime((link.start_ms || 0) / 1000, true);

        const name = document.createElement('span');
        name.className = 'ctrl-jump-name';
        name.textContent = link.title || 'Untitled Segment';

        btn.append(ts, name);
        frag.appendChild(btn);
      });
    }

    quickJumpList.appendChild(frag);
  }

  function syncSegmentModeUI() {
    const state = controller.getState();
    upnextDismissedForId = '';
    scrubContainer?.classList.toggle('is-segment-zoomed', core.isZoomedState(state));
    renderSegmentFocusBar();
    updateSegmentRowHighlights();
    renderQuickJumpMenu();
    timeline.renderTimelineOverlays();
  }

  function syncNextReadyState(state) {
    if (segmentNextBtn) {
      segmentNextBtn.classList.toggle('is-next-ready', Boolean(state.segmentNextReady && !segmentNextBtn.disabled));
    }
    if (!state.segmentAutoPaused) {
      upnextDismissedForId = '';
    }
    renderUpNextOverlay(state);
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

  function prevSegment() {
    const state = controller.getState();
    if (core.isZoomedState(state)) {
      dispatchAction({ type: 'PREV_SEGMENT' });
      syncSegmentModeUI();
      return;
    }
    if (state.links.length > 0) {
      const curMs = (video.currentTime || 0) * 1000;
      let prev = null;
      for (let i = state.links.length - 1; i >= 0; i -= 1) {
        if ((state.links[i].start_ms || 0) < curMs - 4000) {
          prev = state.links[i];
          break;
        }
      }
      if (prev) enterSegmentFocusUI(prev.id, true, true);
    }
  }

  function nextSegment() {
    const state = controller.getState();
    if (core.isZoomedState(state)) {
      dispatchAction({ type: 'NEXT_SEGMENT' });
      syncSegmentModeUI();
      return;
    }
    if (state.links.length > 0) {
      const curMs = (video.currentTime || 0) * 1000;
      const next = state.links.find((l) => (l.start_ms || 0) > curMs + 1000) || state.links[0];
      if (next) enterSegmentFocusUI(next.id, true, true);
    }
  }

  // Segment focus bar & Up Next overlay actions.
  exitSegmentFocusBtn?.addEventListener('click', (evt) => {
    exitSegmentFocusUI();
    blurOnPointerClick(evt, exitSegmentFocusBtn);
  });
  segmentPrevBtn?.addEventListener('click', (evt) => {
    prevSegment();
    blurOnPointerClick(evt, segmentPrevBtn);
  });
  segmentNextBtn?.addEventListener('click', (evt) => {
    nextSegment();
    blurOnPointerClick(evt, segmentNextBtn);
  });
  segmentCutBtn?.addEventListener('click', (evt) => {
    openClipForLink(controller.getState().activeLink);
    blurOnPointerClick(evt, segmentCutBtn);
  });
  segmentAutoplayInput?.addEventListener('change', () => {
    setAutoplayEnabled(segmentAutoplayInput.checked);
    segmentAutoplayInput.blur();
  });
  settingsAutoplayInput?.addEventListener('change', () => {
    setAutoplayEnabled(settingsAutoplayInput.checked);
  });

  upnextPlayBtn?.addEventListener('click', (evt) => {
    nextSegment();
    blurOnPointerClick(evt, upnextPlayBtn);
  });
  upnextReplayBtn?.addEventListener('click', (evt) => {
    const st = controller.getState();
    if (core.isZoomedState(st)) {
      dispatchAction({ type: 'REQUEST_SEEK', seconds: st.zoomStartSec });
      video.play().catch(() => {});
    }
    blurOnPointerClick(evt, upnextReplayBtn);
  });
  upnextFullVodBtn?.addEventListener('click', (evt) => {
    exitSegmentFocusUI();
    video.play().catch(() => {});
    blurOnPointerClick(evt, upnextFullVodBtn);
  });
  upnextDismissBtn?.addEventListener('click', (evt) => {
    const st = controller.getState();
    upnextDismissedForId = st.activeLink?.id || 'dismissed';
    if (upnextOverlay) upnextOverlay.hidden = true;
    blurOnPointerClick(evt, upnextDismissBtn);
  });

  // Quick-jump popover inside the player.
  quickJumpList?.addEventListener('click', (evt) => {
    const btn = evt.target instanceof Element ? evt.target.closest('.ctrl-jump-item') : null;
    if (!btn) return;
    const kind = btn.dataset.jumpKind;
    if (kind === 'link' && btn.dataset.linkId) {
      enterSegmentFocusUI(btn.dataset.linkId, true, true);
    } else if (kind === 'chapter') {
      if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
      const offsetMs = Number(btn.dataset.offsetMs || '0');
      if (Number.isFinite(offsetMs)) {
        dispatchAction({ type: 'REQUEST_SEEK', seconds: offsetMs / 1000 });
        video.play().catch(() => {});
      }
    }
    if (quickJumpMenu && typeof quickJumpMenu.hidePopover === 'function') {
      quickJumpMenu.hidePopover();
    }
  });

  // Links list interactions: play link, cut link, toggle mod edit panel, filter input.
  function applyLinksFilter(rawQuery) {
    const listEl = document.getElementById('vod-links-list');
    const emptyEl = document.getElementById('vod-links-no-matches');
    if (!listEl) return;
    const q = String(rawQuery || '').trim().toLowerCase();
    let visible = 0;
    listEl.querySelectorAll('.vod-link-row').forEach((row) => {
      const hay = (row.getAttribute('data-search') || '').toLowerCase();
      const match = !q || hay.includes(q);
      row.hidden = !match;
      if (match) visible += 1;
    });
    if (emptyEl) emptyEl.hidden = visible > 0 || q === '';
  }

  vodLinksPanel?.addEventListener('input', (evt) => {
    if (evt.target instanceof HTMLInputElement && evt.target.id === 'vod-links-filter') {
      applyLinksFilter(evt.target.value);
    }
  });

  vodLinksPanel?.addEventListener('click', (evt) => {
    const cutBtn = evt.target instanceof Element ? evt.target.closest('[data-cut-link-id]') : null;
    if (cutBtn) {
      const id = cutBtn.getAttribute('data-cut-link-id');
      const link = controller.getState().links.find((l) => l && l.id === id);
      if (link) openClipForLink(link);
      return;
    }

    const editBtn = evt.target instanceof Element ? evt.target.closest('[data-toggle-edit]') : null;
    if (editBtn) {
      const panelId = editBtn.getAttribute('data-toggle-edit');
      const panel = panelId ? document.getElementById(panelId) : null;
      if (panel) {
        const nextOpen = panel.hidden;
        panel.hidden = !nextOpen;
        editBtn.setAttribute('aria-expanded', String(nextOpen));
      }
      return;
    }

    const trigger = evt.target instanceof Element ? evt.target.closest('.vod-link-trigger') : null;
    if (!trigger) return;
    const linkId = trigger.getAttribute('data-link-id');
    if (linkId && enterSegmentFocusUI(linkId, true, true)) {
      if (core.shouldScrollPlayerIntoView(container.getBoundingClientRect(), window.innerHeight, 0)) {
        container.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
      }
      if (evt.detail > 0 && trigger instanceof HTMLElement) trigger.blur();
    }
  });

  // Avoid wiping an open mod segment edit form when an SSE links.updated refresh arrives.
  document.addEventListener('htmx:beforeRequest', (evt) => {
    const elt = evt.detail?.elt;
    if (!(elt instanceof Element) || elt.id !== 'vod-links-dynamic') return;
    if (elt.querySelector('.vod-link-edit-panel:not([hidden])')) {
      evt.preventDefault();
    }
  });

  // Sync links, chapters, and clips counts when HTMX/SSE swaps partials.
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
          const countEl = document.getElementById('wtab-links-count');
          if (countEl) countEl.textContent = String(parsed.length);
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
          renderQuickJumpMenu();
        }
      } catch {
        // Ignore malformed chapters payload
      }
    }

    const clipsDyn =
      target.id === 'vod-clips-dynamic' ? target : target.querySelector('#vod-clips-dynamic');
    if (clipsDyn) {
      const cCount = clipsDyn.getAttribute('data-clips-count');
      const badge = document.getElementById('wtab-clips-count');
      if (badge && cCount !== null) badge.textContent = cCount;
    }

    if (target.id === 'vod-header-panel' || target.querySelector('#vod-header-panel')) {
      syncShareMenuSegmentVisibility();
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

  onSharedSseOpen(attachArchiveSSE);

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
  window.addEventListener(VOD_EVENTS.EXITSEGMENTFOCUS, () => exitSegmentFocusUI());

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

  // Delegated chapter card & recent clip seek clicks (survive HTMX SSE swaps).
  watchDetails?.addEventListener('click', (evt) => {
    const clipSeek = evt.target instanceof Element ? evt.target.closest('.mini-clip-seek') : null;
    if (clipSeek) {
      if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
      const seekMs = Number(clipSeek.getAttribute('data-seek-ms') || '0');
      if (Number.isFinite(seekMs)) {
        dispatchAction({ type: 'REQUEST_SEEK', seconds: seekMs / 1000 });
        video.play().catch(() => {});
      }
      blurOnPointerClick(evt, clipSeek);
      return;
    }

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

  syncAutoplayInputs(controller.getState().segmentAutoplay);
  renderQuickJumpMenu();
  syncShareMenuSegmentVisibility();

  return {
    renderSegmentFocusBar,
    renderQuickJumpMenu,
    syncSegmentModeUI,
    syncNextReadyState,
    updateNowWatchingLink,
    enterSegmentFocusUI,
    exitSegmentFocusUI,
    prevSegment,
    nextSegment,
  };
}
