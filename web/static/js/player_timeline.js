// Scrub bar overlays (chapters, links, muted segments, zoomed bounds, viewer curve),
// WebVTT hover preview, fine-scrubbing (Shift+drag), chapters strip scroll controls,
// and interactive Viewer Timeline SVG.

import { findCueAt } from './player_vtt.js';

export function findChapterAt(chapters, ms) {
  if (!chapters || !chapters.length) return -1;
  let active = 0;
  for (let i = 0; i < chapters.length; i += 1) {
    if (ms >= chapters[i].offset_ms) {
      active = i;
    } else {
      break;
    }
  }
  return active;
}

export function createTimelineController({
  core,
  controller,
  getDurationSec,
  getChapters,
  getMutedSegments,
  getVttCues,
  dispatchAction,
  exitSegmentFocusUI,
  playVideo,
  elements,
}) {
  const {
    scrubContainer,
    scrubTooltip,
    scrubSprite,
    scrubTooltipTime,
    scrubTooltipChapter,
    scrubTooltipLink,
    scrubTooltipMuted,
    scrubChaptersEl,
    scrubLinksEl,
    scrubSegmentBoundsEl,
    scrubMutedEl,
    scrubViewerCurveEl,
    chapterPill,
    quickJumpBtn,
  } = elements;

  let activeChapterIdx = -1;
  let viewerCurveEnabled = true;

  function setViewerCurveEnabled(enabled) {
    viewerCurveEnabled = Boolean(enabled);
    syncViewerCurveVisibility();
  }

  function syncViewerCurveVisibility() {
    if (!scrubViewerCurveEl || !scrubContainer) return;
    const zoomed = core.isZoomedState(controller.getState());
    const show = viewerCurveEnabled && !zoomed;
    scrubContainer.classList.toggle('has-viewer-curve', show);
  }

  function renderTimelineOverlays() {
    const durMs = getDurationSec() * 1000;
    if (durMs <= 0) return;

    const state = controller.getState();
    const zoomed = core.isZoomedState(state);
    const rangeStartMs = zoomed ? state.zoomStartSec * 1000 : 0;
    const rangeEndMs = zoomed ? state.zoomEndSec * 1000 : durMs;
    const rangeSpanMs = Math.max(1, rangeEndMs - rangeStartMs);
    const chapters = getChapters();
    const mutedSegments = getMutedSegments();
    const links = Array.isArray(state.links) ? state.links : [];

    syncViewerCurveVisibility();

    if (scrubChaptersEl) {
      scrubChaptersEl.textContent = '';
      if (!zoomed && chapters.length > 1) {
        const frag = document.createDocumentFragment();
        chapters.forEach((ch) => {
          if (ch.offset_ms <= 0) return;
          const startPct = Math.max(0, Math.min(100, (ch.offset_ms / durMs) * 100));
          const tick = document.createElement('span');
          tick.className = 'scrub-chapter-tick';
          tick.style.insetInlineStart = `${startPct}%`;
          frag.appendChild(tick);
        });
        scrubChaptersEl.appendChild(frag);
      }
    }

    if (scrubLinksEl) {
      scrubLinksEl.textContent = '';
      if (!zoomed && links.length > 0) {
        const frag = document.createDocumentFragment();
        links.forEach((l) => {
          if (!l) return;
          const s = Math.max(0, Number(l.start_ms) || 0);
          const e = Math.max(s + 1000, Number(l.end_ms) || s + 1000);
          const startPct = Math.max(0, Math.min(100, (s / durMs) * 100));
          const widthPct = Math.max(0.25, Math.min(100 - startPct, ((e - s) / durMs) * 100));
          const seg = document.createElement('span');
          seg.className = 'scrub-link-seg';
          seg.style.insetInlineStart = `${startPct}%`;
          seg.style.inlineSize = `${widthPct}%`;
          frag.appendChild(seg);
        });
        scrubLinksEl.appendChild(frag);
      }
    }

    if (scrubSegmentBoundsEl) {
      scrubSegmentBoundsEl.textContent = '';
      if (zoomed && state.activeLink) {
        const linkStartMs = Number(state.activeLink.start_ms) || 0;
        const linkEndMs = Number(state.activeLink.end_ms) || 0;
        const frag = document.createDocumentFragment();
        if (linkStartMs > rangeStartMs && linkStartMs < rangeEndMs) {
          const pct = ((linkStartMs - rangeStartMs) / rangeSpanMs) * 100;
          const marker = document.createElement('span');
          marker.className = 'scrub-seg-bound';
          marker.style.insetInlineStart = `${pct}%`;
          frag.appendChild(marker);
        }
        if (linkEndMs > rangeStartMs && linkEndMs < rangeEndMs) {
          const pct = ((linkEndMs - rangeStartMs) / rangeSpanMs) * 100;
          const marker = document.createElement('span');
          marker.className = 'scrub-seg-bound';
          marker.style.insetInlineStart = `${pct}%`;
          frag.appendChild(marker);
        }
        scrubSegmentBoundsEl.appendChild(frag);
      }
    }

    if (scrubMutedEl) {
      scrubMutedEl.textContent = '';
      if (mutedSegments.length > 0) {
        const frag = document.createDocumentFragment();
        mutedSegments.forEach((m) => {
          const mStart = m.offset_ms;
          const mEnd = m.offset_ms + m.duration_ms;
          if (mEnd <= rangeStartMs || mStart >= rangeEndMs) return;
          const visStart = Math.max(rangeStartMs, mStart);
          const visEnd = Math.min(rangeEndMs, mEnd);
          const startPct = Math.max(0, Math.min(100, ((visStart - rangeStartMs) / rangeSpanMs) * 100));
          const widthPct = Math.max(0.3, Math.min(100 - startPct, ((visEnd - visStart) / rangeSpanMs) * 100));
          const seg = document.createElement('span');
          seg.className = 'scrub-muted-seg';
          seg.style.insetInlineStart = `${startPct}%`;
          seg.style.inlineSize = `${widthPct}%`;
          frag.appendChild(seg);
        });
        scrubMutedEl.appendChild(frag);
      }
    }
  }

  function scrollActiveChapterIntoView(card) {
    const strip = card?.closest('.chapters-strip');
    if (!strip || !card) return;
    const stripRect = strip.getBoundingClientRect();
    const cardRect = card.getBoundingClientRect();
    if (cardRect.left < stripRect.left + 8 || cardRect.right > stripRect.right - 8) {
      const targetLeft = card.offsetLeft - strip.clientWidth / 2 + card.clientWidth / 2;
      strip.scrollTo({ left: Math.max(0, targetLeft), behavior: 'smooth' });
    }
  }

  function updateChapterHighlight(ms, force = false) {
    const chapters = getChapters();
    const state = controller.getState();
    const links = Array.isArray(state.links) ? state.links : [];
    const idx = findChapterAt(chapters, ms);
    const changed = force || idx !== activeChapterIdx;
    activeChapterIdx = idx;

    const cards = document.querySelectorAll('#vod-chapters-dynamic .chapter-card');
    cards.forEach((card, i) => {
      const isAct = i === idx;
      if (changed) {
        card.classList.toggle('is-active', isAct);
        if (isAct && !force) scrollActiveChapterIntoView(card);
      }
      if (isAct && chapters[i]) {
        const ch = chapters[i];
        const chDur =
          ch.duration_ms > 0
            ? ch.duration_ms
            : i + 1 < chapters.length
              ? Math.max(1, chapters[i + 1].offset_ms - ch.offset_ms)
              : Math.max(1, getDurationSec() * 1000 - ch.offset_ms);
        const pct = Math.max(0, Math.min(100, ((ms - ch.offset_ms) / chDur) * 100));
        card.style.setProperty('--chapter-progress', `${pct.toFixed(1)}%`);
      } else if (changed) {
        card.style.removeProperty('--chapter-progress');
      }
    });

    if (quickJumpBtn && chapterPill) {
      const zoomed = core.isZoomedState(state);
      const hasItems = chapters.length > 0 || links.length > 0;
      if (!hasItems) {
        quickJumpBtn.hidden = true;
      } else if (zoomed && state.activeLink) {
        chapterPill.textContent = state.activeLink.title || 'Watching Link';
        quickJumpBtn.hidden = false;
      } else if (idx >= 0 && chapters[idx] && chapters[idx].game_name) {
        chapterPill.textContent = chapters[idx].game_name;
        quickJumpBtn.hidden = false;
      } else if (links.length > 0) {
        chapterPill.textContent = `Links (${links.length})`;
        quickJumpBtn.hidden = false;
      } else {
        quickJumpBtn.hidden = true;
      }
    }
  }

  function syncChaptersScrollControls() {
    const section = document.querySelector('#vod-chapters-dynamic .chapters-section');
    const strip = section?.querySelector('.chapters-strip');
    const wrap = section?.querySelector('.chapters-strip-wrap');
    const leftBtn = section?.querySelector('[data-chapters-scroll="-1"]');
    const rightBtn = section?.querySelector('[data-chapters-scroll="1"]');
    if (!strip || !wrap) return;

    const maxScroll = Math.max(0, strip.scrollWidth - strip.clientWidth);
    const canLeft = strip.scrollLeft > 4;
    const canRight = maxScroll - strip.scrollLeft > 4;
    wrap.classList.toggle('can-scroll-left', canLeft);
    wrap.classList.toggle('can-scroll-right', canRight);
    if (leftBtn) leftBtn.hidden = !canLeft && !canRight;
    if (rightBtn) rightBtn.hidden = !canLeft && !canRight;
    if (leftBtn) leftBtn.disabled = !canLeft;
    if (rightBtn) rightBtn.disabled = !canRight;
  }

  let chaptersResizeObserver = null;
  function bindChaptersStrip() {
    const section = document.querySelector('#vod-chapters-dynamic .chapters-section');
    const strip = section?.querySelector('.chapters-strip');
    if (!section || !strip) return;
    if (strip.dataset.scrollBound === '1') {
      syncChaptersScrollControls();
      return;
    }
    strip.dataset.scrollBound = '1';
    strip.addEventListener('scroll', syncChaptersScrollControls, { passive: true });
    section.querySelectorAll('[data-chapters-scroll]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const dir = Number(btn.getAttribute('data-chapters-scroll')) || 1;
        const step = Math.max(240, Math.round(strip.clientWidth * 0.65));
        strip.scrollBy({ left: dir * step, behavior: 'smooth' });
      });
    });
    if (typeof ResizeObserver === 'function') {
      chaptersResizeObserver?.disconnect();
      chaptersResizeObserver = new ResizeObserver(syncChaptersScrollControls);
      chaptersResizeObserver.observe(strip);
    }
    syncChaptersScrollControls();
  }

  bindChaptersStrip();

  function pointerToSeconds(clientX) {
    if (!scrubContainer) return { sec: 0, relSec: 0, span: 0, x: 0, width: 0 };
    const rect = scrubContainer.getBoundingClientRect();
    if (rect.width <= 0) return { sec: 0, relSec: 0, span: 0, x: 0, width: 0 };
    const ratio = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
    const state = controller.getState();
    if (core.isZoomedState(state)) {
      const span = Math.max(0.1, state.zoomEndSec - state.zoomStartSec);
      return {
        sec: state.zoomStartSec + ratio * span,
        relSec: ratio * span,
        span,
        x: ratio * rect.width,
        width: rect.width,
      };
    }
    const dur = getDurationSec();
    return {
      sec: ratio * dur,
      relSec: ratio * dur,
      span: dur,
      x: ratio * rect.width,
      width: rect.width,
    };
  }

  function updateTooltip(clientX, overrideSec = null) {
    if (!scrubTooltip || !scrubContainer) return;
    const state = controller.getState();
    const zoomed = core.isZoomedState(state);
    const dur = getDurationSec();
    if (dur <= 0 && !zoomed) return;

    const cues = getVttCues();
    const chapters = getChapters();
    const mutedSegments = getMutedSegments();
    const base = pointerToSeconds(clientX);
    const sec = Number.isFinite(overrideSec) ? overrideSec : base.sec;
    const span = base.span;
    const relSec = zoomed ? Math.max(0, Math.min(span, sec - state.zoomStartSec)) : sec;
    const ratio = span > 0 ? Math.max(0, Math.min(1, relSec / span)) : 0;
    const x = ratio * base.width;
    const halfTip = cues.length > 0 ? 94 : 52;
    const clampedX = Math.max(halfTip, Math.min(base.width - halfTip, x));
    scrubTooltip.style.setProperty('--tooltip-x', `${clampedX}px`);

    if (scrubTooltipTime) {
      const displaySec = zoomed ? relSec : sec;
      scrubTooltipTime.textContent = core.formatTime(displaySec, span >= 3600);
    }

    if (scrubTooltipChapter) {
      if (zoomed && state.activeLink) {
        scrubTooltipChapter.textContent = state.activeLink.title || '';
      } else {
        const chIdx = findChapterAt(chapters, sec * 1000);
        scrubTooltipChapter.textContent = chIdx >= 0 && chapters[chIdx] ? chapters[chIdx].game_name : '';
      }
    }

    if (scrubTooltipLink) {
      if (!zoomed) {
        const link = core.findLinkAt(state.links, sec * 1000);
        if (link && link.title) {
          scrubTooltipLink.textContent = link.title;
          scrubTooltipLink.hidden = false;
        } else {
          scrubTooltipLink.hidden = true;
        }
      } else {
        scrubTooltipLink.hidden = true;
      }
    }

    if (scrubTooltipMuted) {
      scrubTooltipMuted.hidden = !core.isMutedAt(mutedSegments, sec * 1000);
    }

    if (scrubSprite) {
      const cue = findCueAt(cues, sec);
      if (cue) {
        scrubSprite.hidden = false;
        scrubSprite.style.inlineSize = `${cue.w}px`;
        scrubSprite.style.blockSize = `${cue.h}px`;
        scrubSprite.style.backgroundImage = `url("${cue.url}")`;
        scrubSprite.style.backgroundPosition = `-${cue.x}px -${cue.y}px`;
      } else {
        scrubSprite.hidden = true;
      }
    }

    scrubTooltip.hidden = false;
  }

  if (scrubContainer) {
    let fineAnchorX = null;
    let fineAnchorSec = null;

    const updateHoverFill = (clientX, overridePct = null) => {
      if (Number.isFinite(overridePct)) {
        scrubContainer.style.setProperty('--hover-pct', `${Math.max(0, Math.min(100, overridePct))}%`);
        return;
      }
      const rect = scrubContainer.getBoundingClientRect();
      if (rect.width <= 0) return;
      const pct = Math.max(0, Math.min(100, ((clientX - rect.left) / rect.width) * 100));
      scrubContainer.style.setProperty('--hover-pct', `${pct}%`);
    };

    const resolveDragSec = (evt) => {
      const base = pointerToSeconds(evt.clientX);
      if (evt.shiftKey && base.width > 0 && base.span > 0) {
        if (fineAnchorX === null) {
          fineAnchorX = evt.clientX;
          fineAnchorSec = controller.getState().currentTimeSec;
        }
        const deltaRatio = ((evt.clientX - fineAnchorX) / base.width) / 8;
        const state = controller.getState();
        const minSec = core.isZoomedState(state) ? state.zoomStartSec : 0;
        const maxSec = core.isZoomedState(state) ? state.zoomEndSec : getDurationSec();
        return Math.max(minSec, Math.min(maxSec, fineAnchorSec + deltaRatio * base.span));
      }
      fineAnchorX = null;
      fineAnchorSec = null;
      return base.sec;
    };

    scrubContainer.addEventListener('pointermove', (evt) => {
      if (core.isScrubbingState(controller.getState())) {
        const sec = resolveDragSec(evt);
        const state = controller.getState();
        const zoomed = core.isZoomedState(state);
        const span = zoomed ? Math.max(0.1, state.zoomEndSec - state.zoomStartSec) : getDurationSec();
        const rel = zoomed ? sec - state.zoomStartSec : sec;
        updateHoverFill(evt.clientX, span > 0 ? (rel / span) * 100 : 0);
        updateTooltip(evt.clientX, sec);
        dispatchAction({ type: 'REQUEST_SEEK', seconds: sec });
      } else if (evt.pointerType !== 'touch') {
        updateHoverFill(evt.clientX);
        updateTooltip(evt.clientX);
      }
    });

    scrubContainer.addEventListener('pointerleave', () => {
      if (!core.isScrubbingState(controller.getState())) {
        scrubContainer.style.setProperty('--hover-pct', '0%');
        if (scrubTooltip) scrubTooltip.hidden = true;
      }
    });

    scrubContainer.addEventListener('pointerdown', (evt) => {
      if (evt.target instanceof HTMLElement && evt.target.classList.contains('clip-handle')) {
        return;
      }
      fineAnchorX = null;
      fineAnchorSec = null;
      dispatchAction({ type: 'SCRUB_START' });
      scrubContainer.classList.add('is-dragging');
      scrubContainer.setPointerCapture(evt.pointerId);
      updateHoverFill(evt.clientX);
      const { sec } = pointerToSeconds(evt.clientX);
      dispatchAction({ type: 'REQUEST_SEEK', seconds: sec });
      updateTooltip(evt.clientX, sec);
    });

    const endScrub = (evt) => {
      if (!core.isScrubbingState(controller.getState())) return;
      fineAnchorX = null;
      fineAnchorSec = null;
      dispatchAction({ type: 'SCRUB_END' });
      scrubContainer.classList.remove('is-dragging');
      if (scrubContainer.hasPointerCapture(evt.pointerId)) {
        scrubContainer.releasePointerCapture(evt.pointerId);
      }
      if (scrubTooltip) scrubTooltip.hidden = true;
      if (document.activeElement === scrubContainer) {
        scrubContainer.blur();
      }
    };

    scrubContainer.addEventListener('pointerup', endScrub);
    scrubContainer.addEventListener('pointercancel', endScrub);
  }

  // Interactive Viewer Timeline SVG: hover crosshair + tooltip + click-to-seek.
  function initViewerTimeline() {
    const svg = document.getElementById('viewer-sparkline');
    const dataEl = document.getElementById('vod-viewers-data');
    const crosshair = document.getElementById('viewer-crosshair');
    const dot = document.getElementById('viewer-crosshair-dot');
    const tooltip = document.getElementById('viewer-tooltip');
    if (!svg || !dataEl) return;

    let samples = [];
    try {
      const parsed = JSON.parse(dataEl.textContent || '[]');
      if (Array.isArray(parsed)) samples = parsed;
    } catch {
      return;
    }
    if (samples.length < 2) return;

    let maxViewers = 1;
    let maxOffsetMs = 0;
    for (const s of samples) {
      if (s.viewer_count > maxViewers) maxViewers = s.viewer_count;
      if (s.offset_ms > maxOffsetMs) maxOffsetMs = s.offset_ms;
    }

    function totalMs() {
      const durMs = getDurationSec() * 1000;
      return durMs > 0 ? durMs : Math.max(1, maxOffsetMs);
    }

    function nearestSample(targetMs) {
      let lo = 0;
      let hi = samples.length - 1;
      while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (samples[mid].offset_ms < targetMs) lo = mid + 1;
        else hi = mid;
      }
      if (lo > 0) {
        const prevDiff = Math.abs(samples[lo - 1].offset_ms - targetMs);
        const curDiff = Math.abs(samples[lo].offset_ms - targetMs);
        if (prevDiff < curDiff) return samples[lo - 1];
      }
      return samples[lo];
    }

    function inspectClientX(clientX) {
      const rect = svg.getBoundingClientRect();
      if (rect.width <= 0) return null;
      const ratio = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
      const durMs = totalMs();
      const targetMs = ratio * durMs;
      const sample = nearestSample(targetMs);
      const svgX = ratio * 600;
      const yRatio = sample ? Math.max(0, Math.min(1, sample.viewer_count / maxViewers)) : 0;
      const svgY = 96 - yRatio * 88;
      return { ratio, targetMs, sample, svgX, svgY, width: rect.width };
    }

    svg.addEventListener('pointermove', (evt) => {
      const info = inspectClientX(evt.clientX);
      if (!info) return;
      if (crosshair) {
        crosshair.setAttribute('x1', info.svgX.toFixed(1));
        crosshair.setAttribute('x2', info.svgX.toFixed(1));
        crosshair.toggleAttribute('hidden', false);
      }
      if (dot) {
        dot.setAttribute('cx', info.svgX.toFixed(1));
        dot.setAttribute('cy', info.svgY.toFixed(1));
        dot.toggleAttribute('hidden', false);
      }
      if (tooltip && info.sample) {
        const timeStr = core.formatTime(info.targetMs / 1000, totalMs() >= 3600000);
        const countStr = Number(info.sample.viewer_count || 0).toLocaleString();
        tooltip.textContent = `${timeStr} · ${countStr} viewers`;
        const clampedPct = Math.max(8, Math.min(92, info.ratio * 100));
        tooltip.style.insetInlineStart = `${clampedPct}%`;
        tooltip.hidden = false;
      }
    });

    svg.addEventListener('pointerleave', () => {
      crosshair?.toggleAttribute('hidden', true);
      dot?.toggleAttribute('hidden', true);
      if (tooltip) tooltip.hidden = true;
    });

    svg.addEventListener('click', (evt) => {
      const info = inspectClientX(evt.clientX);
      if (!info) return;
      if (core.isZoomedState(controller.getState())) {
        exitSegmentFocusUI();
      }
      dispatchAction({ type: 'REQUEST_SEEK', seconds: info.targetMs / 1000 });
      playVideo();
    });
  }

  initViewerTimeline();

  return {
    renderTimelineOverlays,
    updateChapterHighlight,
    setViewerCurveEnabled,
    bindChaptersStrip,
  };
}
