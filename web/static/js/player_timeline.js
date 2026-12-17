// Scrub bar overlays, WebVTT hover preview, pointer scrubbing, and interactive Viewer Timeline SVG.

import { findCueAt } from './player_vtt.js';

export const CHAPTER_PALETTE = [
  '#9147ff',
  '#38bdf8',
  '#00d4aa',
  '#f59e0b',
  '#ec4899',
  '#84cc16',
  '#a78bfa',
  '#fb7185',
];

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
    scrubChaptersEl,
    scrubMutedEl,
    chapterPill,
  } = elements;

  let activeChapterIdx = -1;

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

  function updateChapterHighlight(ms, force = false) {
    const chapters = getChapters();
    const idx = findChapterAt(chapters, ms);
    if (!force && idx === activeChapterIdx) return;
    activeChapterIdx = idx;

    const cards = document.querySelectorAll('#vod-chapters-dynamic .chapter-card');
    cards.forEach((card, i) => {
      card.classList.toggle('is-active', i === idx);
    });

    if (chapterPill) {
      if (idx >= 0 && chapters[idx] && chapters[idx].game_name) {
        chapterPill.textContent = chapters[idx].game_name;
        chapterPill.hidden = false;
      } else {
        chapterPill.hidden = true;
      }
    }
  }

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

  function updateTooltip(clientX) {
    if (!scrubTooltip) return;
    const state = controller.getState();
    const zoomed = core.isZoomedState(state);
    const dur = getDurationSec();
    if (dur <= 0 && !zoomed) return;

    const cues = getVttCues();
    const chapters = getChapters();
    const { sec, relSec, span, x, width } = pointerToSeconds(clientX);
    const halfTip = cues.length > 0 ? 88 : 42;
    const clampedX = Math.max(halfTip, Math.min(width - halfTip, x));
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
    const updateHoverFill = (clientX) => {
      const rect = scrubContainer.getBoundingClientRect();
      if (rect.width <= 0) return;
      const pct = Math.max(0, Math.min(100, ((clientX - rect.left) / rect.width) * 100));
      scrubContainer.style.setProperty('--hover-pct', `${pct}%`);
    };

    scrubContainer.addEventListener('pointermove', (evt) => {
      updateHoverFill(evt.clientX);
      updateTooltip(evt.clientX);
      if (core.isScrubbingState(controller.getState())) {
        const { sec } = pointerToSeconds(evt.clientX);
        dispatchAction({ type: 'REQUEST_SEEK', seconds: sec });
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
      dispatchAction({ type: 'SCRUB_START' });
      scrubContainer.classList.add('is-dragging');
      scrubContainer.setPointerCapture(evt.pointerId);
      updateHoverFill(evt.clientX);
      const { sec } = pointerToSeconds(evt.clientX);
      dispatchAction({ type: 'REQUEST_SEEK', seconds: sec });
      updateTooltip(evt.clientX);
    });

    const endScrub = (evt) => {
      if (!core.isScrubbingState(controller.getState())) return;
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
  };
}
