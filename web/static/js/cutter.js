// Docked Clip Studio controller synchronized bidirectionally with the main seekbar,
// zoomed local precision timeline (2m / 10m / Full), keyboard hotkeys ([ / ]),
// smart presets, fine nudges, Preview Loop, and the HTMX /clips form.

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

function readLatestChapters(fallback) {
  const el = document.getElementById('vod-chapters-data');
  if (el) {
    try {
      const parsed = JSON.parse(el.textContent || '[]');
      if (Array.isArray(parsed)) return parsed;
    } catch {
      // Fallback below
    }
  }
  return Array.isArray(fallback) ? fallback : [];
}

function formatHMS(ms) {
  const totalSec = Math.max(0, Math.floor((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(h)}:${pad(m)}:${pad(s)}`;
}

function formatCompactDuration(ms) {
  const totalSec = Math.max(0, Math.round((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${String(s).padStart(2, '0')}s`;
  return `${s}s`;
}

function parseTimeToMS(raw) {
  const s = (raw || '').trim();
  if (!s) return null;
  if (/^\d+(\.\d+)?$/.test(s)) {
    return Math.round(Number(s) * 1000);
  }
  const parts = s.split(':');
  if (parts.length < 2 || parts.length > 3) return null;
  const nums = parts.map((p) => Number(p));
  if (nums.some((n) => !Number.isFinite(n) || n < 0)) return null;
  if (parts.length === 3) {
    return Math.round((nums[0] * 3600 + nums[1] * 60 + nums[2]) * 1000);
  }
  return Math.round((nums[0] * 60 + nums[1]) * 1000);
}

function initCutter() {
  const cfg = readConfig();
  const drawer = document.getElementById('clip-studio-drawer');
  const form = document.getElementById('clip-form');
  const video = document.getElementById('vod-video');
  if (!cfg || !drawer || !form || !video) return;

  const startInput = document.getElementById('clip-start-input');
  const endInput = document.getElementById('clip-end-input');
  const startMsHidden = document.getElementById('clip-start-ms');
  const endMsHidden = document.getElementById('clip-end-ms');
  const btnSetStart = document.getElementById('btn-set-start');
  const btnSetEnd = document.getElementById('btn-set-end');
  const btnJumpStart = document.getElementById('btn-jump-start');
  const btnJumpEnd = document.getElementById('btn-jump-end');
  const btnToggleClip = document.getElementById('btn-toggle-clip');
  const btnCloseStudio = document.getElementById('btn-close-clip-studio');
  const btnFullVodRange = document.getElementById('btn-full-vod-range');
  const btnPreviewRange = document.getElementById('btn-preview-range');
  const btnPresetActiveLink = document.getElementById('btn-preset-active-link');
  const btnSubmit = document.getElementById('btn-submit-clip');
  const durationReadout = document.getElementById('clip-duration-readout');
  const rangeSummary = document.getElementById('clip-range-summary');
  const validationError = document.getElementById('clip-validation-error');

  const scrubContainer = document.getElementById('scrub-container');
  const clipRangeEl = document.getElementById('scrub-clip-range');
  const handleIn = document.getElementById('clip-handle-in');
  const handleOut = document.getElementById('clip-handle-out');

  const zoomTrack = document.getElementById('cutter-zoom-track');
  const zoomRangeEl = document.getElementById('cutter-zoom-range');
  const zoomPlayheadEl = document.getElementById('cutter-zoom-playhead');
  const zoomHandleIn = document.getElementById('zoom-handle-in');
  const zoomHandleOut = document.getElementById('zoom-handle-out');
  const zoomStartLabel = document.getElementById('cutter-zoom-start-label');
  const zoomEndLabel = document.getElementById('cutter-zoom-end-label');
  const zoomScaleBtns = Array.from(drawer.querySelectorAll('.cutter-scale-btn[data-zoom-sec]'));
  const modeRadios = Array.from(form.querySelectorAll('input[name="mode"]'));

  let durationMs = Math.max(0, cfg.durationMs || 0);
  let startMs = Number(startMsHidden?.value || 0);
  let endMs = Number(endMsHidden?.value || Math.min(30000, durationMs));
  let studioOpen = false;
  let hasUserEditedRange = false;
  let isPreviewLooping = false;
  let zoomSpanSec = 120; // 120s (2m), 600s (10m), or 0 (Full VOD)
  let zoomWindow = { startMs: 0, endMs: 120000 };

  const maxCopyMs = cfg.maxCopySec > 0 ? cfg.maxCopySec * 1000 : 0;
  const maxH264Ms = cfg.maxH264Sec > 0 ? cfg.maxH264Sec * 1000 : 0;

  function selectedMode() {
    const checked = modeRadios.find((r) => r.checked);
    return checked ? checked.value : 'copy';
  }

  function effectiveDurationMs() {
    if (durationMs > 0) return durationMs;
    if (Number.isFinite(video.duration) && video.duration > 0) {
      durationMs = Math.floor(video.duration * 1000);
      return durationMs;
    }
    return 0;
  }

  function setPreviewLoop(active) {
    isPreviewLooping = Boolean(active);
    if (btnPreviewRange) {
      btnPreviewRange.setAttribute('aria-pressed', String(isPreviewLooping));
      btnPreviewRange.textContent = isPreviewLooping ? 'Stop Preview' : 'Preview Loop';
    }
  }

  function centerSelectionAroundPlayhead(mode = 'around30') {
    const dur = effectiveDurationMs();
    const curMs = Math.max(0, Math.floor((video.currentTime || 0) * 1000));
    let s;
    let e;
    if (mode === 'last30') {
      e = curMs > 5000 ? curMs : Math.min(dur || 30000, 30000);
      s = Math.max(0, e - 30000);
    } else {
      s = Math.max(0, curMs - 15000);
      e = s + 30000;
      if (dur > 0 && e > dur) {
        e = dur;
        s = Math.max(0, e - 30000);
      }
    }
    startMs = s;
    endMs = Math.max(s + 1000, e);
  }

  function computeZoomWindow() {
    const dur = effectiveDurationMs();
    if (dur <= 0) {
      return { startMs: 0, endMs: Math.max(120000, endMs) };
    }
    if (zoomSpanSec <= 0 || zoomSpanSec * 1000 >= dur) {
      return { startMs: 0, endMs: dur };
    }
    const selSpan = Math.max(1000, endMs - startMs);
    const spanMs = Math.min(dur, Math.max(zoomSpanSec * 1000, Math.round(selSpan * 1.4)));
    const mid = Math.round((startMs + endMs) / 2);
    let winStart = Math.max(0, mid - Math.round(spanMs / 2));
    let winEnd = winStart + spanMs;
    if (winEnd > dur) {
      winEnd = dur;
      winStart = Math.max(0, winEnd - spanMs);
    }
    return { startMs: winStart, endMs: winEnd };
  }

  function syncZoomTimeline(curTimeMs = null) {
    if (!zoomTrack) return;
    zoomWindow = computeZoomWindow();
    const span = Math.max(1, zoomWindow.endMs - zoomWindow.startMs);

    if (zoomStartLabel) zoomStartLabel.textContent = formatHMS(zoomWindow.startMs);
    if (zoomEndLabel) zoomEndLabel.textContent = formatHMS(zoomWindow.endMs);

    const sPct = Math.max(0, Math.min(100, ((startMs - zoomWindow.startMs) / span) * 100));
    const ePct = Math.max(sPct, Math.min(100, ((endMs - zoomWindow.startMs) / span) * 100));
    zoomTrack.style.setProperty('--zoom-start-pct', `${sPct}%`);
    zoomTrack.style.setProperty('--zoom-end-pct', `${ePct}%`);

    const playMs = Number.isFinite(curTimeMs) ? curTimeMs : Math.floor((video.currentTime || 0) * 1000);
    if (zoomPlayheadEl) {
      const inRange = playMs >= zoomWindow.startMs && playMs <= zoomWindow.endMs;
      zoomPlayheadEl.hidden = !inRange;
      if (inRange) {
        const pPct = Math.max(0, Math.min(100, ((playMs - zoomWindow.startMs) / span) * 100));
        zoomPlayheadEl.style.insetInlineStart = `${pPct}%`;
      }
    }
  }

  function setZoomScale(sec) {
    zoomSpanSec = Number(sec) || 0;
    zoomScaleBtns.forEach((btn) => {
      btn.classList.toggle('is-active', Number(btn.getAttribute('data-zoom-sec')) === zoomSpanSec);
    });
    syncZoomTimeline();
  }

  function setStudioOpen(visible) {
    studioOpen = Boolean(visible);
    if (!studioOpen && isPreviewLooping) {
      setPreviewLoop(false);
    }
    drawer.hidden = !studioOpen;
    if (clipRangeEl) clipRangeEl.hidden = !studioOpen;
    if (scrubContainer) scrubContainer.classList.toggle('is-clip-active', studioOpen);
    if (btnToggleClip) btnToggleClip.setAttribute('aria-pressed', String(studioOpen));
    syncUI();
  }

  function validateRange() {
    const dur = effectiveDurationMs();
    if (dur <= 0) return 'Media duration is not available yet.';
    if (!Number.isFinite(startMs) || !Number.isFinite(endMs)) return 'Enter valid start and end timestamps.';
    if (startMs < 0) return 'Start time cannot be negative.';
    if (endMs <= startMs) return 'End time must be after start time.';
    const selMs = endMs - startMs;
    const mode = selectedMode();
    if (mode === 'copy' && maxCopyMs > 0 && selMs > maxCopyMs) {
      return `Instant Copy clips are capped at ${Math.floor(maxCopyMs / 60000)} minutes.`;
    }
    if (mode === 'h264' && maxH264Ms > 0 && selMs > maxH264Ms) {
      return `Universal H.264 clips are capped at ${Math.floor(maxH264Ms / 60000)} minutes.`;
    }
    return '';
  }

  function syncUI(skipTextInputs = false) {
    const dur = effectiveDurationMs();
    if (dur > 0) {
      startMs = Math.max(0, Math.min(dur, Math.round(startMs)));
      endMs = Math.max(0, Math.min(dur, Math.round(endMs)));
    }

    if (startMsHidden) startMsHidden.value = String(startMs);
    if (endMsHidden) endMsHidden.value = String(endMs);

    if (!skipTextInputs) {
      if (startInput && document.activeElement !== startInput) {
        startInput.value = formatHMS(startMs);
      }
      if (endInput && document.activeElement !== endInput) {
        endInput.value = formatHMS(endMs);
      }
    }

    const selMs = Math.max(0, endMs - startMs);
    if (durationReadout) {
      durationReadout.textContent = formatCompactDuration(selMs);
    }
    if (rangeSummary) {
      rangeSummary.textContent = selMs > 0 ? `${formatHMS(startMs)} – ${formatHMS(endMs)}` : '';
    }

    if (scrubContainer && dur > 0) {
      const startPct = Math.max(0, Math.min(100, (startMs / dur) * 100));
      const endPct = Math.max(startPct, Math.min(100, (endMs / dur) * 100));
      scrubContainer.style.setProperty('--clip-start-pct', `${startPct}%`);
      scrubContainer.style.setProperty('--clip-end-pct', `${endPct}%`);
    }

    if (studioOpen) {
      syncZoomTimeline();
    }

    const errMsg = validateRange();
    if (validationError) {
      validationError.textContent = errMsg;
      validationError.hidden = errMsg === '';
    }
    if (btnSubmit && cfg.hasSegmentIndex) {
      btnSubmit.disabled = errMsg !== '';
    }
  }

  function setStartFromMs(ms) {
    hasUserEditedRange = true;
    const dur = effectiveDurationMs();
    startMs = Math.max(0, Math.round(ms));
    if (endMs <= startMs) {
      const fallbackEnd = startMs + 30000;
      endMs = dur > 0 ? Math.min(dur, fallbackEnd) : fallbackEnd;
    }
    setStudioOpen(true);
  }

  function setEndFromMs(ms) {
    hasUserEditedRange = true;
    endMs = Math.max(0, Math.round(ms));
    if (endMs <= startMs) {
      startMs = Math.max(0, endMs - 30000);
    }
    setStudioOpen(true);
  }

  function openStudioWithRange(sMs, eMs) {
    hasUserEditedRange = true;
    window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
    startMs = Math.max(0, Math.round(sMs));
    endMs = Math.max(startMs + 1000, Math.round(eMs));
    setStudioOpen(true);
    drawer.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }

  // Primary toggles & triggers.
  btnToggleClip?.addEventListener('click', (evt) => {
    const next = !studioOpen;
    if (next && (!hasUserEditedRange || endMs <= startMs)) {
      centerSelectionAroundPlayhead('around30');
    }
    setStudioOpen(next);
    if (evt.detail > 0) btnToggleClip.blur();
  });

  btnCloseStudio?.addEventListener('click', (evt) => {
    setStudioOpen(false);
    if (evt.detail > 0) btnCloseStudio.blur();
  });

  document.addEventListener('click', (evt) => {
    const opener = evt.target instanceof Element ? evt.target.closest('[data-open-clip-studio]') : null;
    if (!opener) return;
    window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
    if (!hasUserEditedRange || endMs <= startMs) {
      centerSelectionAroundPlayhead('around30');
    }
    setStudioOpen(true);
    drawer.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  });

  window.addEventListener('vod:openclip', (evt) => {
    const detail = evt.detail || {};
    if (Number.isFinite(detail.startMs) && Number.isFinite(detail.endMs) && detail.endMs > detail.startMs) {
      openStudioWithRange(detail.startMs, detail.endMs);
      return;
    }
    if (!detail.keepRange && (!hasUserEditedRange || endMs <= startMs)) {
      centerSelectionAroundPlayhead('around30');
    }
    setStudioOpen(true);
  });

  // Smart presets.
  drawer.addEventListener('click', (evt) => {
    const presetBtn = evt.target instanceof Element ? evt.target.closest('[data-clip-preset]') : null;
    if (presetBtn) {
      const preset = presetBtn.getAttribute('data-clip-preset');
      window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
      hasUserEditedRange = true;
      if (preset === 'last30' || preset === 'around30') {
        centerSelectionAroundPlayhead(preset);
        setStudioOpen(true);
      } else if (preset === 'active-link' && btnPresetActiveLink) {
        const s = Number(btnPresetActiveLink.dataset.linkStartMs || '0');
        const e = Number(btnPresetActiveLink.dataset.linkEndMs || '0');
        if (e > s) {
          startMs = s;
          endMs = e;
          setStudioOpen(true);
        }
      } else if (preset === 'chapter') {
        const chs = readLatestChapters(cfg.chapters);
        const dur = effectiveDurationMs();
        const curMs = Math.floor((video.currentTime || 0) * 1000);
        let activeIdx = -1;
        for (let i = 0; i < chs.length; i += 1) {
          if (curMs >= (chs[i].offset_ms || 0)) activeIdx = i;
          else break;
        }
        if (activeIdx >= 0) {
          const ch = chs[activeIdx];
          const s = Math.max(0, Number(ch.offset_ms) || 0);
          const e =
            ch.duration_ms > 0
              ? s + ch.duration_ms
              : activeIdx + 1 < chs.length
                ? chs[activeIdx + 1].offset_ms
                : dur;
          if (e > s) {
            startMs = s;
            endMs = e;
            setZoomScale(0);
            setStudioOpen(true);
          }
        }
      }
      if (evt.detail > 0 && presetBtn instanceof HTMLElement) presetBtn.blur();
      return;
    }

    const nudgeBtn = evt.target instanceof Element ? evt.target.closest('[data-nudge]') : null;
    if (nudgeBtn) {
      const [which, rawDelta] = (nudgeBtn.getAttribute('data-nudge') || '').split(':');
      const delta = Number(rawDelta) || 0;
      const dur = effectiveDurationMs();
      hasUserEditedRange = true;
      window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
      if (which === 'start') {
        startMs = Math.max(0, Math.min(Math.max(0, endMs - 1000), startMs + delta));
      } else if (which === 'end') {
        const maxE = dur > 0 ? dur : endMs + Math.max(0, delta);
        endMs = Math.max(startMs + 1000, Math.min(maxE, endMs + delta));
      }
      setStudioOpen(true);
      if (evt.detail > 0 && nudgeBtn instanceof HTMLElement) nudgeBtn.blur();
    }
  });

  zoomScaleBtns.forEach((btn) => {
    btn.addEventListener('click', (evt) => {
      setZoomScale(Number(btn.getAttribute('data-zoom-sec')));
      if (evt.detail > 0) btn.blur();
    });
  });

  btnSetStart?.addEventListener('click', (evt) => {
    setStartFromMs((video.currentTime || 0) * 1000);
    if (evt.detail > 0) btnSetStart.blur();
  });

  btnSetEnd?.addEventListener('click', (evt) => {
    setEndFromMs((video.currentTime || 0) * 1000);
    if (evt.detail > 0) btnSetEnd.blur();
  });

  btnJumpStart?.addEventListener('click', (evt) => {
    window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: startMs } }));
    if (evt.detail > 0) btnJumpStart.blur();
  });

  btnJumpEnd?.addEventListener('click', (evt) => {
    const verifyMs = Math.max(startMs, endMs - 3000);
    window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: verifyMs } }));
    video.play().catch(() => {});
    if (evt.detail > 0) btnJumpEnd.blur();
  });

  btnFullVodRange?.addEventListener('click', (evt) => {
    const dur = effectiveDurationMs();
    if (dur <= 0) return;
    hasUserEditedRange = true;
    window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
    startMs = 0;
    endMs = dur;
    setZoomScale(0);
    setStudioOpen(true);
    if (evt.detail > 0) btnFullVodRange.blur();
  });

  btnPreviewRange?.addEventListener('click', (evt) => {
    if (isPreviewLooping) {
      setPreviewLoop(false);
    } else {
      if (!studioOpen) {
        if (!hasUserEditedRange) centerSelectionAroundPlayhead('around30');
        setStudioOpen(true);
      }
      if (endMs > startMs) {
        setPreviewLoop(true);
        window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: startMs } }));
        video.play().catch(() => {});
      }
    }
    if (evt.detail > 0) btnPreviewRange.blur();
  });

  video.addEventListener('pause', () => {
    if (isPreviewLooping) setPreviewLoop(false);
  });

  window.addEventListener('vod:timeupdate', (evt) => {
    const ms = evt.detail?.currentTimeMs;
    if (studioOpen && Number.isFinite(ms)) {
      syncZoomTimeline(ms);
    }
    if (!isPreviewLooping) return;
    if (Number.isFinite(ms) && endMs > startMs && ms >= endMs) {
      window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: startMs } }));
    }
  });

  startInput?.addEventListener('change', () => {
    const parsed = parseTimeToMS(startInput.value);
    if (parsed !== null) {
      hasUserEditedRange = true;
      window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
      startMs = parsed;
      setStudioOpen(true);
    } else {
      syncUI();
    }
  });

  endInput?.addEventListener('change', () => {
    const parsed = parseTimeToMS(endInput.value);
    if (parsed !== null) {
      hasUserEditedRange = true;
      window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
      endMs = parsed;
      setStudioOpen(true);
    } else {
      syncUI();
    }
  });

  modeRadios.forEach((radio) => {
    radio.addEventListener('change', () => syncUI(true));
  });

  window.addEventListener('vod:cliphotkey', (evt) => {
    const { which, timeMs } = evt.detail || {};
    if (!Number.isFinite(timeMs)) return;
    if (which === 'start') setStartFromMs(timeMs);
    if (which === 'end') setEndFromMs(timeMs);
  });

  window.addEventListener('vod:durationchange', (evt) => {
    const nextDur = evt.detail?.durationMs;
    if (Number.isFinite(nextDur) && nextDur > 0) {
      durationMs = nextDur;
      if (endMs === 0 || endMs > durationMs) {
        endMs = Math.min(durationMs, startMs + 30000);
      }
      syncUI();
    }
  });

  // Main seekbar A/B handles.
  function attachHandleDrag(handleEl, trackEl, getRangeBounds, which) {
    if (!handleEl || !trackEl) return;
    let dragging = false;

    const updateFromClientX = (clientX) => {
      const rect = trackEl.getBoundingClientRect();
      const bounds = getRangeBounds();
      const span = bounds.endMs - bounds.startMs;
      if (rect.width <= 0 || span <= 0) return;
      const ratio = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
      const ms = Math.round(bounds.startMs + ratio * span);
      const dur = effectiveDurationMs();
      hasUserEditedRange = true;
      if (which === 'in') {
        startMs = Math.max(0, Math.min(ms, Math.max(0, endMs - 1000)));
      } else {
        const cap = dur > 0 ? dur : bounds.endMs;
        endMs = Math.min(cap, Math.max(ms, startMs + 1000));
      }
      syncUI();
    };

    handleEl.addEventListener('pointerdown', (evt) => {
      evt.stopPropagation();
      dragging = true;
      handleEl.setPointerCapture(evt.pointerId);
      updateFromClientX(evt.clientX);
    });

    handleEl.addEventListener('pointermove', (evt) => {
      if (!dragging) return;
      evt.stopPropagation();
      updateFromClientX(evt.clientX);
    });

    const endDrag = (evt) => {
      if (!dragging) return;
      evt.stopPropagation();
      dragging = false;
      if (handleEl.hasPointerCapture(evt.pointerId)) {
        handleEl.releasePointerCapture(evt.pointerId);
      }
      handleEl.blur();
    };

    handleEl.addEventListener('pointerup', endDrag);
    handleEl.addEventListener('pointercancel', endDrag);
  }

  attachHandleDrag(handleIn, scrubContainer, () => ({ startMs: 0, endMs: effectiveDurationMs() }), 'in');
  attachHandleDrag(handleOut, scrubContainer, () => ({ startMs: 0, endMs: effectiveDurationMs() }), 'out');
  attachHandleDrag(zoomHandleIn, zoomTrack, () => zoomWindow, 'in');
  attachHandleDrag(zoomHandleOut, zoomTrack, () => zoomWindow, 'out');

  // Click anywhere on the zoomed timeline track to seek directly to that precision point.
  zoomTrack?.addEventListener('pointerdown', (evt) => {
    if (evt.target instanceof HTMLElement && evt.target.classList.contains('clip-handle')) {
      return;
    }
    const rect = zoomTrack.getBoundingClientRect();
    const span = zoomWindow.endMs - zoomWindow.startMs;
    if (rect.width <= 0 || span <= 0) return;
    const ratio = Math.max(0, Math.min(1, (evt.clientX - rect.left) / rect.width));
    const targetMs = Math.round(zoomWindow.startMs + ratio * span);
    window.dispatchEvent(new CustomEvent('vod:seekto', { detail: { timeMs: targetMs } }));
  });

  form.addEventListener('htmx:configRequest', (evt) => {
    const sParsed = parseTimeToMS(startInput?.value);
    const eParsed = parseTimeToMS(endInput?.value);
    if (sParsed !== null) startMs = sParsed;
    if (eParsed !== null) endMs = eParsed;
    syncUI(true);

    const err = validateRange();
    if (err) {
      evt.preventDefault();
      return;
    }
    evt.detail.parameters.start_ms = String(startMs);
    evt.detail.parameters.end_ms = String(endMs);
  });

  if (zoomRangeEl) {
    syncZoomTimeline();
  }
  syncUI();
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initCutter);
} else {
  initCutter();
}
