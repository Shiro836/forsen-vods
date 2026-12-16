// Interactive A/B VOD Cutter synchronized bidirectionally with timeline handles,
// keyboard hotkeys ([ / ]), HH:MM:SS inputs, Preview Loop toggle, and the HTMX /clips form.

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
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
  const form = document.getElementById('clip-form');
  const video = document.getElementById('vod-video');
  if (!cfg || !form || !video) return;

  const startInput = document.getElementById('clip-start-input');
  const endInput = document.getElementById('clip-end-input');
  const startMsHidden = document.getElementById('clip-start-ms');
  const endMsHidden = document.getElementById('clip-end-ms');
  const btnSetStart = document.getElementById('btn-set-start');
  const btnSetEnd = document.getElementById('btn-set-end');
  const btnToggleClip = document.getElementById('btn-toggle-clip');
  const btnFullVodRange = document.getElementById('btn-full-vod-range');
  const btnPreviewRange = document.getElementById('btn-preview-range');
  const btnSubmit = document.getElementById('btn-submit-clip');
  const durationReadout = document.getElementById('clip-duration-readout');
  const rangeSummary = document.getElementById('clip-range-summary');
  const validationError = document.getElementById('clip-validation-error');

  const scrubContainer = document.getElementById('scrub-container');
  const clipRangeEl = document.getElementById('scrub-clip-range');
  const handleIn = document.getElementById('clip-handle-in');
  const handleOut = document.getElementById('clip-handle-out');
  const modeRadios = Array.from(form.querySelectorAll('input[name="mode"]'));

  let durationMs = Math.max(0, cfg.durationMs || 0);
  let startMs = Number(startMsHidden?.value || 0);
  let endMs = Number(endMsHidden?.value || Math.min(30000, durationMs));
  let clipOverlayVisible = false;
  let hasUserEditedRange = false;
  let isPreviewLooping = false;

  const maxCopyMs = cfg.maxCopySec > 0 ? cfg.maxCopySec * 1000 : 0;
  const maxH264Ms = cfg.maxH264Sec > 0 ? cfg.maxH264Sec * 1000 : 0;

  function selectedMode() {
    const checked = modeRadios.find((r) => r.checked);
    return checked ? checked.value : 'copy';
  }

  function setPreviewLoop(active) {
    isPreviewLooping = Boolean(active);
    if (btnPreviewRange) {
      btnPreviewRange.setAttribute('aria-pressed', String(isPreviewLooping));
      btnPreviewRange.textContent = isPreviewLooping ? 'Stop Preview' : 'Preview Loop';
    }
  }

  function centerSelectionAroundPlayhead() {
    const curMs = Math.max(0, Math.floor((video.currentTime || 0) * 1000));
    const halfWindow = 15000;
    let s = Math.max(0, curMs - halfWindow);
    let e = s + 30000;
    if (durationMs > 0) {
      if (e > durationMs) {
        e = durationMs;
        s = Math.max(0, e - 30000);
      }
    }
    startMs = s;
    endMs = e;
  }

  function showClipOverlay(visible) {
    clipOverlayVisible = visible;
    if (!visible && isPreviewLooping) {
      setPreviewLoop(false);
    }
    if (clipRangeEl) clipRangeEl.hidden = !visible;
    if (scrubContainer) scrubContainer.classList.toggle('is-clip-active', visible);
    if (btnToggleClip) btnToggleClip.setAttribute('aria-pressed', String(visible));
    syncUI();
  }

  function validateRange() {
    if (durationMs <= 0) return 'Media duration is not available yet.';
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
    if (durationMs > 0) {
      startMs = Math.max(0, Math.min(durationMs, Math.round(startMs)));
      endMs = Math.max(0, Math.min(durationMs, Math.round(endMs)));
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
      if (selectedMode() === 'copy' && selMs > 0) {
        rangeSummary.textContent = `Instant Copy (${formatHMS(startMs)} – ${formatHMS(endMs)})`;
      } else if (selMs > 0) {
        rangeSummary.textContent = `Universal H.264 (${formatHMS(startMs)} – ${formatHMS(endMs)})`;
      } else {
        rangeSummary.textContent = '';
      }
    }

    if (scrubContainer && durationMs > 0) {
      const startPct = Math.max(0, Math.min(100, (startMs / durationMs) * 100));
      const endPct = Math.max(startPct, Math.min(100, (endMs / durationMs) * 100));
      scrubContainer.style.setProperty('--clip-start-pct', `${startPct}%`);
      scrubContainer.style.setProperty('--clip-end-pct', `${endPct}%`);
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
    startMs = Math.max(0, Math.round(ms));
    if (endMs <= startMs) {
      const fallbackEnd = startMs + 30000;
      endMs = durationMs > 0 ? Math.min(durationMs, fallbackEnd) : fallbackEnd;
    }
    showClipOverlay(true);
  }

  function setEndFromMs(ms) {
    hasUserEditedRange = true;
    endMs = Math.max(0, Math.round(ms));
    if (endMs <= startMs) {
      startMs = Math.max(0, endMs - 30000);
    }
    showClipOverlay(true);
  }

  btnSetStart?.addEventListener('click', (evt) => {
    setStartFromMs((video.currentTime || 0) * 1000);
    if (evt.detail > 0) btnSetStart.blur();
  });

  btnSetEnd?.addEventListener('click', (evt) => {
    setEndFromMs((video.currentTime || 0) * 1000);
    if (evt.detail > 0) btnSetEnd.blur();
  });

  btnToggleClip?.addEventListener('click', (evt) => {
    const next = !clipOverlayVisible;
    if (next && !hasUserEditedRange) {
      centerSelectionAroundPlayhead();
    } else if (next && durationMs > 0 && endMs <= startMs) {
      centerSelectionAroundPlayhead();
    }
    showClipOverlay(next);
    if (next) {
      document.getElementById('cutter-panel')?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }
    if (evt.detail > 0) btnToggleClip.blur();
  });

  btnFullVodRange?.addEventListener('click', (evt) => {
    const dur = durationMs > 0
      ? durationMs
      : (Number.isFinite(video.duration) && video.duration > 0 ? Math.floor(video.duration * 1000) : 0);
    if (dur <= 0) return;
    durationMs = dur;
    hasUserEditedRange = true;
    window.dispatchEvent(new CustomEvent('vod:exitsegmentfocus'));
    startMs = 0;
    endMs = durationMs;
    showClipOverlay(true);
    if (evt.detail > 0) btnFullVodRange.blur();
  });

  btnPreviewRange?.addEventListener('click', (evt) => {
    if (isPreviewLooping) {
      setPreviewLoop(false);
    } else {
      if (!clipOverlayVisible) {
        if (!hasUserEditedRange) centerSelectionAroundPlayhead();
        showClipOverlay(true);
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
    if (!isPreviewLooping) return;
    const ms = evt.detail?.currentTimeMs;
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
      showClipOverlay(true);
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
      showClipOverlay(true);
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

  function attachHandleDrag(handleEl, which) {
    if (!handleEl || !scrubContainer) return;
    let dragging = false;

    const updateFromClientX = (clientX) => {
      const rect = scrubContainer.getBoundingClientRect();
      if (rect.width <= 0 || durationMs <= 0) return;
      const ratio = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
      const ms = Math.round(ratio * durationMs);
      hasUserEditedRange = true;
      if (which === 'in') {
        startMs = Math.min(ms, Math.max(0, endMs - 1000));
      } else {
        endMs = Math.max(ms, Math.min(durationMs, startMs + 1000));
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

  attachHandleDrag(handleIn, 'in');
  attachHandleDrag(handleOut, 'out');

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

  syncUI();
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initCutter);
} else {
  initCutter();
}
