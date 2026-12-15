// Custom HLS video player with WebVTT sprite hover preview, chapter markers,
// muted-segment indicators, live DVR edge jump, and keyboard shortcuts.

const SPEED_STEPS = [0.5, 0.75, 1, 1.25, 1.5, 2];
const CHAPTER_PALETTE = [
  '#9147ff',
  '#38bdf8',
  '#00d4aa',
  '#f59e0b',
  '#ec4899',
  '#84cc16',
  '#a78bfa',
  '#fb7185',
];

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

export function formatTime(seconds, forceHours = false) {
  const total = Math.max(0, Math.floor(Number.isFinite(seconds) ? seconds : 0));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  const pad = (n) => String(n).padStart(2, '0');
  if (h > 0 || forceHours) {
    return `${pad(h)}:${pad(m)}:${pad(s)}`;
  }
  return `${pad(m)}:${pad(s)}`;
}

export function formatDeepLinkTime(seconds) {
  const total = Math.max(0, Math.floor(Number.isFinite(seconds) ? seconds : 0));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  let out = '';
  if (h > 0) out += `${h}h`;
  if (m > 0 || h > 0) out += `${m}m`;
  out += `${s}s`;
  return out;
}

function parseDeepLinkSeconds() {
  const params = new URLSearchParams(window.location.search);
  const raw = (params.get('t') || '').trim();
  if (!raw) return null;

  if (/^\d+$/.test(raw)) {
    return parseInt(raw, 10);
  }

  // Matches 1h23m45s, 23m45s, 45s, etc.
  const hmsMatch = raw.match(/^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$/i);
  if (hmsMatch && (hmsMatch[1] || hmsMatch[2] || hmsMatch[3])) {
    const h = parseInt(hmsMatch[1] || '0', 10);
    const m = parseInt(hmsMatch[2] || '0', 10);
    const s = parseInt(hmsMatch[3] || '0', 10);
    return h * 3600 + m * 60 + s;
  }

  // Matches HH:MM:SS or MM:SS
  const colonParts = raw.split(':');
  if (colonParts.length === 2 || colonParts.length === 3) {
    const nums = colonParts.map((p) => Number(p));
    if (nums.every((n) => Number.isFinite(n) && n >= 0)) {
      if (nums.length === 3) return nums[0] * 3600 + nums[1] * 60 + nums[2];
      return nums[0] * 60 + nums[1];
    }
  }
  return null;
}

function parseVTTTimestamp(ts) {
  const parts = ts.trim().split(':');
  if (parts.length === 3) {
    return Number(parts[0]) * 3600 + Number(parts[1]) * 60 + Number(parts[2]);
  }
  if (parts.length === 2) {
    return Number(parts[0]) * 60 + Number(parts[1]);
  }
  return NaN;
}

function parseWebVTT(vttText, baseUrl) {
  const cues = [];
  const lines = vttText.replace(/\r\n?/g, '\n').split('\n');
  let i = 0;
  while (i < lines.length) {
    const line = lines[i].trim();
    if (!line || line === 'WEBVTT' || line.startsWith('NOTE')) {
      i += 1;
      continue;
    }
    if (line.includes('-->')) {
      const [startRaw, endRaw] = line.split('-->');
      const start = parseVTTTimestamp(startRaw);
      const end = parseVTTTimestamp(endRaw.trim().split(/\s+/)[0]);
      i += 1;
      const payloadLines = [];
      while (i < lines.length && lines[i].trim() !== '') {
        payloadLines.push(lines[i].trim());
        i += 1;
      }
      const payload = payloadLines[0] || '';
      if (Number.isFinite(start) && Number.isFinite(end) && payload) {
        const [rawUrl, hash] = payload.split('#');
        let resolvedUrl = rawUrl;
        try {
          resolvedUrl = new URL(rawUrl, new URL(baseUrl, window.location.origin)).pathname;
        } catch {
          // Keep rawUrl
        }
        let x = 0;
        let y = 0;
        let w = 160;
        let h = 90;
        if (hash && hash.startsWith('xywh=')) {
          const coords = hash.slice(5).split(',').map(Number);
          if (coords.length === 4 && coords.every(Number.isFinite)) {
            [x, y, w, h] = coords;
          }
        }
        cues.push({ start, end, url: resolvedUrl, x, y, w, h });
      }
      continue;
    }
    i += 1;
  }
  return cues;
}

function findCueAt(cues, sec) {
  if (!cues.length) return null;
  let lo = 0;
  let hi = cues.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = cues[mid];
    if (sec < c.start) {
      hi = mid - 1;
    } else if (sec >= c.end) {
      lo = mid + 1;
    } else {
      return c;
    }
  }
  const clamped = Math.max(0, Math.min(cues.length - 1, hi));
  return cues[clamped] || null;
}

function findChapterAt(chapters, ms) {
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

function isEditableTarget(target) {
  if (!target || !(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  return tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || target.isContentEditable;
}

function initPlayer() {
  const cfg = readConfig();
  const video = document.getElementById('vod-video');
  const container = document.getElementById('player-container');
  if (!cfg || !video || !container) return;

  const statusOverlay = document.getElementById('player-status-overlay');
  const centerPlayBtn = document.getElementById('player-center-play');
  const playBtn = document.getElementById('btn-play');
  const iconPlay = playBtn?.querySelector('.icon-play');
  const iconPause = playBtn?.querySelector('.icon-pause');
  const back10Btn = document.getElementById('btn-back-10');
  const fwd10Btn = document.getElementById('btn-fwd-10');
  const muteBtn = document.getElementById('btn-mute');
  const iconVolOn = muteBtn?.querySelector('.icon-vol-on');
  const iconVolOff = muteBtn?.querySelector('.icon-vol-off');
  const volumeSlider = document.getElementById('volume-slider');
  const timeCurrentEl = document.getElementById('time-current');
  const timeTotalEl = document.getElementById('time-total');
  const speedSelect = document.getElementById('playback-speed');
  const fullscreenBtn = document.getElementById('btn-fullscreen');
  const shareBtn = document.getElementById('btn-share-ts');
  const liveEdgeBtn = document.getElementById('btn-live-edge');
  const chapterPill = document.getElementById('current-chapter-pill');
  const shortcutsBtn = document.getElementById('btn-shortcuts');
  const shortcutsDialog = document.getElementById('shortcuts-dialog');

  const scrubContainer = document.getElementById('scrub-container');
  const scrubTooltip = document.getElementById('scrub-tooltip');
  const scrubSprite = document.getElementById('scrub-sprite');
  const scrubTooltipTime = document.getElementById('scrub-tooltip-time');
  const scrubTooltipChapter = document.getElementById('scrub-tooltip-chapter');
  const scrubChaptersEl = document.getElementById('scrub-chapters');
  const scrubMutedEl = document.getElementById('scrub-muted');

  const chapterCards = Array.from(document.querySelectorAll('.chapter-card'));
  const chapters = Array.isArray(cfg.chapters) ? cfg.chapters : [];
  const mutedSegments = Array.isArray(cfg.mutedSegments) ? cfg.mutedSegments : [];

  let hls = null;
  let vttCues = [];
  let knownDurationSec = Math.max(0, (cfg.durationMs || 0) / 1000);
  let activeChapterIdx = -1;
  let isScrubbing = false;
  let idleTimer = null;
  let statusTimer = null;
  let mediaRecoveryCooldown = 0;

  function showStatus(msg, persist = false) {
    if (!statusOverlay) return;
    statusOverlay.textContent = msg;
    statusOverlay.hidden = false;
    window.clearTimeout(statusTimer);
    if (!persist) {
      statusTimer = window.setTimeout(() => {
        statusOverlay.hidden = true;
      }, 2400);
    }
  }

  function getDurationSec() {
    if (Number.isFinite(video.duration) && video.duration > 0) {
      return video.duration;
    }
    if (video.seekable && video.seekable.length > 0) {
      const end = video.seekable.end(video.seekable.length - 1);
      if (Number.isFinite(end) && end > 0) return end;
    }
    return knownDurationSec;
  }

  function dispatch(name, detail) {
    window.dispatchEvent(new CustomEvent(name, { detail }));
  }

  function renderTimelineOverlays() {
    const durMs = getDurationSec() * 1000;
    if (durMs <= 0) return;

    if (scrubChaptersEl) {
      scrubChaptersEl.textContent = '';
      if (chapters.length > 1) {
        const frag = document.createDocumentFragment();
        chapters.forEach((ch, idx) => {
          const startPct = Math.max(0, Math.min(100, (ch.offset_ms / durMs) * 100));
          const nextOffset = idx + 1 < chapters.length ? chapters[idx + 1].offset_ms : durMs;
          const endMs = ch.duration_ms > 0 ? Math.min(durMs, ch.offset_ms + ch.duration_ms) : nextOffset;
          const widthPct = Math.max(0.2, Math.min(100 - startPct, ((endMs - ch.offset_ms) / durMs) * 100));

          const seg = document.createElement('span');
          seg.className = 'scrub-chapter-seg';
          seg.style.insetInlineStart = `${startPct}%`;
          seg.style.inlineSize = `${widthPct}%`;
          seg.style.backgroundColor = CHAPTER_PALETTE[idx % CHAPTER_PALETTE.length];
          frag.appendChild(seg);
        });
        scrubChaptersEl.appendChild(frag);
      }
    }

    if (scrubMutedEl) {
      scrubMutedEl.textContent = '';
      if (mutedSegments.length > 0) {
        const frag = document.createDocumentFragment();
        mutedSegments.forEach((m) => {
          const startPct = Math.max(0, Math.min(100, (m.offset_ms / durMs) * 100));
          const widthPct = Math.max(0.3, Math.min(100 - startPct, (m.duration_ms / durMs) * 100));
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

  function updateChapterHighlight(ms) {
    const idx = findChapterAt(chapters, ms);
    if (idx === activeChapterIdx) return;
    activeChapterIdx = idx;

    chapterCards.forEach((card, i) => {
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

  function syncPlayState() {
    const playing = !video.paused && !video.ended;
    container.classList.toggle('is-playing', playing);
    if (iconPlay && iconPause && playBtn) {
      iconPlay.hidden = playing;
      iconPause.hidden = !playing;
      playBtn.setAttribute('aria-label', playing ? 'Pause' : 'Play');
    }
  }

  function syncVolumeUI() {
    const muted = video.muted || video.volume === 0;
    if (iconVolOn && iconVolOff && muteBtn) {
      iconVolOn.hidden = muted;
      iconVolOff.hidden = !muted;
      muteBtn.setAttribute('aria-label', muted ? 'Unmute' : 'Mute');
    }
    if (volumeSlider) {
      volumeSlider.value = muted ? '0' : String(video.volume);
    }
  }

  function syncProgressUI() {
    const dur = getDurationSec();
    const cur = Math.max(0, video.currentTime || 0);
    const forceHours = dur >= 3600;

    if (timeCurrentEl) timeCurrentEl.textContent = formatTime(cur, forceHours);
    if (timeTotalEl && dur > 0) timeTotalEl.textContent = formatTime(dur, forceHours);

    if (scrubContainer && dur > 0) {
      const pct = Math.max(0, Math.min(100, (cur / dur) * 100));
      scrubContainer.style.setProperty('--played-pct', `${pct}%`);
      scrubContainer.setAttribute('aria-valuemax', String(Math.floor(dur)));
      scrubContainer.setAttribute('aria-valuenow', String(Math.floor(cur)));
      scrubContainer.setAttribute('aria-valuetext', formatTime(cur, forceHours));

      if (video.buffered && video.buffered.length > 0) {
        const bufEnd = video.buffered.end(video.buffered.length - 1);
        const bufPct = Math.max(0, Math.min(100, (bufEnd / dur) * 100));
        scrubContainer.style.setProperty('--buffered-pct', `${bufPct}%`);
      }
    }

    if (liveEdgeBtn && dur > 0) {
      const liveTarget = hls && Number.isFinite(hls.liveSyncPosition) ? hls.liveSyncPosition : dur;
      const behind = liveTarget - cur;
      liveEdgeBtn.classList.toggle('is-at-live', behind < 12);
    }

    updateChapterHighlight(cur * 1000);
    dispatch('vod:timeupdate', {
      currentTimeMs: Math.floor(cur * 1000),
      durationMs: Math.floor(dur * 1000),
      paused: video.paused,
    });
  }

  function seekToSeconds(sec) {
    const dur = getDurationSec();
    const clamped = Math.max(0, dur > 0 ? Math.min(dur, sec) : sec);
    video.currentTime = clamped;
    syncProgressUI();
    dispatch('vod:seeked', { currentTimeMs: Math.floor(clamped * 1000) });
  }

  function togglePlay() {
    if (video.paused || video.ended) {
      video.play().catch(() => {});
    } else {
      video.pause();
    }
  }

  function setSpeed(rate) {
    video.playbackRate = rate;
    if (speedSelect) speedSelect.value = String(rate);
    showStatus(`Speed ${rate}x`);
  }

  function toggleFullscreen() {
    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    } else if (container.requestFullscreen) {
      container.requestFullscreen().catch(() => {});
    }
  }

  function bumpIdleTimer() {
    container.classList.remove('is-controls-idle');
    window.clearTimeout(idleTimer);
    if (!video.paused) {
      idleTimer = window.setTimeout(() => {
        if (!isScrubbing && !video.paused) {
          container.classList.add('is-controls-idle');
        }
      }, 2800);
    }
  }

  // Restore saved volume preference safely.
  try {
    const savedVol = localStorage.getItem('forsen_vods_volume');
    if (savedVol !== null) {
      const v = Number(savedVol);
      if (Number.isFinite(v) && v >= 0 && v <= 1) {
        video.volume = v;
      }
    }
    const savedMuted = localStorage.getItem('forsen_vods_muted');
    if (savedMuted === 'true') video.muted = true;
  } catch {
    // Ignore storage access errors
  }
  syncVolumeUI();

  // Initialize HLS playback.
  const deepLinkSec = parseDeepLinkSeconds();
  let appliedDeepLink = false;
  function applyDeepLinkOnce() {
    if (appliedDeepLink || deepLinkSec === null) return;
    appliedDeepLink = true;
    seekToSeconds(deepLinkSec);
  }

  if (cfg.hlsUrl) {
    if (window.Hls && window.Hls.isSupported()) {
      hls = new window.Hls({
        maxBufferLength: 30,
        maxMaxBufferLength: 60,
        backBufferLength: 30,
        lowLatencyMode: false,
      });
      hls.loadSource(cfg.hlsUrl);
      hls.attachMedia(video);

      hls.on(window.Hls.Events.MANIFEST_PARSED, () => {
        applyDeepLinkOnce();
      });

      hls.on(window.Hls.Events.LEVEL_UPDATED, (_evt, data) => {
        if (data?.details?.totalduration && data.details.totalduration > knownDurationSec) {
          knownDurationSec = data.details.totalduration;
          renderTimelineOverlays();
          dispatch('vod:durationchange', { durationMs: Math.floor(knownDurationSec * 1000) });
        }
      });

      hls.on(window.Hls.Events.ERROR, (_evt, data) => {
        if (!data || !data.fatal) return;
        if (data.type === window.Hls.ErrorTypes.NETWORK_ERROR) {
          showStatus('Network stall, retrying stream…');
          hls.startLoad();
        } else if (data.type === window.Hls.ErrorTypes.MEDIA_ERROR) {
          const now = Date.now();
          if (now - mediaRecoveryCooldown > 5000) {
            mediaRecoveryCooldown = now;
            showStatus('Recovering media decoder…');
            hls.recoverMediaError();
          } else {
            showStatus('Playback error: media decode failed', true);
          }
        } else {
          showStatus('Playback error: stream unavailable', true);
        }
      });
    } else if (video.canPlayType('application/vnd.apple.mpegurl')) {
      video.src = cfg.hlsUrl;
      video.addEventListener('loadedmetadata', applyDeepLinkOnce, { once: true });
    } else {
      showStatus('Your browser does not support HLS playback.', true);
    }
  } else {
    showStatus('Stream playlist is not ready yet.', true);
  }

  // Load WebVTT scrub preview sprites asynchronously.
  if (cfg.thumbsVttUrl) {
    fetch(cfg.thumbsVttUrl)
      .then((res) => (res.ok ? res.text() : ''))
      .then((text) => {
        if (text) {
          vttCues = parseWebVTT(text, cfg.thumbsVttUrl);
        }
      })
      .catch(() => {});
  }

  // Initial timeline overlays.
  renderTimelineOverlays();
  syncProgressUI();

  // Video element events.
  video.addEventListener('play', () => {
    syncPlayState();
    bumpIdleTimer();
  });
  video.addEventListener('pause', () => {
    syncPlayState();
    container.classList.remove('is-controls-idle');
  });
  video.addEventListener('ended', syncPlayState);
  video.addEventListener('timeupdate', syncProgressUI);
  video.addEventListener('progress', syncProgressUI);
  video.addEventListener('durationchange', () => {
    const dur = getDurationSec();
    if (dur > 0) {
      knownDurationSec = dur;
      renderTimelineOverlays();
      syncProgressUI();
      dispatch('vod:durationchange', { durationMs: Math.floor(dur * 1000) });
    }
  });
  video.addEventListener('seeked', () => {
    syncProgressUI();
    dispatch('vod:seeked', { currentTimeMs: Math.floor((video.currentTime || 0) * 1000) });
  });
  video.addEventListener('volumechange', () => {
    syncVolumeUI();
    try {
      localStorage.setItem('forsen_vods_volume', String(video.volume));
      localStorage.setItem('forsen_vods_muted', String(video.muted));
    } catch {
      // ignore
    }
  });

  // Click video surface to toggle play/pause; double-click for fullscreen.
  video.addEventListener('click', togglePlay);
  video.addEventListener('dblclick', toggleFullscreen);
  centerPlayBtn?.addEventListener('click', togglePlay);
  playBtn?.addEventListener('click', togglePlay);
  back10Btn?.addEventListener('click', () => seekToSeconds(video.currentTime - 10));
  fwd10Btn?.addEventListener('click', () => seekToSeconds(video.currentTime + 10));

  muteBtn?.addEventListener('click', () => {
    if (video.muted || video.volume === 0) {
      video.muted = false;
      if (video.volume === 0) video.volume = 0.7;
    } else {
      video.muted = true;
    }
  });

  volumeSlider?.addEventListener('input', () => {
    const val = Number(volumeSlider.value);
    video.volume = val;
    video.muted = val === 0;
  });

  speedSelect?.addEventListener('change', () => {
    const val = Number(speedSelect.value);
    if (Number.isFinite(val) && val > 0) setSpeed(val);
  });

  fullscreenBtn?.addEventListener('click', toggleFullscreen);

  liveEdgeBtn?.addEventListener('click', () => {
    const target = hls && Number.isFinite(hls.liveSyncPosition) ? hls.liveSyncPosition : getDurationSec();
    if (target > 0) {
      seekToSeconds(target);
      video.play().catch(() => {});
    }
  });

  shareBtn?.addEventListener('click', async () => {
    const url = new URL(window.location.href);
    url.searchParams.set('t', formatDeepLinkTime(video.currentTime));
    try {
      await navigator.clipboard.writeText(url.toString());
      showStatus(`Copied link at ${formatTime(video.currentTime, getDurationSec() >= 3600)}`);
    } catch {
      window.history.replaceState(null, '', url.toString());
      showStatus('Updated URL with current timestamp');
    }
  });

  shortcutsBtn?.addEventListener('click', () => {
    if (shortcutsDialog && typeof shortcutsDialog.showModal === 'function') {
      shortcutsDialog.showModal();
    }
  });

  // Chapters strip click handlers.
  chapterCards.forEach((card) => {
    card.addEventListener('click', () => {
      const offsetMs = Number(card.dataset.offsetMs || '0');
      if (Number.isFinite(offsetMs)) {
        seekToSeconds(offsetMs / 1000);
        video.play().catch(() => {});
      }
    });
  });

  // External seek requests (from chat.js or cutter.js).
  window.addEventListener('vod:seekto', (evt) => {
    const timeMs = evt.detail?.timeMs;
    if (Number.isFinite(timeMs)) {
      seekToSeconds(timeMs / 1000);
    }
  });

  // Interactive scrub bar with pointer capture & WebVTT sprite hover preview.
  if (scrubContainer) {
    const pointerToSeconds = (clientX) => {
      const rect = scrubContainer.getBoundingClientRect();
      if (rect.width <= 0) return { sec: 0, x: 0, width: 0 };
      const ratio = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
      return {
        sec: ratio * getDurationSec(),
        x: ratio * rect.width,
        width: rect.width,
      };
    };

    const updateTooltip = (clientX) => {
      if (!scrubTooltip) return;
      const dur = getDurationSec();
      if (dur <= 0) return;

      const { sec, x, width } = pointerToSeconds(clientX);
      const halfTip = vttCues.length > 0 ? 88 : 42;
      const clampedX = Math.max(halfTip, Math.min(width - halfTip, x));
      scrubTooltip.style.setProperty('--tooltip-x', `${clampedX}px`);

      if (scrubTooltipTime) {
        scrubTooltipTime.textContent = formatTime(sec, dur >= 3600);
      }

      if (scrubTooltipChapter) {
        const chIdx = findChapterAt(chapters, sec * 1000);
        scrubTooltipChapter.textContent = chIdx >= 0 && chapters[chIdx] ? chapters[chIdx].game_name : '';
      }

      if (scrubSprite) {
        const cue = findCueAt(vttCues, sec);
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
    };

    scrubContainer.addEventListener('pointermove', (evt) => {
      updateTooltip(evt.clientX);
      if (isScrubbing) {
        const { sec } = pointerToSeconds(evt.clientX);
        seekToSeconds(sec);
      }
    });

    scrubContainer.addEventListener('pointerleave', () => {
      if (!isScrubbing && scrubTooltip) scrubTooltip.hidden = true;
    });

    scrubContainer.addEventListener('pointerdown', (evt) => {
      // Let clip handles handle their own dragging!
      if (evt.target instanceof HTMLElement && evt.target.classList.contains('clip-handle')) {
        return;
      }
      isScrubbing = true;
      scrubContainer.classList.add('is-dragging');
      scrubContainer.setPointerCapture(evt.pointerId);
      const { sec } = pointerToSeconds(evt.clientX);
      seekToSeconds(sec);
      updateTooltip(evt.clientX);
    });

    const endScrub = (evt) => {
      if (!isScrubbing) return;
      isScrubbing = false;
      scrubContainer.classList.remove('is-dragging');
      if (scrubContainer.hasPointerCapture(evt.pointerId)) {
        scrubContainer.releasePointerCapture(evt.pointerId);
      }
      if (scrubTooltip) scrubTooltip.hidden = true;
    };

    scrubContainer.addEventListener('pointerup', endScrub);
    scrubContainer.addEventListener('pointercancel', endScrub);

    scrubContainer.addEventListener('keydown', (evt) => {
      if (evt.key === 'ArrowLeft') {
        evt.preventDefault();
        seekToSeconds(video.currentTime - (evt.shiftKey ? 30 : 5));
      } else if (evt.key === 'ArrowRight') {
        evt.preventDefault();
        seekToSeconds(video.currentTime + (evt.shiftKey ? 30 : 5));
      }
    });
  }

  container.addEventListener('pointermove', bumpIdleTimer);
  container.addEventListener('focusin', () => container.classList.remove('is-controls-idle'));

  // Global keyboard shortcuts when not typing in form controls.
  window.addEventListener('keydown', (evt) => {
    if (evt.ctrlKey || evt.metaKey || evt.altKey) return;
    if (isEditableTarget(evt.target)) return;
    if (shortcutsDialog && shortcutsDialog.open) return;

    const key = evt.key;
    if (key === ' ' || key === 'k' || key === 'K') {
      evt.preventDefault();
      togglePlay();
    } else if (key === 'j' || key === 'J') {
      evt.preventDefault();
      seekToSeconds(video.currentTime - 10);
    } else if (key === 'l' || key === 'L') {
      evt.preventDefault();
      seekToSeconds(video.currentTime + 10);
    } else if (key === 'ArrowLeft') {
      evt.preventDefault();
      seekToSeconds(video.currentTime - (evt.shiftKey ? 30 : 5));
    } else if (key === 'ArrowRight') {
      evt.preventDefault();
      seekToSeconds(video.currentTime + (evt.shiftKey ? 30 : 5));
    } else if (key === 'm' || key === 'M') {
      evt.preventDefault();
      video.muted = !video.muted;
    } else if (key === 'f' || key === 'F') {
      evt.preventDefault();
      toggleFullscreen();
    } else if (key >= '0' && key <= '9') {
      const dur = getDurationSec();
      if (dur > 0) {
        evt.preventDefault();
        seekToSeconds((Number(key) / 10) * dur);
      }
    } else if (key === '<') {
      evt.preventDefault();
      const idx = SPEED_STEPS.indexOf(video.playbackRate);
      const next = idx > 0 ? SPEED_STEPS[idx - 1] : SPEED_STEPS[0];
      setSpeed(next);
    } else if (key === '>') {
      evt.preventDefault();
      const idx = SPEED_STEPS.indexOf(video.playbackRate);
      const next = idx >= 0 && idx < SPEED_STEPS.length - 1 ? SPEED_STEPS[idx + 1] : SPEED_STEPS[SPEED_STEPS.length - 1];
      setSpeed(next);
    } else if (key === '[') {
      evt.preventDefault();
      dispatch('vod:cliphotkey', { which: 'start', timeMs: Math.floor((video.currentTime || 0) * 1000) });
    } else if (key === ']') {
      evt.preventDefault();
      dispatch('vod:cliphotkey', { which: 'end', timeMs: Math.floor((video.currentTime || 0) * 1000) });
    } else if (key === '?') {
      evt.preventDefault();
      if (shortcutsDialog && typeof shortcutsDialog.showModal === 'function') {
        shortcutsDialog.showModal();
      }
    }
  });
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initPlayer);
} else {
  initPlayer();
}
