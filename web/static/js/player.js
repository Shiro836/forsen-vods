// Custom HLS video player with WebVTT sprite hover preview, chapter markers,
// muted-segment indicators, live DVR edge jump, segment focus mode, and
// deterministic state machine / keyboard routing via VodPlayerCore.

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

function formatCompactClockMs(ms) {
  const totalSec = Math.max(0, Math.floor((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  const pad = (n) => String(n).padStart(2, '0');
  if (h > 0) return `${h}:${pad(m)}:${pad(s)}`;
  return `${pad(m)}:${pad(s)}`;
}

function blurOnPointerClick(evt, el) {
  if (evt && evt.detail > 0 && el && typeof el.blur === 'function') {
    el.blur();
  }
}

function initPlayer(core) {
  const cfg = readConfig();
  const video = document.getElementById('vod-video');
  const container = document.getElementById('player-container');
  if (!cfg || !video || !container || !core) return;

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
  const toggleChatBtn = document.getElementById('btn-toggle-chat');

  const scrubContainer = document.getElementById('scrub-container');
  const scrubTooltip = document.getElementById('scrub-tooltip');
  const scrubSprite = document.getElementById('scrub-sprite');
  const scrubTooltipTime = document.getElementById('scrub-tooltip-time');
  const scrubTooltipChapter = document.getElementById('scrub-tooltip-chapter');
  const scrubChaptersEl = document.getElementById('scrub-chapters');
  const scrubMutedEl = document.getElementById('scrub-muted');

  const segmentFocusBar = document.getElementById('segment-focus-bar');
  const segmentFocusTitle = document.getElementById('segment-focus-title');
  const segmentFocusMeta = document.getElementById('segment-focus-meta');
  const segmentPrevBtn = document.getElementById('btn-segment-prev');
  const segmentNextBtn = document.getElementById('btn-segment-next');
  const segmentExternalBtn = document.getElementById('btn-segment-external');
  const exitSegmentFocusBtn = document.getElementById('btn-exit-segment-focus');
  const vodLinksPanel = document.getElementById('vod-links-panel');

  const btnToggleClip = document.getElementById('btn-toggle-clip');
  const btnSetStart = document.getElementById('btn-set-start');
  const btnSetEnd = document.getElementById('btn-set-end');

  const chapterCards = Array.from(document.querySelectorAll('.chapter-card'));
  const chapters = Array.isArray(cfg.chapters) ? cfg.chapters : [];
  const mutedSegments = Array.isArray(cfg.mutedSegments) ? cfg.mutedSegments : [];
  const initialLinks = Array.isArray(cfg.links) ? cfg.links : [];
  const initialLinkId = cfg.activeLinkId || new URLSearchParams(window.location.search).get('link') || '';
  const deepLinkSec = core.parseDeepLinkSeconds(window.location.search);

  // Restore saved volume/mute preference safely before creating state machine.
  let savedVolume = 1;
  let savedMuted = false;
  try {
    const rawVol = localStorage.getItem('forsen_vods_volume');
    if (rawVol !== null) {
      const v = Number(rawVol);
      if (Number.isFinite(v) && v >= 0 && v <= 1) {
        savedVolume = v;
      }
    }
    if (localStorage.getItem('forsen_vods_muted') === 'true') {
      savedMuted = true;
    }
  } catch {
    // Ignore storage access errors
  }

  const controller = core.createPlayerController({
    isLive: Boolean(cfg.isLive),
    durationSec: Math.max(0, (cfg.durationMs || 0) / 1000),
    links: initialLinks,
    initialLinkId,
    deepLinkSec,
    savedVolume,
    savedMuted,
  });

  let hls = null;
  let vttCues = [];
  let activeChapterIdx = -1;
  let idleTimer = null;
  let statusTimer = null;
  let mediaRecoveryCooldown = 0;

  function dispatch(name, detail) {
    window.dispatchEvent(new CustomEvent(name, { detail }));
  }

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
    return controller.getState().durationSec;
  }

  function syncControlsVisibilityUI() {
    const state = controller.getState();
    container.classList.toggle('is-controls-idle', !state.controlsVisible);
  }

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
    if (segmentPrevBtn) {
      segmentPrevBtn.disabled = activeLinkIndex <= 0;
    }
    if (segmentNextBtn) {
      segmentNextBtn.disabled = activeLinkIndex < 0 || activeLinkIndex >= links.length - 1;
      segmentNextBtn.classList.toggle('is-next-ready', Boolean(segmentNextReady && !segmentNextBtn.disabled));
    }
    if (segmentExternalBtn) {
      if (activeLink.url) {
        segmentExternalBtn.href = activeLink.url;
        segmentExternalBtn.hidden = false;
      } else {
        segmentExternalBtn.hidden = true;
      }
    }
  }

  function renderTimelineOverlays() {
    const durMs = getDurationSec() * 1000;
    if (durMs <= 0) return;

    const state = controller.getState();
    const zoomed = core.isZoomedState(state);
    const rangeStartMs = zoomed ? state.zoomStartSec * 1000 : 0;
    const rangeEndMs = zoomed ? state.zoomEndSec * 1000 : durMs;
    const rangeSpanMs = Math.max(1, rangeEndMs - rangeStartMs);

    if (scrubChaptersEl) {
      scrubChaptersEl.textContent = '';
      if (!zoomed && chapters.length > 1) {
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

  function syncSegmentModeUI() {
    const state = controller.getState();
    scrubContainer?.classList.toggle('is-segment-zoomed', core.isZoomedState(state));
    renderSegmentFocusBar();
    updateSegmentRowHighlights();
    renderTimelineOverlays();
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
      iconPlay.toggleAttribute('hidden', playing);
      iconPause.toggleAttribute('hidden', !playing);
      playBtn.setAttribute('aria-label', playing ? 'Pause' : 'Play');
    }
  }

  function syncVolumeUI() {
    const muted = video.muted || video.volume === 0;
    if (iconVolOn && iconVolOff && muteBtn) {
      iconVolOn.toggleAttribute('hidden', muted);
      iconVolOff.toggleAttribute('hidden', !muted);
      muteBtn.setAttribute('aria-label', muted ? 'Unmute' : 'Mute');
    }
    if (volumeSlider) {
      volumeSlider.value = muted ? '0' : String(video.volume);
    }
  }

  function syncProgressUI(emitTimeUpdate = true) {
    const dur = getDurationSec();
    const cur = Math.max(0, video.currentTime || 0);
    const state = controller.getState();

    if (core.isZoomedState(state)) {
      const span = Math.max(0.1, state.zoomEndSec - state.zoomStartSec);
      const relCur = Math.max(0, Math.min(span, cur - state.zoomStartSec));
      const forceHours = span >= 3600;

      if (timeCurrentEl) timeCurrentEl.textContent = formatTime(relCur, forceHours);
      if (timeTotalEl) timeTotalEl.textContent = formatTime(span, forceHours);

      if (scrubContainer) {
        const pct = Math.max(0, Math.min(100, (relCur / span) * 100));
        scrubContainer.style.setProperty('--played-pct', `${pct}%`);
        scrubContainer.setAttribute('aria-valuemax', String(Math.floor(span)));
        scrubContainer.setAttribute('aria-valuenow', String(Math.floor(relCur)));
        scrubContainer.setAttribute('aria-valuetext', formatTime(relCur, forceHours));

        if (video.buffered && video.buffered.length > 0) {
          let bufEnd = 0;
          for (let i = 0; i < video.buffered.length; i += 1) {
            if (video.buffered.start(i) <= cur + 1 && video.buffered.end(i) > bufEnd) {
              bufEnd = video.buffered.end(i);
            }
          }
          if (bufEnd === 0) {
            bufEnd = video.buffered.end(video.buffered.length - 1);
          }
          const bufPct = Math.max(0, Math.min(100, ((bufEnd - state.zoomStartSec) / span) * 100));
          scrubContainer.style.setProperty('--buffered-pct', `${bufPct}%`);
        }
      }
    } else {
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
    }

    if (liveEdgeBtn && dur > 0) {
      liveEdgeBtn.classList.toggle('is-at-live', state.atLiveEdge);
    }

    if (segmentNextBtn) {
      segmentNextBtn.classList.toggle('is-next-ready', Boolean(state.segmentNextReady && !segmentNextBtn.disabled));
    }

    updateChapterHighlight(cur * 1000);
    if (emitTimeUpdate) {
      dispatch('vod:timeupdate', {
        currentTimeMs: Math.floor(cur * 1000),
        durationMs: Math.floor(dur * 1000),
        paused: video.paused,
      });
    }
  }

  function runAutoplayAttempt(isRetryMuted = false) {
    const p = video.play();
    if (!p || typeof p.then !== 'function') return;
    p.then(
      () => {
        dispatchAction({ type: 'AUTOPLAY_RESOLVED' });
      },
      (err) => {
        dispatchAction({
          type: 'AUTOPLAY_REJECTED',
          errorName: isRetryMuted ? 'RetryFailed' : (err && err.name) || 'Error',
        });
      },
    );
  }

  function executeEffects(effects) {
    for (const eff of effects) {
      switch (eff.type) {
        case 'seek_video':
          video.currentTime = eff.seconds;
          syncProgressUI(true);
          break;
        case 'emit_seeked':
          dispatch('vod:seeked', {
            currentTimeMs: eff.currentTimeMs,
            seekToken: eff.seekToken,
          });
          break;
        case 'attempt_autoplay':
          runAutoplayAttempt(false);
          break;
        case 'retry_autoplay_muted':
          runAutoplayAttempt(true);
          break;
        case 'apply_audio':
          video.volume = eff.volume;
          video.muted = eff.muted;
          syncVolumeUI();
          break;
        case 'persist_audio':
          try {
            localStorage.setItem('forsen_vods_volume', String(eff.volume));
            if (eff.persistMuted) {
              localStorage.setItem('forsen_vods_muted', String(eff.muted));
            }
          } catch {
            // Ignore storage access errors
          }
          break;
        case 'apply_speed':
          video.playbackRate = eff.rate;
          if (speedSelect) speedSelect.value = String(eff.rate);
          break;
        case 'show_status':
          showStatus(eff.message, eff.persist);
          break;
        case 'pause_video':
          video.pause();
          break;
        case 'play_video':
          video.play().catch(() => {});
          break;
        case 'sync_url': {
          const u = new URL(window.location.href);
          if (eff.mode === 'segment' && eff.linkId) {
            u.searchParams.set('link', eff.linkId);
            u.searchParams.delete('t');
          } else {
            u.searchParams.delete('link');
            if (eff.timeSec > 0) {
              u.searchParams.set('t', String(eff.timeSec));
            } else {
              u.searchParams.delete('t');
            }
          }
          window.history.replaceState(null, '', u.toString());
          break;
        }
        case 'schedule_idle_hide':
          window.clearTimeout(idleTimer);
          idleTimer = window.setTimeout(() => {
            dispatchAction({ type: 'IDLE_TIMEOUT' });
          }, eff.delayMs);
          break;
        case 'cancel_idle_hide':
          window.clearTimeout(idleTimer);
          idleTimer = null;
          break;
        default:
          break;
      }
    }
  }

  function dispatchAction(action) {
    const result = controller.dispatch(action);
    executeEffects(result.effects);
    syncControlsVisibilityUI();
    return result;
  }

  function enterSegmentFocusUI(linkId, seekNow = true, play = false) {
    const prevMode = controller.getState().mode;
    const prevLinkId = controller.getState().activeLink?.id || '';
    dispatchAction({ type: 'ENTER_SEGMENT_FOCUS', linkId, seekNow, play });
    const nextState = controller.getState();
    const entered = core.isZoomedState(nextState) && nextState.activeLink?.id === linkId;
    if (entered || prevMode !== nextState.mode || prevLinkId !== (nextState.activeLink?.id || '')) {
      syncSegmentModeUI();
      if (!seekNow) {
        syncProgressUI(false);
      }
    }
    return entered;
  }

  function exitSegmentFocusUI() {
    if (!core.isZoomedState(controller.getState())) return;
    dispatchAction({ type: 'EXIT_SEGMENT_FOCUS', currentTimeSec: video.currentTime || 0 });
    syncSegmentModeUI();
    syncProgressUI(false);
  }

  function togglePlay() {
    if (video.paused || video.ended) {
      video.play().catch(() => {});
    } else {
      video.pause();
    }
  }

  function toggleFullscreen() {
    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    } else if (container.requestFullscreen) {
      container.requestFullscreen().catch(() => {});
    }
  }

  // Apply initial audio preferences.
  const initState = controller.getState();
  video.volume = initState.volume;
  video.muted = initState.muted;
  syncVolumeUI();

  if (core.isZoomedState(initState)) {
    syncSegmentModeUI();
  }

  // Initialize HLS playback with initial startPosition for instant deep-link/segment seek.
  const { startPosition: initialStartPos } = core.computeInitialSeekTarget(controller.getState());

  if (cfg.hlsUrl) {
    dispatchAction({ type: 'LOAD_START' });
    if (window.Hls && window.Hls.isSupported()) {
      hls = new window.Hls({
        startPosition: initialStartPos,
        maxBufferLength: 30,
        maxMaxBufferLength: 60,
        backBufferLength: 30,
        lowLatencyMode: false,
      });
      hls.loadSource(cfg.hlsUrl);
      hls.attachMedia(video);

      hls.on(window.Hls.Events.MANIFEST_PARSED, () => {
        dispatchAction({ type: 'MEDIA_READY' });
      });

      hls.on(window.Hls.Events.LEVEL_UPDATED, (_evt, data) => {
        const totalDur = data?.details?.totalduration;
        if (totalDur && totalDur > controller.getState().durationSec) {
          dispatchAction({ type: 'UPDATE_DURATION', durationSec: totalDur });
          renderTimelineOverlays();
          dispatch('vod:durationchange', { durationMs: Math.floor(totalDur * 1000) });
        }
      });

      hls.on(window.Hls.Events.ERROR, (_evt, data) => {
        if (!data || !data.fatal) return;
        if (data.type === window.Hls.ErrorTypes.NETWORK_ERROR) {
          dispatchAction({ type: 'VIDEO_ERROR', message: 'Network stall, retrying stream…', fatal: false });
          hls.startLoad();
        } else if (data.type === window.Hls.ErrorTypes.MEDIA_ERROR) {
          const now = Date.now();
          if (now - mediaRecoveryCooldown > 5000) {
            mediaRecoveryCooldown = now;
            dispatchAction({ type: 'VIDEO_ERROR', message: 'Recovering media decoder…', fatal: false });
            hls.recoverMediaError();
          } else {
            dispatchAction({ type: 'VIDEO_ERROR', message: 'Playback error: media decode failed', fatal: true });
          }
        } else {
          dispatchAction({ type: 'VIDEO_ERROR', message: 'Playback error: stream unavailable', fatal: true });
        }
      });
    } else if (video.canPlayType('application/vnd.apple.mpegurl')) {
      video.src = cfg.hlsUrl;
      video.addEventListener('loadedmetadata', () => {
        dispatchAction({ type: 'MEDIA_READY' });
      }, { once: true });
    } else {
      dispatchAction({ type: 'VIDEO_ERROR', message: 'Your browser does not support HLS playback.', fatal: true });
    }
  } else {
    dispatchAction({ type: 'VIDEO_ERROR', message: 'Stream playlist is not ready yet.', fatal: true });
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
  syncProgressUI(false);

  // Video element lifecycle events.
  video.addEventListener('play', () => {
    syncPlayState();
    dispatchAction({ type: 'VIDEO_PLAY' });
  });
  video.addEventListener('pause', () => {
    syncPlayState();
    dispatchAction({ type: 'VIDEO_PAUSE' });
  });
  video.addEventListener('ended', () => {
    syncPlayState();
    dispatchAction({ type: 'VIDEO_ENDED' });
  });
  video.addEventListener('timeupdate', () => {
    dispatchAction({
      type: 'TIME_UPDATE',
      currentTimeSec: video.currentTime || 0,
      paused: video.paused,
      liveSyncPosition: hls && Number.isFinite(hls.liveSyncPosition) ? hls.liveSyncPosition : null,
    });
    syncProgressUI(true);
  });
  video.addEventListener('progress', () => {
    syncProgressUI(false);
  });
  video.addEventListener('durationchange', () => {
    const dur = getDurationSec();
    if (dur > 0) {
      dispatchAction({ type: 'UPDATE_DURATION', durationSec: dur });
      renderTimelineOverlays();
      syncProgressUI(false);
      dispatch('vod:durationchange', { durationMs: Math.floor(dur * 1000) });
    }
  });
  video.addEventListener('seeked', () => {
    dispatchAction({ type: 'VIDEO_SEEKED', currentTimeSec: video.currentTime || 0 });
    syncProgressUI(false);
  });
  video.addEventListener('volumechange', () => {
    dispatchAction({
      type: 'VIDEO_VOLUMECHANGE',
      volume: video.volume,
      muted: video.muted,
    });
    syncVolumeUI();
  });

  // Click video surface to toggle play/pause without leaving sticky focus on #player-container.
  video.addEventListener('click', (evt) => {
    togglePlay();
    if (evt.detail > 0 && document.activeElement === container) {
      container.blur();
    }
  });
  video.addEventListener('dblclick', (evt) => {
    toggleFullscreen();
    if (evt.detail > 0 && document.activeElement === container) {
      container.blur();
    }
  });

  centerPlayBtn?.addEventListener('click', (evt) => {
    togglePlay();
    blurOnPointerClick(evt, centerPlayBtn);
    if (evt.detail > 0 && document.activeElement === container) {
      container.blur();
    }
  });

  playBtn?.addEventListener('click', (evt) => {
    togglePlay();
    blurOnPointerClick(evt, playBtn);
  });

  back10Btn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: -10 });
    blurOnPointerClick(evt, back10Btn);
  });

  fwd10Btn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: 10 });
    blurOnPointerClick(evt, fwd10Btn);
  });

  muteBtn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'USER_TOGGLE_MUTE' });
    blurOnPointerClick(evt, muteBtn);
  });

  if (volumeSlider) {
    let volumePointerActive = false;
    volumeSlider.addEventListener('pointerdown', () => {
      volumePointerActive = true;
    });
    const finishVolumePointer = () => {
      if (!volumePointerActive) return;
      volumePointerActive = false;
      volumeSlider.blur();
    };
    volumeSlider.addEventListener('pointerup', finishVolumePointer);
    volumeSlider.addEventListener('pointercancel', finishVolumePointer);
    volumeSlider.addEventListener('input', () => {
      dispatchAction({ type: 'USER_SET_VOLUME', volume: Number(volumeSlider.value) });
    });
  }

  speedSelect?.addEventListener('change', () => {
    const val = Number(speedSelect.value);
    if (Number.isFinite(val) && val > 0) {
      dispatchAction({ type: 'SET_SPEED', rate: val });
    }
    // Blur select after choosing speed so Space never re-opens the dropdown.
    speedSelect.blur();
  });

  fullscreenBtn?.addEventListener('click', (evt) => {
    toggleFullscreen();
    blurOnPointerClick(evt, fullscreenBtn);
  });

  toggleChatBtn?.addEventListener('click', (evt) => {
    blurOnPointerClick(evt, toggleChatBtn);
  });

  liveEdgeBtn?.addEventListener('click', (evt) => {
    dispatchAction({
      type: 'JUMP_TO_LIVE',
      liveSyncPosition: hls && Number.isFinite(hls.liveSyncPosition) ? hls.liveSyncPosition : null,
    });
    blurOnPointerClick(evt, liveEdgeBtn);
  });

  shareBtn?.addEventListener('click', async (evt) => {
    blurOnPointerClick(evt, shareBtn);
    const state = controller.getState();
    const url = new URL(window.location.href);
    if (core.isZoomedState(state) && state.activeLink) {
      url.searchParams.set('link', state.activeLink.id);
      url.searchParams.delete('t');
    } else {
      url.searchParams.delete('link');
      url.searchParams.set('t', formatDeepLinkTime(video.currentTime));
    }
    try {
      await navigator.clipboard.writeText(url.toString());
      showStatus(
        core.isZoomedState(state)
          ? 'Copied segment link'
          : `Copied link at ${formatTime(video.currentTime, getDurationSec() >= 3600)}`,
      );
    } catch {
      window.history.replaceState(null, '', url.toString());
      showStatus('Updated URL with current timestamp');
    }
  });

  shortcutsBtn?.addEventListener('click', (evt) => {
    blurOnPointerClick(evt, shortcutsBtn);
    if (shortcutsDialog && typeof shortcutsDialog.showModal === 'function') {
      shortcutsDialog.showModal();
    }
  });

  // Segment focus bar & Links list interactions.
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
      if (evt.detail > 0 && trigger instanceof HTMLElement) {
        trigger.blur();
      }
    }
  });

  // Sync in-memory links list when HTMX/SSE refreshes #vod-links-dynamic.
  document.addEventListener('htmx:afterSwap', (evt) => {
    const target = evt.target;
    if (!(target instanceof Element)) return;
    const dataEl = target.id === 'vod-links-dynamic'
      ? target.querySelector('#vod-links-data')
      : target.querySelector('#vod-links-dynamic #vod-links-data');
    if (!dataEl) return;
    try {
      const parsed = JSON.parse(dataEl.textContent || '[]');
      if (Array.isArray(parsed)) {
        if (vodLinksPanel && parsed.length > 0) {
          vodLinksPanel.hidden = false;
        }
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
  });

  // Ensure Cut Clip mode exits segment zoom cleanly (capture phase runs before cutter.js).
  [btnToggleClip, btnSetStart, btnSetEnd].forEach((el) => {
    el?.addEventListener('click', (evt) => {
      if (core.isZoomedState(controller.getState())) {
        exitSegmentFocusUI();
      }
      if (el === btnToggleClip) {
        blurOnPointerClick(evt, el);
      }
    }, true);
  });

  // Admin quick-fill buttons ("Use current time") on watch page segment form.
  document.querySelectorAll('[data-fill-current-time]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const targetId = btn.getAttribute('data-fill-current-time');
      const input = targetId ? document.getElementById(targetId) : null;
      if (input && 'value' in input) {
        input.value = formatTime(Math.floor(video.currentTime || 0), true);
      }
    });
  });

  // Chapters strip click handlers.
  chapterCards.forEach((card) => {
    card.addEventListener('click', (evt) => {
      if (core.isZoomedState(controller.getState())) {
        exitSegmentFocusUI();
      }
      const offsetMs = Number(card.dataset.offsetMs || '0');
      if (Number.isFinite(offsetMs)) {
        dispatchAction({ type: 'REQUEST_SEEK', seconds: offsetMs / 1000 });
        video.play().catch(() => {});
      }
      blurOnPointerClick(evt, card);
    });
  });

  // External seek requests (from chat.js or cutter.js).
  window.addEventListener('vod:seekto', (evt) => {
    const timeMs = evt.detail?.timeMs;
    if (Number.isFinite(timeMs)) {
      dispatchAction({ type: 'REQUEST_SEEK', seconds: timeMs / 1000 });
    }
  });

  // Interactive scrub bar with pointer capture & WebVTT sprite hover preview.
  if (scrubContainer) {
    const pointerToSeconds = (clientX) => {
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
    };

    const updateTooltip = (clientX) => {
      if (!scrubTooltip) return;
      const state = controller.getState();
      const zoomed = core.isZoomedState(state);
      const dur = getDurationSec();
      if (dur <= 0 && !zoomed) return;

      const { sec, relSec, span, x, width } = pointerToSeconds(clientX);
      const halfTip = vttCues.length > 0 ? 88 : 42;
      const clampedX = Math.max(halfTip, Math.min(width - halfTip, x));
      scrubTooltip.style.setProperty('--tooltip-x', `${clampedX}px`);

      if (scrubTooltipTime) {
        const displaySec = zoomed ? relSec : sec;
        scrubTooltipTime.textContent = formatTime(displaySec, span >= 3600);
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
      if (controller.getState().isScrubbing) {
        const { sec } = pointerToSeconds(evt.clientX);
        dispatchAction({ type: 'REQUEST_SEEK', seconds: sec });
      }
    });

    scrubContainer.addEventListener('pointerleave', () => {
      if (!controller.getState().isScrubbing && scrubTooltip) scrubTooltip.hidden = true;
    });

    scrubContainer.addEventListener('pointerdown', (evt) => {
      // Let clip handles handle their own dragging!
      if (evt.target instanceof HTMLElement && evt.target.classList.contains('clip-handle')) {
        return;
      }
      dispatchAction({ type: 'SCRUB_START' });
      scrubContainer.classList.add('is-dragging');
      scrubContainer.setPointerCapture(evt.pointerId);
      const { sec } = pointerToSeconds(evt.clientX);
      dispatchAction({ type: 'REQUEST_SEEK', seconds: sec });
      updateTooltip(evt.clientX);
    });

    const endScrub = (evt) => {
      if (!controller.getState().isScrubbing) return;
      dispatchAction({ type: 'SCRUB_END' });
      scrubContainer.classList.remove('is-dragging');
      if (scrubContainer.hasPointerCapture(evt.pointerId)) {
        scrubContainer.releasePointerCapture(evt.pointerId);
      }
      if (scrubTooltip) scrubTooltip.hidden = true;
    };

    scrubContainer.addEventListener('pointerup', endScrub);
    scrubContainer.addEventListener('pointercancel', endScrub);
  }

  // Controls idle hide/show lifecycle (fixes missing focusout bug).
  container.addEventListener('pointermove', () => {
    dispatchAction({ type: 'POINTER_ACTIVITY' });
  });
  container.addEventListener('focusin', (evt) => {
    if (evt.target === container) return;
    dispatchAction({ type: 'CONTROLS_FOCUS_IN' });
  });
  container.addEventListener('focusout', (evt) => {
    if (evt.relatedTarget instanceof Node && container.contains(evt.relatedTarget)) {
      return;
    }
    dispatchAction({ type: 'CONTROLS_FOCUS_OUT' });
  });

  // Single unified keyboard router (eliminates duplicate scrub-bar double-seek
  // and enforces global Space play/pause without scrolling or player focus outlines).
  window.addEventListener('keydown', (evt) => {
    const keyEvent = core.describeKeyEvent(evt, {
      playerContainer: container,
      dialogOpen: Boolean(shortcutsDialog && shortcutsDialog.open),
    });
    const action = controller.resolveKey(keyEvent);
    if (action.preventDefault) evt.preventDefault();
    if (action.stopPropagation) evt.stopPropagation();

    if (action.blurContainer && document.activeElement === container) {
      container.blur();
    }

    switch (action.type) {
      case 'toggle_play':
        togglePlay();
        break;
      case 'seek_relative':
        dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: action.deltaSec });
        break;
      case 'seek_percent':
        dispatchAction({ type: 'REQUEST_PERCENT_SEEK', percent: action.percent });
        break;
      case 'seek_boundary':
        dispatchAction({ type: 'REQUEST_BOUNDARY_SEEK', boundary: action.boundary });
        break;
      case 'toggle_mute':
        dispatchAction({ type: 'USER_TOGGLE_MUTE' });
        break;
      case 'toggle_fullscreen':
        toggleFullscreen();
        break;
      case 'step_speed':
        dispatchAction({ type: 'STEP_SPEED', direction: action.direction });
        break;
      case 'clip_hotkey':
        if (core.isZoomedState(controller.getState())) {
          exitSegmentFocusUI();
        }
        dispatch('vod:cliphotkey', {
          which: action.which,
          timeMs: Math.floor((video.currentTime || 0) * 1000),
        });
        break;
      case 'open_shortcuts':
        if (shortcutsDialog && typeof shortcutsDialog.showModal === 'function') {
          shortcutsDialog.showModal();
        }
        break;
      default:
        break;
    }
  });

  // Prevent focused non-form buttons from synthesizing click on Space keyup.
  window.addEventListener('keyup', (evt) => {
    if (evt.key !== ' ' && evt.key !== 'Spacebar' && evt.code !== 'Space') return;
    const keyEvent = core.describeKeyEvent(evt, {
      playerContainer: container,
      dialogOpen: Boolean(shortcutsDialog && shortcutsDialog.open),
    });
    const action = controller.resolveKey(keyEvent);
    if (action.preventDefault) {
      evt.preventDefault();
    }
  });
}

async function bootPlayer() {
  const coreSearch = new URL(import.meta.url).search;
  const core =
    (typeof window !== 'undefined' && window.VodPlayerCore) ||
    (await import(`./player_core.js${coreSearch}`)).VodPlayerCore;
  initPlayer(core);
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => {
      bootPlayer().catch(() => {});
    });
  } else {
    bootPlayer().catch(() => {});
  }
}
