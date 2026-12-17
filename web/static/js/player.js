// Orchestrator for the BAJ VODS video player.
// Wires VodPlayerCore, HLS playback, timeline/sprites/viewer chart, storage,
// segment focus mode, controls/shortcuts/mobile tabs, and video lifecycle events.

import { VodPlayerCore, formatDeepLinkTime, formatTime } from './player_core.js';
import { parseWebVTT } from './player_vtt.js';
import {
  clearResumePosition,
  loadAudioPrefs,
  loadPlaybackSpeed,
  loadResumePosition,
  loadSegmentAutoplay,
  saveAudioPrefs,
  savePlaybackSpeed,
  saveResumePosition,
} from './player_storage.js';
import { createTimelineController } from './player_timeline.js';
import { createHlsController } from './player_hls.js';
import { buildLinkExternalURL, createSegmentsController } from './player_segments.js';
import { createControlsController } from './player_controls.js';
import { createStatsController } from './player_stats.js';

export { buildLinkExternalURL, formatDeepLinkTime, formatTime };

function readConfig() {
  const el = document.getElementById('vod-config');
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

function initPlayer(core) {
  const cfg = readConfig();
  const shell = document.getElementById('vod-app');
  const video = document.getElementById('vod-video');
  const container = document.getElementById('player-container');
  if (!cfg || !video || !container || !core) return;

  const statusOverlay = document.getElementById('player-status-overlay');
  const playBtn = document.getElementById('btn-play');
  const muteBtn = document.getElementById('btn-mute');
  const timeCurrentEl = document.getElementById('time-current');
  const timeTotalEl = document.getElementById('time-total');
  const liveEdgeBtn = document.getElementById('btn-live-edge');
  const scrubContainer = document.getElementById('scrub-container');

  let chapters = Array.isArray(cfg.chapters) ? cfg.chapters : [];
  const mutedSegments = Array.isArray(cfg.mutedSegments) ? cfg.mutedSegments : [];
  const initialLinks = Array.isArray(cfg.links) ? cfg.links : [];
  const initialLinkId = cfg.activeLinkId || new URLSearchParams(window.location.search).get('link') || '';
  const deepLinkSec = core.parseDeepLinkSeconds(window.location.search);
  const initialDurationSec = Math.max(0, (cfg.durationMs || 0) / 1000);

  const audioPrefs = loadAudioPrefs();
  const savedSpeed = loadPlaybackSpeed();
  const savedSegmentAutoplay = loadSegmentAutoplay();
  const resumePosSec = cfg.isLive ? null : loadResumePosition(cfg.archiveId, initialDurationSec);

  const controller = core.createPlayerController({
    isLive: Boolean(cfg.isLive),
    durationSec: initialDurationSec,
    links: initialLinks,
    initialLinkId,
    deepLinkSec,
    resumePosSec,
    savedVolume: audioPrefs.volume,
    savedMuted: audioPrefs.muted,
    savedSpeed,
    segmentAutoplay: savedSegmentAutoplay,
  });

  let vttCues = [];
  let idleTimer = null;
  let statusTimer = null;
  let lastSavedPosAt = 0;
  let segments = null;
  let controls = null;
  let hlsCtrl = null;
  let statsCtrl = null;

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
    container.classList.toggle('is-controls-idle', !core.isControlsVisible(controller.getState()));
  }

  const timeline = createTimelineController({
    core,
    controller,
    getDurationSec,
    getChapters: () => chapters,
    getMutedSegments: () => mutedSegments,
    getVttCues: () => vttCues,
    dispatchAction: (act) => dispatchAction(act),
    exitSegmentFocusUI: () => segments?.exitSegmentFocusUI(),
    playVideo: () => video.play().catch(() => {}),
    elements: {
      scrubContainer,
      scrubTooltip: document.getElementById('scrub-tooltip'),
      scrubSprite: document.getElementById('scrub-sprite'),
      scrubTooltipTime: document.getElementById('scrub-tooltip-time'),
      scrubTooltipChapter: document.getElementById('scrub-tooltip-chapter'),
      scrubChaptersEl: document.getElementById('scrub-chapters'),
      scrubMutedEl: document.getElementById('scrub-muted'),
      chapterPill: document.getElementById('current-chapter-pill'),
    },
  });

  function syncProgressUI(emitTimeUpdate = true, overrideSec = null) {
    const dur = getDurationSec();
    const state = controller.getState();
    const rawCur = Number.isFinite(overrideSec)
      ? overrideSec
      : core.isScrubbingState(state)
        ? state.currentTimeSec
        : video.currentTime || 0;
    const cur = Math.max(0, rawCur);

    const zoomed = core.isZoomedState(state);
    const total = zoomed ? Math.max(0.1, state.zoomEndSec - state.zoomStartSec) : dur;
    const relCur = zoomed ? Math.max(0, Math.min(total, cur - state.zoomStartSec)) : cur;
    const forceHours = total >= 3600;

    if (timeCurrentEl) timeCurrentEl.textContent = formatTime(relCur, forceHours);
    if (timeTotalEl && (zoomed || dur > 0)) timeTotalEl.textContent = formatTime(total, forceHours);

    if (scrubContainer && (zoomed || dur > 0)) {
      const pct = Math.max(0, Math.min(100, (relCur / total) * 100));
      scrubContainer.style.setProperty('--played-pct', `${pct}%`);
      scrubContainer.setAttribute('aria-valuemax', String(Math.floor(total)));
      scrubContainer.setAttribute('aria-valuenow', String(Math.floor(relCur)));
      scrubContainer.setAttribute('aria-valuetext', formatTime(relCur, forceHours));

      if (video.buffered && video.buffered.length > 0) {
        let bufEnd = video.buffered.end(video.buffered.length - 1);
        if (zoomed) {
          let activeBufEnd = 0;
          for (let i = 0; i < video.buffered.length; i += 1) {
            if (video.buffered.start(i) <= cur + 1 && video.buffered.end(i) > activeBufEnd) {
              activeBufEnd = video.buffered.end(i);
            }
          }
          if (activeBufEnd > 0) bufEnd = activeBufEnd;
        }
        const bufRel = zoomed ? bufEnd - state.zoomStartSec : bufEnd;
        const bufPct = Math.max(0, Math.min(100, (bufRel / total) * 100));
        scrubContainer.style.setProperty('--buffered-pct', `${bufPct}%`);
      }
    }

    if (liveEdgeBtn && dur > 0) {
      liveEdgeBtn.classList.toggle('is-at-live', state.atLiveEdge);
    }

    segments?.syncNextReadyState(state);
    timeline.updateChapterHighlight(cur * 1000);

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
      () => dispatchAction({ type: 'AUTOPLAY_RESOLVED' }),
      (err) =>
        dispatchAction({
          type: 'AUTOPLAY_REJECTED',
          errorName: isRetryMuted ? 'RetryFailed' : (err && err.name) || 'Error',
        }),
    );
  }

  function executeEffects(effects) {
    for (const eff of effects) {
      switch (eff.type) {
        case 'seek_video':
          video.currentTime = eff.seconds;
          syncProgressUI(true, eff.seconds);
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
          controls?.syncVolumeUI();
          break;
        case 'persist_audio':
          saveAudioPrefs(eff.volume, eff.muted, eff.persistMuted);
          break;
        case 'apply_speed':
          video.playbackRate = eff.rate;
          controls?.syncSpeedUI(eff.rate);
          savePlaybackSpeed(eff.rate);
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
    const prevLinkId = controller.getState().activeLink?.id || '';
    const result = controller.dispatch(action);
    executeEffects(result.effects);
    const nextLinkId = controller.getState().activeLink?.id || '';
    if (prevLinkId !== nextLinkId) {
      segments?.syncSegmentModeUI();
      syncProgressUI(false);
    }
    syncControlsVisibilityUI();
    return result;
  }

  segments = createSegmentsController({
    core,
    controller,
    video,
    container,
    timeline,
    dispatchAction,
    syncProgressUI,
    showStatus,
    onChaptersUpdated: (parsedCh) => {
      chapters = parsedCh;
      timeline.renderTimelineOverlays();
      timeline.updateChapterHighlight((video.currentTime || 0) * 1000, true);
    },
    reloadOfflineManifest: () => hlsCtrl?.reloadOfflineManifest(),
    elements: {
      scrubContainer,
      segmentFocusBar: document.getElementById('segment-focus-bar'),
      segmentFocusTitle: document.getElementById('segment-focus-title'),
      segmentFocusMeta: document.getElementById('segment-focus-meta'),
      segmentPrevBtn: document.getElementById('btn-segment-prev'),
      segmentNextBtn: document.getElementById('btn-segment-next'),
      segmentAutoplayInput: document.getElementById('segment-autoplay-next'),
      segmentExternalBtn: document.getElementById('btn-segment-external'),
      exitSegmentFocusBtn: document.getElementById('btn-exit-segment-focus'),
      vodLinksPanel: document.getElementById('vod-links-panel'),
      watchDetails: document.querySelector('.watch-details'),
      liveEdgeBtn,
      btnToggleClip: document.getElementById('btn-toggle-clip'),
      btnSetStart: document.getElementById('btn-set-start'),
      btnSetEnd: document.getElementById('btn-set-end'),
    },
  });

  statsCtrl = createStatsController({
    core,
    video,
    cfg,
    getHlsStats: () => hlsCtrl?.getStats() ?? null,
    elements: {
      overlay: document.getElementById('player-stats-overlay'),
      toggleBtn: document.getElementById('btn-stats'),
      closeBtn: document.getElementById('btn-close-stats'),
      resolutionEl: document.getElementById('stats-resolution'),
      viewportEl: document.getElementById('stats-viewport'),
      codecsEl: document.getElementById('stats-codecs'),
      droppedEl: document.getElementById('stats-dropped'),
      bufferEl: document.getElementById('stats-buffer'),
      bandwidthEl: document.getElementById('stats-bandwidth'),
      speedEl: document.getElementById('stats-speed'),
      streamEl: document.getElementById('stats-stream'),
      archiveEl: document.getElementById('stats-archive'),
    },
  });

  controls = createControlsController({
    core,
    controller,
    video,
    container,
    shell,
    getDurationSec,
    getLiveSyncPosition: () => hlsCtrl?.getLiveSyncPosition() ?? null,
    getFrameRate: () => hlsCtrl?.getStats()?.fps || core.DEFAULT_FRAME_RATE,
    dispatch,
    dispatchAction,
    showStatus,
    exitSegmentFocusUI: () => segments.exitSegmentFocusUI(),
    toggleStats: () => statsCtrl.toggle(),
    elements: {
      centerPlayBtn: document.getElementById('player-center-play'),
      playBtn,
      iconPlay: playBtn?.querySelector('.icon-play'),
      iconPause: playBtn?.querySelector('.icon-pause'),
      back10Btn: document.getElementById('btn-back-10'),
      fwd10Btn: document.getElementById('btn-fwd-10'),
      muteBtn,
      iconVolOn: muteBtn?.querySelector('.icon-vol-on'),
      iconVolOff: muteBtn?.querySelector('.icon-vol-off'),
      volumeSlider: document.getElementById('volume-slider'),
      speedBtn: document.getElementById('btn-speed'),
      speedMenu: document.getElementById('speed-menu'),
      statsBtn: document.getElementById('btn-stats'),
      pipBtn: document.getElementById('btn-pip'),
      theaterBtn: document.getElementById('btn-theater'),
      fullscreenBtn: document.getElementById('btn-fullscreen'),
      shareBtn: document.getElementById('btn-share-ts'),
      liveEdgeBtn,
      shortcutsBtn: document.getElementById('btn-shortcuts'),
      shortcutsDialog: document.getElementById('shortcuts-dialog'),
    },
  });

  if (core.isZoomedState(controller.getState())) {
    segments.syncSegmentModeUI();
  }

  const initialTarget = core.computeInitialSeekTarget(controller.getState());
  hlsCtrl = createHlsController({
    video,
    cfg,
    controller,
    initialStartPosition: initialTarget.startPosition,
    dispatchAction,
    onDurationUpdated: (totalDur) => {
      timeline.renderTimelineOverlays();
      dispatch('vod:durationchange', { durationMs: Math.floor(totalDur * 1000) });
    },
  });

  if (cfg.thumbsVttUrl) {
    fetch(cfg.thumbsVttUrl)
      .then((res) => (res.ok ? res.text() : ''))
      .then((text) => {
        if (text) vttCues = parseWebVTT(text, cfg.thumbsVttUrl);
      })
      .catch(() => {});
  }

  timeline.renderTimelineOverlays();
  syncProgressUI(false);

  // Video lifecycle events.
  video.addEventListener('play', () => {
    controls.syncPlayState();
    dispatchAction({ type: 'VIDEO_PLAY', currentTimeSec: video.currentTime || 0 });
  });
  video.addEventListener('pause', () => {
    controls.syncPlayState();
    dispatchAction({ type: 'VIDEO_PAUSE' });
    if (!controller.getState().isLive) {
      saveResumePosition(cfg.archiveId, video.currentTime, getDurationSec());
    }
  });
  video.addEventListener('ended', () => {
    controls.syncPlayState();
    dispatchAction({ type: 'VIDEO_ENDED' });
    clearResumePosition(cfg.archiveId);
  });
  video.addEventListener('timeupdate', () => {
    const curSec = video.currentTime || 0;
    dispatchAction({
      type: 'TIME_UPDATE',
      currentTimeSec: curSec,
      paused: video.paused,
      liveSyncPosition: hlsCtrl.getLiveSyncPosition(),
    });
    syncProgressUI(true);

    if (!controller.getState().isLive && !video.paused) {
      const now = Date.now();
      if (now - lastSavedPosAt >= 5000) {
        lastSavedPosAt = now;
        saveResumePosition(cfg.archiveId, curSec, getDurationSec());
      }
    }
  });
  video.addEventListener('progress', () => syncProgressUI(false));
  video.addEventListener('durationchange', () => {
    const dur = getDurationSec();
    if (dur > 0) {
      dispatchAction({ type: 'UPDATE_DURATION', durationSec: dur });
      timeline.renderTimelineOverlays();
      syncProgressUI(false);
      dispatch('vod:durationchange', { durationMs: Math.floor(dur * 1000) });
    }
  });
  video.addEventListener('seeked', () => {
    dispatchAction({ type: 'VIDEO_SEEKED', currentTimeSec: video.currentTime || 0 });
    syncProgressUI(false);
  });
  video.addEventListener('volumechange', () => {
    dispatchAction({ type: 'VIDEO_VOLUMECHANGE', volume: video.volume, muted: video.muted });
    controls.syncVolumeUI();
  });

  // External seek requests (from chat.js or cutter.js).
  window.addEventListener('vod:seekto', (evt) => {
    const timeMs = evt.detail?.timeMs;
    if (Number.isFinite(timeMs)) {
      dispatchAction({ type: 'REQUEST_SEEK', seconds: timeMs / 1000 });
    }
  });

  // Persist resume position, tear down cleanly on pagehide, and restore HLS on bfcache pageshow.
  let bfcacheSnapshot = null;

  window.addEventListener('pagehide', (evt) => {
    const state = controller.getState();
    const curSec = Number.isFinite(video.currentTime) && video.currentTime > 0
      ? video.currentTime
      : state.currentTimeSec;
    if (!state.isLive) {
      saveResumePosition(cfg.archiveId, curSec, getDurationSec());
    }
    bfcacheSnapshot = evt.persisted
      ? {
          timeSec: state.isLive && state.atLiveEdge ? -1 : curSec,
          autoPlay: !video.paused && !video.ended,
          statsWasOpen: Boolean(statsCtrl?.isOpen()),
        }
      : null;
    video.pause();
    statsCtrl?.destroy();
    hlsCtrl.destroy();
  });

  window.addEventListener('pageshow', (evt) => {
    if (!evt.persisted || !bfcacheSnapshot) return;
    const snap = bfcacheSnapshot;
    bfcacheSnapshot = null;
    hlsCtrl.restore(snap.timeSec, { autoPlay: snap.autoPlay });
    if (snap.statsWasOpen) {
      statsCtrl?.setOpen(true);
    }
  });
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => initPlayer(VodPlayerCore));
  } else {
    initPlayer(VodPlayerCore);
  }
}
