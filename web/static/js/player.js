// Orchestrator for the BAJ VODS video player.
// Wires VodPlayerCore, HLS playback, timeline/sprites/viewer curve, storage,
// segment focus mode, controls/shortcuts/mobile tabs, MediaSession API, and lifecycle events.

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
  const liveEdgeLabel = document.getElementById('btn-live-edge-label');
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
  let lastMediaSessionMetaKey = '';
  let lastMediaSessionPosAt = 0;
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

  function syncMediaSessionMetadata() {
    if (!('mediaSession' in navigator) || typeof MediaMetadata !== 'function') return;
    const state = controller.getState();
    const active = state.activeLink;
    const title = active?.title || cfg.title || 'BAJ VODS';
    const artist = active?.channel_name || 'Forsen';
    const album = active ? cfg.title || 'BAJ VODS' : 'BAJ VODS';
    const artworkSrc = active?.thumbnail_key
      ? `${window.location.origin}/media/${active.thumbnail_key}`
      : cfg.posterUrl
        ? `${window.location.origin}${cfg.posterUrl}`
        : `${window.location.origin}/static/img/logo.png`;
    const key = `${title}|${artist}|${artworkSrc}`;
    if (key === lastMediaSessionMetaKey) return;
    lastMediaSessionMetaKey = key;
    try {
      navigator.mediaSession.metadata = new MediaMetadata({
        title,
        artist,
        album,
        artwork: [{ src: artworkSrc }],
      });
    } catch {
      // Ignore unsupported MediaMetadata environments
    }
  }

  function syncMediaSessionPosition(curSec, durSec) {
    if (!('mediaSession' in navigator) || typeof navigator.mediaSession.setPositionState !== 'function') return;
    const now = Date.now();
    if (now - lastMediaSessionPosAt < 1000) return;
    lastMediaSessionPosAt = now;
    if (!Number.isFinite(durSec) || durSec <= 0) return;
    try {
      navigator.mediaSession.setPositionState({
        duration: durSec,
        playbackRate: video.playbackRate || 1,
        position: Math.max(0, Math.min(durSec, curSec)),
      });
    } catch {
      // Ignore invalid position states during live edge transitions
    }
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
      scrubTooltipLink: document.getElementById('scrub-tooltip-link'),
      scrubTooltipMuted: document.getElementById('scrub-tooltip-muted'),
      scrubChaptersEl: document.getElementById('scrub-chapters'),
      scrubLinksEl: document.getElementById('scrub-links'),
      scrubSegmentBoundsEl: document.getElementById('scrub-segment-bounds'),
      scrubMutedEl: document.getElementById('scrub-muted'),
      scrubViewerCurveEl: document.getElementById('scrub-viewer-curve'),
      chapterPill: document.getElementById('current-chapter-pill'),
      quickJumpBtn: document.getElementById('btn-quick-jump'),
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
    const showRem = Boolean(controls?.isShowingRemainingTime());

    if (timeCurrentEl) {
      timeCurrentEl.textContent = showRem
        ? core.formatRemainingTime(relCur, total, forceHours)
        : formatTime(relCur, forceHours);
    }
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
      const atLive = !zoomed && state.atLiveEdge;
      liveEdgeBtn.classList.toggle('is-at-live', atLive);
      if (liveEdgeLabel) {
        liveEdgeLabel.textContent = atLive ? 'LIVE' : 'Go Live';
      }
    }

    segments?.syncNextReadyState(state);
    segments?.updateNowWatchingLink(cur * 1000);
    timeline.updateChapterHighlight(cur * 1000);
    syncMediaSessionPosition(cur, dur);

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
      syncMediaSessionMetadata();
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
    getChapters: () => chapters,
    dispatchAction,
    syncProgressUI,
    showStatus,
    onChaptersUpdated: (parsedCh) => {
      chapters = parsedCh;
      timeline.bindChaptersStrip();
      timeline.renderTimelineOverlays();
      timeline.updateChapterHighlight((video.currentTime || 0) * 1000, true);
    },
    reloadOfflineManifest: () => hlsCtrl?.reloadOfflineManifest(),
    elements: {
      scrubContainer,
      segmentFocusBar: document.getElementById('segment-focus-bar'),
      segmentFocusIndex: document.getElementById('segment-focus-index'),
      segmentFocusThumb: document.getElementById('segment-focus-thumb'),
      segmentFocusTitle: document.getElementById('segment-focus-title'),
      segmentFocusMeta: document.getElementById('segment-focus-meta'),
      segmentPrevBtn: document.getElementById('btn-segment-prev'),
      segmentNextBtn: document.getElementById('btn-segment-next'),
      segmentCutBtn: document.getElementById('btn-segment-cut'),
      segmentAutoplayInput: document.getElementById('segment-autoplay-next'),
      settingsAutoplayInput: document.getElementById('settings-segment-autoplay'),
      segmentExternalBtn: document.getElementById('btn-segment-external'),
      exitSegmentFocusBtn: document.getElementById('btn-exit-segment-focus'),
      upnextOverlay: document.getElementById('segment-upnext-overlay'),
      upnextKicker: document.getElementById('segment-upnext-kicker'),
      upnextThumb: document.getElementById('segment-upnext-thumb'),
      upnextTitle: document.getElementById('segment-upnext-title'),
      upnextSub: document.getElementById('segment-upnext-sub'),
      upnextPlayBtn: document.getElementById('btn-upnext-play'),
      upnextReplayBtn: document.getElementById('btn-upnext-replay'),
      upnextFullVodBtn: document.getElementById('btn-upnext-fullvod'),
      upnextDismissBtn: document.getElementById('btn-upnext-dismiss'),
      quickJumpMenu: document.getElementById('quick-jump-menu'),
      quickJumpList: document.getElementById('quick-jump-list'),
      vodLinksPanel: document.getElementById('vod-links-panel'),
      watchDetails: document.querySelector('.watch-details'),
      liveEdgeBtn,
      btnToggleClip: document.getElementById('btn-toggle-clip'),
      btnSetStart: document.getElementById('btn-set-start'),
      btnSetEnd: document.getElementById('btn-set-end'),
      presetActiveLinkBtn: document.getElementById('btn-preset-active-link'),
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
    prevSegment: () => segments.prevSegment(),
    nextSegment: () => segments.nextSegment(),
    toggleStats: () => statsCtrl.toggle(),
    onViewerCurveChange: (enabled) => timeline.setViewerCurveEnabled(enabled),
    onTimeModeChange: () => syncProgressUI(false),
    elements: {
      centerPlayBtn: document.getElementById('player-center-play'),
      bufferingOverlay: document.getElementById('player-buffering-overlay'),
      actionBezel: document.getElementById('player-action-bezel'),
      bezelIcon: document.getElementById('player-bezel-icon'),
      bezelLabel: document.getElementById('player-bezel-label'),
      seekLeftRipple: document.getElementById('player-seek-left'),
      seekLeftLabel: document.getElementById('player-seek-left-label'),
      seekRightRipple: document.getElementById('player-seek-right'),
      seekRightLabel: document.getElementById('player-seek-right-label'),
      playBtn,
      iconPlay: playBtn?.querySelector('.icon-play'),
      iconPause: playBtn?.querySelector('.icon-pause'),
      muteBtn,
      iconVolOn: muteBtn?.querySelector('.icon-vol-on'),
      iconVolOff: muteBtn?.querySelector('.icon-vol-off'),
      volumeControl: container.querySelector('.volume-control'),
      volumeSlider: document.getElementById('volume-slider'),
      volumePct: document.getElementById('volume-pct'),
      timeToggleBtn: document.getElementById('btn-time-toggle'),
      settingsBtn: document.getElementById('btn-settings'),
      settingsMenu: document.getElementById('player-settings-menu'),
      settingsSpeedBadge: document.getElementById('settings-speed-badge'),
      settingsSpeedCurrent: document.getElementById('settings-speed-current'),
      viewerCurveInput: document.getElementById('settings-viewer-curve'),
      quickJumpBtn: document.getElementById('btn-quick-jump'),
      quickJumpMenu: document.getElementById('quick-jump-menu'),
      statsBtn: document.getElementById('btn-stats'),
      pipBtn: document.getElementById('btn-pip'),
      fullscreenBtn: document.getElementById('btn-fullscreen'),
      shareBtn: document.getElementById('btn-share-ts'),
      liveEdgeBtn,
      shortcutsDialog: document.getElementById('shortcuts-dialog'),
    },
  });

  // Wire hardware MediaSession controls (OS media keys / headphones / Now Playing).
  if ('mediaSession' in navigator) {
    const safeHandler = (action, fn) => {
      try {
        navigator.mediaSession.setActionHandler(action, fn);
      } catch {
        // Unsupported action in this browser
      }
    };
    safeHandler('play', () => controls.togglePlay(false));
    safeHandler('pause', () => video.pause());
    safeHandler('seekbackward', (d) =>
      dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: -(d?.seekOffset || 10) }),
    );
    safeHandler('seekforward', (d) =>
      dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: d?.seekOffset || 10 }),
    );
    safeHandler('seekto', (d) => {
      if (Number.isFinite(d?.seekTime)) {
        dispatchAction({ type: 'REQUEST_SEEK', seconds: d.seekTime });
      }
    });
    safeHandler('previoustrack', () => segments.prevSegment());
    safeHandler('nexttrack', () => segments.nextSegment());
  }

  if (core.isZoomedState(controller.getState())) {
    segments.syncSegmentModeUI();
  }
  syncMediaSessionMetadata();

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
    if ('mediaSession' in navigator) navigator.mediaSession.playbackState = 'playing';
    dispatchAction({ type: 'VIDEO_PLAY', currentTimeSec: video.currentTime || 0 });
  });
  video.addEventListener('pause', () => {
    controls.syncPlayState();
    if ('mediaSession' in navigator) navigator.mediaSession.playbackState = 'paused';
    dispatchAction({ type: 'VIDEO_PAUSE' });
    if (!controller.getState().isLive) {
      saveResumePosition(cfg.archiveId, video.currentTime, getDurationSec());
    }
  });
  video.addEventListener('ended', () => {
    controls.syncPlayState();
    if ('mediaSession' in navigator) navigator.mediaSession.playbackState = 'none';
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
