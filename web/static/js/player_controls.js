// Player control bar interactions, tactile bezels & seek ripples, buffering indicator,
// volume/speed/settings/quick-jump/share/PiP/Fullscreen helpers, mobile double-tap & tabs,
// and unified keyboard routing.

import { formatDeepLinkTime, formatTime } from './player_core.js';
import {
  loadShowRemainingTime,
  loadViewerCurvePref,
  saveShowRemainingTime,
  saveViewerCurvePref,
} from './player_storage.js';
import { VOD_EVENTS, dispatchVodEvent } from './vod_shared.js';

export function blurOnPointerClick(evt, el) {
  if (evt && evt.detail > 0 && el && typeof el.blur === 'function') {
    el.blur();
  }
}

const BEZEL_ICONS = Object.freeze({
  play: '<svg viewBox="0 0 24 24" width="26" height="26" fill="currentColor"><path d="M8 5v14l11-7z"/></svg>',
  pause: '<svg viewBox="0 0 24 24" width="26" height="26" fill="currentColor"><path d="M6 5h4v14H6zm8 0h4v14h-4z"/></svg>',
  mute: '<svg viewBox="0 0 24 24" width="26" height="26" fill="currentColor"><path d="M16.5 12c0-1.77-1.02-3.29-2.5-4.03v2.21l2.45 2.45c.03-.2.05-.41.05-.63zm2.5 0c0 .94-.2 1.82-.54 2.64l1.51 1.51C20.63 14.91 21 13.5 21 12c0-4.28-2.99-7.86-7-8.77v2.06c2.89.86 5 3.54 5 6.71zM4.27 3L3 4.27 7.73 9H3v6h4l5 5v-6.73l4.25 4.25c-.67.52-1.42.93-2.25 1.18v2.06c1.38-.31 2.63-.95 3.69-1.81L19.73 21 21 19.73l-9-9L4.27 3zM12 4L9.91 6.09 12 8.18V4z"/></svg>',
  volume: '<svg viewBox="0 0 24 24" width="26" height="26" fill="currentColor"><path d="M3 9v6h4l5 5V4L7 9H3zm13.5 3c0-1.77-1.02-3.29-2.5-4.03v8.05c1.48-.73 2.5-2.25 2.5-4.02zM14 3.23v2.06c2.89.86 5 3.54 5 6.71s-2.11 5.85-5 6.71v2.06c4.01-.91 7-4.49 7-8.77s-2.99-7.86-7-8.77z"/></svg>',
  speed: '<svg viewBox="0 0 24 24" width="24" height="24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 3"/></svg>',
});

export function createControlsController({
  core,
  controller,
  video,
  container,
  shell,
  getDurationSec,
  getLiveSyncPosition,
  getFrameRate,
  dispatch,
  dispatchAction,
  showStatus,
  exitSegmentFocusUI,
  prevSegment,
  nextSegment,
  toggleStats,
  onViewerCurveChange,
  onTimeModeChange,
  elements,
}) {
  const {
    centerPlayBtn,
    bufferingOverlay,
    actionBezel,
    bezelIcon,
    bezelLabel,
    seekLeftRipple,
    seekLeftLabel,
    seekRightRipple,
    seekRightLabel,
    playBtn,
    iconPlay,
    iconPause,
    muteBtn,
    iconVolOn,
    iconVolOff,
    volumeControl,
    volumeSlider,
    volumePct,
    timeToggleBtn,
    settingsBtn,
    settingsMenu,
    settingsSpeedBadge,
    settingsSpeedCurrent,
    viewerCurveInput,
    quickJumpBtn,
    quickJumpMenu,
    statsBtn,
    pipBtn,
    fullscreenBtn,
    shareBtn,
    liveEdgeBtn,
    shortcutsDialog,
  } = elements;

  const speedList = settingsMenu?.querySelector('.ctrl-speed-grid') || null;
  const speedItems = settingsMenu ? Array.from(settingsMenu.querySelectorAll('[data-speed]')) : [];

  const centerIconPlay = centerPlayBtn?.querySelector('.icon-play') || null;
  const centerIconPause = centerPlayBtn?.querySelector('.icon-pause') || null;
  const controlsBar = document.getElementById('player-controls');

  let lastPointerType = 'mouse';
  let showRemainingTime = loadShowRemainingTime();
  let bezelTimer = null;
  let seekRippleTimer = null;
  let seekRippleAccum = 0;
  let seekRippleDir = 0;
  let bufferingTimer = null;
  let clickTimer = null;
  let touchTapTimer = null;
  let lastTapAt = 0;
  let lastTapZone = '';
  let touchSeekActiveUntil = 0;
  let lockedOrientation = false;

  function isPlayerFullscreen() {
    return Boolean(document.fullscreenElement || document.webkitFullscreenElement || video.webkitDisplayingFullscreen);
  }

  function isShowingRemainingTime() {
    return showRemainingTime;
  }

  function showBezel(iconKey, label = '') {
    if (!actionBezel || !bezelIcon) return;
    bezelIcon.innerHTML = BEZEL_ICONS[iconKey] || '';
    if (bezelLabel) {
      bezelLabel.textContent = label;
      bezelLabel.hidden = !label;
    }
    actionBezel.hidden = false;
    actionBezel.classList.remove('is-animating');
    // Force reflow so rapid presses cleanly restart the fade animation.
    void actionBezel.offsetWidth;
    actionBezel.classList.add('is-animating');
    window.clearTimeout(bezelTimer);
    bezelTimer = window.setTimeout(() => {
      actionBezel.hidden = true;
      actionBezel.classList.remove('is-animating');
    }, 520);
  }

  function showSeekRipple(deltaSec) {
    const dir = deltaSec < 0 ? -1 : 1;
    if (seekRippleDir !== dir) {
      seekRippleAccum = 0;
      seekRippleDir = dir;
    }
    seekRippleAccum += Math.round(Math.abs(deltaSec));
    const el = dir < 0 ? seekLeftRipple : seekRightRipple;
    const other = dir < 0 ? seekRightRipple : seekLeftRipple;
    const labelEl = dir < 0 ? seekLeftLabel : seekRightLabel;
    if (other) other.hidden = true;
    if (!el || !labelEl) return;
    labelEl.textContent = `${dir < 0 ? '-' : '+'}${seekRippleAccum}s`;
    el.hidden = false;
    el.classList.remove('is-animating');
    void el.offsetWidth;
    el.classList.add('is-animating');
    window.clearTimeout(seekRippleTimer);
    seekRippleTimer = window.setTimeout(() => {
      el.hidden = true;
      el.classList.remove('is-animating');
      seekRippleAccum = 0;
      seekRippleDir = 0;
    }, 600);
  }

  function setBuffering(active) {
    if (!bufferingOverlay) return;
    window.clearTimeout(bufferingTimer);
    if (active) {
      bufferingTimer = window.setTimeout(() => {
        bufferingOverlay.hidden = false;
      }, 180);
    } else {
      bufferingOverlay.hidden = true;
    }
  }

  function syncPlayState() {
    const playing = !video.paused && !video.ended;
    container.classList.toggle('is-playing', playing);
    container.classList.toggle('is-ended', Boolean(video.ended));
    if (playing) {
      container.classList.remove('is-before-start');
    }
    if (iconPlay && iconPause && playBtn) {
      iconPlay.toggleAttribute('hidden', playing);
      iconPause.toggleAttribute('hidden', !playing);
      playBtn.setAttribute('aria-label', playing ? 'Pause' : 'Play');
    }
    if (centerIconPlay && centerIconPause && centerPlayBtn) {
      centerIconPlay.toggleAttribute('hidden', playing);
      centerIconPause.toggleAttribute('hidden', !playing);
      centerPlayBtn.setAttribute('aria-label', playing ? 'Pause video' : 'Play video');
    }
  }

  function syncVolumeUI() {
    const muted = video.muted || video.volume === 0;
    const pct = muted ? 0 : Math.round(video.volume * 100);
    if (iconVolOn && iconVolOff && muteBtn) {
      iconVolOn.toggleAttribute('hidden', muted);
      iconVolOff.toggleAttribute('hidden', !muted);
      muteBtn.setAttribute('aria-label', muted ? 'Unmute' : 'Mute');
    }
    if (volumeSlider) {
      volumeSlider.value = muted ? '0' : String(video.volume);
      volumeSlider.style.setProperty('--vol-pct', `${pct}%`);
    }
    if (volumePct) {
      volumePct.textContent = `${pct}%`;
    }
  }

  function syncSpeedUI(rate) {
    if (settingsSpeedBadge) {
      settingsSpeedBadge.textContent = `${rate}x`;
      settingsSpeedBadge.hidden = rate === 1;
    }
    if (settingsSpeedCurrent) {
      settingsSpeedCurrent.textContent = `${rate}x`;
    }
    settingsBtn?.classList.toggle('is-custom-speed', rate !== 1);
    speedItems.forEach((item) => {
      const itemRate = Number(item.getAttribute('data-speed'));
      item.setAttribute('aria-checked', String(itemRate === rate));
    });
  }

  function togglePlay(withBezel = false) {
    const willPlay = video.paused || video.ended;
    if (withBezel) {
      showBezel(willPlay ? 'play' : 'pause');
    }
    dispatchAction({
      type: 'REQUEST_TOGGLE_PLAY',
      paused: willPlay,
      currentTimeSec: video.currentTime || 0,
    });
  }

  function unlockOrientationIfNeeded() {
    if (!lockedOrientation) return;
    lockedOrientation = false;
    try {
      screen.orientation?.unlock?.();
    } catch {
      // Ignore unsupported orientation unlock
    }
  }

  function lockLandscapeOnTouch() {
    const isCoarse =
      lastPointerType === 'touch' ||
      (typeof window.matchMedia === 'function' && window.matchMedia('(pointer: coarse)').matches);
    if (!isCoarse || !screen.orientation || typeof screen.orientation.lock !== 'function') return;
    screen.orientation
      .lock('landscape')
      .then(() => {
        lockedOrientation = true;
      })
      .catch(() => {});
  }

  function toggleFullscreen() {
    if (document.fullscreenElement) {
      unlockOrientationIfNeeded();
      document.exitFullscreen().catch(() => {});
    } else if (document.webkitFullscreenElement && typeof document.webkitExitFullscreen === 'function') {
      unlockOrientationIfNeeded();
      document.webkitExitFullscreen();
    } else if (typeof container.requestFullscreen === 'function') {
      container
        .requestFullscreen()
        .then(() => {
          lockLandscapeOnTouch();
        })
        .catch(() => {});
    } else if (typeof container.webkitRequestFullscreen === 'function') {
      container.webkitRequestFullscreen();
      lockLandscapeOnTouch();
    } else if (typeof video.webkitEnterFullscreen === 'function') {
      video.webkitEnterFullscreen();
    }
  }

  const onFullscreenChange = () => {
    if (!isPlayerFullscreen()) {
      unlockOrientationIfNeeded();
    }
  };
  document.addEventListener('fullscreenchange', onFullscreenChange);
  document.addEventListener('webkitfullscreenchange', onFullscreenChange);

  function togglePiP() {
    if (!document.pictureInPictureEnabled) return;
    if (document.pictureInPictureElement) {
      document.exitPictureInPicture().catch(() => {});
    } else if (typeof video.requestPictureInPicture === 'function') {
      video.requestPictureInPicture().catch(() => {});
    }
  }

  async function copyShareURL(mode = 'auto') {
    const state = controller.getState();
    const url = new URL(window.location.href);
    let label = '';

    if (mode === 'vod') {
      url.searchParams.delete('link');
      url.searchParams.delete('t');
      label = 'Copied VOD link';
    } else if ((mode === 'segment' || mode === 'auto') && core.isZoomedState(state) && state.activeLink) {
      url.searchParams.set('link', state.activeLink.id);
      url.searchParams.delete('t');
      label = 'Copied active link URL';
    } else {
      url.searchParams.delete('link');
      url.searchParams.set('t', formatDeepLinkTime(video.currentTime));
      label = `Copied link at ${formatTime(video.currentTime, getDurationSec() >= 3600)}`;
    }

    try {
      await navigator.clipboard.writeText(url.toString());
      showStatus(label);
    } catch {
      window.history.replaceState(null, '', url.toString());
      showStatus('Updated URL in address bar');
    }
  }

  // Apply initial audio, speed, viewer curve, and PiP availability.
  const initState = controller.getState();
  video.volume = initState.volume;
  video.muted = initState.muted;
  video.playbackRate = initState.playbackRate;
  syncSpeedUI(initState.playbackRate);
  syncVolumeUI();

  const initialViewerCurve = loadViewerCurvePref();
  if (viewerCurveInput) {
    viewerCurveInput.checked = initialViewerCurve;
    viewerCurveInput.addEventListener('change', () => {
      const enabled = Boolean(viewerCurveInput.checked);
      saveViewerCurvePref(enabled);
      onViewerCurveChange?.(enabled);
    });
  }
  onViewerCurveChange?.(initialViewerCurve);

  if (pipBtn && (!document.pictureInPictureEnabled || video.disablePictureInPicture)) {
    pipBtn.hidden = true;
  }

  // Buffering / loading spinner hooks.
  video.addEventListener('waiting', () => setBuffering(true));
  video.addEventListener('seeking', () => {
    if (video.readyState < 3) setBuffering(true);
  });
  video.addEventListener('playing', () => setBuffering(false));
  video.addEventListener('canplay', () => setBuffering(false));
  video.addEventListener('seeked', () => setBuffering(false));
  video.addEventListener('pause', () => setBuffering(false));
  video.addEventListener('error', () => setBuffering(false));

  // Track pointer type for touch tap-to-reveal & double-tap seek.
  video.addEventListener('pointerdown', (evt) => {
    lastPointerType = evt.pointerType || 'mouse';
  });

  video.addEventListener('click', (evt) => {
    if (lastPointerType === 'touch') {
      const rect = video.getBoundingClientRect();
      const relX = rect.width > 0 ? (evt.clientX - rect.left) / rect.width : 0.5;
      const zone = relX < 0.35 ? 'left' : relX > 0.65 ? 'right' : 'center';
      const now = Date.now();
      const isDoubleTap = zone !== 'center' && zone === lastTapZone && now - lastTapAt < 320;
      const isChainSeek = zone !== 'center' && zone === lastTapZone && now < touchSeekActiveUntil;

      if (isDoubleTap || isChainSeek) {
        window.clearTimeout(touchTapTimer);
        touchTapTimer = null;
        lastTapAt = now;
        lastTapZone = zone;
        touchSeekActiveUntil = now + 650;
        const delta = zone === 'left' ? -10 : 10;
        dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: delta });
        showSeekRipple(delta);
        return;
      }

      lastTapAt = now;
      lastTapZone = zone;
      window.clearTimeout(touchTapTimer);

      const handleSingleTouchTap = () => {
        touchTapTimer = null;
        if (video.paused || video.ended) {
          togglePlay(false);
          return;
        }
        dispatchAction({ type: 'TOUCH_TAP_TOGGLE_CONTROLS' });
      };

      // Brief debounce on left/right zones so double-tap seek doesn't flash controls first.
      if (zone !== 'center') {
        touchTapTimer = window.setTimeout(handleSingleTouchTap, 240);
      } else {
        handleSingleTouchTap();
      }
      return;
    }

    // Mouse: brief delay so dblclick-to-fullscreen doesn't flicker pause/play.
    if (evt.detail >= 2) {
      window.clearTimeout(clickTimer);
      clickTimer = null;
      return;
    }
    window.clearTimeout(clickTimer);
    clickTimer = window.setTimeout(() => {
      clickTimer = null;
      togglePlay(true);
      if (document.activeElement === container) {
        container.blur();
      }
    }, 180);
  });

  video.addEventListener('dblclick', (evt) => {
    if (lastPointerType === 'touch') return;
    window.clearTimeout(clickTimer);
    clickTimer = null;
    toggleFullscreen();
    if (evt.detail > 0 && document.activeElement === container) {
      container.blur();
    }
  });

  centerPlayBtn?.addEventListener('click', (evt) => {
    togglePlay(false);
    blurOnPointerClick(evt, centerPlayBtn);
    if (evt.detail > 0 && document.activeElement === container) container.blur();
  });
  playBtn?.addEventListener('click', (evt) => {
    togglePlay(false);
    blurOnPointerClick(evt, playBtn);
  });
  muteBtn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'USER_TOGGLE_MUTE' });
    blurOnPointerClick(evt, muteBtn);
  });
  timeToggleBtn?.addEventListener('click', (evt) => {
    showRemainingTime = !showRemainingTime;
    saveShowRemainingTime(showRemainingTime);
    onTimeModeChange?.();
    blurOnPointerClick(evt, timeToggleBtn);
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
    window.addEventListener('pointerup', finishVolumePointer);
    window.addEventListener('pointercancel', finishVolumePointer);
    volumeSlider.addEventListener('input', () => {
      dispatchAction({ type: 'USER_SET_VOLUME', volume: Number(volumeSlider.value) });
    });
  }

  volumeControl?.addEventListener(
    'wheel',
    (evt) => {
      evt.preventDefault();
      const delta = evt.deltaY < 0 ? 0.05 : -0.05;
      dispatchAction({ type: 'STEP_VOLUME', delta });
      const st = controller.getState();
      showBezel(st.muted || st.volume === 0 ? 'mute' : 'volume', `${Math.round(st.volume * 100)}%`);
    },
    { passive: false },
  );

  // Popover hold wiring so controls stay pinned while Settings or Quick-Jump is open.
  function bindControlMenu(triggerBtn, menuEl) {
    if (!triggerBtn || !menuEl) return;
    menuEl.addEventListener('toggle', (evt) => {
      const open = evt.newState === 'open';
      triggerBtn.setAttribute('aria-expanded', String(open));
      const anyOpen =
        Boolean(settingsMenu?.matches(':popover-open')) || Boolean(quickJumpMenu?.matches(':popover-open'));
      dispatchAction({ type: anyOpen ? 'CONTROLS_MENU_OPEN' : 'CONTROLS_MENU_CLOSE' });
    });
  }
  bindControlMenu(settingsBtn, settingsMenu);
  bindControlMenu(quickJumpBtn, quickJumpMenu);

  // Speed pills inside Settings popover.
  speedItems.forEach((item) => {
    item.addEventListener('click', (evt) => {
      const val = Number(item.getAttribute('data-speed'));
      if (Number.isFinite(val) && val > 0) {
        dispatchAction({ type: 'SET_SPEED', rate: val });
        showBezel('speed', `${val}x`);
      }
      if (evt.detail > 0) blurOnPointerClick(evt, item);
    });
  });

  if (speedList && !('focusGroup' in HTMLElement.prototype)) {
    speedList.setAttribute('role', 'menu');
    speedList.addEventListener('keydown', (evt) => {
      if (!['ArrowLeft', 'ArrowRight', 'ArrowDown', 'ArrowUp', 'Home', 'End'].includes(evt.key)) return;
      const current = speedItems.indexOf(document.activeElement);
      if (current < 0) return;
      const step = evt.key === 'ArrowLeft' || evt.key === 'ArrowUp' ? -1 : 1;
      const nextIdx =
        evt.key === 'Home'
          ? 0
          : evt.key === 'End'
            ? speedItems.length - 1
            : (current + step + speedItems.length) % speedItems.length;
      evt.preventDefault();
      evt.stopPropagation();
      speedItems[nextIdx]?.focus({ preventScroll: true });
    });
  }

  statsBtn?.addEventListener('click', (evt) => {
    toggleStats?.();
    if (settingsMenu?.matches(':popover-open')) settingsMenu.hidePopover();
    blurOnPointerClick(evt, statsBtn);
  });

  pipBtn?.addEventListener('click', (evt) => {
    togglePiP();
    blurOnPointerClick(evt, pipBtn);
  });
  fullscreenBtn?.addEventListener('click', (evt) => {
    toggleFullscreen();
    blurOnPointerClick(evt, fullscreenBtn);
  });
  liveEdgeBtn?.addEventListener('click', (evt) => {
    if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
    dispatchAction({ type: 'JUMP_TO_LIVE', liveSyncPosition: getLiveSyncPosition() });
    blurOnPointerClick(evt, liveEdgeBtn);
  });

  shareBtn?.addEventListener('click', (evt) => {
    copyShareURL('auto');
    if (settingsMenu?.matches(':popover-open')) settingsMenu.hidePopover();
    blurOnPointerClick(evt, shareBtn);
  });

  // Delegated Share popover items inside #vod-header-panel (survives HTMX SSE swaps).
  document.addEventListener('click', (evt) => {
    const item = evt.target instanceof Element ? evt.target.closest('[data-share-mode]') : null;
    if (!item) return;
    const mode = item.getAttribute('data-share-mode') || 'auto';
    copyShareURL(mode);
    const pop = item.closest('[popover]');
    if (pop && typeof pop.hidePopover === 'function') pop.hidePopover();
  });

  // Mobile watch panel tabs (<= 1080px).
  const mobileTabBtns = Array.from(document.querySelectorAll('.watch-mobile-tab[data-tab]'));
  mobileTabBtns.forEach((btn) => {
    btn.addEventListener('click', () => {
      const tab = btn.getAttribute('data-tab') || 'chat';
      if (shell) shell.setAttribute('data-mobile-tab', tab);
      mobileTabBtns.forEach((other) => {
        other.setAttribute('aria-selected', String(other === btn));
      });
      if (tab === 'cut') {
        dispatchVodEvent(VOD_EVENTS.OPENCLIP, { keepRange: true });
      }
    });
  });

  // Controls idle hide/show lifecycle.
  let lastPointerX = null;
  let lastPointerY = null;

  // Keep controls visible while interacting with toolbar buttons on touch devices.
  controlsBar?.addEventListener('pointerdown', (evt) => {
    if (evt.pointerType === 'touch') {
      dispatchAction({ type: 'POINTER_ACTIVITY', pointerType: 'touch' });
    }
  });

  container.addEventListener('pointerenter', (evt) => {
    if (evt.pointerType === 'touch') return;
    lastPointerX = evt.clientX;
    lastPointerY = evt.clientY;
    dispatchAction({ type: 'POINTER_ACTIVITY', pointerType: evt.pointerType });
  });
  container.addEventListener('pointermove', (evt) => {
    if (evt.pointerType === 'touch') return;
    if (evt.clientX === lastPointerX && evt.clientY === lastPointerY) return;
    lastPointerX = evt.clientX;
    lastPointerY = evt.clientY;
    dispatchAction({ type: 'POINTER_ACTIVITY', pointerType: evt.pointerType });
  });
  container.addEventListener('pointerleave', (evt) => {
    if (evt.pointerType === 'touch') return;
    lastPointerX = null;
    lastPointerY = null;
    dispatchAction({ type: 'POINTER_LEAVE' });
  });
  container.addEventListener('focusin', (evt) => {
    if (evt.target !== container) dispatchAction({ type: 'CONTROLS_FOCUS_IN' });
  });
  container.addEventListener('focusout', (evt) => {
    if (evt.relatedTarget instanceof Node && container.contains(evt.relatedTarget)) return;
    dispatchAction({ type: 'CONTROLS_FOCUS_OUT' });
  });

  // Unified keyboard router.
  window.addEventListener('keydown', (evt) => {
    const keyEvent = core.describeKeyEvent(evt, {
      playerContainer: container,
      dialogOpen: Boolean(shortcutsDialog && shortcutsDialog.open),
      isFullscreen: isPlayerFullscreen(),
    });
    const action = controller.resolveKey(keyEvent);
    if (action.preventDefault) evt.preventDefault();
    if (action.stopPropagation) evt.stopPropagation();

    if (action.blurContainer && document.activeElement === container) {
      container.blur();
    }

    switch (action.type) {
      case 'toggle_play':
        togglePlay(true);
        break;
      case 'seek_relative':
        dispatchAction({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: action.deltaSec });
        showSeekRipple(action.deltaSec);
        break;
      case 'seek_percent':
        dispatchAction({ type: 'REQUEST_PERCENT_SEEK', percent: action.percent });
        break;
      case 'seek_boundary':
        dispatchAction({ type: 'REQUEST_BOUNDARY_SEEK', boundary: action.boundary });
        break;
      case 'toggle_mute': {
        dispatchAction({ type: 'USER_TOGGLE_MUTE' });
        const st = controller.getState();
        showBezel(st.muted || st.volume === 0 ? 'mute' : 'volume', st.muted ? 'Muted' : `${Math.round(st.volume * 100)}%`);
        break;
      }
      case 'step_volume': {
        dispatchAction({ type: 'STEP_VOLUME', delta: action.delta });
        const st = controller.getState();
        showBezel(st.muted || st.volume === 0 ? 'mute' : 'volume', `${Math.round(st.volume * 100)}%`);
        break;
      }
      case 'toggle_fullscreen':
        toggleFullscreen();
        break;
      case 'toggle_chat':
        dispatch(VOD_EVENTS.TOGGLECHAT);
        break;
      case 'share_timestamp':
        copyShareURL('auto');
        break;
      case 'prev_segment':
        prevSegment?.();
        break;
      case 'next_segment':
        nextSegment?.();
        break;
      case 'toggle_stats':
        toggleStats?.();
        break;
      case 'step_speed': {
        dispatchAction({ type: 'STEP_SPEED', direction: action.direction });
        showBezel('speed', `${controller.getState().playbackRate}x`);
        break;
      }
      case 'step_frame':
        dispatchAction({
          type: 'REQUEST_FRAME_STEP',
          direction: action.direction,
          fps: typeof getFrameRate === 'function' ? getFrameRate() : core.DEFAULT_FRAME_RATE,
          currentTimeSec: video.currentTime || 0,
        });
        break;
      case 'clip_hotkey':
        if (core.isZoomedState(controller.getState())) exitSegmentFocusUI();
        dispatch(VOD_EVENTS.CLIPHOTKEY, {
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

  window.addEventListener('keyup', (evt) => {
    if (evt.key !== ' ' && evt.key !== 'Spacebar' && evt.code !== 'Space') return;
    const keyEvent = core.describeKeyEvent(evt, {
      playerContainer: container,
      dialogOpen: Boolean(shortcutsDialog && shortcutsDialog.open),
      isFullscreen: isPlayerFullscreen(),
    });
    if (controller.resolveKey(keyEvent).preventDefault) evt.preventDefault();
  });

  return {
    isPlayerFullscreen,
    isShowingRemainingTime,
    syncPlayState,
    syncVolumeUI,
    syncSpeedUI,
    togglePlay,
    toggleFullscreen,
    togglePiP,
    copyShareURL,
  };
}
