// Player control bar interactions, volume/speed/PiP/Theater/Fullscreen helpers,
// mobile watch panel tabs, touch tap-to-reveal, shortcuts dialog, and keyboard routing.

import { formatDeepLinkTime, formatTime } from './player_core.js';
import { loadTheaterMode, saveTheaterMode } from './player_storage.js';

export function blurOnPointerClick(evt, el) {
  if (evt && evt.detail > 0 && el && typeof el.blur === 'function') {
    el.blur();
  }
}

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
  toggleStats,
  elements,
}) {
  const {
    centerPlayBtn,
    playBtn,
    iconPlay,
    iconPause,
    back10Btn,
    fwd10Btn,
    muteBtn,
    iconVolOn,
    iconVolOff,
    volumeSlider,
    speedBtn,
    speedMenu,
    statsBtn,
    pipBtn,
    theaterBtn,
    fullscreenBtn,
    shareBtn,
    liveEdgeBtn,
    shortcutsBtn,
    shortcutsDialog,
  } = elements;

  const speedItems = speedMenu ? Array.from(speedMenu.querySelectorAll('[data-speed]')) : [];

  let lastPointerType = 'mouse';

  function isPlayerFullscreen() {
    return Boolean(document.fullscreenElement || document.webkitFullscreenElement || video.webkitDisplayingFullscreen);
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

  function syncSpeedUI(rate) {
    if (speedBtn) {
      speedBtn.textContent = `${rate}x`;
      speedBtn.classList.toggle('is-custom-speed', rate !== 1);
    }
    speedItems.forEach((item) => {
      const itemRate = Number(item.getAttribute('data-speed'));
      item.setAttribute('aria-checked', String(itemRate === rate));
    });
  }

  function isSpeedMenuOpen() {
    return Boolean(speedMenu && !speedMenu.hidden);
  }

  function setSpeedMenuOpen(open, { focusMenu = false, restoreTriggerFocus = false } = {}) {
    if (!speedMenu || !speedBtn) return;
    const next = Boolean(open);
    if (next === isSpeedMenuOpen()) return;
    speedMenu.hidden = !next;
    speedBtn.setAttribute('aria-expanded', String(next));
    dispatchAction({ type: next ? 'CONTROLS_MENU_OPEN' : 'CONTROLS_MENU_CLOSE' });
    if (next && focusMenu) {
      const checked = speedItems.find((item) => item.getAttribute('aria-checked') === 'true') || speedItems[0];
      checked?.focus({ preventScroll: true });
    } else if (!next && restoreTriggerFocus) {
      speedBtn.focus({ preventScroll: true });
    }
  }

  function togglePlay() {
    dispatchAction({
      type: 'REQUEST_TOGGLE_PLAY',
      paused: video.paused || video.ended,
      currentTimeSec: video.currentTime || 0,
    });
  }

  function toggleFullscreen() {
    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    } else if (document.webkitFullscreenElement && typeof document.webkitExitFullscreen === 'function') {
      document.webkitExitFullscreen();
    } else if (typeof container.requestFullscreen === 'function') {
      container.requestFullscreen().catch(() => {});
    } else if (typeof container.webkitRequestFullscreen === 'function') {
      container.webkitRequestFullscreen();
    } else if (typeof video.webkitEnterFullscreen === 'function') {
      video.webkitEnterFullscreen();
    }
  }

  function setTheaterMode(enabled, persist = true) {
    if (!shell) return;
    const active = Boolean(enabled);
    shell.classList.toggle('is-theater', active);
    document.body.classList.toggle('is-theater-mode', active);
    theaterBtn?.setAttribute('aria-pressed', String(active));
    if (theaterBtn) {
      const label = active ? 'Exit theater mode' : 'Theater mode';
      theaterBtn.setAttribute('aria-label', label);
      theaterBtn.setAttribute('title', `${label} (T)`);
    }
    if (persist) saveTheaterMode(active);
  }

  function togglePiP() {
    if (!document.pictureInPictureEnabled) return;
    if (document.pictureInPictureElement) {
      document.exitPictureInPicture().catch(() => {});
    } else if (typeof video.requestPictureInPicture === 'function') {
      video.requestPictureInPicture().catch(() => {});
    }
  }

  // Apply initial audio, speed, theater, and PiP availability.
  const initState = controller.getState();
  video.volume = initState.volume;
  video.muted = initState.muted;
  video.playbackRate = initState.playbackRate;
  syncSpeedUI(initState.playbackRate);
  syncVolumeUI();
  setTheaterMode(loadTheaterMode(), false);

  if (pipBtn && (!document.pictureInPictureEnabled || video.disablePictureInPicture)) {
    pipBtn.hidden = true;
  }

  // Track pointer type for touch tap-to-reveal controls.
  video.addEventListener('pointerdown', (evt) => {
    lastPointerType = evt.pointerType || 'mouse';
  });
  video.addEventListener('click', (evt) => {
    if (lastPointerType === 'touch' && !video.paused && !core.isControlsVisible(controller.getState())) {
      dispatchAction({ type: 'POINTER_ACTIVITY', pointerType: 'touch' });
      return;
    }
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
    if (evt.detail > 0 && document.activeElement === container) container.blur();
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
    window.addEventListener('pointerup', finishVolumePointer);
    window.addEventListener('pointercancel', finishVolumePointer);
    volumeSlider.addEventListener('input', () => {
      dispatchAction({ type: 'USER_SET_VOLUME', volume: Number(volumeSlider.value) });
    });
  }

  if (speedBtn && speedMenu) {
    speedBtn.addEventListener('click', (evt) => {
      const openedByKeyboard = evt.detail === 0;
      const opening = !isSpeedMenuOpen();
      setSpeedMenuOpen(opening, { focusMenu: opening && openedByKeyboard });
      blurOnPointerClick(evt, speedBtn);
    });

    speedBtn.addEventListener('keydown', (evt) => {
      if (evt.key === 'ArrowDown' || evt.key === 'ArrowUp') {
        evt.preventDefault();
        evt.stopPropagation();
        setSpeedMenuOpen(true, { focusMenu: true });
      }
    });

    speedItems.forEach((item, idx) => {
      item.addEventListener('click', (evt) => {
        const val = Number(item.getAttribute('data-speed'));
        if (Number.isFinite(val) && val > 0) {
          dispatchAction({ type: 'SET_SPEED', rate: val });
        }
        const fromPointer = evt.detail > 0;
        setSpeedMenuOpen(false, { restoreTriggerFocus: !fromPointer });
        blurOnPointerClick(evt, item);
      });

      item.addEventListener('keydown', (evt) => {
        if (evt.key === 'ArrowDown' || evt.key === 'ArrowUp' || evt.key === 'Home' || evt.key === 'End') {
          evt.preventDefault();
          evt.stopPropagation();
          let nextIdx = idx;
          if (evt.key === 'Home') nextIdx = 0;
          else if (evt.key === 'End') nextIdx = speedItems.length - 1;
          else nextIdx = (idx + (evt.key === 'ArrowUp' ? -1 : 1) + speedItems.length) % speedItems.length;
          speedItems[nextIdx]?.focus({ preventScroll: true });
        } else if (evt.key === 'Escape') {
          evt.preventDefault();
          evt.stopPropagation();
          setSpeedMenuOpen(false, { restoreTriggerFocus: true });
        } else if (evt.key === 'Tab') {
          setSpeedMenuOpen(false);
        }
      });
    });

    document.addEventListener('pointerdown', (evt) => {
      if (!isSpeedMenuOpen()) return;
      if (evt.target instanceof Node && (speedMenu.contains(evt.target) || speedBtn.contains(evt.target))) {
        return;
      }
      setSpeedMenuOpen(false);
    });

    document.addEventListener('keydown', (evt) => {
      if (evt.key === 'Escape' && isSpeedMenuOpen()) {
        evt.preventDefault();
        evt.stopPropagation();
        setSpeedMenuOpen(false, { restoreTriggerFocus: true });
      }
    });
  }

  statsBtn?.addEventListener('click', (evt) => {
    toggleStats?.();
    blurOnPointerClick(evt, statsBtn);
  });

  pipBtn?.addEventListener('click', (evt) => {
    togglePiP();
    blurOnPointerClick(evt, pipBtn);
  });
  theaterBtn?.addEventListener('click', (evt) => {
    setTheaterMode(!shell?.classList.contains('is-theater'));
    blurOnPointerClick(evt, theaterBtn);
  });
  fullscreenBtn?.addEventListener('click', (evt) => {
    toggleFullscreen();
    blurOnPointerClick(evt, fullscreenBtn);
  });
  liveEdgeBtn?.addEventListener('click', (evt) => {
    dispatchAction({ type: 'JUMP_TO_LIVE', liveSyncPosition: getLiveSyncPosition() });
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

  // Mobile watch panel tabs (<= 1080px).
  const mobileTabBtns = Array.from(document.querySelectorAll('.watch-mobile-tab[data-tab]'));
  mobileTabBtns.forEach((btn) => {
    btn.addEventListener('click', () => {
      const tab = btn.getAttribute('data-tab') || 'chat';
      if (shell) shell.setAttribute('data-mobile-tab', tab);
      mobileTabBtns.forEach((other) => {
        other.setAttribute('aria-selected', String(other === btn));
      });
    });
  });

  // Controls idle hide/show lifecycle.
  // Track pointer coordinates so synthetic zero-delta pointermove events
  // (e.g. toggling pointer-events/cursor under a stationary mouse) never wake hidden controls.
  let lastPointerX = null;
  let lastPointerY = null;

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
      case 'step_volume':
        dispatchAction({ type: 'STEP_VOLUME', delta: action.delta });
        break;
      case 'toggle_fullscreen':
        toggleFullscreen();
        break;
      case 'toggle_theater':
        setTheaterMode(!shell?.classList.contains('is-theater'));
        break;
      case 'toggle_chat':
        dispatch('vod:togglechat');
        break;
      case 'toggle_stats':
        toggleStats?.();
        break;
      case 'step_speed':
        dispatchAction({ type: 'STEP_SPEED', direction: action.direction });
        break;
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
    syncPlayState,
    syncVolumeUI,
    syncSpeedUI,
    togglePlay,
    toggleFullscreen,
    setTheaterMode,
    togglePiP,
  };
}
