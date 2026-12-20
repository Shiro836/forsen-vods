import { describe, it } from 'node:test';
import assert from 'node:assert/strict';

import {
  CONTROLS_HOLD,
  CONTROLS_STATE,
  IDLE_HIDE_DELAY_MS,
  POINTER_STATE,
  SPEED_STEPS,
  VodPlayerCore,
  computeForwardBufferSec,
  computeInitialSeekTarget,
  computeZoomBounds,
  createPlayerController,
  createPlayerState,
  describeKeyEvent,
  findLinkAt,
  formatBitrate,
  formatDeepLinkTime,
  formatRemainingTime,
  formatTime,
  hasControlsFocus,
  hasControlsMenuOpen,
  isControlsVisible,
  isMutedAt,
  isScrubbingState,
  parseDeepLinkSeconds,
  reducePlayerState,
  resolveKeyAction,
  shouldBlurAfterPointerInteraction,
  shouldScrollPlayerIntoView,
  stepPlaybackSpeed,
} from './player_core.js';

const SAMPLE_LINKS = [
  { id: 'link-1', title: 'First Video', url: 'https://youtu.be/aaa', start_ms: 100000, end_ms: 160000, watched_ms: 60000, yt_duration_ms: 90000 },
  { id: 'link-2', title: 'Second Video', url: 'https://youtu.be/bbb', start_ms: 300000, end_ms: 390000, watched_ms: 90000, yt_duration_ms: 120000 },
  { id: 'link-3', title: 'Third Video', url: 'https://youtu.be/ccc', start_ms: 600000, end_ms: 650000, watched_ms: 50000, yt_duration_ms: 0 },
];

function makeKey(key, overrides = {}) {
  const { target = {}, ...rest } = overrides;
  return {
    key,
    code: key === ' ' ? 'Space' : '',
    shiftKey: false,
    ctrlKey: false,
    metaKey: false,
    altKey: false,
    repeat: false,
    isComposing: false,
    dialogOpen: false,
    ...rest,
    target: {
      tagName: 'BODY',
      id: '',
      type: '',
      role: '',
      isContentEditable: false,
      inPlayer: false,
      inForm: false,
      inDialog: false,
      ...target,
    },
  };
}

describe('VodPlayerCore exports & formatting helpers', () => {
  it('exposes identical namespace on ESM export and globalThis.VodPlayerCore', () => {
    assert.equal(globalThis.VodPlayerCore, VodPlayerCore);
    assert.equal(typeof VodPlayerCore.createPlayerController, 'function');
    assert.equal(typeof VodPlayerCore.resolveKeyAction, 'function');
  });

  it('formats timestamps and deep-link times accurately', () => {
    assert.equal(formatTime(0), '00:00');
    assert.equal(formatTime(65), '01:05');
    assert.equal(formatTime(65, true), '00:01:05');
    assert.equal(formatTime(3661), '01:01:01');
    assert.equal(formatDeepLinkTime(45), '45s');
    assert.equal(formatDeepLinkTime(125), '2m5s');
    assert.equal(formatDeepLinkTime(3661), '1h1m1s');
  });

  it('parses deep-link ?t= formats cleanly', () => {
    assert.equal(parseDeepLinkSeconds(''), null);
    assert.equal(parseDeepLinkSeconds('?t=90'), 90);
    assert.equal(parseDeepLinkSeconds('?t=1h2m3s'), 3723);
    assert.equal(parseDeepLinkSeconds('?t=12m30s'), 750);
    assert.equal(parseDeepLinkSeconds('?t=05:10'), 310);
    assert.equal(parseDeepLinkSeconds('?t=01:02:03'), 3723);
    assert.equal(parseDeepLinkSeconds('?t=invalid'), null);
  });

  it('steps playback speed within SPEED_STEPS bounds', () => {
    assert.deepEqual([...SPEED_STEPS], [0.25, 0.5, 0.75, 1, 1.25, 1.5, 1.75, 2]);
    assert.equal(stepPlaybackSpeed(1, 1), 1.25);
    assert.equal(stepPlaybackSpeed(1, -1), 0.75);
    assert.equal(stepPlaybackSpeed(0.25, -1), 0.25);
    assert.equal(stepPlaybackSpeed(2, 1), 2);
    assert.equal(stepPlaybackSpeed(1.1, 1), 1.25);
    assert.equal(stepPlaybackSpeed(1.1, -1), 1);
  });

  it('formats bitrates and computes forward buffer accurately for Stats for Nerds', () => {
    assert.equal(formatBitrate(0), '—');
    assert.equal(formatBitrate(NaN), '—');
    assert.equal(formatBitrate(512), '512 bps');
    assert.equal(formatBitrate(640_000), '640 kbps');
    assert.equal(formatBitrate(4_820_000), '4.82 Mbps');

    const ranges = [
      { start: 0, end: 10 },
      { start: 25, end: 58.4 },
    ];
    assert.equal(computeForwardBufferSec(ranges, 30), 28.4);
    assert.equal(computeForwardBufferSec(ranges, 15), 0);
    assert.equal(computeForwardBufferSec([], 0), 0);
  });
});

describe('Autoplay Lifecycle State Machine', () => {
  it('autoplays normal VOD on load (idle -> loading -> playing)', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    assert.equal(ctrl.getState().playbackState, 'idle');

    const initial = computeInitialSeekTarget(ctrl.getState());
    assert.deepEqual(initial, { startPosition: -1, targetSec: null, kind: 'start' });

    ctrl.dispatch({ type: 'LOAD_START' });
    assert.equal(ctrl.getState().playbackState, 'loading');

    const ready = ctrl.dispatch({ type: 'MEDIA_READY' });
    assert.equal(ready.effects.some((e) => e.type === 'seek_video'), false);
    assert.equal(ready.effects.some((e) => e.type === 'attempt_autoplay'), true);

    // MEDIA_READY is idempotent once applied.
    const readyAgain = ctrl.dispatch({ type: 'MEDIA_READY' });
    assert.equal(readyAgain.effects.length, 0);

    ctrl.dispatch({ type: 'AUTOPLAY_RESOLVED' });
    assert.equal(ctrl.getState().playbackState, 'playing');
    assert.equal(ctrl.getState().policyMuted, false);
  });

  it('autoplays with deep-link ?t= initial seek target', () => {
    const ctrl = createPlayerController({ durationSec: 3600, deepLinkSec: 420 });
    const initial = computeInitialSeekTarget(ctrl.getState());
    assert.deepEqual(initial, { startPosition: 420, targetSec: 420, kind: 'deeplink' });

    const ready = ctrl.dispatch({ type: 'MEDIA_READY' });
    assert.deepEqual(
      ready.effects.map((e) => e.type),
      ['seek_video', 'emit_seeked', 'attempt_autoplay'],
    );
    assert.equal(ready.effects[0].seconds, 420);
    assert.equal(ctrl.getState().currentTimeSec, 420);
  });

  it('autoplays with segment focus ?link= taking priority over ?t=', () => {
    const ctrl = createPlayerController({
      durationSec: 3600,
      links: SAMPLE_LINKS,
      initialLinkId: 'link-2',
      deepLinkSec: 50,
    });
    assert.equal(ctrl.getState().mode, 'segment');
    assert.equal(ctrl.getState().zoomStartSec, 295);
    assert.equal(ctrl.getState().zoomEndSec, 400);

    const initial = computeInitialSeekTarget(ctrl.getState());
    assert.deepEqual(initial, { startPosition: 295, targetSec: 295, kind: 'segment' });

    const ready = ctrl.dispatch({ type: 'MEDIA_READY' });
    assert.equal(ready.effects[0].type, 'seek_video');
    assert.equal(ready.effects[0].seconds, 295);
    assert.equal(ready.effects[2].type, 'attempt_autoplay');
  });

  it('autoplays live stream at live edge', () => {
    const ctrl = createPlayerController({ isLive: true, durationSec: 1200 });
    assert.equal(ctrl.getState().isLive, true);
    assert.equal(ctrl.getState().atLiveEdge, true);
    assert.deepEqual(computeInitialSeekTarget(ctrl.getState()), {
      startPosition: -1,
      targetSec: null,
      kind: 'live',
    });
  });

  it('handles NotAllowedError fallback WITHOUT overwriting saved mute preference (no timer race)', () => {
    const ctrl = createPlayerController({
      durationSec: 3600,
      savedVolume: 0.8,
      savedMuted: false,
    });

    ctrl.dispatch({ type: 'LOAD_START' });
    ctrl.dispatch({ type: 'MEDIA_READY' });

    const rej = ctrl.dispatch({ type: 'AUTOPLAY_REJECTED', errorName: 'NotAllowedError' });
    assert.equal(ctrl.getState().playbackState, 'playing_muted_fallback');
    assert.equal(ctrl.getState().muted, true);
    assert.equal(ctrl.getState().policyMuted, true);
    assert.equal(ctrl.getState().savedMuted, false);
    assert.equal(rej.effects.some((e) => e.type === 'apply_audio' && e.muted === true), true);
    assert.equal(rej.effects.some((e) => e.type === 'show_status' && e.message.includes('unmute')), true);
    assert.equal(rej.effects.some((e) => e.type === 'retry_autoplay_muted'), true);
    assert.equal(rej.effects.some((e) => e.type === 'persist_audio'), false);

    // Even if native volumechange fires much later (no 50ms timeout race!), savedMuted stays false.
    const volEvt = ctrl.dispatch({ type: 'VIDEO_VOLUMECHANGE', volume: 0.8, muted: true });
    assert.equal(ctrl.getState().policyMuted, true);
    assert.equal(ctrl.getState().savedMuted, false);
    assert.deepEqual(volEvt.effects, [
      { type: 'persist_audio', volume: 0.8, muted: false, persistMuted: false },
    ]);

    // Retry resolves -> stays in playing_muted_fallback.
    ctrl.dispatch({ type: 'AUTOPLAY_RESOLVED' });
    assert.equal(ctrl.getState().playbackState, 'playing_muted_fallback');

    // Pausing and resuming keeps policyMuted until explicit user unmute.
    ctrl.dispatch({ type: 'VIDEO_PAUSE' });
    assert.equal(ctrl.getState().playbackState, 'paused');
    assert.equal(ctrl.getState().policyMuted, true);
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    assert.equal(ctrl.getState().playbackState, 'playing_muted_fallback');

    // Explicit user unmute clears policyMuted and persists muted: false.
    const unmute = ctrl.dispatch({ type: 'USER_TOGGLE_MUTE' });
    assert.equal(ctrl.getState().policyMuted, false);
    assert.equal(ctrl.getState().muted, false);
    assert.equal(ctrl.getState().savedMuted, false);
    assert.equal(ctrl.getState().playbackState, 'playing');
    assert.deepEqual(unmute.effects, [
      { type: 'apply_audio', volume: 0.8, muted: false },
      { type: 'persist_audio', volume: 0.8, muted: false, persistMuted: true },
    ]);

    // Subsequent explicit mute persists muted: true.
    const muteAgain = ctrl.dispatch({ type: 'USER_TOGGLE_MUTE' });
    assert.equal(ctrl.getState().muted, true);
    assert.equal(ctrl.getState().savedMuted, true);
    assert.deepEqual(muteAgain.effects, [
      { type: 'apply_audio', volume: 0.8, muted: true },
      { type: 'persist_audio', volume: 0.8, muted: true, persistMuted: true },
    ]);
  });

  it('clears policyMuted when user adjusts volume slider or unmutes externally', () => {
    const ctrl = createPlayerController({ durationSec: 1000, savedVolume: 0, savedMuted: false });
    ctrl.dispatch({ type: 'AUTOPLAY_REJECTED', errorName: 'NotAllowedError' });
    assert.equal(ctrl.getState().policyMuted, true);

    // Unmuting when volume was 0 raises volume to 0.7 cleanly.
    const res = ctrl.dispatch({ type: 'USER_TOGGLE_MUTE' });
    assert.equal(ctrl.getState().volume, 0.7);
    assert.equal(ctrl.getState().muted, false);
    assert.equal(ctrl.getState().policyMuted, false);
    assert.equal(res.effects[1].persistMuted, true);

    // Volume slider change from fallback also clears policyMuted.
    const ctrl2 = createPlayerController({ durationSec: 1000, savedVolume: 0.5, savedMuted: false });
    ctrl2.dispatch({ type: 'AUTOPLAY_REJECTED', errorName: 'NotAllowedError' });
    const setVol = ctrl2.dispatch({ type: 'USER_SET_VOLUME', volume: 0.65 });
    assert.equal(ctrl2.getState().policyMuted, false);
    assert.equal(ctrl2.getState().muted, false);
    assert.equal(ctrl2.getState().playbackState, 'playing');
    assert.deepEqual(setVol.effects[1], {
      type: 'persist_audio',
      volume: 0.65,
      muted: false,
      persistMuted: true,
    });

    // External browser unmute (e.g. PiP) also clears policyMuted.
    const ctrl3 = createPlayerController({ durationSec: 1000, savedVolume: 0.5, savedMuted: false });
    ctrl3.dispatch({ type: 'AUTOPLAY_REJECTED', errorName: 'NotAllowedError' });
    const ext = ctrl3.dispatch({ type: 'VIDEO_VOLUMECHANGE', volume: 0.5, muted: false });
    assert.equal(ctrl3.getState().policyMuted, false);
    assert.equal(ctrl3.getState().playbackState, 'playing');
    assert.equal(ext.effects[0].persistMuted, true);
  });

  it('does not loop or force mute on non-NotAllowedError or already-muted autoplay rejections', () => {
    const ctrlMuted = createPlayerController({ durationSec: 1000, savedMuted: true });
    const rej1 = ctrlMuted.dispatch({ type: 'AUTOPLAY_REJECTED', errorName: 'NotAllowedError' });
    assert.equal(ctrlMuted.getState().playbackState, 'paused');
    assert.equal(ctrlMuted.getState().policyMuted, false);
    assert.equal(rej1.effects.some((e) => e.type === 'retry_autoplay_muted'), false);

    const ctrlAbort = createPlayerController({ durationSec: 1000, savedMuted: false });
    ctrlAbort.dispatch({ type: 'AUTOPLAY_REJECTED', errorName: 'AbortError' });
    assert.equal(ctrlAbort.getState().muted, false);
    assert.equal(ctrlAbort.getState().policyMuted, false);
    assert.equal(ctrlAbort.getState().playbackState, 'paused');
  });

  it('transitions to ended and fatal error states cleanly', () => {
    const ctrl = createPlayerController({ durationSec: 100 });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    ctrl.dispatch({ type: 'VIDEO_ENDED' });
    assert.equal(ctrl.getState().playbackState, 'ended');
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.equal(isControlsVisible(ctrl.getState()), true);

    const err = ctrl.dispatch({ type: 'VIDEO_ERROR', message: 'Decode failed', fatal: true });
    assert.equal(ctrl.getState().playbackState, 'error');
    assert.equal(err.effects[0].persist, true);
  });

  it('restores playback or paused video frame cleanly after bfcache pageshow via MEDIA_RESTORED', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'LOAD_START' });
    ctrl.dispatch({ type: 'MEDIA_READY' });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });

    // Playing restore: seeks to saved timestamp and triggers autoplay even though appliedInitialSeek is already true.
    const restoredPlay = ctrl.dispatch({ type: 'MEDIA_RESTORED', autoPlay: true, seconds: 1234 });
    assert.equal(restoredPlay.effects.some((e) => e.type === 'seek_video' && e.seconds === 1234), true);
    assert.equal(restoredPlay.effects.some((e) => e.type === 'attempt_autoplay'), true);

    // Paused restore: stays paused, pins controls, and seeks so browser paints the paused frame instead of black.
    const restoredPaused = ctrl.dispatch({ type: 'MEDIA_RESTORED', autoPlay: false, seconds: 1234 });
    assert.equal(ctrl.getState().playbackState, 'paused');
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.equal(restoredPaused.effects.some((e) => e.type === 'seek_video' && e.seconds === 1234), true);
    assert.equal(restoredPaused.effects.some((e) => e.type === 'attempt_autoplay'), false);
  });

  it('steps frame by frame via REQUEST_FRAME_STEP, pausing first when playing and accumulating rapid steps', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 100, paused: false });

    // First step while playing pauses video and advances 1 frame from exact currentTimeSec.
    const step1 = ctrl.dispatch({ type: 'REQUEST_FRAME_STEP', direction: 1, fps: 60, currentTimeSec: 100.2 });
    assert.equal(ctrl.getState().playbackState, 'paused');
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.equal(step1.effects.some((e) => e.type === 'pause_video'), true);
    const seek1 = step1.effects.find((e) => e.type === 'seek_video');
    assert.ok(Math.abs(seek1.seconds - (100.2 + 1 / 60)) < 1e-6);

    // Rapid second step while already paused accumulates from state.currentTimeSec without re-pausing.
    const step2 = ctrl.dispatch({ type: 'REQUEST_FRAME_STEP', direction: 1, fps: 60, currentTimeSec: 100.2 });
    assert.equal(step2.effects.some((e) => e.type === 'pause_video'), false);
    const seek2 = step2.effects.find((e) => e.type === 'seek_video');
    assert.ok(Math.abs(seek2.seconds - (100.2 + 2 / 60)) < 1e-6);

    // Stepping backward at 30fps steps -1/30s cleanly.
    const stepBack = ctrl.dispatch({ type: 'REQUEST_FRAME_STEP', direction: -1, fps: 30, currentTimeSec: seek2.seconds });
    const seekBack = stepBack.effects.find((e) => e.type === 'seek_video');
    assert.ok(Math.abs(seekBack.seconds - (seek2.seconds - 1 / 30)) < 1e-6);
  });
});

describe('Keyboard & Focus Routing Contract (Space, Arrows, Scrolling, Exclusions)', () => {
  const baseState = createPlayerState({ durationSec: 3600 });

  it('Space while focused on #player-container toggles play/pause, prevents scroll, and requests container blur (no outline)', () => {
    const act = resolveKeyAction(
      baseState,
      makeKey(' ', { target: { tagName: 'DIV', id: 'player-container', inPlayer: true } }),
    );
    assert.equal(act.type, 'toggle_play');
    assert.equal(act.preventDefault, true);
    assert.equal(act.stopPropagation, true);
    assert.equal(act.blurContainer, true);
  });

  it('Space outside player (body, chat, links, chapters, non-form buttons, clip Set [) toggles play/pause and prevents scroll', () => {
    const outsideTargets = [
      { tagName: 'BODY', id: '' },
      { tagName: 'DIV', id: 'chat-viewport' },
      { tagName: 'SECTION', id: 'vod-links-panel' },
      { tagName: 'BUTTON', id: '', type: 'button' }, // chapter card or link row
      { tagName: 'A', id: '' },
      { tagName: 'BUTTON', id: 'btn-set-start', type: 'button', inForm: true },
    ];
    for (const target of outsideTargets) {
      const act = resolveKeyAction(baseState, makeKey(' ', { target }));
      assert.equal(act.type, 'toggle_play', `expected toggle_play for ${JSON.stringify(target)}`);
      assert.equal(act.preventDefault, true, `expected preventDefault for ${JSON.stringify(target)}`);
    }
  });

  it('Space on player toolbar buttons and sliders toggles play/pause ONCE without re-triggering button clicks', () => {
    const toolbarTargets = [
      { tagName: 'BUTTON', id: 'btn-play', type: 'button', inPlayer: true },
      { tagName: 'BUTTON', id: 'btn-mute', type: 'button', inPlayer: true },
      { tagName: 'BUTTON', id: 'btn-fullscreen', type: 'button', inPlayer: true },
      { tagName: 'BUTTON', id: 'btn-live-edge', type: 'button', inPlayer: true },
      { tagName: 'BUTTON', id: 'btn-toggle-clip', type: 'button', inPlayer: true },
      { tagName: 'DIV', id: 'scrub-container', role: 'slider', inPlayer: true },
      { tagName: 'INPUT', id: 'volume-slider', type: 'range', inPlayer: true },
    ];
    for (const target of toolbarTargets) {
      const act = resolveKeyAction(baseState, makeKey(' ', { target }));
      assert.equal(act.type, 'toggle_play', `expected toggle_play for ${target.id}`);
      assert.equal(act.preventDefault, true);
      assert.equal(act.stopPropagation, true);
    }
  });

  it('holding Space down (repeat: true) prevents scroll without strobing play/pause', () => {
    const act = resolveKeyAction(baseState, makeKey(' ', { repeat: true }));
    assert.equal(act.type, 'noop');
    assert.equal(act.preventDefault, true);
  });

  it('Space and shortcuts are NEVER intercepted while typing in text inputs, textarea, contentEditable, select, open dialog, or form controls', () => {
    const textTargets = [
      { tagName: 'INPUT', type: 'text' },
      { tagName: 'INPUT', type: 'search' },
      { tagName: 'INPUT', type: 'url' },
      { tagName: 'INPUT', type: 'email' },
      { tagName: 'INPUT', type: 'password' },
      { tagName: 'INPUT', type: 'number' },
      { tagName: 'INPUT', type: 'tel' },
      { tagName: 'INPUT', type: 'date' },
      { tagName: 'INPUT', type: 'time' },
      { tagName: 'INPUT', type: 'datetime-local' },
      { tagName: 'INPUT', type: 'month' },
      { tagName: 'INPUT', type: 'week' },
      { tagName: 'INPUT', type: '' },
      { tagName: 'TEXTAREA' },
      { tagName: 'DIV', isContentEditable: true },
      { tagName: 'DIV', role: 'textbox' },
      { tagName: 'SELECT', id: 'playback-speed', inPlayer: true },
      { tagName: 'BUTTON', role: 'menuitemradio', inPlayer: true },
    ];

    for (const target of textTargets) {
      for (const key of [' ', 'k', 'ArrowLeft', 'ArrowRight', 'm', 'f', '0', '[', '?']) {
        const act = resolveKeyAction(baseState, makeKey(key, { target }));
        assert.equal(act.type, 'noop', `expected noop for key "${key}" on ${JSON.stringify(target)}`);
        assert.equal(act.preventDefault, false);
      }
    }

    // Open <dialog open> (e.g. #shortcuts-dialog) passes through untouched.
    for (const key of [' ', 'k', 'Escape', '?']) {
      const act = resolveKeyAction(baseState, makeKey(key, { dialogOpen: true }));
      assert.equal(act.type, 'noop');
      assert.equal(act.preventDefault, false);
    }

    // Form interactive controls outside player pass Space through natively.
    const formSpaceTargets = [
      { tagName: 'INPUT', type: 'checkbox', inForm: true, inPlayer: false },
      { tagName: 'INPUT', type: 'radio', inForm: true, inPlayer: false },
      { tagName: 'BUTTON', type: 'submit', inForm: true, inPlayer: false },
      { tagName: 'INPUT', type: 'submit', inForm: true, inPlayer: false },
    ];
    for (const target of formSpaceTargets) {
      const act = resolveKeyAction(baseState, makeKey(' ', { target }));
      assert.equal(act.type, 'noop', `expected native Space on ${JSON.stringify(target)}`);
      assert.equal(act.preventDefault, false);
    }
  });

  it('ignores shortcuts with modifier keys or IME composition', () => {
    for (const mods of [{ ctrlKey: true }, { metaKey: true }, { altKey: true }, { isComposing: true }]) {
      const act = resolveKeyAction(baseState, makeKey(' ', mods));
      assert.equal(act.type, 'noop');
      assert.equal(act.preventDefault, false);
    }
  });

  it('ArrowLeft / ArrowRight on #scrub-container seeks ONCE (±5s, Shift ±30s) with stopPropagation (no double-seek)', () => {
    const scrubTarget = { tagName: 'DIV', id: 'scrub-container', role: 'slider', inPlayer: true };
    const left = resolveKeyAction(baseState, makeKey('ArrowLeft', { target: scrubTarget }));
    assert.deepEqual(left, { type: 'seek_relative', deltaSec: -5, preventDefault: true, stopPropagation: true });

    const shiftRight = resolveKeyAction(baseState, makeKey('ArrowRight', { shiftKey: true, target: scrubTarget }));
    assert.deepEqual(shiftRight, { type: 'seek_relative', deltaSec: 30, preventDefault: true, stopPropagation: true });

    // On keyboard-focused #volume-slider, ArrowLeft/ArrowRight adjust volume natively.
    const volTarget = { tagName: 'INPUT', id: 'volume-slider', type: 'range', inPlayer: true };
    const volLeft = resolveKeyAction(baseState, makeKey('ArrowLeft', { target: volTarget }));
    assert.equal(volLeft.type, 'noop');
    assert.equal(volLeft.preventDefault, false);

    // On form radio outside player, ArrowLeft/ArrowRight select radio natively.
    const radioTarget = { tagName: 'INPUT', type: 'radio', inForm: true, inPlayer: false };
    const radioRight = resolveKeyAction(baseState, makeKey('ArrowRight', { target: radioTarget }));
    assert.equal(radioRight.type, 'noop');
    assert.equal(radioRight.preventDefault, false);
  });

  it('never hijacks vertical scrolling keys outside fullscreen, but steps volume on ArrowUp/ArrowDown in fullscreen', () => {
    const targets = [
      { tagName: 'BODY' },
      { tagName: 'DIV', id: 'player-container', inPlayer: true },
      { tagName: 'DIV', id: 'scrub-container', role: 'slider', inPlayer: true },
      { tagName: 'DIV', id: 'chat-viewport' },
    ];
    for (const target of targets) {
      for (const key of ['ArrowUp', 'ArrowDown', 'PageUp', 'PageDown']) {
        const act = resolveKeyAction(baseState, makeKey(key, { target, isFullscreen: false }));
        assert.equal(act.type, 'noop', `vertical scroll key ${key} must not be hijacked outside fullscreen`);
        assert.equal(act.preventDefault, false);
      }
    }

    // Inside fullscreen, ArrowUp / ArrowDown step volume cleanly.
    const up = resolveKeyAction(baseState, makeKey('ArrowUp', { isFullscreen: true }));
    assert.deepEqual(up, { type: 'step_volume', delta: 0.05, preventDefault: true, stopPropagation: true });
    const down = resolveKeyAction(baseState, makeKey('ArrowDown', { isFullscreen: true }));
    assert.deepEqual(down, { type: 'step_volume', delta: -0.05, preventDefault: true, stopPropagation: true });

    // PageUp / PageDown remain noop even in fullscreen; range input preserves native arrow keys.
    assert.equal(resolveKeyAction(baseState, makeKey('PageUp', { isFullscreen: true })).type, 'noop');
    const volTarget = { tagName: 'INPUT', id: 'volume-slider', type: 'range', inPlayer: true };
    assert.equal(resolveKeyAction(baseState, makeKey('ArrowUp', { isFullscreen: true, target: volTarget })).type, 'noop');
  });

  it('Home / End seek timeline ONLY on #scrub-container and scroll natively everywhere else', () => {
    const scrubTarget = { tagName: 'DIV', id: 'scrub-container', role: 'slider', inPlayer: true };
    assert.deepEqual(
      resolveKeyAction(baseState, makeKey('Home', { target: scrubTarget })),
      { type: 'seek_boundary', boundary: 'start', preventDefault: true, stopPropagation: true },
    );
    assert.deepEqual(
      resolveKeyAction(baseState, makeKey('End', { target: scrubTarget })),
      { type: 'seek_boundary', boundary: 'end', preventDefault: true, stopPropagation: true },
    );

    for (const target of [{ tagName: 'BODY' }, { tagName: 'DIV', id: 'chat-viewport' }, { tagName: 'DIV', id: 'player-container', inPlayer: true }]) {
      assert.equal(resolveKeyAction(baseState, makeKey('Home', { target })).preventDefault, false);
      assert.equal(resolveKeyAction(baseState, makeKey('End', { target })).preventDefault, false);
    }
  });

  it('routes all other player shortcuts accurately (K, J, L, M, F, C, S, Shift+P/N, I, 0-9, <, >, [, ], ?)', () => {
    assert.equal(resolveKeyAction(baseState, makeKey('k')).type, 'toggle_play');
    assert.equal(resolveKeyAction(baseState, makeKey('K')).type, 'toggle_play');
    assert.deepEqual(resolveKeyAction(baseState, makeKey('j')), {
      type: 'seek_relative', deltaSec: -10, preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey('L')), {
      type: 'seek_relative', deltaSec: 10, preventDefault: true, stopPropagation: false,
    });
    assert.equal(resolveKeyAction(baseState, makeKey('m')).type, 'toggle_mute');
    assert.equal(resolveKeyAction(baseState, makeKey('M')).type, 'toggle_mute');
    assert.equal(resolveKeyAction(baseState, makeKey('f')).type, 'toggle_fullscreen');
    assert.equal(resolveKeyAction(baseState, makeKey('F')).type, 'toggle_fullscreen');
    assert.equal(resolveKeyAction(baseState, makeKey('t')).type, 'noop');
    assert.equal(resolveKeyAction(baseState, makeKey('c')).type, 'toggle_chat');
    assert.equal(resolveKeyAction(baseState, makeKey('C')).type, 'toggle_chat');
    assert.equal(resolveKeyAction(baseState, makeKey('c', { repeat: true })).type, 'noop');
    assert.equal(resolveKeyAction(baseState, makeKey('s')).type, 'share_timestamp');
    assert.equal(resolveKeyAction(baseState, makeKey('S')).type, 'share_timestamp');
    assert.equal(resolveKeyAction(baseState, makeKey('s', { repeat: true })).type, 'noop');
    const linksState = createPlayerState({ durationSec: 3600, links: SAMPLE_LINKS });
    assert.equal(resolveKeyAction(linksState, makeKey('P', { shiftKey: true })).type, 'prev_segment');
    assert.equal(resolveKeyAction(linksState, makeKey('N', { shiftKey: true })).type, 'next_segment');
    assert.equal(resolveKeyAction(baseState, makeKey('N', { shiftKey: true })).type, 'noop');
    assert.equal(resolveKeyAction(baseState, makeKey('i')).type, 'toggle_stats');
    assert.equal(resolveKeyAction(baseState, makeKey('I')).type, 'toggle_stats');
    assert.equal(resolveKeyAction(baseState, makeKey('i', { repeat: true })).type, 'noop');
    assert.deepEqual(resolveKeyAction(baseState, makeKey('5')), {
      type: 'seek_percent', percent: 0.5, preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey('<')), {
      type: 'step_speed', direction: -1, preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey('>')), {
      type: 'step_speed', direction: 1, preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey(',')), {
      type: 'step_frame', direction: -1, preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey('.')), {
      type: 'step_frame', direction: 1, preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey('[')), {
      type: 'clip_hotkey', which: 'start', preventDefault: true, stopPropagation: false,
    });
    assert.deepEqual(resolveKeyAction(baseState, makeKey(']')), {
      type: 'clip_hotkey', which: 'end', preventDefault: true, stopPropagation: false,
    });
    assert.equal(resolveKeyAction(baseState, makeKey('?')).type, 'open_shortcuts');

    // Digits are no-op when duration is unknown and not zoomed.
    const zeroDurState = createPlayerState({ durationSec: 0 });
    assert.equal(resolveKeyAction(zeroDurState, makeKey('3')).type, 'noop');
    assert.equal(resolveKeyAction(zeroDurState, makeKey('3')).preventDefault, false);

    // Remaining time, link lookup, and muted lookup helpers.
    assert.equal(formatRemainingTime(65, 3725, true), '-01:01:00');
    assert.equal(formatRemainingTime(4000, 3600, false), '-00:00');
    assert.equal(findLinkAt(SAMPLE_LINKS, 125000)?.id, 'link-1');
    assert.equal(findLinkAt(SAMPLE_LINKS, 250000), null);
    assert.equal(isMutedAt([{ offset_ms: 10000, duration_ms: 5000 }], 12000), true);
    assert.equal(isMutedAt([{ offset_ms: 10000, duration_ms: 5000 }], 20000), false);
  });

  it('decides pointer blur and scroll-into-view policy accurately', () => {
    assert.equal(shouldBlurAfterPointerInteraction({ tagName: 'DIV', id: 'player-container', inPlayer: true }), true);
    assert.equal(shouldBlurAfterPointerInteraction({ tagName: 'DIV', id: 'scrub-container', role: 'slider', inPlayer: true }), true);
    assert.equal(shouldBlurAfterPointerInteraction({ tagName: 'BUTTON', id: 'btn-mute', inPlayer: true }), true);
    assert.equal(shouldBlurAfterPointerInteraction({ tagName: 'SELECT', id: 'playback-speed', inPlayer: true }), true);
    assert.equal(shouldBlurAfterPointerInteraction({ tagName: 'INPUT', id: 'volume-slider', type: 'range', inPlayer: true }), true);
    assert.equal(shouldBlurAfterPointerInteraction({ tagName: 'INPUT', type: 'text', inPlayer: false }), false);

    // Fully visible player below 73px fixed header -> do NOT scroll.
    assert.equal(shouldScrollPlayerIntoView({ top: 80, bottom: 600 }, 900, 73), false);
    // Scrolled partially under fixed header -> DO scroll.
    assert.equal(shouldScrollPlayerIntoView({ top: 20, bottom: 540 }, 900, 73), true);
    // Partially off bottom of viewport -> DO scroll.
    assert.equal(shouldScrollPlayerIntoView({ top: 500, bottom: 1020 }, 900, 73), true);
  });

  it('extracts DOM key event metadata cleanly via describeKeyEvent', () => {
    const fakeContainer = { contains: (node) => node === fakeBtn };
    const fakeBtn = {
      tagName: 'button',
      id: 'btn-mute',
      type: 'button',
      isContentEditable: false,
      getAttribute: (name) => (name === 'role' ? '' : null),
      closest: () => null,
    };
    const described = describeKeyEvent(
      { key: ' ', code: 'Space', shiftKey: false, ctrlKey: false, metaKey: false, altKey: false, target: fakeBtn },
      { playerContainer: fakeContainer, dialogOpen: false },
    );
    assert.equal(described.target.tagName, 'BUTTON');
    assert.equal(described.target.id, 'btn-mute');
    assert.equal(described.target.inPlayer, true);
    assert.equal(described.target.inForm, false);
    assert.equal(described.dialogOpen, false);
  });
});

describe('Single Authoritative vod:seeked Emission (No Double-Abort Bug)', () => {
  it('emits vod:seeked ONCE for programmatic seek and suppresses duplicate native seeked event', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });

    const req = ctrl.dispatch({ type: 'REQUEST_SEEK', seconds: 120 });
    const seekedEffects = req.effects.filter((e) => e.type === 'emit_seeked');
    assert.equal(seekedEffects.length, 1);
    assert.equal(seekedEffects[0].currentTimeMs, 120000);
    assert.equal(seekedEffects[0].seekToken, 1);

    // Native <video> seeked fires moments later (even with slight HLS keyframe snap).
    const native = ctrl.dispatch({ type: 'VIDEO_SEEKED', currentTimeSec: 120.35 });
    assert.equal(native.effects.filter((e) => e.type === 'emit_seeked').length, 0);
    assert.equal(ctrl.getState().pendingSeek, null);
  });

  it('emits vod:seeked once for external native seeks (e.g. PiP / OS media controls)', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    const native = ctrl.dispatch({ type: 'VIDEO_SEEKED', currentTimeSec: 315 });
    assert.deepEqual(native.effects, [
      { type: 'emit_seeked', currentTimeMs: 315000, seekToken: 1 },
    ]);
  });

  it('emits corrective vod:seeked if HLS snapped significantly far from target (>1.5s)', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'REQUEST_SEEK', seconds: 120 });
    const native = ctrl.dispatch({ type: 'VIDEO_SEEKED', currentTimeSec: 126 });
    assert.deepEqual(native.effects, [
      { type: 'emit_seeked', currentTimeMs: 126000, seekToken: 2 },
    ]);
  });

  it('dedups rapid consecutive seeks cleanly and clears stale pendingSeek on playback progress', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    const s1 = ctrl.dispatch({ type: 'REQUEST_SEEK', seconds: 100 });
    const s2 = ctrl.dispatch({ type: 'REQUEST_SEEK', seconds: 105 });
    assert.equal(s1.effects.filter((e) => e.type === 'emit_seeked').length, 1);
    assert.equal(s2.effects.filter((e) => e.type === 'emit_seeked').length, 1);
    assert.equal(ctrl.getState().seekToken, 2);

    const native = ctrl.dispatch({ type: 'VIDEO_SEEKED', currentTimeSec: 105 });
    assert.equal(native.effects.length, 0);

    // Seek whose native seeked never fires (e.g. same position) clears after playback moves >2s.
    ctrl.dispatch({ type: 'REQUEST_SEEK', seconds: 105 });
    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 108, paused: false });
    assert.equal(ctrl.getState().pendingSeek, null);
  });
});

describe('Segment Focus Mode (Option C) & Live-Edge State Machine', () => {
  it('runs complete segment focus flow: enter -> play -> auto-pause -> play advances to next or exits on last -> prev -> exit', () => {
    const ctrl = createPlayerController({ durationSec: 1200, links: SAMPLE_LINKS });

    // Enter first link.
    const enter = ctrl.dispatch({ type: 'ENTER_SEGMENT_FOCUS', linkId: 'link-1', seekNow: true, play: true });
    assert.equal(ctrl.getState().mode, 'segment');
    assert.equal(ctrl.getState().activeLink.id, 'link-1');
    assert.equal(ctrl.getState().zoomStartSec, 95);
    assert.equal(ctrl.getState().zoomEndSec, 170);
    assert.equal(enter.effects.some((e) => e.type === 'sync_url' && e.linkId === 'link-1'), true);
    assert.equal(enter.effects.some((e) => e.type === 'seek_video' && e.seconds === 95), true);
    assert.equal(enter.effects.some((e) => e.type === 'play_video'), true);

    // Relative, percent, and boundary seeks operate within segment bounds.
    ctrl.dispatch({ type: 'REQUEST_RELATIVE_SEEK', deltaSec: -50 });
    assert.equal(ctrl.getState().currentTimeSec, 95);
    ctrl.dispatch({ type: 'REQUEST_PERCENT_SEEK', percent: 0.5 });
    assert.equal(ctrl.getState().currentTimeSec, 132.5);
    ctrl.dispatch({ type: 'REQUEST_BOUNDARY_SEEK', boundary: 'end' });
    assert.equal(ctrl.getState().currentTimeSec, 170);
    ctrl.dispatch({ type: 'REQUEST_BOUNDARY_SEEK', boundary: 'start' });
    assert.equal(ctrl.getState().currentTimeSec, 95);

    // Play and reach zoomEndSec -> auto-pauses ONCE with Next highlight.
    ctrl.dispatch({ type: 'VIDEO_PLAY', currentTimeSec: 95 });
    const endHit = ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 170.1, paused: false });
    assert.equal(ctrl.getState().segmentAutoPaused, true);
    assert.equal(ctrl.getState().segmentNextReady, true);
    assert.equal(endHit.effects.some((e) => e.type === 'pause_video'), true);
    assert.equal(endHit.effects.some((e) => e.type === 'show_status' && e.message.includes('Next')), true);

    // Seeking back below zoomEndSec - 0.5 resets auto-pause flag and lets Play resume current link.
    ctrl.dispatch({ type: 'REQUEST_SEEK', seconds: 160 });
    assert.equal(ctrl.getState().segmentAutoPaused, false);
    assert.equal(ctrl.getState().segmentNextReady, false);
    const resumeMid = ctrl.dispatch({ type: 'REQUEST_TOGGLE_PLAY', paused: true, currentTimeSec: 160 });
    assert.equal(ctrl.getState().activeLink.id, 'link-1');
    assert.deepEqual(resumeMid.effects, [{ type: 'play_video' }]);

    // Hit segment end again, then press Play -> advances to next link (link-2) instead of playing past zoomEndSec.
    ctrl.dispatch({ type: 'VIDEO_PLAY', currentTimeSec: 160 });
    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 170.1, paused: false });
    assert.equal(ctrl.getState().segmentAutoPaused, true);

    const playNext = ctrl.dispatch({ type: 'REQUEST_TOGGLE_PLAY', paused: true, currentTimeSec: 170.1 });
    assert.equal(ctrl.getState().activeLink.id, 'link-2');
    assert.equal(ctrl.getState().zoomStartSec, 295);
    assert.equal(ctrl.getState().zoomEndSec, 400);
    assert.equal(ctrl.getState().segmentAutoPaused, false);
    assert.equal(playNext.effects.some((e) => e.type === 'seek_video' && e.seconds === 295), true);
    assert.equal(playNext.effects.some((e) => e.type === 'play_video'), true);
    assert.equal(playNext.effects.some((e) => e.type === 'sync_url' && e.linkId === 'link-2'), true);

    // Pausing while playing emits pause_video without changing segment.
    const pauseMid = ctrl.dispatch({ type: 'REQUEST_TOGGLE_PLAY', paused: false, currentTimeSec: 310 });
    assert.equal(ctrl.getState().activeLink.id, 'link-2');
    assert.deepEqual(pauseMid.effects, [{ type: 'pause_video' }]);

    // Native VIDEO_PLAY (e.g. PiP / media key) at segment end also advances cleanly to next link.
    ctrl.dispatch({ type: 'VIDEO_PLAY', currentTimeSec: 310 });
    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 400.2, paused: false });
    assert.equal(ctrl.getState().segmentAutoPaused, true);
    const nativePlayNext = ctrl.dispatch({ type: 'VIDEO_PLAY', currentTimeSec: 400.2 });
    assert.equal(ctrl.getState().activeLink.id, 'link-3');
    assert.equal(ctrl.getState().zoomStartSec, 595);
    assert.equal(ctrl.getState().zoomEndSec, 660);
    assert.equal(nativePlayNext.effects.some((e) => e.type === 'seek_video' && e.seconds === 595), true);

    // Pressing Play after the LAST link finishes exits segment focus cleanly into Full VOD so seekbar never breaks.
    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 660.1, paused: false });
    assert.equal(ctrl.getState().segmentAutoPaused, true);
    assert.equal(ctrl.getState().segmentNextReady, false);
    const playAfterLast = ctrl.dispatch({ type: 'REQUEST_TOGGLE_PLAY', paused: true, currentTimeSec: 660.1 });
    assert.equal(ctrl.getState().mode, 'full');
    assert.equal(ctrl.getState().activeLink, null);
    assert.equal(playAfterLast.effects.some((e) => e.type === 'sync_url' && e.mode === 'full' && e.timeSec === 660), true);
    assert.equal(playAfterLast.effects.some((e) => e.type === 'play_video'), true);

    // Re-enter link-2 and verify Prev moves back to link-1.
    ctrl.dispatch({ type: 'ENTER_SEGMENT_FOCUS', linkId: 'link-2', seekNow: true, play: true });
    ctrl.dispatch({ type: 'PREV_SEGMENT' });
    assert.equal(ctrl.getState().activeLink.id, 'link-1');

    // Prev at index 0 is no-op.
    const prevAtZero = ctrl.dispatch({ type: 'PREV_SEGMENT' });
    assert.equal(prevAtZero.effects.length, 0);

    // Exit to Full VOD restores full mode and syncs ?t=.
    const exit = ctrl.dispatch({ type: 'EXIT_SEGMENT_FOCUS', currentTimeSec: 123.8 });
    assert.equal(ctrl.getState().mode, 'full');
    assert.equal(ctrl.getState().activeLink, null);
    assert.deepEqual(exit.effects, [{ type: 'sync_url', mode: 'full', timeSec: 123 }]);
  });

  it('exits segment focus cleanly when active link is deleted via SSE SYNC_LINKS', () => {
    const ctrl = createPlayerController({ durationSec: 1200, links: SAMPLE_LINKS, initialLinkId: 'link-2' });
    assert.equal(ctrl.getState().mode, 'segment');

    // Update link-2 metadata -> stays zoomed and refreshes bounds.
    ctrl.dispatch({
      type: 'SYNC_LINKS',
      links: [
        SAMPLE_LINKS[0],
        { ...SAMPLE_LINKS[1], title: 'Updated Second', start_ms: 310000, end_ms: 410000 },
      ],
    });
    assert.equal(ctrl.getState().mode, 'segment');
    assert.equal(ctrl.getState().activeLink.title, 'Updated Second');
    assert.equal(ctrl.getState().zoomStartSec, 305);
    assert.equal(ctrl.getState().zoomEndSec, 420);

    // Delete link-2 -> cleanly exits segment focus!
    const del = ctrl.dispatch({
      type: 'SYNC_LINKS',
      links: [SAMPLE_LINKS[0]],
      currentTimeSec: 320,
    });
    assert.equal(ctrl.getState().mode, 'full');
    assert.equal(ctrl.getState().activeLink, null);
    assert.equal(del.effects.some((e) => e.type === 'sync_url' && e.mode === 'full' && e.timeSec === 320), true);
  });

  it('clamps zoomEndSec when duration updates later', () => {
    const ctrl = createPlayerController({ durationSec: 0, links: SAMPLE_LINKS, initialLinkId: 'link-3' });
    assert.equal(ctrl.getState().zoomEndSec, 660);

    ctrl.dispatch({ type: 'UPDATE_DURATION', durationSec: 655 });
    assert.equal(ctrl.getState().zoomEndSec, 655);

    assert.deepEqual(computeZoomBounds({ start_ms: 2000, end_ms: 8000 }, 10), { start: 0, end: 10 });
  });

  it('tracks live edge within 12s threshold and jumps to live cleanly', () => {
    const ctrl = createPlayerController({ isLive: true, durationSec: 1000 });
    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 992, paused: false, liveSyncPosition: 1000 });
    assert.equal(ctrl.getState().atLiveEdge, true);

    ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 960, paused: false, liveSyncPosition: 1000 });
    assert.equal(ctrl.getState().atLiveEdge, false);

    const jump = ctrl.dispatch({ type: 'JUMP_TO_LIVE', liveSyncPosition: 1005 });
    assert.equal(ctrl.getState().atLiveEdge, true);
    assert.equal(ctrl.getState().currentTimeSec, 1000); // clamped to known durationSec=1000
    assert.equal(jump.effects.some((e) => e.type === 'play_video'), true);
  });
});

describe('Controls Visibility State Machine (pinned / armed / hidden)', () => {
  it('transitions pinned -> armed -> hidden on play/timeout, and back to pinned on pause', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.equal(ctrl.getState().pointerState, POINTER_STATE.UNKNOWN);
    assert.deepEqual(ctrl.getState().controlsHolds, []);

    const play = ctrl.dispatch({ type: 'VIDEO_PLAY' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);
    assert.equal(isControlsVisible(ctrl.getState()), true);
    assert.deepEqual(play.effects, [{ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS }]);

    const timeout = ctrl.dispatch({ type: 'IDLE_TIMEOUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.equal(isControlsVisible(ctrl.getState()), false);
    assert.deepEqual(timeout.effects, []);

    // Pointer activity transitions hidden -> armed and schedules timer.
    const move = ctrl.dispatch({ type: 'POINTER_ACTIVITY' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);
    assert.equal(ctrl.getState().pointerState, POINTER_STATE.INSIDE);
    assert.deepEqual(move.effects, [{ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS }]);

    // Pause transitions armed -> pinned and cancels timer; timeout while pinned is a no-op.
    const pause = ctrl.dispatch({ type: 'VIDEO_PAUSE' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(pause.effects, [{ type: 'cancel_idle_hide' }]);
    const staleTimeout = ctrl.dispatch({ type: 'IDLE_TIMEOUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(staleTimeout.effects, []);
  });

  it('pins controls while focus hold is active and arms again on focusout', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });

    const fi = ctrl.dispatch({ type: 'CONTROLS_FOCUS_IN' });
    assert.equal(hasControlsFocus(ctrl.getState()), true);
    assert.deepEqual(ctrl.getState().controlsHolds, [CONTROLS_HOLD.FOCUS]);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(fi.effects, [{ type: 'cancel_idle_hide' }]);

    // Even if a stale idle timeout fires while pinned, controls stay pinned.
    ctrl.dispatch({ type: 'IDLE_TIMEOUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);

    // Leaving focus releases hold -> armed -> hidden on timeout.
    const fo = ctrl.dispatch({ type: 'CONTROLS_FOCUS_OUT' });
    assert.equal(hasControlsFocus(ctrl.getState()), false);
    assert.deepEqual(ctrl.getState().controlsHolds, []);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);
    assert.deepEqual(fo.effects, [{ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS }]);

    ctrl.dispatch({ type: 'IDLE_TIMEOUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);

    // Spurious focusout without an active focus hold does not wake hidden controls.
    const spurious = ctrl.dispatch({ type: 'CONTROLS_FOCUS_OUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.deepEqual(spurious.effects, []);
  });

  it('pins controls while scrub hold is active and arms again after scrub ends', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });

    const start = ctrl.dispatch({ type: 'SCRUB_START' });
    assert.equal(isScrubbingState(ctrl.getState()), true);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(start.effects, [{ type: 'cancel_idle_hide' }]);
    ctrl.dispatch({ type: 'IDLE_TIMEOUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);

    const end = ctrl.dispatch({ type: 'SCRUB_END' });
    assert.equal(isScrubbingState(ctrl.getState()), false);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);
    assert.deepEqual(end.effects, [{ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS }]);
    ctrl.dispatch({ type: 'IDLE_TIMEOUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
  });

  it('transitions armed -> hidden immediately on POINTER_LEAVE and hidden -> armed on POINTER_ACTIVITY', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    ctrl.dispatch({ type: 'POINTER_ACTIVITY' });
    assert.equal(ctrl.getState().pointerState, POINTER_STATE.INSIDE);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);

    const leave = ctrl.dispatch({ type: 'POINTER_LEAVE' });
    assert.equal(ctrl.getState().pointerState, POINTER_STATE.OUTSIDE);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.deepEqual(leave.effects, [{ type: 'cancel_idle_hide' }]);

    const enter = ctrl.dispatch({ type: 'POINTER_ACTIVITY' });
    assert.equal(ctrl.getState().pointerState, POINTER_STATE.INSIDE);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);
    assert.deepEqual(enter.effects, [{ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS }]);
  });

  it('stays pinned on POINTER_LEAVE while paused, scrubbing, or focused, then transitions directly to hidden when unlocked', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });

    // Paused: leaving player keeps pinned; resuming while outside transitions pinned -> hidden directly.
    ctrl.dispatch({ type: 'VIDEO_PAUSE' });
    const leavePaused = ctrl.dispatch({ type: 'POINTER_LEAVE' });
    assert.equal(ctrl.getState().pointerState, POINTER_STATE.OUTSIDE);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(leavePaused.effects, []);

    const resumeOutside = ctrl.dispatch({ type: 'VIDEO_PLAY' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.deepEqual(resumeOutside.effects, []);

    // Overlapping scrub + focus holds dragged outside: stays pinned until BOTH holds release, then hides immediately.
    ctrl.dispatch({ type: 'POINTER_ACTIVITY' });
    ctrl.dispatch({ type: 'SCRUB_START' });
    ctrl.dispatch({ type: 'CONTROLS_FOCUS_IN' });
    ctrl.dispatch({ type: 'POINTER_LEAVE' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);

    const scrubEnd = ctrl.dispatch({ type: 'SCRUB_END' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(scrubEnd.effects, []);

    const focusOut = ctrl.dispatch({ type: 'CONTROLS_FOCUS_OUT' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.deepEqual(focusOut.effects, []);

    // Open speed menu pins controls even when pointer leaves, then hides immediately on menu close.
    ctrl.dispatch({ type: 'POINTER_ACTIVITY' });
    const menuOpen = ctrl.dispatch({ type: 'CONTROLS_MENU_OPEN' });
    assert.equal(hasControlsMenuOpen(ctrl.getState()), true);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(menuOpen.effects, [{ type: 'cancel_idle_hide' }]);
    ctrl.dispatch({ type: 'POINTER_LEAVE' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    const menuClose = ctrl.dispatch({ type: 'CONTROLS_MENU_CLOSE' });
    assert.equal(hasControlsMenuOpen(ctrl.getState()), false);
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.deepEqual(menuClose.effects, []);
  });

  it('toggles controls visibility cleanly on TOUCH_TAP_TOGGLE_CONTROLS without pausing', () => {
    const ctrl = createPlayerController({ durationSec: 3600 });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);

    // Tap while visible -> hides immediately and cancels timer.
    const hide = ctrl.dispatch({ type: 'TOUCH_TAP_TOGGLE_CONTROLS' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.HIDDEN);
    assert.equal(isControlsVisible(ctrl.getState()), false);
    assert.deepEqual(hide.effects, [{ type: 'cancel_idle_hide' }]);

    // Tap while hidden -> reveals controls and schedules idle hide.
    const show = ctrl.dispatch({ type: 'TOUCH_TAP_TOGGLE_CONTROLS' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.ARMED);
    assert.equal(isControlsVisible(ctrl.getState()), true);
    assert.deepEqual(show.effects, [{ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS }]);

    // Tap while paused -> stays pinned.
    ctrl.dispatch({ type: 'VIDEO_PAUSE' });
    const pausedTap = ctrl.dispatch({ type: 'TOUCH_TAP_TOGGLE_CONTROLS' });
    assert.equal(ctrl.getState().controlsState, CONTROLS_STATE.PINNED);
    assert.deepEqual(pausedTap.effects, []);
  });
});

describe('Direct pure reducer smoke check', () => {
  it('returns identical state on unknown action without throwing', () => {
    const state = createPlayerState({ durationSec: 500 });
    const res = reducePlayerState(state, { type: 'UNKNOWN_NOOP' });
    assert.equal(res.state, state);
    assert.deepEqual(res.effects, []);
  });
});

describe('Resume position, saved speed, fullscreen volume step, live-to-offline & segment autoplay', () => {
  it('enforces seek priority ?link= > ?t= > resumePosSec and ignores resumePosSec for live streams', () => {
    const withResumeOnly = createPlayerState({ durationSec: 3600, resumePosSec: 512 });
    assert.deepEqual(computeInitialSeekTarget(withResumeOnly), {
      startPosition: 512,
      targetSec: 512,
      kind: 'resume',
    });

    const withDeepLink = createPlayerState({ durationSec: 3600, deepLinkSec: 120, resumePosSec: 512 });
    assert.deepEqual(computeInitialSeekTarget(withDeepLink), {
      startPosition: 120,
      targetSec: 120,
      kind: 'deeplink',
    });

    const withLink = createPlayerState({
      durationSec: 3600,
      links: SAMPLE_LINKS,
      initialLinkId: 'link-1',
      deepLinkSec: 120,
      resumePosSec: 512,
    });
    assert.deepEqual(computeInitialSeekTarget(withLink), {
      startPosition: 95,
      targetSec: 95,
      kind: 'segment',
    });

    const liveStream = createPlayerState({ isLive: true, durationSec: 3600, resumePosSec: 512 });
    assert.deepEqual(computeInitialSeekTarget(liveStream), {
      startPosition: -1,
      targetSec: null,
      kind: 'live',
    });
  });

  it('restores savedSpeed and steps volume cleanly via STEP_VOLUME', () => {
    const ctrl = createPlayerController({ durationSec: 1000, savedVolume: 0.5, savedSpeed: 1.5 });
    assert.equal(ctrl.getState().playbackRate, 1.5);

    const up = ctrl.dispatch({ type: 'STEP_VOLUME', delta: 0.05 });
    assert.equal(ctrl.getState().volume, 0.55);
    assert.equal(ctrl.getState().muted, false);
    assert.equal(up.effects.some((e) => e.type === 'show_status' && e.message === 'Volume 55%'), true);

    const downToZero = ctrl.dispatch({ type: 'STEP_VOLUME', delta: -1 });
    assert.equal(ctrl.getState().volume, 0);
    assert.equal(ctrl.getState().muted, true);
    assert.equal(downToZero.effects.some((e) => e.type === 'persist_audio' && e.muted === true), true);
  });

  it('auto-advances to next segment when segmentAutoplay is enabled, and pauses on the last segment', () => {
    const ctrl = createPlayerController({
      durationSec: 1200,
      links: SAMPLE_LINKS,
      initialLinkId: 'link-1',
      segmentAutoplay: true,
    });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });

    const end1 = ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 170.2, paused: false });
    assert.equal(ctrl.getState().activeLink.id, 'link-2');
    assert.equal(ctrl.getState().zoomStartSec, 295);
    assert.equal(end1.effects.some((e) => e.type === 'seek_video' && e.seconds === 295), true);
    assert.equal(end1.effects.some((e) => e.type === 'play_video'), true);

    // Jump to last segment and reach end -> pauses because no next segment exists.
    ctrl.dispatch({ type: 'ENTER_SEGMENT_FOCUS', linkId: 'link-3', seekNow: true, play: true });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    const endLast = ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 661, paused: false });
    assert.equal(ctrl.getState().activeLink.id, 'link-3');
    assert.equal(ctrl.getState().segmentAutoPaused, true);
    assert.equal(endLast.effects.some((e) => e.type === 'pause_video'), true);

    // Turning off segmentAutoplay pauses on next segment boundary instead of advancing.
    ctrl.dispatch({ type: 'SET_SEGMENT_AUTOPLAY', enabled: false });
    ctrl.dispatch({ type: 'ENTER_SEGMENT_FOCUS', linkId: 'link-1', seekNow: true, play: true });
    ctrl.dispatch({ type: 'VIDEO_PLAY' });
    const pausedEnd = ctrl.dispatch({ type: 'TIME_UPDATE', currentTimeSec: 170.2, paused: false });
    assert.equal(ctrl.getState().activeLink.id, 'link-1');
    assert.equal(pausedEnd.effects.some((e) => e.type === 'pause_video'), true);
  });

  it('transitions live stream to offline via SET_LIVE_STATUS', () => {
    const ctrl = createPlayerController({ isLive: true, durationSec: 1000 });
    assert.equal(ctrl.getState().isLive, true);
    assert.equal(ctrl.getState().atLiveEdge, true);

    ctrl.dispatch({ type: 'SET_LIVE_STATUS', isLive: false });
    assert.equal(ctrl.getState().isLive, false);
    assert.equal(ctrl.getState().atLiveEdge, false);
  });
});
