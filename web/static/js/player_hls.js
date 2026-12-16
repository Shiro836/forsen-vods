// HLS.js & native HLS playback setup, clear 10-bit AV1 error reporting,
// live-to-offline reload handling, and clean teardown on pagehide.

export const AV1_UNSUPPORTED_MSG =
  'This browser or device cannot decode 10-bit AV1 video. Use Chrome, Firefox, Edge, or Safari on Apple Silicon / iPhone 15 Pro+.';

function isAV1DecodeError(activeCodec, data) {
  if (activeCodec !== 'av1') return false;
  if (!data) return false;
  const details = String(data.details || '');
  return (
    details === 'bufferAddCodecError' ||
    details === 'fragParsingError' ||
    details === 'manifestIncompatibleCodecsError' ||
    details === 'bufferIncompatibleCodecsError'
  );
}

export function createHlsController({
  video,
  cfg,
  controller,
  initialStartPosition,
  dispatchAction,
  onDurationUpdated,
}) {
  let hls = null;
  let mediaRecoveryCooldown = 0;

  function handleNativeVideoError() {
    const err = video.error;
    if (!err) return;
    const isCodecErr =
      err.code === MediaError.MEDIA_ERR_SRC_NOT_SUPPORTED ||
      err.code === MediaError.MEDIA_ERR_DECODE;
    if (cfg.activeCodec === 'av1' && isCodecErr) {
      dispatchAction({ type: 'VIDEO_ERROR', message: AV1_UNSUPPORTED_MSG, fatal: true });
      return;
    }
    if (err.code === MediaError.MEDIA_ERR_SRC_NOT_SUPPORTED) {
      dispatchAction({ type: 'VIDEO_ERROR', message: 'Playback error: stream format not supported.', fatal: true });
    } else if (err.code === MediaError.MEDIA_ERR_DECODE) {
      dispatchAction({ type: 'VIDEO_ERROR', message: 'Playback error: video decoding failed.', fatal: true });
    }
  }

  video.addEventListener('error', handleNativeVideoError);

  function loadSource(hlsUrl, startPosition = -1) {
    destroy();
    if (!hlsUrl) {
      dispatchAction({ type: 'VIDEO_ERROR', message: 'Stream playlist is not ready yet.', fatal: true });
      return;
    }

    dispatchAction({ type: 'LOAD_START' });

    if (window.Hls && window.Hls.isSupported()) {
      const hlsConfig = {
        startPosition,
        maxBufferLength: 30,
        maxMaxBufferLength: 60,
        backBufferLength: 30,
        lowLatencyMode: false,
      };
      if (cfg.isLive) {
        hlsConfig.xhrSetup = (xhr, url) => {
          if (typeof url === 'string' && url.includes('.m3u8')) {
            xhr.setRequestHeader('Cache-Control', 'no-cache');
          }
        };
      }
      hls = new window.Hls(hlsConfig);
      hls.loadSource(hlsUrl);
      hls.attachMedia(video);

      hls.on(window.Hls.Events.MANIFEST_PARSED, () => {
        dispatchAction({ type: 'MEDIA_READY' });
      });

      hls.on(window.Hls.Events.LEVEL_UPDATED, (_evt, data) => {
        const totalDur = data?.details?.totalduration;
        if (totalDur && totalDur > controller.getState().durationSec) {
          dispatchAction({ type: 'UPDATE_DURATION', durationSec: totalDur });
          onDurationUpdated(totalDur);
        }
      });

      hls.on(window.Hls.Events.ERROR, (_evt, data) => {
        if (!data || !data.fatal) return;
        if (isAV1DecodeError(cfg.activeCodec, data)) {
          dispatchAction({ type: 'VIDEO_ERROR', message: AV1_UNSUPPORTED_MSG, fatal: true });
          return;
        }
        if (data.type === window.Hls.ErrorTypes.NETWORK_ERROR) {
          dispatchAction({ type: 'VIDEO_ERROR', message: 'Network stall, retrying stream\u2026', fatal: false });
          hls.startLoad();
        } else if (data.type === window.Hls.ErrorTypes.MEDIA_ERROR) {
          const now = Date.now();
          if (now - mediaRecoveryCooldown > 5000) {
            mediaRecoveryCooldown = now;
            dispatchAction({ type: 'VIDEO_ERROR', message: 'Recovering media decoder\u2026', fatal: false });
            hls.recoverMediaError();
          } else {
            const msg =
              cfg.activeCodec === 'av1'
                ? AV1_UNSUPPORTED_MSG
                : 'Playback error: media decode failed';
            dispatchAction({ type: 'VIDEO_ERROR', message: msg, fatal: true });
          }
        } else {
          dispatchAction({ type: 'VIDEO_ERROR', message: 'Playback error: stream unavailable', fatal: true });
        }
      });
    } else if (video.canPlayType('application/vnd.apple.mpegurl')) {
      video.src = hlsUrl;
      video.addEventListener(
        'loadedmetadata',
        () => {
          dispatchAction({ type: 'MEDIA_READY' });
        },
        { once: true },
      );
    } else {
      dispatchAction({ type: 'VIDEO_ERROR', message: 'Your browser does not support HLS playback.', fatal: true });
    }
  }

  function reloadOfflineManifest() {
    if (!cfg.hlsUrl) return;
    if (hls) {
      const wasPaused = video.paused;
      const curPos = Number.isFinite(video.currentTime) ? video.currentTime : 0;
      hls.loadSource(cfg.hlsUrl);
      if (curPos > 0) {
        hls.startLoad(curPos);
      } else {
        hls.startLoad();
      }
      if (!wasPaused) {
        video.play().catch(() => {});
      }
    }
  }

  function getLiveSyncPosition() {
    return hls && Number.isFinite(hls.liveSyncPosition) ? hls.liveSyncPosition : null;
  }

  function destroy() {
    if (hls) {
      try {
        hls.destroy();
      } catch {
        // Ignore teardown errors
      }
      hls = null;
    }
  }

  loadSource(cfg.hlsUrl, initialStartPosition);

  return {
    getLiveSyncPosition,
    reloadOfflineManifest,
    destroy,
  };
}
