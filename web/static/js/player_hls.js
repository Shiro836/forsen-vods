// HLS.js & native HLS playback setup, clear AV1 error reporting,
// live-to-offline reload handling, and clean teardown on pagehide.

export const AV1_UNSUPPORTED_MSG =
  'This browser or device cannot decode AV1 video. Use Chrome, Firefox, Edge, or Safari on Apple M3+ / iPhone 15 Pro+.';

// All archives (live H.264 MPEG-TS, backfilled H.264 MPEG-TS, and AV1 CMAF) carry 48 kHz
// stereo AAC-LC audio. Because playlists are single-rendition media playlists without a
// multivariant CODECS attribute, declaring mp4a.40.2 prevents HLS.js mp4-remuxer from
// falling back to mp4a.40.5 and injecting HE-AAC/SBR silent frames across MPEG-TS audio
// PTS gaps (such as Twitch commercial-break slates), which otherwise permanently locks
// Chromium's FFmpegAudioDecoder into SBR mode for the rest of playback.
export const DEFAULT_AUDIO_CODEC = 'mp4a.40.2';

export function buildHlsConfig({ startPosition = -1, isLive = false } = {}) {
  const hlsConfig = {
    startPosition,
    defaultAudioCodec: DEFAULT_AUDIO_CODEC,
    maxBufferLength: 30,
    maxMaxBufferLength: 60,
    backBufferLength: 30,
    lowLatencyMode: false,
  };
  if (isLive) {
    hlsConfig.xhrSetup = (xhr, url) => {
      if (typeof url === 'string' && url.includes('.m3u8')) {
        xhr.setRequestHeader('Cache-Control', 'no-cache');
      }
    };
  }
  return hlsConfig;
}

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
  let currentUrl = cfg.hlsUrl || '';
  let mediaRecoveryCooldown = 0;
  let networkRetryCount = 0;
  let networkRetryTimer = 0;
  const MAX_NETWORK_RETRIES = 5;
  let engineName = 'HLS';
  let lastFragSn = null;
  let lastFragLoadMs = null;

  function clearNetworkRetryTimer() {
    if (networkRetryTimer) {
      window.clearTimeout(networkRetryTimer);
      networkRetryTimer = 0;
    }
  }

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

  function loadSource(hlsUrl, startPosition = -1, { isRestore = false, autoPlay = true } = {}) {
    destroy();
    if (!hlsUrl) {
      dispatchAction({ type: 'VIDEO_ERROR', message: 'Stream playlist is not ready yet.', fatal: true });
      return;
    }
    currentUrl = hlsUrl;

    const readyAction = () =>
      isRestore
        ? {
            type: 'MEDIA_RESTORED',
            autoPlay,
            seconds: Number.isFinite(startPosition) && startPosition >= 0 ? startPosition : null,
          }
        : { type: 'MEDIA_READY' };

    dispatchAction({ type: 'LOAD_START' });

    if (window.Hls && window.Hls.isSupported()) {
      const hlsConfig = buildHlsConfig({ startPosition, isLive: Boolean(cfg.isLive) });
      hls = new window.Hls(hlsConfig);
      engineName = 'HLS.js';
      lastFragSn = null;
      lastFragLoadMs = null;
      hls.loadSource(hlsUrl);
      hls.attachMedia(video);

      hls.on(window.Hls.Events.MANIFEST_PARSED, () => {
        networkRetryCount = 0;
        clearNetworkRetryTimer();
        dispatchAction(readyAction());
      });

      hls.on(window.Hls.Events.FRAG_LOADED, (_evt, data) => {
        networkRetryCount = 0;
        clearNetworkRetryTimer();
        const frag = data?.frag;
        const stats = data?.frag?.stats || data?.stats;
        if (frag && Number.isFinite(frag.sn)) {
          lastFragSn = frag.sn;
        }
        if (stats && stats.loading && Number.isFinite(stats.loading.end) && Number.isFinite(stats.loading.start)) {
          lastFragLoadMs = Math.max(0, stats.loading.end - stats.loading.start);
        }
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
          if (networkRetryCount >= MAX_NETWORK_RETRIES) {
            dispatchAction({
              type: 'VIDEO_ERROR',
              message: 'Playback error: stream network connection lost.',
              fatal: true,
            });
            return;
          }
          networkRetryCount += 1;
          const backoffMs = Math.min(16000, 1000 * 2 ** (networkRetryCount - 1));
          dispatchAction({
            type: 'VIDEO_ERROR',
            message: `Network stall, retrying (${networkRetryCount}/${MAX_NETWORK_RETRIES})\u2026`,
            fatal: false,
          });
          clearNetworkRetryTimer();
          const activeHls = hls;
          networkRetryTimer = window.setTimeout(() => {
            networkRetryTimer = 0;
            if (hls && hls === activeHls) {
              hls.startLoad();
            }
          }, backoffMs);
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
      engineName = 'Native HLS';
      video.src = hlsUrl;
      video.addEventListener(
        'loadedmetadata',
        () => {
          dispatchAction(readyAction());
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

  function getStats() {
    let level = null;
    if (hls && Array.isArray(hls.levels) && hls.levels.length > 0) {
      const idx = hls.currentLevel >= 0 ? hls.currentLevel : 0;
      level = hls.levels[idx] || hls.levels[0] || null;
    }
    const liveLatencySec =
      hls && Number.isFinite(hls.latency) && hls.latency >= 0
        ? hls.latency
        : null;
    return {
      engine: engineName,
      videoCodec: level?.videoCodec || level?.codecSet || '',
      audioCodec: level?.audioCodec || '',
      levelBitrate: level?.bitrate || 0,
      fps: level?.frameRate || 0,
      bandwidthEstimate: hls && Number.isFinite(hls.bandwidthEstimate) ? hls.bandwidthEstimate : 0,
      fragSn: lastFragSn,
      fragLoadMs: lastFragLoadMs,
      liveLatencySec,
    };
  }

  function restore(startPosition = -1, { autoPlay = true } = {}) {
    loadSource(currentUrl || cfg.hlsUrl, startPosition, { isRestore: true, autoPlay });
  }

  function destroy() {
    clearNetworkRetryTimer();
    networkRetryCount = 0;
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
    getStats,
    reloadOfflineManifest,
    restore,
    destroy,
  };
}
