// Live Stats for Nerds HUD controller for the BAJ VODS video player.
// Polls <video> playback quality and HLS.js telemetry at 1Hz only while visible.

export function createStatsController({ core, video, cfg, getHlsStats, elements }) {
  const {
    overlay,
    toggleBtn,
    closeBtn,
    resolutionEl,
    viewportEl,
    codecsEl,
    droppedEl,
    bufferEl,
    bandwidthEl,
    speedEl,
    streamEl,
    archiveEl,
  } = elements;

  let timer = null;

  function isOpen() {
    return Boolean(overlay && !overlay.hidden);
  }

  function render() {
    if (!overlay) return;
    const hlsStats = (typeof getHlsStats === 'function' ? getHlsStats() : null) || {};

    if (resolutionEl) {
      const w = video.videoWidth || 0;
      const h = video.videoHeight || 0;
      const fps = Number.isFinite(hlsStats.fps) && hlsStats.fps > 0 ? Math.round(hlsStats.fps) : 0;
      if (w > 0 && h > 0) {
        resolutionEl.textContent = fps > 0 ? `${w} \u00d7 ${h} @ ${fps}fps` : `${w} \u00d7 ${h}`;
      } else {
        resolutionEl.textContent = '\u2014';
      }
    }

    if (viewportEl) {
      const cw = Math.round(video.clientWidth || 0);
      const ch = Math.round(video.clientHeight || 0);
      const dpr = Number.isFinite(window.devicePixelRatio) ? window.devicePixelRatio : 1;
      if (cw > 0 && ch > 0) {
        const dprNote = dpr > 1.01 ? ` (${dpr.toFixed(dpr % 1 === 0 ? 0 : 2)}x)` : '';
        viewportEl.textContent = `${cw} \u00d7 ${ch}${dprNote}`;
      } else {
        viewportEl.textContent = '\u2014';
      }
    }

    if (codecsEl) {
      const parts = [];
      if (hlsStats.videoCodec) parts.push(hlsStats.videoCodec);
      if (hlsStats.audioCodec) parts.push(hlsStats.audioCodec);
      if (parts.length > 0) {
        codecsEl.textContent = parts.join(' / ');
      } else if (cfg.activeCodec) {
        codecsEl.textContent = String(cfg.activeCodec).toUpperCase();
      } else {
        codecsEl.textContent = '\u2014';
      }
    }

    if (droppedEl) {
      if (typeof video.getVideoPlaybackQuality === 'function') {
        const q = video.getVideoPlaybackQuality();
        const dropped = Number(q.droppedVideoFrames) || 0;
        const total = Number(q.totalVideoFrames) || 0;
        const pct = total > 0 ? ((dropped / total) * 100).toFixed(1) : '0.0';
        droppedEl.textContent = `${dropped.toLocaleString()} / ${total.toLocaleString()} (${pct}%)`;
      } else {
        droppedEl.textContent = 'Unavailable';
      }
    }

    if (bufferEl) {
      const fwdSec = core.computeForwardBufferSec(video.buffered, video.currentTime || 0);
      bufferEl.textContent = `${fwdSec.toFixed(1)} s`;
    }

    if (bandwidthEl) {
      const est = core.formatBitrate(hlsStats.bandwidthEstimate);
      const streamBr = core.formatBitrate(hlsStats.levelBitrate);
      if (est !== '\u2014' && streamBr !== '\u2014') {
        bandwidthEl.textContent = `${est} (stream ${streamBr})`;
      } else if (est !== '\u2014') {
        bandwidthEl.textContent = est;
      } else {
        bandwidthEl.textContent = streamBr;
      }
    }

    if (speedEl) {
      const rate = Number.isFinite(video.playbackRate) ? video.playbackRate : 1;
      speedEl.textContent = `${rate}x`;
    }

    if (streamEl) {
      const engine = hlsStats.engine || 'HLS';
      const detail = [];
      if (cfg.isLive && Number.isFinite(hlsStats.liveLatencySec) && hlsStats.liveLatencySec >= 0) {
        detail.push(`${hlsStats.liveLatencySec.toFixed(1)}s latency`);
      } else if (Number.isFinite(hlsStats.fragSn)) {
        const ms = Number.isFinite(hlsStats.fragLoadMs) ? ` (${Math.round(hlsStats.fragLoadMs)} ms)` : '';
        detail.push(`seg #${hlsStats.fragSn}${ms}`);
      }
      streamEl.textContent = detail.length > 0 ? `${engine} \u00b7 ${detail.join(' \u00b7 ')}` : engine;
    }

    if (archiveEl) {
      const id = String(cfg.archiveId || '');
      archiveEl.textContent = id ? id.slice(0, 8) : '\u2014';
    }
  }

  function setOpen(open) {
    if (!overlay) return;
    const next = Boolean(open);
    overlay.hidden = !next;
    toggleBtn?.setAttribute('aria-pressed', String(next));
    window.clearInterval(timer);
    timer = null;
    if (next) {
      render();
      timer = window.setInterval(render, 1000);
    }
  }

  function toggle() {
    setOpen(!isOpen());
  }

  function destroy() {
    window.clearInterval(timer);
    timer = null;
  }

  closeBtn?.addEventListener('click', (evt) => {
    setOpen(false);
    if (evt.detail > 0) closeBtn.blur();
  });

  return {
    isOpen,
    setOpen,
    toggle,
    render,
    destroy,
  };
}
