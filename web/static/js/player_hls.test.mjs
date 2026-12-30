import { describe, it } from 'node:test';
import assert from 'node:assert/strict';

import {
  DEFAULT_AUDIO_CODEC,
  buildHlsConfig,
  createHlsController,
} from './player_hls.js';

describe('player_hls buildHlsConfig', () => {
  it('declares AAC-LC (mp4a.40.2) as defaultAudioCodec for bare media playlists', () => {
    assert.equal(DEFAULT_AUDIO_CODEC, 'mp4a.40.2');

    const cfg = buildHlsConfig({ startPosition: 2525, isLive: false });
    assert.equal(cfg.defaultAudioCodec, 'mp4a.40.2');
    assert.equal(cfg.startPosition, 2525);
    assert.equal(cfg.maxBufferLength, 30);
    assert.equal(cfg.maxMaxBufferLength, 60);
    assert.equal(cfg.backBufferLength, 30);
    assert.equal(cfg.lowLatencyMode, false);
    assert.equal(cfg.xhrSetup, undefined);
  });

  it('sets no-cache header only on playlist requests when live', () => {
    const cfg = buildHlsConfig({ startPosition: -1, isLive: true });
    assert.equal(cfg.defaultAudioCodec, 'mp4a.40.2');
    assert.equal(typeof cfg.xhrSetup, 'function');

    const headers = [];
    const fakeXhr = {
      setRequestHeader(k, v) {
        headers.push([k, v]);
      },
    };

    cfg.xhrSetup(fakeXhr, '/media/archives/abc/h264/playlist.m3u8');
    assert.deepEqual(headers, [['Cache-Control', 'no-cache']]);

    headers.length = 0;
    cfg.xhrSetup(fakeXhr, '/media/archives/abc/h264/seg_000252.ts');
    assert.deepEqual(headers, []);
  });
});

describe('player_hls createHlsController', () => {
  it('passes defaultAudioCodec mp4a.40.2 to Hls on initial load and bfcache restore', () => {
    const createdConfigs = [];
    class FakeHls {
      static isSupported() {
        return true;
      }
      static Events = {
        MANIFEST_PARSED: 'MANIFEST_PARSED',
        FRAG_LOADED: 'FRAG_LOADED',
        LEVEL_UPDATED: 'LEVEL_UPDATED',
        ERROR: 'ERROR',
      };
      static ErrorTypes = {
        NETWORK_ERROR: 'NETWORK_ERROR',
        MEDIA_ERROR: 'MEDIA_ERROR',
      };
      constructor(config) {
        this.config = config;
        createdConfigs.push(config);
      }
      loadSource() {}
      attachMedia() {}
      on() {}
      destroy() {}
    }

    const prevWindow = globalThis.window;
    globalThis.window = {
      Hls: FakeHls,
      setTimeout: globalThis.setTimeout,
      clearTimeout: globalThis.clearTimeout,
    };
    try {
      const fakeVideo = {
        addEventListener() {},
        canPlayType() {
          return '';
        },
      };
      const ctrl = createHlsController({
        video: fakeVideo,
        cfg: {
          hlsUrl: '/media/archives/test/h264/playlist.m3u8',
          activeCodec: 'h264',
          isLive: false,
        },
        controller: { getState: () => ({ durationSec: 0 }) },
        initialStartPosition: 2525,
        dispatchAction() {},
        onDurationUpdated() {},
      });

      assert.equal(createdConfigs.length, 1);
      assert.equal(createdConfigs[0].defaultAudioCodec, 'mp4a.40.2');
      assert.equal(createdConfigs[0].startPosition, 2525);

      ctrl.restore(2565, { autoPlay: true });
      assert.equal(createdConfigs.length, 2);
      assert.equal(createdConfigs[1].defaultAudioCodec, 'mp4a.40.2');
      assert.equal(createdConfigs[1].startPosition, 2565);

      ctrl.destroy();
    } finally {
      if (prevWindow === undefined) {
        delete globalThis.window;
      } else {
        globalThis.window = prevWindow;
      }
    }
  });
});
