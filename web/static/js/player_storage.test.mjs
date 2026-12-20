import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';

import {
  MAX_RESUME_ENTRIES,
  clearResumePosition,
  loadResumePosition,
  saveResumePosition,
} from './player_storage.js';
import {
  VOD_EVENTS,
  formatCompactDuration,
  formatHMS,
  parseTimeToMS,
} from './vod_shared.js';

function createMemoryStorage() {
  const map = new Map();
  return {
    get length() {
      return map.size;
    },
    key(index) {
      return Array.from(map.keys())[index] ?? null;
    },
    getItem(k) {
      return map.has(k) ? map.get(k) : null;
    },
    setItem(k, v) {
      map.set(String(k), String(v));
    },
    removeItem(k) {
      map.delete(String(k));
    },
    clear() {
      map.clear();
    },
    _keys() {
      return Array.from(map.keys());
    },
  };
}

describe('vod_shared time helpers and event constants', () => {
  it('formats HMS and compact durations accurately', () => {
    assert.equal(formatHMS(0), '00:00:00');
    assert.equal(formatHMS(3661000), '01:01:01');
    assert.equal(formatCompactDuration(45000), '45s');
    assert.equal(formatCompactDuration(125000), '2m 05s');
    assert.equal(formatCompactDuration(3665000), '1h 1m 5s');
  });

  it('parses HH:MM:SS, MM:SS, and seconds strings', () => {
    assert.equal(parseTimeToMS('01:02:03'), 3723000);
    assert.equal(parseTimeToMS('02:30'), 150000);
    assert.equal(parseTimeToMS('42.5'), 42500);
    assert.equal(parseTimeToMS('bad'), null);
    assert.equal(parseTimeToMS(''), null);
  });

  it('exposes frozen canonical event names', () => {
    assert.equal(VOD_EVENTS.TIMEUPDATE, 'vod:timeupdate');
    assert.equal(VOD_EVENTS.SEEKED, 'vod:seeked');
    assert.equal(VOD_EVENTS.SEEKTO, 'vod:seekto');
    assert.ok(Object.isFrozen(VOD_EVENTS));
  });
});

describe('player_storage resume position LRU cap', () => {
  let mem;

  beforeEach(() => {
    mem = createMemoryStorage();
    globalThis.localStorage = mem;
  });

  it('evicts oldest resume keys once MAX_RESUME_ENTRIES is exceeded', () => {
    for (let i = 0; i < MAX_RESUME_ENTRIES + 12; i += 1) {
      saveResumePosition(`vod-${i}`, 120 + i, 3600);
    }

    const posKeys = mem._keys().filter((k) => k.startsWith('forsen_vods_pos:'));
    assert.equal(posKeys.length, MAX_RESUME_ENTRIES);

    for (let i = 0; i < 12; i += 1) {
      assert.equal(loadResumePosition(`vod-${i}`, 3600), null);
    }
    for (let i = 12; i < MAX_RESUME_ENTRIES + 12; i += 1) {
      assert.equal(loadResumePosition(`vod-${i}`, 3600), 120 + i);
    }
  });

  it('refreshes recency on re-save and prunes legacy untracked keys', () => {
    mem.setItem('forsen_vods_pos:legacy-old', '200');
    for (let i = 0; i < MAX_RESUME_ENTRIES; i += 1) {
      saveResumePosition(`vod-${i}`, 100 + i, 3600);
    }
    assert.equal(loadResumePosition('legacy-old', 3600), null);

    // Touch vod-0 so it becomes newest, then add one more VOD: vod-1 should be evicted, not vod-0.
    saveResumePosition('vod-0', 500, 3600);
    saveResumePosition('vod-extra', 600, 3600);
    assert.equal(loadResumePosition('vod-0', 3600), 500);
    assert.equal(loadResumePosition('vod-1', 3600), null);
    assert.equal(loadResumePosition('vod-extra', 3600), 600);

    clearResumePosition('vod-extra');
    assert.equal(loadResumePosition('vod-extra', 3600), null);
  });
});
