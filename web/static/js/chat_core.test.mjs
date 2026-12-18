import { describe, it } from 'node:test';
import assert from 'node:assert/strict';

import {
  CHAT_OFFSET_MAX_MS,
  CHAT_OFFSET_MIN_MS,
  MAX_DOM_NODES,
  MAX_DOM_NODES_SCROLLED_UP,
  VodChatCore,
  applyChatOffsetMs,
  clampChatOffsetMs,
  clampChatWidthPx,
  computeAdjustedScrollTop,
  computeScrollTrimPlan,
  createChatTimeline,
  filterChatMessages,
  formatChatTime,
  isOwnMessage,
  mergeManifestEmotes,
  mergeSortedMessages,
  messageKey,
  normalizeUserId,
  resolveManifestUrl,
  safeUserColor,
  splitTextWithLinks,
} from './chat_core.js';

function msg(id, t, u = 'baj', m = 'LULE') {
  return { id, t, u, m };
}

describe('chat_core helpers', () => {
  it('generates strict dedup keys by id with fallback composite key when id is empty', () => {
    assert.equal(messageKey({ id: 'abc-1', t: 1000, u: 'a', m: 'hi' }), 'id:abc-1');
    assert.equal(messageKey({ id: '  abc-1  ', t: 2000, u: 'b', m: 'bye' }), 'id:abc-1');
    assert.equal(
      messageKey({ id: '', t: 1500, u: 'forsen_baj', m: 'forsenE' }),
      'fb:1500|forsen_baj|forsenE',
    );
    assert.equal(
      messageKey({ offset_ms: 2500, login: 'viewer', text: 'hello' }),
      'fb:2500|viewer|hello',
    );
  });

  it('clamps chat sidebar width and adapts username colors for light and dark themes', () => {
    assert.equal(clampChatWidthPx(120), 280);
    assert.equal(clampChatWidthPx(400), 400);
    assert.equal(clampChatWidthPx(900), 520);
    assert.equal(clampChatWidthPx('bad'), 352);

    // Bright yellow stays bright on dark mode, darkens cleanly on light mode.
    assert.equal(safeUserColor('#ffff00', 'baj', false), '#ffff00');
    const lightYellow = safeUserColor('#ffff00', 'baj', true);
    assert.match(lightYellow, /^#[0-9a-f]{6}$/);
    assert.notEqual(lightYellow, '#ffff00');
    // Dark purple remains readable as-is in light mode.
    assert.equal(safeUserColor('#4c1d95', 'baj', true), '#4c1d95');
  });

  it('merges sorted chunk and live messages while deduplicating by id and fallback key', () => {
    const chunk = [
      msg('m1', 1000, 'u1', 'one'),
      msg('m2', 2000, 'u2', 'two'),
      msg('', 2500, 'u3', 'no-id'),
    ];
    const live = [
      msg('m2', 2000, 'u2', 'two'), // duplicate by id
      msg('', 2500, 'u3', 'no-id'), // duplicate by composite fallback
      msg('m3', 2750, 'u4', 'three'),
      msg('m4', 3100, 'u5', 'four'),
    ];

    const merged = mergeSortedMessages(chunk, live);
    assert.deepEqual(
      merged.map((x) => `${x.id || 'noid'}@${x.t}`),
      ['m1@1000', 'm2@2000', 'noid@2500', 'm3@2750', 'm4@3100'],
    );
  });

  it('resolves manifest URL for early live streams even when chatManifestUrl is initially empty', () => {
    assert.equal(
      resolveManifestUrl({ isLive: true, archiveId: 'arch-123', chatManifestUrl: '' }),
      '/media/archives/arch-123/chat/manifest.json',
    );
    assert.equal(
      resolveManifestUrl({
        isLive: true,
        archiveId: 'arch-123',
        chatManifestUrl: '/media/custom/manifest.json',
      }),
      '/media/custom/manifest.json',
    );
    assert.equal(
      resolveManifestUrl({ isLive: false, archiveId: 'arch-123', chatManifestUrl: '' }),
      '',
    );
  });

  it('merges live-mirrored Twitch emotes into manifest and twitchEmoteById index', () => {
    const manifest = { emotes: {}, badges: {} };
    const byId = new Map();
    const added = mergeManifestEmotes(manifest, byId, {
      forsenE: {
        provider: 'twitch',
        url: '/media/assets/emotes/twitch/521050/2x.png',
        width: 56,
        height: 56,
        zero_width: false,
      },
    });
    assert.equal(added, 1);
    assert.equal(manifest.emotes.forsenE.url, '/media/assets/emotes/twitch/521050/2x.png');
    assert.equal(byId.get('521050')?.code, 'forsenE');
  });

  it('formats chat timestamps cleanly', () => {
    assert.equal(formatChatTime(0), '0:00');
    assert.equal(formatChatTime(65000), '1:05');
    assert.equal(formatChatTime(3661000), '1:01:01');
  });

  it('matches own chat messages strictly by immutable Twitch user-id, never by username string', () => {
    assert.equal(normalizeUserId(' 42 '), '42');
    assert.equal(normalizeUserId(42), '42');
    assert.equal(normalizeUserId(''), '');

    assert.equal(isOwnMessage({ uid: '42', u: 'OldName', m: 'hi' }, '42'), true);
    assert.equal(isOwnMessage({ user_id: '42', u: 'OldName', m: 'hi' }, ' 42 '), true);
    assert.equal(isOwnMessage({ uid: '99', u: 'Shiro836', m: 'hi' }, '42'), false);
    assert.equal(isOwnMessage({ u: 'Shiro836', m: 'no uid' }, '42'), false);
    assert.equal(isOwnMessage({ uid: '42', u: 'Shiro836', m: 'hi' }, ''), false);
  });

  it('filters chat messages by text and system message case-insensitively', () => {
    const msgs = [
      { id: '1', t: 1000, uid: '42', u: 'Shiro836', m: 'forsenE PogChamp' },
      { id: '2', t: 2000, uid: '42', u: 'Shiro836', m: 'hello chat' },
      { id: '3', t: 3000, uid: '42', u: 'Shiro836', m: '', sys: 'Shiro836 subscribed at Tier 1' },
    ];
    assert.equal(filterChatMessages(msgs, '').length, 3);
    assert.deepEqual(
      filterChatMessages(msgs, 'forsene').map((x) => x.id),
      ['1'],
    );
    assert.deepEqual(
      filterChatMessages(msgs, 'tier 1').map((x) => x.id),
      ['3'],
    );
  });
});

describe('ChatTimeline live SSE streaming & playhead sync', () => {
  it('holds SSE messages ahead of HLS playhead and releases them smoothly 1-by-1 at their exact offset', () => {
    const tl = createChatTimeline({ bucketMs: 300000 });
    // Initial chunk up to 100s.
    tl.setChunk(0, [msg('c1', 98000), msg('c2', 100000)]);

    // Playhead starts at 100.0s.
    const init = tl.advance(100000);
    assert.equal(init.mode, 'reset');
    assert.deepEqual(init.messages.map((m) => m.id), ['c1', 'c2']);

    // Live IRC arrives ~5s ahead of HLS video playhead.
    tl.ingestLiveMessages([
      msg('l1', 101200),
      msg('l2', 101850),
      msg('l3', 102400),
      msg('l4', 105000),
    ]);
    assert.equal(tl.hasPendingLiveAfter(100000), true);

    // At 101.0s: none of the future SSE messages are due yet.
    assert.equal(tl.advance(101000).mode, 'noop');

    // At 101.2s: ONLY l1 releases.
    const r1 = tl.advance(101200);
    assert.equal(r1.mode, 'append');
    assert.deepEqual(r1.messages.map((m) => m.id), ['l1']);

    // At 101.9s: ONLY l2 releases.
    const r2 = tl.advance(101900);
    assert.equal(r2.mode, 'append');
    assert.deepEqual(r2.messages.map((m) => m.id), ['l2']);

    // At 102.5s: ONLY l3 releases (l4 at 105.0s is still waiting!).
    const r3 = tl.advance(102500);
    assert.equal(r3.mode, 'append');
    assert.deepEqual(r3.messages.map((m) => m.id), ['l3']);
    assert.equal(tl.hasPendingLiveAfter(102500), true);

    // At 105.0s: l4 releases right on time.
    const r4 = tl.advance(105000);
    assert.equal(r4.mode, 'append');
    assert.deepEqual(r4.messages.map((m) => m.id), ['l4']);
    assert.equal(tl.hasPendingLiveAfter(105000), false);
  });

  it('releases immediately when SSE message offset is already <= currentTimeMs (ultra-low latency / clock skew)', () => {
    const tl = createChatTimeline({ bucketMs: 300000 });
    tl.setChunk(0, [msg('c1', 50000)]);
    tl.advance(52000);

    // SSE arrives with offset 51500ms while playhead is already at 52000ms.
    tl.ingestLiveMessages([msg('l-lowlat', 51500)]);
    const res = tl.advance(52000);
    assert.equal(res.mode, 'append');
    assert.deepEqual(res.messages.map((m) => m.id), ['l-lowlat']);
  });

  it('deduplicates strictly when MinIO tail chunk refreshes overlap with already-streamed SSE messages', () => {
    const tl = createChatTimeline({ bucketMs: 300000 });
    tl.setChunk(0, [msg('c1', 10000), msg('c2', 12000)]);
    tl.advance(12000);

    // Stream live SSE messages from 15s..18s.
    tl.ingestLiveMessages([msg('m3', 15000), msg('m4', 16500), msg('m5', 18000)]);
    const liveOut = tl.advance(18500);
    assert.deepEqual(liveOut.messages.map((m) => m.id), ['m3', 'm4', 'm5']);

    // Now the 20s MinIO tail flush updates chunk 0 with overlapping messages PLUS an older missed gap msg at 13s.
    tl.setChunk(0, [
      msg('c1', 10000),
      msg('c2', 12000),
      msg('older-gap', 13000), // older than highestRenderedMs (18000): must NOT append backwards at bottom!
      msg('m3', 15000),
      msg('m4', 16500),
      msg('m5', 18000),
      msg('m6', 19000),
    ]);

    // Advance to 19.5s: ONLY unseen forward message m6 appears (zero duplicates, zero backwards timestamp jump!).
    const afterRefresh = tl.advance(19500);
    assert.equal(afterRefresh.mode, 'append');
    assert.deepEqual(afterRefresh.messages.map((m) => m.id), ['m6']);
  });

  it('streams smoothly across a 5-minute chunk boundary even before the new chunk exists in MinIO', () => {
    const tl = createChatTimeline({ bucketMs: 300000 });
    tl.setChunk(0, [msg('c0-last', 298000)]);
    tl.advance(298500);

    // Live SSE delivers messages straddling the 300,000ms boundary before chunk 1 is flushed.
    tl.ingestLiveMessages([msg('b0', 299500), msg('b1', 300200), msg('b2', 301000)]);

    const r1 = tl.advance(299600);
    assert.equal(r1.mode, 'append');
    assert.deepEqual(r1.messages.map((m) => m.id), ['b0']);

    const r2 = tl.advance(300500);
    assert.equal(r2.mode, 'append');
    assert.equal(r2.targetChunkIdx, 1);
    assert.deepEqual(r2.messages.map((m) => m.id), ['b1']);

    const r3 = tl.advance(301200);
    assert.equal(r3.mode, 'append');
    assert.deepEqual(r3.messages.map((m) => m.id), ['b2']);
  });

  it('handles DVR rewind and return to live edge with zero duplicates and zero lost messages', () => {
    const tl = createChatTimeline({ bucketMs: 300000, seekContextCount: 10 });
    tl.setChunk(0, [
      msg('h1', 25000),
      msg('h2', 28000),
      msg('h3', 30000),
      msg('h4', 32000),
      msg('h5', 120000),
    ]);

    // Watching live at 125s.
    tl.ingestLiveMessages([msg('l1', 122000), msg('l2', 124000)]);
    const atLive = tl.advance(125000);
    assert.equal(atLive.mode, 'reset');
    assert.deepEqual(atLive.messages.map((m) => m.id), ['h1', 'h2', 'h3', 'h4', 'h5', 'l1', 'l2']);

    // DVR rewind to 30s!
    tl.markSeekReset();
    const rewound = tl.advance(30000);
    assert.equal(rewound.mode, 'reset');
    assert.deepEqual(rewound.messages.map((m) => m.id), ['h1', 'h2', 'h3']);

    // While user watches rewound DVR (30s -> 33s), new live SSE messages keep arriving at 130s..138s.
    tl.ingestLiveMessages([msg('l3', 130000), msg('l4', 135000), msg('l5', 138000)]);
    const dvrPlay = tl.advance(33000);
    assert.equal(dvrPlay.mode, 'append');
    assert.deepEqual(dvrPlay.messages.map((m) => m.id), ['h4']); // live 130s..138s MUST NOT leak into 33s!

    // User jumps back to LIVE edge (140s).
    tl.markSeekReset();
    const backAtLive = tl.advance(140000);
    assert.equal(backAtLive.mode, 'reset');
    assert.deepEqual(backAtLive.messages.map((m) => m.id), [
      'h1',
      'h2',
      'h3',
      'h4',
      'h5',
      'l1',
      'l2',
      'l3',
      'l4',
      'l5',
    ]);

    // Advancing slightly further emits nothing duplicated.
    assert.equal(tl.advance(140500).mode, 'noop');
  });

  it('works on brand-new live stream before chunk 0 exists in MinIO', () => {
    const tl = createChatTimeline({ bucketMs: 300000 });
    // Chunk 0 not loaded yet, no live messages yet -> waiting.
    assert.equal(tl.advance(2000).mode, 'waiting');

    // First live SSE message arrives at 2.1s.
    tl.ingestLiveMessages([msg('first-live', 2100)]);
    const res = tl.advance(2200);
    assert.equal(res.mode, 'reset');
    assert.deepEqual(res.messages.map((m) => m.id), ['first-live']);

    // Second live SSE message arrives at 2.5s.
    tl.ingestLiveMessages([msg('second-live', 2500)]);
    const res2 = tl.advance(2600);
    assert.equal(res2.mode, 'append');
    assert.deepEqual(res2.messages.map((m) => m.id), ['second-live']);
  });
});

describe('scroll-up drift preservation', () => {
  it('trims to MAX_DOM_NODES and pins bottom when user is at bottom', () => {
    const plan = computeScrollTrimPlan({
      isUserScrolledUp: false,
      currentNodeCount: MAX_DOM_NODES + 15,
    });
    assert.equal(plan.targetLimit, MAX_DOM_NODES);
    assert.equal(plan.trimCount, 15);
    assert.equal(plan.pinToBottom, true);
  });

  it('defers trimming while user is scrolled up until MAX_DOM_NODES_SCROLLED_UP safety cap', () => {
    const deferred = computeScrollTrimPlan({
      isUserScrolledUp: true,
      currentNodeCount: MAX_DOM_NODES + 80,
    });
    assert.equal(deferred.targetLimit, MAX_DOM_NODES_SCROLLED_UP);
    assert.equal(deferred.trimCount, 0);
    assert.equal(deferred.pinToBottom, false);

    const capped = computeScrollTrimPlan({
      isUserScrolledUp: true,
      currentNodeCount: MAX_DOM_NODES_SCROLLED_UP + 25,
    });
    assert.equal(capped.trimCount, 25);
    assert.equal(capped.pinToBottom, false);
  });

  it('preserves visual scroll anchor by subtracting trimmed top height from scrollTop', () => {
    // User is reading at scrollTop=620px; trimming oldest messages removes 180px from the top.
    const nextScrollTop = computeAdjustedScrollTop({
      scrollTop: 620,
      heightBeforeTrim: 4200,
      heightAfterTrim: 4020,
    });
    assert.equal(nextScrollTop, 440);

    // Clamps cleanly to 0 if removed height exceeds scrollTop.
    assert.equal(
      computeAdjustedScrollTop({
        scrollTop: 50,
        heightBeforeTrim: 2000,
        heightAfterTrim: 1800,
      }),
      0,
    );
  });

  it('exports VodChatCore namespace cleanly', () => {
    assert.equal(typeof VodChatCore.createChatTimeline, 'function');
    assert.equal(typeof VodChatCore.computeScrollTrimPlan, 'function');
    assert.equal(typeof VodChatCore.splitTextWithLinks, 'function');
    assert.equal(typeof VodChatCore.applyChatOffsetMs, 'function');
  });
});

describe('chat links and sync offset helpers', () => {
  it('splits safe http(s) URLs while stripping trailing punctuation and rejecting non-http schemes', () => {
    const segs = splitTextWithLinks('watch https://youtu.be/dQw4w9WgXcQ?t=10s, also http://example.com/a! javascript:alert(1)');
    assert.deepEqual(segs, [
      { type: 'text', value: 'watch ' },
      { type: 'link', value: 'https://youtu.be/dQw4w9WgXcQ?t=10s', href: 'https://youtu.be/dQw4w9WgXcQ?t=10s' },
      { type: 'text', value: ', also ' },
      { type: 'link', value: 'http://example.com/a', href: 'http://example.com/a' },
      { type: 'text', value: '! javascript:alert(1)' },
    ]);
    assert.deepEqual(splitTextWithLinks('plain text only'), [{ type: 'text', value: 'plain text only' }]);
    assert.deepEqual(splitTextWithLinks(''), []);
  });

  it('clamps and applies chat sync offset within [-10s, +10s] without going below 0', () => {
    assert.equal(clampChatOffsetMs(2500), 2500);
    assert.equal(clampChatOffsetMs(99999), CHAT_OFFSET_MAX_MS);
    assert.equal(clampChatOffsetMs(-99999), CHAT_OFFSET_MIN_MS);
    assert.equal(clampChatOffsetMs('bad'), 0);

    assert.equal(applyChatOffsetMs(15000, -3500), 11500);
    assert.equal(applyChatOffsetMs(2000, -5000), 0);
    assert.equal(applyChatOffsetMs(10000, 4000), 14000);
  });
});
