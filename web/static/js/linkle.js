import {
  assignWire,
  buildSessionURL,
  buildTimelineTicks,
  clampDay,
  clearWireDraft,
  computeDropIndexFromMidpoints,
  createKeypadDraft,
  createWireState,
  dayOffsetToISO,
  diffBoardViews,
  formatSharePct,
  inferRoundOutcome,
  isWireComplete,
  moveOrderItem,
  reorderUnlockedToSlot,
  resolveActiveClueTab,
  resolveToastVariant,
  swapOrderItems,
  toggleKeypadCode,
} from './linkle_core.js';

import {
  animateCableDraw,
  animateCableRetract,
  animateClueUnlock,
  animateLockPulse,
  animateRevealEnter,
  animateRowReveal,
  animateScoreCount,
  animateScoreDelta,
  animateShake,
  animateTilePop,
  animateTimelineReveal,
  animateWinPop,
  flipReorder,
  prefersReducedMotion,
} from './linkle_fx.js';

const SVG_NS = 'http://www.w3.org/2000/svg';

const DEFAULT_BOARD_HINTS = {
  timeline: 'Drag the slider or use -1d / +1d, then guess.',
  cards: 'Pick one of the 8 links below.',
  wire: 'Click A–D or drag a port to connect a card.',
  keypad: 'Pick 3 emotes · Enter submits, Backspace removes.',
  order: 'Drag grips, click Swap, or use arrows to reorder.',
};

/* ============================================================================
   1. Safe Zero-XSS DOM & SVG Helpers
   ============================================================================ */

function el(tag, props = null, ...children) {
  const node = document.createElement(tag);
  if (props) {
    for (const [k, v] of Object.entries(props)) {
      if (v === undefined || v === null || v === false) continue;
      if (k === 'className') {
        node.className = v;
      } else if (k === 'text') {
        node.textContent = String(v);
      } else if (k === 'dataset' && typeof v === 'object') {
        for (const [dk, dv] of Object.entries(v)) {
          if (dv !== undefined && dv !== null) {
            node.dataset[dk] = String(dv);
          }
        }
      } else if (k === 'hidden') {
        node.toggleAttribute('hidden', Boolean(v));
      } else if (k === 'disabled') {
        node.disabled = Boolean(v);
      } else if (k === 'style' && typeof v === 'object') {
        for (const [sk, sv] of Object.entries(v)) {
          if (sv !== undefined && sv !== null) {
            node.style.setProperty(sk, String(sv));
          }
        }
      } else if (v === true) {
        node.setAttribute(k, '');
      } else {
        node.setAttribute(k, String(v));
      }
    }
  }
  for (const child of children) {
    if (child === undefined || child === null || child === false) continue;
    node.append(child);
  }
  return node;
}

function svgEl(tag, attrs = null, ...children) {
  const node = document.createElementNS(SVG_NS, tag);
  if (attrs) {
    for (const [k, v] of Object.entries(attrs)) {
      if (v === undefined || v === null || v === false) continue;
      if (k === 'hidden') {
        node.toggleAttribute('hidden', Boolean(v));
      } else {
        node.setAttribute(k, String(v));
      }
    }
  }
  for (const child of children) {
    if (child) node.append(child);
  }
  return node;
}

function iconUnlock(size = 11) {
  return svgEl(
    'svg',
    { width: size, height: size, viewBox: '0 0 16 16', fill: 'none', 'aria-hidden': 'true' },
    svgEl('rect', { x: '3', y: '7.5', width: '10', height: '6.5', rx: '1.5', stroke: 'currentColor', 'stroke-width': '1.6' }),
    svgEl('path', {
      d: 'M5.5 7.5V5.25C5.5 3.73 6.62 2.5 8 2.5C9.08 2.5 10 3.24 10.35 4.25',
      stroke: 'currentColor',
      'stroke-width': '1.6',
      'stroke-linecap': 'round',
    })
  );
}

function iconExternal(size = 11) {
  return svgEl(
    'svg',
    { width: size, height: size, viewBox: '0 0 12 12', fill: 'none', 'aria-hidden': 'true' },
    svgEl('path', {
      d: 'M3.5 8.5L8.5 3.5M8.5 3.5H4.5M8.5 3.5V7.5',
      stroke: 'currentColor',
      'stroke-width': '1.5',
      'stroke-linecap': 'round',
      'stroke-linejoin': 'round',
    })
  );
}

function iconArrowUp(size = 13) {
  return svgEl(
    'svg',
    { width: size, height: size, viewBox: '0 0 16 16', fill: 'none', 'aria-hidden': 'true' },
    svgEl('path', {
      d: 'M3.5 10L8 5.5L12.5 10',
      stroke: 'currentColor',
      'stroke-width': '1.75',
      'stroke-linecap': 'round',
      'stroke-linejoin': 'round',
    })
  );
}

function iconArrowDown(size = 13) {
  return svgEl(
    'svg',
    { width: size, height: size, viewBox: '0 0 16 16', fill: 'none', 'aria-hidden': 'true' },
    svgEl('path', {
      d: 'M3.5 6L8 10.5L12.5 6',
      stroke: 'currentColor',
      'stroke-width': '1.75',
      'stroke-linecap': 'round',
      'stroke-linejoin': 'round',
    })
  );
}

function iconGrip() {
  return svgEl(
    'svg',
    { width: 12, height: 16, viewBox: '0 0 12 16', fill: 'currentColor', 'aria-hidden': 'true' },
    svgEl('circle', { cx: '3.5', cy: '3.5', r: '1.15' }),
    svgEl('circle', { cx: '8.5', cy: '3.5', r: '1.15' }),
    svgEl('circle', { cx: '3.5', cy: '8', r: '1.15' }),
    svgEl('circle', { cx: '8.5', cy: '8', r: '1.15' }),
    svgEl('circle', { cx: '3.5', cy: '12.5', r: '1.15' }),
    svgEl('circle', { cx: '8.5', cy: '12.5', r: '1.15' })
  );
}

function cssEscape(val) {
  if (typeof CSS !== 'undefined' && typeof CSS.escape === 'function') {
    return CSS.escape(String(val));
  }
  return String(val).replace(/["\\]/g, '\\$&');
}

function syncAudioSource(audioEl, nextSrc) {
  if (!audioEl || !nextSrc) return;
  const current = audioEl.getAttribute('src') || '';
  if (current === nextSrc) return;
  audioEl.src = nextSrc;
}

function buildEmoteBars(emotes, compact = false) {
  const ul = el('ul', { className: compact ? 'linkle-emote-bars is-compact' : 'linkle-emote-bars' });
  for (const item of emotes || []) {
    const idWrap = el('div', { className: 'linkle-emote-bar-id' });
    if (item.asset_url) {
      idWrap.append(el('img', { className: 'linkle-emote', src: item.asset_url, alt: item.code || '', loading: 'lazy' }));
    }
    idWrap.append(el('span', { className: 'linkle-emote-code', text: item.code || '' }));

    const pct = formatSharePct(item.share);
    let metricText = pct;
    if (!metricText) {
      if (item.unique_users > 0) metricText = String(item.unique_users);
      else if (item.lift > 0) metricText = `${Number(item.lift).toFixed(1)}x`;
    }

    ul.append(
      el(
        'li',
        { className: 'linkle-emote-bar-row' },
        idWrap,
        el(
          'div',
          { className: 'linkle-emote-track', 'aria-hidden': 'true' },
          el('div', {
            className: 'linkle-emote-fill',
            style: { '--share': Number(item.share || 0).toFixed(4) },
          })
        ),
        el('span', {
          className: 'linkle-emote-pct tabular-nums',
          dataset: item.share ? { share: Number(item.share).toFixed(4) } : undefined,
          text: metricText,
        })
      )
    );
  }
  return ul;
}

function buildChatFeed(messages, label = '', compact = false) {
  const feed = el('div', {
    className: compact ? 'linkle-chat-feed is-compact' : 'linkle-chat-feed',
    role: 'log',
    'aria-label': label || 'Chat burst',
  });
  for (const msg of messages || []) {
    const tokensEl = el('span', { className: 'linkle-chat-tokens' });
    for (const tok of msg.tokens || []) {
      if (tok.masked) {
        tokensEl.append(el('span', { className: 'linkle-redacted', 'aria-label': 'redacted' }));
      } else if (tok.emote_url) {
        tokensEl.append(
          el('img', {
            className: 'linkle-chat-emote',
            src: tok.emote_url,
            alt: tok.emote || '',
            title: tok.emote || '',
            loading: 'lazy',
          })
        );
      } else if (tok.emote) {
        tokensEl.append(el('span', { className: 'linkle-chat-emote-text', text: tok.emote }));
      } else if (tok.text) {
        tokensEl.append(el('span', { text: tok.text }));
      }
    }
    const userEl = el('span', {
      className: 'linkle-chat-user',
      text: msg.user || '',
    });
    userEl.style.color = msg.color || 'var(--color-accent)';
    feed.append(
      el('div', { className: 'linkle-chat-line' }, userEl, el('span', { className: 'linkle-chat-sep', text: ':' }), tokensEl)
    );
  }
  return feed;
}

/**
 * Matches SSR `game_clue_content` template structure cleanly (zero innerHTML).
 * Pass `{ inlineAudio: true }` for WireGrid dossiers that do not have a separate audio dock.
 */
function buildClueContent(clue, { inlineAudio = false } = {}) {
  const kind = clue.kind || '';

  if (kind === 'link_card' || kind === 'chapter_card') {
    const card = el('div', {
      className: kind === 'chapter_card' ? 'linkle-clue-entity-card is-chapter' : 'linkle-clue-entity-card',
    });
    if (clue.asset_url) {
      card.append(el('img', { className: 'linkle-clue-thumb', src: clue.asset_url, alt: '', loading: 'lazy' }));
    }
    const meta = el('div', { className: 'linkle-clue-entity-meta' });
    if (clue.title) meta.append(el('div', { className: 'linkle-clue-entity-title', text: clue.title }));
    if (clue.subtitle) meta.append(el('div', { className: 'linkle-clue-entity-sub', text: clue.subtitle }));
    if (clue.meta_line) meta.append(el('div', { className: 'linkle-clue-entity-info tabular-nums', text: clue.meta_line }));
    card.append(meta);
    return card;
  }

  if (kind === 'emote_profile') {
    return buildEmoteBars(clue.emotes, false);
  }

  if (kind === 'chat_burst') {
    return buildChatFeed(clue.chat, clue.label, false);
  }

  if (kind === 'cam_crop' || kind === 'yt_logo_crop' || kind === 'player_frame' || kind === 'thumb_crop') {
    const fig = el('figure', { className: `linkle-media-frame is-${kind}` });
    if (clue.asset_url) {
      fig.append(el('img', { className: 'linkle-clue-img', src: clue.asset_url, alt: clue.label || '', loading: 'lazy' }));
    }
    if (clue.meta_line) {
      fig.append(el('figcaption', { className: 'linkle-media-caption tabular-nums', text: clue.meta_line }));
    }
    return fig;
  }

  if (kind === 'audio_slice') {
    if (inlineAudio) {
      return el(
        'div',
        { className: 'linkle-audio-wrap' },
        clue.audio_url
          ? el('audio', {
              className: 'linkle-audio',
              controls: true,
              preload: 'metadata',
              dataset: { clueAudioId: clue.id || '' },
              src: clue.audio_url,
            })
          : null,
        clue.meta_line ? el('p', { className: 'linkle-meta-line', text: clue.meta_line }) : null
      );
    }
    return el(
      'div',
      { className: 'linkle-audio-panel-note' },
      el('span', { className: 'linkle-clue-label', text: clue.label || '' }),
      clue.meta_line ? el('p', { className: 'linkle-meta-line', text: clue.meta_line }) : null
    );
  }

  const metaCard = el('div', { className: 'linkle-meta-card' });
  if (clue.title) metaCard.append(el('div', { className: 'linkle-clue-entity-title', text: clue.title }));
  if (clue.subtitle) metaCard.append(el('div', { className: 'linkle-clue-entity-sub', text: clue.subtitle }));
  if (clue.meta_line) metaCard.append(el('div', { className: 'linkle-meta-pill tabular-nums', text: clue.meta_line }));
  return metaCard;
}

function hydrateEmoteShares(root) {
  if (!root || !root.querySelectorAll) return;
  for (const node of root.querySelectorAll('[data-share]')) {
    const pct = formatSharePct(node.dataset.share);
    if (pct) node.textContent = pct;
  }
}

/* ============================================================================
   2. Shared Clue Deck Controller (Timeline & Cards)
   ============================================================================ */

class ClueDeckController {
  constructor(stageRoot, arena) {
    this.root = stageRoot;
    this.arena = arena;
    this.activeTabID = '';
    this.bindEvents();
  }

  getDeck() {
    return this.root.querySelector('[data-clue-deck]');
  }

  bindEvents() {
    this.root.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;

      const tabBtn = target.closest('[data-clue-tab]');
      if (tabBtn && this.root.contains(tabBtn) && !tabBtn.disabled) {
        if (tabBtn.matches('[data-action="unlock-clue"]')) return;
        const clueId = tabBtn.dataset.clueTab || '';
        if (clueId) {
          this.setActiveTab(clueId, true);
        }
      }
    });
  }

  init(view) {
    const deck = this.getDeck();
    if (!deck || !view) return;
    const clues = Array.isArray(view.clues) ? view.clues : [];
    const secondaryClues = clues.slice(1);
    const activeBtn = deck.querySelector('[data-clue-tab].is-active, [data-clue-tab][aria-selected="true"]');
    const initialID = activeBtn ? activeBtn.dataset.clueTab || '' : '';
    this.activeTabID = resolveActiveClueTab(secondaryClues, initialID, []);
    this.applyTabVisibility(deck, false);
    hydrateEmoteShares(deck);
  }

  setActiveTab(clueId, animate = false) {
    const deck = this.getDeck();
    if (!deck || !clueId) return;
    this.activeTabID = clueId;
    this.applyTabVisibility(deck, animate);
  }

  applyTabVisibility(deck, animate = false) {
    for (const btn of deck.querySelectorAll('[data-clue-tab]')) {
      const id = btn.dataset.clueTab || '';
      const isSelected = Boolean(id && id === this.activeTabID);
      btn.classList.toggle('is-active', isSelected);
      btn.setAttribute('aria-selected', isSelected ? 'true' : 'false');
    }
    for (const panel of deck.querySelectorAll('[data-clue-panel]')) {
      const id = panel.dataset.cluePanel || '';
      const shouldShow = Boolean(id && id === this.activeTabID);
      const wasHidden = panel.hasAttribute('hidden');
      panel.toggleAttribute('hidden', !shouldShow);
      if (animate && shouldShow && wasHidden) {
        animateTilePop(panel);
      }
    }
    const emptyHint = deck.querySelector('[data-clue-empty-hint]');
    if (emptyHint) {
      emptyHint.toggleAttribute('hidden', Boolean(this.activeTabID));
    }
  }

  reconcile(view, effect = {}) {
    const deck = this.getDeck();
    if (!deck || !view) return;

    const clues = Array.isArray(view.clues) ? view.clues : [];
    const isDual = deck.classList.contains('is-dual');
    const isActive = view.status === 'active' && !view.round_revealed;

    // 1. Pinned Clue 1 ([data-pinned-clue])
    const pinnedEl = deck.querySelector('[data-pinned-clue]');
    if (pinnedEl && (effect.round_changed || pinnedEl.childElementCount === 0) && clues[0] && !clues[0].locked) {
      const c0 = clues[0];
      pinnedEl.replaceChildren(
        isDual ? el('div', { className: 'linkle-pane-kicker', text: c0.label || '' }) : null,
        buildClueContent(c0)
      );
    }

    // 2. Clue Tabs (never overwrite the Skip action wrapper in dual mode!)
    const tabsHost = deck.querySelector('.linkle-clue-stepper-tabs') || deck.querySelector('[data-clue-tabs]');
    if (tabsHost) {
      const firstLockedIdx = clues.findIndex((c, i) => i > 0 && c && c.locked);
      const tabNodes = [];

      if (isDual && clues[0]) {
        tabNodes.push(
          el(
            'span',
            { className: 'linkle-clue-tab is-pinned is-unlocked', dataset: { cluePinned: clues[0].id } },
            el('span', { className: 'linkle-clue-tab-num tabular-nums', text: '1.' }),
            el('span', { text: clues[0].label || 'Clue 1' })
          )
        );
      }

      for (let i = 1; i < clues.length; i++) {
        const c = clues[i];
        if (!c) continue;
        if (!c.locked) {
          tabNodes.push(
            el(
              'button',
              {
                type: 'button',
                className: 'linkle-clue-tab is-unlocked',
                role: 'tab',
                'aria-selected': 'false',
                dataset: { clueTab: c.id },
              },
              el('span', { className: 'linkle-clue-tab-num tabular-nums', text: `${i + 1}.` }),
              el('span', { text: c.label || `Clue ${i + 1}` })
            )
          );
        } else if (!isDual && i === firstLockedIdx && view.can_unlock_clue && isActive) {
          const label = c.cost > 0 ? `Unlock ${c.label} (-${c.cost})` : `Unlock ${c.label}`;
          tabNodes.push(
            el(
              'button',
              {
                type: 'button',
                className: 'linkle-clue-tab is-next-unlock',
                dataset: { action: 'unlock-clue', clueId: c.id },
              },
              iconUnlock(11),
              el('span', { text: label })
            )
          );
        } else {
          tabNodes.push(
            el(
              'span',
              {
                className: 'linkle-clue-tab is-locked',
                dataset: { clueLocked: c.id },
                'aria-label': `${c.label || `Clue ${i + 1}`} locked`,
              },
              el('span', { className: 'linkle-clue-tab-num tabular-nums', text: `${i + 1}.` }),
              el('span', { text: c.label || `Clue ${i + 1}` }),
              !isDual && c.cost > 0 ? el('span', { className: 'linkle-clue-tab-cost tabular-nums', text: `-${c.cost}` }) : null
            )
          );
        }
      }

      tabsHost.replaceChildren(...tabNodes);
    }

    // 3. Secondary Clue Panels (preserve [data-clue-empty-hint] & [data-clue-audio-dock]!)
    const panelsHost = deck.querySelector('[data-clue-panels]');
    if (panelsHost) {
      const emptyHint = panelsHost.querySelector('[data-clue-empty-hint]');
      const audioDock = panelsHost.querySelector('[data-clue-audio-dock]');

      if (effect.round_changed) {
        for (const oldPanel of Array.from(panelsHost.querySelectorAll('[data-clue-panel]'))) {
          oldPanel.remove();
        }
        const anchor = emptyHint || audioDock || null;
        for (let i = 1; i < clues.length; i++) {
          const c = clues[i];
          if (!c) continue;
          const panel = el('div', {
            className: `linkle-clue-panel is-${c.kind || 'meta'}`,
            role: 'tabpanel',
            dataset: { cluePanel: c.id },
            hidden: true,
          });
          if (!c.locked) {
            if (isDual) panel.append(el('div', { className: 'linkle-pane-kicker', text: c.label || '' }));
            panel.append(buildClueContent(c));
          }
          panelsHost.insertBefore(panel, anchor);
        }
      } else {
        const anchor = emptyHint || audioDock || null;
        for (let i = 1; i < clues.length; i++) {
          const c = clues[i];
          if (!c || c.locked) continue;
          let panel = panelsHost.querySelector(`[data-clue-panel="${cssEscape(c.id)}"]`);
          if (!panel) {
            panel = el('div', {
              className: `linkle-clue-panel is-${c.kind || 'meta'}`,
              role: 'tabpanel',
              dataset: { cluePanel: c.id },
              hidden: true,
            });
            panelsHost.insertBefore(panel, anchor);
          }
          if (panel.childElementCount === 0) {
            if (isDual) panel.append(el('div', { className: 'linkle-pane-kicker', text: c.label || '' }));
            panel.append(buildClueContent(c));
          }
        }
      }

      // 5. Persistent Audio Dock (never detach/reset playing <audio> when src unchanged!)
      if (audioDock) {
        const audioClues = clues.filter((c) => c && c.kind === 'audio_slice');
        if (effect.round_changed) {
          let anyReady = false;
          audioDock.replaceChildren(
            ...audioClues.map((ac) => {
              const ready = !ac.locked && Boolean(ac.audio_url);
              if (ready) anyReady = true;
              const audioEl = el('audio', {
                className: 'linkle-audio',
                controls: true,
                preload: 'metadata',
                dataset: { clueAudioId: ac.id },
                ...(ready ? { src: ac.audio_url } : {}),
              });
              return el(
                'div',
                { className: 'linkle-clue-audio-slot', dataset: { clueAudioSlot: ac.id }, hidden: !ready },
                el('span', { className: 'linkle-clue-label', text: ac.label || 'Audio' }),
                audioEl
              );
            })
          );
          audioDock.toggleAttribute('hidden', !anyReady);
        } else {
          let anyVisible = false;
          for (const ac of audioClues) {
            const ready = !ac.locked && Boolean(ac.audio_url);
            let slot = audioDock.querySelector(`[data-clue-audio-slot="${cssEscape(ac.id)}"]`);
            if (!slot && ready) {
              slot = el(
                'div',
                { className: 'linkle-clue-audio-slot', dataset: { clueAudioSlot: ac.id } },
                el('span', { className: 'linkle-clue-label', text: ac.label || 'Audio' }),
                el('audio', {
                  className: 'linkle-audio',
                  controls: true,
                  preload: 'metadata',
                  dataset: { clueAudioId: ac.id },
                  src: ac.audio_url,
                })
              );
              audioDock.append(slot);
            } else if (slot) {
              slot.toggleAttribute('hidden', !ready);
              if (ready) {
                const audioEl = slot.querySelector(`audio[data-clue-audio-id="${cssEscape(ac.id)}"]`) || slot.querySelector('audio');
                if (audioEl) syncAudioSource(audioEl, ac.audio_url);
              }
            }
            if (ready) anyVisible = true;
          }
          audioDock.toggleAttribute('hidden', !anyVisible);
        }
      }
    }

    const unlockedIDs = Array.isArray(effect.unlocked_clue_ids) ? effect.unlocked_clue_ids : [];
    const secondaryClues = clues.slice(1);
    const prevActive = effect.round_changed ? '' : this.activeTabID;
    this.activeTabID = resolveActiveClueTab(secondaryClues, prevActive, unlockedIDs);
    this.applyTabVisibility(deck, unlockedIDs.length > 0);
    hydrateEmoteShares(deck);

    if (unlockedIDs.length > 0 && tabsHost) {
      for (const id of unlockedIDs) {
        const btn = tabsHost.querySelector(`[data-clue-tab="${cssEscape(id)}"]`);
        if (btn) {
          btn.classList.add('is-just-unlocked');
          animateClueUnlock(btn);
          window.setTimeout(() => {
            btn.classList.remove('is-just-unlocked');
          }, 1100);
        }
      }
    }
  }
}

/* ============================================================================
   3. TimelineController (ForsGuesser)
   ============================================================================ */

class TimelineController {
  constructor(board, arena) {
    this.board = board;
    this.arena = arena;
    this.clues = new ClueDeckController(arena.stage, arena);
    this.bindEvents();
  }

  init(view) {
    this.clues.init(view);
    this.syncSliderUI();
    if (view && (view.round_revealed || view.status !== 'active')) {
      this.applyRevealUI(view, false);
    }
  }

  bindEvents() {
    this.board.addEventListener('input', (event) => {
      const slider = event.target instanceof Element ? event.target.closest('[data-timeline-slider]') : null;
      if (!slider) return;
      this.syncSliderUI();
    });

    this.board.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;

      const nudgeBtn = target.closest('[data-timeline-nudge]');
      if (nudgeBtn && !nudgeBtn.disabled) {
        const slider = this.board.querySelector('[data-timeline-slider]');
        if (!slider || slider.disabled) return;
        const delta = Number(nudgeBtn.dataset.timelineNudge || 0);
        const nextVal = clampDay(Number(slider.value) + delta, slider.min, slider.max);
        slider.value = String(nextVal);
        this.syncSliderUI();
        return;
      }

      const submitBtn = target.closest('[data-action="submit-timeline"]');
      if (submitBtn && !submitBtn.disabled) {
        event.preventDefault();
        this.submitGuess(submitBtn);
      }
    });

    this.board.addEventListener('submit', (event) => {
      event.preventDefault();
      const submitBtn = this.board.querySelector('[data-action="submit-timeline"]');
      this.submitGuess(submitBtn);
    });
  }

  syncSliderUI() {
    const slider = this.board.querySelector('[data-timeline-slider]');
    if (!slider) return;
    const min = Number(slider.min || 0);
    const max = Number(slider.max || 0);
    const val = clampDay(slider.value, min, max);
    slider.value = String(val);
    slider.style.setProperty('--slider-min', String(min));
    slider.style.setProperty('--slider-max', String(max));
    slider.style.setProperty('--slider-val', String(val));

    const minDate = slider.dataset.minDate || this.arena.view?.timeline?.min_date || '';
    const iso = dayOffsetToISO(minDate, val);
    if (iso) {
      slider.setAttribute('aria-valuetext', iso);
      const readout = this.board.querySelector('[data-timeline-readout]');
      if (readout) readout.textContent = iso;
      const hiddenDate = this.board.querySelector('[data-timeline-date-input]');
      if (hiddenDate) hiddenDate.value = iso;
    }
  }

  renderTicks(view) {
    const ticksEl = this.board.querySelector('[data-timeline-ticks]');
    const slider = this.board.querySelector('[data-timeline-slider]');
    if (!ticksEl || !slider) return;
    const minDate = view?.timeline?.min_date || slider.dataset.minDate || '';
    const maxDay = Number(view?.timeline?.max_day ?? slider.max ?? 0);
    const ticks = buildTimelineTicks(minDate, maxDay, 5);
    ticksEl.replaceChildren(
      ...ticks.map((tick) => {
        const pct = maxDay > 0 ? (tick.day / maxDay) * 100 : 0;
        return el('span', {
          className: 'linkle-slider-tick',
          dataset: { day: tick.day },
          style: { '--tick-pct': `${pct.toFixed(2)}%` },
          text: tick.label,
        });
      })
    );
  }

  submitGuess(submitBtn) {
    const slider = this.board.querySelector('[data-timeline-slider]');
    if (!slider) return;
    const min = Number(slider.min || 0);
    const max = Number(slider.max || 0);
    const dayOffset = clampDay(slider.value, min, max);
    const minDate = slider.dataset.minDate || this.arena.view?.timeline?.min_date || '';
    const dateISO = dayOffsetToISO(minDate, dayOffset);
    this.arena.submitTurn(
      {
        kind: 'guess',
        day_offset: dayOffset,
        date_iso: dateISO,
      },
      submitBtn
    );
  }

  applyRevealUI(view, animate) {
    const reveal = view?.reveal;
    const slider = this.board.querySelector('[data-timeline-slider]');
    if (slider) slider.disabled = true;
    for (const btn of this.board.querySelectorAll('[data-timeline-nudge]')) {
      btn.disabled = true;
    }
    const activeActions = this.board.querySelector('[data-timeline-active-actions]');
    if (activeActions) activeActions.toggleAttribute('hidden', true);

    if (!reveal) return;
    if (reveal.guessed_date) {
      const readout = this.board.querySelector('[data-timeline-readout]');
      if (readout) readout.textContent = reveal.guessed_date;
    }

    const track = this.board.querySelector('.linkle-timeline-track-wrap') || this.board;
    if (animate) {
      animateTimelineReveal(track, reveal.guessed_pct, reveal.actual_pct);
    } else {
      const g = Math.max(0, Math.min(100, Number(reveal.guessed_pct || 0)));
      const a = Math.max(0, Math.min(100, Number(reveal.actual_pct || 0)));
      const startPct = Math.min(g, a);
      const spanPct = Math.abs(a - g);

      const guessPin = this.board.querySelector('[data-guess-pin]');
      const actualPin = this.board.querySelector('[data-actual-pin]');
      const deltaSpan = this.board.querySelector('[data-delta-span]');
      if (guessPin) {
        guessPin.style.setProperty('--pin-pct', `${g.toFixed(2)}%`);
        guessPin.style.setProperty('--pct', `${g.toFixed(2)}%`);
        guessPin.toggleAttribute('hidden', false);
      }
      if (actualPin) {
        actualPin.style.setProperty('--pin-pct', `${a.toFixed(2)}%`);
        actualPin.style.setProperty('--pct', `${a.toFixed(2)}%`);
        actualPin.toggleAttribute('hidden', false);
      }
      if (deltaSpan) {
        deltaSpan.style.setProperty('--guessed-pct', `${g.toFixed(2)}%`);
        deltaSpan.style.setProperty('--actual-pct', `${a.toFixed(2)}%`);
        deltaSpan.style.setProperty('--start-pct', `${startPct.toFixed(2)}%`);
        deltaSpan.style.setProperty('--span-pct', `${spanPct.toFixed(2)}%`);
        deltaSpan.toggleAttribute('hidden', false);
      }
    }

    const guessPin = this.board.querySelector('[data-guess-pin]');
    if (guessPin && reveal.guessed_date) guessPin.setAttribute('title', `Your guess: ${reveal.guessed_date}`);
    const actualPin = this.board.querySelector('[data-actual-pin]');
    if (actualPin && reveal.actual_date) actualPin.setAttribute('title', `Actual: ${reveal.actual_date}`);

    const summary = this.board.querySelector('[data-timeline-reveal-summary]');
    if (summary) {
      summary.toggleAttribute('hidden', false);

      const ptsEl = summary.querySelector('[data-timeline-reveal-pts]');
      if (ptsEl) ptsEl.textContent = `+${reveal.score ?? 0} pts`;

      const daysEl = summary.querySelector('[data-timeline-reveal-days]');
      if (daysEl) {
        const d = Number(reveal.days_off || 0);
        daysEl.textContent = d === 0 ? 'Exact day' : d === 1 ? '1 day off' : `${d} days off`;
      }

      const actualEl = summary.querySelector('[data-timeline-actual-date]');
      if (actualEl) actualEl.textContent = reveal.actual_date ? `Actual: ${reveal.actual_date}` : '';

      const watchEl = summary.querySelector('[data-timeline-watch]');
      if (watchEl) {
        watchEl.toggleAttribute('hidden', !reveal.watch_url);
        if (reveal.watch_url) watchEl.setAttribute('href', reveal.watch_url);
      }

      const nextEl = summary.querySelector('[data-timeline-next]');
      if (nextEl) nextEl.toggleAttribute('hidden', !view.has_next_round);

      const shareEl = summary.querySelector('[data-timeline-share]');
      if (shareEl) {
        const showShare = view.status !== 'active' && Boolean(reveal.share_text);
        shareEl.toggleAttribute('hidden', !showShare);
        if (showShare) shareEl.dataset.copyText = reveal.share_text;
      }

      const playAgainEl = summary.querySelector('[data-timeline-play-again]');
      if (playAgainEl) playAgainEl.toggleAttribute('hidden', view.status === 'active');
    }
  }

  reconcile(view, effect = {}) {
    this.clues.reconcile(view, effect);

    if (effect.round_changed && view.timeline) {
      const tl = view.timeline;
      const entityBadge = this.board.querySelector('[data-timeline-entity]');
      if (entityBadge && tl.entity_kind) {
        entityBadge.textContent = tl.entity_kind === 'chapter' ? 'Chapter' : 'Link';
      }

      const slider = this.board.querySelector('[data-timeline-slider]');
      if (slider) {
        slider.min = String(tl.min_day ?? 0);
        slider.max = String(tl.max_day ?? 0);
        slider.value = String(tl.default_day ?? 0);
        slider.dataset.minDate = tl.min_date || '';
        slider.dataset.maxDate = tl.max_date || '';
        slider.disabled = false;
      }
      for (const btn of this.board.querySelectorAll('[data-timeline-nudge]')) {
        btn.disabled = false;
      }
      const activeActions = this.board.querySelector('[data-timeline-active-actions]');
      if (activeActions) activeActions.toggleAttribute('hidden', false);
      for (const sel of ['[data-guess-pin]', '[data-actual-pin]', '[data-delta-span]', '[data-timeline-reveal-summary]']) {
        const node = this.board.querySelector(sel);
        if (node) node.toggleAttribute('hidden', true);
      }
      this.renderTicks(view);
      this.syncSliderUI();
      return;
    }

    if (view.round_revealed || view.status !== 'active') {
      this.applyRevealUI(view, Boolean(effect.round_revealed || effect.status_changed));
    }
  }
}

/* ============================================================================
   4. CardsController (Linkle)
   ============================================================================ */

class CardsController {
  constructor(board, arena) {
    this.board = board;
    this.arena = arena;
    this.clues = new ClueDeckController(arena.stage, arena);
    this.bindEvents();
  }

  init(view) {
    this.clues.init(view);
  }

  bindEvents() {
    this.board.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;
      if (target.closest('a')) return;

      const pickBtn = target.closest('[data-action="pick-card"]');
      const cardEl = target.closest('[data-option-key]');
      if (!pickBtn && !cardEl) return;

      const view = this.arena.view;
      if (!view || view.status !== 'active' || view.round_revealed) return;

      const key = pickBtn?.dataset.optionKey || cardEl?.dataset.optionKey || '';
      if (!key) return;
      if (cardEl?.classList.contains('is-eliminated') || pickBtn?.disabled) return;

      event.preventDefault();
      this.arena.submitTurn({ kind: 'guess', option_key: key }, pickBtn || cardEl);
    });
  }

  applyFeedbackBadge(badgeEl, feedback) {
    if (!badgeEl) return;
    badgeEl.classList.remove('badge-success', 'badge-accent', 'badge-warn', 'badge-danger', 'badge-neutral');
    if (!feedback) {
      badgeEl.textContent = '';
      badgeEl.toggleAttribute('hidden', true);
      return;
    }
    badgeEl.toggleAttribute('hidden', false);
    if (feedback === 'exact') {
      badgeEl.classList.add('badge-success');
      badgeEl.textContent = 'Solved';
    } else if (feedback === 'answer') {
      badgeEl.classList.add('badge-accent');
      badgeEl.textContent = 'Answer';
    } else if (feedback === 'warm' || feedback === 'near') {
      badgeEl.classList.add('badge-warn');
      badgeEl.textContent = 'Warm';
    } else {
      badgeEl.classList.add('badge-neutral');
      badgeEl.textContent = 'Cold';
    }
  }

  buildOptionCard(opt, isActive) {
    const disabled = !isActive || Boolean(opt.eliminated);
    const feedbackBadge = el('span', {
      className: 'badge linkle-option-feedback',
      dataset: { optionFeedback: '' },
      hidden: !opt.feedback,
    });
    this.applyFeedbackBadge(feedbackBadge, opt.feedback);

    const thumbWrap = el(
      'div',
      { className: 'linkle-option-thumb-wrap' },
      opt.thumb_url ? el('img', { className: 'linkle-option-thumb', src: opt.thumb_url, alt: '', loading: 'lazy' }) : null,
      el('span', { className: 'badge badge-duration linkle-option-label tabular-nums', text: opt.label || '' }),
      feedbackBadge,
      opt.duration_text ? el('span', { className: 'badge badge-duration linkle-option-dur tabular-nums', text: opt.duration_text }) : null
    );

    const trigger = el(
      'button',
      {
        type: 'button',
        className: 'linkle-option-trigger',
        dataset: { action: 'pick-card', optionKey: opt.key },
        disabled,
      },
      thumbWrap,
      el('div', { className: 'linkle-option-title', text: opt.title || '' })
    );

    const footer = el(
      'div',
      { className: 'linkle-option-footer' },
      el('span', { className: 'linkle-option-channel', text: opt.channel || '' }),
      el(
        'a',
        {
          className: 'linkle-option-watch',
          dataset: { optionWatch: '' },
          href: opt.watch_url || '#',
          target: '_blank',
          rel: 'noopener noreferrer',
          hidden: !opt.watch_url,
        },
        el('span', { text: 'Watch' }),
        iconExternal(11)
      )
    );

    const classes = ['linkle-option-card'];
    if (opt.eliminated) classes.push('is-eliminated');
    if (opt.feedback) classes.push(`is-${opt.feedback}`);

    return el(
      'article',
      {
        className: classes.join(' '),
        dataset: { optionKey: opt.key },
        role: 'listitem',
      },
      trigger,
      footer
    );
  }

  reconcile(view, effect = {}) {
    this.clues.reconcile(view, effect);
    const isActive = view.status === 'active' && !view.round_revealed;
    const options = Array.isArray(view.options) ? view.options : [];
    this.board.classList.toggle('is-revealed', !isActive);

    if (effect.round_changed) {
      this.board.replaceChildren(...options.map((opt) => this.buildOptionCard(opt, isActive)));
      return;
    }

    for (const opt of options) {
      const card = this.board.querySelector(`article[data-option-key="${cssEscape(opt.key)}"]`);
      if (!card) continue;

      card.classList.toggle('is-eliminated', Boolean(opt.eliminated));
      for (const st of ['exact', 'answer', 'warm', 'cold', 'near', 'far', 'wrong']) {
        card.classList.toggle(`is-${st}`, opt.feedback === st);
      }

      const pickBtn = card.querySelector('[data-action="pick-card"]');
      if (pickBtn) {
        pickBtn.disabled = !isActive || Boolean(opt.eliminated);
      }

      const fbEl = card.querySelector('[data-option-feedback]');
      if (fbEl) {
        this.applyFeedbackBadge(fbEl, opt.feedback);
      }

      const watchEl = card.querySelector('[data-option-watch]');
      if (watchEl) {
        if (opt.watch_url) {
          watchEl.setAttribute('href', opt.watch_url);
          watchEl.toggleAttribute('hidden', false);
        } else {
          watchEl.toggleAttribute('hidden', true);
        }
      }
    }

    if (effect.eliminated_key) {
      const elimCard = this.board.querySelector(`article[data-option-key="${cssEscape(effect.eliminated_key)}"]`);
      if (elimCard) {
        const flashClass =
          effect.eliminated_tone === 'warm' || elimCard.classList.contains('is-warm')
            ? 'is-flash-warm'
            : 'is-flash-cold';
        elimCard.classList.add(flashClass);
        animateShake(elimCard);
        window.setTimeout(() => {
          elimCard.classList.remove(flashClass);
        }, 380);
      }
    }
    if (effect.exact_key) {
      const exactCard = this.board.querySelector(`article[data-option-key="${cssEscape(effect.exact_key)}"]`);
      if (exactCard) animateWinPop(exactCard);
    }
    if (effect.answer_key) {
      const answerCard = this.board.querySelector(`article[data-option-key="${cssEscape(effect.answer_key)}"]`);
      if (answerCard) animateWinPop(answerCard);
    }
  }
}

/* ============================================================================
   5. WireController (Link Grid & Hear the Chat)
   ============================================================================ */

class WireController {
  constructor(board, arena) {
    this.board = board;
    this.arena = arena;
    this.state = createWireState({});
    this.requiredDossiers = [];
    this.badgeByDossier = {};
    this.labelByTarget = {};
    this.activeDossier = null;
    this.activeDossierTabID = new Map(); // dossierKey -> clue.id (matches SSR data-dossier-tab)
    this.audioVariants = new Map(); // dossierKey -> { short: url, long: url, selected: 'short'|'long' }
    this.renderedPairs = new Map();
    this.drag = null;
    this.rafId = 0;
    this.resizeObserver = null;

    this.bindEvents();
    this.setupResizeObserver();
  }

  init(view) {
    this.seedFromView(view, true);
    this.renderBoard();
    this.scheduleRedrawCables(false);
    hydrateEmoteShares(this.board);
  }

  seedFromView(view, resetTabs = false) {
    const wire = view?.wire;
    if (!wire) return;

    const lockedPairs = {};
    const revealedPairs = {};
    this.requiredDossiers = [];
    this.badgeByDossier = {};
    this.labelByTarget = {};

    for (const d of wire.dossiers || []) {
      this.requiredDossiers.push(d.key);
      this.badgeByDossier[d.key] = d.badge || d.key;
      if (d.locked && d.locked_to) {
        lockedPairs[d.key] = d.locked_to;
      } else if (view.status !== 'active' && d.locked_to) {
        revealedPairs[d.key] = d.locked_to;
      }

      const clues = Array.isArray(d.clues) ? d.clues : [];
      if (resetTabs) {
        let lastUnlockedID = '';
        clues.forEach((c, idx) => {
          if (c && !c.locked) lastUnlockedID = c.id || String(idx);
        });
        this.activeDossierTabID.set(d.key, lastUnlockedID);
      }

      if (wire.is_audio_mode) {
        const prev = resetTabs ? null : this.audioVariants.get(d.key);
        const c0 = clues[0];
        const c1 = clues[1];
        let shortURL = (c0 && !c0.locked && c0.audio_url) ? c0.audio_url : (prev?.short || '');
        let longURL = (c1 && !c1.locked && c1.audio_url) ? c1.audio_url : (prev?.long || '');
        if (!c1 && prev?.short && c0?.audio_url && c0.audio_url !== prev.short) {
          shortURL = prev.short;
          longURL = c0.audio_url;
        }
        this.audioVariants.set(d.key, {
          short: shortURL,
          long: longURL,
          selected: prev?.selected || 'short',
        });
      }
    }

    const targets = wire.is_audio_mode ? wire.chat_targets || [] : wire.targets || [];
    for (const t of targets) {
      this.labelByTarget[t.key] = t.label ? `#${t.label}` : t.key;
    }

    this.state = createWireState(lockedPairs);
    if (view.status !== 'active') {
      for (const [dk, tk] of Object.entries(revealedPairs)) {
        this.state.pairs[dk] = tk;
      }
    }
    this.activeDossier =
      this.requiredDossiers.find((dk) => !Object.prototype.hasOwnProperty.call(lockedPairs, dk)) || null;
  }

  setupResizeObserver() {
    const cols = this.board.querySelector('.linkle-wire-columns');
    if (cols && typeof ResizeObserver === 'function') {
      this.resizeObserver = new ResizeObserver(() => this.scheduleRedrawCables(false));
      this.resizeObserver.observe(cols);
    }
    window.addEventListener('resize', () => this.scheduleRedrawCables(false), { passive: true });
  }

  bindEvents() {
    this.board.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;

      // Hear the Chat 4.5s / 7.5s audio variant pill
      const variantBtn = target.closest('[data-audio-variant]');
      if (variantBtn && !variantBtn.disabled) {
        const card = variantBtn.closest('[data-dossier-key]');
        const dk = card?.dataset.dossierKey || '';
        const variant = variantBtn.dataset.audioVariant === 'long' ? 'long' : 'short';
        if (dk) {
          this.switchAudioVariant(card, dk, variant);
        }
        return;
      }

      // Link Grid dossier mini clue tab (keyed by clue ID)
      const dossierTab = target.closest('[data-dossier-tab]');
      if (dossierTab && !dossierTab.disabled) {
        const card = dossierTab.closest('[data-dossier-key]');
        const dk = card?.dataset.dossierKey || '';
        const tabID = dossierTab.dataset.dossierTab ?? '';
        if (dk && tabID !== '') {
          this.activeDossierTabID.set(dk, tabID);
          this.applyDossierTabUI(card, tabID);
          this.scheduleRedrawCables(false);
        }
        return;
      }

      // Clear unlocked wires
      if (target.closest('[data-action="clear-wire"]')) {
        if (this.arena.view?.status !== 'active') return;
        this.state = clearWireDraft(this.state);
        this.activeDossier =
          this.requiredDossiers.find((dk) => !Object.prototype.hasOwnProperty.call(this.state.locked, dk)) || null;
        this.renderBoard();
        this.scheduleRedrawCables(false);
        return;
      }

      // Submit wiring
      const submitBtn = target.closest('[data-action="submit-wire"]');
      if (submitBtn && !submitBtn.disabled) {
        event.preventDefault();
        if (!isWireComplete(this.state, this.requiredDossiers)) return;
        this.arena.submitTurn({ kind: 'guess', pairs: { ...this.state.pairs } }, submitBtn);
        return;
      }

      if (this.arena.view?.status !== 'active') return;

      // Footer pill or select button -> activate dossier
      const selectEl = target.closest('[data-wire-select], [data-wire-pill]');
      if (selectEl && !selectEl.disabled) {
        let dk =
          selectEl.dataset.wireSelect ||
          (selectEl.dataset.wirePill && selectEl.dataset.wirePill !== '1' ? selectEl.dataset.wirePill : '') ||
          selectEl.closest('[data-dossier-key]')?.dataset.dossierKey ||
          '';
        if (!dk && selectEl.dataset.wireBadge) {
          dk = Object.keys(this.badgeByDossier).find((k) => this.badgeByDossier[k] === selectEl.dataset.wireBadge) || '';
        }
        if (dk && !Object.prototype.hasOwnProperty.call(this.state.locked, dk)) {
          this.activeDossier = dk;
          this.renderBoard();
        }
        return;
      }

      // Whole dossier card click -> activate dossier
      const dossierCard = target.closest('[data-dossier-key]');
      if (dossierCard && !target.closest('a, audio, video, input, button')) {
        const dk = dossierCard.dataset.dossierKey || '';
        if (dk && !Object.prototype.hasOwnProperty.call(this.state.locked, dk)) {
          this.activeDossier = dk;
          this.renderBoard();
        }
        return;
      }

      // Target card click -> wire active dossier (or unassign)
      const targetCard = target.closest('[data-target-key]');
      if (targetCard && !target.closest('a, audio, video, input')) {
        const tk = targetCard.dataset.targetKey || '';
        this.handleTargetClick(tk);
      }
    });

    this.board.addEventListener('submit', (event) => {
      event.preventDefault();
      const submitBtn = this.board.querySelector('[data-action="submit-wire"]');
      if (submitBtn && !submitBtn.disabled && isWireComplete(this.state, this.requiredDossiers)) {
        this.arena.submitTurn({ kind: 'guess', pairs: { ...this.state.pairs } }, submitBtn);
      }
    });

    // Pointer Drag-to-Wire from [data-wire-port-out] to [data-wire-port-in] / [data-target-key]
    this.board.addEventListener('pointerdown', (event) => {
      if (event.button !== 0 || this.drag) return;
      if (this.arena.view?.status !== 'active') return;

      const target = event.target;
      if (!(target instanceof Element)) return;
      const portOut = target.closest('[data-wire-port-out]');
      if (!portOut) return;

      const dossierCard = portOut.closest('[data-dossier-key]');
      const dk = dossierCard?.dataset.dossierKey || portOut.dataset.wirePortOut || '';
      if (!dk || Object.prototype.hasOwnProperty.call(this.state.locked, dk)) return;

      const cols = this.board.querySelector('.linkle-wire-columns');
      const svg = this.board.querySelector('svg[data-wire-svg]');
      if (!cols || !svg) return;

      event.preventDefault();
      try {
        portOut.setPointerCapture(event.pointerId);
      } catch {
        // Ignore
      }

      this.activeDossier = dk;
      const colsRect = cols.getBoundingClientRect();
      const portRect = portOut.getBoundingClientRect();
      const startX = portRect.left + portRect.width / 2 - colsRect.left;
      const startY = portRect.top + portRect.height / 2 - colsRect.top;

      const previewPath = svgEl('path', {
        class: 'linkle-wire-cable is-preview',
        'data-wire-badge': this.badgeByDossier[dk] || '',
        fill: 'none',
      });
      svg.append(previewPath);

      this.drag = {
        pointerId: event.pointerId,
        portOut,
        dossierKey: dk,
        startX,
        startY,
        hoverTargetKey: '',
        previewPath,
      };
      this.renderBoard();
      this.updateDragPreview(event.clientX, event.clientY);
    });

    this.board.addEventListener('pointermove', (event) => {
      if (!this.drag || event.pointerId !== this.drag.pointerId) return;
      this.updateDragPreview(event.clientX, event.clientY);
    });

    const endDrag = (event, commit) => {
      if (!this.drag || (event && event.pointerId !== undefined && event.pointerId !== this.drag.pointerId)) return;
      const { portOut, dossierKey, hoverTargetKey, previewPath, pointerId } = this.drag;
      this.drag = null;

      try {
        portOut.releasePointerCapture(pointerId);
      } catch {
        // Ignore
      }
      previewPath.remove();
      for (const elCard of this.board.querySelectorAll('[data-target-key].is-drop-hover')) {
        elCard.classList.remove('is-drop-hover');
      }

      if (commit && hoverTargetKey && !Object.values(this.state.locked).includes(hoverTargetKey)) {
        this.state = assignWire(this.state, dossierKey, hoverTargetKey);
        this.activeDossier =
          this.requiredDossiers.find(
            (k) => !Object.prototype.hasOwnProperty.call(this.state.locked, k) && !this.state.pairs[k]
          ) || null;
        this.renderBoard();
        this.scheduleRedrawCables(true);
      }
    };

    this.board.addEventListener('pointerup', (event) => endDrag(event, true));
    this.board.addEventListener('pointercancel', (event) => endDrag(event, false));

    document.addEventListener('keydown', (event) => {
      if (event.key === 'Escape' && this.drag) {
        event.preventDefault();
        endDrag(null, false);
      }
    });
  }

  updateDragPreview(clientX, clientY) {
    if (!this.drag) return;
    const cols = this.board.querySelector('.linkle-wire-columns');
    if (!cols) return;
    const colsRect = cols.getBoundingClientRect();
    let endX = clientX - colsRect.left;
    let endY = clientY - colsRect.top;

    let hoverKey = '';
    const stack = typeof document.elementsFromPoint === 'function' ? document.elementsFromPoint(clientX, clientY) : [];
    for (const node of stack) {
      const targetCard = node instanceof Element ? node.closest('[data-target-key]') : null;
      if (targetCard && this.board.contains(targetCard)) {
        const tk = targetCard.dataset.targetKey || '';
        if (tk && !Object.values(this.state.locked).includes(tk)) {
          hoverKey = tk;
          const portIn = targetCard.querySelector('[data-wire-port-in]');
          if (portIn) {
            const pr = portIn.getBoundingClientRect();
            endX = pr.left + pr.width / 2 - colsRect.left;
            endY = pr.top + pr.height / 2 - colsRect.top;
          }
        }
        break;
      }
    }

    if (hoverKey !== this.drag.hoverTargetKey) {
      this.drag.hoverTargetKey = hoverKey;
      for (const elCard of this.board.querySelectorAll('[data-target-key]')) {
        elCard.classList.toggle('is-drop-hover', Boolean(hoverKey && elCard.dataset.targetKey === hoverKey));
      }
    }

    const { startX, startY, previewPath } = this.drag;
    const dx = Math.max(40, Math.abs(endX - startX) * 0.45);
    previewPath.setAttribute('d', `M ${startX} ${startY} C ${startX + dx} ${startY}, ${endX - dx} ${endY}, ${endX} ${endY}`);
  }

  handleTargetClick(tk) {
    if (!tk) return;
    if (Object.values(this.state.locked).includes(tk)) return;

    if (!this.activeDossier) {
      const wiredDossier = Object.keys(this.state.pairs).find(
        (dk) => this.state.pairs[dk] === tk && !Object.prototype.hasOwnProperty.call(this.state.locked, dk)
      );
      if (!wiredDossier) return;
      this.state = assignWire(this.state, wiredDossier, '');
      this.activeDossier = wiredDossier;
      this.renderBoard();
      this.scheduleRedrawCables(false);
      return;
    }

    const dk = this.activeDossier;
    if (Object.prototype.hasOwnProperty.call(this.state.locked, dk)) {
      this.activeDossier =
        this.requiredDossiers.find(
          (k) => !Object.prototype.hasOwnProperty.call(this.state.locked, k) && !this.state.pairs[k]
        ) || null;
      this.renderBoard();
      return;
    }

    if (this.state.pairs[dk] === tk) {
      this.state = assignWire(this.state, dk, '');
      this.activeDossier = dk;
      this.renderBoard();
      this.scheduleRedrawCables(false);
    } else {
      this.state = assignWire(this.state, dk, tk);
      this.activeDossier =
        this.requiredDossiers.find(
          (k) => !Object.prototype.hasOwnProperty.call(this.state.locked, k) && !this.state.pairs[k]
        ) || null;
      this.renderBoard();
      this.scheduleRedrawCables(true);
    }
  }

  applyDossierTabUI(card, activeTabID) {
    if (!card || !activeTabID) return;
    for (const tab of card.querySelectorAll('[data-dossier-tab]')) {
      const match = tab.dataset.dossierTab === activeTabID;
      tab.classList.toggle('is-active', match);
      tab.setAttribute('aria-selected', match ? 'true' : 'false');
    }
    for (const pane of card.querySelectorAll('[data-dossier-pane]')) {
      const match = pane.dataset.dossierPane === activeTabID;
      pane.toggleAttribute('hidden', !match);
    }
  }

  switchAudioVariant(card, dk, variant) {
    const info = this.audioVariants.get(dk);
    const pillBtn = card?.querySelector(`[data-audio-variant="${variant}"]`);
    const url = (variant === 'long' ? info?.long : info?.short) || pillBtn?.dataset.audioSrc || '';
    if (!url) return;

    if (info) info.selected = variant;
    const audio = card?.querySelector(`audio[data-clue-audio-id="audio_${cssEscape(dk)}"]`) || card?.querySelector('audio');
    if (audio) {
      const wasPlaying = !audio.paused && !audio.ended;
      syncAudioSource(audio, url);
      if (wasPlaying) {
        audio.play().catch(() => {});
      }
    }
    if (card) {
      for (const pill of card.querySelectorAll('[data-audio-variant]')) {
        const isSel = pill.dataset.audioVariant === variant;
        pill.classList.toggle('is-active', isSel);
        pill.setAttribute('aria-selected', isSel ? 'true' : 'false');
      }
    }
  }

  renderBoard() {
    const isActive = this.arena.view?.status === 'active';
    this.board.dataset.wireActive = isActive ? '1' : '0';

    const targetToDossier = {};
    for (const [dk, tk] of Object.entries(this.state.pairs)) {
      if (tk) targetToDossier[tk] = dk;
    }

    for (const card of this.board.querySelectorAll('[data-dossier-key]')) {
      const dk = card.dataset.dossierKey || '';
      const isLocked = Object.prototype.hasOwnProperty.call(this.state.locked, dk);
      const isSelected = isActive && !isLocked && dk === this.activeDossier;
      card.dataset.locked = isLocked ? '1' : '0';
      card.dataset.lockedTo = this.state.locked[dk] || '';
      card.classList.toggle('is-locked', isLocked);
      card.classList.toggle('is-selected', isSelected);

      const selectBtn = card.querySelector('[data-wire-select]');
      if (selectBtn) selectBtn.disabled = !isActive || isLocked;

      const assignedEl = card.querySelector('[data-dossier-assigned]');
      if (assignedEl) {
        const tk = this.state.pairs[dk] || '';
        assignedEl.textContent = tk ? `→ ${this.labelByTarget[tk] || tk}` : '→ —';
      }

      if (!this.arena.view?.wire?.is_audio_mode) {
        const activeTab = this.activeDossierTabID.get(dk);
        if (activeTab) {
          this.applyDossierTabUI(card, activeTab);
        }
      }
    }

    for (const card of this.board.querySelectorAll('[data-target-key]')) {
      const tk = card.dataset.targetKey || '';
      const lockedDossier = Object.keys(this.state.locked).find((dk) => this.state.locked[dk] === tk) || '';
      const isLocked = Boolean(lockedDossier);
      const assignedDossier = targetToDossier[tk] || '';
      const badge = isLocked
        ? this.badgeByDossier[lockedDossier] || ''
        : assignedDossier
          ? this.badgeByDossier[assignedDossier] || ''
          : '';

      card.dataset.lockedBy = lockedDossier;
      card.classList.toggle('is-locked', isLocked);
      card.classList.toggle('is-wired', !isLocked && Boolean(assignedDossier));
      if (badge) {
        card.dataset.wireBadge = badge;
      } else {
        delete card.dataset.wireBadge;
      }

      const stamp = card.querySelector('[data-wire-stamp]');
      if (stamp) {
        stamp.textContent = badge;
        stamp.classList.toggle('is-locked', isLocked);
        stamp.classList.toggle('is-wired', !isLocked && Boolean(assignedDossier));
        if (badge) {
          stamp.dataset.wireBadge = badge;
        } else {
          delete stamp.dataset.wireBadge;
        }
      }
    }

    for (const dk of this.requiredDossiers) {
      const badge = this.badgeByDossier[dk] || dk;
      const pill =
        this.board.querySelector(`[data-wire-pill="${cssEscape(dk)}"]`) ||
        this.board.querySelector(`[data-wire-pill][data-wire-badge="${cssEscape(badge)}"]`);
      if (!pill) continue;
      const isLocked = Object.prototype.hasOwnProperty.call(this.state.locked, dk);
      const tk = this.state.pairs[dk] || '';
      const targetLabel = tk ? (this.labelByTarget[tk] || tk) : '—';

      pill.disabled = !isActive || isLocked;
      pill.classList.toggle('is-locked', isLocked);
      pill.classList.toggle('is-wired', !isLocked && Boolean(tk));
      pill.classList.toggle('is-active', isActive && !isLocked && dk === this.activeDossier);

      const valSpan = pill.querySelector('[data-wire-pill-val]');
      if (valSpan) {
        valSpan.textContent = targetLabel;
      } else {
        pill.textContent = `${badge} → ${targetLabel}`;
      }
    }

    const pairsInput = this.board.querySelector('[data-wire-pairs-input]');
    if (pairsInput) pairsInput.value = JSON.stringify(this.state.pairs);

    const activeActions = this.board.querySelector('[data-wire-active-actions]');
    if (activeActions) activeActions.toggleAttribute('hidden', !isActive);

    const finishedActions = this.board.querySelector('[data-wire-finished-actions]');
    if (finishedActions) finishedActions.toggleAttribute('hidden', isActive);

    const shareBtn = this.board.querySelector('[data-wire-share]');
    if (shareBtn) {
      const shareText = this.arena.view?.reveal?.share_text || '';
      shareBtn.toggleAttribute('hidden', isActive || !shareText);
      if (shareText) shareBtn.dataset.copyText = shareText;
    }

    const submitBtn = this.board.querySelector('[data-action="submit-wire"]');
    if (submitBtn) {
      submitBtn.disabled = !isActive || !isWireComplete(this.state, this.requiredDossiers);
    }
    const clearBtn = this.board.querySelector('[data-action="clear-wire"]');
    if (clearBtn) {
      clearBtn.disabled = !isActive;
    }
  }

  scheduleRedrawCables(animateNew = false) {
    if (this.rafId) cancelAnimationFrame(this.rafId);
    this.rafId = requestAnimationFrame(() => {
      this.rafId = 0;
      this.redrawCables(animateNew);
    });
  }

  redrawCables(animateNew = false) {
    const cols = this.board.querySelector('.linkle-wire-columns');
    const svg = this.board.querySelector('svg[data-wire-svg]');
    if (!cols || !svg) return;

    const colsRect = cols.getBoundingClientRect();
    const w = Math.max(0, Math.round(colsRect.width));
    const h = Math.max(0, Math.round(colsRect.height));
    svg.setAttribute('viewBox', `0 0 ${w} ${h}`);
    svg.setAttribute('width', String(w));
    svg.setAttribute('height', String(h));

    const previewPath = this.drag?.previewPath || null;

    for (const existing of Array.from(svg.querySelectorAll('path[data-cable-dossier]'))) {
      if (existing.dataset.retracting === '1') continue;
      const dk = existing.dataset.cableDossier || '';
      if (!this.state.pairs[dk]) {
        existing.remove();
        this.renderedPairs.delete(dk);
      }
    }

    // Hide SVG cables cleanly when stacked vertically on narrow screens
    const sampleOut = this.board.querySelector('[data-dossier-key] [data-wire-port-out]');
    const sampleIn = this.board.querySelector('[data-target-key] [data-wire-port-in]');
    if (sampleOut && sampleIn) {
      const rOut = sampleOut.getBoundingClientRect();
      const rIn = sampleIn.getBoundingClientRect();
      if (rIn.left <= rOut.right - 8) {
        svg.toggleAttribute('hidden', true);
        return;
      }
    }
    svg.toggleAttribute('hidden', false);

    for (const [dk, tk] of Object.entries(this.state.pairs)) {
      if (!tk) continue;
      const dossierCard = this.board.querySelector(`[data-dossier-key="${cssEscape(dk)}"]`);
      const targetCard = this.board.querySelector(`[data-target-key="${cssEscape(tk)}"]`);
      if (!dossierCard || !targetCard) continue;

      const portOut = dossierCard.querySelector('[data-wire-port-out]') || dossierCard;
      const portIn = targetCard.querySelector('[data-wire-port-in]') || targetCard;
      const rOut = portOut.getBoundingClientRect();
      const rIn = portIn.getBoundingClientRect();

      const x1 = (portOut === dossierCard ? rOut.right : rOut.left + rOut.width / 2) - colsRect.left;
      const y1 = rOut.top + rOut.height / 2 - colsRect.top;
      const x2 = (portIn === targetCard ? rIn.left : rIn.left + rIn.width / 2) - colsRect.left;
      const y2 = rIn.top + rIn.height / 2 - colsRect.top;
      const dx = Math.max(40, Math.abs(x2 - x1) * 0.45);
      const dAttr = `M ${x1.toFixed(1)} ${y1.toFixed(1)} C ${(x1 + dx).toFixed(1)} ${y1.toFixed(1)}, ${(x2 - dx).toFixed(1)} ${y2.toFixed(1)}, ${x2.toFixed(1)} ${y2.toFixed(1)}`;

      const isLocked = Object.prototype.hasOwnProperty.call(this.state.locked, dk);
      const badge = this.badgeByDossier[dk] || '';
      const wasPair = this.renderedPairs.get(dk);

      let pathEl = svg.querySelector(`path[data-cable-dossier="${cssEscape(dk)}"]:not([data-retracting="1"])`);
      if (!pathEl) {
        pathEl = svgEl('path', {
          class: isLocked ? 'linkle-wire-cable is-locked' : 'linkle-wire-cable',
          'data-cable-dossier': dk,
          'data-wire-badge': badge,
          fill: 'none',
          d: dAttr,
        });
        if (previewPath && previewPath.parentNode === svg) {
          svg.insertBefore(pathEl, previewPath);
        } else {
          svg.append(pathEl);
        }
      } else {
        pathEl.setAttribute('d', dAttr);
        pathEl.setAttribute('data-wire-badge', badge);
        pathEl.classList.toggle('is-locked', isLocked);
      }

      if (animateNew && wasPair !== tk) {
        animateCableDraw(pathEl);
      }
      this.renderedPairs.set(dk, tk);
    }
  }

  reconcile(view, effect = {}) {
    const wire = view?.wire;
    if (!wire) return;

    if (effect.round_changed) {
      this.rebuildWireBoard(view);
      this.seedFromView(view, true);
      this.renderedPairs.clear();
      this.renderBoard();
      this.scheduleRedrawCables(false);
      hydrateEmoteShares(this.board);
      return;
    }

    const svg = this.board.querySelector('svg[data-wire-svg]');
    const wrongKeys = new Set(Array.isArray(effect.wrong_keys) ? effect.wrong_keys : []);
    const lockedKeys = new Set(Array.isArray(effect.locked_keys) ? effect.locked_keys : []);

    // 1. Retract wrong cables & shake wrong dossiers BEFORE clearing unlocked state
    for (const dk of wrongKeys) {
      const dossierCard = this.board.querySelector(`[data-dossier-key="${cssEscape(dk)}"]`);
      if (dossierCard) {
        dossierCard.classList.add('is-wrong');
        animateShake(dossierCard);
      }
      if (svg) {
        const cable = svg.querySelector(`path[data-cable-dossier="${cssEscape(dk)}"]:not([data-retracting="1"])`);
        if (cable) {
          cable.dataset.retracting = '1';
          cable.classList.add('is-wrong');
          this.renderedPairs.delete(dk);
          animateCableRetract(cable, () => cable.remove());
        }
      }
    }

    // 2. Refresh locked pairs (dropping wrong drafts)
    this.seedFromView(view, false);

    // 3. Reconcile dossiers in-place (preserving persistent <audio>)
    for (const d of wire.dossiers || []) {
      const card = this.board.querySelector(`[data-dossier-key="${cssEscape(d.key)}"]`);
      if (!card) continue;

      card.classList.toggle('is-wrong', !d.locked && d.last_result === 'wrong');

      if (wire.is_audio_mode) {
        const info = this.audioVariants.get(d.key);
        const longPill = card.querySelector('[data-audio-variant="long"]');
        const shortPill = card.querySelector('[data-audio-variant="short"]');
        if (info && info.long && longPill) {
          const wasLocked = longPill.disabled || longPill.classList.contains('is-locked');
          longPill.disabled = false;
          longPill.classList.remove('is-locked');
          longPill.dataset.audioSrc = info.long;
          if (wasLocked) {
            animateLockPulse(longPill);
            const audio = card.querySelector(`audio[data-clue-audio-id="audio_${cssEscape(d.key)}"]`) || card.querySelector('audio');
            // Never interrupt active playback; only auto-switch if untouched
            if (audio && audio.paused && (!audio.currentTime || audio.currentTime === 0)) {
              info.selected = 'long';
              syncAudioSource(audio, info.long);
              longPill.classList.add('is-active');
              longPill.setAttribute('aria-selected', 'true');
              if (shortPill) {
                shortPill.classList.remove('is-active');
                shortPill.setAttribute('aria-selected', 'false');
              }
            }
          }
        }
      } else {
        const clues = Array.isArray(d.clues) ? d.clues : [];
        let newestUnlockedID = '';
        clues.forEach((c, ci) => {
          if (!c || c.locked) return;
          const clueID = c.id || String(ci);
          const tab = card.querySelector(`[data-dossier-tab="${cssEscape(clueID)}"]`);
          const pane = card.querySelector(`[data-dossier-pane="${cssEscape(clueID)}"]`);
          if (tab && (tab.disabled || tab.classList.contains('is-locked'))) {
            tab.disabled = false;
            tab.classList.remove('is-locked');
            tab.classList.add('is-unlocked');
            newestUnlockedID = clueID;
            animateLockPulse(tab);
          }
          if (pane && pane.childElementCount === 0) {
            pane.replaceChildren(buildClueContent(c, { inlineAudio: true }));
            newestUnlockedID = newestUnlockedID || clueID;
          }
        });
        if (newestUnlockedID) {
          this.activeDossierTabID.set(d.key, newestUnlockedID);
        }
      }

      if (lockedKeys.has(d.key)) {
        animateLockPulse(card);
        if (d.locked_to) {
          const matchedTarget = this.board.querySelector(`[data-target-key="${cssEscape(d.locked_to)}"]`);
          if (matchedTarget) animateLockPulse(matchedTarget);
        }
      }
    }

    // 4. Reconcile targets in-place (Try-3 visual reveal + revealed title/watch footer)
    const targets = wire.is_audio_mode ? wire.chat_targets || [] : wire.targets || [];
    for (const t of targets) {
      const card = this.board.querySelector(`[data-target-key="${cssEscape(t.key)}"]`);
      if (!card) continue;

      if (wire.is_audio_mode && t.thumb_url) {
        const visualSlot = card.querySelector('[data-target-visual-slot]');
        if (visualSlot && !visualSlot.querySelector('img')) {
          const img = el('img', {
            className: 'linkle-wire-chat-thumb',
            src: t.thumb_url,
            alt: '',
            loading: 'lazy',
          });
          visualSlot.replaceChildren(img);
          if (!prefersReducedMotion() && typeof img.animate === 'function') {
            img.animate([{ opacity: 0 }, { opacity: 1 }], { duration: 220, easing: 'ease-out' });
          }
        }
      }

      if (wire.is_audio_mode && Array.isArray(t.chat)) {
        const chatSlot = card.querySelector('.linkle-wire-target-chat');
        if (chatSlot) {
          const existingCount = chatSlot.querySelectorAll('.linkle-chat-line').length;
          if (t.chat.length !== existingCount) {
            chatSlot.replaceChildren(t.chat.length > 0 ? buildChatFeed(t.chat, `#${t.label}`, true) : null);
          }
        }
      }

      if (wire.is_audio_mode && t.title) {
        const titleEl = card.querySelector('[data-target-title]');
        if (titleEl) titleEl.textContent = t.title;
      }

      const watchLink = card.querySelector('[data-target-watch]');
      if (watchLink) {
        if (t.watch_url) {
          watchLink.setAttribute('href', t.watch_url);
          watchLink.toggleAttribute('hidden', false);
        } else {
          watchLink.toggleAttribute('hidden', true);
        }
      }
    }

    this.renderBoard();
    this.scheduleRedrawCables(false);
    hydrateEmoteShares(this.board);
  }

  dossierTabLabel(clue, idx) {
    if (clue.kind === 'emote_profile') return 'Emotes';
    if (clue.kind === 'chat_burst') return 'Chat';
    if (clue.kind === 'audio_slice') return 'Audio';
    if (clue.kind === 'player_frame') return 'Frame';
    if (clue.kind === 'cam_crop') return 'Cam';
    return `Clue ${idx + 1}`;
  }

  rebuildWireBoard(view) {
    const wire = view?.wire;
    if (!wire) return;

    const dossierList = this.board.querySelector('.linkle-wire-dossiers');
    const targetGrid = this.board.querySelector('.linkle-wire-targets');
    const svg = this.board.querySelector('svg[data-wire-svg]');
    if (svg) svg.replaceChildren();

    if (dossierList) {
      const nodes = [];
      for (const d of wire.dossiers || []) {
        const clues = Array.isArray(d.clues) ? d.clues : [];
        const tabs = el('div', { className: 'linkle-dossier-tabs', dataset: { dossierTabs: d.key }, role: 'tablist' });
        const body = el('div', { className: 'linkle-wire-dossier-body linkle-wire-dossier-clues' });

        if (wire.is_audio_mode) {
          let firstAudioURL = '';
          clues.forEach((c, ci) => {
            if (!c.locked && !firstAudioURL && c.audio_url) firstAudioURL = c.audio_url;
            tabs.append(
              el('button', {
                type: 'button',
                className: `linkle-dossier-tab${ci === 0 ? ' is-active' : ''}${c.locked ? ' is-locked' : ''}`,
                role: 'tab',
                'aria-selected': ci === 0 ? 'true' : 'false',
                dataset: {
                  audioVariant: ci === 0 ? 'short' : 'long',
                  audioSrc: !c.locked && c.audio_url ? c.audio_url : '',
                },
                disabled: Boolean(c.locked),
                text: ci === 0 ? '4.5s' : '7.5s',
              })
            );
          });
          body.append(
            el('audio', {
              className: 'linkle-audio',
              controls: true,
              preload: 'metadata',
              dataset: { clueAudioId: `audio_${d.key}` },
              ...(firstAudioURL ? { src: firstAudioURL } : {}),
            })
          );
        } else {
          let lastUnlockedID = '';
          clues.forEach((c, ci) => {
            if (c && !c.locked) lastUnlockedID = c.id || String(ci);
          });
          clues.forEach((c, ci) => {
            const clueID = c.id || String(ci);
            const isSel = clueID === lastUnlockedID;
            tabs.append(
              el('button', {
                type: 'button',
                className: `linkle-dossier-tab${isSel ? ' is-active' : ''}${c.locked ? ' is-locked' : ' is-unlocked'}`,
                role: 'tab',
                'aria-selected': isSel ? 'true' : 'false',
                dataset: { dossierTab: clueID },
                disabled: Boolean(c.locked),
                text: this.dossierTabLabel(c, ci),
              })
            );
            const pane = el('div', {
              className: `linkle-dossier-pane is-${c.kind || 'meta'}`,
              role: 'tabpanel',
              dataset: { dossierPane: clueID },
              hidden: !isSel,
            });
            if (!c.locked) pane.append(buildClueContent(c, { inlineAudio: true }));
            body.append(pane);
          });
        }

        const head = el(
          'header',
          { className: 'linkle-wire-dossier-head' },
          el(
            'button',
            {
              type: 'button',
              className: 'linkle-wire-letter-btn',
              dataset: { wireSelect: d.key, wireBadge: d.badge },
              disabled: Boolean(d.locked),
            },
            el('span', { text: d.badge })
          ),
          tabs,
          el('span', { className: 'linkle-wire-assigned tabular-nums', dataset: { dossierAssigned: '' }, text: '→ —' }),
          el('span', { className: 'linkle-wire-port is-out', dataset: { wirePortOut: d.key }, 'aria-hidden': 'true' })
        );

        nodes.push(
          el(
            'article',
            {
              className: `linkle-wire-dossier${wire.is_audio_mode ? ' is-audio-dossier' : ''}${d.locked ? ' is-locked' : ''}`,
              dataset: { dossierKey: d.key, wireBadge: d.badge, locked: d.locked ? '1' : '0', lockedTo: d.locked_to || '' },
            },
            head,
            body
          )
        );
      }
      dossierList.replaceChildren(...nodes);
    }

    if (targetGrid) {
      const nodes = [];
      const targets = wire.is_audio_mode ? wire.chat_targets || [] : wire.targets || [];
      for (const t of targets) {
        const head = el(
          'header',
          { className: 'linkle-wire-target-head' },
          el('span', { className: 'linkle-wire-port is-in', dataset: { wirePortIn: t.key }, 'aria-hidden': 'true' }),
          el('span', { className: 'badge badge-neutral tabular-nums', text: `#${t.label}` }),
          el('span', { className: 'linkle-wire-stamp', dataset: { wireStamp: t.key } })
        );

        const watchLink = el('a', {
          className: 'linkle-option-watch',
          dataset: { targetWatch: '' },
          href: t.watch_url || '#',
          target: '_blank',
          rel: 'noopener noreferrer',
          hidden: !t.watch_url,
          text: 'Watch ↗',
        });

        if (wire.is_audio_mode) {
          const visualSlot = el(
            'div',
            { className: 'linkle-wire-visual-slot', dataset: { targetVisualSlot: '' } },
            t.thumb_url
              ? el('img', { className: 'linkle-wire-chat-thumb', src: t.thumb_url, alt: '', loading: 'lazy' })
              : el('span', { className: 'linkle-wire-visual-placeholder', text: 'Thumbnail unlocks on Try 3' })
          );
          const body = el(
            'div',
            { className: 'linkle-wire-audio-target-body' },
            visualSlot,
            el('div', { className: 'linkle-wire-target-emotes' }, t.emotes?.length ? buildEmoteBars(t.emotes, true) : null),
            el('div', { className: 'linkle-wire-target-chat' }, t.chat?.length ? buildChatFeed(t.chat, `#${t.label}`, true) : null),
            el(
              'div',
              { className: 'linkle-wire-target-footer', dataset: { targetFooter: '' } },
              el('span', { className: 'linkle-wire-target-label', dataset: { targetTitle: '' }, text: t.title || 'Hidden until matched' }),
              watchLink
            )
          );
          nodes.push(
            el(
              'article',
              {
                className: 'linkle-wire-target is-audio-target',
                dataset: { targetKey: t.key, targetNum: t.label, lockedBy: t.locked_by || '' },
              },
              head,
              body
            )
          );
        } else {
          const thumbWrap = el(
            'div',
            { className: 'linkle-option-thumb-wrap' },
            t.thumb_url ? el('img', { className: 'linkle-option-thumb', src: t.thumb_url, alt: '', loading: 'lazy' }) : null,
            t.duration_text ? el('span', { className: 'badge badge-duration linkle-option-dur tabular-nums', text: t.duration_text }) : null
          );
          const body = el(
            'div',
            { className: 'linkle-wire-link-body' },
            el('div', { className: 'linkle-option-title', text: t.title || '' }),
            el(
              'div',
              { className: 'linkle-wire-target-footer', dataset: { targetFooter: '' } },
              el('span', { className: 'linkle-option-channel', text: t.channel || '' }),
              watchLink
            )
          );
          nodes.push(
            el(
              'article',
              {
                className: 'linkle-wire-target',
                dataset: { targetKey: t.key, targetNum: t.label, lockedBy: '' },
              },
              head,
              thumbWrap,
              body
            )
          );
        }
      }
      targetGrid.replaceChildren(...nodes);
    }
  }
}

/* ============================================================================
   6. KeypadController (Emote-le)
   ============================================================================ */

class KeypadController {
  constructor(board, arena) {
    this.board = board;
    this.arena = arena;
    this.targetSize = Math.max(1, Number(board.dataset.targetSize || 3));
    this.draft = createKeypadDraft(this.targetSize);
    this.urlByCode = new Map();
    this.bindEvents();
  }

  init(view) {
    this.seedMetadata(view);
    this.renderDraftRow(-1);
    this.renderKeypadSelection();
    if (view && view.status !== 'active') {
      this.syncTopPopover(view);
    }
  }

  seedMetadata(view) {
    const kp = view?.keypad;
    if (kp && Number(kp.target_size) > 0) {
      this.targetSize = Number(kp.target_size);
    }
    this.urlByCode.clear();
    for (const k of kp?.keys || []) {
      if (k && k.code) this.urlByCode.set(k.code, k.asset_url || '');
    }
    for (const btn of this.board.querySelectorAll('[data-keypad-key]')) {
      const code = btn.dataset.keypadKey || '';
      if (code && !this.urlByCode.has(code)) {
        const img = btn.querySelector('img');
        this.urlByCode.set(code, btn.dataset.emoteUrl || img?.getAttribute('src') || '');
      }
    }
  }

  getActiveRowIndex() {
    const rows = this.arena.view?.keypad?.rows;
    return Array.isArray(rows) ? rows.length : 0;
  }

  bindEvents() {
    this.board.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;

      // Emote key click
      const keyBtn = target.closest('[data-keypad-key]');
      if (keyBtn && !keyBtn.disabled) {
        if (this.arena.view?.status !== 'active') return;
        const code = keyBtn.dataset.keypadKey || '';
        const prevLen = this.draft.length;
        this.draft = toggleKeypadCode(this.draft, code, this.targetSize);
        const poppedIdx = this.draft.length > prevLen ? this.draft.length - 1 : -1;
        this.renderDraftRow(poppedIdx);
        this.renderKeypadSelection();
        return;
      }

      // Click filled cell in active draft row -> remove emote
      const cellEl = target.closest('[data-matrix-cell]');
      if (cellEl && this.arena.view?.status === 'active') {
        const rowEl = cellEl.closest('[data-matrix-row]');
        const rowIdx = Number(rowEl?.dataset.matrixRow ?? -1);
        if (rowIdx === this.getActiveRowIndex()) {
          const code = cellEl.dataset.draftCode || '';
          if (code) {
            this.draft = toggleKeypadCode(this.draft, code, this.targetSize);
            this.renderDraftRow(-1);
            this.renderKeypadSelection();
          }
        }
        return;
      }

      // Clear draft
      if (target.closest('[data-action="clear-keypad"]')) {
        if (this.arena.view?.status !== 'active') return;
        this.draft = createKeypadDraft(this.targetSize);
        this.renderDraftRow(-1);
        this.renderKeypadSelection();
        return;
      }

      // Submit guess
      const submitBtn = target.closest('[data-action="submit-keypad"]');
      if (submitBtn && !submitBtn.disabled) {
        event.preventDefault();
        this.submitDraft(submitBtn);
      }
    });

    this.board.addEventListener('submit', (event) => {
      event.preventDefault();
      const submitBtn = this.board.querySelector('[data-action="submit-keypad"]');
      if (submitBtn && !submitBtn.disabled) this.submitDraft(submitBtn);
    });

    // Scoped Enter & Backspace keyboard handling (only inside #game-stage or document.body)
    document.addEventListener('keydown', (event) => {
      if (event.defaultPrevented || event.repeat) return;
      if (event.metaKey || event.ctrlKey || event.altKey || event.shiftKey) return;
      if (!this.board.isConnected) return;
      if (this.arena.view?.status !== 'active') return;

      const activeEl = document.activeElement;
      if (activeEl instanceof Element) {
        if (activeEl.closest('input, textarea, select, [contenteditable="true"], dialog')) return;
        if (activeEl.closest('[popover]:popover-open')) return;
        const inStage = activeEl === document.body || activeEl === document.documentElement || this.arena.stage.contains(activeEl);
        if (!inStage) return;
      }

      if (event.key === 'Backspace') {
        if (this.draft.length > 0) {
          event.preventDefault();
          this.draft = this.draft.slice(0, -1);
          this.renderDraftRow(-1);
          this.renderKeypadSelection();
        }
        return;
      }

      if (event.key === 'Enter') {
        if (activeEl instanceof Element) {
          if (activeEl.closest('a, [data-action="clear-keypad"], [data-action="submit-keypad"], [data-action="new-session"]')) return;
          if (activeEl.closest('button') && !activeEl.closest('[data-keypad-board]')) return;
        }
        if (this.draft.length === this.targetSize) {
          event.preventDefault();
          const submitBtn = this.board.querySelector('[data-action="submit-keypad"]');
          this.submitDraft(submitBtn);
        }
      }
    });
  }

  submitDraft(submitBtn) {
    if (this.draft.length !== this.targetSize) return;
    const codes = [...this.draft];
    this.arena.submitTurn(
      {
        kind: 'guess',
        emotes: codes,
        emote_codes: codes,
      },
      submitBtn
    );
  }

  ensureDraftRowButtons(rowEl) {
    if (!rowEl) return;
    const cells = Array.from(rowEl.querySelectorAll('[data-matrix-cell]'));
    cells.forEach((cell, idx) => {
      if (cell.tagName !== 'BUTTON') {
        const btn = el('button', {
          type: 'button',
          className: 'linkle-matrix-cell is-draft',
          dataset: { matrixCell: idx },
          disabled: true,
        });
        cell.replaceWith(btn);
      }
    });
  }

  renderDraftRow(animateIdx = -1) {
    const matrix = this.board.querySelector('[data-keypad-matrix]');
    if (!matrix) return;
    const activeRowIdx = this.getActiveRowIndex();
    const isActive = this.arena.view?.status === 'active';

    for (const rowEl of matrix.querySelectorAll('[data-matrix-row]')) {
      const rIdx = Number(rowEl.dataset.matrixRow ?? -1);
      const isPast = rIdx < activeRowIdx;
      const isDraft = isActive && rIdx === activeRowIdx;
      rowEl.classList.toggle('is-evaluated', isPast);
      rowEl.classList.toggle('is-active-draft', isDraft);
      rowEl.classList.toggle('is-future', !isPast && !isDraft);
    }

    if (!isActive) return;
    const rowEl = matrix.querySelector(`[data-matrix-row="${activeRowIdx}"]`);
    if (!rowEl) return;

    this.ensureDraftRowButtons(rowEl);
    const cells = rowEl.querySelectorAll('[data-matrix-cell]');
    cells.forEach((cell, idx) => {
      const code = this.draft[idx] || '';
      cell.replaceChildren();
      cell.classList.remove('is-empty', 'is-exact', 'is-near', 'is-miss');
      cell.classList.add('is-draft');
      cell.removeAttribute('aria-hidden');

      if (code) {
        cell.classList.add('is-filled');
        cell.dataset.draftCode = code;
        if ('disabled' in cell) cell.disabled = false;
        const url = this.urlByCode.get(code) || '';
        if (url) {
          cell.append(el('img', { className: 'linkle-emote', src: url, alt: code }));
        }
        cell.append(el('span', { className: 'linkle-matrix-cell-code', text: code }));
        if (idx === animateIdx) {
          animateTilePop(cell);
        }
      } else {
        cell.classList.remove('is-filled');
        delete cell.dataset.draftCode;
        if ('disabled' in cell) cell.disabled = true;
        cell.append(el('span', { className: 'linkle-matrix-slot-placeholder', text: `Pick #${idx + 1}` }));
      }
    });
  }

  renderKeypadSelection() {
    const isActive = this.arena.view?.status === 'active';
    const picked = new Set(this.draft);

    for (const btn of this.board.querySelectorAll('[data-keypad-key]')) {
      const code = btn.dataset.keypadKey || '';
      const isPicked = isActive && picked.has(code);
      btn.classList.toggle('is-selected', isPicked);
      btn.setAttribute('aria-pressed', isPicked ? 'true' : 'false');
      btn.disabled = !isActive;
    }

    const codesInput = this.board.querySelector('[data-keypad-codes-input]');
    if (codesInput) codesInput.value = JSON.stringify(this.draft);

    const activeActions = this.board.querySelector('[data-keypad-active-actions]');
    if (activeActions) activeActions.toggleAttribute('hidden', !isActive);

    const finishedActions = this.board.querySelector('[data-keypad-finished-actions]');
    if (finishedActions) finishedActions.toggleAttribute('hidden', isActive);

    const shareBtn = this.board.querySelector('[data-keypad-share]');
    if (shareBtn) {
      const shareText = this.arena.view?.reveal?.share_text || '';
      shareBtn.toggleAttribute('hidden', isActive || !shareText);
      if (shareText) shareBtn.dataset.copyText = shareText;
    }

    const submitBtn = this.board.querySelector('[data-action="submit-keypad"]');
    if (submitBtn) {
      submitBtn.disabled = !isActive || this.draft.length !== this.targetSize;
    }
    const clearBtn = this.board.querySelector('[data-action="clear-keypad"]');
    if (clearBtn) {
      clearBtn.disabled = !isActive || this.draft.length === 0;
    }
  }

  applyRevealedCell(cell, data) {
    if (!cell || !data) return;
    cell.replaceChildren();
    cell.classList.remove('is-draft', 'is-empty', 'is-filled', 'is-exact', 'is-near', 'is-miss');
    delete cell.dataset.draftCode;
    if ('disabled' in cell) cell.disabled = true;

    if (data.state) {
      cell.classList.add(`is-${data.state}`);
    }
    const url = data.asset_url || this.urlByCode.get(data.code) || '';
    if (url) {
      cell.append(el('img', { className: 'linkle-emote', src: url, alt: data.code || '', loading: 'lazy' }));
    }
    cell.append(el('span', { className: 'linkle-matrix-cell-code', text: data.code || '' }));
    const label = data.state === 'exact' ? 'Top 3' : data.state === 'near' ? 'Close' : 'Miss';
    cell.append(el('span', { className: 'linkle-matrix-cell-state', text: label }));
  }

  syncKeypadKeyStates(view) {
    const stateMap = new Map();
    for (const k of view?.keypad?.keys || []) {
      if (k && k.code) stateMap.set(k.code, k.state || '');
    }
    for (const btn of this.board.querySelectorAll('[data-keypad-key]')) {
      const code = btn.dataset.keypadKey || '';
      const st = stateMap.get(code) || '';
      btn.classList.toggle('is-exact', st === 'exact');
      btn.classList.toggle('is-near', st === 'near');
      btn.classList.toggle('is-miss', st === 'miss');
    }
  }

  syncTopPopover(view) {
    const pop = this.board.querySelector('[data-keypad-top-popover]');
    if (!pop) return;
    const body = pop.querySelector('[data-keypad-top-body]') || pop.querySelector('.linkle-popover-body') || pop;
    const unlockedClues = (view?.clues || []).filter((c) => c && !c.locked);
    if (unlockedClues.length === 0) return;

    body.replaceChildren(...unlockedClues.map((c) => buildClueContent(c)));
    hydrateEmoteShares(pop);
  }

  rebuildKeypadBoard(view) {
    const kp = view?.keypad;
    if (!kp) return;

    const titleEl = this.board.querySelector('.linkle-keypad-prompt-title');
    if (titleEl) titleEl.textContent = kp.prompt_card?.title || '';
    const thumbEl = this.board.querySelector('.linkle-keypad-thumb');
    if (thumbEl && kp.prompt_card?.thumb_url) thumbEl.src = kp.prompt_card.thumb_url;
    const durEl = this.board.querySelector('[data-prompt-dur]');
    if (durEl) {
      durEl.textContent = kp.prompt_card?.duration_text || '';
      durEl.toggleAttribute('hidden', !kp.prompt_card?.duration_text);
    }
    const channelEl = this.board.querySelector('[data-prompt-channel], .linkle-keypad-prompt-meta .linkle-option-channel');
    if (channelEl) {
      channelEl.textContent = kp.prompt_card?.channel || '';
      channelEl.toggleAttribute('hidden', !kp.prompt_card?.channel);
    }
    const viewsEl = this.board.querySelector('[data-prompt-views]');
    if (viewsEl) {
      viewsEl.textContent = kp.prompt_card?.views_text ? `${kp.prompt_card.views_text} views` : '';
      viewsEl.toggleAttribute('hidden', !kp.prompt_card?.views_text);
    }

    const audioSlot = this.board.querySelector('.linkle-keypad-audio-slot');
    const audio = this.board.querySelector('audio[data-clue-audio-id="keypad_audio"]');
    if (audioSlot) audioSlot.toggleAttribute('hidden', !kp.audio_url);
    if (audio && kp.audio_url) {
      syncAudioSource(audio, kp.audio_url);
    }

    const watchEl = this.board.querySelector('[data-prompt-watch]');
    if (watchEl) {
      watchEl.toggleAttribute('hidden', !kp.prompt_card?.watch_url);
      if (kp.prompt_card?.watch_url) watchEl.setAttribute('href', kp.prompt_card.watch_url);
    }

    // Reset 5-row matrix cleanly
    const matrix = this.board.querySelector('[data-keypad-matrix]');
    if (matrix) {
      for (const rowEl of matrix.querySelectorAll('[data-matrix-row]')) {
        const rIdx = Number(rowEl.dataset.matrixRow ?? -1);
        const cells = Array.from(rowEl.querySelectorAll('[data-matrix-cell]'));
        cells.forEach((cell, cIdx) => {
          if (rIdx === 0) {
            const btn = el(
              'button',
              { type: 'button', className: 'linkle-matrix-cell is-draft', dataset: { matrixCell: cIdx }, disabled: true },
              el('span', { className: 'linkle-matrix-slot-placeholder', text: `Pick #${cIdx + 1}` })
            );
            cell.replaceWith(btn);
          } else {
            const div = el('div', {
              className: 'linkle-matrix-cell is-empty',
              dataset: { matrixCell: cIdx },
              'aria-hidden': 'true',
            });
            cell.replaceWith(div);
          }
        });
      }
    }

    // Rebuild 24-emote keypad grid
    const grid = this.board.querySelector('[data-keypad-grid]');
    if (grid) {
      grid.replaceChildren(
        ...(kp.keys || []).map((k) =>
          el(
            'button',
            {
              type: 'button',
              className: k.state ? `linkle-keypad-key is-${k.state}` : 'linkle-keypad-key',
              dataset: { keypadKey: k.code, emoteUrl: k.asset_url || '' },
              'aria-pressed': 'false',
            },
            k.asset_url ? el('img', { className: 'linkle-keypad-emote-img', src: k.asset_url, alt: '', loading: 'lazy' }) : null,
            el('span', { className: 'linkle-keypad-code', text: k.code })
          )
        )
      );
    }

    const popBody = this.board.querySelector('[data-keypad-top-body]');
    if (popBody) popBody.replaceChildren();
  }

  reconcile(view, effect = {}) {
    const kp = view?.keypad;
    if (!kp) return;

    this.seedMetadata(view);

    const audio = this.board.querySelector('audio[data-clue-audio-id="keypad_audio"]');
    if (audio && kp.audio_url) {
      syncAudioSource(audio, kp.audio_url);
    }

    const watchEl = this.board.querySelector('[data-prompt-watch]');
    if (watchEl) {
      if (kp.prompt_card?.watch_url) {
        watchEl.setAttribute('href', kp.prompt_card.watch_url);
        watchEl.toggleAttribute('hidden', false);
      } else {
        watchEl.toggleAttribute('hidden', true);
      }
    }

    if (effect.round_changed) {
      this.draft = createKeypadDraft(this.targetSize);
      this.rebuildKeypadBoard(view);
      this.renderDraftRow(-1);
      this.renderKeypadSelection();
      return;
    }

    // Backend TurnEffect.RevealedRow is 1-based (0 when no row revealed).
    const revealedIdx = Number.isInteger(effect.revealed_row) && effect.revealed_row > 0 ? effect.revealed_row - 1 : -1;
    if (revealedIdx >= 0 && Array.isArray(kp.rows) && kp.rows[revealedIdx]) {
      this.draft = createKeypadDraft(this.targetSize);
      const rowData = kp.rows[revealedIdx];
      const matrix = this.board.querySelector('[data-keypad-matrix]');
      const rowEl = matrix?.querySelector(`[data-matrix-row="${revealedIdx}"]`);
      const cells = rowEl ? Array.from(rowEl.querySelectorAll('[data-matrix-cell]')) : [];

      if (rowEl) {
        rowEl.classList.remove('is-active-draft', 'is-future');
        rowEl.classList.add('is-evaluated');
      }

      animateRowReveal(cells, (cell, idx) => {
        this.applyRevealedCell(cell, rowData[idx]);
      }).then(() => {
        this.syncKeypadKeyStates(view);
        this.renderDraftRow(-1);
        this.renderKeypadSelection();
        if (view.status !== 'active') {
          this.syncTopPopover(view);
        }
      });
      return;
    }

    this.syncKeypadKeyStates(view);
    this.renderDraftRow(-1);
    this.renderKeypadSelection();
    if (view.status !== 'active') {
      this.syncTopPopover(view);
    }
  }
}

/* ============================================================================
   7. OrderController (Views Rankle — Pointer Drag + FLIP + Tap-to-Swap)
   ============================================================================ */

class OrderController {
  constructor(board, arena) {
    this.board = board;
    this.arena = arena;
    this.keys = [];
    this.lockedIndices = new Set();
    this.nodesByKey = new Map();
    this.titleByKey = new Map();
    this.selectedIdx = -1;
    this.drag = null;

    this.bindEvents();
  }

  init(view) {
    this.seedFromDOMAndView(view);
    this.renderListUI(false);
    this.renderTriesStrip(view);
  }

  getOrderItems(list) {
    return Array.from(list.querySelectorAll('[data-order-key]'));
  }

  seedFromDOMAndView(view) {
    const list = this.board.querySelector('[data-order-list]');
    if (!list) return;

    this.keys = [];
    this.lockedIndices = new Set();
    this.nodesByKey = new Map();
    this.titleByKey = new Map();
    this.selectedIdx = -1;

    this.getOrderItems(list).forEach((item, idx) => {
      const key = item.dataset.orderKey || '';
      if (!key) return;
      this.keys.push(key);
      this.nodesByKey.set(key, item);
      const titleEl = item.querySelector('.linkle-order-title');
      this.titleByKey.set(key, titleEl ? titleEl.textContent.trim() : key);
      if (item.dataset.locked === '1' || item.classList.contains('is-locked')) {
        this.lockedIndices.add(idx);
      }
    });

    if (view?.order) {
      this.syncLockedSetFromView(view.order);
    }
  }

  syncLockedSetFromView(orderView) {
    this.lockedIndices = new Set();
    const lockedKeys = new Set();
    if (orderView.locked_keys && typeof orderView.locked_keys === 'object') {
      for (const [idxStr, key] of Object.entries(orderView.locked_keys)) {
        const idx = Number(idxStr);
        if (Number.isInteger(idx) && idx >= 0) this.lockedIndices.add(idx);
        if (key) lockedKeys.add(key);
      }
    }
    for (const item of orderView.items || []) {
      if (item && Number(item.locked_slot) > 0) {
        this.lockedIndices.add(Number(item.locked_slot) - 1);
        if (item.key) lockedKeys.add(item.key);
      }
    }
    this.keys.forEach((k, idx) => {
      if (lockedKeys.has(k)) this.lockedIndices.add(idx);
    });
  }

  announce(msg) {
    const live = this.board.querySelector('[data-order-announce]');
    if (!live || !msg) return;
    live.textContent = '';
    requestAnimationFrame(() => {
      live.textContent = msg;
    });
  }

  commitReorder(nextKeys, movedKey, focusEl = null) {
    const changed = nextKeys.some((k, idx) => this.keys[idx] !== k);
    this.keys = nextKeys;
    this.selectedIdx = -1;

    const list = this.board.querySelector('[data-order-list]');
    const orderedNodes = this.keys.map((k) => this.nodesByKey.get(k)).filter(Boolean);
    if (list && orderedNodes.length > 0) {
      flipReorder(list, orderedNodes);
    }
    this.renderListUI(false);

    if (focusEl instanceof HTMLElement && focusEl.isConnected && !focusEl.disabled) {
      focusEl.focus({ preventScroll: true });
    }

    if (changed && movedKey) {
      const newIdx = this.keys.indexOf(movedKey);
      const title = this.titleByKey.get(movedKey) || 'Item';
      if (newIdx >= 0) {
        this.announce(`Moved ${title} to rank #${newIdx + 1}`);
      }
    }
  }

  bindEvents() {
    this.board.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;

      const submitBtn = target.closest('[data-action="submit-order"]');
      if (submitBtn && !submitBtn.disabled) {
        event.preventDefault();
        const orderCopy = [...this.keys];
        this.arena.submitTurn({ kind: 'guess', order: orderCopy, order_keys: orderCopy }, submitBtn);
        return;
      }

      if (this.arena.view?.status !== 'active') return;

      const upBtn = target.closest('[data-order-up]');
      if (upBtn && !upBtn.disabled) {
        const item = upBtn.closest('[data-order-key]');
        const key = item?.dataset.orderKey || '';
        const idx = this.keys.indexOf(key);
        const nextKeys = moveOrderItem(this.keys, this.lockedIndices, idx, -1);
        this.commitReorder(nextKeys, key, upBtn);
        return;
      }

      const downBtn = target.closest('[data-order-down]');
      if (downBtn && !downBtn.disabled) {
        const item = downBtn.closest('[data-order-key]');
        const key = item?.dataset.orderKey || '';
        const idx = this.keys.indexOf(key);
        const nextKeys = moveOrderItem(this.keys, this.lockedIndices, idx, 1);
        this.commitReorder(nextKeys, key, downBtn);
        return;
      }

      const swapBtn = target.closest('[data-order-swap]');
      if (swapBtn && !swapBtn.disabled) {
        const item = swapBtn.closest('[data-order-key]');
        this.handleTapSwap(item, swapBtn);
        return;
      }

      const item = target.closest('[data-order-key]');
      if (item && !target.closest('a, button, [data-order-grip], audio, input')) {
        this.handleTapSwap(item, null);
      }
    });

    this.board.addEventListener('submit', (event) => {
      event.preventDefault();
      const submitBtn = this.board.querySelector('[data-action="submit-order"]');
      if (submitBtn && !submitBtn.disabled) {
        const orderCopy = [...this.keys];
        this.arena.submitTurn({ kind: 'guess', order: orderCopy, order_keys: orderCopy }, submitBtn);
      }
    });

    // Pointer Drag-and-Drop on [data-order-grip]
    this.board.addEventListener('pointerdown', (event) => {
      if (event.button !== 0 || this.drag) return;
      if (this.arena.view?.status !== 'active') return;

      const target = event.target;
      if (!(target instanceof Element)) return;
      const grip = target.closest('[data-order-grip]');
      if (!grip || grip.disabled) return;

      const item = grip.closest('[data-order-key]');
      const key = item?.dataset.orderKey || '';
      const fromIdx = this.keys.indexOf(key);
      if (fromIdx < 0 || this.lockedIndices.has(fromIdx)) return;

      const list = this.board.querySelector('[data-order-list]');
      if (!list) return;

      event.preventDefault();
      try {
        grip.setPointerCapture(event.pointerId);
      } catch {
        // Ignore
      }

      this.selectedIdx = -1;
      const rects = this.keys.map((k) => {
        const node = this.nodesByKey.get(k);
        return node ? node.getBoundingClientRect() : { top: 0, bottom: 0, height: 0 };
      });
      const midpointsY = rects.map((r) => r.top + r.height / 2);

      const indicatorEl = el('div', {
        className: 'linkle-order-drop-indicator',
        'aria-hidden': 'true',
        hidden: true,
      });
      list.append(indicatorEl);

      item.classList.add('is-dragging');
      item.style.zIndex = '10';

      this.drag = {
        pointerId: event.pointerId,
        grip,
        item,
        key,
        fromIdx,
        targetIdx: fromIdx,
        startY: event.clientY,
        listTop: list.getBoundingClientRect().top,
        rects,
        midpointsY,
        indicatorEl,
      };
      this.renderListUI(false);
    });

    this.board.addEventListener('pointermove', (event) => {
      if (!this.drag || event.pointerId !== this.drag.pointerId) return;
      const d = this.drag;
      const dy = event.clientY - d.startY;
      d.item.style.translate = `0px ${dy}px`;

      const nextTarget = computeDropIndexFromMidpoints(d.midpointsY, event.clientY, this.lockedIndices);
      if (nextTarget >= 0 && nextTarget !== d.targetIdx) {
        d.targetIdx = nextTarget;
        this.updateDropIndicator(d);
      }
    });

    const finishDrag = (event, commit) => {
      if (!this.drag || (event && event.pointerId !== undefined && event.pointerId !== this.drag.pointerId)) return;
      const d = this.drag;
      this.drag = null;

      try {
        d.grip.releasePointerCapture(d.pointerId);
      } catch {
        // Ignore
      }
      d.item.classList.remove('is-dragging');
      d.item.style.translate = '';
      d.item.style.zIndex = '';
      d.indicatorEl.remove();

      for (const node of this.nodesByKey.values()) {
        node.classList.remove('is-drop-target');
        delete node.dataset.dropSide;
      }

      if (commit && d.targetIdx >= 0 && d.targetIdx !== d.fromIdx) {
        const nextKeys = reorderUnlockedToSlot(this.keys, d.fromIdx, d.targetIdx, this.lockedIndices);
        this.commitReorder(nextKeys, d.key, d.grip);
      }
    };

    this.board.addEventListener('pointerup', (event) => finishDrag(event, true));
    this.board.addEventListener('pointercancel', (event) => finishDrag(event, false));

    document.addEventListener('keydown', (event) => {
      if (event.key === 'Escape' && this.drag) {
        event.preventDefault();
        finishDrag(null, false);
      }
    });
  }

  updateDropIndicator(d) {
    for (const node of this.nodesByKey.values()) {
      node.classList.remove('is-drop-target');
      delete node.dataset.dropSide;
    }

    if (d.targetIdx < 0 || d.targetIdx === d.fromIdx) {
      d.indicatorEl.toggleAttribute('hidden', true);
      return;
    }

    const targetKey = this.keys[d.targetIdx];
    const targetNode = this.nodesByKey.get(targetKey);
    const targetRect = d.rects[d.targetIdx];
    const isMovingDown = d.targetIdx > d.fromIdx;

    if (targetNode) {
      targetNode.classList.add('is-drop-target');
      targetNode.dataset.dropSide = isMovingDown ? 'after' : 'before';
    }
    if (targetRect) {
      const y = (isMovingDown ? targetRect.bottom : targetRect.top) - d.listTop;
      d.indicatorEl.style.translate = `0px ${Math.round(y)}px`;
      d.indicatorEl.toggleAttribute('hidden', false);
    }
  }

  handleTapSwap(item, focusEl) {
    if (!item) return;
    const key = item.dataset.orderKey || '';
    const idx = this.keys.indexOf(key);
    if (idx < 0 || this.lockedIndices.has(idx)) return;

    if (this.selectedIdx < 0) {
      this.selectedIdx = idx;
      this.renderListUI(false);
    } else if (this.selectedIdx === idx) {
      this.selectedIdx = -1;
      this.renderListUI(false);
    } else {
      const nextKeys = swapOrderItems(this.keys, this.lockedIndices, this.selectedIdx, idx);
      this.commitReorder(nextKeys, key, focusEl);
    }
  }

  renderListUI(reorderDOM = false) {
    const list = this.board.querySelector('[data-order-list]');
    if (!list) return;
    const isActive = this.arena.view?.status === 'active';
    this.board.dataset.orderActive = isActive ? '1' : '0';

    if (reorderDOM) {
      const orderedNodes = this.keys.map((k) => this.nodesByKey.get(k)).filter(Boolean);
      flipReorder(list, orderedNodes);
    }

    this.keys.forEach((key, idx) => {
      const item = this.nodesByKey.get(key);
      if (!item) return;

      const isLocked = this.lockedIndices.has(idx);
      const isSelected = isActive && !isLocked && idx === this.selectedIdx;

      item.dataset.locked = isLocked ? '1' : '0';
      item.classList.toggle('is-locked', isLocked);
      item.classList.toggle('is-selected', isSelected);

      const rankEl = item.querySelector('[data-order-rank]');
      if (rankEl) rankEl.textContent = `#${idx + 1}`;

      const grip = item.querySelector('[data-order-grip]');
      if (grip) {
        grip.disabled = !isActive || isLocked;
      }

      // Hide only [data-order-controls] (keep [data-order-actions] visible so [data-order-watch] shows!)
      const controls = item.querySelector('[data-order-controls]');
      if (controls) {
        controls.toggleAttribute('hidden', !isActive || isLocked);
      }

      const swapBtn = item.querySelector('[data-order-swap]');
      if (swapBtn) {
        swapBtn.classList.toggle('is-active', isSelected);
        swapBtn.setAttribute('aria-pressed', isSelected ? 'true' : 'false');
        swapBtn.textContent = isSelected ? 'Cancel' : 'Swap';
        swapBtn.disabled = !isActive || isLocked;
      }

      let canUp = false;
      for (let j = idx - 1; j >= 0; j--) {
        if (!this.lockedIndices.has(j)) {
          canUp = true;
          break;
        }
      }
      let canDown = false;
      for (let j = idx + 1; j < this.keys.length; j++) {
        if (!this.lockedIndices.has(j)) {
          canDown = true;
          break;
        }
      }

      const upBtn = item.querySelector('[data-order-up]');
      if (upBtn) upBtn.disabled = !isActive || isLocked || !canUp;
      const downBtn = item.querySelector('[data-order-down]');
      if (downBtn) downBtn.disabled = !isActive || isLocked || !canDown;
    });

    const keysInput = this.board.querySelector('[data-order-keys-input]');
    if (keysInput) keysInput.value = JSON.stringify(this.keys);

    const submitBtn = this.board.querySelector('[data-action="submit-order"]');
    if (submitBtn) {
      submitBtn.disabled = !isActive;
      submitBtn.toggleAttribute('hidden', !isActive);
    }

    const finishedActions = this.board.querySelector('[data-order-finished-actions]');
    if (finishedActions) finishedActions.toggleAttribute('hidden', isActive);

    const shareBtn = this.board.querySelector('[data-order-share]');
    if (shareBtn) {
      const shareText = this.arena.view?.reveal?.share_text || '';
      shareBtn.toggleAttribute('hidden', isActive || !shareText);
      if (shareText) shareBtn.dataset.copyText = shareText;
    }
  }

  renderTriesStrip(view) {
    const triesEl = this.board.querySelector('[data-order-tries]');
    if (!triesEl) return;
    const history = Array.isArray(view?.order?.history) ? view.order.history : [];

    for (const pill of triesEl.querySelectorAll('[data-try-pill]')) {
      const tryIdx = Number(pill.dataset.tryPill ?? -1);
      const row = history[tryIdx];
      pill.classList.toggle('is-used', Boolean(row));
      for (const pip of pill.querySelectorAll('[data-try-pip]')) {
        const slotIdx = Number(pip.dataset.tryPip ?? -1);
        const slot = row?.slots?.[slotIdx];
        pip.classList.remove('is-exact', 'is-near', 'is-far');
        if (slot && slot.state) {
          pip.classList.add(`is-${slot.state}`);
          pip.setAttribute('title', `#${slotIdx + 1} ${slot.title || ''}`);
        } else {
          pip.removeAttribute('title');
        }
      }
    }
  }

  rebuildOrderItems(view) {
    const list = this.board.querySelector('[data-order-list]');
    const items = view?.order?.items || [];
    if (!list) return;

    const nodes = items.map((it, idx) => {
      const isLocked = Number(it.locked_slot) > 0;
      return el(
        'li',
        {
          className: `linkle-order-item${isLocked ? ' is-locked' : ''}`,
          dataset: { orderItem: '', orderKey: it.key, locked: isLocked ? '1' : '0' },
        },
        el(
          'button',
          { type: 'button', className: 'linkle-order-grip', dataset: { orderGrip: '' }, 'aria-label': 'Drag to reorder', disabled: isLocked },
          iconGrip()
        ),
        el('div', { className: 'linkle-order-rank tabular-nums', dataset: { orderRank: '' }, text: `#${idx + 1}` }),
        el(
          'div',
          { className: 'linkle-order-thumb-wrap' },
          it.thumb_url ? el('img', { className: 'linkle-order-thumb', src: it.thumb_url, alt: '', loading: 'lazy' }) : null,
          it.duration_text ? el('span', { className: 'badge badge-duration linkle-option-dur tabular-nums', text: it.duration_text }) : null
        ),
        el(
          'div',
          { className: 'linkle-order-meta' },
          el('div', { className: 'linkle-order-title', text: it.title || '' }),
          el('div', { className: 'linkle-order-channel', text: it.channel || '' })
        ),
        el('div', { className: 'linkle-order-status', dataset: { orderStatus: '' } }),
        el(
          'div',
          { className: 'linkle-order-actions', dataset: { orderActions: '' } },
          el(
            'div',
            { className: 'linkle-order-controls', dataset: { orderControls: '' }, hidden: isLocked },
            el('button', { type: 'button', className: 'btn btn-xs linkle-order-swap-btn', dataset: { orderSwap: '' }, 'aria-pressed': 'false', text: 'Swap' }),
            el('button', { type: 'button', className: 'btn btn-xs linkle-order-arrow-btn', dataset: { orderUp: '' }, 'aria-label': 'Move up' }, iconArrowUp(13)),
            el('button', { type: 'button', className: 'btn btn-xs linkle-order-arrow-btn', dataset: { orderDown: '' }, 'aria-label': 'Move down' }, iconArrowDown(13))
          ),
          el('a', {
            className: 'linkle-option-watch',
            dataset: { orderWatch: '' },
            href: it.watch_url || '#',
            target: '_blank',
            rel: 'noopener noreferrer',
            hidden: !it.watch_url,
            text: 'Watch ↗',
          })
        )
      );
    });

    list.replaceChildren(...nodes);
  }

  reconcile(view, effect = {}) {
    const orderView = view?.order;
    if (!orderView) return;

    if (effect.round_changed) {
      this.rebuildOrderItems(view);
      this.seedFromDOMAndView(view);
      this.renderListUI(false);
      this.renderTriesStrip(view);
      return;
    }

    this.syncLockedSetFromView(orderView);
    this.renderTriesStrip(view);

    for (const it of orderView.items || []) {
      const node = this.nodesByKey.get(it.key);
      if (!node) continue;

      const isLocked = Number(it.locked_slot) > 0;
      node.classList.toggle('is-locked', isLocked);
      node.classList.toggle('is-near', !isLocked && it.feedback === 'near');
      node.classList.toggle('is-far', !isLocked && it.feedback === 'far');

      const statusEl = node.querySelector('[data-order-status]');
      if (statusEl) {
        statusEl.replaceChildren();
        if (it.views_text) {
          statusEl.append(el('span', { className: 'badge badge-success tabular-nums', text: it.views_text }));
        } else if (isLocked) {
          statusEl.append(el('span', { className: 'badge badge-success', text: 'Locked' }));
        } else if (it.feedback === 'near') {
          statusEl.append(el('span', { className: 'badge badge-warn', text: '1 slot off' }));
        } else if (it.feedback === 'far') {
          statusEl.append(el('span', { className: 'badge badge-danger', text: 'Far' }));
        }
      }

      const watchEl = node.querySelector('[data-order-watch]');
      if (watchEl) {
        if (it.watch_url) {
          watchEl.setAttribute('href', it.watch_url);
          watchEl.toggleAttribute('hidden', false);
        } else {
          watchEl.toggleAttribute('hidden', true);
        }
      }
    }

    const serverKeys = (orderView.items || []).map((it) => it.key);
    const shouldReorderToTrue =
      Boolean(effect.reordered_to_true) ||
      (view.status !== 'active' && serverKeys.length === this.keys.length && serverKeys.some((k, i) => k !== this.keys[i]));

    if (shouldReorderToTrue && serverKeys.length > 0) {
      this.keys = serverKeys;
      this.syncLockedSetFromView(orderView);
      this.renderListUI(true);
    } else {
      this.renderListUI(false);
    }

    for (const k of effect.locked_keys || []) {
      const node = this.nodesByKey.get(k);
      if (node) animateLockPulse(node);
    }
    for (const k of effect.wrong_keys || []) {
      const node = this.nodesByKey.get(k);
      if (node) animateShake(node);
    }
  }
}

/* ============================================================================
   8. LinkleArenaController (Top-Level Stateful Game Engine)
   ============================================================================ */

class LinkleArenaController {
  constructor(stage, initialState) {
    this.stage = stage;
    this.game = initialState.game || null;
    this.entityMode = initialState.entity_mode || '';
    this.customFilter = initialState.custom_filter || '';
    this.view = initialState.view || null;
    this.inFlight = false;
    this.boardController = null;

    const sessionURL =
      initialState.session_url ||
      (this.view?.session_id
        ? buildSessionURL(window.location.pathname, window.location.search, this.view.session_id)
        : '');
    if (sessionURL && typeof history !== 'undefined' && typeof history.replaceState === 'function') {
      try {
        history.replaceState(null, '', sessionURL);
      } catch {
        // Ignore
      }
    }

    if (initialState.error_msg) {
      this.showToast(initialState.error_msg, 'error');
    }

    this.mountBoardController();
    this.bindArenaActions();
  }

  getGameID() {
    return this.stage.dataset.gameId || this.view?.game_id || this.game?.id || '';
  }

  getBoardKind() {
    return this.stage.dataset.boardKind || this.stage.dataset.boardType || this.view?.board_type || '';
  }

  getTurnURL() {
    if (this.stage.dataset.turnUrl) return this.stage.dataset.turnUrl;
    const gameId = this.getGameID();
    const sessionId = this.stage.dataset.sessionId || this.view?.session_id || '';
    if (!gameId || !sessionId) return '';
    return `/games/${encodeURIComponent(gameId)}/sessions/${encodeURIComponent(sessionId)}/turn`;
  }

  getNewSessionURL() {
    if (this.stage.dataset.newSessionUrl) return this.stage.dataset.newSessionUrl;
    const gameId = this.getGameID();
    return gameId ? `/games/${encodeURIComponent(gameId)}/sessions` : '';
  }

  mountBoardController() {
    const kind = this.getBoardKind();
    if (kind === 'timeline') {
      const board = this.stage.querySelector('[data-timeline-board]');
      if (board) this.boardController = new TimelineController(board, this);
    } else if (kind === 'cards') {
      const board = this.stage.querySelector('[data-cards-board]');
      if (board) this.boardController = new CardsController(board, this);
    } else if (kind === 'wire') {
      const board = this.stage.querySelector('[data-wire-board]');
      if (board) this.boardController = new WireController(board, this);
    } else if (kind === 'keypad') {
      const board = this.stage.querySelector('[data-keypad-board]');
      if (board) this.boardController = new KeypadController(board, this);
    } else if (kind === 'order') {
      const board = this.stage.querySelector('[data-order-board]');
      if (board) this.boardController = new OrderController(board, this);
    }

    if (this.boardController && this.view) {
      this.boardController.init(this.view);
    }
  }

  bindArenaActions() {
    const shell = this.stage.closest('.linkle-play-shell') || document;
    shell.addEventListener('click', (event) => {
      const target = event.target;
      if (!(target instanceof Element)) return;

      const newBtn = target.closest('[data-action="new-session"]');
      if (newBtn && !newBtn.disabled) {
        event.preventDefault();
        this.startNewSession(newBtn);
        return;
      }

      const nextRoundBtn = target.closest('[data-action="next-round"]');
      if (nextRoundBtn && !nextRoundBtn.disabled) {
        event.preventDefault();
        this.submitTurn({ kind: 'next_round' }, nextRoundBtn);
        return;
      }

      const unlockBtn = target.closest('[data-action="unlock-clue"]');
      if (unlockBtn && !unlockBtn.disabled && this.stage.contains(unlockBtn)) {
        event.preventDefault();
        this.submitTurn({ kind: 'unlock_clue', clue_id: unlockBtn.dataset.clueId || '' }, unlockBtn);
      }
    });
  }

  showToast(message, variant = 'default') {
    const toast = this.stage.querySelector('[data-stage-toast]');
    if (!toast) return;
    const text = typeof message === 'string' ? message.trim() : '';
    const fallback = DEFAULT_BOARD_HINTS[this.getBoardKind()] || '';
    toast.textContent = text || fallback;
    toast.classList.toggle('is-error', Boolean(text && variant === 'error'));
    toast.classList.toggle('is-success', Boolean(text && variant === 'success'));
    toast.classList.toggle('is-warn', Boolean(text && variant === 'warn'));
    toast.classList.toggle('is-cold', Boolean(text && variant === 'cold'));
    toast.classList.toggle('is-info', Boolean(text && variant === 'info'));
    if (text && variant === 'error') {
      animateShake(toast);
    }
  }

  setBusy(triggerEl, busy) {
    if (!(triggerEl instanceof Element)) return;
    triggerEl.classList.toggle('is-busy', busy);
    triggerEl.setAttribute('aria-busy', busy ? 'true' : 'false');
    const parentCard = triggerEl.closest('.linkle-option-card');
    if (parentCard) {
      parentCard.classList.toggle('is-pending', busy);
    }
  }

  async submitTurn(action, triggerEl = null) {
    if (this.inFlight) return;
    const url = this.getTurnURL();
    if (!url) return;

    this.inFlight = true;
    this.setBusy(triggerEl, true);

    const payload = {
      ...action,
      version: Number(this.view?.version ?? this.stage.dataset.version ?? 0),
    };

    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
        },
        credentials: 'same-origin',
        body: JSON.stringify(payload),
      });

      let data = null;
      try {
        data = await res.json();
      } catch {
        data = null;
      }

      if (res.status === 401 && data?.redirect) {
        window.location.assign(data.redirect);
        return;
      }

      if (!res.ok || !data || data.ok === false || !data.view) {
        this.showToast(data?.error_msg || 'Could not process move. Please try again.', 'error');
        return;
      }

      const prevView = this.view;
      const nextView = data.view;
      const effect = data.effect || diffBoardViews(prevView, nextView, payload);
      this.view = nextView;

      this.reconcileStage(prevView, nextView, effect);
    } catch {
      this.showToast('Network error — your selection was kept. Try again.', 'error');
    } finally {
      this.setBusy(triggerEl, false);
      this.inFlight = false;
    }
  }

  async startNewSession(triggerEl = null) {
    if (this.inFlight) return;
    const url = this.getNewSessionURL();
    if (!url) return;

    this.inFlight = true;
    this.setBusy(triggerEl, true);

    const mode =
      triggerEl?.dataset.mode ||
      (this.customFilter ? 'custom' : this.view?.mode === 'daily' ? 'practice' : this.view?.mode || 'practice');
    const entity = triggerEl?.dataset.entity ?? this.entityMode;
    const filter = triggerEl?.dataset.filter ?? this.customFilter;

    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
        },
        credentials: 'same-origin',
        body: JSON.stringify({ mode, entity, filter }),
      });

      let data = null;
      try {
        data = await res.json();
      } catch {
        data = null;
      }

      if (res.status === 401 && data?.redirect) {
        window.location.assign(data.redirect);
        return;
      }

      if (!res.ok || !data || data.ok === false || !data.view) {
        this.showToast(data?.error_msg || 'Could not start a new round.', 'error');
        return;
      }

      const prevView = this.view;
      const nextView = data.view;
      this.view = nextView;

      const gameId = this.getGameID();
      this.stage.dataset.sessionId = nextView.session_id || '';
      this.stage.dataset.turnUrl = `/games/${encodeURIComponent(gameId)}/sessions/${encodeURIComponent(nextView.session_id || '')}/turn`;

      const nextURL =
        data.session_url || buildSessionURL(window.location.pathname, window.location.search, nextView.session_id || '');
      if (!this.boardController && nextURL) {
        window.location.assign(nextURL);
        return;
      }
      if (nextURL && typeof history !== 'undefined' && typeof history.replaceState === 'function') {
        try {
          history.replaceState(null, '', nextURL);
        } catch {
          // Ignore
        }
      }

      const shell = this.stage.closest('.linkle-play-shell');
      const topMode = shell?.querySelector('[data-topbar-mode]');
      if (topMode && nextView.mode) {
        topMode.textContent = nextView.mode.toUpperCase();
        topMode.classList.remove('badge-success', 'badge-accent', 'badge-neutral');
        topMode.classList.add(
          nextView.mode === 'daily' ? 'badge-success' : nextView.mode === 'custom' ? 'badge-accent' : 'badge-neutral'
        );
      }
      const isDaily = nextView.mode === 'daily';
      const topDaily = shell?.querySelector('[data-topbar-daily]');
      if (topDaily) topDaily.toggleAttribute('hidden', isDaily);
      const topPractice = shell?.querySelector('[data-topbar-practice]');
      if (topPractice) topPractice.textContent = isDaily ? 'Practice' : 'New Round';

      const effect = {
        action_kind: 'new_session',
        round_changed: true,
        round_revealed: false,
        status_changed: prevView?.status !== nextView.status,
        round_outcome: '',
        score_delta: 0,
        unlocked_clue_ids: [],
        eliminated_key: '',
        eliminated_tone: '',
        exact_key: '',
        answer_key: '',
        locked_keys: [],
        wrong_keys: [],
        revealed_row: 0,
        reordered_to_true: false,
      };
      this.reconcileStage(prevView, nextView, effect);
    } catch {
      this.showToast('Network error starting new round. Please try again.', 'error');
    } finally {
      this.setBusy(triggerEl, false);
      this.inFlight = false;
    }
  }

  reconcileStage(prevView, nextView, effect) {
    const roundOutcome = effect.round_outcome || inferRoundOutcome(nextView);
    this.stage.dataset.sessionId = nextView.session_id || '';
    this.stage.dataset.version = String(nextView.version ?? 0);
    this.stage.dataset.status = nextView.status || 'active';
    this.stage.dataset.roundOutcome = roundOutcome;

    const toastVariant = resolveToastVariant(nextView, effect);
    if (nextView.notice) {
      this.showToast(nextView.notice, toastVariant);
    } else if (roundOutcome === 'won') {
      this.showToast('Solved.', 'success');
    } else if (roundOutcome === 'lost') {
      this.showToast('Out of tries.', 'error');
    } else {
      this.showToast('', 'default');
    }

    this.reconcileHUD(prevView, nextView, effect, roundOutcome);

    if (this.boardController) {
      this.boardController.reconcile(nextView, effect);
    }

    this.reconcileRevealDock(nextView, roundOutcome);
  }

  reconcileHUD(prevView, nextView, effect, roundOutcome = '') {
    const kicker = this.stage.querySelector('[data-hud-kicker]');
    if (kicker) {
      const stateWord =
        roundOutcome === 'won'
          ? nextView.board_type === 'timeline'
            ? 'SCORED'
            : 'SOLVED'
          : roundOutcome === 'lost'
            ? 'MISSED'
            : nextView.round_revealed
              ? 'REVEALED'
              : 'ACTIVE';
      if (nextView.round_count > 1) {
        kicker.textContent = `ROUND ${(nextView.round_index ?? 0) + 1} OF ${nextView.round_count} · ${stateWord}`;
      } else {
        kicker.textContent = `${(nextView.mode || 'practice').toUpperCase()} · ${stateWord}`;
      }
    }

    if (effect.round_changed) {
      const titleEl = this.stage.querySelector('[data-hud-title], .linkle-hud-title');
      if (titleEl && nextView.prompt_title) titleEl.textContent = nextView.prompt_title;
      const subEl = this.stage.querySelector('[data-hud-sub], .linkle-hud-sub');
      if (subEl) {
        subEl.textContent = nextView.prompt_sub || '';
        subEl.toggleAttribute('hidden', !nextView.prompt_sub);
      }
    }

    const roundEl = this.stage.querySelector('[data-hud-round]');
    if (roundEl && nextView.round_count > 1) {
      roundEl.replaceChildren(
        document.createTextNode(`${(nextView.round_index ?? 0) + 1} `),
        el('span', { className: 'linkle-score-denom', text: `/ ${nextView.round_count}` })
      );
    }

    const triesEl = this.stage.querySelector('[data-hud-tries]');
    if (triesEl && nextView.max_attempts > 0) {
      triesEl.replaceChildren(
        document.createTextNode(`${nextView.attempt ?? 0} `),
        el('span', { className: 'linkle-score-denom', text: `/ ${nextView.max_attempts}` })
      );
    }

    const scoreEl = this.stage.querySelector('[data-hud-score]');
    if (scoreEl) {
      const isNewSession =
        effect.action_kind === 'new_session' ||
        (prevView?.session_id && nextView.session_id && prevView.session_id !== nextView.session_id);
      const fromVal = isNewSession ? 0 : Number(prevView?.score ?? 0);
      let numSpan = scoreEl.querySelector('[data-hud-score-num]');
      if (!numSpan || isNewSession) {
        numSpan = el('span', {
          dataset: { hudScoreNum: '1' },
          text: String(fromVal),
        });
        const denom =
          nextView.max_score > 0
            ? el('span', { className: 'linkle-score-denom', text: ` / ${nextView.max_score}` })
            : null;
        scoreEl.replaceChildren(numSpan, denom);
      }
      const toVal = Number(nextView.score ?? 0);
      animateScoreCount(numSpan, fromVal, toVal);

      const delta = !isNewSession ? toVal - fromVal : 0;
      const scoreBlock = this.stage.querySelector('[data-hud-score-block]');
      const deltaEl = this.stage.querySelector('[data-hud-score-delta]');
      if (delta > 0) {
        if (scoreBlock) {
          scoreBlock.classList.add('is-score-gain');
          window.setTimeout(() => {
            scoreBlock.classList.remove('is-score-gain');
          }, 1150);
        }
        if (deltaEl) {
          deltaEl.textContent = `+${delta}`;
          deltaEl.toggleAttribute('hidden', false);
          animateScoreDelta(deltaEl, () => {
            deltaEl.toggleAttribute('hidden', true);
          });
        }
      } else if (isNewSession && deltaEl) {
        deltaEl.toggleAttribute('hidden', true);
      }
    }
  }

  reconcileRevealDock(view, roundOutcome = '') {
    const dock = this.stage.querySelector('[data-reveal-dock]');
    if (!dock) return;

    const show = Boolean(view.reveal && (view.round_revealed || view.status !== 'active'));
    const wasHidden = dock.hasAttribute('hidden');
    dock.toggleAttribute('hidden', !show);
    if (!show) return;

    const rev = view.reveal;
    const outcome = roundOutcome || inferRoundOutcome(view);
    dock.classList.toggle('is-won', outcome === 'won');
    dock.classList.toggle('is-lost', outcome === 'lost');
    dock.classList.toggle('is-round', !outcome && view.status === 'active');

    const outcomeEl = dock.querySelector('[data-reveal-outcome]');
    if (outcomeEl) {
      outcomeEl.classList.remove('badge-success', 'badge-danger', 'badge-accent');
      if (outcome) {
        outcomeEl.toggleAttribute('hidden', false);
        outcomeEl.classList.add(outcome === 'won' ? 'badge-success' : 'badge-danger');
        if (view.board_type === 'timeline') {
          outcomeEl.textContent = Number(rev.days_off) === 0 ? 'EXACT' : outcome === 'won' ? 'SCORED' : 'MISSED';
        } else {
          outcomeEl.textContent = outcome === 'won' ? 'SOLVED' : 'MISSED';
        }
      } else {
        outcomeEl.toggleAttribute('hidden', true);
      }
    }

    const headlineEl = dock.querySelector('[data-reveal-headline]');
    if (headlineEl) headlineEl.textContent = rev.headline || '';

    const scoreEl = dock.querySelector('[data-reveal-score]');
    if (scoreEl) {
      scoreEl.replaceChildren(
        el('span', { className: 'linkle-reveal-score-num', text: String(rev.score ?? 0) }),
        rev.max_score > 0 ? document.createTextNode(' ') : null,
        rev.max_score > 0 ? el('span', { className: 'linkle-reveal-score-max', text: `/ ${rev.max_score} pts` }) : null
      );
    }

    const sublineEl = dock.querySelector('[data-reveal-subline]');
    if (sublineEl) {
      sublineEl.textContent = rev.subline || '';
      sublineEl.toggleAttribute('hidden', !rev.subline);
    }

    const factsEl = dock.querySelector('[data-reveal-facts]');
    if (factsEl) {
      const facts = Array.isArray(rev.facts) ? rev.facts : [];
      factsEl.replaceChildren(...facts.map((f) => el('li', { text: f })));
      factsEl.toggleAttribute('hidden', facts.length === 0);
    }

    const watchEl = dock.querySelector('[data-reveal-watch]');
    if (watchEl) {
      watchEl.toggleAttribute('hidden', !rev.watch_url);
      if (rev.watch_url) watchEl.setAttribute('href', rev.watch_url);
      const watchLabel = watchEl.querySelector('[data-reveal-watch-label]');
      if (watchLabel) watchLabel.textContent = rev.watch_label || 'Watch in VOD';
    }

    const nextForm = dock.querySelector('[data-next-round-form]');
    if (nextForm) {
      nextForm.toggleAttribute('hidden', !view.has_next_round);
      nextForm.setAttribute('action', this.getTurnURL());
    }

    const copyDiscord = dock.querySelector('[data-copy-discord]');
    if (copyDiscord) {
      const showDiscord = view.status !== 'active' && Boolean(rev.share_text);
      copyDiscord.toggleAttribute('hidden', !showDiscord);
      if (showDiscord) copyDiscord.dataset.copyText = rev.share_text;
    }

    const copyTwitch = dock.querySelector('[data-copy-twitch]');
    if (copyTwitch) {
      const showTwitch = view.status !== 'active' && Boolean(rev.share_one_line);
      copyTwitch.toggleAttribute('hidden', !showTwitch);
      if (showTwitch) copyTwitch.dataset.copyText = rev.share_one_line;
    }

    const playAgain = dock.querySelector('[data-reveal-play-again]');
    if (playAgain) playAgain.toggleAttribute('hidden', view.status === 'active');

    // Round history drawer ([data-round-history])
    const historyDrawer = dock.querySelector('[data-round-history]');
    if (historyDrawer) {
      const history = Array.isArray(view.round_history) ? view.round_history : [];
      const showHistory = view.status !== 'active' && history.length > 1;
      historyDrawer.toggleAttribute('hidden', !showHistory);
      if (showHistory) {
        const countEl = historyDrawer.querySelector('[data-round-history-count]');
        if (countEl) countEl.textContent = String(history.length);

        const tbody = historyDrawer.querySelector('[data-round-history-body]');
        if (tbody) {
          const isTimeline = view.board_type === 'timeline';
          tbody.replaceChildren(
            ...history.map((r) => {
              const vodCell = el(
                'td',
                null,
                r.watch_url
                  ? el('a', {
                      className: 'btn btn-xs',
                      href: r.watch_url,
                      target: '_blank',
                      rel: 'noopener noreferrer',
                      text: 'Watch',
                    })
                  : null
              );
              if (isTimeline) {
                return el(
                  'tr',
                  null,
                  el('td', { className: 'cell-title', text: r.headline || '' }),
                  el('td', { className: 'cell-mono tabular-nums', text: r.actual_date || '' }),
                  el('td', { className: 'tabular-nums', text: `${r.days_off ?? 0}d` }),
                  el('td', { className: 'tabular-nums', text: `${r.score ?? 0} / ${r.max_score ?? 0}` }),
                  vodCell
                );
              }
              return el(
                'tr',
                null,
                el('td', { className: 'cell-title', text: r.headline || '' }),
                el('td', { text: r.subline || '' }),
                el('td', { className: 'tabular-nums', text: `${r.score ?? 0} / ${r.max_score ?? 0}` }),
                vodCell
              );
            })
          );
        }
      }
    }

    if (wasHidden) {
      animateRevealEnter(dock);
      if (typeof dock.getBoundingClientRect === 'function' && typeof dock.scrollIntoView === 'function') {
        const rect = dock.getBoundingClientRect();
        if (rect.bottom > window.innerHeight || rect.top < 0) {
          dock.scrollIntoView({
            behavior: prefersReducedMotion() ? 'auto' : 'smooth',
            block: 'nearest',
          });
        }
      }
    }
  }
}

/* ============================================================================
   9. Global Helpers (/admin/games AST examples + Share Clipboard) & Bootstrap
   ============================================================================ */

document.addEventListener('click', (event) => {
  const target = event.target;
  if (!(target instanceof Element)) return;

  // Admin AST Playground: clickable example query chips
  const exampleBtn = target.closest('[data-ast-example]');
  if (exampleBtn) {
    const dsl = exampleBtn.dataset.astExample || '';
    const entity = exampleBtn.dataset.astEntity || '';
    const textarea = document.getElementById('ast-dsl-input');
    const entitySelect = document.getElementById('ast-entity-select');
    if (entitySelect && entity) {
      entitySelect.value = entity;
    }
    if (textarea) {
      textarea.value = dsl;
      textarea.focus();
    }
    return;
  }

  // Reveal Share Clipboard Copy
  const copyBtn = target.closest('[data-copy-text]');
  if (copyBtn) {
    const text = copyBtn.dataset.copyText || '';
    const defaultLabel = copyBtn.dataset.copyLabel || copyBtn.textContent || 'Copy';
    if (!text) return;
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(
        () => {
          copyBtn.textContent = 'Copied!';
          window.setTimeout(() => {
            copyBtn.textContent = defaultLabel;
          }, 1600);
        },
        () => {
          copyBtn.textContent = 'Copy failed';
          window.setTimeout(() => {
            copyBtn.textContent = defaultLabel;
          }, 1600);
        }
      );
    }
  }
});

function bootstrapArena() {
  const stage = document.getElementById('game-stage');
  if (!stage) return;

  const stateEl = document.getElementById('linkle-state');
  let initialState = {};
  if (stateEl && stateEl.textContent) {
    try {
      initialState = JSON.parse(stateEl.textContent);
    } catch {
      initialState = {};
    }
  }

  if (initialState && (initialState.view || initialState.game)) {
    new LinkleArenaController(stage, initialState);
  }
  hydrateEmoteShares(stage);
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', bootstrapArena, { once: true });
} else {
  bootstrapArena();
}
