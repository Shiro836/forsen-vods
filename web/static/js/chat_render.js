// Pure-DOM chat message renderer (zero innerHTML) with 7TV/BTTV/FFZ/Twitch emotes,
// safe clickable http(s) URLs, and scroll-anchor trimming.

export function createChatRenderer({
  core,
  getManifest,
  twitchEmoteById,
  listEl,
  viewport,
  currentUserId = '',
}) {
  const ownUserId = core.normalizeUserId(currentUserId);
  const schemeMeta = typeof document !== 'undefined' ? document.querySelector('meta[name="color-scheme"]') : null;
  const darkMediaQuery =
    typeof window !== 'undefined' && typeof window.matchMedia === 'function'
      ? window.matchMedia('(prefers-color-scheme: dark)')
      : null;

  function computeLightTheme() {
    const content = schemeMeta ? schemeMeta.content : 'light dark';
    if (content === 'light') return true;
    if (content === 'dark') return false;
    return Boolean(darkMediaQuery && !darkMediaQuery.matches);
  }

  let cachedLightTheme = computeLightTheme();
  const refreshThemeCache = () => {
    cachedLightTheme = computeLightTheme();
  };
  if (schemeMeta && typeof MutationObserver === 'function') {
    const mo = new MutationObserver(refreshThemeCache);
    mo.observe(schemeMeta, { attributes: true, attributeFilter: ['content'] });
  }
  if (darkMediaQuery && typeof darkMediaQuery.addEventListener === 'function') {
    darkMediaQuery.addEventListener('change', refreshThemeCache);
  }

  function isLightTheme() {
    return cachedLightTheme;
  }

  function createEmoteImg(url, code, provider, width, height, isZeroWidth) {
    const img = document.createElement('img');
    img.className = isZeroWidth ? 'chat-emote emote-zw' : 'chat-emote';
    img.src = url;
    img.alt = code;
    img.dataset.emoteCode = code;
    if (provider) img.dataset.emoteProvider = provider;
    img.loading = 'lazy';
    img.decoding = 'async';
    if (width > 0 && height > 0) {
      img.width = Math.min(112, width);
      img.height = Math.min(56, height);
    }
    return img;
  }

  function appendSafeTextWithLinks(parent, text) {
    const segments = core.splitTextWithLinks(text);
    for (const seg of segments) {
      if (seg.type === 'link') {
        const a = document.createElement('a');
        a.className = 'chat-link';
        a.href = seg.href;
        a.textContent = seg.value;
        a.target = '_blank';
        a.rel = 'noopener noreferrer';
        parent.appendChild(a);
      } else {
        parent.appendChild(document.createTextNode(seg.value));
      }
    }
  }

  function appendWordTokens(parent, textSegment, emotesMap) {
    if (!textSegment) return;
    const tokens = textSegment.split(/(\s+)/);
    let lastNonSpaceNode = parent.lastElementChild;

    for (let i = 0; i < tokens.length; i += 1) {
      const tok = tokens[i];
      if (!tok) continue;
      if (/^\s+$/.test(tok)) {
        const nextTok = tokens[i + 1];
        const nextMeta = nextTok && emotesMap ? emotesMap[nextTok] : null;
        if (
          nextMeta &&
          nextMeta.zero_width &&
          lastNonSpaceNode &&
          lastNonSpaceNode.classList.contains('chat-emote-unit')
        ) {
          continue;
        }
        parent.appendChild(document.createTextNode(tok));
        continue;
      }

      const meta = emotesMap ? emotesMap[tok] : null;
      if (meta && meta.url) {
        if (
          meta.zero_width &&
          lastNonSpaceNode &&
          lastNonSpaceNode.classList.contains('chat-emote-unit')
        ) {
          let stack = lastNonSpaceNode;
          if (!stack.classList.contains('emote-stack')) {
            const wrapper = document.createElement('span');
            wrapper.className = 'emote-stack chat-emote-unit';
            stack.replaceWith(wrapper);
            wrapper.appendChild(stack);
            stack = wrapper;
            lastNonSpaceNode = stack;
          }
          const zwImg = createEmoteImg(meta.url, tok, meta.provider, meta.width, meta.height, true);
          stack.appendChild(zwImg);
        } else {
          const img = createEmoteImg(meta.url, tok, meta.provider, meta.width, meta.height, false);
          img.classList.add('chat-emote-unit');
          parent.appendChild(img);
          lastNonSpaceNode = img;
        }
      } else {
        appendSafeTextWithLinks(parent, tok);
        lastNonSpaceNode = null;
      }
    }
  }

  function renderMessageNode(msg, opts = {}) {
    const manifest = getManifest();
    const row = document.createElement('div');
    let cls = 'chat-msg';
    if (msg.sys) cls += ' is-system';
    if (opts.highlightOwn !== false && ownUserId && core.isOwnMessage(msg, ownUserId)) {
      cls += ' is-own';
    }
    if (opts.extraClass) cls += ` ${opts.extraClass}`;
    row.className = cls;

    if (msg.sys) {
      const sysEl = document.createElement('span');
      sysEl.className = 'chat-msg-sys-banner';
      sysEl.textContent = msg.sys;
      row.appendChild(sysEl);
    }

    const offsetMs = core.messageOffsetMs(msg);
    const tsBtn = document.createElement('button');
    tsBtn.type = 'button';
    tsBtn.className = 'chat-ts';
    tsBtn.textContent = core.formatChatTime(offsetMs);
    tsBtn.setAttribute('aria-label', `Seek to ${core.formatChatTime(offsetMs)}`);
    tsBtn.dataset.seekMs = String(offsetMs);
    row.appendChild(tsBtn);

    const badgesMap = manifest?.badges || {};
    if (Array.isArray(msg.b) && msg.b.length > 0) {
      const badgesSpan = document.createElement('span');
      badgesSpan.className = 'chat-badges';
      for (const bKey of msg.b) {
        const bUrl = badgesMap[bKey];
        if (!bUrl) continue;
        const img = document.createElement('img');
        img.className = 'chat-badge';
        img.src = bUrl;
        img.alt = bKey.split('/')[0] || 'badge';
        img.title = bKey;
        img.width = 18;
        img.height = 18;
        img.loading = 'lazy';
        img.decoding = 'async';
        badgesSpan.appendChild(img);
      }
      if (badgesSpan.childNodes.length > 0) {
        row.appendChild(badgesSpan);
      }
    }

    const light = isLightTheme();
    const userColor = core.safeUserColor(msg.c, msg.u, light);
    const userSpan = document.createElement('span');
    userSpan.className = 'chat-user';
    userSpan.style.color = userColor;
    userSpan.textContent = msg.u || 'anonymous';
    row.appendChild(userSpan);

    const isAction = msg.type === 'action';
    const sep = document.createElement('span');
    sep.className = 'chat-sep';
    sep.textContent = isAction ? ' ' : ':';
    row.appendChild(sep);

    const textSpan = document.createElement('span');
    textSpan.className = isAction ? 'chat-text is-action' : 'chat-text';
    if (isAction) {
      textSpan.style.color = userColor;
    }

    const rawText = typeof msg.m === 'string' ? msg.m : '';
    const emotesMap = manifest?.emotes || {};
    const te = Array.isArray(msg.te) && msg.te.length > 0 ? msg.te : null;

    if (!te) {
      appendWordTokens(textSpan, rawText, emotesMap);
    } else {
      const chars = Array.from(rawText);
      const sorted = te
        .filter((r) => Array.isArray(r) && r.length === 3 && r[0] >= 0 && r[1] >= r[0] && r[1] < chars.length)
        .sort((a, b) => a[0] - b[0]);

      let cursor = 0;
      for (const [start, end, emoteId] of sorted) {
        if (start < cursor) continue;
        if (start > cursor) {
          appendWordTokens(textSpan, chars.slice(cursor, start).join(''), emotesMap);
        }
        const code = chars.slice(start, end + 1).join('');
        const mirrored = emotesMap[code] || twitchEmoteById.get(String(emoteId));
        if (mirrored && mirrored.url) {
          const img = createEmoteImg(
            mirrored.url,
            code,
            mirrored.provider || 'twitch',
            mirrored.width,
            mirrored.height,
            false,
          );
          img.classList.add('chat-emote-unit');
          textSpan.appendChild(img);
        } else {
          textSpan.appendChild(document.createTextNode(code));
        }
        cursor = end + 1;
      }
      if (cursor < chars.length) {
        appendWordTokens(textSpan, chars.slice(cursor).join(''), emotesMap);
      }
    }

    row.appendChild(textSpan);
    return row;
  }

  function trimToNormalCapAndPin() {
    while (listEl.childElementCount > core.MAX_DOM_NODES) {
      listEl.removeChild(listEl.firstElementChild);
    }
    viewport.scrollTop = viewport.scrollHeight;
  }

  function appendMessages(messages, isUserScrolledUp) {
    if (!Array.isArray(messages) || messages.length === 0) return;

    const cap = isUserScrolledUp ? core.MAX_DOM_NODES_SCROLLED_UP : core.MAX_DOM_NODES;
    const start = Math.max(0, messages.length - cap);
    const frag = document.createDocumentFragment();
    for (let i = start; i < messages.length; i += 1) {
      frag.appendChild(renderMessageNode(messages[i]));
    }
    listEl.appendChild(frag);

    const plan = core.computeScrollTrimPlan({
      isUserScrolledUp,
      currentNodeCount: listEl.childElementCount,
    });

    if (plan.trimCount > 0) {
      if (isUserScrolledUp) {
        const heightBeforeTrim = viewport.scrollHeight;
        const scrollTopBeforeTrim = viewport.scrollTop;
        for (let i = 0; i < plan.trimCount && listEl.firstElementChild; i += 1) {
          listEl.removeChild(listEl.firstElementChild);
        }
        const heightAfterTrim = viewport.scrollHeight;
        viewport.scrollTop = core.computeAdjustedScrollTop({
          scrollTop: scrollTopBeforeTrim,
          heightBeforeTrim,
          heightAfterTrim,
        });
      } else {
        for (let i = 0; i < plan.trimCount && listEl.firstElementChild; i += 1) {
          listEl.removeChild(listEl.firstElementChild);
        }
      }
    }

    if (plan.pinToBottom) {
      viewport.scrollTop = viewport.scrollHeight;
    }
  }

  return {
    appendMessages,
    renderMessageNode,
    trimToNormalCapAndPin,
  };
}
