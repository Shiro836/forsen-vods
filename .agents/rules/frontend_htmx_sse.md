---
trigger: always_on
description: "HTMX-first templates, zero-JS-by-default patterns, full-site multiplexed SSE, BAJ AI flat visual parity, concise product copy, and DOM/SVG pitfalls"
---

## HTMX-First & Zero-JS-by-Default
- **Reach for Go + HTMX + modern HTML/CSS first — never default to custom JS.** Writing client JS for filters, dropdowns, chips, pagination, or card clicks inevitably creates hundreds of lines of duplicated DOM builders, stale swap-hydration bugs, and client/server state drift — and it is **measurably slower and clunkier** in the browser than native primitives. Replacing a 614-line `filter_bar.js` with 0 custom JS cut ~400 net lines, eliminated hydration/loading bugs, and made filter clicks feel noticeably snappier because native `commandfor` + `popover="auto"` + CSS Anchor Positioning runs directly in the browser without JS `toggle` handlers, forced `getBoundingClientRect()` layout reads, `requestAnimationFrame`/timer delays, `syncUI()` DOM rebuilds, synthetic HTMX events, or pointer-move listeners.
- **Use proven 0-JS HTMX + HTML/CSS patterns instead of custom JS:**
  - **Popovers & cascading menus:** native `popover="auto"` + `commandfor`/`command="toggle-popover"` + CSS Anchor Positioning + CSS `:has(:popover-open)` for open trigger styling + `autofocus` inside popover inputs. Hoist sub-popovers as siblings of the root menu popover so clicking an active chip opens its submenu directly while menu buttons still keep native auto-popover nesting.
  - **Catalog vs. grid swaps:** Wrap filter bar + grid in `#*-catalog`; filter, sort, direction, chip, date, and card-pill clicks swap `#*-catalog` (`outerHTML`, updating chips/bar/grid together and auto-closing popovers). Live search, pagination, and SSE refreshes swap only the inner `#*-grid-partial` so typing never loses focus and SSE never closes open menus.
  - **Live search & clean URLs:** Omit `q` from filter link URLs and attach `hx-include="#<search-id>"` so live search text is carried cleanly; return canonical `HX-Push-Url` from Go on user HTMX requests (skipping SSE refreshes) so empty/default params never appear in the URL. Show instant clear-all visibility via CSS `:has(.lfb-search:not(:placeholder-shown))`.
  - **Small vs. large pickers:** Inline-SSR small picker lists directly (e.g. ~33 VOD games — zero extra request or `"Loading…"` flash); lazy-load large pickers (e.g. 500+ channels) with `hx-trigger="toggle once"` on the `[popover]` element.
  - **Strict CSP & template escaping:** Never use HTMX bracket JS filters (`[expr]` in `hx-trigger`, blocked by `script-src 'self'`). Never wrap values in `urlQuery` inside `href="...?k={{.V}}"` (`html/template` auto-escapes URLs and double-encodes `%`); only use `urlQuery` on non-URL attributes like `hx-get`.
- Do **not** introduce frontend frameworks, bundlers, JSON-to-DOM renderers, or new JS files for filters, popovers, forms, pagination, or navigation.
- Client-side JS (`web/static/js/`) is strictly reserved for stateful/media capabilities HTML/HTMX cannot express:
  - `player.js` / `player_core.js` / `player_*.js` (HLS.js video player, custom scrub bar, hover sprites, Option C zoomed segment focus mode, autoplay, shared watch-page `EventSource` hook)
  - `chat.js` / `chat_core.js` / `chat_render.js` (synchronized chat + 7TV/BTTV/FFZ/Twitch emote replay)
  - `cutter.js` (timeline drag handles & clip range picker)
  - `linkle.js` / `linkle_core.js` / `linkle_fx.js` (stateful BAJ Games arena controller, pure DOM-free board state & view-diff helpers tested via `node --test`, and compositor-only WAAPI/FLIP animations)
  - `app.js` (theme cookie + View Transition toggle, local `<time>` formatting, poster sprite fallback)

## Full-Site SSE Discipline
- Every page and panel whose underlying server state can change **must** update live over `/sse` — never leave static tables or fall back to blind `every Ns` polling.
- Keep `hx-ext="sse" sse-connect="/sse?topic=..."` on a stable outer wrapper that is **never** swapped; put `hx-get` + `hx-trigger="sse:<event> delay:250ms"` + `hx-swap="outerHTML"` on the inner partial.
- Use comma-separated multiplexed topics on multi-panel pages (e.g. `/vod/{id}` uses `topic=archives,links,clips&archive_id=...`, `/admin` uses `topic=jobs,archives,links,clips,live`) so every page holds a true single `EventSource`.
- **Never** swap `<video>`, `#player-container`, `#chat-sidebar`, the Grafana iframe, or open user/admin forms during SSE updates.
- Preserve active search queries, filters, and current page on grid refreshes via `hx-include`.
- Enforce strict auth in `handleSSE`: public viewer topics (`live`, `archives`, `links`, `clips`, `chat`, `metrics`) require no login (verifying any session cookie in memory only, guarded by global/user/IP connection caps); `jobs` and `permissions` strictly require DB-backed `admin` (`401`/`403` otherwise, with live disconnect on admin role revocation). Keep Prometheus `SSEActiveClients` labels strictly low-cardinality (per individual canonical topic).

## UI Branding, UX Discipline & Browser Gotchas
- **Strict BAJ AI / BAJ VODS visual parity:** Fixed `1280px` top header (`32×32` logo + `BAJ VODS`, Sun/Moon toggle, `Login`/`Logout`), left vertical `#tabs` sidebar, flat unified `#0f172a` hairline canvas, `#374151` inputs (`--bg-input` + `--border-input` + `2px` `--accent` focus ring), transparent `2px` `--accent`-border hover/active states (`.btn`, `.btn-1`, `.side-tab`, menu/picker rows, pagination), zero footer, MWG `light-dark()` + `only dark` player, strict CSP (`script-src 'self'`, no inline `<script>`). **Never invent foreign styles** — no drop shadows on popovers/cards, no solid purple filled submit buttons, no grey `--bg-hover`/`--bg-elevated` hover rectangles on menu/picker/chip items, and no purple-tinted filled pill bubbles.
- **Data-backed filters & symmetric pagination:** Query live DB distributions before defining filter buckets, and omit noisy/low-signal filters. Keep pagination symmetric and non-jumping (`1fr auto 1fr` centered grid, equal `Previous`/`Next` widths, constant slot count with equal fixed widths for numbers and `…`, rendered top and bottom with a jump input when ellipsized, and never scrolling to top on page switches).
- **Plain, short UI copy:** Never put implementation details, internal job/table names, or `(Legacy)` labels in user-facing text. Keep labels and notices as short as a chat message; never rely on `title=` tooltips as the only explanation.
- **SVG `hidden` gotcha:** `SVGElement` does not implement `HTMLElement.prototype.hidden`. Always use `el.toggleAttribute('hidden', cond)` on `<svg>` icons (with `[hidden] { display: none !important; }` in CSS), never `el.hidden = ...`.
- **Player autoplay:** Every `/vod/{id}` load autoplays via `tryAutoplay()` (unmuted first, falling back to policy-muted without overwriting `localStorage` mute state) and passes `startPosition` directly into `new Hls(...)` for instant deep-link seek.
