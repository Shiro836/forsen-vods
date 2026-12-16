---
trigger: always_on
description: "HTMX-first templates, full-site multiplexed SSE, BAJ AI visual parity, concise product copy, and DOM/SVG pitfalls"
---

## HTMX-First & Minimal JS
- Build all pages and lists as server-rendered Go HTML templates (`web/templates/`) driven by HTMX attributes (`hx-get`, `hx-post`, `hx-include`, `hx-swap`, `hx-push-url`).
- Do **not** introduce frontend frameworks, bundlers, or JSON-to-DOM list renderers.
- Client-side JS (`web/static/js/`) is strictly reserved for focused ES modules:
  - `player.js` / `player_core.js` / `player_*.js` (HLS.js video player, custom scrub bar, hover sprites, Option C zoomed segment focus mode, autoplay)
  - `chat.js` / `chat_core.js` / `chat_render.js` (synchronized chat + 7TV/BTTV/FFZ/Twitch emote replay)
  - `cutter.js` (timeline drag handles & clip range picker)
  - `sse.js` (high-frequency `<progress>` updates without DOM thrash + `content-visibility` pause)
  - `theme.js` / `theme_init.js` (light/dark `color-scheme` persistence & early theme init)
  - `time_local.js` (client-local timestamp formatting)

## Full-Site SSE Discipline
- Every page and panel whose underlying server state can change **must** update live over `/sse` — never leave static tables or fall back to blind `every Ns` polling.
- Keep `hx-ext="sse" sse-connect="/sse?topic=..."` on a stable outer wrapper that is **never** swapped; put `hx-get` + `hx-trigger="sse:<event> delay:250ms"` + `hx-swap="outerHTML"` on the inner partial.
- Use comma-separated multiplexed topics on multi-panel pages (e.g. `/vod/{id}` uses `topic=archives,links,clips&archive_id=...`, `/admin` uses `topic=jobs,archives,links,clips,live`) so every page holds a true single `EventSource`.
- **Never** swap `<video>`, `#player-container`, `#chat-sidebar`, the Grafana iframe, or open user/admin forms during SSE updates.
- Preserve active search queries, filters, and current page on grid refreshes via `hx-include`.
- Enforce strict auth in `handleSSE`: public viewer topics (`live`, `archives`, `links`, `clips`, `chat`, `metrics`) require no login (verifying any session cookie in memory only, guarded by global/user/IP connection caps); `jobs` and `permissions` strictly require DB-backed `admin` (`401`/`403` otherwise, with live disconnect on admin role revocation). Keep Prometheus `SSEActiveClients` labels strictly low-cardinality (per individual canonical topic).

## UI Branding, Copy & Browser Gotchas
- **Visual parity:** Match **BAJ AI** (`forsen.fun`) — fixed `1280px` top header (`32×32` logo + `BAJ VODS`, Sun/Moon toggle, `Login`/`Logout`), left vertical `#tabs` sidebar, flat unified `#0f172a` hairline canvas, `#374151` inputs, `2px` hover-purple buttons, zero footer, MWG `light-dark()` + `only dark` player, strict CSP (`script-src 'self'`, no inline `<script>`).
- **Plain, short UI copy:** Never put implementation details, internal job/table names, or `(Legacy)` labels in user-facing text. Keep labels and notices as short as a chat message; never rely on `title=` tooltips as the only explanation.
- **SVG `hidden` gotcha:** `SVGElement` does not implement `HTMLElement.prototype.hidden`. Always use `el.toggleAttribute('hidden', cond)` on `<svg>` icons (with `[hidden] { display: none !important; }` in CSS), never `el.hidden = ...`.
- **Player autoplay:** Every `/vod/{id}` load autoplays via `tryAutoplay()` (unmuted first, falling back to policy-muted without overwriting `localStorage` mute state) and passes `startPosition` directly into `new Hls(...)` for instant deep-link seek.
