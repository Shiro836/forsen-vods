# BAJ VODS — Lessons, Preferences & Scars (Local / Gitignored)

Living playbook of mistakes we made, concrete user preferences, rejected ideas, and non-obvious technical traps.
**Rules for this file:**
- **Never log deploys, commit hashes, test runs, or feature changelogs** — `git log` already has those.
- **Edit and prune in place** when a preference evolves or a scar is fixed; do not turn this into an append-only diary.
- **Do not duplicate** baseline rules already in `CLAUDE.md` / `.agents/rules/`. Keep only concrete lessons, tastes, and traps.

---

## 1. User Preferences & Product Taste

### Workflow & Collaboration
- **Diagnose first when asked:** If the user says "find out why, don't fix yet", deliver concrete root-cause proof (exact frames, DB rows, network traces) and wait before editing code.
- **Show visual mockups for major UI directions:** Before implementing new layouts or cross-site chrome (e.g. Home redesign, `BAJ AI ↗` header link), render mockup options over real live screenshots with short pros/cons so the user picks first.
- **Use subagents when delegating parallel work:** Prefer Flash subagents for research/extraction and fresh Neon subagents for heavy design/reviews (never reuse a review subagent).
- **Verify in a real browser & on live `serv2`:** Go/Node unit tests do not prove HTMX navigation, CSS cascade, `bfcache`, or GPU load. Verify UI in Chrome DevTools and verify encoder/clip GPU load with live `nvidia-smi dmon` on `serv2`.
- **Match sibling `forsen.fun` (`../forsen_ai_api`) holistically:** When referencing `../forsen_ai_api` for parity or speed, audit its full rendering/caching/nav stack upfront (Brotli static server, HTMX tab swaps, Speculation Rules, SSR theme cookie, ETags, header/sidebar shell) instead of porting one piece at a time.
- **No artificial feature caps:** Keep `CUT_MAX_DURATION_*=0` (unlimited clips) and solve large exports with streaming + `QuotaGuard` rather than inventing arbitrary duration limits.
- **Automatic coverage across every ingest path:** New features (e.g. `uid` chat indexes, posters, avatars, links) must run automatically on live broadcasts, mid-stream restarts, gap stitches, and backfills — never require manual CLI follow-ups for new streams.
- **Live stream safety:** Never restart `forsen-vods.service` during active transcode/clip jobs. For non-urgent fixes during a live broadcast, build `bin/forsen-vods` on `serv2` without restarting (and patch live DB rows transactionally if needed) rather than interrupting the stream.
- **Public repo hygiene:** Keep `README.md` concise and appliance-focused (no generic self-hosted OSS fluff). Scrub secrets, proxy IPs, and internal hostnames/hardware layouts from tracked docs; harmless personal handles (`shirogopher`) or `serv2` references in local notes are fine.

### Visual & UX Taste
- **Flat BAJ VODS / BAJ AI parity:** Hairline `#0f172a` canvas, `--bg-input` inputs, transparent `2px var(--accent)` hover borders on controls/buttons/menus, zero drop shadows, zero grey `--bg-hover`/`--bg-elevated` hover rectangles, zero solid purple filled buttons or tinted pill bubbles.
- **Restrained accents on the watch page:** Avoid loud purple outlines or thick neon drawer dividers; prefer quiet `1px` hairlines and a subtle `3px` left accent bar for active link/chapter items.
- **Monochrome inline stroke SVGs only:** Never render raw Unicode arrows/glyphs (`◀`, `▶`, `↗`, `✎`, `‹`, `›`, `×`, `←/→`) as UI icons — OS/emoji font fallback looks broken.
- **Clean, noise-free cards:** Strip redundant metadata badges (codec, resolution, file size, % saved, redundant `Watch` CTAs on already-clickable compact Home cards, view counts or per-card dates on Home link cards).
- **Home (`/`) leads with Links & Games, not VODs:** Almost every Forsen stream has a generic title (`Games and shit!`) and similar thumbnails. Lead `/` with Latest Stream Links (stream date in header, overflow links straight to `/links` with no filter) + Recent Games (excluding `Just Chatting`, linking to `/vods?game=...`) + compact Recent Streams.
- **Game-filtered VOD cards deep-link to the game chapter:** `/vods?game=<name>` resolves each VOD card server-side to `/vod/{id}?t=<offsetSec>` (omitting `?t=0`) with a `Starts at <clock>` label.
- **Watch page layout & controls:**
  - One unified full-bleed 2-column workspace (compact `56px` sticky header, video + full-height resizable Chat Replay, docked Clip Studio directly below video) — **no boxed container, no Theater Mode**.
  - `Space` toggles play/pause globally on the watch page (everywhere except text inputs, selects, open dialogs, and form controls), and clicking/Space must never leave focus rings on `#player-container`.
  - Seekbar uses a high-contrast purple watched fill with subtle `2px` dark chapter boundary ticks (never translucent rainbow chapter fills).
  - Pressing Play / `Space` / `K` after a zoomed link segment stops at `zoomEndSec` advances cleanly to the next link (or exits to Full VOD on the last link).
  - Multi-column link cards with actions clustered next to metadata (avoid wide single-column rows that force cross-screen mouse travel).
  - Support `,` / `.` frame-by-frame stepping, Stats for Nerds (`I`), and custom dark glass speed menu.
- **Filters & Pagination:**
  - Always query live PostgreSQL distributions/percentiles before inventing filter buckets or adding filters; drop uniform/low-signal filters.
  - Inline-SSR small pickers (e.g. ~33 games); lazy-load large pickers (500+ channels) with `toggle once` and never cap pickers below the full dataset.
  - Clicking a card's channel name or game pill applies that filter immediately.
  - Pagination appears top and bottom, strictly centered (`1fr auto 1fr`), fixed 9-slot width so `Previous`/`Next` never jump horizontally, jump-to-page input when ellipsized, and **never scrolls to top** on page switches.
- **Grafana `/metrics` aesthetics:** Clean `6×2` overview grid (`w=4, h=3`) with short non-clipping titles, neutral white stat values (never neon-green zeros), explicit hour units (not `1.7 weeks`), `or vector(0)` zero baselines (no `No data` gaps), and collapsed drill-down rows. No duplicate telemetry strips in app HTML and no Metrics link on login pages.

---

## 2. AI Mistakes We Made (Do Not Repeat)

- **Benchmarking by textbook theory instead of `serv2` hardware:** Originally chose 10-bit AV1 (`p010le`) from `libsvtav1` lore and assumed `scale_cuda` / `p6` / `multipass` behavior without measuring on `serv2`'s actual RTX 4090 + RTX 4060 Ti. Local RTX 50-series numbers do not predict `serv2` NVENC saturation.
- **Bundling slow CPU baselines into "quick" benchmarks:** Never bundle slow single-worker CPU `libsvtav1` encodes behind a promised 60-second GPU benchmark.
- **Reaching for custom JS before exhausting HTMX + native HTML/CSS:** Wrote 614 lines of `filter_bar.js` and 305 lines of `sse.js` that were measurably slower and buggier than 0-JS `popover="auto"` + `commandfor` + CSS Anchor Positioning + `:has()`. Always query `modern-web-guidance` first before touching HTML/CSS/client JS.
- **Copying reference screenshots literally:** Treated a UX reference screenshot as a pixel/JS spec (hover-flyout JS, drop shadows, grey hovers, filled purple buttons) instead of adapting the interaction into BAJ VODS's flat HTMX design language.
- **Boolean anarchy & bypassing state machines:** Built player control autohide with 5 overlapping booleans and called `video.play()` directly from `player_controls.js` (bypassing `player_core.js` segment-end handling). Model stateful player/chat logic as explicit FSMs with single transition functions.
- **Browser-only JS bugs slipping past Node tests:** `chat.js` called non-existent `refreshManifest()` in `pageshow` (`bfcache`) while all `chat_core.js` Node tests passed. Audit symbol references and test browser glue directly.
- **Partial regression verification:** Ran `TestGoldenLinks` on only the newly added VOD instead of all 8 golden fixtures, and ran standalone `./bin/forsen-vods transcode` instead of enqueueing a real DAG job (leaving `/admin` empty).
- **Skipping backfill & cache purge on deploy:** Shipped `poster.webp` and `uid`-stamped chat chunks without backfilling existing archives or purging warm Nginx tmpfs cache.
- **Abusing `StatusFailed` for in-progress imports:** Inserted pending backfills/remote transcodes as `StatusFailed` to dodge `idx_archives_single_active_recording`, rendering red `Failed` badges in the UI. Add proper status/index semantics instead.
- **Dropping rules & letting docs/Nginx drift:** Silently left out `squirrel` in new queries, swallowed DB errors with `_ =`, hid real errors at `Debug`, added Java-style `SetXxx()` mutators instead of `Deps` structs, forgot to commit live `serv2` Nginx edits back into `deploy/nginx-vods.forsen.fun.conf`, and left stale CLI/filename references in docs.
- **False-positive Vast.ai host bans:** Counted local ISP SSH drops (`exit 255`), empty Vast API create JSON, Docker CUDA misconfig, and `serv2` HTTP `503` upload caps as host strikes in `vast_bad_hosts.json`. Only ban on verified host/hardware failures.
- **Triggering `pam_faillock` on `serv2`:** Piped heredocs into `sudo -S` (3 failed attempts -> 10m lockout), then guessed `faillock --reset` needed root.

---

## 3. Rejected Approaches (Do Not Re-Propose)

- **10-bit AV1 (`p010le` / `yuv420p10le`) or dual 8/10-bit branching:** Within `0.03–0.05` VMAF of 8-bit `nv12` at CQ 40 on real Twitch 1080p60 while adding 20–40% software `dav1d` decode CPU and `P010` SDR compositor/FFmpeg bugs. Strictly 8-bit `yuv420p`.
- **Long-term H.264 retention for old iOS / M1-M2 Safari:** AV1 storage savings win; show a clear decode notice (`Apple M3+`, never generic `Apple Silicon`).
- **Opus in CMAF fMP4, single progressive `.mp4`, or mixed H.264+AV1 `#EXT-X-DISCONTINUITY` playlists:** Opus breaks Firefox MSE for <1% savings; huge `moov` atoms ruin seeking/DVR; codec hot-swaps break MSE `SourceBuffer`.
- **Neural video codecs (Maxine / LivePortrait / DCVC / Cool-Chic):** Zero native browser decode, smears HUD/Chrome text, webcam is only 2.41% of pixels.
- **Tesseract OCR, audio fingerprinting, StreamElements API, or YouTube-API-only tagging for links:** Tesseract mangles 10–14px URLs; Chromaprint fails under streamer voiceover; StreamElements queue is disabled; YT tags are mostly generic `Entertainment`.
- **Pre-upscaling Vision strips, single-string `youtube_id`, GBNF `{11}` string regex, or pre-resolution fuzzy ID merging:** Upscaling adds ringing halos (`llama-server` scales internally); single-string IDs suffer BPE char drops/spaces; `{11}` regex forces padding; pre-resolution merging lets early misreads overwrite valid reads.
- **Immediate live link publishing on video open:** Forsen hides/reopens videos; always emit on switch, >5m hide, category exit, or stream end.
- **Theater Mode (`T`), fullscreen docked chat, boxed `1400px` watch layout, or global `/clips` nav tab:** No left channel sidebar to hide, so one unified full-bleed watch layout is strictly better; fullscreen chat (if ever added) should be floating; clips live on `/vod/{id}`.
- **Mandatory login wall for viewing:** Any Twitch account passed it while breaking Discord/Reddit OpenGraph unfurls and shared `?t=/?link=` URLs. Public viewing, login-to-clip.
- **Custom JS filter bars, 2-row `<select>`/`<datalist>` bars, native `<select>` speed pickers, radio-input `<button>` mobile tabs, or server-roundtrip theme toggles:** Native `popover`/`commandfor`/`:has()` beats custom JS; `<input type="radio">` breaks `tablist`/`aria-selected` a11y on mobile tabs; server theme POST breaks `startViewTransition()`.
- **Chunk-scanning or PostgreSQL rows for `My Chat`, or matching chat by username:** Too slow / bloats DB, and Twitch usernames change. Always use packed per-archive MinIO `users.dat` + `users.idx.gz` keyed strictly by immutable Twitch `user-id` (`uid`).
- **Google Colab, GCP L4, or Vast.ai Docker containers for burst AV1 backfill:** Colab lacks fast AV1 NVENC / violates ToS; GCP egress (`$0.08–0.12/GB`) kills bundle uploads; Vast Docker containers fail multi-GPU NVENC (`OpenEncodeSessionEx` error 2). Use Vast.ai KVM VMs.
- **Any legacy table/env-var/shim retention:** Never keep `transcode_jobs`, `clip_jobs`, `ADMIN_TWITCH_LOGINS`, `(Legacy)` UI sections, or compatibility shims after migrating.

---

## 4. Media, FFmpeg, Twitch & Vast.ai Scars

- **Twitch v3 `PlaybackAccessToken` booleans lie:** `turbo` and `hide_ads` are `false` even for active Turbo accounts (`user_id > 0`). Verify `currentUser.hasTurbo == true` + `user_id > 0 && !authorization.forbidden` + live playlist `twitch-stitched-ad` checks.
- **Twitch VOD 30s anti-bot slate:** Sending synthetic `X-Device-Id` on `GetVODPlaybackToken` triggers a 30s (3-segment) slate from Usher. Keep `X-Device-Id` on live only and enforce the `<80%` duration guard.
- **Twitch live geo-cap & GQL VOD chat:** Direct RU egress on `serv2` caps live Usher to 720p60 (route Twitch only via `TWITCH_PROXY_URL`, local `xray` Helsinki SOCKS5); GQL `VideoCommentsByOffsetOrCursor` hits Kasada integrity errors (use JustLog `logs.ivr.fi`).
- **FFmpeg 9 + CUDA `av1_nvenc`/`h264_nvenc` traps:**
  - `av1_nvenc` silently ignores `-color_primaries`/`-color_trc`, omitting the MP4 `colr` box -> always pass `-bsf:v av1_metadata=...` + `-movflags +faststart+write_colr`.
  - Twitch untagged outro slates cause FFmpeg 9 `auto_scale_0` `-38` crashes after `scale_cuda=format=nv12` -> chain metadata-only `setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv` immediately after `scale_cuda=format=nv12` (note: `scale_cuda=format=nv12` defaults to `passthrough=true`, zero SM cost on 8-bit NVDEC while guarding against 10-bit input).
  - `libvmaf` against untagged H.264 refs silently drops ~40 VMAF points (BT.601→BT.709 mismatch) unless both inputs are color-normalized to `bt709`/`tv`/`yuv420p`.
  - FFmpeg 9 HLS demuxer rejects extensionless loopback URLs (`not in allowed_segment_extensions`) -> always serve `/init.mp4`, `/seg/<n>.m4s`, `/seg/<n>.ts`.
  - Single-frame JPEG writes require `-update 1`.
  - Mode A `copy` cuts: omit `-avoid_negative_ts make_zero` (destroys MP4 `elst` pre-roll), use `-use_editlist 1 -movflags +faststart`, and snap starts cleanly to segment keyframes (`relStartSec=0`) so up to 4s of leading video isn't dropped.
- **MPEG-TS audio-first PIDs & trailing audio-only segment:** Raw Twitch `.ts` streams are audio-first (`0x100=aac, 0x101=h264, 0x102=timed_id3`). `TrimMPEGTSStreamCopy` must pass `-map 0 -dn`. At live stream end, OBS can emit a final `.ts` with valid H.264+AAC PAT/PMT and 0 video packets -> mark `NoVideo: true` in `mpegts_runs.go` and skip cleanly.
- **Vision LLM link extraction traps:**
  - Use 1-char-per-element `youtube_id_chars` (`maxItems: 11`) so BPE never drops/spaces chars, and stack up to 8 raw-1x strips in one contact-sheet PNG (beating `--image-min-tokens 1024` per-call overhead ~5.3x).
  - Chrome losing window focus (blue→grey tab bar) flips OCR `l/I/1` ↔ `J` on 30s periodic re-checks -> include `l/I/1` in `J` secondary alternatives and merge adjacent resolved/unresolved links post-resolution via Levenshtein `<= 2` (verified ID always wins).
  - Unavailable-video full-frame fallback must require `is_youtube_page == true` and sample short segments within `[startMS, EndMS - 2000ms]` (since `EndMS` adds `+2000ms` past `lastVisibleMS`).
  - `TestGoldenLinks` lazy disk cache hashes core `.go` files + exact inputs, caches negative `NotYouTubePage` results, never caches errors, and drops 8-VOD runtime from ~12m to `1.36s`.
- **Vast.ai burst backfill traps:** Use KVM VM template (`cuda-12.9.1-auto`) + BtbN `ffmpeg-n8.1` (master demands driver 610+ / NVENC API 13.1), SCP scripts and detach via `systemd-run --no-block` + `-nostdin </dev/null`, pass `-y` to `vastai destroy instance`, prefer `--eu-only` (`1.5–4m` uploads vs `11–38m` transatlantic), and give `serv2` HTTP `503`/`429` upload contention its own `Retry-After` retry budget (~40 attempts).

---

## 5. Web, HTMX, Browser & Ops Scars

- **Live HLS startup cache-poisoning & ES sub-modules:** During the ~1.5s restart window before `live_hls` attaches, `LiveState` is `"idle"`. `isMutableMediaKey` must fall back to DB `archive.Status == recording`, offline `h264/playlist.m3u8` must stay `no-cache`, and `static_assets.go` must transitively rewrite `./*.js` imports with `?v=<hash>` (with `no-cache` on unversioned `/static/*`).
- **HTMX gotchas:**
  - Handlers checking `HX-Request` unconditionally break sidebar `hx-select="#main-content"` swaps -> branch on `HX-Target` and send `Vary: HX-Request, HX-Target`.
  - `hx-include` on an SSE grid wrapper leaks `?page=N` into child pagination links -> add `hx-disinherit="hx-include"`.
  - Never wrap values in `urlQuery` inside `href="..."` (`html/template` double-encodes `%`); use `urlQuery` only on non-URL attributes like `hx-get`.
  - Hoist chip-triggered sub-popovers as siblings of the root menu popover (nested sub-popovers stay invisible when the root menu is closed).
  - Vendored `htmx-ext-sse.js` only emits `htmx:sseMessage` for events bound to `sse-swap`/`hx-trigger`; dynamic watch-page streams (`chat.js`, `player_segments.js`) attach to `evt.detail.source` from `htmx:sseOpen` via `player_sse.js`.
  - Fast copy clips can finish before the HTMX status swap -> emit one-shot `hx-trigger="sse:clip.status_changed, load delay:400ms"` on `POST /clips` only.
- **CSS & Browser traps:**
  - `@layer components` overrides `@layer layout` regardless of specificity; keep component overrides inside `@layer components`.
  - `@layer reset` `svg { display: block }` beats the HTML `hidden` attribute unless global `[hidden] { display: none !important; }` exists, and `<svg>` requires `el.toggleAttribute('hidden', cond)` (not `el.hidden =`).
  - Gate `inset: auto; margin: 0` inside `@supports (position-area: block-end)` and keep a `'focusGroup' in HTMLElement.prototype` fallback for Firefox/Safari.
  - Prevent 16:9 pillarboxing with `grid-template-columns: minmax(0, calc(var(--player-max-h) * 16 / 9)) minmax(20rem, 1fr)`; prevent watch-page reload micro-scroll by disabling `content-fade-in` on `body.page-vod`, locking `.site-header` to `3.5rem`, and setting `overflow-anchor: none` on `body.page-vod` and `.chat-viewport`.
  - `bfcache` Back→Forward leaves `<video>` black unless `pagehide` snapshots state on `evt.persisted` and `pageshow` reattaches HLS + `fetchManifest(true)`.
  - Shrinking `.chat-sidebar` fires a `scroll` event that falsely pauses auto-scroll; guard with `ResizeObserver` (`clientHeight` shrink check).
  - Blur `#scrub-container` and `volumeSlider` on `window` `pointerup`/`pointercancel`, and ignore zero-delta synthetic Chromium `pointermove` + `pointerType === 'touch'` so controls autohide cleanly.
  - Defer-loaded `poster.webp` error fallbacks miss eager 404s -> sweep `img.complete && img.naturalWidth === 0` on init and `htmx:afterSwap`.
- **Chat lifecycle & caches:** Write `users.dat` before `users.idx.gz`; resume `manifest.json`/active chunk/emotes on live restart (guarding synthetic empty chunks with `Exists`); shift chapters/viewers/chat across both prefix AND middle stitch gaps (`OffsetShifts`), bump `archives.updated_at` to invalidate the `users.idx.gz` LRU, and purge Nginx tmpfs chat cache after backfilling existing chunks.
- **HTTP / Nginx / Security / Prometheus traps:**
  - `Referrer-Policy: no-referrer` sends `Origin: null` on same-origin POST forms -> use `strict-origin-when-cross-origin` and allow `Origin: null` only with `Sec-Fetch-Site: same-origin|none`.
  - Nginx converts strong ETags to weak `W/"..."` under gzip -> normalize `W/` in `If-None-Match`. Set `gzip off;` on `/static/` (Go pre-compresses Brotli), include `text/javascript` in `gzip_types`, route `/clips/{id}/download` through `/_minio_nocache/`, and commit live Nginx edits back to `deploy/nginx-vods.forsen.fun.conf`.
  - Detach post-upload background triggers (like `TriggerExtractLinksBatch`) from `r.Context()`, fail closed on SSE admin revocation errors, use per-archive locks for remote AV1 uploads, and verify loopback before trusting `X-Real-IP`.
  - Exclude multi-GB streaming routes (`/vod/{id}/download`, `/av1-bundle`) from `baj_vods_http_request_duration_seconds` so p95/p99 stays accurate.
- **Host & tooling traps:**
  - `/opt/gpu-guard/gpu_guard.py` must watch both `smUtil > 0 || encUtil > 0`; restarting `gpu-guard.service` hits systemd's 90s stop timeout because its exit handler freezes `pearl-miner-*`.
  - On `serv2`, `faillock --user forsen --reset` works without root.
  - `jobs` table has no `finished_at` column (check migrations before querying).
  - `internal/cutter` loopback HTTP tests return HTTP 400 inside the command sandbox -> re-run those tests with `BypassSandbox: true`.
  - `chrome-devtools-mcp`: `new_page` mutex deadlocks if cancelled mid-flight; browser screenshot/file paths must live inside the workspace root (not `~/.gemini/.../scratch/`).
