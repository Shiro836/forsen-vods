# BAJ VODS (`forsen-vods`) — State, Decisions & Plans

Last updated: 2026-12-16

---

## Current Production State (`serv2` — `https://vods.forsen.fun`)
- **Deployed commit:** `39d7a3d` (`~/repos/forsen-vods`, systemd `forsen-vods.service`, HTTP `127.0.0.1:8180`, Prometheus metrics `:8188`).
- **Storage & DB:** PostgreSQL 17 (`127.0.0.1:5440`, container `forsen-vods-postgres`, migrations `001`–`005` applied), MinIO cluster (`127.0.0.1:9000`, bucket `forsen-vods`), scratch tmpfs `/tmp/forsen-vods` (80 GiB, 15 GiB floor).
- **Observability:** `forsen_ai_api-prometheus-1` (`:9091`) scrapes `host.docker.internal:8188/metrics` (`job=baj_vods`, `UP`). `forsen_ai_api-grafana-1` (`:2999`) serves dashboard `baj-vods` publicly at `https://forsen.fun/grafana/public-dashboards/1d37c2a682074c7db0dfe1b23374c3a4`, embedded directly on `/metrics` (clean Grafana-only page).
- **Archives:** 7 VODs archived & promoted to 1080p60 AV1 (32–60% size reduction vs H.264 source); `a7050bcb-f86a-4c59-bd02-3eb624267264` (2026-12-15 live stream, stitched + links extracted) is currently finishing AV1 transcode at 98–100% NVENC utilization across both GPUs (~16–19x realtime).

---

## Architecture & Product Decisions Log

### 1. Core Stack & No-Fallback Philosophy
- **Backend:** Pure Go (`github.com/Shiro836/forsen-vods`, public MIT-licensed repo with `LICENSE` and `README.md`), PostgreSQL 17 (also serves as the job queue — no Redis/Celery), MinIO S3, FFmpeg + `av1_nvenc`, OpenAI-compatible Vision LLM (`llama-server`).
- **No legacy / no parallel fallback paths:** Removed the old `transcode_jobs` table (`004_drop_legacy_transcode_jobs.sql`), legacy polling worker loop, legacy `spawnVODReconciler`, legacy `TriggerBackfill`, `(Legacy)` UI table, and env-var admin role lists (`ADMIN_TWITCH_LOGINS`). All workflows run exclusively through the unified DAG job queue, and all roles live strictly in PostgreSQL (`users` + `permissions`).
- **Unified PostgreSQL DAG job system (`002_jobs_dag.sql`, `internal/jobs/`, `internal/events/`):** Modeled on `serv2:~/repos/llm_translator` (`job_batches`, `jobs`, `job_dependencies`, `BatchBuilder` with Kahn cycle validation, `FOR UPDATE SKIP LOCKED`, transactional dependent promotion, exponential transient backoff vs `PermanentError`, instant cancellation + DB poller, graceful shutdown `Unclaim`, and resource lanes: `io_ingest` cap=2, `cpu_sprites` cap=1, `gpu_transcode` cap=1).

### 2. Live Capture, 1080p60 Guarantee & Lossless Gap Stitching
- **Prefer live capture over VOD backfill** so streams are archived unmuted.
- **1080p60 geo-lock fix:** Twitch caps RU IPs at 720p60 on live streams. Configured `TWITCH_PROXY_URL=socks5://127.0.0.1:1080` (`xray` -> Helsinki FI exit) exclusively for Twitch API/GQL/Usher/HLS requests while keeping MinIO and Postgres strictly local.
- **VOD 30s anti-bot slate fix (`09ede26`):** Omit synthetic `X-Device-Id` on `GetVODPlaybackToken` and enforce a `<80%` duration guard in `backfill.go`.
- **Chat replay & real-time live chat SSE:** Live Twitch IRC capture during broadcasts streams directly to viewers over `/sse?topic=chat` with a smooth sub-segment offset clock, alongside chunked MinIO persistence and JustLog (`https://logs.ivr.fi`) raw IRCv3 import for VOD backfills and stitched gaps, with 7TV/BTTV/FFZ/Twitch emotes mirrored to MinIO.
- **Lossless VOD gap stitcher (`internal/ingest/stitch.go`, `internal/chat/merge.go`):** Detects prefix/middle/tail gaps `>= 15s` from live `PDT` timestamps, splices missing 1080p60 Twitch VOD segments as `stitch_XXXXXX.ts` (never overwriting unmuted live segments), shifts chapter/viewer offsets, and merges JustLog chat with boundary dedup.
- **MPEG-TS PID/PSI & PTS continuity fixes (`39d7a3d` + fundamental pipeline pass):** Raw Twitch `.ts` segments are audio-first (`0x100=aac, 0x101=h264`) and stitched/reconnected broadcasts can introduce PID layout changes or PTS discontinuities. `TrimMPEGTSStreamCopy` passes `-map 0 -dn` to preserve exact source stream order & PIDs; `internal/transcode/mpegts_sig.go` performs full multi-packet PSI PAT/PMT reassembly and PES PTS monotonicity inspection in pure Go, splitting chunks into uniform monotonic runs for lossless concat across transcode, stitching, and WebP sprite generation.

### 3. Compression, Zero-Copy CUDA NVENC & `gpu-guard`
- **Archival codec:** 10-bit 1080p60 AV1 CMAF fMP4 (`init.mp4` + `seg_XXXXXX.m4s` + `playlist.m3u8`), AAC-LC audio copied untouched, mandatory `ffprobe` 1080p/codec/duration gate + MinIO `HEAD` check before atomic DB promotion, raw H.264 deleted after 24h retention.
- **Zero-copy CUDA NVENC pipeline (`39d7a3d`, measured on `serv2` 2026-12-16):**
  - Replaced `-hwaccel cuda` + CPU `-pix_fmt p010le` (`p6` + `multipass qres`) with `-hwaccel cuda -hwaccel_output_format cuda -vf scale_cuda=format=p010le`, `NVENC_PRESET=p5`, `NVENC_MULTIPASS=disabled`, `NVENC_SLOTS=0,0,0,0,1,1`, `NVENC_CQ_*=40`, `-spatial-aq 1 -temporal-aq 1 -rc-lookahead 32 -b_ref_mode middle -g 240 -forced-idr 1`.
  - **Measured improvement (6 concurrent workers, 1080p60 WoW gameplay):**
    - Old (`p6 qres`, CPU `p010le`): `5.4x` realtime (`~60 min / 6h VOD`), RTX 4090 `31% enc / 62% sm`, VMAF `93.180`, `12,800 KB / 30s`.
    - New (`p5 disabled`, zero-copy CUDA `p010le`): **`16.0x` realtime (`~20–22 min / 6h VOD`, 3× faster)**, RTX 4090 **`98–100% enc / 93–100% dec`**, RTX 4060 Ti **`100% enc / 48–53% dec`**, VMAF **`93.178`**, `12,742 KB / 30s`, ~5× lower CPU.
- **GPU sharing (`gpu-guard.service`):** `/opt/gpu-guard/gpu_guard.py` checks `s.smUtil > 0 or s.encUtil > 0` for non-miner PIDs and freezes both Pearl miners automatically while NVENC runs.

### 4. VOD Cutter
- **Two clear user-facing formats, unlimited clip length** (guarded only by `/tmp` tmpfs QuotaGuard 15 GiB floor, 24h retention):
  - **AV1 / H.264 MP4 (Instant):** Lossless stream copy (`copy`), keyframe-snapped, plays in Chrome/Firefox/VLC/Telegram/Discord.
  - **H.264 MP4 (Universal):** Frame-accurate 1080p GPU `h264_nvenc` re-encode across GPUs `[0, 1]` for Safari/iOS/X/editors.

### 5. Auth, Permissions, Branding, Frontend & Full-Site SSE
- **Twitch OAuth2 gate & DB-backed RBAC (`005_users_and_permissions.sql`):** All VODs, links, clips, media, and SSE streams require Twitch login (unauthenticated visitors see the clean BAJ VODS login/about landing page without a Metrics link; `/metrics` and `/api/health` remain directly reachable). Roles (`mod` and `admin`) are stored strictly in PostgreSQL (`users` + `permissions` tables, zero `ADMIN_TWITCH_LOGINS` env legacy), bootstrapped via `./bin/forsen-vods grant-role --role admin|mod --login <login>` (`revoke-role` to remove) and managed live from `/admin`. Mods access `/mod` (link warnings & custom segments); Admins access `/admin` (DAG batches/jobs, backfill/stitch/transcode, and role grants/revocations) as well as `/mod`.
- **BAJ VODS branding & 1:1 BAJ AI (`forsen.fun`) parity:** 7TV 3D-glasses Forsen logo (`01G02YBQ600006F862AJYVMAEC`), fixed `1280px` top header, left vertical `#tabs` sidebar (`VODs`, `Links`, `Clips`, `Metrics`, plus role-gated `Mod Page` and `Admin Page`), `#0f172a` hairline canvas, `light-dark()` theme + `only dark` player, zero footer, no implementation details in UI copy.
- **HTMX-first + Full-Site Multiplexed SSE (`2309e94` + live chat SSE):**
  - `/sse` requires Twitch login and supports comma-separated multi-topic streams (`jobs`, `live`, `clips`, `archives`, `links`, and `chat`) over a single `EventSource` per page (`jobs` strictly admin-only).
  - Wired across `/vods`, `/links`, `/clips`, `/vod/{id}` (header, links list with `player.js` in-memory sync, recent clips, live chat stream — never swapping `<video>`, chat container, or forms), `/mod` (link warnings), `/admin` (DAG batches/progress, failed archives, permissions), `/admin/batches/{id}`, and global live banner.
- **Deterministic player state machine & fixes:** Extracted pure zero-DOM player state machine, keyboard/focus router, and scroll policy into `web/static/js/player_core.js` with full unit coverage in `web/static/js/player_core.test.mjs` (`make test` runs `node --test` alongside `go test -race`). Preserves `toggleAttribute('hidden', ...)` for `<svg>` play/mute icons (`039fd54`) and unconditional `tryAutoplay()` + HLS `startPosition` on every `/vod/{id}` load (`8942ec9`, `06a32a6`).

### 6. YouTube Reaction Links & Custom Segments (Option C + Live Extraction)
- **UX (Option C — Zoomed Segment Focus):** Dedicated `Links` tab; clicking any link opens `/vod/{id}?link={id}` with the scrub bar zoomed to `[start-5s .. end+10s]`, `Prev`/`Next` navigation, external YouTube button, and 1-click in-place `Full VOD` expand (zero reload).
- **Detection & verification (`internal/links/`):** Single-pass raw-1x RGB24 top-chrome strip `(0, 0, 740, 76)` (URL bar + tab title, zero scaling/upscaling, immune to aspect ratio/scroll), L1 RGB pixel diff gating on `RelURLRect`, pure-Go in-memory vertical contact-sheet PNG composer (`composeContactSheetPNG`: 40px black gutter, bright yellow `#FFD400` 15×21px bitmap digits `0..7`, 4px black separators), OpenAI-compatible Vision LLM (`ExtractYouTubeStrips` with strict `json_schema` + `enable_thinking: false`, batched 8 rows × 2 concurrent offline, 1 row live), 50-ID batched YouTube Data API v3 homoglyph verification (`I`/`l`/`1`, `O`/`0`/`Q`) with keyless oEmbed and unavailable-video full-frame Vision fallback (`ExtractYouTubeFrameMeta`), deduplicated MinIO thumbnail mirroring (`assets/yt/<id>.jpg`).
- **Unified live + offline streaming pipeline (`a38e6d1`):** Both `LiveSession` (during `Just Chatting` on live broadcasts) and `ExtractArchiveLinks` (offline VOD scans) share `StripLayout`, `StripTracker`, streaming `SpanCoalescer` (4s debounce, 5m hide/return merge), and `resolveAndMirrorSegment`.
- **Emit-on-switch & dedup:** Live links persist and broadcast SSE `links.updated` on link switch, >5m hide, category exit, or stream end (never duplicating when a hidden link is reopened). Homoglyph-flipped returns merge in place via `UpdateArchiveLinkSpan`; post-stream `ReplaceAutoArchiveLinks` atomically replaces `source='auto'` rows while preserving mod/admin `source='manual'` custom segments.
- **Mod tooling:** Link Extraction Warnings on `/mod` (`Mark OK` / `Re-scan` / `Full VOD Scan`) for 0-link Just Chatting intros (e.g. non-links streams/game shows), plus Add/Delete Custom Segments on `/mod` and inline on `/vod/{id}` (`Use current time`).

### 7. Public Metrics & Monitoring
- Internal Prometheus scrape server on `:8188` (`:8181` & `:8182` are occupied by other services on `serv2`) exposing `baj_vods_*` metrics + 15s snapshot collector.
- Reuses `forsen_ai_api`'s Prometheus + Grafana Docker stack (datasource `uid: "Prometheus"`). `/metrics` renders a clean Grafana-only embed (no duplicated UI telemetry strip, no `/partials/metrics-strip`, no `topic=metrics` SSE, and no login-page Metrics link).

---

## Planned: Nginx Performance Optimizations (`deploy/nginx-vods.forsen.fun.conf`)

Audited `serv2` (`nginx/1.30.7`, OpenSSL 4.1.0, `--with-http_v3_module --with-file-aio --with-threads`) on 2026-12-15. Deferred until an infra pass:

### 1. Vhost-Only Optimizations (`vods.forsen.fun`)
- [ ] **Selective `gzip` compression** (`gzip on; gzip_comp_level 5; gzip_min_length 512; gzip_proxied any; gzip_vary on;`) for text/JS/CSS/JSON/M3U8/VTT (`application/vnd.apple.mpegurl`, `text/vtt`, `application/javascript`, `text/css`, `application/json`, `image/svg+xml`). Never compress `.m4s`/`.ts`/`.mp4`/`.webp`/`.jpg`/`.gz`. Shrinks `hls.min.js` (415 KB → ~125 KB) and 13h `playlist.m3u8` (250 KB → ~25 KB).
- [ ] **Upstream keepalive pools:**
  - `upstream forsen_vods_app { server 127.0.0.1:8180; keepalive 32; }`
  - `upstream forsen_vods_minio { server 127.0.0.1:9000; keepalive 64; }`
  - Set `proxy_http_version 1.1; proxy_set_header Connection "";` across `/`, `/static/`, `/_minio_cache/`, and `/_minio_nocache/`.
- [ ] **Buffering & static asset caching:**
  - Keep `proxy_buffering off;` strictly on `location = /sse` and `location /_minio_nocache/`.
  - Enable `proxy_buffering on;` on `location /`.
  - Add dedicated `location /static/` cached in `forsen_vods_media` (already `?v={{.AssetVersion}}` cache-busted) with `access_log off;`.
- [ ] **Bypass HLS cache for large clip downloads:**
  - Route `/clips/{id}/download` in `internal/web/media.go` through `/_minio_nocache/` so multi-GB MP4 downloads never evict hot HLS segments from the 12 GB tmpfs cache.
- [ ] **Tmpfs RAM media delivery tuning (`/_minio_cache/`):**
  - Add `aio threads;`, `tcp_nopush on;`, `proxy_cache_background_update on;`, `proxy_cache_lock_age 10s;`, `proxy_cache_lock_timeout 15s;`, `proxy_buffers 16 256k;`, `proxy_busy_buffers_size 512k;`, and `access_log off;`.
- [ ] **Finalized VOD playlist cacheability on `/_minio_nocache/`:**
  - Respect Go's `Cache-Control` (`no-store` for live, `public, max-age=3600` for finalized VOD playlists).
- [ ] **HTTP/3 (QUIC) on UDP 443** *(check UDP 443 firewall & `reuseport` conflict with other vhosts first)*:
  - Add `listen 443 quic; listen [::]:443 quic;` + `add_header Alt-Svc 'h3=":443"; ma=86400' always;`.

### 2. Optional Global `/etc/nginx/nginx.conf` Tuning (Shared Across All `serv2` Sites)
- [ ] Increase `ssl_session_cache shared:SSL:1m` → `shared:SSL:20m` and `ssl_session_timeout 5m` → `1d`.
- [ ] Increase `worker_connections 1024` → `4096` for comfortable headroom with long-lived SSE connections.
