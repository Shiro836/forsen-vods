# BAJ VODS (`forsen-vods`) — State & Plans

Last updated: 2026-12-15

## Current Status
- **Production (`serv2`, `https://vods.forsen.fun`)**: Running commit `09ede26`, actively capturing live stream `a7050bcb-f86a-4c59-bd02-3eb624267264` at `1920x1080@60fps` via `TWITCH_PROXY_URL=socks5://127.0.0.1:1080` (`xray`, Helsinki FI) while finishing AV1 transcode on `04c4cbb4-676a-4970-98c0-c53a10e75d5d`.
- **Local Workspace (`/home/forsen/repos/forsen_streams`)**: Uncommitted, tested locally (not yet deployed):
  1. Unified PostgreSQL DAG job system (`internal/jobs/`, `002_jobs_dag.sql`) + in-process Event Bus (`internal/events/`) + resource lanes (`io_ingest`, `cpu_sprites`, `gpu_transcode`).
  2. Lossless VOD gap stitcher (`internal/ingest/stitch.go`, `internal/chat/merge.go`, `forsen-vods stitch`).
  3. Server-Sent Events (`GET /sse`) replacing blind polling across live banner, clips, and admin DAG UI.
  4. **BAJ VODS** rebrand & 1:1 **BAJ AI** (`forsen.fun`) shell/theme parity + fixed player `[hidden]` icon CSS bug.
  5. **Links & Custom Segments (Option C)**: `003_archive_links.sql`, `internal/links/` FFmpeg+Tesseract OCR + hide/return coalescer + batched 50-ID YouTube Data API v3 resolver, `Links` sidebar tab, zoomed segment focus player mode with 1-click Full VOD expand, Admin Link Warnings (`Mark OK`/`Re-scan`) & Custom Segments.
  6. **Prometheus + Grafana Public Metrics Page**: `internal/metrics/`, internal scrape listener (`METRICS_ADDR`, default `:8181`), `deploy/grafana-dashboard-baj-vods.json`, and public `/metrics` page matching `forsen.fun/mod`.

---

## Planned: Nginx Performance Optimizations (`deploy/nginx-vods.forsen.fun.conf`)

Audited `serv2` (`nginx/1.30.7`, OpenSSL 4.1.0, `--with-http_v3_module --with-file-aio --with-threads`) on 2026-12-15. Deferred until next deploy/infra pass:

### 1. Vhost-Only Optimizations (`vods.forsen.fun`)
- [ ] **Enable selective `gzip` compression** (`gzip on; gzip_comp_level 5; gzip_min_length 512; gzip_proxied any; gzip_vary on;`) for text/JS/CSS/JSON/M3U8/VTT (`application/vnd.apple.mpegurl`, `text/vtt`, `application/javascript`, `text/css`, `application/json`, `image/svg+xml`). Never compress `.m4s`/`.ts`/`.mp4`/`.webp`/`.jpg`/`.gz`. Shrinks `hls.min.js` (415 KB → ~125 KB) and 13h `playlist.m3u8` (250 KB → ~25 KB).
- [ ] **Upstream keepalive pools**:
  - `upstream forsen_vods_app { server 127.0.0.1:8180; keepalive 32; }`
  - `upstream forsen_vods_minio { server 127.0.0.1:9000; keepalive 64; }`
  - Set `proxy_http_version 1.1; proxy_set_header Connection "";` across `/`, `/static/`, `/_minio_cache/`, and `/_minio_nocache/` to stop per-segment loopback TCP handshake churn.
- [ ] **Fix buffering & cache static assets**:
  - Keep `proxy_buffering off;` strictly on `location = /sse` and `location /_minio_nocache/`.
  - Enable `proxy_buffering on;` on `location /` (normal SSR/HTMX pages).
  - Add dedicated `location /static/` cached in `forsen_vods_media` (already `?v={{.AssetVersion}}` cache-busted) with `access_log off;`.
- [ ] **Prevent large clip downloads from evicting hot HLS cache**:
  - Route `/clips/{id}/download` in `internal/web/media.go` through `/_minio_nocache/` (streamed directly from MinIO NVMe with `proxy_cache off; proxy_buffering off;`) so multi-GB MP4 clip downloads never evict hot HLS segments from the 12 GB tmpfs cache.
- [ ] **Tmpfs RAM media delivery tuning (`/_minio_cache/`)**:
  - Add `aio threads;`, `tcp_nopush on;`, `proxy_cache_background_update on;`, `proxy_cache_lock_age 10s;`, `proxy_cache_lock_timeout 15s;`, `proxy_buffers 16 256k;`, `proxy_busy_buffers_size 512k;`, and `access_log off;`.
- [ ] **Respect finalized VOD playlist cacheability on `/_minio_nocache/`**:
  - Allow Go's `Cache-Control` header (`no-store` for live, `public, max-age=3600` for finalized VOD playlists) instead of unconditionally forcing `no-store`.
- [ ] **HTTP/3 (QUIC) on UDP 443** *(verify UDP 443 firewall & `reuseport` conflict with other vhosts first)*:
  - Add `listen 443 quic; listen [::]:443 quic;` + `add_header Alt-Svc 'h3=":443"; ma=86400' always;` to eliminate TCP head-of-line blocking between parallel HLS chunks, sprites, and SSE on lossy/VPN links.

### 2. Optional Global `/etc/nginx/nginx.conf` Tuning (Shared Across All `serv2` Sites)
- [ ] Increase `ssl_session_cache shared:SSL:1m` → `shared:SSL:20m` and `ssl_session_timeout 5m` → `1d` (reduces repeat TLS handshakes across all 15+ vhosts).
- [ ] Increase `worker_connections 1024` → `4096` for comfortable headroom with long-lived SSE connections.

---

## Pending Deploy Checklist (When Ready to Deploy to `serv2`)
1. Commit and push local changes to `Shiro836/forsen-vods`.
2. On `serv2`:
   - Install `tesseract` and `tesseract-data-eng` (`pacman -S --noconfirm tesseract tesseract-data-eng`).
   - Add `YOUTUBE_API_KEY=...`, `METRICS_ADDR=:8181`, and (once provisioned) `GRAFANA_DASHBOARD_URL=https://forsen.fun/grafana/public-dashboards/<uid>` to `~/repos/forsen-vods/.env`.
   - `cd ~/repos/forsen-vods && git pull --ff-only && make build`.
   - Update `/etc/nginx/sites-available/vods.forsen.fun` with `location = /sse` (and Nginx optimizations above if approved) and reload Nginx.
   - Restart `forsen-vods.service` (auto-applies migrations `002_jobs_dag.sql` and `003_archive_links.sql`).
   - Add `baj_vods` scrape job (`host.docker.internal:8181`) to `~/repos/forsen_ai_api/cfg/prometheus.yml` and copy `deploy/grafana-dashboard-baj-vods.json` into `~/repos/forsen_ai_api/cfg/grafana/dashboards/`, reload Prometheus + Grafana, enable Grafana Public Dashboard, and set `GRAFANA_DASHBOARD_URL` in `.env`.
   - Once today's live stream `a7050bcb-f86a-4c59-bd02-3eb624267264` finishes, run/verify `stitch` for the missing 8m 24s prefix and run `extract-links` on existing VODs (`1dee910c`, `04c4cbb4`, `a7050bcb`).
