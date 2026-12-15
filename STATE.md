# BAJ VODS (`forsen-vods`) — State & Plans

Last updated: 2026-12-15

## Current Status
- **Production (`serv2`, `https://vods.forsen.fun`)**: Running **BAJ VODS** (DAG job queue, lossless VOD gap stitcher, SSE real-time UI, 1:1 BAJ AI visual parity, Option C Links & Custom Segments, and Prometheus/Grafana public `/metrics` on `:8188`). Live stream `a7050bcb-f86a-4c59-bd02-3eb624267264` is actively capturing at `1920x1080@60fps` via `TWITCH_PROXY_URL=socks5://127.0.0.1:1080` (`xray`, Helsinki FI).
- **Observability**: Prometheus (`forsen_ai_api-prometheus-1`) scrapes `host.docker.internal:8188/metrics` (`job=baj_vods`), and Grafana (`forsen_ai_api-grafana-1`) serves dashboard `baj-vods` publicly at `https://forsen.fun/grafana/public-dashboards/1d37c2a682074c7db0dfe1b23374c3a4`, embedded on `https://vods.forsen.fun/metrics`.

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

## Remaining Post-Stream / Follow-Up Tasks
1. Once live stream `a7050bcb-f86a-4c59-bd02-3eb624267264` ends, verify the automatic post-stream DAG (`reconcile_vod -> stitch_gaps -> extract_links & generate_sprites -> transcode_av1`) stitches the prefix + deploy restart gap cleanly.
2. Apply the deferred Nginx performance optimizations above when desired.
