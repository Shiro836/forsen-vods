# BAJ VODS — State Log

Append-only chronological log of deploys, migrations, benchmarks, and operational milestones. Append new entries at the bottom; do not rewrite into an architecture manual.

## 2026-12-15 — Nginx audit (`serv2`)
- Audited `nginx/1.30.7` (`--with-http_v3_module --with-file-aio --with-threads`, OpenSSL 4.1.0) for `vods.forsen.fun`.
- Deferred tuning for a future infra pass: selective `gzip` for JS/CSS/JSON/M3U8/VTT (never media), upstream keepalive pools (`127.0.0.1:8180`, `127.0.0.1:9000`), `/static/` tmpfs cache + `proxy_buffering on` on `/` (keeping `off` on `/sse` and `/_minio_nocache/`), bypassing HLS cache on `/clips/{id}/download`, `aio threads` / `proxy_cache_background_update` on `/_minio_cache/`, optional HTTP/3 (UDP 443), and global `ssl_session_cache` / `worker_connections 4096`.

## 2026-12-16 — Zero-copy CUDA NVENC & MPEG-TS continuity (`39d7a3d`)
- Switched `av1_nvenc` from `p6` + `multipass qres` + CPU `p010le` to zero-copy `-hwaccel_output_format cuda -vf scale_cuda=format=p010le`, `NVENC_PRESET=p5`, `NVENC_MULTIPASS=disabled`, `NVENC_SLOTS=0,0,0,0,1,1`, `NVENC_CQ_*=40`.
- Measured on `serv2` (6 concurrent workers, 1080p60 WoW): **16.0x realtime** (~20–22 min / 6h VOD, up from 5.4x / ~60 min), RTX 4090 `98–100% enc / 93–100% dec`, RTX 4060 Ti `100% enc / 48–53% dec`, VMAF **93.178** (vs 93.180), `12,742 KB / 30s`, ~5x lower CPU; `gpu-guard.service` pauses Pearl miners automatically while NVENC runs.
- Added pure-Go PAT/PMT reassembly and PES PTS monotonicity splitting for audio-first Twitch `.ts` streams.

## 2026-12-16 — Vision LLM contact-sheet link extraction (`ed3b822`, `a38e6d1`)
- Removed Tesseract; shipped unified live + offline raw-1x RGB24 top-chrome `(0, 0, 740, 76)` contact-sheet Vision LLM extraction (`llama-server` at `127.0.0.1:3334/v1`, `qwen36-hauhau`, `--parallel 4`, 0 extra VRAM) with batched YouTube Data API v3 homoglyph verification and unavailable-video full-frame Vision fallback.
- Full re-scan of 13 VODs raised extracted links from **81 → 108** (+33%) with 0 errors.

## 2026-12-16 — DB-backed RBAC (`005`), live chat SSE & production snapshot (`c2bb175`, `329d4aa`)
- Deployed to `serv2` (`https://vods.forsen.fun`, HTTP `127.0.0.1:8180`, Prometheus `:8188` scraped by `forsen_ai_api-prometheus-1`, Grafana public dashboard `baj-vods` embedded on `/metrics`).
- PostgreSQL 17 (`127.0.0.1:5440`, `forsen-vods-postgres`) at migrations `001`–`005`, `admin` granted to `shirogopher`; MinIO cluster (`127.0.0.1:9000`, bucket `forsen-vods`); scratch tmpfs `/tmp/forsen-vods` (80 GiB, 15 GiB floor).
- Live IRC chat streams over `/sse?topic=chat` with restart-safe chunk resume and post-gap offset shifting; all 13 VODs (2026-12-01–2026-12-15, including live-captured & stitched `a7050bcb` with 59,003 messages / 74 chunks) `ready` in 1080p60 AV1 with 0 empty chat chunks and 108 YouTube links.

## 2026-12-16 — Refactoring, schema `006`, public viewing & hardening (`3ae596a`, deployed to `serv2`)
- **Migration `006_schema_hardening.sql`:** Applied cleanly on `serv2` (`2026-12-16 13:29:14 UTC`). Added `pg_trgm` GIN search indexes, `archives.av1_promoted_at` (backfilled `13/13` ready archives), `jobs.lease_expires_at` + Postgres `LISTEN/NOTIFY` (`jobs_wakeup`) trigger, `permissions` revocation audit columns, check constraints, redundant index drops, and replaced legacy `clip_jobs` with DAG-backed `clips` (`2` existing clips migrated; `cut_clip_copy` / `cut_clip_h264` lanes).
- **DAG & media hardening:** Added worker+attempt fencing, job leases/heartbeats, cascading dependency failure/cancel, `poster.webp` thumbnails, shared `internal/mediautil` + `QuotaGuard` across all scratch dirs (`cuts`, `transcode`, `thumbs`, `stitch`, `links`, `bench`), and `mpegts_psi.go` / `mpegts_runs.go` split.
- **Public viewing & security:** Verified live on `https://vods.forsen.fun` — public viewing (`200` on `/`, `/vods`, `/vod/{id}`, `/links`, `/clips`, `/metrics`, public `/sse?topic=live` `: connected`, single `sse-connect=` per page) with OpenGraph previews; Twitch login required to clip (`POST /clips` → `401` unauthed, `403` cross-origin), `/sse?topic=jobs` → `401` unauthed, strict CSP (`script-src 'self'`) & HSTS active.
- **Modularization:** Split monolithic Go files across `cmd/forsen-vods` and `internal/*` (`config`, `chat`, `cutter`, `ingest`, `links`, `transcode`, `web`) and modularized `web/static/js/` into focused ES modules.

## 2026-12-16 — Unlimited streaming clips, Full VOD download & Nginx vhost tuning (`serv2`)
- **Unlimited clip cutter (`CUT_MAX_DURATION_*=0`):** Replaced full segment downloads + `raw.mp4` concat (3x tmpfs) with a per-job `127.0.0.1:0` loopback HLS proxy streaming directly from MinIO into FFmpeg (`-i cut.m3u8 -ss ...`), streaming long clips (`>= 10m` copy / `>= 20m` H.264) directly from FFmpeg `pipe:1` into MinIO `PutStreamWithSize` (<1 MB tmpfs), adding exact-range clip dedup (`FindReusableClip`) and duration-scaled DAG timeouts.
- **Zero-copy Full VOD download:** Added public `GET`/`HEAD /vod/{id}/download` streaming `init.mp4 + seg_*.m4s` (or `seg_*.ts`) straight from MinIO with exact `Content-Length`, RFC 9110 byte-`Range` (`206 Partial Content`) resume support, zero tmpfs/FFmpeg/MinIO duplication, and bounded concurrency (cap 8). Added `Download Full VOD` button and 1-click `Full VOD` cutter range button.
- **Nginx vhost tuning (`vods.forsen.fun` only):** Applied keepalive upstream pools (`forsen_vods_app` 32, `forsen_vods_minio` 64), selective `gzip` for HTML/CSS/JS/JSON/VTT/M3U8/SVG, cached `/static/`, unbuffered streaming on `/vod/{id}/download`, routed `/clips/{id}/download` through `/_minio_nocache/` (preserving Go's `Cache-Control`), and tuned `/_minio_cache/` (`aio threads`, `tcp_nopush`, `proxy_cache_background_update`, `proxy_buffers 16 256k`).
