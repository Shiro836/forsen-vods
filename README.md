# BAJ VODS (`forsen-vods`)

Self-hosted Twitch live DVR, 1080p60 AV1 VOD archive, lossless VOD gap stitcher, synchronized chat replay, YouTube reaction links tracker, and unlimited clip cutter.

Built with Go, PostgreSQL 17 (including a unified DAG job queue), MinIO / S3-compatible storage, HTMX + Server-Sent Events, FFmpeg / NVIDIA NVENC, and an OpenAI-compatible Vision LLM.

## Features

- **Live Twitch 1080p60 DVR Capture:** Records live broadcasts directly into S3-backed HLS segments with strict Turbo ad-free and 1080p source-height guards, plus optional Twitch-only HTTP/SOCKS5 proxy support.
- **Zero-Copy CUDA NVENC 1080p60 AV1 Archival:** Compresses archived streams to 10-bit 1080p60 AV1 CMAF fMP4 (`av1_nvenc` multi-GPU zero-copy CUDA pipeline, or CPU `libsvtav1`), generates WebP hover-scrubbing sprites, verifies output via `ffprobe` before atomic promotion, and reaps raw H.264 sources on a configurable retention schedule.
- **Unified PostgreSQL DAG Job Queue:** Orchestrates backfill, gap stitching, sprite generation, AV1 transcoding, and link extraction directly in PostgreSQL (`FOR UPDATE SKIP LOCKED`) with dependency promotion, retries, cancellation, and live SSE progress tracking.
- **Lossless VOD Gap Stitcher:** Detects prefix, mid-stream, and tail gaps (`>= 15s`) against published Twitch VODs, splices missing 1080p60 segments without overwriting unmuted live capture, and merges missing chat seamlessly.
- **Real-Time & Archived Twitch Chat Replay:** Streams live IRC chat over SSE with a smooth sub-segment offset clock during broadcasts, replays chunked chat (live capture + JustLog backfill) in sync with VOD playback, and mirrors 7TV, BTTV, FFZ, and Twitch emotes to S3.
- **YouTube Reaction Links Tracker & Zoomed Segment Focus:** Runs raw-1x RGB24 contact-sheet Vision LLM extraction + YouTube Data API v3 verification (with homoglyph disambiguation and unavailable-video full-frame fallback) both live during `Just Chatting` and offline across VODs. Clicking any link opens the player zoomed directly to that video's reaction window with 1-click expansion back to the full VOD.
- **Unlimited VOD Clip Cutter:** Exports arbitrary-length clips in two modes — **Instant** lossless stream copy or **Universal** frame-accurate 1080p H.264 NVENC re-encode — guarded by a scratch tmpfs free-space floor.
- **DB-Backed Roles & Access Control:** Twitch OAuth2 login with PostgreSQL-backed `mod` and `admin` roles managed via CLI (`grant-role` / `revoke-role`) and the `/admin` UI (no legacy env-var role lists).
- **Prometheus & Grafana Observability:** Dedicated Prometheus metrics listener (`METRICS_ADDR`) and a clean Grafana-embedded `/metrics` dashboard view.

## Requirements

- **Go 1.24+**
- **PostgreSQL 17**
- **MinIO** (or another S3-compatible object store)
- **FFmpeg & FFprobe** (with optional NVIDIA CUDA / NVENC support for hardware AV1/H.264 encoding and NVDEC sprite decoding)
- **OpenAI-compatible Vision LLM** (`VISION_LLM_URL`, `VISION_LLM_MODEL` — e.g. `llama-server`) for YouTube reaction link extraction (when `LINKS_EXTRACT_ENABLED=true`)
- **Twitch Developer App** OAuth2 credentials (`TWITCH_CLIENT_ID`, `TWITCH_CLIENT_SECRET`) and a Twitch Turbo OAuth token for ad-free live capture
- **Optional:** [JustLog](https://github.com/gempir/justlog) instance (e.g. `https://logs.ivr.fi`) for historical VOD chat import
- **Optional:** YouTube Data API v3 key (`YOUTUBE_API_KEY`) for video metadata and homoglyph verification
- **Optional:** Node.js 20+ (to run the JavaScript player state-machine unit tests via `make test`)

## Quickstart

1. **Configure environment variables:**

   ```bash
   cp .env.example .env
   ```

   Edit `.env` and fill in your secrets (`SESSION_SECRET`, `DATABASE_URL`, `MINIO_*`, `TWITCH_CLIENT_ID`, `TWITCH_CLIENT_SECRET`, `TWITCH_TURBO_OAUTH_TOKEN`, and optionally `YOUTUBE_API_KEY` and `GRAFANA_DASHBOARD_URL`).

2. **Start PostgreSQL 17 and MinIO:**

   You can use the included PostgreSQL compose file (`deploy/docker-compose.postgres.yml`) or point `DATABASE_URL` and `MINIO_ENDPOINT` at existing instances.

   ```bash
   docker compose -f deploy/docker-compose.postgres.yml up -d
   ```

3. **Build the binary:**

   Templates and static assets are embedded via `go:embed`.

   ```bash
   make build
   ```

4. **Run database migrations:**

   ```bash
   ./bin/forsen-vods migrate
   ```

5. **Bootstrap an Admin user:**

   Roles are stored strictly in PostgreSQL (`users` + `permissions`). Grant your Twitch account the `admin` role:

   ```bash
   ./bin/forsen-vods grant-role --role admin --login <your_twitch_login>
   ```

6. **Start the server:**

   ```bash
   ./bin/forsen-vods serve
   ```

## CLI Commands

Run `./bin/forsen-vods <command> --help` for command-specific flags.

| Command | Description |
| --- | --- |
| `serve` | Run the HTTP web server, Twitch live poller/recorder, DAG job workers, clip cutter, storage reaper, and Prometheus metrics listener |
| `migrate` | Apply pending embedded PostgreSQL migrations (`internal/db/migrations/`) and exit |
| `grant-role` | Grant a DB-backed role (`--role admin\|mod --login <twitch_login> [--twitch-id <id>]`) |
| `revoke-role` | Revoke a DB-backed role (`--role admin\|mod --login <twitch_login> \| --twitch-id <id>`) |
| `backfill` | Import past Twitch VODs (1080p source, chapters, and JustLog chat replay) (`[--vod-id <id>] [--limit N]`) |
| `stitch` | Detect and losslessly splice missing prefix/mid/tail gaps (`>= 15s`) from a Twitch VOD + JustLog chat (`--archive-id <uuid>`) |
| `extract-links` | Run batched Vision LLM contact-sheet + YouTube API v3 reaction link extraction on an archive (`--archive-id <uuid> [--full-vod]`) |
| `import-chat` | Import JustLog chat replay and mirror 7TV/BTTV/FFZ/Twitch emotes for an existing archive |
| `transcode` | Generate WebP hover sprites and run 1080p60 AV1 CMAF transcode for one archive (`--archive-id <uuid>`) |
| `bench` | Run the encoder (`av1_nvenc` / `libsvtav1`) + `libvmaf` calibration benchmark suite (`--samples <dir> [--nvenc]`) |
| `reap` | One-shot cleanup of expired clips, orphaned scratch directories, and aged H.264 sources |

## Testing

Run static analysis, Go race-detector tests, and JavaScript player state-machine tests:

```bash
make vet
make test
```

`make test` runs both `go test -race ./...` and `node --test web/static/js/*.test.mjs`.

## Third-Party Notices

This repository vendors the following frontend libraries under `web/static/vendor/`:

- **[hls.js](https://github.com/video-dev/hls.js)** (`web/static/vendor/hls.min.js`) — Licensed under the Apache License 2.0.
- **[htmx](https://github.com/bigskysoftware/htmx)** (`web/static/vendor/htmx.min.js`) & **[htmx-ext-sse](https://github.com/bigskysoftware/htmx-extensions)** (`web/static/vendor/htmx-ext-sse.js`) — Licensed under the BSD 0-Clause License (0BSD).

## License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.
