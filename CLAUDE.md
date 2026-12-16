# BAJ VODS (`forsen-vods`) — CLAUDE.md

Self-hosted Twitch live DVR, 1080p60 AV1 VOD archive, clip cutter, lossless VOD gap stitcher, and YouTube reaction links tracker (`github.com/Shiro836/forsen-vods`, public MIT-licensed repo).
Go backend + PostgreSQL 17 (including unified DAG job queue & RBAC) + MinIO S3 + HTMX + SSE + FFmpeg/NVENC + Vision LLM.
Production runs on `ssh serv2` at `https://vods.forsen.fun` (`~/repos/forsen-vods`, systemd unit `forsen-vods.service`).

## Docs to keep in sync
- `README.md` & `LICENSE` — public open-source overview, quickstart, CLI reference, third-party notices, and MIT License.
- `STATE.md` — current production status, architecture & product decisions, measured benchmarks, and deferred plans. Update it whenever a significant decision or infra change ships.
- `.agents/rules/` — workspace rules loaded automatically (coding style, HTMX/SSE frontend, workflow/ops, media pipeline invariants).

## Commands (run from repo root)
- Vet & full tests (Go + JS): `go vet ./... && go test -race -count=1 ./... && node --test web/static/js/*.test.mjs` (or `make vet && make test`)
- Build production binary: `make build` (outputs `bin/forsen-vods` with embedded `web/templates` and `web/static`)
- CLI subcommands (`./bin/forsen-vods <cmd>`):
  - `serve` — run HTTP web server, Helix live poller, DAG job pool, clip cutter, storage reaper, and Prometheus metrics listener
  - `migrate` — apply embedded SQL migrations (`internal/db/migrations/`)
  - `grant-role --role admin|mod --login <login> [--twitch-id <id>]` — grant a DB-backed role (`users` + `permissions`)
  - `revoke-role --role admin|mod --login <login> | --twitch-id <id>` — revoke a DB-backed role
  - `backfill [--vod-id <id>] [--limit N]` — import recent or specific Twitch VODs + JustLog chat
  - `stitch --archive-id <uuid>` — detect & losslessly splice missing Twitch VOD gaps (`>= 15s`) into a live archive
  - `extract-links --archive-id <uuid> [--full-vod]` — run raw-1x RGB24 contact-sheet Vision LLM + YouTube API v3 link extraction
  - `transcode --archive-id <uuid>` — run WebP hover sprites + 1080p60 AV1 CMAF transcode
  - `bench --samples <dir> [--nvenc]` — sweep encoder presets/CQ with `libvmaf`
- Deploy on `serv2`:
  ```bash
  cd ~/repos/forsen-vods && git pull --ff-only && make build
  sudo systemctl restart forsen-vods.service
  ```
  Always rebuild (`make build`) before restarting — templates and static assets are embedded via `go:embed`.

## Architecture invariants
- **No legacy / no fallback logic:** Everything runs strictly through the unified PostgreSQL DAG queue (`job_batches`, `jobs`, `job_dependencies` via `FOR UPDATE SKIP LOCKED`), and roles live strictly in PostgreSQL (`users` + `permissions`, zero `ADMIN_TWITCH_LOGINS` env fallback). Do not introduce parallel legacy queues, env-var bootstraps, or silent fallbacks; require explicit config/data and return clear `jobs.NewPermanentError` vs transient errors.
- **1080p60 archival invariant:** Never silently downgrade live capture or VOD transcode below `1920x1080`. Live Twitch traffic routes through `TWITCH_PROXY_URL=socks5://127.0.0.1:1080` (`xray` -> Helsinki FI exit) to bypass regional 720p caps; VOD playback tokens omit synthetic `X-Device-Id` to avoid Twitch's 30s anti-bot slate.
- **Scratch discipline:** All FFmpeg/sprite/cut/link-scan scratch lives strictly under `TMP_DIR=/tmp/forsen-vods` (80 GiB tmpfs) guarded by `storage.QuotaGuard` (`TMP_MIN_FREE_GIB=15`). Never stage media on `/`.
- **Zero-copy CUDA NVENC:** `av1_nvenc` uses `-hwaccel cuda -hwaccel_output_format cuda -vf scale_cuda=format=p010le`, `NVENC_PRESET=p5`, `NVENC_MULTIPASS=disabled`, `NVENC_SLOTS=0,0,0,0,1,1` (saturates both RTX 4090 & RTX 4060 Ti to 100% NVENC at ~16x realtime; `gpu-guard.service` automatically pauses Pearl miners when NVENC runs).
- **MPEG-TS PID/PSI & PTS continuity:** Twitch `.ts` streams are audio-first (`0x100=aac, 0x101=h264`). `TrimMPEGTSStreamCopy` passes `-map 0 -dn`, and `internal/transcode/mpegts_sig.go` performs full multi-packet PSI PAT/PMT reassembly and PES PTS monotonicity inspection in pure Go, splitting chunks into uniform monotonic runs across transcode, stitching, and WebP sprite generation.
- **Unified links pipeline:** Both live stream tracking (`LiveSession`) and offline VOD scans (`ExtractArchiveLinks`) share raw-1x RGB24 `(0, 0, 740, 76)` `StripLayout`, in-memory `composeContactSheetPNG` (40px black gutter + `#FFD400` row digits + 4px black separators, batched 8 rows × 2 concurrent offline, 1 row live), `VisionExtractor` (`ExtractYouTubeStrips` + `ExtractYouTubeFrameMeta`), `StripTracker`, streaming `SpanCoalescer`, and `resolveAndMirrorSegment` (with YouTube Data API v3 homoglyph/`Q` disambiguation and unavailable-video full-frame Vision fallback). Live links emit on switch / >5m hide / category exit so reopening a hidden link never creates duplicates.
- **Live chat & deterministic player:** Live broadcasts push real-time IRC chat over `/sse?topic=chat` with a smooth sub-segment offset clock. Video player state transitions, keyboard/focus routing, and scroll policy live in pure zero-DOM `web/static/js/player_core.js` tested via `node --test`.
- **Auth, RBAC & observability:** All app routes and `/sse` require Twitch OAuth2 login; `mod` (`/mod`) and `admin` (`/admin`, `topic=jobs`) roles are DB-backed (`users` + `permissions`, bootstrapped via `grant-role` CLI, zero env-var legacy). `/login`, `/metrics` (clean Grafana-only embed, no login-page Metrics link and no duplicated UI telemetry strip), and `/api/health` are public. Prometheus scrapes `:8188/metrics` via `forsen_ai_api`'s monitoring stack, and Grafana serves the embedded public dashboard.

## Code & workflow conventions
- **Tests first:** For bugs and features, write or update a test that reproduces the behavior, verify it fails/covers the case, implement cleanly, and pass `go vet ./... && go test -race -count=1 ./...` (plus `node --test web/static/js/*.test.mjs` / `make test` for frontend logic).
- **Consumer-side interfaces & hand-written fakes:** Define narrow interfaces in the consuming package (`internal/web`, `internal/ingest`, `internal/links`); write clean hand-written fakes in `*_test.go` (no mock frameworks).
- **Explicit errors & structured logs:** Log with `log/slog`. Never swallow errors (`_ =` on a DB/IO error is a bug unless intentionally best-effort cleanup with a comment).
- **HTMX-first, full-site SSE:** Server-rendered Go templates + HTMX + multiplexed `/sse?topic=...` everywhere server state can change. Heavy JS is reserved strictly for `player.js`/`player_core.js`, `cutter.js`, and `chat.js`. Never put implementation details or legacy labels in UI copy.
- **Clean edits & commits:** Edit files with dedicated edit/write tools (never scripted `sed`/`python` rewrites). Never add `Co-Authored-By` or AI attribution to commits. Never commit secrets/tokens (`.env` is gitignored).
- **Ports & live safety:** Never kill unrelated processes on busy ports — move our port instead (`METRICS_ADDR=:8188`). Verify live `serv2` state before asserting; keep restarts fast (~2s checkpoint/resume) during live broadcasts.
