# BAJ VODS (`forsen-vods`) — CLAUDE.md

Twitch live DVR, 1080p60 AV1 VOD archive, clip cutter, lossless VOD gap stitcher, and YouTube reaction links tracker powering `https://vods.forsen.fun` (`github.com/Shiro836/forsen-vods`, MIT-licensed).
Go backend + PostgreSQL 17 (including unified DAG job queue & RBAC) + MinIO S3 + HTMX + SSE + FFmpeg/NVENC + Vision LLM.
Production runs on `ssh serv2` at `https://vods.forsen.fun` (`~/repos/forsen-vods`, systemd unit `forsen-vods.service`).

## Docs to keep in sync
- `README.md` & `LICENSE` — concise project overview, stack, CLI reference, third-party notices, and MIT License.
- `docs/ARCHITECTURE.md` — living system architecture reference (topology, package DAG, CLI subcommands, schema, DAG queue, MinIO contracts, media pipelines, web/Nginx delivery, shutdown). Update it whenever packages, migrations/tables, DAG lanes, pipelines, routes, or CLI subcommands change; keep it public-repo safe (no secrets, proxy IPs, or internal hostnames/hardware specs).
- `STATE.md` (local, gitignored) — living playbook of lessons learned (AI mistakes to avoid, user preferences, rejected approaches, and non-obvious technical scars). Read if present at the start of non-trivial work; edit/prune in place **only** when a real lesson, correction, or non-obvious trap emerges — never log routine deploys, commits, or test runs. Keep architecture invariants here in `AGENTS.md`.
- `PLANS.md` (local, gitignored) — queued workstreams and product/engineering plans; trim or mark shipped items once completed.
- `.agents/rules/` — workspace rules loaded automatically (coding style, HTMX/SSE frontend, workflow/ops, media pipeline invariants).

## Commands (run from repo root)
- Vet & full tests (Go + JS): `go vet ./... && go test -race -count=1 ./... && node --test web/static/js/*.test.mjs` (or `make vet && make test`)
- Build production binary: `make build` (outputs `bin/forsen-vods` with embedded `web/templates` and `web/static`)
- CLI subcommands (`./bin/forsen-vods <cmd>`):
  - `serve` — run HTTP web server, Helix live poller, DAG job pool, clip cutter, storage reaper, and Prometheus metrics listener
  - `migrate` — apply embedded SQL migrations (`internal/db/migrations/`)
  - `grant-role --role admin|mod --login <login> [--twitch-id <id>]` — grant a DB-backed role (`users` + `permissions`)
  - `revoke-role --role admin|mod --login <login> | --twitch-id <id>` — revoke a DB-backed role
  - `backfill [--source ...] [--vod-id <id>] [--limit N]` — import past VODs (`twitch`, `archive_org`, `archive_org_hls`, `archive_org_ts`), chapters & JustLog chat
  - `sync-catalog [--source ...]` — discover and reconcile the external VOD catalog (`vod_catalog`) via `BroadcastMatcher`
  - `backfill-chapters [--archive-id <uuid>] [--limit N] [--force] [--dry-run]` — backfill missing game chapters from TwitchTracker (Cloudflare-solved via `cfbrowse`)
  - `stitch --archive-id <uuid>` — detect & losslessly splice missing Twitch VOD gaps (`>= 15s`) into a live archive
  - `unmute-from-archive [--archive-id <uuid>] [--dry-run]` — losslessly replace muted AV1 CMAF audio segments from matching Archive.org HLS or `.ts` backups
  - `extract-links --archive-id <uuid> [--full-vod]` — run raw-1x RGB24 contact-sheet Vision LLM + YouTube API v3 link extraction
  - `backfill-link-views [--all]` — fetch and store YouTube view counts for existing archive links via YouTube Data API v3
  - `backfill-channel-avatars [--all]` — fetch and mirror YouTube channel avatars to MinIO (`assets/yt/ch/<id>.jpg`)
  - `import-chat --archive-id <uuid>` — import JustLog chat + mirror 7TV/BTTV/FFZ/Twitch emotes for an existing archive
  - `index-chat-users [--archive-id <uuid>] [--force] [--backfill-uids]` — build packed Twitch `user-id` chat indexes (`users.idx.gz` + `users.dat`) and optionally backfill `uid` tags from JustLog
  - `transcode --archive-id <uuid>` — run WebP hover sprites + 1080p60 AV1 CMAF transcode
  - `bench --samples <dir> [--nvenc]` — sweep encoder presets/CQ with `libvmaf`
  - `reap` — one-shot cleanup of expired clips, orphaned scratch dirs, and aged H.264 sources
- Deploy on `serv2`:
  - Preferred single-command local script (gitignored): `./deploy.sh` (pushes `main` to `origin`, pulls & builds on `serv2`, checks for active transcode/clip jobs before restarting `forsen-vods.service`, and verifies `/api/health`). **CAUTION:** `./deploy.sh` pushes commits to the **public** GitHub repository (`github.com/Shiro836/forsen-vods`) before deploying — always review `git log origin/main..HEAD` / diffs for secrets, local paths, or unreviewed changes before running it, and never pass `--force` while a transcode or clip job is running unless explicitly approved.
  - Manual equivalent on `serv2`:
    ```bash
    cd ~/repos/forsen-vods && git pull --ff-only && make build
    sudo systemctl restart forsen-vods.service
    ```
  Always rebuild (`make build`) before restarting — templates and static assets are embedded via `go:embed`.

## Architecture invariants
- **No legacy / no fallback logic & strict repo/service boundaries:** Everything runs strictly through the unified PostgreSQL DAG queue (`job_batches`, `jobs`, `job_dependencies` via `FOR UPDATE SKIP LOCKED`, including `clips` + `cut_clip_copy`/`cut_clip_h264` clip lanes — zero `clip_jobs` legacy queue) with worker+attempt fencing, leases/heartbeats (`lease_expires_at`), cascading dependency failure/cancel, and Postgres `LISTEN/NOTIFY` (`jobs_wakeup`) wakeups. Roles live strictly in PostgreSQL (`users` + `permissions`, zero `ADMIN_TWITCH_LOGINS` env fallback). Keep `internal/db` a pure persistence layer (PK/FK joins, indexed time-window fetches, batch updates — never `±90m` SQL lateral joins or dedup heuristics); broadcast identity, split grouping, and `vod_catalog` reconciliation live strictly in `internal/ingest/dedup.go` (`BroadcastMatcher`) backed by `vod_catalog.archive_id`. Do not introduce parallel legacy queues, env-var bootstraps, or silent degraded fallbacks (e.g. zero keyless YouTube `oEmbed` fallback); require explicit config/data and return clear `jobs.NewPermanentError` vs transient errors.
- **1080p60 AV1 archival invariant:** Never silently downgrade live capture or VOD transcode below `1920x1080`. Live Twitch traffic routes through `TWITCH_PROXY_URL=socks5://127.0.0.1:1080` (`xray` -> Helsinki FI exit) to bypass regional 720p caps; VOD playback tokens omit synthetic `X-Device-Id` to avoid Twitch's 30s anti-bot slate. Archives promote atomically to 8-bit AV1 (`av1_promoted_at`, `pix_fmt=yuv420p` enforced by `ValidateAV1Probe`), generate `poster.webp` thumbnails, and delete raw H.264 sources after the 24h retention window.
- **Scratch discipline & shared media helpers:** FFmpeg/FFprobe execution and concat/probe helpers live in `internal/mediautil`, and all scratch lives strictly under `TMP_DIR=/tmp/forsen-vods` (80 GiB tmpfs: `cuts`, `transcode`, `thumbs`, `stitch`, `links`, `bench`) guarded by `storage.QuotaGuard` (`TMP_MIN_FREE_GIB=15`). Never stage media on `/`.
- **Zero-copy CUDA NVENC:** `av1_nvenc` uses `-hwaccel cuda -hwaccel_output_format cuda -vf scale_cuda=format=nv12` + `av1_metadata` BT.709 + `+write_colr`, `NVENC_PRESET=p5`, `NVENC_MULTIPASS=disabled`, `NVENC_SLOTS=0,0,0,0,1,1` (saturates both RTX 4090 & RTX 4060 Ti to 100% NVENC at ~18.5x realtime; `gpu-guard.service` automatically pauses Pearl miners when NVENC runs). Mode B (`cut_clip_h264`) uses zero-copy `scale_cuda=format=nv12 -> h264_nvenc` parallelized across `NVENC_SLOTS` with a continuous single-pass AAC audio track so clip exports also saturate both GPUs to 100% NVENC.
- **MPEG-TS PID/PSI & PTS continuity:** Twitch `.ts` streams are audio-first (`0x100=aac, 0x101=h264`). `TrimMPEGTSStreamCopy` passes `-map 0 -dn`, and `internal/transcode/mpegts_psi.go` + `mpegts_runs.go` perform full multi-packet PSI PAT/PMT reassembly and PES PTS monotonicity inspection in pure Go, splitting chunks into uniform monotonic runs across transcode, stitching, and WebP sprite generation.
- **Unified links pipeline:** Both live stream tracking (`LiveSession`) and offline VOD scans (`ExtractArchiveLinks`) share raw-1x RGB24 `(0, 0, 740, 76)` `StripLayout`, in-memory `composeContactSheetPNG` (40px black gutter + `#FFD400` row digits + 4px black separators, batched 8 rows × 2 concurrent offline, 1 row live), `VisionExtractor` (`ExtractYouTubeStrips` + `ExtractYouTubeFrameMeta`), `StripTracker`, streaming `SpanCoalescer`, and `resolveAndMirrorSegment` (with YouTube Data API v3 homoglyph/`Q` disambiguation and unavailable-video full-frame Vision fallback). Live links emit on switch / >5m hide / category exit so reopening a hidden link never creates duplicates.
- **Live chat & deterministic player:** Live broadcasts push real-time IRC chat over `/sse?topic=chat` with a smooth sub-segment offset clock. Pure zero-DOM player and chat state logic live in `web/static/js/player_core.js` and `web/static/js/chat_core.js`, tested via `node --test`.
- **Auth, RBAC, security & observability:** Viewing is public (`/`, `/vods`, `/vod/{id}`, `/links`, `/clips`, `/media/*`, `/vod/{id}/chat/*`, `/metrics`, `/api/health`, and public `/sse` viewer topics) with OpenGraph previews. Creating clips (`POST /clips`) requires Twitch OAuth2 login (rate-limited & attributed). `mod` (`/mod`) and `admin` (`/admin`, `topic=jobs,permissions`) roles are DB-backed (`users` + `permissions`, bootstrapped via `grant-role` CLI, zero env-var legacy). Mutating endpoints enforce CSRF/Origin checks and strict CSP (`script-src 'self'`). Prometheus scrapes `:8188/metrics` via `forsen_ai_api`'s monitoring stack, and Grafana serves the embedded public dashboard on `/metrics`.

## Code & workflow conventions
- **Tests first:** For bugs and features, write or update a test that reproduces the behavior, verify it fails/covers the case, implement cleanly, and pass `go vet ./... && go test -race -count=1 ./...` (plus `node --test web/static/js/*.test.mjs` / `make test` for frontend logic).
- **Always use Squirrel for SQL:** Build all PostgreSQL DML/queries (`SELECT`, `INSERT`, `UPDATE`, `DELETE`) with `github.com/Masterminds/squirrel` (`PlaceholderFormat(squirrel.Dollar)`) over `pgx/v5` — never hand-concatenate SQL strings or numbered `$N` placeholders. Only DDL migration `.sql` files and `LISTEN` session commands are exempt.
- **Consumer-side interfaces & 100% offline tests:** Define narrow interfaces in the consuming package (`internal/web`, `internal/ingest`, `internal/links`); write clean hand-written fakes and `httptest.Server` fixtures in `*_test.go` (no mock frameworks, never depend on live external APIs/Archive.org for tests to pass).
- **Explicit errors, metrics & structured logs:** Every pipeline stage exports low-cardinality Prometheus metrics (`internal/metrics`) and logs real failures at `Warn`/`Error` via `log/slog` with a consistent `"err"` key. Never swallow errors (`_ =` on a DB/IO error is a bug unless intentionally best-effort cleanup with a comment).
- **HTMX-first, zero-JS-by-default & full-site SSE:** Server-rendered Go templates + HTMX + native HTML `popover`/`commandfor` + CSS `:has()` + multiplexed `/sse?topic=...` everywhere server state can change. Do not add custom JS for filters, popovers, forms, pagination, or navigation; client JS under `web/static/js/` is strictly reserved for `player*`, `chat*`, `cutter.js`, `linkle*.js`, and `app.js`. Match BAJ VODS flat `2px` accent-border styling (no drop shadows, no grey hover fills) and never put implementation details or legacy labels in UI copy.
- **Clean edits & commits:** Edit files with dedicated edit/write tools (never scripted `sed`/`python` rewrites). Never add `Co-Authored-By` or AI attribution to commits. Never commit secrets/tokens (`.env` is gitignored).
- **Ports & live safety:** Never kill unrelated processes on busy ports — move our port instead (`METRICS_ADDR=:8188`). Verify live `serv2` state before asserting; keep restarts fast (~2s checkpoint/resume) during live broadcasts.
