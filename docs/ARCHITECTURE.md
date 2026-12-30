# `forsen-vods` (BAJ VODS) System Architecture

> **Module**: `github.com/Shiro836/forsen-vods`  
> **Stack**: Go 1.27+, PostgreSQL 17 (metadata, RBAC, and unified DAG job queue), MinIO S3, Nginx (`X-Accel-Redirect` + tmpfs `proxy_cache`), FFmpeg (zero-copy CUDA NVENC or CPU `libsvtav1`), HTMX + multiplexed SSE, Prometheus + Grafana, and optional Vision LLM / YouTube Data API v3 / JustLog.  
> **Companion Doc**: See [COMPRESSION_ANALYSIS.md](COMPRESSION_ANALYSIS.md) for codec math, encoder tuning history, and `forsen-vods bench` calibration criteria.

---

## 1. Core Engineering Principles & Non-Negotiable Invariants

1. **Idiomatic Go & Strict Acyclic Layering**: Clean package boundaries with a strictly acyclic dependency DAG, consumer-side interfaces, explicit wrapped errors (`fmt.Errorf("pkg: op: %w", err)`), structured `log/slog`, pervasive `context.Context` propagation, and deterministic graceful shutdown.
2. **Unified PostgreSQL DAG Queue (Zero Legacy Queues)**: All asynchronous media, ingest, links, and clip work runs through one PostgreSQL DAG queue (`job_batches`, `jobs`, `job_dependencies` via `FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY` wakeups, worker/attempt fencing, lease heartbeats, and cascading dependency cancellation/failure). No parallel legacy queues or silent env-var fallbacks.
3. **Squirrel-Only SQL**: Every PostgreSQL `SELECT`/`INSERT`/`UPDATE`/`DELETE` is constructed with `github.com/Masterminds/squirrel` (`PlaceholderFormat(squirrel.Dollar)`) through `internal/sqlutil` and `internal/dbtx` over `pgx/v5` (only DDL migrations and `LISTEN` session commands are exempt).
4. **Strict 1080p60 8-Bit AV1 Archival Guarantee**:
   - Live capture and VOD backfill select `VIDEO="chunked"` (source) and hard-assert `height >= 1080`; never silently downgrade to 720p/480p.
   - Optional `TWITCH_PROXY_URL` (SOCKS5) routes Twitch API/GQL/Usher/HLS traffic without affecting local Postgres/MinIO, and optional `ARCHIVE_ORG_PROXY_URLS` (comma-separated `direct` + HTTP/HTTPS/SOCKS5 proxies) adaptively stripes Archive.org backfill/unmute traffic across multiple egress IPs when single-IP egress is throttled. VOD playback token requests omit synthetic `X-Device-Id` to avoid Twitch's 30s anti-bot slate.
   - Transcoding never downscales and produces **8-bit AV1 (`pix_fmt=yuv420p`) + AAC-LC passthrough (`-c:a copy`)** packaged as CMAF fMP4 (`init.mp4` + `seg_XXXXXX.m4s`). Every promotion passes an `ffprobe` + MinIO `HEAD` verification gate before atomic DB promotion (`active_codec = 'av1'`, `av1_promoted_at`).
   - Never mix H.264 and AV1 inside a single HLS playlist; live/untranscoded archives serve `h264/playlist.m3u8` (MPEG-TS) and promoted archives atomically switch to `av1/playlist.m3u8` (CMAF fMP4).
5. **Scratch Discipline (`QuotaGuard`)**: All ephemeral media scratch lives strictly under `TMP_DIR` (`/tmp/forsen-vods` tmpfs: `cuts`, `transcode`, `thumbs`, `stitch`, `links`, `bench`) guarded by `storage.QuotaGuard` (`TMP_MIN_FREE_GIB=15`). Never stage media on the root filesystem.
6. **Two Explicit Clip Modes**: No fragile partial-GOP "smart-cut". Expose Mode A (`copy`: keyframe-snapped lossless stream copy) and Mode B (`h264`: frame-accurate 1080p zero-copy CUDA `h264_nvenc` re-encode with continuous AAC audio).
7. **HTMX-First, Zero-JS-by-Default & Full-Site SSE**: Server-rendered Go `html/template` + HTMX + native HTML `popover`/`commandfor` + CSS Anchor Positioning/`:has()` + multiplexed `/sse?topic=...`. Client JS is strictly scoped to video playback, synchronized chat replay, clip timeline selection, and lightweight shell utilities, with pure DOM-free state machines tested under Node.
8. **Public Viewing, DB-Backed RBAC & Strict Security**: All viewing, browsing, chat replay, metrics, and OpenGraph previews are public. Clip export and "My Chat" require Twitch OAuth2 login; `mod` and `admin` roles live strictly in PostgreSQL (`users` + `permissions`). Mutating routes enforce CSRF/Origin checks and strict CSP (`script-src 'self'`).

---

## 2. System Topology

```mermaid
flowchart LR
    subgraph External["External Services & Sources"]
        Twitch["Twitch (Helix / GQL / Usher HLS / IRC WS / OAuth2)"]
        ArchiveOrg["Archive.org (HLS & TS Backfill / Unmute)"]
        JustLog["JustLog (VOD Chat History)"]
        Emotes["7TV / BTTV / FFZ / Twitch Badges"]
        VisionYT["Vision LLM + YouTube Data API v3"]
        RemoteGPU["Optional Remote Transcode Workers"]
    end

    subgraph Host["Application Host"]
        Nginx["Nginx (TLS, X-Accel-Redirect, tmpfs proxy_cache)"]
        subgraph GoApp["forsen-vods (Single Go Binary, systemd)"]
            Web["internal/web (SSR, HTMX, SSE, Media Signer, OAuth2/RBAC)"]
            Jobs["internal/jobs (PG DAG Queue & Typed Worker Lanes)"]
            Ingest["internal/ingest (Poller, Live DVR, Backfill, Stitch, Unmute)"]
            Chat["internal/chat (Live IRC, Emote Mirror, JustLog, User Index)"]
            Transcode["internal/transcode (NVENC/SVT AV1, Sprites, Remote Bundles)"]
            Links["internal/links (Live & Offline Vision Contact-Sheet Tracker)"]
            Cutter["internal/cutter (Mode A Copy & Mode B NVENC Cutter)"]
            Reaper["internal/reaper (Scratch, Clips & H.264 Retention)"]
        end
        PG["PostgreSQL 17 (Metadata, RBAC, DAG Queue, LISTEN/NOTIFY)"]
        MinIO["MinIO S3 (Archives, Sprites, Chat, Emotes, Links, Clips)"]
        Tmpfs["/tmp/forsen-vods (tmpfs + QuotaGuard)"]
        GPUs["NVIDIA GPUs (Zero-Copy CUDA NVDEC / AV1 & H.264 NVENC)"]
        PromGraf["Prometheus (:8188/metrics) + Grafana (/metrics embed)"]
    end

    Browser["Viewer / Mod / Admin Browser"]

    Browser <-->|"HTTPS / HTML / HTMX / SSE / HLS / Chat / Clips"| Nginx
    Nginx <-->|"HTTP (keepalive)"| Web
    Nginx -->|"Internal /_minio_cache/ & /_minio_nocache/"| MinIO

    Twitch --> Ingest
    Twitch --> Chat
    Twitch <--> Web
    ArchiveOrg --> Ingest
    JustLog --> Chat
    Emotes --> Chat
    VisionYT --> Links
    RemoteGPU -->|"Signed AV1 tar bundle HTTPS upload"| Nginx

    Ingest <--> PG
    Ingest <--> MinIO
    Chat <--> PG
    Chat <--> MinIO
    Transcode <--> PG
    Transcode <--> MinIO
    Transcode <--> Tmpfs
    Transcode --> GPUs
    Links <--> PG
    Links <--> MinIO
    Links <--> Tmpfs
    Cutter <--> PG
    Cutter <--> MinIO
    Cutter <--> Tmpfs
    Cutter --> GPUs
    Jobs <--> PG
    Reaper <--> PG
    Reaper <--> MinIO
    Reaper <--> Tmpfs
    Web <--> PG
    Web -->|"Presign S3 GET"| MinIO
    GoApp --> PromGraf
```

---

## 3. Repository Structure, Package DAG & CLI

### 3.1 Directory Layout

```text
.
├── cmd/forsen-vods/         # CLI entrypoint & wiring (21 subcommands)
├── internal/
│   ├── config/              # Env + .env loader, embedded domain sub-configs, mode-scoped validation
│   ├── dbtx/                # Context-propagated PostgreSQL transaction helper
│   ├── sqlutil/             # Shared Squirrel Psql builder, recursive/unnest CTEs, row scanners
│   ├── db/                  # pgxpool store, embedded migrations (001..014), pure typed domain repositories
│   ├── querydsl/            # Typed analytics filter AST DSL (lexer, parser, type-checker, Squirrel SQL compiler, eval)
│   ├── events/              # In-process pub/sub bus powering /sse live updates
│   ├── metrics/             # Prometheus collectors, HTTP/SSE middleware, /metrics server
│   ├── mediautil/           # Shared FFmpeg/FFprobe runners, concat helpers, GPU worker pool, segment index
│   ├── storage/             # MinIO S3 client + tmpfs QuotaGuard
│   ├── twitch/              # Helix client, GQL client, Usher/M3U8 parser, 1080p validator
│   ├── twitchtracker/       # Cloudflare-solved (cfbrowse) TwitchTracker stream timeline & chapter resolver
│   ├── jobs/                # Unified PostgreSQL DAG queue, typed lanes, leases, cascading retry/cancel
│   ├── chat/                # Live IRC WS + SSE, 7TV/BTTV/FFZ/Twitch mirror, JustLog import/merge, uid user index
│   ├── transcode/           # Pure-Go MPEG-TS PSI/PTS run splitter, sprites, NVENC/SVT AV1 CMAF, audio patch, remote bundles
│   ├── links/               # Raw-1x RGB24 contact-sheet Vision LLM + YouTube API v3 live/offline link tracker
│   ├── linkle/              # Modular game engine, chat/emote signal computer, double-path Vision + programmatic CV frame layout/clue-hider, media clue cache & 6 game plugins
│   ├── ingest/              # Helix poller, checkpointed live HLS DVR, multi-source backfill, catalog sync, gap stitch, unmute
│   ├── cutter/              # Loopback HLS clip cutter (Mode A copy, Mode B GPU-parallel h264_nvenc)
│   ├── reaper/              # Startup/periodic cleanup of scratch dirs, expired clips, aged H.264 sources
│   └── web/                 # Go ServeMux SSR + HTMX partials, SSE, pre-compressed static assets, OAuth2/RBAC, media signer
├── web/
│   ├── embed.go             # //go:embed for templates and static assets
│   ├── templates/           # Base layout, pages (home, index, links, vod, metrics, mod, jobs, admin, games, game_play, admin_games, login, error) & partials
│   └── static/              # Page-scoped CSS (shell, catalog, watch, admin, linkle), ES module JS + Node tests, vendored hls.js/htmx
├── deploy/                  # docker-compose.postgres.yml, systemd unit, Nginx conf, Prometheus scrape, Grafana dashboard
├── docs/                    # ARCHITECTURE.md, COMPRESSION_ANALYSIS.md
└── scripts/                 # backup_db.sh, vast_backfill.py, fetch_links_golden.py
```

### 3.2 Package Dependency DAG (Strictly Acyclic)

```text
Leaf packages (zero internal deps):
  config, dbtx, mediautil, metrics, querydsl, sqlutil

Core infrastructure:
  events    -> metrics
  twitch    -> metrics
  storage   -> config, mediautil, metrics
  db        -> dbtx, sqlutil
  jobs      -> dbtx, events, metrics, sqlutil
  reaper    -> config, db, metrics, storage

Domain pipelines:
  chat      -> config, db, events, metrics, storage, twitch
  transcode -> config, db, events, jobs, mediautil, metrics, storage
  links     -> config, db, events, jobs, mediautil, metrics, storage
  linkle    -> chat, config, db, jobs, mediautil, metrics, querydsl, storage
  cutter    -> config, db, dbtx, events, jobs, mediautil, metrics, storage
  ingest    -> chat, config, db, dbtx, events, jobs, mediautil, metrics, storage, transcode, twitch, twitchtracker

Delivery & composition:
  web       -> chat, config, cutter, db, events, jobs, linkle, links, mediautil, metrics, querydsl, storage, transcode, twitch
  cmd/forsen-vods -> wires all internal packages
```

### 3.3 CLI Subcommands (`cmd/forsen-vods`)

| Subcommand | Purpose |
| --- | --- |
| `serve` | Run the full daemon: migrations (if `AUTO_MIGRATE=true`), HTTP server, Prometheus listener, Helix poller & live recorder, DAG worker pool, reaper, and metrics snapshot collector. |
| `migrate` | Apply pending embedded SQL migrations (`internal/db/migrations/`) and exit. |
| `grant-role` / `revoke-role` | Grant or revoke DB-backed `admin` or `mod` roles (`users` + `permissions`). |
| `backfill` | Import past VODs from pluggable sources (`twitch`, `archive_org`, `archive_org_hls`, `archive_org_ts`), chapters, and JustLog chat. |
| `backfill-chapters` | Backfill missing game chapters from TwitchTracker (headless/Cloudflare-solved via `cfbrowse`) for existing archives (`--archive-id`, `--limit`, `--force`, `--dry-run`). |
| `sync-catalog` | Discover and store the date-sorted external VOD source map (`vod_catalog`) in PostgreSQL for `/admin`. |
| `prepare-remote` | Resolve VOD playlists + chapters + chat into signed manifests for remote burst AV1 encoding. |
| `remote-transcode` | Standalone remote worker: download source segments, encode 8-bit AV1 CMAF + sprites + poster, verify via `ffprobe`, and stream a signed `.tar` bundle back to `serve`. |
| `stitch` | Detect and losslessly splice missing prefix/middle/tail Twitch VOD gaps (`>= 15s`), shift chapters/viewers, and merge JustLog chat. |
| `unmute-from-archive` | Losslessly replace muted AV1 CMAF audio segments from matching Archive.org HLS/TS streams. |
| `extract-links` | Scan Just Chatting (or `--full-vod`) for reacted YouTube links via Vision LLM + YouTube Data API v3. |
| `compute-link-signals` | Compute normalized chat/emote signals (`link_signals`, `link_emote_stats`, `chapter_signals`, `chapter_emote_stats`) for archives with chat (`--archive-id`, `--force`). |
| `backfill-link-views` | Fetch and store YouTube view counts for existing `archive_links` (`--all` to refresh). |
| `backfill-channel-avatars` | Fetch and mirror YouTube channel avatars to MinIO (`assets/yt/ch/<id>.jpg`). |
| `import-chat` | Import JustLog chat replay + mirror 7TV/BTTV/FFZ/Twitch emotes for an archive. |
| `index-chat-users` | Build packed per-user `uid` chat indexes (`users.idx.gz` + `users.dat`) and optionally backfill `uid` tags from JustLog. |
| `transcode` | Manually run WebP hover sprites, `poster.webp`, and 1080p60 AV1 CMAF transcode for one archive. |
| `backfill-posters` | Generate missing `640×360` `poster.webp` thumbnails for existing archives. |
| `bench` | Run `av1_nvenc` / `libsvtav1` + `libvmaf` calibration benchmarks. |
| `reap` | One-shot cleanup of expired clips, orphaned scratch dirs, and aged H.264 sources. |

---

## 4. PostgreSQL 17 Schema (`internal/db/migrations/001..014`)

PostgreSQL 17 runs in Docker (`deploy/docker-compose.postgres.yml`, `127.0.0.1:5440`, `pgcrypto` + `pg_trgm`). Timestamps are `TIMESTAMPTZ` (UTC); media offsets and durations are `BIGINT` milliseconds (`offset_ms`, `duration_ms`).

### Active Tables

| Table | Role & Key Invariants |
| --- | --- |
| `archives` | Core VOD & live recording registry. `source IN ('live','vod_backfill','external_import')`; `status IN ('recording','importing','recorded','transcoding','ready','failed')`; `active_codec IN ('h264','av1')`; `width >= 1920, height >= 1080`. Partial unique index `idx_archives_single_active_recording` enforces at most one `recording` row; `idx_archives_external_id_unique` deduplicates external imports; tracks `av1_promoted_at`, `h264_deleted_at`, `links_scan_status`, `links_scan_warning`, `muted_segments` JSONB, and `pg_trgm` title search + keyset `(started_at DESC, id DESC)` indexes. |
| `archive_chapters` | Game/title transitions per archive (`UNIQUE (archive_id, offset_ms)`), indexed for case-insensitive game filtering and `pg_trgm` search. |
| `archive_viewer_samples` | Time-series viewer counts (`PRIMARY KEY (archive_id, offset_ms)`), sampled every 15s during live streams. |
| `games` | Cached Twitch game metadata (`game_id`, `name`, `box_art_url`, `igdb_id`). |
| `emote_assets` | Content-addressed mirrored emote/badge registry (`PRIMARY KEY (provider, external_id, scale)` for `twitch`, `7tv`, `bttv`, `ffz`, `twitch_badge`). |
| `archive_links` | Auto-extracted YouTube reactions and mod-curated custom segments (`kind IN ('youtube','custom')`, `source IN ('auto','manual')`, `start_ms`/`end_ms`/`watched_ms`, `yt_duration_ms`, `yt_start_sec`, `yt_view_count`, `thumbnail_key`, `channel_avatar_key`). Indexed on `(archive_id, start_ms)`, channel/views, and `pg_trgm` across title, channel, tag, `youtube_id`, and `url`. |
| `clips` | User-requested clip exports (`format IN ('copy','h264')`, `status IN ('queued','running','ready','failed')`, `job_id` FK to `jobs`, `created_by`, `snapped_start_ms`/`snapped_end_ms`, `expires_at`). Indexed for duplicate reuse `(archive_id, start_ms, end_ms, format)` and active per-user caps. Legacy `clip_jobs` and `transcode_jobs` tables are dropped. |
| `users` | Twitch OAuth2 user profiles (`twitch_user_id UNIQUE`, `twitch_login`, `display_name`, `avatar_url`, `last_seen_at`). |
| `site_counters` | Persistent all-time integer counters (`key PRIMARY KEY`, `value`, `updated_at`) for completed full VOD downloads, download bytes, clip downloads, clips created, real video watch-time seconds (4s AV1 / 2s H.264 segments), and raw VOD page opens. |
| `permissions` | DB-backed RBAC grants (`role IN ('mod','admin')`, `status IN ('granted','denied')`, audit columns `granted_by`, `revoked_by`, `revoked_at`). |
| `vod_catalog` | Date-sorted map of discovered external/native VOD sources (`UNIQUE (source_name, external_id)`), explicitly linked to `archives` via `archive_id` FK (`ON DELETE SET NULL`), service-reconciled `disposition IN ('active','superseded','fragment')`, and multi-part `group_key` (zero fuzzy SQL heuristics). |
| `job_batches` | Logical DAG batch grouping (`name`, optional `archive_id`, `created_by`). |
| `jobs` | Unified DAG job queue (`job_type`, `payload` JSONB, `status IN ('pending','blocked','running','completed','failed','cancelled')`, `error_class IN ('transient','permanent','cascaded')`, `progress` JSONB, `worker_id`, `attempts`, `max_retries`, `timeout_seconds`, `scheduled_at`, `claimed_at`, `lease_expires_at`, `completed_at`). Trigger `notify_jobs_wakeup` issues `pg_notify('jobs_wakeup', job_type)` when rows become claimable. |
| `job_dependencies` | Directed acyclic edges `(job_id, depends_on)` enforced cycle-free on batch creation. |
| `link_signals` / `link_emote_stats` | Pure scalar per-link chat/behavioral signals (`unique_chatters`, `peak_5s_offset_ms`, `peak_clean_msgs`, `outcome`, `is_muted`) and normalized per-emote stats (`unique_users`, `share`, `lift`, `rank`) with B-tree indexes powering AST queries and game pools. |
| `chapter_signals` / `chapter_emote_stats` | Pure scalar per-chapter chat signals and normalized per-emote stats computed in the same single-pass archive chat scan as `link_signals`. |
| `frame_layouts` | Cached Vision LLM detections (`cam_pos`, `link_box`, `yt_logo` / Premium, and `giveaways` mask boxes) keyed by `(archive_id, offset_ms)` for `clue_hider` and `ForsGuesser`. |
| `linkle_games` / `linkle_daily_puzzles` / `linkle_sessions` / `linkle_turns` | Per-game visibility (`admin` / `mod` / `public`) and default AST filters, frozen UTC daily boards, optimistic-versioned game sessions, and append-only turn logs. |

---

## 5. Unified PostgreSQL DAG Job Queue (`internal/jobs/`)

`internal/jobs` replaces all legacy per-feature queues with a single durable DAG engine:

- **Worker Lanes** (configured in [cmd/forsen-vods/cmd_serve.go](file:///home/forsen/repos/forsen-vods/cmd/forsen-vods/cmd_serve.go)):
  - `vod_download` (1 worker): `download_vod` (serialized so downloads never starve ingest/links/chat)
  - `io_ingest` (2 workers): `reconcile_vod`, `stitch_gaps`, `sync_vod_catalog`, `import_chat`, `unmute_audio`, `extract_links`, `compute_link_signals`
  - `cpu_sprites` (1 worker): `generate_sprites`
  - `gpu_transcode` (1 worker): `transcode_av1`
  - `clip_copy` (`CUT_MAX_CONCURRENT_COPY`, default 4): `cut_clip_copy`
  - `clip_nvenc` (`CUT_MAX_CONCURRENT_NVENC`, default 2): `cut_clip_h264`
- **Claiming, Leases & Wakeups**: Workers claim via `FOR UPDATE SKIP LOCKED` on `idx_jobs_claimable`, wake immediately via Postgres `LISTEN jobs_wakeup` targeted by `job_type`, renew `lease_expires_at` (`DefaultLeaseDuration = 120s`) with worker+attempt fencing, and reap stale leases automatically. Startup resets orphaned `running` jobs from the same host prefix.
- **Error Classification & Cascading**: Handlers return `jobs.NewPermanentError` (fail immediately) vs. transient/unwrapped error (retry with backoff up to `max_retries`). Terminal failures or cancellations cascade downstream edges as `error_class = 'cascaded'`; `RetryJob` / `RetryBatch` revives failed jobs and resets cascaded descendants back to `blocked`.
- **Per-VOD Backfill DAG**: Multi-VOD backfills create one cohesive `job_batches` entry where each VOD gets an independent root `download_vod` job fanning out to `import_chat`, `generate_sprites -> transcode_av1 -> unmute_audio` (fast no-op when unmuted), and `extract_links`. A single VOD download failure cascades only to that VOD's downstream steps without blocking subsequent VODs; `MaxPendingH264` backpressure is enforced inside the download handler, and cancelling an unstarted `download_vod` cleans up empty `importing` archive stubs.

---

## 6. MinIO Object Layout & Wire Contracts

All durable media lives in MinIO bucket `forsen-vods`:

```text
forsen-vods/
├── archives/{archive_id}/
│   ├── h264/                          # Raw Twitch/source MPEG-TS (deleted 24h after AV1 promotion)
│   │   ├── playlist.m3u8              # EVENT while live; VOD + ENDLIST when finalized
│   │   ├── segments.json              # Unified segment index for transcoder, stitcher & cutter
│   │   └── seg_000000.ts | stitch_000000.ts ...
│   ├── av1/                           # Archival 8-bit AV1 CMAF fMP4 + AAC-LC copy
│   │   ├── init.mp4                   # Shared fMP4 init segment (av01 + mp4a + BT.709 colr)
│   │   ├── playlist.m3u8              # #EXT-X-VERSION:7, #EXT-X-MAP:URI="init.mp4", VOD
│   │   ├── segments.json              # Exact segment index for cutter & audio unmuting
│   │   └── seg_000000.m4s | stitch_000000.m4s ...
│   ├── thumbs/
│   │   ├── poster.webp                # 640×360 archive poster thumbnail
│   │   ├── thumbs.vtt                 # WebVTT cue map -> sprite_{idx:03d}.webp#xywh=...
│   │   └── sprite_000.webp ...        # 10×10 grids of 160×90 frames at 1 frame/15s
│   ├── chat/
│   │   ├── manifest.json              # Archive-pinned emote/badge lookup + chunk metadata
│   │   ├── chunk_0000.json.gz ...     # 5-minute (300,000 ms) gzipped chat message arrays (with uid tags)
│   │   ├── users.dat                  # Packed per-Twitch-user-ID gzipped message blobs (written first)
│   │   └── users.idx.gz               # Offset/length/count index mapping Twitch user_id -> users.dat range
│   ├── links/
│   │   └── custom_{uuid}.jpg          # Captured video frames for custom/unavailable link cards
│   └── clips/
│       └── {clip_id}.mp4              # Ephemeral user clips (24h TTL)
└── assets/
    ├── emotes/{provider}/{external_id}/{scale}.{ext}   # Deduplicated 7TV/BTTV/FFZ/Twitch emotes
    ├── badges/{set_id}/{version_id}/2x.png             # Deduplicated Twitch chat badges
    └── yt/
        ├── {youtube_id}.jpg                            # Mirrored YouTube video thumbnails
        └── ch/{channel_id}.jpg                         # Mirrored YouTube channel avatars
└── linkle/
    └── clues/{2hex}/{hmac64}.(jpg|m4a)                 # Private HMAC-gated derivative clue assets (404 on /media/*)
```

- **`segments.json`**: Shared schema (`internal/mediautil/segments.go`) used across H.264 MPEG-TS and AV1 CMAF fMP4 (`init_key`, `codec`, `container`, `width`, `height`, `fps`, `total_duration_ms`, and per-segment `seq`, `key`, `start_ms`, `duration_ms`, `bytes`, `discontinuity`, `muted`, `pdt`).
- **Chat chunks & `My Chat` index**: Messages use compact JSON keys (`id`, `t`, `uid`, `u`, `c`, `b`, `m`, `te`) bucketed into 5-minute gzip chunks (`Content-Encoding: gzip`). For O(1) "My Chat" lookups without scanning chunks or bloating Postgres, `users.dat` stores per-`uid` gzipped message arrays and `users.idx.gz` stores byte offsets/lengths/counts (keyed strictly by immutable Twitch `user-id`, never username).

---

## 7. Ingest, Gap Stitching & Audio Unmuting (`internal/ingest/`, `internal/twitch/`)

### 7.1 Archive Lifecycle

```mermaid
stateDiagram-v2
    [*] --> recording : Live stream detected + 1080p source verified
    [*] --> importing : Backfill / remote transcode pre-registered
    recording --> recording : Token refresh, restart checkpoint/resume, or DC <5m grace
    recording --> recorded : Offline >5m grace; finalize VOD, seal chat, enqueue post-stream DAG
    importing --> recorded : Source segments downloaded
    importing --> ready : Remote AV1 tar bundle imported & verified
    importing --> failed : Source unavailable or fatal ingest error
    recording --> failed : Unrecoverable fatal error
    recorded --> transcoding : transcode_av1 job claimed
    transcoding --> ready : Sprites, 8-bit AV1, ffprobe 1080p & HEAD checks pass; atomic switch to av1
    transcoding --> failed : Unrecoverable transcode/verification failure
    failed --> recorded : Admin retry
    ready --> [*]
```

### 7.2 Live DVR Recorder (`live_loop.go`, `live_session.go`, `live_checkpoint.go`, `poller.go`)
- **Poller**: Uses Twitch App token (`client_credentials`) on `POLLER_INTERVAL_SEC=15`, anchoring `archive_chapters` and `archive_viewer_samples` to the recorder's authoritative `recorded_ms` clock.
- **Turbo & 1080p Enforcement**: Verifies active Turbo (`currentUser.hasTurbo` + valid non-forbidden `user_id > 0` token + live playlist `twitch-stitched-ad` detection) and hard-asserts `VIDEO="chunked"` with `height >= 1080`.
- **Zero-Remux Capture & Fast Restart Recovery**: Streams committed `.ts` segments straight to MinIO (skipping `#EXT-X-TWITCH-PREFETCH`), persists `playlist.m3u8` + `segments.json` + checkpoint state, proactively refreshes tokens 2m before expiry, survives streamer disconnects up to `DISCONNECT_GRACE_SEC=300`, and resumes seamlessly across ~2s daemon restarts without fragmenting the archive.
- **Post-Stream DAG**: On stream end, enqueues `reconcile_vod` (link `twitch_vod_id`), `stitch_gaps`, `import_chat` (re-sync chat from JustLog against finalized segment ID3/PDT timelines), `generate_sprites -> transcode_av1`, and `extract_links`.

### 7.3 Multi-Source Backfill, Catalog Sync, Gap Stitch & Unmute
- **Pluggable Sources (`source_*.go`)**: Supports `twitch` (Helix/GQL/Usher), `archive_org` (composite), `archive_org_hls` (automatically upgrading `-muted.ts` to unmuted `.ts` siblings whenever present in item metadata), and `archive_org_ts` (monolithic `.ts` fallback and byte-range unmute source).
- **VOD Catalog Sync & Broadcast Deduplication (`catalog_sync.go`, `dedup.go`)**: Discovers external/native VODs into `vod_catalog` and reconciles them in the service layer via `BroadcastMatcher` (exact external/stream IDs, hard `twitch_vod_id` identity boundaries, ad-truncated duration guards, sequential split part grouping, and true interval overlap — never fuzzy `±90m` SQL proximity).
- **TwitchTracker Chapter Fallback (`internal/twitchtracker/`, `chapter_backfill.go`)**: When Twitch GQL/enrichment yields no chapters for an archive, `ingest` resolves the matching broadcast on TwitchTracker (decoding its embedded `#ecs` timeline JSON) and maps game/title transitions onto the archive clock. `cfbrowse` clears TwitchTracker's Cloudflare managed challenge in headed Chrome (auto-starting a private Xvfb server when `DISPLAY` is unset); `TWITCHTRACKER_ENABLED`, `TWITCHTRACKER_CHROME_BIN`, and `TWITCHTRACKER_SOLVE_TIMEOUT_SEC` tune the fetcher. Chapters are enriched with Helix game box art and persisted atomically via `ReplaceArchiveChapters`.
- **Lossless Gap Stitcher (`stitch.go`, `stitch_trim.go`)**: Detects `>= 15s` prefix/middle/tail gaps using live PDT timestamps, splices missing Twitch VOD segments as `stitch_XXXXXX.ts` (`TrimMPEGTSStreamCopy` with `-map 0 -dn -c copy` to preserve audio-first PIDs), never overwrites unmuted live segments, shifts `archive_chapters` and `archive_viewer_samples` across all prefix & middle `OffsetShifts`, and merges JustLog chat with boundary deduplication.
- **Targeted Audio Unmuting (`unmute.go`, `unmute_ts.go`, `internal/transcode/cmaf_audio_patch.go`)**: Matches muted windows on promoted AV1 CMAF archives against unmuted Archive.org HLS or monolithic `.ts` sources (calibrating post-ad in-band ID3v2.4 `TDEN` + PES PTS anchors to handle uploader clock skew and pre-roll ad discontinuities), remuxes only the affected audio tracks into `stitch_XXXXXX.m4s` without re-encoding AV1 video, and updates `playlist.m3u8`, `segments.json`, and `muted_segments` atomically.

---

## 8. Chat Replay, Emote Mirroring & User Index (`internal/chat/`)

- **Live Chat (`live_ws.go`, `live_recorder.go`, `live_flush.go`, `live_sse.go`)**: Anonymous Twitch IRC WebSocket (`twitch.tv/tags`, `twitch.tv/commands`) timestamps messages against a smooth sub-segment live offset clock, broadcasts live messages immediately over `/sse?topic=chat` for real-time playback, flushes the active 5-min gzip chunk every `20s`, resumes active chunk/manifest state cleanly across daemon restarts, and builds `users.dat` + `users.idx.gz` on finalize.
- **VOD Chat Import & Merge (`justlog.go`, `vod_import.go`, `merge.go`, `merge_justlog.go`)**: Imports historical VOD chat from one or more configured JustLog mirrors (`JUSTLOG_BASE_URL`, comma-separated — e.g. `logs.ivr.fi`, `logs.susgee.dev`, `logs.spanix.team`, avoiding Twitch GQL Kasada blocks) with automatic day-level failover and targeted empty-chunk gap-filling from secondary mirrors, merges stitched gap windows cleanly, and builds the per-user `uid` index automatically on every ingest path.
- **Emote & Badge Mirroring (`emote_mirror.go`, `emote_providers.go`)**: Snapshots Twitch badges + 7TV/BTTV/FFZ channel & global sets (plus lazily encountered Twitch native emotes), deduplicating assets in `emote_assets` + MinIO `assets/` and freezing per-archive lookup maps in `chat/manifest.json`.

---

## 9. Post-Stream Transcoding, Sprites & Remote Encoding (`internal/transcode/`)

- **Pure-Go MPEG-TS Inspection (`mpegts_psi.go`, `mpegts_runs.go`)**: Performs full multi-packet PSI PAT/PMT reassembly and PES PTS monotonicity checks in pure Go, splitting chunks into uniform monotonic runs and skipping trailing OBS audio-only `.ts` segments (`NoVideo: true`) across transcoding, stitching, and sprite generation.
- **WebP Hover Sprites & Poster (`sprites.go`, `sprites_render.go`)**: Generates `160×90` `10×10` WebP sprite sheets (`fps=1/15`, 25 min/sheet), `thumbs.vtt`, and `640×360` `poster.webp` in bounded tmpfs batches using CUDA NVDEC.
- **Zero-Copy CUDA 8-Bit AV1 CMAF (`av1_encoder.go`, `av1_pipeline.go`, `cmaf_playlist.go`)**:
  - Default `TRANSCODE_ENCODER=nvenc` runs parallel chunks across configured `NVENC_SLOTS` using `-hwaccel cuda -hwaccel_output_format cuda -vf scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv` -> `av1_nvenc` (`p5`, `hq`, `multipass=disabled`, `cq=40`, `-spatial-aq 1 -temporal-aq 1 -rc-lookahead 32 -b_ref_mode middle -g 240 -forced-idr 1`), `-bsf:v av1_metadata=...` (BT.709), `-c:a copy`, and `-movflags +faststart+write_colr`.
  - Optional CPU `libsvtav1` profile remains available via `TRANSCODE_ENCODER=svtav1` with chapter-adaptive CRF (`react`/`game_2d`/`game_3d`).
  - **Mandatory Promotion Gate (`ffprobe.go`)**: Verifies `av1`, `pix_fmt=yuv420p`, `aac`, `>=1920x1080` matching source dimensions, duration parity, and MinIO `HEAD` on `playlist.m3u8` + `segments.json` before atomic DB promotion (`active_codec='av1'`, `av1_promoted_at=NOW()`). Raw H.264 segments are reaped after `H264_RETENTION_HOURS=24`.
- **Remote Burst Transcoding (`remote.go`, `remote_import.go`, `remote_token.go`, `scripts/vast_backfill.py`)**: `prepare-remote` resolves playlists/chat and mints per-archive HMAC upload tokens; remote GPU workers run `remote-transcode` and stream a verified AV1+sprites+poster `.tar` bundle to `POST /api/internal/archives/{id}/av1-bundle`, which verifies, unpacks to MinIO under a per-archive lock, promotes the archive, and triggers post-import link extraction.

---

## 10. Unified YouTube Reaction Links Pipeline (`internal/links/`)

Live stream tracking (`LiveSession`) and offline VOD scans (`ExtractArchiveLinks`) share one core pipeline:

1. **Raw-1x Top-Chrome Contact Sheets (`contact_sheet.go`, `scan_chunk.go`)**: Crops raw 1x RGB24 `(0, 0, 740, 76)` at `0.5 fps` keyframes covering the 1080p Chrome URL bar and tab title (zero upscaling). L1 RGB diff gating (`frameDiffThreshold = 2.5` + 30s periodic re-checks) selects candidate frames and stacks 1–8 rows vertically in memory with a 40px black gutter, `#FFD400` bitmap row digits, and 4px separators.
2. **Vision LLM Extraction (`vision.go`)**: Sends contact sheets (batched 8 rows × 2 concurrent offline; 1 row live) with strict `json_schema`, `enable_thinking: false`, and 1-char-per-element `youtube_id_chars` arrays to eliminate BPE character drops.
3. **Coalescing & Switch Emission (`strip_tracker.go`, `coalesce.go`, `live.go`)**: Tracks presence (`minPresence=4s`, `hideMergeWindow=5m`). Live sessions emit and push `links.updated` on video switch, >5m hide, category exit, or stream end so hiding/reopening never creates duplicates; post-stream scans atomically replace `source='auto'` rows while preserving mod `source='manual'` segments.
4. **Resolution & Mirroring (`youtube_resolver.go`, `homoglyphs.go`, `avatar_backfill.go`, `frame_capture.go`)**: Requires `YOUTUBE_API_KEY` (no keyless `oEmbed` fallback); batches YouTube Data API v3 lookups (50 IDs/req) with BFS homoglyph expansion (`I`/`l`/`1`, `O`/`0`/`Q`, `U`/`J`, `j`/`i`, `V`/`y`, `_`→`__` collapse recovery), homoglyph-normalized post-resolution Levenshtein merging, full-frame Vision fallback for genuinely unavailable/private videos, and mirrors video thumbnails (`assets/yt/<id>.jpg`) and channel avatars (`assets/yt/ch/<id>.jpg`) to MinIO.

---

## 11. VOD Clip Cutter (`internal/cutter/`)

Operates identically on live H.264 MPEG-TS and archived AV1 CMAF fMP4 via `segments.json` and a per-job loopback HTTP HLS server (`loopback.go` serving `/init.mp4`, `/seg/<n>.m4s`, `/seg/<n>.ts`):

- **Mode A (`copy`, lane `clip_copy`)**: Keyframe-snapped lossless MP4 remux (`-use_editlist 1 -movflags +faststart`, snapping start cleanly to segment boundary without stripping pre-roll).
- **Mode B (`h264`, lane `clip_nvenc`)**: Frame-accurate full-1080p zero-copy CUDA `scale_cuda=format=nv12 -> h264_nvenc` parallelized across `NVENC_SLOTS` on exact segment boundaries with a continuous single-pass AAC-LC audio track.
- **Safety & Retention**: Unlimited duration by default (`CUT_MAX_DURATION_*=0`), guarded by `QuotaGuard`, per-user rate limits (`5/min`) and active clip caps (`3`), duplicate clip reuse, and 24h expiry reaped from MinIO + PostgreSQL.

---

## 12. Web Server, HTMX/SSE UI & Nginx Delivery (`internal/web/`, `web/`, `deploy/`)

### 12.1 Route Surface (`internal/web/server.go`)

| Access Tier | Key Endpoints |
| --- | --- |
| **Public Viewing** | `GET /` (Home: Latest Links, Recent Games, Recent Streams), `GET /vods` + `/vods/partials/games`, `GET /links` + `/links/partials/channels`, `GET /vod/{id}` + header/chapters/links/clips partials, `GET /vod/{id}/download`, `GET /vod/{id}/chat/{chunk}`, `GET /clips/{id}` + `/clips/{id}/download`, `GET /media/{key...}`, `GET /metrics`, `GET /api/health`, `GET /partials/live-banner`, `GET /static/{path...}`, public `/sse` topics (`live`, `archives`, `links`, `clips`, `chat`, `metrics`). |
| **Twitch Login** | `GET /login`, `GET /auth/twitch/login`, `GET /auth/twitch/callback`, `POST /auth/logout`, `POST /clips`, `GET /vod/{id}/chat/mine` (served via cached `users.idx.gz` + byte-range `users.dat` fetch, or live recorder memory while recording). |
| **Mod (`mod` or `admin`)** | `GET /mod` + partials, `POST /mod/links/{id}/dismiss\|rescan`, `POST /mod/segments` + `/{id}/edit\|delete`, read-only `GET /jobs`, `GET /jobs/batch/{id}`, `GET /api/batches*`. |
| **Admin Only** | `GET /admin` + partials, `GET /admin/games`, `POST /admin/games/ast-preview`, `POST /admin/games/{slug}/config`, `POST /admin/games/signals/backfill`, `POST /admin/permissions/grant\|revoke`, `POST /admin/backfill` + `/sync`, `POST /admin/stitch*`, `POST /admin/unmute`, `POST /admin/transcode/{id}/retry`, `POST /admin/archives/{id}/title\|delete\|import-chat\|extract-links\|unmute`, `POST /jobs/batch/{id}/retry\|cancel`, `POST /jobs/{id}/retry\|cancel`, admin `/sse` topics (`jobs`, `permissions`). |
| **Visibility-Gated Games** | `GET /games`, `GET /games/{slug}`, `POST /games/{slug}/sessions`, `POST /games/{slug}/sessions/{id}/turn`, `GET /games/asset/{token}` — access controlled per game via `linkle_games.visibility` (`admin` by default, promotable to `mod` or `public` from `/admin/games`). |
| **Internal Signed** | `POST /api/internal/archives/{id}/av1-bundle` (per-archive HMAC bearer token, streaming upload). |

### 12.2 Middleware, Static Assets & Nginx `X-Accel-Redirect`
- **Middleware chain**: Prometheus metrics → panic recovery → structured request logging → AI/scraper bot guard (`internal/web/bots.go`) → security headers (strict CSP `script-src 'self'`, `Referrer-Policy: strict-origin-when-cross-origin`, `X-Robots-Tag`) → body size limit → CSRF/Origin check → ETag middleware (normalizing weak `W/` tags).
- **Scraper & Bot Protection**: Multi-layer defense via `GET /robots.txt` (AI opt-out + download/facet crawl-trap disallows while preserving OpenGraph unfurlers), Nginx edge UA blocking (`$vods_block_bot` sitewide + `$vods_block_dl_bot` on downloads) and per-IP `limit_conn`/`limit_req` (`429`), Go `botGuardMiddleware` + `X-Robots-Tag` headers, and `rel="nofollow noopener"` on download links.
- **Pre-compressed static assets (`static_assets.go`)**: Embedded CSS/JS/images pre-compressed with Brotli and Gzip in memory, with transitive ES-module `./*.js` import rewriting to `?v=<hash>` for immutable caching.
- **Media delivery (`media.go`, `deploy/nginx-vods.forsen.fun.conf`)**: Strict allowlist regexes (`archives/{uuid}/(h264|av1|thumbs|chat|links)/...`, `assets/(emotes|badges|yt)/...`) sign short-lived MinIO presigned GET URLs and hand off via `X-Accel-Redirect` to Nginx internal locations:
  - `/_minio_cache/`: tmpfs `proxy_cache` (`12g`, keyed on `"$cache_ver:$uri"` using an optional server-signed `/v<unix>_<hmac>/` prefix while stripping rotating SigV4 query args) for immutable `.m4s`, `.ts`, `init.mp4`, sprites, posters, emotes, thumbnails, and sealed chat chunks.
  - `/_minio_nocache/`: bypasses cache for live/mutable playlists, active live chat tail chunks, and clip downloads.
  - Keepalive upstream pools (`64` conns) to both Go and MinIO; streaming endpoints (`/sse`, `/vod/{id}/download`, `/av1-bundle`) disable buffering and gzip.

### 12.3 Frontend Modules (`web/templates/`, `web/static/`)
- **Catalogs & Filters**: 0-JS HTMX + native `popover="auto"` + `commandfor` + CSS Anchor Positioning + `:has()` + canonical `HX-Push-Url`. Outer `#*-catalog` swaps update filters/chips/grid; inner `#*-grid-partial` swaps keep search focus intact and prevent SSE updates from closing open popovers.
- **Watch Page ES Modules**:
  - `player_core.js` / `chat_core.js` / `player_storage.js` / `vod_shared.js`: Pure, DOM-free deterministic FSMs (autoplay lifecycle, keyboard/focus routing, single authoritative `vod:seeked`, Option C zoomed link segment focus mode, controls visibility FSM, live SSE chat release & scroll-anchor preservation, localStorage resume LRU) tested via `node --test`.
  - Thin browser adapters (`player.js`, `player_hls.js`, `player_controls.js`, `player_segments.js`, `player_timeline.js`, `player_vtt.js`, `player_sse.js`, `player_stats.js`, `chat.js`, `chat_render.js`, `chat_ui.js`, `chat_mychat.js`, `cutter.js`, `app.js`).
- **Games Engine ES Modules**: `linkle_core.js` (pure DOM-free date-slider, WireGrid, EmoteKeypad, OrderList, clue-tab, drop-target, and `TurnEffect` diff helpers tested via `node --test`), `linkle_fx.js` (compositor-only WAAPI + FLIP/`moveBefore` animations), and `linkle.js` (stateful in-place JSON arena controller with persistent `<audio>`, live SVG Bézier wiring + pointer drag, and Rankle drag/FLIP reordering) paired with `@layer`-scoped `web/static/css/linkle.css`.

---

## 13. Observability, Reaper & Graceful Shutdown

- **Metrics (`internal/metrics/`)**: Dedicated Prometheus listener (`METRICS_ADDR=:8188`) exporting HTTP request metrics (excluding multi-GB download/upload streaming routes from latency histograms), `pgxpool` stats, deduplicated online visitor gauges (`baj_vods_online_visitors{auth="twitch"|"guest"}`) and active SSE tab/topic counts, live recorder telemetry, tmpfs headroom, and 15s DB snapshot gauges (`PublicStats`, including active Twitch users and persistent `site_counters` all-time totals). Grafana renders the public dashboard embedded on `/metrics`.
- **Health (`GET /api/health`)**: Cached 5s JSON probe checking DB ping, MinIO bucket access, tmpfs free GiB vs. `TMP_MIN_FREE_GIB`, live recorder state, and running transcode/clip counts (used by deployment checks to avoid restarting during active jobs).
- **Reaper (`internal/reaper/`)**: Sweeps leftover scratch directories on startup before workers begin, and runs periodically to remove expired `clips` (MinIO + DB), orphaned scratch subdirs, and aged H.264 sources past `H264_RETENTION_HOURS`.
- **Deterministic Graceful Shutdown (`SIGINT`/`SIGTERM`, 40s budget)**:
  1. Stop accepting new admin/pipeline triggers and close `events.Bus` so long-lived `/sse` streams exit cleanly before HTTP drain.
  2. Gracefully shut down HTTP server (5s) and metrics server (5s).
  3. Cancel daemon context so live HLS/chat recorders checkpoint active segments/chunks/manifests to MinIO and DAG workers cancel cleanly, waiting up to 35s for worker drain.
  4. Close the PostgreSQL pool and exit.
