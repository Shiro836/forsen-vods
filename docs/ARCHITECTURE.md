# `forsen-vods` System Architecture

> **Module**: `github.com/Shiro836/forsen-vods`  
> **Runtime Host**: `serv2` (`forsenXD`) — AMD EPYC 7K62 (48C/96T), 188 GiB RAM, RTX 4090 (48 GB, 2× NVENC) + RTX 4060 Ti (16 GB, 1× NVENC), Go `1.27.4`, FFmpeg `9.0.2` (`libsvtav1`), PostgreSQL `17` (Docker, `127.0.0.1:5440`), MinIO (`127.0.0.1:9000`, bucket `forsen-vods`, ~8.7 TB free on `/data1..3`), Nginx (`vods.forsen.fun` + Certbot TLS, Go backend on `127.0.0.1:8180`).  
> **Companion Doc**: See [COMPRESSION_ANALYSIS.md](COMPRESSION_ANALYSIS.md) for codec math, SVT-AV1 parameters, and `forsen-vods bench` calibration criteria.

---

## 1. Core Engineering Philosophy & Non-Negotiable Invariants

Every subsystem and contributor MUST uphold these invariants without exception:

1. **Idiomatic, Boring, Stable Go**: Clean package boundaries with a strict acyclic dependency DAG, explicit error handling (`fmt.Errorf("...: %w", err)`), pervasive `context.Context` cancellation, deterministic state machines, and graceful shutdown.
2. **Strict Ad-Free Capture (`turbo == true && hide_ads == true`)**: On live Twitch `PlaybackAccessToken` acquisition, parse the token JSON payload and hard-assert `turbo == true && hide_ads == true`. If violated (e.g., expired/invalid Turbo OAuth token), log at `ERROR` level, set `has_ad_warning = true`, and **refuse to silently record ads** (retry with backoff while alerting loudly).
3. **Strict 1080p Source Guarantee (No Silent Downgrade)**:
   - Both live HLS recording and VOD backfill MUST select the `VIDEO="chunked"` (source) variant from `#EXT-X-STREAM-INF` **AND** assert `height >= 1080` (e.g., `1920x1080`). Never silently fall back to `720p`, `480p`, or `audio_only`; fail and retry with loud error logging if Twitch omits a `>=1080p` source variant.
   - Persist exact `width`, `height`, and `fps` on `archives` in PostgreSQL.
   - Neither post-stream SVT-AV1 transcoding nor Mode B NVENC H.264 clip export may downscale. Before atomically promoting `active_codec = 'av1'`, `ffprobe` MUST verify the packaged AV1 stream matches source `width`/`height` (`>= 1080p`).
4. **Never Mix H.264 and AV1 in One Playlist**: Do **not** splice H.264 and AV1 segments in a single `.m3u8` via `#EXT-X-DISCONTINUITY`. Live/untranscoded archives serve `archives/{id}/h264/playlist.m3u8` (MPEG-TS); post-stream transcoded archives atomically switch `active_codec = 'av1'` to serve `archives/{id}/av1/playlist.m3u8` (CMAF fMP4).
5. **Two Explicit, Rock-Solid Clip Cut Modes (No Fragile "Smart-Cut")**: Never attempt partial-GOP binary stitching or re-encoded head/tail splicing. Expose:
   - **Mode A (`copy`)**: Instant keyframe-snapped stream copy (MP4, `+faststart`).
   - **Mode B (`h264`)**: Frame-accurate full-1080p Ada `h264_nvenc` re-encode (MP4, `yuv420p`, AAC 192k, `+faststart`).
6. **Preserve Source AAC-LC (`-c:a copy`)**: Never encode Opus into CMAF fMP4 (broken in Firefox MSE). Always passthrough source AAC-LC during archival transcoding.
7. **Zero Staging on Root Filesystem (`/`)**: `/` on `serv2` has only ~84 GiB free. All ephemeral scratch MUST live under `/tmp/forsen-vods` (80 GiB `tmpfs`) guarded by a strict `statfs` free-space check (hard-abort new scratch jobs if `< 15 GiB` free). Stream finalized segments and chunks directly to MinIO (`127.0.0.1:9000`).
8. **SSR-First Frontend**: Go `html/template` + HTMX 2.x for all pages, lists, filters, clip job polling, and status views. Minimal vanilla ES modules + vendored `hls.js` ONLY for the video player, chapter markers, hover WebP scrub sprites, A/B clip handles, and 60fps windowed chat replay.

---

## 2. System Topology

```mermaid
flowchart LR
    subgraph Twitch["Twitch & Emote Providers"]
        Helix["Helix API (Streams / Videos / Games)"]
        GQL["Twitch GQL (PlaybackAccessToken / Chapters / VOD Chat)"]
        Usher["Usher + Edge HLS CDN (1080p60 Source)"]
        IRC["IRC WebSocket (justinfan + Tags)"]
        Emotes["7TV / BTTV / FFZ / Twitch Badges"]
    end

    subgraph Serv2["serv2 (forsenXD)"]
        Nginx["Nginx (vods.forsen.fun, TLS, X-Accel-Redirect, proxy_cache)"]
        subgraph GoApp["forsen-vods (Single Go Binary, systemd)"]
            Web["internal/web (SSR + HTMX + Media Signer)"]
            Ingest["internal/ingest (Poller + Live HLS + Backfill)"]
            Chat["internal/chat (IRC + Emote Mirror + 5m Chunks)"]
            Transcode["internal/transcode (Sprites + Chunked SVT-AV1)"]
            Cutter["internal/cutter (Mode A Copy / Mode B NVENC)"]
        end
        PG["PostgreSQL 17 (Docker, 127.0.0.1:5440)"]
        MinIO["MinIO S3 (127.0.0.1:9000, bucket: forsen-vods, 8.7 TB NVMe)"]
        Tmpfs["/tmp/forsen-vods (80 GiB tmpfs, >=15 GiB guard)"]
        GPUs["RTX 4090 + RTX 4060 Ti (Mode B NVENC + NVDEC Sprites)"]
    end

    Browser["Viewer Browser (HTMX + hls.js)"]

    Browser <-->|"HTTPS / HTML / HLS / Chat / Clips"| Nginx
    Nginx <-->|"HTTP 127.0.0.1:8180"| Web
    Nginx -->|"Internal /_minio_cache/ & /_minio_nocache/"| MinIO

    Helix --> Ingest
    GQL --> Ingest
    Usher --> Ingest
    IRC --> Chat
    Emotes --> Chat

    Ingest --> PG
    Ingest --> MinIO
    Chat --> PG
    Chat --> MinIO
    Transcode <--> PG
    Transcode <--> MinIO
    Transcode <--> Tmpfs
    Transcode -->|"NVDEC Sprites"| GPUs
    Cutter <--> PG
    Cutter <--> MinIO
    Cutter <--> Tmpfs
    Cutter -->|"Mode B h264_nvenc"| GPUs
    Web <--> PG
    Web -->|"Presign S3 GET"| MinIO
```

---

## 3. Repository Directory & Package Structure

```text
/home/forsen/repos/forsen_streams/
├── cmd/
│   └── forsen-vods/
│       └── main.go                  # CLI router: serve, migrate, backfill, transcode, bench, reap
├── docs/
│   ├── ARCHITECTURE.md              # This document
│   └── COMPRESSION_ANALYSIS.md      # Codec benchmarks, SVT-AV1 tuning, neural codec analysis
├── migrations/
│   └── 001_init.sql                 # Embedded via //go:embed in internal/db
├── internal/
│   ├── config/                      # Env parsing, strict validation, defaults (zero globals)
│   ├── db/                          # pgxpool wrapper, embedded SQL migrations, typed queries/models
│   ├── storage/                     # MinIO S3 client (streaming Put/Get, Head, DeletePrefix, Presign) + tmpfs QuotaGuard
│   ├── twitch/                      # Helix client (App token), GQL client (Turbo token + assertions), Usher/M3U8 parser, 1080p validator
│   ├── ingest/                      # Helix Poller, Live HLS Recorder, VOD Backfill Worker, Archive lifecycle transitions
│   ├── chat/                        # IRC WS client, 7TV/BTTV/FFZ/Badge mirror, 5-min gzip chunk writer, VOD chat importer
│   ├── transcode/                   # Worker queue, NVDEC WebP sprite generator, chapter-adaptive chunked SVT-AV1, CMAF fMP4 packager, ffprobe verifier, bench runner
│   ├── cutter/                      # Unified segments.json resolver, Mode A copy, Mode B NVENC round-robin, semaphores, clip reaper
│   └── web/                         # net/http Go 1.22+ ServeMux router, html/template SSR, HTMX partials, X-Accel-Redirect signer, health/metrics
├── web/
│   ├── templates/                   # Embedded Go html/template files (base, index, vod, clips, partials/*)
│   └── static/                      # Embedded static assets (style.css, htmx.min.js, hls.min.js, player.js, chat.js, cutter.js)
├── deploy/
│   ├── docker-compose.postgres.yml  # Dedicated PostgreSQL 17 on 127.0.0.1:5440
│   ├── forsen-vods.service          # systemd unit for Go binary
│   └── nginx-vods.forsen.fun.conf   # Nginx site config with X-Accel-Redirect & proxy_cache
├── .env.example                     # Complete config reference (placeholders only)
├── .gitignore
├── go.mod
└── go.sum
```

### Package Dependency DAG (Strictly Acyclic)

```text
config (no internal deps)
  ▲
  ├── storage (depends on: config)
  ├── db      (depends on: config)
  ├── twitch  (depends on: config)
  │
  ├── chat      (depends on: config, db, storage, twitch)
  ├── ingest    (depends on: config, db, storage, twitch, chat)
  ├── transcode (depends on: config, db, storage)
  ├── cutter    (depends on: config, db, storage)
  └── web       (depends on: config, db, storage, ingest, cutter)
        ▲
        └── cmd/forsen-vods (wires all packages, handles OS signals & subcommands)
```

### CLI Subcommands (`cmd/forsen-vods`)

| Subcommand | Purpose |
| :--- | :--- |
| `forsen-vods serve` | Runs the full daemon: applies migrations (if `AUTO_MIGRATE=true`), starts HTTP server, Helix poller + live recorder, chat recorder, transcode worker, clip worker, and orphan scratch/clip reaper. |
| `forsen-vods migrate` | Runs pending SQL migrations in `migrations/` against PostgreSQL and exits. |
| `forsen-vods backfill [--vod-id <id> \| --limit N]` | Backfills past Twitch archive VODs (video segments, muted flags, chapters, chat replay, emotes) into MinIO & PostgreSQL, enqueuing post-stream processing. |
| `forsen-vods transcode --archive-id <id>` | Manually triggers or retries thumbnail sprite + chapter-adaptive SVT-AV1 transcoding for one archive. |
| `forsen-vods bench --samples <dir> [...]` | Runs the `serv2` empirical SVT-AV1 vs `av1_nvenc` + `libvmaf` calibration suite described in [COMPRESSION_ANALYSIS.md](COMPRESSION_ANALYSIS.md). |
| `forsen-vods reap` | One-shot cleanup of expired `clip_jobs`, orphaned `/tmp/forsen-vods` directories, and eligible post-AV1 H.264 sources. |

---

## 4. PostgreSQL 17 Schema (`migrations/001_init.sql`)

PostgreSQL 17 runs in a dedicated Docker container bound strictly to `127.0.0.1:5440`. All timestamps are `TIMESTAMPTZ` (UTC); all media offsets and durations are `BIGINT` milliseconds (`offset_ms`, `duration_ms`) to prevent floating-point drift.

```sql
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Core VOD / Live Archive Registry
CREATE TABLE archives (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    twitch_stream_id    TEXT UNIQUE,                         -- Helix stream ID (set for live captures)
    twitch_vod_id       TEXT UNIQUE,                         -- Helix video ID (linked post-stream or via backfill)
    source              TEXT NOT NULL CHECK (source IN ('live', 'vod_backfill')),
    status              TEXT NOT NULL CHECK (status IN ('recording', 'recorded', 'transcoding', 'ready', 'failed')),
    active_codec        TEXT NOT NULL CHECK (active_codec IN ('h264', 'av1')),
    title               TEXT NOT NULL DEFAULT '',
    width               INTEGER NOT NULL CHECK (width >= 1920),
    height              INTEGER NOT NULL CHECK (height >= 1080),
    fps                 NUMERIC(6,3) NOT NULL CHECK (fps > 0),
    started_at          TIMESTAMPTZ NOT NULL,
    ended_at            TIMESTAMPTZ,
    duration_ms         BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    source_size_bytes   BIGINT NOT NULL DEFAULT 0 CHECK (source_size_bytes >= 0),
    archived_size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (archived_size_bytes >= 0),
    hls_h264_key        TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/h264/playlist.m3u8
    hls_av1_key         TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/av1/playlist.m3u8
    segment_index_key   TEXT NOT NULL DEFAULT '',            -- Active segments.json key for cutter
    thumbs_vtt_key      TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/thumbs/thumbs.vtt
    emote_manifest_key  TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/chat/manifest.json
    chat_chunk_count    INTEGER NOT NULL DEFAULT 0 CHECK (chat_chunk_count >= 0),
    muted_segments      JSONB NOT NULL DEFAULT '[]'::jsonb,  -- [{"offset_ms":..., "duration_ms":...}]
    has_ad_warning      BOOLEAN NOT NULL DEFAULT FALSE,
    h264_deleted_at     TIMESTAMPTZ,                         -- Populated if raw H.264 cleaned after AV1 verification
    error_message       TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Enforce at most ONE active live recording at a time
CREATE UNIQUE INDEX idx_archives_single_active_recording
    ON archives ((1))
    WHERE status = 'recording';

CREATE INDEX idx_archives_started_at_desc ON archives (started_at DESC);
CREATE INDEX idx_archives_status ON archives (status);

-- 2. Stream Chapters (Game / Title Transitions)
CREATE TABLE archive_chapters (
    id          BIGSERIAL PRIMARY KEY,
    archive_id  UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    offset_ms   BIGINT NOT NULL CHECK (offset_ms >= 0),
    duration_ms BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    game_id     TEXT NOT NULL DEFAULT '',
    game_name   TEXT NOT NULL DEFAULT '',
    title       TEXT NOT NULL DEFAULT '',
    box_art_url TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (archive_id, offset_ms)
);

CREATE INDEX idx_archive_chapters_archive_offset ON archive_chapters (archive_id, offset_ms);
CREATE INDEX idx_archive_chapters_game_id ON archive_chapters (game_id);

-- 3. Time-Series Viewer Counts (Sampled every 15s during live)
CREATE TABLE archive_viewer_samples (
    archive_id   UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    offset_ms    BIGINT NOT NULL CHECK (offset_ms >= 0),
    viewer_count INTEGER NOT NULL CHECK (viewer_count >= 0),
    PRIMARY KEY (archive_id, offset_ms)
);

-- 4. Twitch Game Metadata Cache
CREATE TABLE games (
    game_id     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    box_art_url TEXT NOT NULL DEFAULT '',
    igdb_id     TEXT NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Deduplicated Emote & Badge Asset Mirror Registry
CREATE TABLE emote_assets (
    provider     TEXT NOT NULL CHECK (provider IN ('twitch', '7tv', 'bttv', 'ffz', 'twitch_badge')),
    external_id  TEXT NOT NULL,                              -- Emote ID or "{set_id}/{version_id}" for badges
    scale        TEXT NOT NULL,                              -- e.g. "1x", "2x", "3x", "4x"
    storage_key  TEXT NOT NULL UNIQUE,                       -- MinIO key under assets/emotes/... or assets/badges/...
    width        INTEGER NOT NULL DEFAULT 0,
    height       INTEGER NOT NULL DEFAULT 0,
    animated     BOOLEAN NOT NULL DEFAULT FALSE,
    zero_width   BOOLEAN NOT NULL DEFAULT FALSE,
    content_type TEXT NOT NULL,                              -- image/webp, image/png, image/gif, image/avif
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, external_id, scale)
);

-- 6. Post-Stream Transcode Worker Queue
CREATE TABLE transcode_jobs (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    archive_id    UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    status        TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    codec         TEXT NOT NULL DEFAULT 'av1',
    preset        INTEGER NOT NULL DEFAULT 5,
    progress_pct  SMALLINT NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    chunks_total  INTEGER NOT NULL DEFAULT 0,
    chunks_done   INTEGER NOT NULL DEFAULT 0,
    avg_vmaf      REAL,                                      -- Optional sampled VMAF verification score
    input_bytes   BIGINT NOT NULL DEFAULT 0,
    output_bytes  BIGINT NOT NULL DEFAULT 0,
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    error_message TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_transcode_jobs_queue ON transcode_jobs (status, created_at)
    WHERE status IN ('queued', 'running');
CREATE INDEX idx_transcode_jobs_archive ON transcode_jobs (archive_id, created_at DESC);

-- 7. User-Requested VOD Clip Export Jobs
CREATE TABLE clip_jobs (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    archive_id       UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    start_ms         BIGINT NOT NULL CHECK (start_ms >= 0),
    end_ms           BIGINT NOT NULL CHECK (end_ms > start_ms),
    mode             TEXT NOT NULL CHECK (mode IN ('copy', 'h264')),
    status           TEXT NOT NULL CHECK (status IN ('queued', 'running', 'ready', 'failed')),
    snapped_start_ms BIGINT,
    snapped_end_ms   BIGINT,
    file_path        TEXT NOT NULL DEFAULT '',               -- MinIO key or ephemeral /tmp path
    file_size_bytes  BIGINT NOT NULL DEFAULT 0,
    error_message    TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_clip_jobs_queue ON clip_jobs (status, created_at)
    WHERE status IN ('queued', 'running');
CREATE INDEX idx_clip_jobs_expires ON clip_jobs (expires_at);
```

---

## 5. MinIO Object Layout & Wire Contracts

All durable media and metadata live in MinIO bucket **`forsen-vods`** (`127.0.0.1:9000`, backed by `/data1`, `/data2`, `/data3` ~8.7 TB usable).

### 5.1 Bucket Key Hierarchy

```text
forsen-vods/
├── archives/{archive_id}/
│   ├── h264/                          # Raw Twitch MPEG-TS (zero-remux live DVR & backfill)
│   │   ├── playlist.m3u8              # EVENT while live; VOD + ENDLIST when finalized
│   │   ├── segments.json              # Segment offset/duration/discontinuity index for cutter
│   │   └── seg_000000.ts ...          # Exact untouched Twitch source 1080p60 MPEG-TS segments
│   ├── av1/                           # Finalized archival CMAF fMP4 (SVT-AV1 + AAC-LC copy)
│   │   ├── init.mp4                   # Single shared fMP4 initialization segment (av01 + mp4a)
│   │   ├── playlist.m3u8              # #EXT-X-VERSION:7, #EXT-X-MAP:URI="init.mp4", VOD
│   │   ├── segments.json              # Exact 4s segment index for Mode A & Mode B cutting
│   │   └── seg_000000.m4s ...         # 4.000s closed-GOP CMAF media segments
│   ├── thumbs/
│   │   ├── thumbs.vtt                 # WebVTT cue map pointing to sprite_{idx:03d}.webp#xywh=...
│   │   └── sprite_000.webp ...        # 10x10 grids of 160x90 frames at fps=1/15 (25 min/sprite)
│   ├── chat/
│   │   ├── manifest.json              # Archive-pinned emote/badge map + chunk count + bucket_ms
│   │   └── chunk_0000.json.gz ...     # 5-minute (300,000 ms) gzipped chat message arrays
│   └── clips/                         # Optional short-lived rendered clips (TTL 24h)
│       └── {clip_id}.mp4
└── assets/
    ├── emotes/{provider}/{external_id}/{scale}.{ext}   # Content-addressed deduplicated emotes
    └── badges/{set_id}/{version_id}/2x.png             # Deduplicated Twitch chat badges
```

### 5.2 `segments.json` Contract (Unified Cutter & Transcoder Index)

Both `archives/{id}/h264/segments.json` (MPEG-TS) and `archives/{id}/av1/segments.json` (CMAF fMP4) adhere to one exact JSON structure so `internal/cutter` works identically on live H.264 VODs and archived AV1 VODs:

```json
{
  "version": 1,
  "archive_id": "550e8400-e29b-41d4-a716-446655440000",
  "codec": "av1",
  "container": "fmp4",
  "width": 1920,
  "height": 1080,
  "fps": 60.0,
  "init_key": "archives/550e8400-e29b-41d4-a716-446655440000/av1/init.mp4",
  "total_duration_ms": 21600000,
  "segments": [
    {
      "seq": 0,
      "key": "archives/550e8400-e29b-41d4-a716-446655440000/av1/seg_000000.m4s",
      "start_ms": 0,
      "duration_ms": 4000,
      "bytes": 1184220,
      "discontinuity": false,
      "muted": false,
      "pdt": "2026-12-15T18:00:02.000Z"
    }
  ]
}
```
*(For `container: "mpegts"`, `init_key` is `""` and `key` points to `.../h264/seg_XXXXXX.ts`.)*

### 5.3 Chat Storage Contract (`manifest.json` & `chunk_XXXX.json.gz`)

- **Bucket size**: Fixed `300,000 ms` (5 minutes). Chunk index = `offset_ms / 300000`.
- **`chat/manifest.json`**: Freezes the exact emote and badge lookup tables active during that broadcast so historic VODs render the emotes as they looked on that date, even if 7TV/BTTV later deletes or renames them:
  ```json
  {
    "version": 1,
    "bucket_ms": 300000,
    "chunk_count": 72,
    "badges": {
      "subscriber/36": "/media/assets/badges/subscriber/36/2x.png",
      "moderator/1": "/media/assets/badges/moderator/1/2x.png"
    },
    "emotes": {
      "forsenE": {
        "provider": "twitch",
        "url": "/media/assets/emotes/twitch/521050/2x.webp",
        "width": 56,
        "height": 56,
        "zero_width": false
      },
      "LULE": {
        "provider": "7tv",
        "url": "/media/assets/emotes/7tv/01F6MDFCSR0000W57B00000000/2x.webp",
        "width": 56,
        "height": 56,
        "zero_width": false
      }
    }
  }
  ```
- **`chat/chunk_XXXX.json.gz`** (stored with `Content-Type: application/json`, `Content-Encoding: gzip` so browsers decompress transparently on `fetch()`):
  ```json
  {
    "chunk_index": 0,
    "start_ms": 0,
    "end_ms": 300000,
    "messages": [
      {
        "id": "msg-uuid",
        "t": 14250,
        "u": "viewer_name",
        "c": "#FF4500",
        "b": ["subscriber/36"],
        "m": "forsenE LULE",
        "te": [[0, 6, "521050"]]
      }
    ]
  }
  ```
  *(Compact keys keep 6h of active Forsen chat—often 150k–300k messages—under ~8–15 MB gzipped total! `te` encodes Twitch native emote `[start, end, twitch_emote_id]` ranges; third-party 7TV/BTTV/FFZ tokens resolve cleanly against `manifest.json`.)*

---

## 6. Archive Lifecycle & Ingest Architecture

### 6.1 Archive Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> recording : Helix online + 1080p Turbo verified
    [*] --> recorded : VOD backfill completed
    recording --> recording : Token refresh (-2m) or DC under 5m grace
    recording --> recorded : Offline over 5m grace; finalize VOD and seal chat
    recording --> failed : Unrecoverable fatal error
    recorded --> transcoding : Worker claims transcode job
    transcoding --> ready : Sprites, SVT-AV1, ffprobe 1080p pass; switch to av1
    transcoding --> failed : FFmpeg, ffprobe, or S3 failure after retries
    failed --> recorded : Manual or CLI retry
    ready --> [*]
```

### 6.2 Helix Poller (`internal/ingest/poller.go`)

- Authenticates using Twitch **App Access Token** (`client_credentials`), auto-refreshing before expiry.
- Polls `GET /helix/streams?user_login=forsen` every **`15s`** (configurable via `POLLER_INTERVAL_SEC`).
- **Online detection**:
  - When a new `stream.id` appears and no `recording` archive exists for it, starts the Live HLS Recorder and Live Chat Recorder under a shared `archiveCtx`.
- **Chapter & Viewer tracking while live**:
  - Anchors every sample to the Live HLS Recorder's authoritative `recorded_ms` clock (sum of committed segment durations), NOT wall-clock drift, ensuring chapter markers align with video timestamps even across short streamer disconnects!
  - Whenever `(game_id, title)` changes: updates `games` metadata cache (fetching `GET /helix/games` if missing), closes the previous `archive_chapters.duration_ms`, and inserts a new `archive_chapters` row at `offset_ms = recorded_ms`.
  - Inserts `(archive_id, recorded_ms, viewer_count)` into `archive_viewer_samples` every poll tick.
- **Post-stream `twitch_vod_id` reconciliation**:
  - After finalizing an archive, polls `GET /helix/videos?user_id=...&type=archive&first=5` for up to 10 minutes to match `stream_id == archives.twitch_stream_id`, persisting `twitch_vod_id` and any Helix `muted_segments` metadata.

### 6.3 Native Go Live HLS Recorder (`internal/ingest/live_hls.go`)

1. **Token Acquisition & Strict Turbo Assertion**:
   - Sends raw inline GraphQL query (`PlaybackAccessToken_Template`) to `https://gql.twitch.tv/gql` with `Client-ID: kimne78kx3ncx6brgo4mv6wki5h1ko` and `Authorization: OAuth <TWITCH_TURBO_OAUTH_TOKEN>`.
   - Unmarshals `data.streamPlaybackAccessToken.value` JSON string and **hard-asserts**:
     ```go
     if !token.Turbo || !token.HideAds {
         return fmt.Errorf("REFUSING CAPTURE: Twitch token lacks ad-free guarantee (turbo=%v hide_ads=%v)", token.Turbo, token.HideAds)
     }
     ```
   - On assertion failure: logs loudly at `ERROR`, flags `has_ad_warning = true` if an archive row exists, and refuses to ingest ad-tainted playlists.
2. **Master Playlist & Strict 1080p Source Variant Selection**:
   - Fetches `https://usher.ttvnw.net/api/channel/hls/{channel}.m3u8?allow_source=true&fast_bread=true&supported_codecs=avc1&sig=...&token=...&p=<rand>`.
   - Parses `#EXT-X-STREAM-INF` variants and selects the variant with `VIDEO="chunked"` (source).
   - **Hard-asserts** `variant.Height >= 1080` (e.g., `RESOLUTION=1920x1080`) and records `width`, `height`, `fps` (`FRAME-RATE`, defaulting to `60.0` only after probing first segment if omitted).
   - If `chunked` is missing or `Height < 1080`: logs loudly at `ERROR`, returns a retryable error (backoff 5s), and **never silently falls back to 720p/480p/audio-only**.
3. **Media Playlist Poll Loop (`1.2s`) & Zero-Remux Streaming Upload**:
   - Polls media playlist every `1.2s`.
   - **Skips `#EXT-X-TWITCH-PREFETCH`** low-latency speculative entries; only downloads committed `#EXTINF` segments.
   - Detects any `#EXT-X-DATERANGE` / `SCTE35` ad-stitched markers as a defense-in-depth alarm (logs error + sets `has_ad_warning = true`).
   - Preserves genuine `#EXT-X-DISCONTINUITY` tags (e.g., streamer OBS restart / reconnect).
   - Streams each `.ts` segment straight from HTTP response body (bounded memory buffer ~2–4 MB) to MinIO `archives/{id}/h264/seg_{seq:06d}.ts` with retry (3 attempts, exponential backoff).
   - Appends segment entry to in-memory index, writes updated `#EXT-X-PLAYLIST-TYPE:EVENT` `archives/{id}/h264/playlist.m3u8` and `archives/{id}/h264/segments.json` to MinIO, and periodically updates `archives.duration_ms` and `source_size_bytes` in PostgreSQL (every ~10s).
4. **Proactive Token Refresh & Streamer Disconnect Grace Period**:
   - Reads `expires` Unix timestamp from the token JSON; **2 minutes before expiry**, transparently fetches a fresh Turbo token + Usher media playlist URL.
   - Deduplicates overlapping segments across the playlist handoff using `EXT-X-PROGRAM-DATE-TIME` (primary), `EXT-X-MEDIA-SEQUENCE`, and a 64-entry ring buffer of seen segment base URIs.
   - If the stream returns `404` or stalls (streamer DC / OBS crash), enters a **5-minute grace period** (`DISCONNECT_GRACE_SEC=300`) polling every 5s. If the stream returns within 5 minutes, resumes the same archive and emits `#EXT-X-DISCONTINUITY`. Once the grace period expires, finalizes `playlist.m3u8` (`#EXT-X-PLAYLIST-TYPE:VOD` + `#EXT-X-ENDLIST`), flushes final `segments.json`, signals Chat Recorder to seal, transitions archive to `status = 'recorded'`, and enqueues a `transcode_jobs` row.

### 6.4 Live Chat Recorder & Emote Mirror (`internal/chat/`)

- **IRC WebSocket**: Connects to `wss://irc-ws.chat.twitch.tv:443` anonymously (`NICK justinfan<6-digits>`), sends `CAP REQ :twitch.tv/tags twitch.tv/commands`, `JOIN #<channel>`. Responds to `PING` with `PONG`, reconnects automatically with exponential backoff + jitter.
- **Emote & Badge Snapshot**:
  - At stream start (and refreshed every 30 minutes for mid-stream 7TV emote additions), fetches channel + global sets from:
    - Twitch Global & Channel Badges (Helix)
    - 7TV v3 (`users/twitch/{broadcaster_id}` + `emote-sets/global`)
    - BTTV v3 (`cached/users/twitch/{broadcaster_id}` + `cached/emotes/global`)
    - FFZ v1 (`room/id/{broadcaster_id}` + `set/global`)
  - For every emote/badge not yet in `emote_assets`, downloads the image (`2x` primary) and uploads to MinIO `assets/emotes/{provider}/{id}/{scale}.{ext}` (or `assets/badges/...`), inserting into `emote_assets` (`ON CONFLICT DO NOTHING`).
  - Native Twitch emotes seen in `emotes=` IRC tag are lazily mirrored from `static-cdn.jtvnw.net/emoticons/v2/{id}/default/dark/2.0` on first sight and recorded in `manifest.json`.
- **5-Minute Chunk Buffering & Live Tail Flush**:
  - Timestamps every incoming `PRIVMSG` using `offset_ms = liveRecorder.CurrentOffsetMS()`.
  - Groups messages into `chunkIdx = offset_ms / 300000`.
  - Every `20s`, flushes the active in-progress chunk as `archives/{id}/chat/chunk_{idx:04d}.json.gz` + updated `manifest.json` so live DVR viewers have near-real-time chat replay.
  - On bucket rollover or stream finalize, seals the completed chunk immutably and increments `archives.chat_chunk_count`.

### 6.5 VOD Backfill Worker (`internal/ingest/backfill.go`)

Triggered via `forsen-vods backfill` CLI or authenticated `/admin/backfill`:
1. Fetches recent archives via Helix `GET /helix/videos?user_id={broadcaster_id}&type=archive&first=20`, skipping any `twitch_vod_id` already present in `archives`.
2. Requests VOD `PlaybackAccessToken` via GQL (`isVod: true, vodID: ...`), fetches Usher VOD master playlist, selects `VIDEO="chunked"`, and **hard-asserts `height >= 1080`**.
3. Parses all VOD media segments, detecting `-muted.ts` filenames and reconciling with Helix `muted_segments` into `archives.muted_segments`.
4. Downloads segments with a bounded worker pool (`BACKFILL_CONCURRENCY=8`) directly into MinIO `archives/{id}/h264/seg_{seq:06d}.ts` (streaming via memory buffer, zero `/` staging), writing `playlist.m3u8` and `segments.json`.
5. Fetches VOD chapters via GQL `VideoPlayer_ChapterSelectButtonVideo` -> `archive_chapters`.
6. Fetches VOD chat replay via paginated GQL `VideoCommentsByOffsetOrCursor` -> 5-min `chunk_XXXX.json.gz` + emote snapshot -> `chat/manifest.json`.
7. Marks archive `status = 'recorded'`, `active_codec = 'h264'`, and inserts a `transcode_jobs` row (`status = 'queued'`).

---

## 7. Post-Stream Processing Pipeline (`internal/transcode/`)

A dedicated background worker loop claims one `transcode_jobs` row at a time using PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` (resetting any orphaned `running` job back to `queued` on clean process startup).

### Stage 1: Hover-Scrubbing Thumbnail & WebP Sprite Generation

- Target spec: `1` frame every `15` seconds (`fps=1/15`), scaled to `160×90`, tiled into `10×10` grids (`1600×900`, `100` frames = `25` minutes per `sprite_XXX.webp`, WebP quality `72`).
- **Execution without full-VOD staging**:
  - Processes source segments in `25-minute` batches (aligned to one sprite sheet = ~1.3 GB streamed sequentially into `/tmp/forsen-vods/thumbs/{archive_id}/` or piped via local HTTP/concat), decoding on GPU via `-hwaccel cuda` (RTX 4060 Ti / 4090 NVDEC) -> `fps=1/15,scale=160:90,tile=10x10` -> `libwebp`.
  - Uploads each `sprite_{idx:03d}.webp` immediately to MinIO and deletes the batch scratch.
  - Emits `archives/{id}/thumbs/thumbs.vtt` with exact `HH:MM:SS.mmm --> HH:MM:SS.mmm` cues and `sprite_000.webp#xywh=x,y,160,90` coordinates, then updates `archives.thumbs_vtt_key`.

### Stage 2: Chapter-Adaptive Chunked SVT-AV1 Transcode

1. **Chunk Planning**:
   - Reads `archives/{id}/h264/segments.json` and `archive_chapters`.
   - Partitions source `.ts` segments into clean **~60–120 second work chunks** split strictly on segment boundaries, **aligned to chapter transitions** and `#EXT-X-DISCONTINUITY` markers so no chunk straddles two different content profiles or a discontinuity.
   - Assigns each chunk its profile (`react`: `scm=1:crf=29`, `game_2d`: `scm=2:crf=26`, `game_3d`: `scm=2:crf=25`) per [COMPRESSION_ANALYSIS.md](COMPRESSION_ANALYSIS.md).
2. **Parallel Worker Pool (`TRANSCODE_WORKERS=12..14`)**:
   - Before each worker fetches its chunk, invokes `storage.QuotaGuard.RequireFree(15 * GiB)` on `/tmp/forsen-vods`.
   - Fetches only the chunk's source `.ts` segments (~50–100 MB) into `/tmp/forsen-vods/transcode/{job_id}/chunk_{idx:05d}/`.
   - Runs `ffmpeg` with:
     - **No scaling filter** (preserves exact `1920×1080` source resolution).
     - `-pix_fmt yuv420p10le -c:v libsvtav1 -preset 5 -crf <profile_crf>`
     - `-svtav1-params "tune=0:scm=<1|2>:fast-decode=1:film-grain=0:keyint=<4*fps>:irefresh-type=2:scd=1:lp=2:pin=0:color-primaries=bt709:transfer-characteristics=bt709:matrix-coefficients=bt709:color-range=tv"`
     - `-c:a copy` (strict AAC-LC passthrough — never Opus!)
     - Outputs clean intermediate `.mkv`/`.mp4` chunk; immediately deletes the chunk's source `.ts` files.
   - Updates `transcode_jobs.chunks_done` and `progress_pct` atomically in PostgreSQL as each chunk finishes.
3. **CMAF fMP4 Packaging & Strict `ffprobe` Verification**:
   - Concatenates the ordered AV1 chunks (exact PTS/DTS continuity, zero video/audio re-encoding) directly into CMAF HLS fMP4:
     - `-c copy -f hls -hls_time 4 -hls_playlist_type vod -hls_segment_type fmp4 -hls_fmp4_init_filename init.mp4 -hls_flags independent_segments`
   - **Mandatory Verification Gate before DB Promotion**:
     - Runs `ffprobe` on `init.mp4 + seg_000000.m4s` (and a mid/end sample segment) to assert:
       1. `codec_name == "av1"` and audio `codec_name == "aac"`.
       2. **`width == archive.width && height == archive.height && height >= 1080`** (strict no-downgrade invariant).
       3. Total packaged duration matches source `duration_ms` within `±2.0s` (or `±0.5%`).
     - Optionally computes sampled `libvmaf` on 3 evenly spaced 15s windows and records `transcode_jobs.avg_vmaf`.
   - Streams `init.mp4`, every `seg_{seq:06d}.m4s`, `playlist.m3u8`, and newly generated `segments.json` directly to MinIO `archives/{id}/av1/`.
   - Cleans `/tmp/forsen-vods/transcode/{job_id}/` via `defer os.RemoveAll`.

### Stage 3: Atomic Codec Switch & Raw H.264 Retention

- Inside a single PostgreSQL transaction:
  - Verifies `HEAD` on `archives/{id}/av1/playlist.m3u8` and `archives/{id}/av1/segments.json` in MinIO.
  - Updates `archives`:
    - `active_codec = 'av1'`
    - `hls_av1_key = 'archives/{id}/av1/playlist.m3u8'`
    - `segment_index_key = 'archives/{id}/av1/segments.json'`
    - `archived_size_bytes = <sum of av1 object bytes>`
    - `status = 'ready'`
  - Updates `transcode_jobs`: `status = 'completed'`, `progress_pct = 100`, `finished_at = NOW()`.
- **H.264 Cleanup Policy**:
  - Controlled by `DELETE_H264_AFTER_AV1=true` and `H264_RETENTION_HOURS=24` (default: retain raw H.264 for 24h after AV1 promotion so any playback anomaly can be inspected, then the background reaper deletes `archives/{id}/h264/*` from MinIO and sets `archives.h264_deleted_at = NOW()`, reclaiming ~19.3 GB/VOD).

---

## 8. VOD Cutter Engine (`internal/cutter/`)

The cutter operates identically on **both** live/untranscoded H.264 MPEG-TS VODs and archived AV1 CMAF fMP4 VODs by reading `archives.segment_index_key` (`segments.json`).

### 8.1 Two Explicit Modes

| Property | Mode A: `copy` (`Fast Copy`) | Mode B: `h264` (`Exact H.264 MP4`) |
| :--- | :--- | :--- |
| **Cut Precision** | Snapped outward to enclosing segment/keyframe boundaries (`snapped_start_ms`, `snapped_end_ms`) | **Frame-accurate** (`start_ms` to `end_ms` exact) |
| **Output Codec** | Same as archive (`av1` or `h264`) + AAC-LC copy | **H.264 High (`yuv420p`, full `1920×1080`) + AAC-LC 192k** |
| **Universal Compatibility** | Modern browsers / VLC / Discord (AV1 or H.264) | **100% Universal** (iOS, Discord, Twitter/X, editors) |
| **Speed** | Near-instant (1–4s) | Fast (~10–25× real-time on Ada `h264_nvenc`) |
| **Max Duration Cap** | `3600s` (60 min, configurable) | `600s` (10 min, configurable) |
| **Concurrency Semaphore** | `CUT_MAX_CONCURRENT_COPY=4` | `CUT_MAX_CONCURRENT_NVENC=2` (round-robin GPU `0` / `1`) |

### 8.2 Exact Execution Paths

1. **Mode A (`copy`)**:
   - Locate minimal contiguous slice of segments `[firstIdx..lastIdx]` covering `[start_ms, end_ms]`. Record `snapped_start_ms = seg[firstIdx].start_ms` and `snapped_end_ms = seg[lastIdx].start_ms + seg[lastIdx].duration_ms`.
   - Download only those segments (plus `init.mp4` when `container == "fmp4"`) into `/tmp/forsen-vods/cuts/{clip_id}/`.
   - **If `container == "fmp4"`**: concatenate binary bytes `init.mp4 || seg_first.m4s || ... || seg_last.m4s` into `raw.mp4`, then remux cleanly:
     ```bash
     ffmpeg -hide_banner -y -i raw.mp4 -c copy -avoid_negative_ts make_zero -movflags +faststart out.mp4
     ```
   - **If `container == "mpegts"`**: write FFmpeg concat demuxer `list.txt`, then remux cleanly:
     ```bash
     ffmpeg -hide_banner -y -f concat -safe 0 -i list.txt -c copy -bsf:a aac_adtstoasc -avoid_negative_ts make_zero -movflags +faststart out.mp4
     ```
2. **Mode B (`h264`)**:
   - Locate segments covering `[start_ms, end_ms]`, **plus 1 leading segment** (`max(0, firstIdx-1)`) so the hardware decoder primes cleanly before `start_ms`.
   - Compute `relStartSec = (start_ms - seg[leadIdx].start_ms) / 1000.0` and `durSec = (end_ms - start_ms) / 1000.0`.
   - Assemble input stream (`raw.mp4` for fMP4 or `concat` list for TS) and select GPU index via atomic counter (`gpuIdx := atomic.AddUint64(&gpuRR, 1) % uint64(len(nvencGPUs))` across GPU `0` [RTX 4090] and GPU `1` [RTX 4060 Ti]).
   - Execute Ada `h264_nvenc` **without scaling** (strict full 1080p preservation):
     ```bash
     CUDA_VISIBLE_DEVICES=<gpuIdx> ffmpeg -hide_banner -y \
       -hwaccel cuda -ss <relStartSec> -i <input> -t <durSec> \
       -c:v h264_nvenc -preset p6 -tune hq -rc vbr -cq 20 -b:v 0 -maxrate 12M -bufsize 24M \
       -pix_fmt yuv420p -c:a aac -b:a 192k -movflags +faststart out.mp4
     ```
   - Verify output exists and `height >= 1080` (matching source height).
3. **Delivery, Safety & Cleanup**:
   - Upload `out.mp4` to MinIO `archives/{archive_id}/clips/{clip_id}.mp4` (so Nginx serves downloads via `X-Accel-Redirect` without holding `/tmp` tmpfs RAM for 24h!).
   - Immediately remove `/tmp/forsen-vods/cuts/{clip_id}/` via `defer os.RemoveAll`.
   - Guard every job with `storage.QuotaGuard.RequireFree(15 * GiB)`, `exec.CommandContext` with strict timeout (`CUT_TIMEOUT_SEC=300`), and a background reaper running every `10m` (and on startup) to delete expired `clip_jobs` from MinIO + PostgreSQL and sweep any orphaned directories in `/tmp/forsen-vods`.

---

## 9. HTTP API, Nginx `X-Accel-Redirect`, & HTMX UI Contract

### 9.1 HTTP Route Table (`internal/web/router.go`)

| Method | Path | Response Type | Purpose & Notes |
| :--- | :--- | :--- | :--- |
| `GET` | `/` | HTML (SSR) | Home / VOD Archive Grid (redirects or renders `/vods` with live banner) |
| `GET` | `/vods` | HTML / HTMX Partial | Paginated, filterable archive browser (`?q=&game=&codec=&page=`); returns partial grid when `HX-Request: true` |
| `GET` | `/vod/{id}` | HTML (SSR) | VOD Watch Page: video player, chapter bar, chat replay panel, A/B clip creator, stream stats |
| `GET` | `/vod/{id}/chat/{chunk}` | Redirect / `X-Accel-Redirect` | Serves `archives/{id}/chat/chunk_{chunk:04d}.json.gz` (validates numeric chunk bounds) |
| `GET` | `/media/{key...}` | `X-Accel-Redirect` | Validates key against strict allowlist regex (blocks `..`, blocks private keys), signs short-lived (60s) MinIO Presigned GET URL, responds with `X-Accel-Redirect: /_minio/forsen-vods/{key}?{sigv4}` + `Cache-Control` |
| `POST` | `/clips` | HTML (HTMX Partial) | Validates `archive_id`, `start_ms`, `end_ms`, `mode` (`copy`\|`h264`), enqueues `clip_jobs`, returns HTMX polling status card |
| `GET` | `/clips` | HTML (SSR) | Recent public clips & status list |
| `GET` | `/clips/{id}` | HTML (HTMX Partial) | Clip job status fragment (`hx-trigger="every 1s"` while `queued`/`running`; stops polling when `ready`/`failed` with download link) |
| `GET` | `/clips/{id}/download` | `X-Accel-Redirect` | Serves `archives/{archive_id}/clips/{id}.mp4` with `Content-Disposition: attachment; filename="forsen_{date}_{start}-{end}_{mode}.mp4"` |
| `GET` | `/partials/live-banner` | HTML (HTMX Partial) | Polled every `30s` (`hx-trigger="every 30s"`) to show live recording badge + viewer count + "Watch Live DVR" link |
| `GET` | `/api/health` | JSON | Liveness/readiness: DB ping, MinIO bucket check, `/tmp/forsen-vods` free GiB, live recorder state, active transcode/clip counts |
| `GET` | `/admin` | HTML (SSR, Basic/Token Auth) | System status: active live stream, transcode job queue/progress, disk/tmpfs headroom, backfill trigger |
| `POST` | `/admin/backfill` | HTML (HTMX Partial, Auth) | Triggers background `backfill` run for latest Twitch VODs (or specific `vod_id`) |
| `POST` | `/admin/transcode/{archive_id}/retry` | HTML (HTMX Partial, Auth) | Re-enqueues a `failed` archive for post-stream transcoding |
| `GET` | `/static/{path...}` | Static Assets | Embedded immutable CSS/JS (`htmx.min.js`, `hls.min.js`, `player.js`, `chat.js`, `cutter.js`) |

### 9.2 Media Key Allowlist & Cache-Control Rules (`/media/{key...}`)

Before signing a MinIO URL, `internal/web/media.go` MUST enforce:
1. Clean path must not contain `..`, leading `/`, null bytes, or backslashes.
2. Key must match one of the strict prefixes:
   - `^archives/[0-9a-f-]{36}/(h264|av1)/(playlist\.m3u8|init\.mp4|segments\.json|seg_[0-9]{6}\.(ts|m4s))$`
   - `^archives/[0-9a-f-]{36}/thumbs/(thumbs\.vtt|sprite_[0-9]{3}\.webp)$`
   - `^archives/[0-9a-f-]{36}/chat/(manifest\.json|chunk_[0-9]{4}\.json\.gz)$`
   - `^assets/(emotes|badges)/[a-zA-Z0-9_./-]+$`
3. Cache headers emitted alongside `X-Accel-Redirect`:
   - Immutable segments/sprites/emotes/sealed chat (`.m4s`, `.ts`, `.mp4`, `.webp`, `.vtt`, `.png`, `.gif`, sealed `.json.gz`): `Cache-Control: public, max-age=31536000, immutable`
   - Active live `playlist.m3u8` / live chat tail / `manifest.json` while `status == 'recording'`: `Cache-Control: no-store`
   - Finalized VOD `playlist.m3u8`: `Cache-Control: public, max-age=3600`

### 9.3 Nginx Configuration (`deploy/nginx-vods.forsen.fun.conf`)

Key architectural detail: **Nginx caches immutable media keyed strictly on `"$uri"` (ignoring MinIO SigV4 query parameters!)**, while bypassing cache on `.m3u8` playlists. This means Go validates & signs requests in <0.2ms, and Nginx serves hot HLS segments, WebP sprites, emotes, and chat chunks straight from local NVMe page cache without even hitting MinIO!

```nginx
# Keep cache on tmpfs (12 GB max) so root "/" (84 GiB free) is never filled, while serving hot HLS chunks from RAM
proxy_cache_path /tmp/nginx-forsen-vods-cache
    levels=1:2
    keys_zone=forsen_vods_media:64m
    max_size=12g
    inactive=24h
    use_temp_path=off;

server {
    listen 80;
    listen [::]:80;
    server_name vods.forsen.fun;
    return 301 https://$host$request_uri;
}

server {
    listen 443 ssl;
    listen [::]:443 ssl;
    http2 on;
    server_name vods.forsen.fun;

    ssl_certificate     /etc/letsencrypt/live/vods.forsen.fun/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/vods.forsen.fun/privkey.pem;

    # Main Go SSR & HTMX Application
    location / {
        proxy_pass http://127.0.0.1:8180;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_buffering off;
    }

    # Internal MinIO X-Accel-Redirect: Live Playlists & Active Chat Tail (NEVER cached)
    location /_minio_nocache/ {
        internal;
        rewrite ^/_minio_nocache/(.*)$ /$1 break;
        proxy_pass http://127.0.0.1:9000;
        proxy_http_version 1.1;
        proxy_set_header Host 127.0.0.1:9000;
        proxy_set_header Authorization "";
        proxy_set_header Cookie "";
        proxy_set_header Connection "";
        proxy_cache off;
        proxy_buffering off;
        proxy_hide_header x-amz-id-2;
        proxy_hide_header x-amz-request-id;
        proxy_hide_header Set-Cookie;
        add_header Cache-Control "no-store" always;
    }

    # Internal MinIO X-Accel-Redirect: Immutable Media, Sprites, Emotes, Sealed Chat, Clips
    # proxy_cache_key "$uri" strips rotating SigV4 presigned query args!
    location /_minio_cache/ {
        internal;
        rewrite ^/_minio_cache/(.*)$ /$1 break;
        proxy_pass http://127.0.0.1:9000;
        proxy_http_version 1.1;
        proxy_set_header Host 127.0.0.1:9000;
        proxy_set_header Authorization "";
        proxy_set_header Cookie "";
        proxy_set_header Connection "";

        proxy_cache forsen_vods_media;
        proxy_cache_key "$uri";
        proxy_cache_valid 200 206 7d;
        proxy_cache_lock on;
        proxy_cache_use_stale error timeout updating http_500 http_502 http_503 http_504;
        proxy_force_ranges on;

        proxy_hide_header x-amz-id-2;
        proxy_hide_header x-amz-request-id;
        proxy_hide_header Set-Cookie;
        proxy_ignore_headers Set-Cookie;
        add_header Cache-Control "public, max-age=31536000, immutable" always;
        add_header X-Cache-Status $upstream_cache_status always;
    }
}
```

### 9.4 Frontend Architecture (Go `html/template` + HTMX 2.x + Minimal Vanilla JS)

Zero Node.js build pipeline, zero bundler, zero SPA framework:
- **Server-Rendered Templates (`web/templates/`)**: Dark-mode Twitch-inspired layout, VOD grid with game box-art thumbnails, search/game filter bar (`hx-get="/vods"`, `hx-push-url="true"`), clip job progress badges, admin queue table.
- **Minimal Vanilla ES Modules (`web/static/js/`)** loaded ONLY on `/vod/{id}`:
  1. `player.js`: Initializes vendored `hls.js` (or native Safari `<video>` when `canPlayType('application/vnd.apple.mpegurl')`), handles playback rate (`0.5x–2x`), keyboard shortcuts (`Space/K`, `J/L`, `←/→`, `F`, `M`), deep-linking `?t=1h23m45s`, live DVR edge jump button, chapter markers overlaid on the timeline, and WebVTT (`thumbs.vtt`) hover-preview sprite popup (`background-position: -x -y`).
  2. `cutter.js`: Interactive A/B range markers (`Set In [`, `Set Out ]`) synchronized with hidden `start_ms` / `end_ms` inputs inside the HTMX `<form hx-post="/clips" hx-target="#clip-result">`. Displays whether Mode A (`Fast Copy`) or Mode B (`Exact H.264 MP4`) is selected and shows live snapped duration estimates.
  3. `chat.js`: 60fps `requestAnimationFrame`-throttled windowed chat replay synced to `video.currentTime * 1000`. Lazily fetches `manifest.json` once and prefetches current + next `chunk_XXXX.json.gz` (keeping an LRU of at most 3 chunks in memory), renders a fixed-size DOM ring buffer (max 150 visible rows — zero DOM bloat during 6-hour VODs), handles seek jumps via binary search, and renders mirrored 7TV/BTTV/FFZ/Twitch emotes (including 7TV zero-width emote stacking) and badges.

---

## 10. Deployment, Observability & Graceful Shutdown

### 10.1 Infrastructure Layout on `serv2`

- **PostgreSQL 17 (`deploy/docker-compose.postgres.yml`)**:
  - Image `postgres:17-alpine`, bound to `127.0.0.1:5440:5432`, standard Docker named volume `forsen_vods_pgdata` (metadata-only DB stays <200 MB; never touch MinIO's `/data{1...3}` erasure drives directly!).
  - Tuned parameters: `shared_buffers=2GB`, `effective_cache_size=6GB`, `max_connections=100`, `wal_compression=lz4`.
- **Go Service (`deploy/forsen-vods.service`)**:
  - Runs compiled `/usr/local/bin/forsen-vods serve` as dedicated user `forsen` with `EnvironmentFile=/etc/forsen-vods/env`, `Restart=on-failure`, `RestartSec=5s`, `TimeoutStopSec=45s`, `LimitNOFILE=65536`.
- **Scratch Directory**:
  - Ensure `/tmp/forsen-vods` is created with `0750` on startup; `QuotaGuard` checks `syscall.Statfs("/tmp/forsen-vods")` before every transcode chunk, sprite batch, or clip job and refuses execution if available space drops below `TMP_MIN_FREE_GIB` (`15 GiB`).

### 10.2 Observability & Health (`/api/health`)

- Structured JSON logging via standard library `log/slog` (`LOG_LEVEL=info|debug`), automatically tagging `archive_id`, `job_id`, `clip_id`, `component`.
- `GET /api/health` returns `200 OK` (or `503 Service Unavailable` if DB/MinIO unreachable or `/tmp` below floor) with:
  ```json
  {
    "status": "ok",
    "db": "ok",
    "minio": "ok",
    "tmpfs_free_gib": 74.2,
    "recorder": {"state": "idle", "archive_id": "", "duration_ms": 0},
    "transcode_running": 0,
    "clips_running": 0
  }
  ```

### 10.3 Deterministic Graceful Shutdown (`SIGINT` / `SIGTERM`)

When `forsen-vods serve` receives `SIGTERM` or `SIGINT`, it executes a bounded `40s` shutdown sequence in strict order:
1. Stop accepting new HTTP requests; drain active HTTP handlers (`http.Server.Shutdown`, 5s timeout).
2. Cancel active clip jobs cleanly (`exec.CommandContext` sends `SIGKILL` to child FFmpeg process group, `defer os.RemoveAll` wipes `/tmp/forsen-vods/cuts/*`, resets interrupted jobs to `failed` or `queued`).
3. Pause/stop the transcode worker loop (cancels in-flight chunk FFmpeg children, wipes `/tmp/forsen-vods/transcode/{job_id}`, resets `transcode_jobs.status = 'queued'` so it resumes cleanly on restart without losing DB integrity).
4. If a live recording is active: finish uploading the single in-flight `.ts` segment, flush the latest `playlist.m3u8` + `segments.json`, flush the active chat chunk + `manifest.json` to MinIO, and leave the archive checkpointed cleanly (on restart within `<5m`, poller resumes the same `twitch_stream_id` with `#EXT-X-DISCONTINUITY` rather than fragmenting the broadcast!).
5. Close PostgreSQL `pgxpool` cleanly and exit `0`.
