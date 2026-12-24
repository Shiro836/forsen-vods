# BAJ VODS

Forsen's Twitch live DVR, 1080p60 AV1 VOD archive, synced chat replay, YouTube reaction links tracker, and clip cutter powering [vods.forsen.fun](https://vods.forsen.fun).

Live streams are recorded at 1080p60 with live IRC chat, gap-stitched against published Twitch VODs when needed, transcoded to 8-bit AV1 CMAF with hover sprites, and scanned for reacted YouTube videos. Viewing is public; creating clips requires Twitch login, and mod/admin roles are stored in PostgreSQL.

## Stack

Go 1.24+, PostgreSQL 17 (also runs the DAG job queue), MinIO / S3, FFmpeg (NVIDIA NVENC or CPU `libsvtav1`/`libx264`), HTMX + SSE, and optionally an OpenAI-compatible Vision LLM, YouTube Data API v3, JustLog, and Node.js 20+ for JS tests.

## Development

```bash
cp .env.example .env
docker compose -f deploy/docker-compose.postgres.yml up -d
make build
./bin/forsen-vods migrate
./bin/forsen-vods grant-role --role admin --login <twitch_login>
./bin/forsen-vods serve
```

Run checks and tests (Go vet, race-detector tests, and JS tests):

```bash
make vet
make test
```

## CLI

Run `./bin/forsen-vods <command> --help` for flags. Templates and static assets are embedded via `go:embed`.

| Command | Purpose |
| --- | --- |
| `serve` | Run HTTP server, live recorder, DAG job workers, clip cutter, reaper, and metrics |
| `migrate` | Apply embedded PostgreSQL migrations (`internal/db/migrations/`) |
| `grant-role` / `revoke-role` | Grant or revoke DB-backed `admin` or `mod` roles |
| `backfill` | Import past VODs from pluggable sources (`twitch`, `archive_org`, `archive_org_hls`, `archive_org_ts`), chapters, and JustLog chat |
| `backfill-chapters` | Backfill missing game chapters from TwitchTracker for existing archives (`--archive-id`, `--limit`, `--force`, `--dry-run`) |
| `sync-catalog` | Discover and store the date-sorted external VOD source map in PostgreSQL for `/admin` |
| `stitch` | Splice missing Twitch VOD gaps (`>= 15s`) and chat into an archive |
| `unmute-from-archive` | Losslessly replace muted AV1 CMAF audio segments from matching Archive.org HLS streams |
| `extract-links` | Scan Just Chatting (or full VOD) for YouTube links via Vision LLM + YouTube API |
| `backfill-link-views` | Fetch and store YouTube view counts for existing archive links (`--all` to refresh) |
| `backfill-channel-avatars` | Fetch and mirror YouTube channel avatars to MinIO (`--all` to refresh) |
| `import-chat` | Import JustLog chat and mirror 7TV/BTTV/FFZ/Twitch emotes for an archive |
| `transcode` | Generate WebP hover sprites and 1080p60 AV1 CMAF for an archive |
| `bench` | Run encoder + `libvmaf` calibration benchmarks |
| `reap` | Clean up expired clips, orphaned scratch dirs, and aged H.264 sources |

## Third-Party Notices & License

Vendored frontend libraries in `web/static/vendor/`:
- [hls.js](https://github.com/video-dev/hls.js) (Apache-2.0)
- [htmx](https://github.com/bigskysoftware/htmx) and [htmx-ext-sse](https://github.com/bigskysoftware/htmx-extensions) (0BSD)

Go dependencies of note:
- [cfbrowse](https://github.com/SP42K/cfbrowse) (MIT) — Cloudflare challenge solver driving headed Chrome over CDP for TwitchTracker chapter lookups.

Licensed under the MIT License — see [LICENSE](LICENSE).
