# BAJ VODS

Live Twitch DVR, 1080p60 AV1 VOD archive, synced chat replay, YouTube reaction tracker, and clip cutter powering [vods.forsen.fun](https://vods.forsen.fun).

Streams are captured live at 1080p60 alongside IRC chat, stitched against Twitch VODs if the connection drops, transcoded to 8-bit AV1 with hover preview sprites, and scanned for reacted YouTube links. Everything is open to watch and browse — signing in with Twitch unlocks clipping and personal chat history, while maintainers get moderation and archive management tools.

## Stack

Go 1.24+, PostgreSQL 17 (metadata and DAG job queue), MinIO / S3, FFmpeg (NVIDIA NVENC or CPU `libsvtav1`/`libx264`), HTMX + SSE, Prometheus + Grafana, and optional Vision LLM, YouTube Data API v3, JustLog, and Node.js 20+ for frontend unit tests.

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

Run `./bin/forsen-vods <command> --help` for flags. Templates and static assets are embedded in the binary via `go:embed`.

| Command | Purpose |
| --- | --- |
| `serve` | Run the HTTP server, live recorder, DAG job workers, clip cutter, reaper, and Prometheus metrics |
| `migrate` | Apply embedded PostgreSQL migrations (`internal/db/migrations/`) |
| `grant-role` / `revoke-role` | Grant or revoke `admin` or `mod` access for a Twitch user |
| `backfill` | Import past VODs from `twitch`, `archive_org`, `archive_org_hls`, or `archive_org_ts` with chapters and JustLog chat |
| `backfill-chapters` | Backfill missing game chapters from TwitchTracker for existing archives |
| `sync-catalog` | Sync and reconcile the external VOD catalog in PostgreSQL for `/admin` |
| `stitch` | Losslessly splice missing Twitch VOD gaps (`>= 15s`) and chat into an archive |
| `unmute-from-archive` | Losslessly replace muted AV1 CMAF audio segments from Archive.org HLS or `.ts` backups |
| `extract-links` | Scan Just Chatting (or full VOD) for reacted YouTube links via Vision LLM + YouTube Data API v3 |
| `backfill-link-views` | Fetch and store YouTube view counts for existing archive links (`--all` to refresh) |
| `backfill-channel-avatars` | Fetch and mirror YouTube channel avatars to MinIO (`--all` to refresh) |
| `import-chat` | Import JustLog chat and mirror 7TV/BTTV/FFZ/Twitch emotes for an archive |
| `index-chat-users` | Build per-user Twitch `uid` chat indexes (`users.idx.gz` + `users.dat`) |
| `transcode` | Generate WebP hover sprites, poster thumbnail, and 1080p60 AV1 CMAF for an archive |
| `bench` | Run encoder + `libvmaf` calibration benchmarks |
| `reap` | Clean up expired clips, orphaned scratch dirs, and aged H.264 sources |

## Third-Party Notices & License

Vendored frontend libraries in `web/static/vendor/`:
- [hls.js](https://github.com/video-dev/hls.js) (Apache-2.0)
- [htmx](https://github.com/bigskysoftware/htmx) and [htmx-ext-sse](https://github.com/bigskysoftware/htmx-extensions) (0BSD)

Go dependencies of note:
- [cfbrowse](https://github.com/SP42K/cfbrowse) (MIT) — Cloudflare challenge solver driving headed Chrome over CDP for TwitchTracker chapter lookups.

Licensed under the MIT License — see [LICENSE](LICENSE).
