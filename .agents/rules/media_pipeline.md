---
trigger: model_decision
description: "Media pipeline invariants for FFmpeg, zero-copy CUDA AV1 NVENC, MPEG-TS stitching, Twitch ingest/proxy quirks, and YouTube link Vision extraction"
---

## Zero-Copy CUDA AV1 & H.264 NVENC (`internal/transcode/`, `internal/cutter/`)
- Always keep the decode → 8-bit `nv12` passthrough → encode path 100% on GPU:
  `-hwaccel cuda -hwaccel_output_format cuda -vf scale_cuda=format=nv12` (never CPU `-pix_fmt`, which forces a PCIe round-trip + CPU `swscale`, and never 10-bit `p010le` / `yuv420p10le`).
- Always pass `-bsf:v av1_metadata=color_primaries=1:transfer_characteristics=1:matrix_coefficients=1:color_range=tv` and `-movflags +faststart+write_colr` on `av1_nvenc` so `init.mp4` carries full BT.709 colorimetry and a `colr` box.
- Tuned production settings on `serv2` (RTX 4090 GPU 0 + RTX 4060 Ti GPU 1, measured 2026-12-16):
  - `TRANSCODE_ENCODER=nvenc`
  - `NVENC_SLOTS=0,0,0,0,1,1` (4 slots across 4090's dual NVENC heads + 2 on 4060 Ti's single head)
  - `NVENC_PRESET=p5`, `NVENC_TUNE=hq`, `NVENC_MULTIPASS=disabled`
  - `NVENC_CQ_REACT=40`, `NVENC_CQ_GAME_2D=40`, `NVENC_CQ_GAME_3D=40`
  - `-spatial-aq 1 -temporal-aq 1 -rc-lookahead 32 -b_ref_mode middle -g 240 -forced-idr 1`
  - Achieves **98–100% NVENC utilization on both GPUs** (~18.5x realtime, ~19.5 min per 6h 1080p60 VOD) with 8-bit VMAF matching 10-bit within 0.05 points (`93.69` React, `92.12` WoW).
  - Mode B (`cut_clip_h264`) uses zero-copy `scale_cuda=format=nv12 -> h264_nvenc` (`p5`) parallelized across `NVENC_SLOTS` on exact segment boundaries with a continuous single-pass AAC audio track, saturating **both GPUs to 100% NVENC** (~13.5x realtime).
- `/opt/gpu-guard/gpu_guard.py` automatically freezes both Pearl miners whenever NVML sees `smUtil > 0 || encUtil > 0` from non-miner PIDs — no manual GPU locking needed.
- Every AV1 CMAF promotion must pass the mandatory `ffprobe` gate (`av1`, `pix_fmt=yuv420p`, `aac`, `>=1920x1080`, duration parity) and MinIO `HEAD` verification before atomic DB promotion.

## Twitch Ingest & MPEG-TS Gap Stitching (`internal/ingest/`)
- **1080p60 geo-lock bypass:** `TWITCH_PROXY_URL=socks5://127.0.0.1:1080` (`xray` -> Helsinki FI) applies ONLY to Twitch API/GQL/Usher/HLS requests; MinIO and Postgres remain strictly local.
- **VOD 30s slate guard:** Never send a synthetic `X-Device-Id` header on `GetVODPlaybackToken` (triggers Twitch's 30s anti-bot slate). Keep the `<80%` duration guard in `backfill.go`.
- **MPEG-TS PID / stream-order invariant:** Raw Twitch `.ts` segments are audio-first (`0x100=aac, 0x101=h264, 0x102=timed_id3`).
  - `TrimMPEGTSStreamCopy` (`stitch.go`) MUST pass `-map 0 -dn -c copy` so trimmed boundary segments preserve the exact source stream order and PIDs.
  - `encodeSingleChunk` (`svtav1.go` + `mpegts_sig.go`) inspects PAT/PMT stream layouts in pure Go and splits any mixed-PID chunk into uniform runs before lossless MP4 concat.
- **Never overwrite unmuted live segments:** Gap stitching (`>= 15s` holes from live PDT timestamps) only splices missing segments as `stitch_XXXXXX.ts` and shifts chapter/viewer offsets + merges JustLog chat with boundary dedup.
- **Archive.org `.ts` audio unmuting (`unmute_ts.go`, `source_archiveorg_ts.go`):** Monolithic `@forsenarchive` `.ts` items frequently report ad-truncated `26.23s` ffprobe lengths on multi-GB files and carry up to `~24m` filename clock skew plus pre-roll ads. Always estimate duration from file size when `<2m` on `>200 MiB`, calibrate byte-range windows against post-ad in-band `ID3v2.4` `TDEN` + PES PTS anchors (avoiding pre-roll ad boundaries), and fetch byte ranges with context-aware `Retry-After` + shared mirror failover.
- **Deterministic broadcast dedup (`dedup.go`):** Never match broadcasts by `±90m` SQL proximity. Route all candidate dedup, split-part grouping, and `vod_catalog` reconciliation through `DefaultBroadcastMatcher` (exact external/stream IDs, hard `twitch_vod_id` boundary, ad-truncated & inflated-duration guards, true interval coverage `>=50%` of candidate duration, and small-stub containment).

## Links Extraction (`internal/links/`)
- **Raw-1x RGB24 top-chrome contact-sheet Vision pipeline:**
  - Crop raw 1x RGB24 bounding strip `(0, 0, 740, 76)` at `0.5 fps` keyframes (`-skip_frame nokey`), covering 1080p Chrome URL bar `(154, 44, 586, 32)` and tab title `(68, 8, 184, 24)` — zero upscaling, immune to video aspect ratio or scroll position.
  - L1 per-channel RGB pixel diff on `RelURLRect` gates Vision calls (`frameDiffThreshold = 2.5`, plus 30s periodic check).
  - Pure-Go `composeContactSheetPNG` stacks `1..8` raw 1x strips vertically in memory (`(stripW+40) × (N*(stripH+4))`) with a 40px black gutter, bright yellow `#FFD400` 15×21px bitmap digits `0..7`, and 4px black separators. Offline scans batch 8 rows × 2 concurrent `ExtractYouTubeStrips` calls (strict `json_schema`, `enable_thinking: false`); live tracking sends 1-row contact sheets. Unavailable videos run full-frame `ExtractYouTubeFrameMeta`.
  - Always use `-update 1` on single-frame JPEG outputs (`CaptureFrameThumbnail` / Vision fallback frames).
- **Live + offline parity (zero oEmbed fallback):** Both `LiveSession` and `ExtractArchiveLinks` share `StripLayout`, `composeContactSheetPNG`, `VisionExtractor`, `StripTracker`, streaming `SpanCoalescer` (`minPresence = 4s`, `hideMergeWindow = 5m`), and `resolveAndMirrorSegment` (requiring `YOUTUBE_API_KEY` — zero keyless `oEmbed` fallback — with 50-ID batched YouTube Data API v3 BFS homoglyph expansion `I`/`l`/`1`, `O`/`0`/`Q`, `U`/`J`, `j`/`i`, `V`/`y`, `_`→`__` collapse recovery, homoglyph-normalized adjacent merging, and deduplicated MinIO thumbnails `assets/yt/<id>.jpg`). Both fail loudly if `Vision == nil` or `YOUTUBE_API_KEY` is missing.
- **Emit on switch:** Live links persist and push SSE `links.updated` when Forsen switches to a different video, hides >5m, leaves `Just Chatting`, or ends stream — so hiding & reopening the same video never duplicates. Post-stream `ReplaceAutoArchiveLinks` atomically replaces `source='auto'` rows while preserving admin `source='manual'` segments.
