# Video & Audio Compression Analysis for `forsen-vods`

> **Target Host**: `serv2` (`forsenXD`) — AMD EPYC 7K62 (48C/96T Zen 2, AVX2), 188 GiB RAM, NVIDIA RTX 4090 (48 GB, 2× 8th-gen NVENC/NVDEC), NVIDIA RTX 4060 Ti (16 GB, 1× 8th-gen NVENC/NVDEC), MinIO NVMe pool (~8.7 TB usable across `/data1..3`), FFmpeg 9.x (`n9.1`, `libsvtav1` v4.x, `av1_nvenc`, `hevc_nvenc`, `h264_nvenc`, `libx265`, `libvmaf`, `libopus`).

---

## 1. Executive Summary

Archiving daily 6-hour 1080p60 Twitch broadcasts (~19.3 GB/stream in raw source H.264) fills an 8.7 TB storage pool in **~1.23 years (~450 streams)**. To retain **3.5–4.5+ years** of archive on `serv2` with visually transparent quality, smooth browser scrubbing, and zero live-transcode GPU cost per viewer, we evaluated every viable classical codec, hardware encoder, and neural/AI video compression research system against the specific visual anatomy of Forsen's streams.

### Final Architectural Verdict

| Decision Area | Selected Standard | Rejected Alternatives & Why |
| :--- | :--- | :--- |
| **Archival Video Codec** | **Chunked, Chapter-Adaptive `libsvtav1` (v4.x, 10-bit `yuv420p10le`, Preset 5)** | `av1_nvenc` (no SCC -> 1.5–1.9× bloat on React/Chrome), `hevc_nvenc`/`libx265` (poor Firefox support), `VVenC` (0% browser HW decode), Neural codecs (`DCVC-RT`/talking-head — 0% browser decode, text smearing, <2% webcam ROI). |
| **Audio Codec** | **Source AAC-LC passthrough (`-c:a copy`, ~160 kbps)** | Opus 112k saves only ~130 MB/stream (<1%) and is **broken in Firefox fMP4 MSE**. |
| **Archival Packaging** | **CMAF fMP4 (`init.mp4` + 4s closed-GOP `.m4s`)** | Mixing H.264 + AV1 in one HLS playlist via `#EXT-X-DISCONTINUITY` (breaks MSE SourceBuffer switching across browsers). |
| **Expected Archive Size** | **~5.5–6.6 GB per 6h stream** (66–72% reduction) | Yields **~1,318–1,580 streams (~3.6–4.3 years)** in 8.7 TB. |
| **Wall-Clock Encode Time** | **~72–108 min per 6h stream** (12–16 parallel Go workers on EPYC 7K62) | Leaves GPUs completely idle for instant Mode B NVENC clips and thumbnail extraction. |

---

## 2. Source Baseline & Stream Anatomy

### 2.1 Twitch Source Bitrate & Storage Math

Forsen's Twitch ingest delivers 1080p60 (`1920×1080`, 60 fps, progressive) H.264 High Profile + 160 kbps 48 kHz stereo AAC-LC inside MPEG-TS segments:

| Metric | Value | Calculation |
| :--- | :--- | :--- |
| Video Bitrate (Avg / Range) | **7.0 Mbps** (6.0–8.5 Mbps) | Typical Twitch 1080p60 CBR/VBV ceiling |
| Audio Bitrate (AAC-LC) | **160 kbps** | `160,000 / 8 * 3600 = 72 MB/hr` |
| Combined Bitrate | **~7.16 Mbps** | `7.16e6 / 8 * 3600 = 3.22 GB/hr` |
| **6-Hour Stream (Raw Source)** | **~19.33 GB** | `3.22 GB/hr × 6 hr` (audio = **432 MB**, video = **18.90 GB**) |
| **Retention in 8.7 TB (Raw)** | **~450 streams (~1.23 years)** | `8,700 GB / 19.33 GB` (assuming 1 stream/day) |

*(Using decimal GB = $10^9$ bytes and TB = $10^{12}$ bytes consistently for bitrate math; `8.7 TB` usable MinIO space after parity/headroom.)*

### 2.2 Visual Anatomy of a Typical 6-Hour Broadcast

A single Forsen VOD is **not** homogeneous natural cinema; it is a sharp, chapter-segmented mix of screen content and game rendering:

1. **Intro / BRB / Technical Screens (~10–25 min/stream)**: Static or slowly looping artwork, countdowns, and chat overlays. Extremely compressible with Screen Content Coding (SCC).
2. **Just Chatting / YouTube React / Browser Links (~1.0–2.5 hr/stream)**: Crisp 1080p desktop/Chrome UI, high-contrast text, white/dark mode web pages, embedded 720p/1080p YouTube players, and a small static-background webcam overlay. Traditional natural-video motion estimation struggles on sub-pixel sharp UI text unless **Intra Block Copy (IntraBC)** and **Palette Mode** are active.
3. **2D / Isometric / Card / Strategy / Retro Games (~1.0–2.5 hr/stream)**: Sharp sprites, HUDs, text boxes, moderate global motion, crisp edges. Benefits heavily from auto-detected SCC (`scm=2`) and 10-bit internal precision (prevents banding on dark gradients).
4. **3D / FPS / High-Motion / Dark-Fog Games (~1.5–3.5 hr/stream)**: Complex textures, fast camera pans, particle effects, foliage, low-light gradients (e.g., soulslikes, shooters, survival games). Bitrate-dominant phase; requires slightly lower CRF to protect temporal stability and avoid macroblocking.
5. **Webcam Overlay (`~250×200` px)**:
   $$\text{Webcam Pixel Share} = \frac{250 \times 200}{1920 \times 1080} = \frac{50{,}000}{2{,}073{,}600} = \mathbf{2.41\%}$$
   This tiny fraction is critical when evaluating talking-head neural codecs (Section 6.3).

---

## 3. Classical Codec Benchmark Matrix on `serv2`

All estimates target perceptual transparency against the Twitch 7 Mbps H.264 source (**VMAF ≥ 93–95** mean, minimal p5 frame drops, zero UI text smearing) for a **6-hour 1080p60** stream (1,296,000 frames) with source AAC-LC copied (`432 MB`):

| Encoder / Profile | Target Settings | Avg Total Bitrate | Size / 6h VOD | Savings vs Source | Capacity in 8.7 TB (1/day) | Wall-Clock Time on `serv2` | Browser Support (2026) | Verdict |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Source H.264 (Baseline)** | Twitch 1080p60 + AAC 160k | ~7.16 Mbps | **19.3 GB** | 0% | ~450 VODs (~1.23 yr) | 0 min (direct copy) | 100% Universal | Live DVR only; too large for long-term archive |
| **`libsvtav1` v4.x (CPU, Chunked)** | 10-bit `yuv420p10le`, P5, `tune=0`, `scm=1/2`, `fast-decode=1`, `film-grain=0`, 4s closed GOP, chapter CRF 25–29 | **2.0–2.45 Mbps** | **5.5–6.6 GB** | **66–72%** | **~1,318–1,580 VODs (~3.6–4.3 yr)** | **~72–108 min** (12–16 workers on EPYC 7K62) | Chrome, Edge, Firefox, Safari (M3+/A17 Pro+) | **SELECTED ARCHIVAL STANDARD** |
| **`av1_nvenc` (Ada 8th-Gen GPU)** | 10-bit `p010le`, `p7`, `uhq`, `multipass fullres`, `aq=1`, 4s GOP | ~3.15 Mbps | **~8.5 GB** | ~56% | ~1,023 VODs (~2.80 yr) | **~30–45 min** (3 NVENC engines: 2×4090 + 1×4060 Ti) | Same as `libsvtav1` | **REJECTED for archive**: Lacks AV1 SCC (IntraBC/Palette); **1.5–1.9× larger** on Chrome/YouTube React |
| **`hevc_nvenc` (Ada 8th-Gen GPU)** | 10-bit, `p7`, `uhq`, `multipass fullres` | ~3.55 Mbps | **~9.6 GB** | ~50% | ~906 VODs (~2.48 yr) | ~25–35 min (3 NVENC engines) | Poor Firefox / Linux MSE support; patent encumbered | **REJECTED**: Worse compression AND worse browser compatibility |
| **`libx265` (CPU, Chunked)** | 10-bit `slow`, CRF 22–24 | ~3.15 Mbps | **~8.5 GB** | ~56% | ~1,023 VODs (~2.80 yr) | ~130–200 min (chunked EPYC) | Poor Firefox / Linux MSE support | **REJECTED**: Slower & ~35% larger than SVT-AV1 P5, worse browser support |
| **`VVenC` (H.266 / VVC, CPU)** | 10-bit `medium` | ~1.9–2.2 Mbps | **~5.1–6.0 GB** | ~69–74% | ~1,450–1,705 VODs (~4.0–4.7 yr) | **~4.5–9+ hours** (3–6× slower than SVT-AV1 P5) | **0% browser HW decode** in 2026 | **REJECTED**: Unplayable in browsers; terrible speed/savings ratio |

### Why `libsvtav1` v4.x Dominates `av1_nvenc` Specifically on Forsen's Streams

Hardware `av1_nvenc` on Ada Lovelace is remarkably fast (~200–300 FPS per engine), making it tempting at first glance. However, NVIDIA's 8th-gen NVENC silicon **does not implement AV1 Screen Content Coding tools (IntraBC and Palette Mode)**.

On Forsen's Just Chatting / YouTube React segments (often 25–45% of a broadcast):
- Sharp text, browser tabs, YouTube comments, and repeated UI glyphs force `av1_nvenc` to burn transform coefficients to avoid ringing, inflating React segments by **1.5× to 1.9×** relative to `libsvtav1` with `scm=1` or `scm=2`.
- Across a mixed 6-hour VOD, `libsvtav1` Preset 5 saves an extra **~2.0–3.0 GB per stream** over `av1_nvenc` (worth **+300 to +550 additional streams** in 8.7 TB) while running comfortably overnight on the otherwise idle 48-core EPYC 7K62 in ~72–108 minutes.
- Furthermore, reserving the RTX 4090 and RTX 4060 Ti GPUs keeps NVENC/NVDEC completely uncontested for low-latency **Mode B (`Exact H.264 MP4`)** user clip exports and fast NVDEC thumbnail sprite generation.

### Critical SVT-AV1 v4.x Parameter Notes

1. **`lp=2` is NOT a raw thread count!** In SVT-AV1, `--lp` (`level-of-parallelism`) is an integer tier from `0` to `6` that governs internal picture/tile/row-MT parallelism (`lp=1` minimal, `lp=2` balanced for chunked workers, `lp=0` auto-scales to all host cores and causes severe thread thrashing when running multiple workers!). Always pair `lp=2:pin=0` when running 12–16 parallel Go FFmpeg workers on a 48C/96T EPYC.
2. **10-bit (`-pix_fmt yuv420p10le`) even from 8-bit H.264 source**: Internal 10-bit coding improves AV1 compression efficiency by ~4–7% and eliminates dark-scene banding in horror/soulslike games at negligible decode overhead.
3. **`tune=0` (VQ / Psychovisual)**: Prefer `tune=0` over `tune=1` (PSNR) or `tune=2` (SSIM) to preserve visual sharpness on textures and faces without over-smoothing.
4. **`fast-decode=1`**: Slightly relaxes loop-restoration/CDEF complexity so software `dav1d` decoders on older x86/ARM laptops handle 1080p60 smoothly with minimal (~1–2%) bitrate penalty.
5. **`film-grain=0`**: Game and desktop captures do not have photographic film grain; disabling synthesis avoids synthetic shimmer over clean HUDs and speeds up encoding.
6. **Closed 4-Second GOP (`keyint=240:irefresh-type=2:scd=1`)**:
   - At 60 fps, `keyint=240` enforces a clean IDR keyframe (`irefresh-type=2` = Closed GOP, never Open GOP CRA!) every **4.000 seconds** (or `4 * round(fps)` if a stream drops to 30 fps).
   - Closed GOPs are **mandatory** for clean HLS `.m4s` segment boundaries, instant seeking, and zero-artifact Mode A (`Fast Copy`) clip extraction.
   - `scd=1` inserts additional keyframes at true scene cuts while preserving segment alignment.

---

## 4. Audio Codec Analysis

| Audio Strategy | Bitrate | Size / 6h VOD | Share of 6.0 GB AV1 VOD | Browser fMP4 MSE Support | Verdict |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **AAC-LC Passthrough (`-c:a copy`)** | ~160 kbps | **432 MB** | 7.2% | **100%** (Chrome, Firefox, Safari, Edge) | **REQUIRED** |
| **Opus Re-encode (`libopus -b:a 112k`)** | 112 kbps | **302 MB** | 5.0% | **BROKEN in Firefox fMP4 MSE** | **FORBIDDEN** |

**Engineering Rationale**:
- Transcoding 160 kbps AAC-LC to 112 kbps Opus saves only **~130 MB per 6h VOD** (**<0.7%** of source size, **~2%** of AV1 archive size), introduces lossy generation degradation, and **breaks playback in Firefox** because Firefox's MSE ISO-BMFF/fMP4 parser rejects or mishandles Opus tracks in CMAF HLS segments.
- Passing `-c:a copy` is zero-CPU, lossless relative to Twitch ingest, and guarantees universal playback across every browser and Mode A MP4 clip export.

---

## 5. Browser Decode Compatibility & Playlist Invariant

### 5.1 2026 Client Decode Matrix for 10-bit 1080p60 AV1 (CMAF fMP4 + AAC-LC)

| Client / Platform | AV1 Decode Path | Playback Status |
| :--- | :--- | :--- |
| **Chrome / Chromium / Edge (Desktop & Android)** | Hardware (RTX 30+/RX 6000+/Intel Xe+/Snapdragon 8 Gen 2+) or `dav1d` SW fallback | **Full Support** (`fast-decode=1` keeps SW CPU <25%) |
| **Firefox (Desktop & Android)** | Hardware or `dav1d` SW fallback | **Full Support** (requires AAC-LC, not Opus) |
| **Safari on Apple M3+ Mac / iPad & iPhone 15 Pro+ (A17 Pro+)** | Hardware AV1 | **Full Support** |
| **Safari on Older Apple Devices (M1/M2 Mac, iPhone ≤14 / 15 non-Pro)** | No HW AV1; Safari does not enable SW AV1 in native `<video>` | **Unsupported in Safari** (users on M1/M2 Mac can use Chrome/Firefox; downloadable Mode B clips are always H.264 MP4) |

### 5.2 Why We NEVER Mix H.264 and AV1 via `#EXT-X-DISCONTINUITY`

A common anti-pattern in DIY VOD systems is appending live H.264 segments and post-transcoded AV1 segments into a single `.m3u8` playlist separated by `#EXT-X-DISCONTINUITY`, or hot-swapping segments in place. **We explicitly forbid this:**
1. MSE `SourceBuffer.changeType()` across codec families (`avc1` <-> `av01`) combined with container changes (MPEG-TS <-> fMP4) is fragile in `hls.js` and fails silently or stalls audio/video sync in Safari and Firefox.
2. Live archives serve their own clean H.264 MPEG-TS playlist (`archives/{id}/h264/playlist.m3u8`).
3. Once post-stream SVT-AV1 transcoding finishes and passes verification, the archive atomically switches `archives.active_codec` from `'h264'` to `'av1'`, pointing new playback sessions to the clean standalone CMAF fMP4 playlist (`archives/{id}/av1/playlist.m3u8`).

---

## 6. AI / Neural Video Compression Evaluation

We rigorously evaluated whether modern AI/neural video codecs can outperform `libsvtav1` on `serv2` (which has an RTX 4090 48 GB). Every major paradigm fails on **deployability, encode throughput, visual fidelity on UI text, or pixel-budget math**:

### 6.1 End-to-End Neural Video Codecs (`DCVC-DC`, `DCVC-FM`, `DCVC-RT`)

| Model | Encode Speed (RTX 4090, 1080p) | Wall-Clock / 6h VOD (1.3M frames) | Compression vs Classical | Fatal Blockers for `forsen-vods` |
| :--- | :--- | :--- | :--- | :--- |
| **`DCVC-DC` / `DCVC-FM`** | ~6–8 FPS | **~45–60 hours / stream** | ~15–20% over VTM on natural scenes | Cannot even keep up with daily streams (7.5–10× slower than real-time!); zero browser support. |
| **`DCVC-RT` (CVPR 2025)** | >100 FPS | ~3.5 hours / stream | ~21% BD-rate over VTM on natural camera footage | **0% browser decode**: requires live server-side GPU decode + re-encode per concurrent viewer (destroys Nginx static caching & caps concurrency). **Breaks scrubbing** (long neural temporal state chains). **Smears crisp UI text/chat** (trained on natural camera footage, not pixel-sharp desktop/HUD text). |

### 6.2 Implicit Neural Representations (`Cool-Chic`, `C3`)

- `Cool-Chic` / `C3` achieve tiny bitstreams by running gradient-descent overfitting of tiny MLPs + latent grids per frame or per short GOP.
- Even with aggressive GPU acceleration, overfitting 1,296,000 frames per 6-hour VOD takes **weeks to months per single stream**, and still lacks native browser `<video>` decoding. Completely non-viable.

### 6.3 Talking-Head / Face-Driven Neural Codecs (`NVIDIA Maxine`, `face-vid2vid`, `LivePortrait`, `FOMM`)

Splitting the webcam overlay from the game feed and encoding the face with keypoint-driven neural reenactment is frequently suggested for streamer archives. **The pixel math immediately kills this idea:**

- Forsen's webcam occupies approximately **`250×200` pixels = 50,000 px**, which is **2.41% of a 1080p frame** (`2,073,600` px).
- Inside an already-compressed 6.6 GB AV1 VOD, the mostly-static webcam region consumes only **~0.10–0.25 GB** across an entire 6-hour stream.
- Even if a neural face codec compressed the webcam by 90% with zero overhead, total archive savings would be **<2% (~90–220 MB per 6h stream, ~120 MB typical)**.
- **Failure modes incurred for ~120 MB**:
  - Uncanny identity drift and dead-eye artifacts over 6-hour sessions.
  - Severe hallucination/melting on occlusions (drinking from a bottle, hands on face, adjusting headset, leaning out of frame).
  - Requires custom client-side WebGPU/WASM neural inference + canvas compositing, breaking native `<video>`, fullscreen, PiP, and MP4 clip exports.

### 6.4 Cross-Stream Intro / BRB Screen Deduplication

- Forsen reuses intro screens and BRB loops across streams.
- Because SVT-AV1 with `scm=1` already crushes static/looping 1080p screens to ~150–400 kbps, a 15-minute intro/BRB segment weighs only **~10–35 MB per stream** (**0.2–0.5%** of a 6.0 GB VOD).
- Optional content-addressed segment deduplication at the HLS manifest level is clean and harmless as a future optimization, but it is **not** a major storage lever and does not justify complicating initial ingest/GC.

---

## 7. High-ROI Production Strategy: Chapter-Adaptive Chunked SVT-AV1

Instead of exotic neural codecs, the highest real-world ROI on `serv2` comes from combining **domain knowledge we already capture** (exact Twitch `archive_chapters` game/category transitions) with **parallel chunked SVT-AV1 v4.x** and **strict CMAF fMP4 packaging**.

### 7.1 Chapter-Driven Encoding Profiles

Every 60–120 second transcode chunk is tagged with its active Twitch chapter (`game_id` / `game_name`) and assigned one of three calibrated profiles:

| Profile | Trigger Categories / Heuristics | SVT-AV1 Params Override | Target CRF | Expected Video Bitrate | Rationale |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **`react`** | `Just Chatting`, `Special Events`, `Watch Parties`, `Pools...`, `Art`, `Software and Game Development`, `BRB` / static-motion chunks | `scm=1` (forced SCC: IntraBC + Palette active) | **29** | ~0.7–1.4 Mbps | Forces SCC on crisp desktop text, Chrome UI, and YouTube embeds; huge bitrate collapse with razor-sharp text. |
| **`game_2d`** | 2D, pixel art, card games (`Hearthstone`, `Slay the Spire`, `Balatro`), strategy, isometric, retro, default fallback | `scm=2` (auto content-adaptive SCC) | **26** | ~1.6–2.3 Mbps | Auto-enables SCC on menus/HUDs while maintaining clean motion estimation during gameplay. |
| **`game_3d`** | 3D/FPS/high-motion/dark foliage games (curated allowlist + automatic fallback when chunk source bitrate > 7.2 Mbps & high temporal complexity) | `scm=2` (auto content-adaptive SCC) | **25** | ~2.3–3.2 Mbps | Extra headroom for fast camera sweeps, particles, grass, and dark corridors. |

### 7.2 Shared Decoder-Configuration Invariants (Mandatory Across All Chunks)

Because chunks encoded with different profiles (`react`, `game_2d`, `game_3d`) are concatenated/packaged into **one single CMAF fMP4 HLS playlist sharing one `init.mp4`**, every chunk **MUST** share identical sequence-header / `av1C` parameters:

```text
-pix_fmt yuv420p10le
-r 60 (or locked constant source fps; never drift timebases)
-c:v libsvtav1
-preset 5
-crf <29|26|25>
-svtav1-params "tune=0:scm=<1|2>:fast-decode=1:film-grain=0:keyint=240:irefresh-type=2:scd=1:lp=2:pin=0:color-primaries=bt709:transfer-characteristics=bt709:matrix-coefficients=bt709:color-range=tv"
-c:a copy
```

*Invariant check*:
- **1080p Resolution Preservation (No Silent Downgrade)**: Archival SVT-AV1 transcoding and Mode B NVENC clip exports **NEVER** downscale. Every transcoded chunk must preserve the exact source resolution (`1920×1080`, asserted `height >= 1080`) and is verified via `ffprobe` (`width`, `height`, `r_frame_rate`) before atomic promotion to `active_codec = 'av1'`.
- Changing `crf` and `scm` per chunk does **not** alter the AV1 Sequence Header (`av1C` profile/level/bit-depth/chroma/colorimetry), so every `.m4s` segment plays seamlessly under a single `init.mp4` in `hls.js` and native Safari!

### 7.3 Parallelism & Resource Budget on `serv2`

| Resource | Available on `serv2` | Production Allocation | Headroom |
| :--- | :--- | :--- | :--- |
| **CPU Cores / Threads** | 48C / 96T (EPYC 7K62) | **12–14 concurrent FFmpeg workers** (`lp=2:pin=0` -> ~6–7 active threads each = ~78–92 threads) | Leaves 4–12 threads free for Go web server, live HLS ingest, PostgreSQL, MinIO, Nginx |
| **System RAM** | 188 GiB | ~3.0–3.5 GiB per SVT-AV1 1080p worker = **~36–49 GiB** | >130 GiB free (including 80 GiB `/tmp` tmpfs headroom) |
| **Scratch Space (`/tmp/forsen-vods`)** | 80 GiB tmpfs | Only active chunks (~14 workers × ~150 MB in + ~50 MB out = **~2.8 GiB** peak!) | Never stages full 19.3 GB stream; strictly enforces ≥15 GiB free guard |
| **GPUs (4090 + 4060 Ti)** | 3× 8th-gen NVENC/NVDEC | **0%** used by archival transcode | 100% available for Mode B clips & fast thumbnail sprites |
| **Wall-Clock Throughput** | ~16–22 FPS per worker × 12–14 workers = **~200–300 aggregate FPS** | 1,296,000 frames / 200–300 FPS = **~72–108 minutes** per 6h VOD | Easily clears a daily 6h stream before the next broadcast |

---

## 8. `serv2` Empirical Calibration Plan (`forsen-vods bench`)

Before locking production CRF numbers (`29 / 26 / 25`) for archival deletion of raw H.264 sources, we include a built-in CLI benchmark subcommand **`forsen-vods bench`** that runs directly on `serv2` against real recorded Forsen clips using FFmpeg 9.x's built-in `libvmaf`.

### 8.1 Calibration Corpus (4 × 60-Second Representative Source Clips)

| Sample ID | Stream Scene | Key Failure Mode Tested |
| :--- | :--- | :--- |
| `clip_react` | Just Chatting: Chrome + YouTube video + 250×200 webcam | UI text crispness, SCC `scm=1` vs `scm=2` bitrate ratio |
| `clip_2d` | 2D / Card / Isometric gameplay with crisp HUD | Edge ringing, HUD sharpness, 10-bit gradient smoothness |
| `clip_3d_fast` | Fast 3D / FPS / foliage motion | Temporal blocking, p5 VMAF floor during pans |
| `clip_3d_dark` | Low-light / fog / horror / soulslike scene | Dark-area banding & shadow crush |

### 8.2 `forsen-vods bench` Execution Matrix & Acceptance Criteria

Running:
```bash
forsen-vods bench \
  --samples /tmp/forsen-vods/bench/ \
  --presets 4,5,6 \
  --crfs 24,25,26,28,29,31 \
  --compare-nvenc \
  --workers 12 \
  --out /tmp/forsen-vods/bench/report.json
```

For each `(sample, encoder, preset, crf, scm)` tuple, `forsen-vods bench` measures and outputs a Markdown + JSON report containing:
1. **Encoded Bitrate (kbps)** & **Size Ratio (%)** vs source.
2. **Per-Worker FPS** & **Projected 6h Wall-Clock Time** at `N` parallel workers on EPYC 7K62.
3. **VMAF (`libvmaf`)**: Mean, Harmonic Mean, **p5 (5th percentile worst frames)**, and **p1**.
4. **Acceptance Gates** before production CRF sign-off:
   - `VMAF Mean ≥ 94.0` and `VMAF p5 ≥ 89.0` on `clip_3d_fast` and `clip_3d_dark`.
   - `VMAF Mean ≥ 95.0` and zero visible text haloing on `clip_react` (verifying `scm=1` beats `av1_nvenc` by ≥35%).
   - Verified single-`init.mp4` concat playback across mixed `react` + `game_2d` + `game_3d` chunks in both Chrome (`hls.js`) and Firefox (`hls.js`).
