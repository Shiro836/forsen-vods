#!/usr/bin/env python3
"""Download real Just Chatting AV1 fMP4 HLS segments for the links golden test suite.

Reads archive IDs and Just Chatting end timestamps from
internal/links/testdata/golden_expectations.json and downloads init.mp4,
trimmed segments.json, and all covering seg_*.m4s files into
testdata/links_golden/<archive_id>/ (gitignored).
"""

import concurrent.futures
import json
import os
import sys
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
MANIFEST_PATH = REPO_ROOT / "internal" / "links" / "testdata" / "golden_expectations.json"
OUT_ROOT = REPO_ROOT / "testdata" / "links_golden"
BASE_URL = os.environ.get("GOLDEN_MEDIA_BASE_URL", "https://vods.forsen.fun/media").rstrip("/")
WORKERS = int(os.environ.get("GOLDEN_FETCH_WORKERS", "16"))


def download_file(url: str, dst: Path) -> int:
    if dst.exists() and dst.stat().st_size > 0:
        return 0
    tmp = dst.with_suffix(dst.suffix + ".tmp")
    with urllib.request.urlopen(url, timeout=60) as resp:
        data = resp.read()
    tmp.write_bytes(data)
    tmp.replace(dst)
    return len(data)


def fetch_vod(entry: dict) -> None:
    aid = entry["archive_id"]
    day = entry.get("day", "")
    jc_end_ms = max(ch["offset_ms"] + ch["duration_ms"] for ch in entry["chapters"])
    out_dir = OUT_ROOT / aid
    out_dir.mkdir(parents=True, exist_ok=True)

    codec = entry.get("codec", "av1")
    seg_idx_url = f"{BASE_URL}/archives/{aid}/{codec}/segments.json"
    idx = json.loads(urllib.request.urlopen(seg_idx_url, timeout=30).read())
    segs = [s for s in idx["segments"] if s["start_ms"] < jc_end_ms]

    # Write trimmed segments.json matching the local Just Chatting slice.
    trimmed = dict(idx)
    trimmed["segments"] = segs
    if segs:
        trimmed["total_duration_ms"] = segs[-1]["start_ms"] + segs[-1]["duration_ms"]
    (out_dir / "segments.json").write_text(json.dumps(trimmed, indent=2) + "\n")

    tasks = []
    init_key = idx.get("init_key", "")
    if init_key:
        tasks.append((f"{BASE_URL}/{init_key}", out_dir / "init.mp4"))
    for s in segs:
        key = s["key"]
        fname = key.rsplit("/", 1)[-1]
        tasks.append((f"{BASE_URL}/{key}", out_dir / fname))

    downloaded_bytes = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = [ex.submit(download_file, url, dst) for url, dst in tasks]
        for fut in concurrent.futures.as_completed(futs):
            downloaded_bytes += fut.result()

    print(f"[{day} {aid[:8]}] {len(segs)} segments ready ({downloaded_bytes / 1048576:.1f} MB newly fetched)", flush=True)


def main() -> int:
    if not MANIFEST_PATH.exists():
        print(f"manifest not found: {MANIFEST_PATH}", file=sys.stderr)
        return 1
    manifest = json.loads(MANIFEST_PATH.read_text())
    vods = manifest.get("vods", [])
    filter_ids = set(sys.argv[1:])
    for entry in vods:
        if filter_ids and entry["archive_id"] not in filter_ids and entry["archive_id"][:8] not in filter_ids:
            continue
        fetch_vod(entry)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
