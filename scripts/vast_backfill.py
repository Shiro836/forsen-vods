#!/usr/bin/env python3
"""Orchestrate parallel Twitch VOD AV1 + sprite transcoding on Vast.ai GPUs.

Flow:
  1. Runs `forsen-vods prepare-remote` on serv2 (via SSH) to resolve 1080p60
     Twitch VOD playlists (using serv2's Helsinki proxy), import chapters +
     JustLog chat, and issue signed single-archive upload tokens.
  2. Rents cheap verified Ada/Blackwell AV1 GPUs via `vastai` CLI (excluding
     known-bad machines/hosts and blocked countries), staggered so completed
     workers don't all pile up on serv2's 1 Gbps ingress at once.
  3. Uploads the static `forsen-vods` binary + `job.json`, installs a static
     CUDA-enabled FFmpeg (BtbN GPL build) inside the container, and runs
     `forsen-vods remote-transcode`.
  4. The worker downloads `.ts` segments from its own IP, encodes 8-bit AV1
     CMAF + WebP hover sprites + poster.webp, validates via ffprobe, and
     streams a single `.tar` bundle directly to serv2's HTTPS endpoint.
  5. Always destroys the Vast.ai instance on completion, error, timeout, or
     Ctrl-C, and logs failing machines/hosts to `~/.config/forsen-vods/vast_bad_hosts.json`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

DEFAULT_BAD_HOSTS = Path.home() / ".config" / "forsen-vods" / "vast_bad_hosts.json"
DEFAULT_LOG_DIR = Path("/tmp/vast_backfill_logs")
DEFAULT_IMAGE = "nvidia/cuda:12.8.1-runtime-ubuntu24.04"
DEFAULT_VM_TEMPLATE = "2c18cabd8f2f0525c2ff8446f5d4e063"  # Official Vast.ai Ubuntu 22.04 KVM VM
FFMPEG_URL = "https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-n8.1-latest-linux64-gpl-8.1.tar.xz"

AV1_GPUS = [
    "RTX_4060", "RTX_4060_Ti", "RTX_4070", "RTX_4070S",
    "RTX_4070_Ti", "RTX_4070_Ti_S", "RTX_4080", "RTX_4080S",
    "RTX_4090", "RTX_5070", "RTX_5070_Ti", "RTX_5080", "RTX_5090",
    "L4", "L40", "L40S",
]
DUAL_NVENC_GPUS = {
    "RTX 4070 Ti", "RTX 4070 Ti S", "RTX 4080", "RTX 4080S", "RTX 4090",
    "RTX 5070 Ti", "RTX 5080", "RTX 5090", "L4", "L40", "L40S",
}
EU_CODES = {
    "FI", "DE", "NL", "PL", "SE", "NO", "FR", "CZ", "GB", "CH", "AT",
    "EE", "LV", "LT", "ES", "IT", "RO", "BG", "HU", "SK", "DK", "BE",
    "IE", "PT", "LU", "SI", "HR",
}
DEFAULT_EXCLUDED_COUNTRIES = {"KR", "RU", "BY", "KP", "IR", "CN"}
HOST_BAN_STRIKES = 2

_print_lock = threading.Lock()
_active_lock = threading.Lock()
_active_instances: set[int] = set()
_stop_event = threading.Event()


def log(msg: str) -> None:
    ts = dt.datetime.now().strftime("%H:%M:%S")
    with _print_lock:
        print(f"[{ts}] {msg}", flush=True)


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def find_vastai_bin() -> str:
    found = shutil.which("vastai")
    if found:
        return found
    candidate = Path.home() / ".local" / "bin" / "vastai"
    if candidate.is_file():
        return str(candidate)
    raise SystemExit("error: `vastai` CLI not found in PATH or ~/.local/bin/vastai")


def run_cmd(cmd: list[str], *, timeout: int | None = None, check: bool = True, capture: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        timeout=timeout,
        check=check,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )


class BadHostStore:
    """Thread-safe persistent notes of bad Vast.ai machines and hosts."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()
        self.data: dict[str, Any] = {"machines": {}, "hosts": {}}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self.data["machines"] = dict(raw.get("machines", {}))
                self.data["hosts"] = dict(raw.get("hosts", {}))
        except Exception as exc:
            log(f"warn: failed to load bad hosts file {self.path}: {exc}")

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        tmp.replace(self.path)

    def is_blocked(self, machine_id: Any, host_id: Any) -> bool:
        with self._lock:
            if machine_id is not None and str(machine_id) in self.data["machines"]:
                return True
            if host_id is not None:
                h = self.data["hosts"].get(str(host_id))
                if h and int(h.get("strikes", 0)) >= HOST_BAN_STRIKES:
                    return True
            return False

    def record_failure(self, offer: dict[str, Any], reason: str, vod_id: str) -> None:
        mid = str(offer.get("machine_id", offer.get("id", "unknown")))
        hid = str(offer.get("host_id", "unknown"))
        entry = {
            "at": utc_now_iso(),
            "reason": reason[:500],
            "vod_id": vod_id,
            "gpu_name": offer.get("gpu_name", ""),
            "geolocation": offer.get("geolocation", ""),
            "host_id": hid,
            "dph_total": offer.get("dph_total"),
        }
        with self._lock:
            prev = self.data["machines"].get(mid, {"failures": []})
            failures = list(prev.get("failures", []))
            failures.append(entry)
            self.data["machines"][mid] = {
                "machine_id": mid,
                "host_id": hid,
                "gpu_name": entry["gpu_name"],
                "geolocation": entry["geolocation"],
                "last_failed_at": entry["at"],
                "last_reason": entry["reason"],
                "strikes": len(failures),
                "failures": failures[-10:],
            }
            if hid != "unknown":
                hprev = self.data["hosts"].get(hid, {"strikes": 0, "machines": []})
                machines = sorted(set(hprev.get("machines", [])) | {mid})
                strikes = int(hprev.get("strikes", 0)) + 1
                self.data["hosts"][hid] = {
                    "host_id": hid,
                    "strikes": strikes,
                    "banned": strikes >= HOST_BAN_STRIKES,
                    "machines": machines,
                    "last_failed_at": entry["at"],
                    "last_reason": entry["reason"],
                }
            self._save()
        log(f"BAD HOST recorded: machine={mid} host={hid} ({entry['gpu_name']}, {entry['geolocation']}) reason={entry['reason']}")

    def unban_machine(self, machine_id: str) -> bool:
        with self._lock:
            removed = self.data["machines"].pop(str(machine_id), None)
            if removed is None:
                return False
            hid = str(removed.get("host_id", ""))
            if hid in self.data["hosts"]:
                h = self.data["hosts"][hid]
                h["machines"] = [m for m in h.get("machines", []) if m != str(machine_id)]
                h["strikes"] = max(0, int(h.get("strikes", 1)) - int(removed.get("strikes", 1)))
                h["banned"] = h["strikes"] >= HOST_BAN_STRIKES
                if h["strikes"] == 0:
                    del self.data["hosts"][hid]
            self._save()
            return True

    def dump_summary(self) -> str:
        with self._lock:
            lines = [f"Bad hosts file: {self.path}"]
            machines = self.data["machines"]
            hosts = self.data["hosts"]
            lines.append(f"Blocked machines ({len(machines)}):")
            for mid, info in sorted(machines.items(), key=lambda kv: kv[1].get("last_failed_at", ""), reverse=True):
                lines.append(
                    f"  machine={mid} host={info.get('host_id')} strikes={info.get('strikes')} "
                    f"{info.get('gpu_name')} ({info.get('geolocation')}) "
                    f"[{info.get('last_failed_at')}] {info.get('last_reason')}"
                )
            banned_hosts = [h for h in hosts.values() if h.get("banned")]
            lines.append(f"Auto-banned hosts ({len(banned_hosts)}, >= {HOST_BAN_STRIKES} strikes):")
            for h in banned_hosts:
                lines.append(
                    f"  host={h['host_id']} strikes={h['strikes']} machines={h['machines']} "
                    f"[{h.get('last_failed_at')}] {h.get('last_reason')}"
                )
            return "\n".join(lines)


def country_code(geo: str) -> str:
    if not geo:
        return ""
    parts = [p.strip() for p in geo.split(",") if p.strip()]
    return parts[-1].upper() if parts else ""


def estimate_vod_cost(offer: dict[str, Any], duration_hours: float = 6.0) -> tuple[float, float, float, float]:
    scale = max(duration_hours / 6.0, 0.25)
    dl_gb = 14.5 * scale
    ul_gb = 9.0 * scale
    gpu = str(offer.get("gpu_name", ""))
    if "5090" in gpu:
        hrs = 0.42 * scale
    elif gpu in DUAL_NVENC_GPUS:
        hrs = 0.58 * scale
    else:
        hrs = 1.08 * scale
    dph = float(offer.get("dph_total", 99.0))
    comp = dph * hrs
    bw = dl_gb * float(offer.get("inet_down_cost", 0.0)) + ul_gb * float(offer.get("inet_up_cost", 0.0))
    return comp + bw, comp, bw, hrs


def search_offers(
    vastai: str,
    *,
    disk_gb: int,
    min_bw_mbps: int,
    eu_only: bool,
    excluded_countries: set[str],
    bad_hosts: BadHostStore,
    claimed_offers: set[int],
    max_cost_per_vod: float,
    include_unverified: bool,
    use_vm: bool = True,
    duration_hours: float = 6.0,
) -> list[dict[str, Any]]:
    gpu_list = ",".join(AV1_GPUS)
    query = (
        f"gpu_name in [{gpu_list}] num_gpus=1 "
        f"inet_down>={min_bw_mbps} inet_up>={min_bw_mbps} "
        f"disk_space>={disk_gb} rentable=true"
    )
    if use_vm:
        query += " vms_enabled=true cpu_arch=amd64"
    if not include_unverified:
        query += " verified=true"
    res = None
    last_err: Exception | None = None
    for _ in range(5):
        try:
            r = run_cmd([vastai, "search", "offers", query, "-o", "dph+", "--limit", "500", "--raw"], timeout=45, check=False)
            if r.returncode == 0 and r.stdout.strip():
                res = r
                break
            last_err = RuntimeError(f"vastai search rc={r.returncode}: {r.stderr.strip()}")
        except Exception as exc:
            last_err = exc
        time.sleep(10)
    if res is None:
        log(f"warn: search_offers failed after 5 retries: {last_err}")
        return []
    rows = json.loads(res.stdout)
    filtered: list[dict[str, Any]] = []
    for r in rows:
        oid = int(r["id"])
        if oid in claimed_offers:
            continue
        if bad_hosts.is_blocked(r.get("machine_id"), r.get("host_id")):
            continue
        cc = country_code(str(r.get("geolocation", "")))
        if cc in excluded_countries:
            continue
        if eu_only and cc not in EU_CODES:
            continue
        drv = str(r.get("driver_version", ""))
        try:
            major = int(drv.split(".")[0])
            if major < 550:
                continue
        except (ValueError, IndexError):
            pass
        tot, _, _, _ = estimate_vod_cost(r, duration_hours)
        if max_cost_per_vod > 0 and tot > max_cost_per_vod * max(duration_hours / 6.0, 1.0):
            continue
        filtered.append(r)
    filtered.sort(key=lambda r: estimate_vod_cost(r, duration_hours)[0])
    return filtered


def destroy_instance(vastai: str, inst_id: int) -> None:
    destroyed = False
    for attempt in range(1, 6):
        try:
            res = run_cmd([vastai, "destroy", "instance", "-y", str(inst_id), "--raw"], timeout=30, check=False)
            if res.returncode == 0:
                log(f"destroyed instance {inst_id}")
                destroyed = True
                break
            log(f"warn: destroy instance {inst_id} attempt {attempt}/5 failed (rc={res.returncode}): {res.stderr.strip()}")
        except Exception as exc:
            log(f"warn: destroy instance {inst_id} attempt {attempt}/5 error: {exc}")
        time.sleep(5)
    if not destroyed:
        log(f"ERROR: failed to destroy instance {inst_id} after 5 attempts — run: vastai destroy instance {inst_id}")
    with _active_lock:
        _active_instances.discard(inst_id)


def destroy_all_active(vastai: str) -> None:
    with _active_lock:
        ids = list(_active_instances)
    for iid in ids:
        destroy_instance(vastai, iid)


def create_instance(vastai: str, offer_id: int, disk_gb: int, image: str, label: str, *, use_vm: bool = True, vm_template: str = DEFAULT_VM_TEMPLATE) -> int:
    if use_vm:
        cmd = [
            vastai, "create", "instance", str(offer_id),
            "--template_hash", vm_template,
            "--disk", str(disk_gb),
            "--ssh", "--direct", "--cancel-unavail",
            "--label", label,
            "--raw",
        ]
    else:
        cmd = [
            vastai, "create", "instance", str(offer_id),
            "--image", image,
            "--disk", str(disk_gb),
            "--ssh", "--direct", "--cancel-unavail",
            "--env=-e NVIDIA_DRIVER_CAPABILITIES=all",
            "--label", label,
            "--raw",
        ]
    res = run_cmd(cmd, timeout=45)
    data = json.loads(res.stdout)
    inst_id = int(data["new_contract"])
    with _active_lock:
        _active_instances.add(inst_id)
    return inst_id


def wait_for_ssh(vastai: str, inst_id: int, timeout_s: int = 300) -> tuple[str, int]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and not _stop_event.is_set():
        res = run_cmd([vastai, "show", "instance", str(inst_id), "--raw"], timeout=30, check=False)
        if res.returncode == 0 and res.stdout.strip():
            info = json.loads(res.stdout)
            status = str(info.get("actual_status", info.get("cur_state", "")))
            if status == "running":
                candidates: list[tuple[str, int]] = []
                pub_ip = str(info.get("public_ipaddr") or "").strip()
                ports = info.get("ports") or {}
                tcp22 = ports.get("22/tcp") if isinstance(ports, dict) else None
                if pub_ip and isinstance(tcp22, list) and tcp22:
                    hp = int(tcp22[0].get("HostPort") or 0)
                    if hp > 0:
                        candidates.append((pub_ip, hp))
                ssh_host = str(info.get("ssh_host") or "").strip()
                ssh_port = int(info.get("ssh_port") or 0)
                if ssh_host and ssh_port > 0:
                    candidates.append((ssh_host, ssh_port))
                for host, port in candidates:
                    probe = run_cmd(
                        ssh_base_cmd(host, port) + ["echo ok"],
                        timeout=10,
                        check=False,
                    )
                    if probe.returncode == 0 and "ok" in probe.stdout:
                        return host, port
        time.sleep(5)
    raise RuntimeError(f"SSH not ready within {timeout_s}s")


def ssh_base_cmd(host: str, port: int) -> list[str]:
    return [
        "ssh",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=15",
        "-o", "ServerAliveInterval=30",
        "-o", "ServerAliveCountMax=6",
        "-o", "BatchMode=yes",
        "-p", str(port),
        f"root@{host}",
    ]


def scp_file(local_path: Path, host: str, port: int, remote_path: str, timeout_s: int = 180) -> None:
    cmd = [
        "scp",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=15",
        "-o", "BatchMode=yes",
        "-P", str(port),
        str(local_path),
        f"root@{host}:{remote_path}",
    ]
    res = run_cmd(cmd, timeout=timeout_s, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"scp {local_path.name} failed: {res.stderr.strip()}")


def prepare_jobs_on_serv2(ssh_host: str, vod_id: str | None, limit: int, skip_chat: bool, no_sprites: bool, tmp_dir: Path) -> list[Path]:
    remote_cmd = ["cd", "~/repos/forsen-vods", "&&", "./bin/forsen-vods", "prepare-remote"]
    if vod_id:
        remote_cmd += ["--vod-id", vod_id]
    else:
        remote_cmd += ["--limit", str(limit)]
    if skip_chat:
        remote_cmd.append("--skip-chat")
    if no_sprites:
        remote_cmd.append("--no-sprites")

    log(f"preparing remote job manifests on {ssh_host}...")
    res = run_cmd(["ssh", "-o", "BatchMode=yes", ssh_host, " ".join(remote_cmd)], timeout=600)
    report = json.loads(res.stdout)
    log(
        f"prepare-remote: checked={report.get('checked')} prepared={report.get('prepared')} "
        f"skipped={report.get('skipped')} failed={report.get('failed')}"
    )
    paths: list[Path] = []
    for job in report.get("jobs", []):
        p = tmp_dir / f"{job['twitch_vod_id']}.json"
        p.write_text(json.dumps(job), encoding="utf-8")
        paths.append(p)
    return paths


def check_vod_ready_on_serv2(ssh_host: str, vod_id: str) -> bool:
    sql = f"SELECT status FROM archives WHERE twitch_vod_id = '{vod_id}' LIMIT 1;"
    cmd = f'docker exec forsen-vods-postgres sh -c "psql -tAc \\"{sql}\\" -U \\"\\$POSTGRES_USER\\" -d \\"\\$POSTGRES_DB\\""'
    r = run_cmd(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", ssh_host, cmd], timeout=20, check=False)
    return r.returncode == 0 and r.stdout.strip() == "ready"


def run_single_vod(
    vastai: str,
    job_path: Path,
    binary_path: Path,
    args: argparse.Namespace,
    bad_hosts: BadHostStore,
    offer_lock: threading.Lock,
    claimed_offers: set[int],
    log_dir: Path,
) -> bool:
    job = json.loads(job_path.read_text(encoding="utf-8"))
    vod_id = str(job["twitch_vod_id"])
    dur_h = max(float(job.get("duration_ms", 0)) / 3_600_000.0, 0.5)
    os_overhead = 35 if args.vm else 15
    needed_disk = max(args.disk, int(dur_h * 9.5) + os_overhead)

    for attempt in range(1, args.max_retries + 1):
        if _stop_event.is_set():
            return False
        with offer_lock:
            offers = search_offers(
                vastai,
                disk_gb=needed_disk,
                min_bw_mbps=args.min_bw,
                eu_only=args.eu_only,
                excluded_countries=args.excluded_countries,
                bad_hosts=bad_hosts,
                claimed_offers=claimed_offers,
                max_cost_per_vod=args.max_cost,
                include_unverified=args.include_unverified,
                use_vm=args.vm,
                duration_hours=dur_h,
            )
            if not offers:
                log(f"VOD {vod_id}: no eligible Vast.ai offers found (attempt {attempt}/{args.max_retries})")
                time.sleep(30)
                continue
            offer = offers[0]
            oid = int(offer["id"])
            claimed_offers.add(oid)

        tot, comp, bw, hrs = estimate_vod_cost(offer, dur_h)
        mid = offer.get("machine_id")
        geo = offer.get("geolocation", "")
        gpu = offer.get("gpu_name", "")
        log(
            f"VOD {vod_id} ({dur_h:.1f}h) attempt {attempt}: renting offer={oid} machine={mid} "
            f"{gpu} ({geo}) est=${tot:.3f} (comp=${comp:.3f} bw=${bw:.3f} ~{hrs:.2f}h) disk={needed_disk}GB"
        )

        inst_id: int | None = None
        try:
            inst_id = create_instance(vastai, oid, needed_disk, args.image, f"vod-{vod_id}", use_vm=args.vm, vm_template=args.vm_template)
            log(f"VOD {vod_id}: instance {inst_id} created, waiting for SSH...")
            host, port = wait_for_ssh(vastai, inst_id, timeout_s=args.boot_timeout)
            log(f"VOD {vod_id}: instance {inst_id} SSH ready at {host}:{port}")

            scp_file(binary_path, host, port, "/tmp/forsen-vods", timeout_s=240)
            scp_file(job_path, host, port, "/tmp/job.json", timeout_s=60)

            remote_script = f"""#!/usr/bin/env bash
set -euo pipefail
exec </dev/null >/workspace/worker.log 2>&1
trap 'echo $? > /workspace/worker.rc' EXIT
mkdir -p /workspace/work /workspace/bin
mv /tmp/forsen-vods /workspace/bin/forsen-vods
chmod +x /workspace/bin/forsen-vods
mv /tmp/job.json /workspace/job.json
nvidia-smi --query-gpu=index,name,driver_version --format=csv,noheader
if ! command -v curl >/dev/null 2>&1 || ! command -v xz >/dev/null 2>&1; then
  apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl xz-utils ca-certificates >/dev/null
fi
if [ ! -x /workspace/bin/ffmpeg ]; then
  curl -fsSL --retry 3 "{FFMPEG_URL}" | tar -xJ -C /workspace/bin --strip-components=2 --wildcards '*/bin/ffmpeg' '*/bin/ffprobe'
  chmod +x /workspace/bin/ffmpeg /workspace/bin/ffprobe
fi
export CUDA_VISIBLE_DEVICES=0
/workspace/bin/ffmpeg -nostdin -hide_banner -loglevel error -y -f lavfi -i color=c=black:s=640x360:r=30:d=0.5 -c:v libx264 -preset ultrafast -f mpegts /tmp/probe.ts </dev/null \\
  && /workspace/bin/ffmpeg -nostdin -hide_banner -loglevel error -y -hwaccel cuda -hwaccel_output_format cuda -i /tmp/probe.ts -vf scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv -c:v av1_nvenc -preset p5 -f null - </dev/null \\
  && rm -f /tmp/probe.ts && echo "NVENC_PROBE_OK" || {{ rm -f /tmp/probe.ts; echo "ERR: av1_nvenc/cuvid probe failed"; exit 42; }}
timeout --signal=TERM {args.timeout} /workspace/bin/forsen-vods remote-transcode \\
  --job /workspace/job.json \\
  --work-dir /workspace/work \\
  --download-concurrency {args.download_concurrency} \\
  --ffmpeg /workspace/bin/ffmpeg \\
  --ffprobe /workspace/bin/ffprobe
"""
            log_file = log_dir / f"vod_{vod_id}_inst_{inst_id}.log"
            script_local = log_dir / f"run_{vod_id}_inst_{inst_id}.sh"
            script_local.write_text(remote_script, encoding="utf-8")
            scp_file(script_local, host, port, "/tmp/run.sh", timeout_s=30)
            script_local.unlink(missing_ok=True)

            log(f"VOD {vod_id}: launching detached remote-transcode on {inst_id} (log: {log_file})")
            launch = subprocess.run(
                ssh_base_cmd(host, port) + [
                    "mkdir -p /workspace && mv /tmp/run.sh /workspace/run.sh && chmod +x /workspace/run.sh && "
                    "rm -f /workspace/worker.rc /workspace/worker.log && test -s /workspace/run.sh && "
                    "systemctl reset-failed vodworker 2>/dev/null || true; "
                    "systemd-run --unit=vodworker --no-block -p StandardOutput=file:/workspace/worker.log -p StandardError=file:/workspace/worker.log /workspace/run.sh && "
                    "echo LAUNCHED"
                ],
                capture_output=True,
                timeout=30,
                text=True,
            )
            if launch.returncode != 0 or "LAUNCHED" not in launch.stdout:
                raise RuntimeError(f"launch failed (rc={launch.returncode}): {launch.stderr.strip()}")

            poll_deadline = time.monotonic() + args.timeout + 300
            unreachable_since: float | None = None
            worker_rc: int | None = None
            while time.monotonic() < poll_deadline and not _stop_event.is_set():
                time.sleep(30)
                try:
                    chk = subprocess.run(
                        ssh_base_cmd(host, port) + [
                            "if [ -f /workspace/worker.rc ]; then echo RC=$(cat /workspace/worker.rc); "
                            "elif pgrep -f '[r]un.sh|[r]emote-transcode' >/dev/null; then echo RUNNING; "
                            "else echo RC=137; fi"
                        ],
                        capture_output=True,
                        timeout=15,
                        text=True,
                    )
                except subprocess.TimeoutExpired:
                    chk = None
                if chk is None or chk.returncode == 255:
                    if unreachable_since is None:
                        unreachable_since = time.monotonic()
                        log(f"VOD {vod_id}: transient SSH drop on {inst_id}; worker keeps running, will keep polling...")
                    elif time.monotonic() - unreachable_since > 1200:
                        raise RuntimeError("SSH_UNREACHABLE: lost SSH contact for >20m")
                    continue
                unreachable_since = None
                out = chk.stdout.strip()
                if "RC=" in out:
                    rc_str = out.split("RC=")[-1].strip().splitlines()[0]
                    worker_rc = int(rc_str) if rc_str.isdigit() else 1
                    break

            # Pull worker log locally (best effort)
            try:
                dl_log = subprocess.run(
                    ssh_base_cmd(host, port) + ["cat /workspace/worker.log 2>/dev/null || true"],
                    capture_output=True,
                    timeout=30,
                    text=True,
                )
                log_file.write_text(dl_log.stdout, encoding="utf-8", errors="replace")
            except Exception:
                pass

            if worker_rc is None:
                raise RuntimeError(f"timed out after {args.timeout + 300}s")
            if worker_rc != 0:
                tail = log_file.read_text(encoding="utf-8", errors="replace").splitlines()[-8:] if log_file.exists() else []
                raise RuntimeError(f"exit {worker_rc}: {' | '.join(tail)}")
            if not check_vod_ready_on_serv2(args.ssh_host, vod_id):
                tail = log_file.read_text(encoding="utf-8", errors="replace").splitlines()[-8:] if log_file.exists() else []
                raise RuntimeError(f"worker exited 0 but VOD {vod_id} is NOT ready on {args.ssh_host}: {' | '.join(tail)}")

            log(f"VOD {vod_id}: SUCCESS on instance {inst_id} (machine={mid}, {gpu})")
            return True
        except Exception as exc:
            reason = str(exc)
            log(f"VOD {vod_id}: FAILED on instance {inst_id} (machine={mid}): {reason}")
            low = reason.lower()
            is_transient_local = any(k in low for k in (
                "ssh_unreachable",
                "exit 255",
                "upload http 503",
                "upload http 429",
                "too many concurrent bundle uploads",
            ))
            is_offer_race = inst_id is None and any(k in low for k in (
                "no_such_ask",
                "not available",
                "already rented",
                "invalid_args",
                "expecting value",
            ))
            if not is_transient_local and not is_offer_race:
                bad_hosts.record_failure(offer, reason, vod_id)
        finally:
            if inst_id is not None:
                destroy_instance(vastai, inst_id)
            with offer_lock:
                claimed_offers.discard(oid)

    log(f"VOD {vod_id}: GAVE UP after {args.max_retries} attempts")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Parallel Twitch VOD AV1 backfill on Vast.ai")
    parser.add_argument("--vod-id", help="Specific Twitch VOD ID to import")
    parser.add_argument("--limit", type=int, default=10, help="Number of unimported VODs to prepare (default: 10)")
    parser.add_argument("--job-file", help="Use an existing local job JSON file instead of running prepare-remote")
    parser.add_argument("--concurrency", type=int, default=8, help="Max simultaneous Vast.ai instances (default: 8)")
    parser.add_argument("--stagger", type=int, default=90, help="Seconds between launching instances (default: 90)")
    parser.add_argument("--disk", type=int, default=95, help="Minimum instance disk GB (default: 95)")
    parser.add_argument("--min-bw", type=int, default=500, help="Minimum inet_down/inet_up Mbps (default: 500)")
    parser.add_argument("--max-cost", type=float, default=0.50, help="Max estimated USD per 6h VOD (default: 0.50)")
    parser.add_argument("--eu-only", action="store_true", help="Restrict offers to European countries")
    parser.add_argument("--include-unverified", action="store_true", help="Include unverified Vast.ai hosts")
    parser.add_argument("--docker", dest="vm", action="store_false", default=True, help="Use Docker container instead of KVM VM (many Vast.ai hosts block NVENC in Docker)")
    parser.add_argument("--vm-template", default=DEFAULT_VM_TEMPLATE, help=f"Vast.ai KVM VM template hash (default: {DEFAULT_VM_TEMPLATE})")
    parser.add_argument("--exclude-countries", default=",".join(sorted(DEFAULT_EXCLUDED_COUNTRIES)), help="Comma-separated country codes to skip")
    parser.add_argument("--image", default=DEFAULT_IMAGE, help=f"Docker image when --docker is set (default: {DEFAULT_IMAGE})")
    parser.add_argument("--download-concurrency", type=int, default=16, help="Concurrent .ts downloads per worker")
    parser.add_argument("--boot-timeout", type=int, default=420, help="Seconds to wait for SSH (default: 420)")
    parser.add_argument("--timeout", type=int, default=5400, help="Max worker transcode+upload seconds (default: 5400)")
    parser.add_argument("--max-retries", type=int, default=3, help="Max retries per VOD on different hosts")
    parser.add_argument("--ssh-host", default="serv2", help="SSH host alias for serv2 (default: serv2)")
    parser.add_argument("--binary", default="bin/forsen-vods-linux-amd64", help="Path to static Linux amd64 forsen-vods binary")
    parser.add_argument("--skip-chat", action="store_true", help="Skip JustLog chat import during prepare-remote")
    parser.add_argument("--no-sprites", action="store_true", help="Skip sprite + poster generation on worker")
    parser.add_argument("--bad-hosts", type=Path, default=DEFAULT_BAD_HOSTS, help=f"Bad hosts JSON log (default: {DEFAULT_BAD_HOSTS})")
    parser.add_argument("--show-bad-hosts", action="store_true", help="Print recorded bad machines/hosts and exit")
    parser.add_argument("--unban-machine", help="Remove a machine_id from the bad hosts log and exit")
    parser.add_argument("--dry-run", action="store_true", help="List cheapest eligible offers and exit without renting")
    args = parser.parse_args()

    args.excluded_countries = {c.strip().upper() for c in args.exclude_countries.split(",") if c.strip()}
    bad_hosts = BadHostStore(args.bad_hosts)

    if args.show_bad_hosts:
        print(bad_hosts.dump_summary())
        return 0
    if args.unban_machine:
        ok = bad_hosts.unban_machine(args.unban_machine)
        print(f"unbanned machine {args.unban_machine}: {ok}")
        return 0

    vastai = find_vastai_bin()

    if args.dry_run:
        offers = search_offers(
            vastai,
            disk_gb=args.disk,
            min_bw_mbps=args.min_bw,
            eu_only=args.eu_only,
            excluded_countries=args.excluded_countries,
            bad_hosts=bad_hosts,
            claimed_offers=set(),
            max_cost_per_vod=args.max_cost,
            include_unverified=args.include_unverified,
            use_vm=args.vm,
        )
        print(f"Eligible offers: {len(offers)} (showing top 15)")
        for o in offers[:15]:
            tot, comp, bw, hrs = estimate_vod_cost(o)
            print(
                f"  offer={o['id']} machine={o.get('machine_id')} host={o.get('host_id')} "
                f"{o['gpu_name']:13} ${o['dph_total']:.3f}/h "
                f"dl=${o.get('inet_down_cost',0):.4f} ul=${o.get('inet_up_cost',0):.4f}/GB "
                f"{o.get('inet_down',0):.0f}/{o.get('inet_up',0):.0f}M "
                f"est=${tot:.3f}/6h (~{hrs:.2f}h) {o.get('geolocation','')}"
            )
        return 0

    binary_path = Path(args.binary).resolve()
    if not binary_path.is_file():
        raise SystemExit(f"error: static binary not found at {binary_path} — run `make build-static` first")

    def handle_sig(signum: int, _frame: Any) -> None:
        log(f"received signal {signum}; stopping and destroying active Vast.ai instances...")
        _stop_event.set()
        destroy_all_active(vastai)
        os._exit(130)

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    DEFAULT_LOG_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="vast_jobs_") as td:
        tmp_dir = Path(td)
        if args.job_file:
            job_paths = [Path(args.job_file).resolve()]
        else:
            job_paths = prepare_jobs_on_serv2(args.ssh_host, args.vod_id, args.limit, args.skip_chat, args.no_sprites, tmp_dir)
        if not job_paths:
            log("nothing to import.")
            return 0

        offer_lock = threading.Lock()
        claimed_offers: set[int] = set()
        ok_count = 0
        fail_count = 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
            futures = []
            for idx, jp in enumerate(job_paths):
                if idx > 0 and args.stagger > 0:
                    log(f"staggering next launch by {args.stagger}s...")
                    if _stop_event.wait(args.stagger):
                        break
                futures.append(
                    pool.submit(
                        run_single_vod,
                        vastai, jp, binary_path, args,
                        bad_hosts, offer_lock, claimed_offers, DEFAULT_LOG_DIR,
                    )
                )
            for fut in concurrent.futures.as_completed(futures):
                if fut.result():
                    ok_count += 1
                else:
                    fail_count += 1

        log(f"ALL DONE: ok={ok_count} failed={fail_count}")
        return 0 if fail_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
