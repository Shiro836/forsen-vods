#!/usr/bin/env python3
"""Manage a fleet of cheap Vast.ai CPU-only SSH SOCKS5 proxies for Archive.org backfill.

Runs directly on the archive host so traffic flows Archive.org -> Vast CPU box -> host
(1 hop). Each slot binds a deterministic local SOCKS5 port (127.0.0.1:<base_port+slot>)
so replacing a failed Vast instance keeps the exact same ARCHIVE_ORG_PROXY_URLS entry
without restarting forsen-vods.

Subcommands:
  up      Rent N cheap $0/GB CPU instances, open ssh -D tunnels, verify Archive.org speed
  status  Show live tunnel health, Vast instance state, and total $/hr burn
  watch   Keep ssh -D tunnels alive and auto-replace dead Vast instances on the same port
  down    Stop all ssh -D tunnels and destroy all fleet Vast instances
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

DEFAULT_STATE_PATH = Path.home() / ".config" / "forsen-vods" / "vast_proxy_fleet.json"
DEFAULT_IMAGE = "ubuntu:24.04"
DEFAULT_TEST_URL = "https://ia800904.us.archive.org/15/items/Feb10_2026_15_00_39/Feb10_2026_15_00_39.ts"
EXCLUDED_COUNTRIES = {"CN", "RU", "BY", "KP", "IR"}
LABEL_PREFIX = "baj-vods-proxy-"

_print_lock = threading.Lock()
_state_lock = threading.Lock()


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
    raise SystemExit("error: vastai CLI not found in PATH or ~/.local/bin/vastai")


def run_cmd(
    cmd: list[str],
    *,
    timeout: int | None = None,
    check: bool = False,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        timeout=timeout,
        check=check,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def country_code(geo: str) -> str:
    if not geo:
        return ""
    parts = [p.strip() for p in geo.split(",") if p.strip()]
    return parts[-1].upper() if parts else ""


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"base_port": 10901, "slots": {}}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw.setdefault("slots", {})
            return raw
    except Exception as exc:
        log(f"warn: failed to load {path}: {exc}")
    return {"base_port": 10901, "slots": {}}


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(path)


def is_pid_alive(pid: int | None) -> bool:
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def is_port_open(port: int, timeout_s: float = 0.5) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout_s):
            return True
    except OSError:
        return False


def kill_pid(pid: int | None) -> None:
    if not pid or pid <= 0:
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        return
    for _ in range(15):
        if not is_pid_alive(pid):
            return
        time.sleep(0.1)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


def ssh_base_args(host: str, port: int) -> list[str]:
    return [
        "ssh",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=12",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=3",
        "-o", "TCPKeepAlive=yes",
        "-o", "BatchMode=yes",
        "-p", str(port),
        f"root@{host}",
    ]


def start_socks_tunnel(ssh_host: str, ssh_port: int, local_port: int) -> int:
    cmd = [
        "ssh",
        "-N",
        "-D", f"127.0.0.1:{local_port}",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=12",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=3",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "TCPKeepAlive=yes",
        "-o", "BatchMode=yes",
        "-p", str(ssh_port),
        f"root@{ssh_host}",
    ]
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"ssh -D exited early with rc={proc.returncode}")
        if is_port_open(local_port):
            return proc.pid
        time.sleep(0.2)
    kill_pid(proc.pid)
    raise RuntimeError(f"ssh -D did not open 127.0.0.1:{local_port} within 15s")


def probe_socks_proxy(local_port: int, test_url: str, timeout_s: int = 20) -> tuple[str, float]:
    """Verify SOCKS5 proxy works end-to-end against Archive.org and return (egress_ip, kbps)."""
    ip_res = run_cmd(
        [
            "curl", "-sS", "--max-time", "8",
            "--proxy", f"socks5h://127.0.0.1:{local_port}",
            "https://api.ipify.org",
        ],
        timeout=12,
    )
    egress_ip = ip_res.stdout.strip() if ip_res.returncode == 0 else ""

    dl_res = run_cmd(
        [
            "curl", "-sS", "-o", "/dev/null",
            "--max-time", str(timeout_s),
            "-r", "0-1048575",
            "--proxy", f"socks5h://127.0.0.1:{local_port}",
            "-w", "%{http_code} %{speed_download}",
            test_url,
        ],
        timeout=timeout_s + 5,
    )
    if dl_res.returncode != 0:
        raise RuntimeError(f"archive.org probe failed (rc={dl_res.returncode}): {dl_res.stderr.strip()}")
    parts = dl_res.stdout.strip().split()
    if len(parts) < 2:
        raise RuntimeError(f"unexpected curl probe output: {dl_res.stdout!r}")
    code = int(parts[0])
    bps = float(parts[1])
    if code not in (200, 206):
        raise RuntimeError(f"archive.org probe HTTP {code}")
    return egress_ip, bps / 1024.0


def search_proxy_offers(
    vastai: str,
    *,
    max_dph: float,
    max_bw_cost: float,
    min_bw_mbps: int,
    exclude_hosts: set[str],
    exclude_offers: set[int],
    use_bid: bool = True,
    verified_only: bool = False,
) -> list[dict[str, Any]]:
    # Vast.ai num_gpus=0 rows with cpu_ram=0 are storage volumes, not rentable compute;
    # query real compute instances (num_gpus=1, cpu_ram>=1) sorted by lowest price.
    query = (
        f"num_gpus=1 cpu_ram>=1 reliability>0.95 "
        f"inet_down>={min_bw_mbps} inet_up>={min_bw_mbps} "
        f"disk_space>=10 rentable=true"
    )
    if verified_only:
        query += " verified=true"
    else:
        query += " verified=any"
    cmd = [vastai, "search", "offers"]
    if use_bid:
        cmd.append("--bid")
    else:
        cmd.append("--on-demand")
    cmd += [query, "-o", "dph+", "--limit", "300", "--raw"]
    res = run_cmd(cmd, timeout=45)
    if res.returncode != 0 or not res.stdout.strip():
        raise RuntimeError(f"vastai search offers failed: {res.stderr.strip()}")
    rows = json.loads(res.stdout)
    out: list[dict[str, Any]] = []
    seen_hosts = set(exclude_hosts)
    for r in rows:
        oid = int(r.get("id", 0))
        if oid <= 0 or oid in exclude_offers:
            continue
        hid = str(r.get("host_id", ""))
        if hid and hid in seen_hosts:
            continue
        cc = country_code(str(r.get("geolocation", "")))
        if cc in EXCLUDED_COUNTRIES:
            continue
        dph = float(r.get("dph_total") or 99.0)
        bw_in = float(r.get("inet_down_cost") or 0.0)
        bw_out = float(r.get("inet_up_cost") or 0.0)
        if dph > max_dph:
            continue
        if bw_in > max_bw_cost or bw_out > max_bw_cost:
            continue
        if hid:
            seen_hosts.add(hid)
        out.append(r)
    return out


def destroy_instance(vastai: str, inst_id: int) -> None:
    for attempt in range(1, 5):
        res = run_cmd([vastai, "destroy", "instance", "-y", str(inst_id), "--raw"], timeout=25)
        if res.returncode == 0:
            log(f"destroyed Vast instance {inst_id}")
            return
        log(f"warn: destroy {inst_id} attempt {attempt}/4 failed: {res.stderr.strip()}")
        time.sleep(3)
    log(f"ERROR: failed to destroy Vast instance {inst_id}; destroy manually!")


def create_proxy_instance(
    vastai: str,
    offer_id: int,
    label: str,
    image: str,
    *,
    bid_price: float | None = None,
) -> int:
    cmd = [
        vastai, "create", "instance", str(offer_id),
        "--image", image,
        "--disk", "10",
        "--ssh", "--direct", "--cancel-unavail",
        "--label", label,
        "--raw",
    ]
    if bid_price is not None and bid_price > 0:
        cmd += ["--bid_price", f"{bid_price:.4f}"]
    res = run_cmd(cmd, timeout=45)
    if res.returncode != 0 or not res.stdout.strip():
        raise RuntimeError(f"create instance {offer_id} failed: {res.stderr.strip()} {res.stdout.strip()}")
    data = json.loads(res.stdout)
    inst_id = int(data.get("new_contract") or 0)
    if inst_id <= 0:
        raise RuntimeError(f"create instance returned no contract: {res.stdout.strip()}")
    return inst_id


def wait_for_ssh(vastai: str, inst_id: int, timeout_s: int = 120) -> tuple[str, int]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        res = run_cmd([vastai, "show", "instance", str(inst_id), "--raw"], timeout=25)
        if res.returncode == 0 and res.stdout.strip():
            info = json.loads(res.stdout)
            status = str(info.get("actual_status") or info.get("cur_state") or "")
            if status in ("exited", "offline", "stopped"):
                raise RuntimeError(f"instance entered {status}")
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
                    probe = run_cmd(ssh_base_args(host, port) + ["echo ok"], timeout=12)
                    if probe.returncode == 0 and "ok" in probe.stdout:
                        return host, port
        time.sleep(4)
    raise RuntimeError(f"SSH not ready within {timeout_s}s")


def provision_slot(
    vastai: str,
    slot: int,
    local_port: int,
    offers_queue: list[dict[str, Any]],
    queue_lock: threading.Lock,
    used_ips: set[str],
    args: argparse.Namespace,
    bad_offers: dict[int, float] | None = None,
    bad_hosts: dict[str, float] | None = None,
) -> dict[str, Any]:
    label = f"{LABEL_PREFIX}{slot}"
    last_err: Exception | None = None

    for attempt in range(1, args.max_retries + 1):
        with queue_lock:
            if not offers_queue:
                raise RuntimeError(f"slot {slot}: exhausted candidate offers (last_err={last_err})")
            offer = offers_queue.pop(0)

        oid = int(offer["id"])
        geo = str(offer.get("geolocation") or "?")
        dph = float(offer.get("dph_total") or 0.0)
        min_bid = float(offer.get("min_bid") or 0.0)
        hid = str(offer.get("host_id") or "")
        bid_price: float | None = None
        if not args.on_demand:
            base = min_bid if min_bid > 0 else dph
            bid_price = min(args.max_dph, max(base * 1.15, base + 0.003))
        inst_id = 0
        pid: int | None = None
        try:
            mode_str = f"bid=${bid_price:.4f}/hr" if bid_price else f"ondemand=${dph:.4f}/hr"
            log(f"slot {slot} (port {local_port}): renting offer {oid} ({mode_str}, {geo}) [try {attempt}/{args.max_retries}]")
            inst_id = create_proxy_instance(vastai, oid, label, args.image, bid_price=bid_price)
            ssh_host, ssh_port = wait_for_ssh(vastai, inst_id, timeout_s=args.ssh_timeout)
            pid = start_socks_tunnel(ssh_host, ssh_port, local_port)
            egress_ip, kbps = probe_socks_proxy(local_port, args.test_url)

            if egress_ip:
                with queue_lock:
                    if egress_ip in used_ips:
                        raise RuntimeError(f"duplicate egress IP {egress_ip}")
                    used_ips.add(egress_ip)

            if kbps < args.min_kbps:
                raise RuntimeError(f"archive.org speed {kbps:.0f} KB/s < min {args.min_kbps:.0f} KB/s")

            log(f"slot {slot} READY: port={local_port} inst={inst_id} ip={egress_ip or '?'} speed={kbps:.0f} KB/s (${dph:.4f}/hr, {geo})")
            return {
                "slot": slot,
                "port": local_port,
                "instance_id": inst_id,
                "host_id": hid,
                "ssh_host": ssh_host,
                "ssh_port": ssh_port,
                "pid": pid,
                "geo": geo,
                "dph": dph,
                "egress_ip": egress_ip,
                "probe_kbps": round(kbps, 1),
                "created_at": utc_now_iso(),
            }
        except Exception as exc:
            last_err = exc
            log(f"slot {slot} attempt {attempt} failed (offer {oid}, {geo}): {exc}")
            now_mono = time.monotonic()
            if bad_offers is not None:
                bad_offers[oid] = now_mono + 1800.0
            if bad_hosts is not None and hid and "no_such_ask" not in str(exc):
                bad_hosts[hid] = now_mono + 1800.0
            if pid:
                kill_pid(pid)
            if inst_id:
                destroy_instance(vastai, inst_id)

    raise RuntimeError(f"slot {slot}: failed after {args.max_retries} attempts: {last_err}")


def format_proxy_env(slots: dict[str, Any], include_direct: bool, extra_proxies: list[str]) -> str:
    routes: list[str] = []
    if include_direct:
        routes.append("direct")
    for p in extra_proxies:
        p = p.strip()
        if p and p not in routes:
            routes.append(p)
    for k in sorted(slots.keys(), key=lambda x: int(x)):
        s = slots[k]
        url = f"socks5://127.0.0.1:{int(s['port'])}"
        if url not in routes:
            routes.append(url)
    return ",".join(routes)


def cmd_up(args: argparse.Namespace) -> int:
    vastai = find_vastai_bin()
    state_path = Path(args.state)
    state = load_state(state_path)
    state["base_port"] = args.base_port
    slots: dict[str, Any] = state.setdefault("slots", {})

    # Keep healthy existing slots and only provision missing ones.
    used_hosts: set[str] = set()
    used_ips: set[str] = set()
    needed_slots: list[int] = []
    for slot in range(1, args.count + 1):
        key = str(slot)
        existing = slots.get(key)
        if existing and is_pid_alive(existing.get("pid")) and is_port_open(int(existing["port"])):
            if existing.get("host_id"):
                used_hosts.add(str(existing["host_id"]))
            if existing.get("egress_ip"):
                used_ips.add(str(existing["egress_ip"]))
            log(f"slot {slot} already active on port {existing['port']} (inst {existing['instance_id']})")
            continue
        needed_slots.append(slot)

    if not needed_slots:
        log("all requested slots are already active")
    else:
        offers = search_proxy_offers(
            vastai,
            max_dph=args.max_dph,
            max_bw_cost=args.max_bw_cost,
            min_bw_mbps=args.min_bw_mbps,
            exclude_hosts=used_hosts,
            exclude_offers=set(),
            use_bid=not args.on_demand,
            verified_only=args.verified_only,
        )
        log(f"found {len(offers)} distinct-host proxy offers (<= ${args.max_dph:.3f}/hr, <= ${args.max_bw_cost:.4f}/GB, mode={'on-demand' if args.on_demand else 'bid'})")
        if len(offers) < len(needed_slots):
            log(f"warn: only {len(offers)} offers found for {len(needed_slots)} slots")

        queue_lock = threading.Lock()
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(args.parallel, max(1, len(needed_slots)))) as ex:
            futs = {
                ex.submit(
                    provision_slot,
                    vastai,
                    slot,
                    args.base_port + slot - 1,
                    offers,
                    queue_lock,
                    used_ips,
                    args,
                ): slot
                for slot in needed_slots
            }
            for fut in concurrent.futures.as_completed(futs):
                slot = futs[fut]
                try:
                    info = fut.result()
                    with _state_lock:
                        slots[str(slot)] = info
                        save_state(state_path, state)
                except Exception as exc:
                    log(f"ERROR: slot {slot} could not be provisioned: {exc}")

    total_dph = sum(float(s.get("dph") or 0.0) for s in slots.values())
    log(f"fleet active: {len(slots)}/{args.count} slots, burn=${total_dph:.4f}/hr")
    env_val = format_proxy_env(slots, not args.no_direct, args.extra_proxy)
    print(f"\nARCHIVE_ORG_PROXY_URLS={env_val}\n")
    return 0 if slots else 1


def cmd_status(args: argparse.Namespace) -> int:
    state = load_state(Path(args.state))
    slots = state.get("slots", {})
    if not slots:
        print("No active proxy fleet slots recorded.")
        return 0
    total_dph = 0.0
    alive_cnt = 0
    for k in sorted(slots.keys(), key=lambda x: int(x)):
        s = slots[k]
        pid_ok = is_pid_alive(s.get("pid"))
        port_ok = is_port_open(int(s["port"]))
        healthy = pid_ok and port_ok
        if healthy:
            alive_cnt += 1
        dph = float(s.get("dph") or 0.0)
        total_dph += dph
        print(
            f"slot={k:>2} port={s['port']} inst={s['instance_id']} "
            f"tunnel={'UP' if healthy else 'DOWN'} pid={s.get('pid')} "
            f"ip={s.get('egress_ip') or '?'} speed={s.get('probe_kbps', 0):.0f}KB/s "
            f"dph=${dph:.4f}/hr geo={s.get('geo')}"
        )
    print(f"Summary: {alive_cnt}/{len(slots)} tunnels UP, total burn=${total_dph:.4f}/hr")
    return 0


def read_database_url_from_env(env_path: Path) -> str:
    for ln in env_path.read_text(encoding="utf-8").splitlines():
        if ln.startswith("DATABASE_URL="):
            return ln.split("=", 1)[1].strip()
    return ""


def count_active_download_jobs(db_url: str) -> int | None:
    res = run_cmd(
        [
            "psql", db_url, "-tAc",
            "SELECT count(*) FROM jobs WHERE job_type = 'download_vod' AND status IN ('pending', 'running');",
        ],
        timeout=15,
    )
    if res.returncode != 0:
        return None
    try:
        return int(res.stdout.strip())
    except ValueError:
        return None


def reset_env_proxy_urls(env_path: Path, reset_value: str) -> None:
    lines = env_path.read_text(encoding="utf-8").splitlines()
    out = [
        ln for ln in lines
        if not ln.startswith("ARCHIVE_ORG_PROXY_URL=") and not ln.startswith("ARCHIVE_ORG_PROXY_URLS=")
    ]
    out.append(f"ARCHIVE_ORG_PROXY_URLS={reset_value}")
    env_path.write_text("\n".join(out) + "\n", encoding="utf-8")


def cmd_watch(args: argparse.Namespace) -> int:
    vastai = find_vastai_bin()
    state_path = Path(args.state)
    stop = False

    def _handle_sig(_sig: int, _frame: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    auto_down_env = Path(args.auto_down_env) if args.auto_down_env else None
    db_url = read_database_url_from_env(auto_down_env) if auto_down_env else ""
    zero_streak = 0
    bad_offers: dict[int, float] = {}
    bad_hosts: dict[str, float] = {}

    log(f"watching fleet tunnels every {args.interval}s (state={state_path}, auto_down={bool(db_url)})")
    while not stop:
        if db_url:
            active_dl = count_active_download_jobs(db_url)
            if active_dl == 0:
                zero_streak += 1
                log(f"auto-down check: 0 active download_vod jobs ({zero_streak}/3)")
                if zero_streak >= 3:
                    log("all download_vod jobs finished — tearing down Vast proxy fleet automatically!")
                    cmd_down(args)
                    if auto_down_env and auto_down_env.exists():
                        reset_env_proxy_urls(auto_down_env, args.auto_down_reset)
                        log(f"reset ARCHIVE_ORG_PROXY_URLS={args.auto_down_reset} in {auto_down_env}")
                    return 0
            elif active_dl is not None:
                zero_streak = 0

        now_mono = time.monotonic()
        bad_offers = {k: exp for k, exp in bad_offers.items() if exp > now_mono}
        bad_hosts = {k: exp for k, exp in bad_hosts.items() if exp > now_mono}

        state = load_state(state_path)
        slots = state.get("slots", {})
        for k in sorted(slots.keys(), key=lambda x: int(x)):
            if stop:
                break
            s = slots[k]
            port = int(s["port"])
            if is_pid_alive(s.get("pid")) and is_port_open(port):
                continue
            log(f"slot {k} (port {port}, inst {s['instance_id']}) tunnel DOWN — restarting ssh -D")
            kill_pid(s.get("pid"))
            try:
                pid = start_socks_tunnel(s["ssh_host"], int(s["ssh_port"]), port)
                s["pid"] = pid
                save_state(state_path, state)
                log(f"slot {k} tunnel restarted (pid={pid})")
            except Exception as exc:
                log(f"slot {k} reconnect failed ({exc}); replacing Vast instance {s['instance_id']}")
                destroy_instance(vastai, int(s["instance_id"]))
                used_hosts = {str(v.get("host_id")) for v in slots.values() if v.get("host_id")} | set(bad_hosts.keys())
                used_ips = {str(v.get("egress_ip")) for v in slots.values() if v.get("egress_ip")}
                try:
                    offers = search_proxy_offers(
                        vastai,
                        max_dph=args.max_dph,
                        max_bw_cost=args.max_bw_cost,
                        min_bw_mbps=args.min_bw_mbps,
                        exclude_hosts=used_hosts,
                        exclude_offers=set(bad_offers.keys()),
                        use_bid=not args.on_demand,
                        verified_only=args.verified_only,
                    )
                    new_info = provision_slot(
                        vastai, int(k), port, offers, threading.Lock(), used_ips, args,
                        bad_offers=bad_offers, bad_hosts=bad_hosts,
                    )
                    slots[k] = new_info
                    save_state(state_path, state)
                except Exception as rep_exc:
                    log(f"ERROR: slot {k} replacement failed: {rep_exc}")
        for _ in range(args.interval):
            if stop:
                break
            time.sleep(1)
    log("watch stopped")
    return 0


def cmd_down(args: argparse.Namespace) -> int:
    vastai = find_vastai_bin()
    state_path = Path(args.state)
    state = load_state(state_path)
    slots = state.get("slots", {})

    inst_ids: set[int] = set()
    for k, s in list(slots.items()):
        kill_pid(s.get("pid"))
        if s.get("instance_id"):
            inst_ids.add(int(s["instance_id"]))

    # Also sweep any stray labeled instances on Vast.ai so nothing leaks.
    res = run_cmd([vastai, "show", "instances", "--raw"], timeout=30)
    if res.returncode == 0 and res.stdout.strip():
        try:
            for inst in json.loads(res.stdout):
                label = str(inst.get("label") or "")
                if label.startswith(LABEL_PREFIX):
                    inst_ids.add(int(inst["id"]))
        except Exception as exc:
            log(f"warn: could not parse vastai show instances: {exc}")

    for iid in sorted(inst_ids):
        destroy_instance(vastai, iid)

    state["slots"] = {}
    save_state(state_path, state)
    log(f"fleet torn down ({len(inst_ids)} instance(s) destroyed)")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description="Manage Vast.ai CPU SOCKS5 proxy fleet for Archive.org")
    p.add_argument("--state", default=str(DEFAULT_STATE_PATH), help="Path to fleet state JSON")
    sub = p.add_subparsers(dest="cmd", required=True)

    p_up = sub.add_parser("up", help="Provision cheap Vast proxies and open ssh -D SOCKS5 tunnels")
    p_up.add_argument("--count", type=int, default=10, help="Number of proxy slots")
    p_up.add_argument("--base-port", type=int, default=10901, help="First local loopback SOCKS5 port")
    p_up.add_argument("--max-dph", type=float, default=0.08, help="Max $/hr per instance")
    p_up.add_argument("--max-bw-cost", type=float, default=0.003, help="Max $/GB ingress/egress cost")
    p_up.add_argument("--min-bw-mbps", type=int, default=300, help="Minimum host bandwidth Mbps")
    p_up.add_argument("--min-kbps", type=float, default=150.0, help="Minimum Archive.org probe speed (KB/s)")
    p_up.add_argument("--parallel", type=int, default=6, help="Concurrent provisioning workers")
    p_up.add_argument("--max-retries", type=int, default=5, help="Retries per slot on bad host")
    p_up.add_argument("--ssh-timeout", type=int, default=120, help="SSH readiness timeout seconds")
    p_up.add_argument("--image", default=DEFAULT_IMAGE, help="Container image")
    p_up.add_argument("--test-url", default=DEFAULT_TEST_URL, help="Archive.org URL for 1MiB speed probe")
    p_up.add_argument("--no-direct", action="store_true", help="Omit 'direct' from printed ARCHIVE_ORG_PROXY_URLS")
    p_up.add_argument("--extra-proxy", action="append", default=["socks5://127.0.0.1:1080"], help="Extra proxy URLs to include in printed env")
    p_up.add_argument("--on-demand", action="store_true", help="Use on-demand pricing instead of interruptible (--bid)")
    p_up.add_argument("--verified-only", action="store_true", help="Restrict to Vast verified hosts only")
    p_up.set_defaults(func=cmd_up)

    p_st = sub.add_parser("status", help="Show proxy fleet status")
    p_st.set_defaults(func=cmd_status)

    p_w = sub.add_parser("watch", help="Supervise tunnels and auto-replace dead instances")
    p_w.add_argument("--interval", type=int, default=30, help="Health check interval seconds")
    p_w.add_argument("--max-dph", type=float, default=0.08)
    p_w.add_argument("--max-bw-cost", type=float, default=0.003)
    p_w.add_argument("--min-bw-mbps", type=int, default=300)
    p_w.add_argument("--min-kbps", type=float, default=150.0)
    p_w.add_argument("--max-retries", type=int, default=5)
    p_w.add_argument("--ssh-timeout", type=int, default=120)
    p_w.add_argument("--image", default=DEFAULT_IMAGE)
    p_w.add_argument("--test-url", default=DEFAULT_TEST_URL)
    p_w.add_argument("--on-demand", action="store_true")
    p_w.add_argument("--verified-only", action="store_true")
    p_w.add_argument("--auto-down-env", default="", help="Path to .env; tear down fleet automatically once 0 download_vod jobs remain")
    p_w.add_argument("--auto-down-reset", default="direct,socks5://127.0.0.1:1080", help="ARCHIVE_ORG_PROXY_URLS value written back to .env on auto-down")
    p_w.set_defaults(func=cmd_watch)

    p_dn = sub.add_parser("down", help="Stop tunnels and destroy all fleet instances")
    p_dn.set_defaults(func=cmd_down)

    args = p.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
